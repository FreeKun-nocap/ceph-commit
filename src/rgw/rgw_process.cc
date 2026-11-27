// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "common/errno.h"
#include "common/Throttle.h"
#include "common/WorkQueue.h"
#include "include/scope_guard.h"

#include <utility>
#include "rgw_auth_registry.h"
#include "rgw_dmclock_scheduler.h"
#include "rgw_rest.h"
#include "rgw_frontend.h"
#include "rgw_request.h"
#include "rgw_process.h"
#include "rgw_loadgen.h"
#include "rgw_client_io.h"
#include "rgw_opa.h"
#include "rgw_perf_counters.h"
#include "rgw_lua.h"
#include "rgw_lua_request.h"
#include "rgw_tracer.h"
#include "rgw_ratelimit.h"
#include "rgw_bucket_logging.h"

#include "services/svc_zone_utils.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;
using rgw::dmclock::Scheduler;

void RGWProcess::RGWWQ::_dump_queue()
{
  if (!g_conf()->subsys.should_gather<ceph_subsys_rgw, 20>()) {
    return;
  }
  deque<RGWRequest *>::iterator iter;
  if (process->m_req_queue.empty()) {
    dout(20) << "RGWWQ: empty" << dendl;
    return;
  }
  dout(20) << "RGWWQ:" << dendl;
  for (iter = process->m_req_queue.begin();
       iter != process->m_req_queue.end(); ++iter) {
    dout(20) << "req: " << hex << *iter << dec << dendl;
  }
} /* RGWProcess::RGWWQ::_dump_queue */

auto schedule_request(Scheduler *scheduler, req_state *s, RGWOp *op)
{
  using rgw::dmclock::SchedulerCompleter;
  if (!scheduler)
    return std::make_pair(0,SchedulerCompleter{});

  const auto client = op->dmclock_client();
  const auto cost = op->dmclock_cost();
  if (s->cct->_conf->subsys.should_gather(ceph_subsys_rgw, 10)) {
    ldpp_dout(op,10) << "scheduling with "
		     << s->cct->_conf.get_val<std::string>("rgw_scheduler_type")
		     << " client=" << static_cast<int>(client)
		     << " cost=" << cost << dendl;
  }
  return scheduler->schedule_request(client, {},
                                     req_state::Clock::to_double(s->time),
                                     cost,
                                     s->yield);
}

bool RGWProcess::RGWWQ::_enqueue(RGWRequest* req) {
  process->m_req_queue.push_back(req);
  perfcounter->inc(l_rgw_qlen);
  dout(20) << "enqueued request req=" << hex << req << dec << dendl;
  _dump_queue();
  return true;
}

RGWRequest* RGWProcess::RGWWQ::_dequeue() {
  if (process->m_req_queue.empty())
    return NULL;
  RGWRequest *req = process->m_req_queue.front();
  process->m_req_queue.pop_front();
  dout(20) << "dequeued request req=" << hex << req << dec << dendl;
  _dump_queue();
  perfcounter->inc(l_rgw_qlen, -1);
  return req;
}

void RGWProcess::RGWWQ::_process(RGWRequest *req, ThreadPool::TPHandle &) {
  perfcounter->inc(l_rgw_qactive);
  process->handle_request(this, req);
  process->req_throttle.put(1);
  perfcounter->inc(l_rgw_qactive, -1);
}
bool rate_limit(rgw::sal::Driver* driver, req_state* s) {
  // we dont want to limit health check or system or admin requests
  if ((s->op_type ==  RGW_OP_GET_HEALTH_CHECK) || s->system_request)
    return false;
  std::string userfind;
  RGWRateLimitInfo global_user;
  RGWRateLimitInfo global_bucket;
  RGWRateLimitInfo global_anon;
  RGWRateLimitInfo* bucket_ratelimit;
  RGWRateLimitInfo* user_ratelimit;
  driver->get_ratelimit(global_bucket, global_user, global_anon);
  bucket_ratelimit = &global_bucket;
  user_ratelimit = &global_user;
  s->user->get_id().to_str(userfind);
  userfind = "u" + userfind;
  s->ratelimit_user_name = userfind;
  std::string bucketfind = !rgw::sal::Bucket::empty(s->bucket.get()) ? "b" + s->bucket->get_marker() : "";
  s->ratelimit_bucket_marker = bucketfind;
  const char *method = s->info.method;

  bool is_sts_user = (s->auth.identity && s->auth.identity->get_identity_type() == TYPE_ROLE);
  if (is_sts_user) {
    ldpp_dout(s, 21) << "STS user detected: uid=" << std::quoted(s->user->get_id().to_str()) << dendl;
    auto op_ret = s->user->read_attrs(s, s->yield);
    if (op_ret < 0) {
      ldpp_dout(s, 0) << "checking rate_limit: uid=" << std::quoted(s->user->get_id().to_str()) << " failed to read user attrs" << dendl;
    }
  }
  auto iter = s->user->get_attrs().find(RGW_ATTR_RATELIMIT);
  if(iter != s->user->get_attrs().end()) {
    try {
      RGWRateLimitInfo user_ratelimit_temp;
      bufferlist& bl = iter->second;
      auto biter = bl.cbegin();
      decode(user_ratelimit_temp, biter);
      // override global rate limiting only if local rate limiting is enabled
      if (user_ratelimit_temp.enabled)
        *user_ratelimit = user_ratelimit_temp;
    } catch (buffer::error& err) {
      ldpp_dout(s, 0) << "ERROR: failed to decode rate limit" << dendl;
      return -EIO;
    }
  } else {
    ldpp_dout(s, 21) << "checking rate_limit: uid=" << std::quoted(s->user->get_id().to_str()) << " does not have a rate limit attribute" << dendl;
  }
  if (s->user->get_id().id == RGW_USER_ANON_ID && global_anon.enabled) {
    *user_ratelimit = global_anon;
  }
  bool limit_bucket = false;
  bool limit_user = s->ratelimit_data->should_rate_limit(method, s->ratelimit_user_name, s->time, user_ratelimit, s->info.request_params);

  if(!rgw::sal::Bucket::empty(s->bucket.get()))
  {
    iter = s->bucket->get_attrs().find(RGW_ATTR_RATELIMIT);
    if(iter != s->bucket->get_attrs().end()) {
      try {
        RGWRateLimitInfo bucket_ratelimit_temp;
        bufferlist& bl = iter->second;
        auto biter = bl.cbegin();
        decode(bucket_ratelimit_temp, biter);
        // override global rate limiting only if local rate limiting is enabled
        if (bucket_ratelimit_temp.enabled)
          *bucket_ratelimit = bucket_ratelimit_temp;
      } catch (buffer::error& err) {
        ldpp_dout(s, 0) << "ERROR: failed to decode rate limit" << dendl;
        return -EIO;
      }
    }
    if (!limit_user) {
      limit_bucket = s->ratelimit_data->should_rate_limit(method, s->ratelimit_bucket_marker, s->time, bucket_ratelimit, s->info.request_params);
    }
  }
  if(limit_bucket && !limit_user) {
    s->ratelimit_data->giveback_tokens(method, s->ratelimit_user_name, s->info.request_params, user_ratelimit);
  }
  s->user_ratelimit = *user_ratelimit;
  s->bucket_ratelimit = *bucket_ratelimit;
  return (limit_user || limit_bucket);
}

/**
 * 身份验过之后，真正干活的地方。
 * 先一步步做各种检查（权限、参数、限流），全过了才真正执行操作，
 * 最后把结果写成 HTTP 响应。哪一步没过就直接返回错误，外层负责回给客户端。
 */
int rgw_process_authenticated(RGWHandler_REST * const handler,
                              RGWOp *& op,
                              RGWRequest * const req,
                              req_state * const s,
			                        optional_yield y,
                              rgw::sal::Driver* driver,
                              const bool skip_retarget)
{
  // 先按这次请求的类型，把权限相关的底子准备好（比如后面查权限要用什么方式）。
  ldpp_dout(op, 2) << "init permissions" << dendl;
  int ret = handler->init_permissions(op, y);
  if (ret < 0) {
    return ret;
  }

  /**
   * Only some accesses support website mode, and website mode does NOT apply
   * if you are using the REST endpoint either (ergo, no authenticated access)
   */
  // 重新算一下这次请求到底要访问哪个桶、哪个对象：
  // 请求里的域名或 website 模式可能会改写目标，所以以重算后的结果为准。
  // SubOp（内部子请求）不用重算，直接跳过。
  if (! skip_retarget) {
    ldpp_dout(op, 2) << "recalculating target" << dendl;
    ret = handler->retarget(op, &op, y);
    if (ret < 0) {
      return ret;
    }
    req->op = op;
  } else {
    ldpp_dout(op, 2) << "retargeting skipped because of SubOp mode" << dendl;
  }

  /* If necessary extract object ACL and put them into req_state. */
  // 把对象身上挂的 ACL 读出来存进请求上下文，
  // 后面查权限时直接用，不用再来回读。
  ldpp_dout(op, 2) << "reading permissions" << dendl;
  ret = handler->read_permissions(op, y);
  if (ret < 0) {
    return ret;
  }

  // 让这个操作自己先做点准备工作：解析子资源、取参数之类。
  ldpp_dout(op, 2) << "init op" << dendl;
  ret = op->init_processing(y);
  if (ret < 0) {
    return ret;
  }

  // 看看请求里带的操作组合合不合法，比如有些写操作不允许同时出现。
  ldpp_dout(op, 2) << "verifying op mask" << dendl;
  ret = op->verify_op_mask();
  if (ret < 0) {
    return ret;
  }

  /* Check if OPA is used to authorize requests */
  // 如果部署方配了 OPA 外部授权，这里再问一次外部策略服务；没配就跳过。
  if (s->cct->_conf->rgw_use_opa_authz) {
    ret = rgw_opa_authorize(op, s);
    if (ret < 0) {
      return ret;
    }
  }

  // 关键一步：查当前用户到底有没有权限干这件事。
  // 里面那对 span 只是给追踪系统记耗时，跟逻辑无关。
  ldpp_dout(op, 2) << "verifying op permissions" << dendl;
  {
    auto span = tracing::rgw::tracer.add_span("verify_permission", s->trace);
    std::swap(span, s->trace);
    ret = op->verify_permission(y);
    std::swap(span, s->trace);
  }
  if (ret == -EACCES || ret == -EPERM || ret == -ERR_AUTHORIZATION) {
    // system requests may impersonate another user/role for permission checks
    // so only rely on is_admin() to override permissions
    // 权限不够时，只有管理员身份能强行放行。
    // （系统内部请求有时会冒充别的用户来查权限，所以这里只认 is_admin，不能信别的身份。）
    if (s->auth.identity->is_admin()) {
      dout(2) << "overriding permissions due to admin operation" << dendl;
    } else {
      return ret;
    }
  } else if (ret < 0) {
    // other errors are not overridden as they might be invalid input
    // 其他错误不是权限问题，多半是请求本身不合法，不放过。
    return ret;
  }

  // 检查参数合不合法，比如 range 范围、partNumber 对不对。
  ldpp_dout(op, 2) << "verifying op params" << dendl;
  ret = op->verify_params();
  if (ret < 0) {
    return ret;
  }

  // 执行前的小钩子，具体操作想干啥自己在这里做。
  ldpp_dout(op, 2) << "pre-executing" << dendl;
  op->pre_exec();

  // 这里再按用户/桶的速率做一次限流，超了就直接回 429（请求太多）。
  ldpp_dout(op, 2) << "check rate limiting" << dendl;
  if (rate_limit(driver, s)) {
    return -ERR_RATE_LIMITED;
  }
  // 前面全过了，终于开始干正事：真正读写对象、跟 RADOS 打交道。
  // 这就是各个具体操作（RGWGetObj/RGWPutObj 等）自己实现的 execute()。
  ldpp_dout(op, 2) << "executing" << dendl;
  {
    auto span = tracing::rgw::tracer.add_span("execute", s->trace);
    std::swap(span, s->trace);
    op->execute(y);
    std::swap(span, s->trace);
  }

  // 活干完了，把结果组织成 HTTP 响应（状态码、响应头、body）发给客户端。
  ldpp_dout(op, 2) << "completing" << dendl;
  op->complete();

  return 0;
}

/**
 * RGW 请求处理主入口：REST 路由选出 handler/RGWOp，鉴权、调度后交
 * rgw_process_authenticated 执行，最后统一收尾（日志/lua/回填结果）。
 *
 * 任一步失败走 abort_early 提前回错误响应。
 */
int process_request(const RGWProcessEnv& penv,
                    RGWRequest* const req,
                    const std::string& frontend_prefix,
                    RGWRestfulIO* const client_io,
                    optional_yield yield,
		    rgw::dmclock::Scheduler *scheduler,
                    string* user,
                    ceph::coarse_real_clock::duration* latency,
                    int* http_ret)
{
  // 初始化客户端 IO（beast 流已完成 HTTP 解析，这里就绪读写接口）。
  int ret = client_io->init(g_ceph_context);
  rgw::sal::Driver* driver = penv.driver;
  // 生成本次请求的交易 id（跨 zone 唯一，日志/追踪用）。
  auto trans_id = driver->zone_unique_trans_id(req->id);
  dout(1) << "====== starting new request req=" << hex << req << dec
          << " request_id=" << trans_id << " =====" << dendl;
  // 请求数计数。
  perfcounter->inc(l_rgw_req);

  // 请求环境（HTTP 头/查询参数解析结果）。
  RGWEnv& rgw_env = client_io->get_env();

  // req_state：一次请求的全部上下文（用户/bucket/对象/错误码等）。
  req_state rstate(g_ceph_context, penv, &rgw_env, req->id);
  req_state *s = &rstate;

  // 挂上当前生效的限流规则（用户/桶级限流数据来源）。
  s->ratelimit_data = penv.ratelimiting->get_active();

  // 先造一个空用户对象占位；verify_requester 成功后才填真实身份。
  std::unique_ptr<rgw::sal::User> u = driver->get_user(rgw_user());
  s->set_user(u);

  // IO 初始化失败：直接回错误，不进入路由。
  if (ret < 0) {
    s->cio = client_io;
    abort_early(s, nullptr, ret, nullptr, yield);
    return ret;
  }

  // 登记请求标识（req_id/交易 id/host_id）和协程上下文，供全链日志使用。
  s->req_id = driver->zone_unique_id(req->id);
  s->trans_id = trans_id;
  s->host_id = driver->get_host_id();
  s->yield = yield;

  RGWOp* op = nullptr;
  int init_error = 0;
  bool should_log = false;
  RGWREST* rest = penv.rest;
  RGWRESTMgr *mgr;
  bool is_health_request = false;
  // 重点调用：REST 路由——按 URL/方法选出 handler（S3/Swift/管理 API 各一套）。
  RGWHandler_REST *handler = rest->get_handler(driver, s,
                                               *penv.auth_registry,
                                               frontend_prefix,
                                               client_io, &mgr, &init_error);
  rgw::dmclock::SchedulerCompleter c;

  if (init_error != 0) {
    abort_early(s, nullptr, init_error, nullptr, yield);
    goto done;
  }
  ldpp_dout(s, 10) << "handler=" << typeid(*handler).name() << dendl;

  should_log = mgr->get_logging();

  // 重点调用：handler 内按方法+资源选出具体操作对象（RGWPutObj/RGWGetObj...）。
  ldpp_dout(s, 2) << "getting op " << s->op << dendl;
  op = handler->get_op();
  if (!op) {
    abort_early(s, NULL, -ERR_METHOD_NOT_ALLOWED, handler, yield);
    goto done;
  }
  // dmclock 调度（限流/优先级排队）；EAGAIN 转 429。
  std::tie(ret,c) = schedule_request(scheduler, s, op);
  // 调度被拒（限流/拒绝服务）：回错误。
  if (ret < 0) {
    if (ret == -EAGAIN) {
      ret = -ERR_RATE_LIMITED;
    }
    ldpp_dout(op,0) << "Scheduling request failed with " << ret << dendl;
    abort_early(s, op, ret, handler, yield);
    goto done;
  }
  // op 回填进请求对象并记录操作类型（读/写/删除等，日志分类用）。
  req->op = op;
  ldpp_dout(op, 10) << "op=" << typeid(*op).name() << " " << dendl;
  s->op_type = op->get_type();

  try {
    // 重点调用：验明请求者身份（S3 签名/Swift token/匿名）。
    ldpp_dout(op, 2) << "verifying requester" << dendl;
    ret = op->verify_requester(*penv.auth_registry, yield);
    if (ret < 0) {
      dout(10) << "failed to authorize request" << dendl;
      abort_early(s, op, ret, handler, yield);
      goto done;
    }

    /* FIXME: remove this after switching all handlers to the new authentication
    * infrastructure. */
    // 兼容旧鉴权体系的 handler：把老 authinfo 补转成新 identity 结构。
    if (nullptr == s->auth.identity) {
      auto result = rgw::auth::transform_old_authinfo(
	  op, yield, driver, s->user.get());
      if (!result) {
	abort_early(s, op, result.error(), handler, yield);
	goto done;
      }
      s->auth.identity = std::move(result).value();
    }

    ldpp_dout(op, 2) << "normalizing buckets and tenants" << dendl;
    // 重点调用：解析并规范化 bucket/tenant/对象名。
    ret = handler->postauth_init(yield);
    if (ret < 0) {
      dout(10) << "failed to run post-auth init" << dendl;
      abort_early(s, op, ret, handler, yield);
      goto done;
    }

    // 被挂起的用户（欠费/封禁）：拒绝一切请求。
    if (s->user->get_info().suspended) {
      dout(10) << "user is suspended, uid=" << s->user->get_id() << dendl;
      abort_early(s, op, -ERR_USER_SUSPENDED, handler, yield);
      goto done;
    }

  // 健康检查请求不跑 lua 脚本。
  is_health_request = (op->get_type() == RGW_OP_GET_HEALTH_CHECK);
  {
    s->trace_enabled = tracing::rgw::tracer.is_enabled();
    if (!is_health_request) {
      // lua preRequest 钩子：用户脚本可在业务执行前拦截（返回 -EPERM 即拒绝）。
      auto [lua_script, rc] = rgw::lua::read_script_or_bytecode(s, penv.lua.manager.get(),
						  s->bucket_tenant, s->yield,
						  rgw::lua::context::preRequest);
      if (rc == -ENOENT) {
        // 没装脚本：正常放行。
      } else if (rc < 0) {
        // 读脚本失败只告警，不阻断请求。
        ldpp_dout(op, 5) <<
          "WARNING: failed to execute pre request script. "
          "error: " << rc << dendl;
      } else {
        int script_return_code = 0;
        rc = rgw::lua::request::execute(rest, penv.olog.get(), s, op, lua_script, script_return_code);

        if (rc < 0) {
          ldpp_dout(op, 5) <<
            "WARNING: failed to execute pre request script. "
            "error: " << rc << dendl;
        }
        // 脚本返回 -EPERM：按脚本意愿拒绝本请求。
        if (script_return_code == -EPERM) {
          abort_early(s, op, script_return_code, handler, yield);
          goto done;
        }
      }
    }
  }
    // 开一条分布式追踪链（trace 未开启则为空操作）。
    s->trace = tracing::rgw::tracer.start_trace(op->name(), s->trace_enabled);
    s->trace->SetAttribute(tracing::rgw::TRANS_ID, s->trans_id);

    ret = rgw_process_authenticated(handler, op, req, s, yield, driver);
    // 重点调用：认证后的主流程——verify_permission + op->execute（真正的读写）。
    if (ret < 0) {
      abort_early(s, op, ret, handler, yield);
      goto done;
    }
  } catch (const ceph::crypto::DigestException& e) {
    dout(0) << "authentication failed" << e.what() << dendl;
    abort_early(s, op, -ERR_INVALID_SECRET_KEY, handler, yield);
  }

done:
  // 收尾段：trace 属性、lua postRequest 脚本、完成响应、写访问/桶日志。
  if (op) {
    if (s->trace) {
      s->trace->SetAttribute(tracing::rgw::OP_RESULT, op->get_ret());
      s->trace->SetAttribute(tracing::rgw::HOST_ID, driver->get_host_id());

      if (!rgw::sal::User::empty(s->user)) {
        s->trace->SetAttribute(tracing::rgw::USER_ID, s->user->get_id().id);
      }
      if (!rgw::sal::Bucket::empty(s->bucket)) {
        s->trace->SetAttribute(tracing::rgw::BUCKET_NAME, s->bucket->get_name());
      }
      if (!rgw::sal::Object::empty(s->object)) {
        s->trace->SetAttribute(tracing::rgw::OBJECT_NAME, s->object->get_name());
      }
    }
    if (!is_health_request) {
      // lua postRequest 钩子：业务执行完的后处理脚本（结果改写/通知等）。
      auto [lua_script, rc] = rgw::lua::read_script_or_bytecode(s, penv.lua.manager.get(),
                                                  s->bucket_tenant, s->yield,
                                                  rgw::lua::context::postRequest);
      if (rc == -ENOENT) {
        // no script, nothing to do
      } else if (rc < 0) {
        // 读脚本失败只告警。
        ldpp_dout(op, 5) <<
          "WARNING: failed to read post request script. "
          "error: " << rc << dendl;
      } else {
        rc = rgw::lua::request::execute(rest, penv.olog.get(), s, op, lua_script);
        if (rc < 0) {
          ldpp_dout(op, 5) <<
            "WARNING: failed to execute post request script. "
            "error: " << rc << dendl;
        }
      }
    }
  }

  // 收尾响应：flush 缓冲、发送尾部（chunked 结束标记）等。
  try {
    client_io->complete_request();
  } catch (rgw::io::Exception& e) {
    // 完成失败多为连接已断，只记日志并修正队列计数。
    dout(0) << "ERROR: client_io->complete_request() returned "
            << e.what() << dendl;
    perfcounter->inc(l_rgw_qlen, -1);
    perfcounter->inc(l_rgw_qactive, -1);
  }
  // 写 ops 访问日志（S3 打开时含对象访问明细）。
  if (should_log) {
    rgw_log_op(rest, s, op, penv.olog.get());
  }

  // S3 桶日志（server access logging）：按桶配置记录本请求。
  if (op && op->always_do_bucket_logging()) {
    std::ignore = rgw::bucketlogging::log_record(driver,
        rgw::bucketlogging::LoggingType::Standard,
        s->object.get(),
        s,
        op->canonical_name(),
        "",
        (s->src_object ? s->src_object->get_size() : (s->object ? s->object->get_size() : 0)),
        op,
        yield,
        true,
        false);
  }

  // 回填结果给调用方（前端记访问日志用）：HTTP 状态码/用户名/耗时。
  if (http_ret != nullptr) {
    *http_ret = s->err.http_ret;
  }
  int op_ret = 0;

  if (user && !rgw::sal::User::empty(s->user.get())) {
    *user = s->user->get_id().to_str();
  }

  if (op) {
    op_ret = op->get_ret();
    ldpp_dout(op, 2) << "op status=" << op_ret << dendl;
    ldpp_dout(op, 2) << "http status=" << s->err.http_ret << dendl;
  } else {
    ldpp_dout(s, 2) << "http status=" << s->err.http_ret << dendl;
  }

  const auto lat = s->time_elapsed();
  if (latency) {
    *latency = lat;
  }
  dout(1) << "====== req done req=" << hex << req << dec
          << " op=" << (op ? op->name() : "unknown")
          << " bucket=" << s->bucket_name
          << " status=" << op_ret
          << " http_status=" << s->err.http_ret
          << " latency=" << lat
          << " request_id=" << s->trans_id
          << " ======"
          << dendl;

  // 释放 handler/op 回对象池，返回最终错误码（成功为 0）。
  if (handler)
    handler->put_op(op);
  rest->put_handler(handler);

  return (ret < 0 ? ret : s->err.ret);
} /* process_request */
