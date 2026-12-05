// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_putobj.h"

namespace rgw::putobj {

/**
 * 按固定 chunk 大小攒数据：不足一块的先留着，
 * 攒满一块就交给下游（RadosWriter）写一次。
 */
int ChunkProcessor::process(bufferlist&& data, uint64_t offset)
{
  // chunk 里存着上次没发走的余数；offset 对应"已交付给这条链的字节数"，
  // 实际可写位置要减掉还缓存着的这部分。
  ceph_assert(offset >= chunk.length());
  uint64_t position = offset - chunk.length();

  // 空块 = 收尾。
  const bool flush = (data.length() == 0);
  if (flush) {
    // 余数不足一块也发出去，别留着。
    if (chunk.length() > 0) {
      int r = Pipe::process(std::move(chunk), position);
      if (r < 0) {
        return r;
      }
    }
    // 再把收尾信号往下传。
    return Pipe::process({}, offset);
  }
  // 新数据先拼到余数后面。
  chunk.claim_append(data);

  // write each full chunk
  // 攒够一整块就切出来写一次。
  while (chunk.length() >= chunk_size) {
    bufferlist bl;
    chunk.splice(0, chunk_size, &bl);

    // 重点调用：交给下游真正写（RadosWriter 会在这里发 aio 写请求）。
    int r = Pipe::process(std::move(bl), position);
    if (r < 0) {
      return r;
    }
    position += chunk_size;
  }
  // 剩下的不足一块，留着等下次。
  return 0;
}


/**
 * 按 stripe（段）切分数据：数据越过当前段的边界时，
 * 先填满当前段、切出下一段，再把剩下的数据继续往下传。
 */
int StripeProcessor::process(bufferlist&& data, uint64_t offset)
{
  // offset 是对象内的逻辑偏移，必须落在当前段范围内。
  ceph_assert(offset >= bounds.first);

  // 空块 = 收尾：转成段内偏移后交给下游收尾。
  const bool flush = (data.length() == 0);
  if (flush) {
    return Pipe::process({}, offset - bounds.first);
  }

  // 当前段还能装多少。
  auto max = bounds.second - offset;
  // 数据超出当前段：一段一段地填、切、继续。
  while (data.length() > max) {
    if (max > 0) {
      bufferlist bl;
      data.splice(0, max, &bl);

      // 填满当前段的剩余部分（段内偏移）。
      int r = Pipe::process(std::move(bl), offset - bounds.first);
      if (r < 0) {
        return r;
      }
      offset += max;
    }

    // flush the current chunk
    // 告诉下游"这段结束了"。
    int r = Pipe::process({}, offset - bounds.first);
    if (r < 0) {
      return r;
    }
    // generate the next stripe
    // 重点调用：生成下一段（新的 stripe 对象 + 段的起止位置）。
    uint64_t stripe_size;
    r = gen->next(offset, &stripe_size);
    if (r < 0) {
      return r;
    }
    ceph_assert(stripe_size > 0);

    bounds.first = offset;
    bounds.second = offset + stripe_size;

    max = stripe_size;
  }

  // 剩下的不足一段：直接传给下游，别在这里提前 flush。
  if (data.length() == 0) { // don't flush the chunk here
    return 0;
  }
  return Pipe::process(std::move(data), offset - bounds.first);
}

} // namespace rgw::putobj
