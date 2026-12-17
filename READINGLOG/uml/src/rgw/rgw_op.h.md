# rgw_op.h 笔记

## class RGWListBucket

列桶（ListObjects）请求的基类：保存请求参数，执行时从桶索引读出对象和公共前缀，把结果和翻页信息留给子类组织响应。

### 属性说明

#### `bool is_truncated{false}` — 本次列表结果是否被截断

标记"还没列完，后面还有"。为 true 时响应里的 IsTruncated 为 true，客户端需要带上 next_marker 再请求一次；常见原因：结果数达到上限、某个索引分片的数据被截断、公共前缀占满了名额。为 false 不一定表示桶真的列完了——碰到结束 marker、越过指定命名空间等主动收尾的情况也是 false。

#### `rgw_obj_key next_marker` — 下一页的起点

和 is_truncated 成对使用：截断时告诉客户端下次从哪个 key 之后接着列。

## class RGWListBucketMultiparts

列出进行中的多段上传（ListMultipartUploads）的基类：保存请求参数，执行时读出 upload 列表和公共前缀。

### 属性说明

#### `bool is_truncated` — 分片上传列表是否还有下一页

标记还有没有更多 upload。为 true 时，响应会给出 next_marker_key / next_marker_upload_id，客户端带着它们再请求一次。
