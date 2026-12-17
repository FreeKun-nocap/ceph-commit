# rgw_sal.h 笔记

## struct rgw::sal::Bucket::ListResults

列桶操作返回给上层的结果打包。

### 属性说明

#### `std::vector<rgw_bucket_dir_entry> objs` — 本次列出的对象条目

从桶索引里读出来、经过过滤和排序的对象条目（含大小、修改时间、etag 等），按名字字典序排列。

#### `std::map<std::string, bool> common_prefixes` — 公共前缀

带分隔符列桶时，把同一"目录"下的对象折叠成的前缀集合；值恒为 true，纯粹当集合用。

#### `bool is_truncated{false}` — 结果是否被截断

"还有下一页"的标记。为 true 说明返回的只是其中一部分，上层会据此告诉客户端继续翻页。

#### `rgw_obj_key next_marker` — 下一页的起点

截断时给出下次列表应该从哪个 key 之后继续。
