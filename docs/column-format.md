# 列段格式与当前边界

已实现不可变列段、typed column vectors 和批量聚合基础，属于 M4 的部分基础设施。
已有完整分析快照的持久化清单与自动查询路由，见 hybrid-snapshots.md。
已支持官方 lz4_flex 安全 block 编解码实现的 LZ4 列段压缩，尚未支持 Zstd。
没有行列自动迁移、MVCC可见性水位或 Compaction。
列段是独立快照对象，不替代 Heap 中的活记录；不能把两份数据直接相加。

## 公共接口

`Database::write_column_segment(table, rows)` 在当前/自动事务内创建段，返回 `ColumnSegment { anchor, table_id }`。
`read_column_segment(table, handle)` 校验归属、链表、编码与表结构并返回 ColumnBatch。
每段 0..2048 行、1..256 列，编码与展开值总字节预算各为 16 MiB。
事务仍受 4096 暂存页限制；接近 16 MiB 的段可能因描述页/分块头开销而先触及事务限制。

独立段句柄由调用者保存；refresh_column_snapshot 发布的完整表快照由 Catalog 引用 CSP1 清单。回滚使未提交句柄失效，段创建后不可变。
删除段与回收空间尚未实现，不应把反复创建分析快照作为生产更新策略。

## 页格式

所有页面仍使用 storage-format.md 定义的 32-byte 外层封装与 CRC32C。
以下偏移均相对于 payload。所有整数小端。

未压缩 Manifest（page kind 7，`CMD1`，36 bytes，旧格式继续可读）：

| 偏移 | 长度 | 字段 |
| --- | --- | --- |
| 0 | 4 | `CMD1` |
| 4 | 8 | Table ID |
| 12 | 4 | Row Count |
| 16 | 2 | Column Count |
| 18 | 2 | Reserved = 0 |
| 20 | 8 | 完整段编码长度 |
| 28 | 8 | 首个 data page ID |

压缩 Manifest（同为 page kind 7，`CMD2`，52 bytes）：

| 偏移 | 长度 | 字段 |
| --- | --- | --- |
| 0 | 4 | `CMD2` |
| 4 | 8 | Table ID |
| 12 | 4 | Row Count |
| 16 | 2 | Column Count |
| 18 | 2 | Reserved = 0 |
| 20 | 8 | 压缩 block 长度 |
| 28 | 8 | 首个 data page ID |
| 36 | 2 | Compression Format Version = 1 |
| 38 | 1 | Codec = 1，标准 LZ4 raw block |
| 39 | 1 | Reserved = 0 |
| 40 | 8 | 展开后的 SEG1 长度 |
| 48 | 4 | 展开后 SEG1 全部字节的 CRC32C |

CMD2 将整个 SEG1 字节序列作为单个 LZ4 block 压缩，不使用 LZ4 Frame 或预置字典。
写入先完成原有 Delta、Dictionary、Bit Packing，再尝试 block 压缩。
只有压缩 block 长度加 16-byte 新增元数据仍小于原 SEG1，且占用的数据页数更少，才选择 CMD2；
小段或不可压缩数据保持 CMD1。两种 manifest 均占一页，页数条件使实际文件占用减少。
格式与选择规则不改变 SEG1 内部编码、不可变段、事务回滚或快照发布协议。

持久化 CMD2 必须在同一事务中设置数据库 required feature bit `0x4`，与页面一起进入 WAL 并提交；
回滚不发布该功能位。无法识别 `0x4` 的旧引擎必须拒绝打开，避免写入不支持的格式。
该功能位提交后不降级；即使后续写入选择 CMD1，仍保留已有能力要求。

读取时先验证版本、codec、reserved、0..2048 行、1..256 列及长度。
压缩长度必须为 1..16 MiB，展开长度必须为 10..16 MiB，且压缩长度加 16 小于展开长度。
所有检查在分配解压输出缓冲区和读取分块前完成。
解码器启用 safe-decode 和 checked-decode，将输出限制在预先验证的缓冲区，
拒绝非法 offset、截断输入与超出输出长度的 block。
随后检查实际展开长度、展开 CRC32C、SEG1 自身的行列数、类型与值展开预算。
外层页面 CRC32C 同时保护 manifest 和压缩分块。

Data page（page kind 6）：

| 偏移 | 长度 | 字段 |
| --- | --- | --- |
| 0 | 4 | `CCD1` |
| 4 | 8 | Manifest/anchor Page ID |
| 12 | 4 | Chunk Index，0 起连续 |
| 16 | 8 | Next Page，尾页为 0 |
| 24 | 2 | Chunk Byte Length，1..4036 |
| 26 | 2 | Reserved = 0 |
| 28 | 可变 | Chunk Bytes |

CMD1 的 Chunk Bytes 是 SEG1 字节，CMD2 则是 LZ4 block 字节。
非尾页必须装满 4036 bytes。读取检查所有权、序号、重复页、声明长度对应的最大页数、
总字节数与外层 CRC。块头、页类型与链表规则保持不变。

## 段与列向量编码

完整数据：`SEG1` + row_count(u32) + column_count(u16)，然后逐列写 `encoded_length(u32) + encoded_column`。
列编码：type_tag(u8) + codec(u8) + validity bitmap + encoded non-NULL values。
类型标签与 ROW1 相同。Validity 的低位对应靠前行，长度 ceil(rows/8)，尾部无效位必须为零。

| Codec | 类型 | 编码 |
| --- | --- | --- |
| 0 | INTEGER / FLOAT | 每个有效值 8 bytes，小端，浮点保留原始 bits |
| 0 | TEXT / BLOB | 每个有效值 u32 长度 + bytes |
| 1 | INTEGER | 首有效值 i64，随后差值 ZigZag + u64 varint |
| 2 | TEXT | u32 字典数、长度前缀字符串、逐有效值 u32 字典索引 |
| 3 | BOOLEAN | 有效值紧密位打包，尾部无效位为零 |

整数差值无法用 i64 表示时回退 Plain。Delta 与字典编码仅在比 Plain 更小时采用。
Varint 最多 10 bytes，拒绝溢出与非最短表示；解码 checked_add 拒绝 Delta 溢出。
字典检查 UTF-8、唯一值、索引范围与展开预算，防止压缩数据被解码为无限大内存。

## 验证

覆盖所有支持类型、NULL、空向量、2048 行边界、整数极值回退、截断、padding、字典展开预算、跨页持久化与事务回滚。
实际 SQLite 差异脚本还验证同一份列段的过滤/分组结果。

LZ4 专项覆盖压缩后物理页数减少、不可压缩/小段回退、旧 CMD1 多页读取、CMD2 多页顺序与环检测、
未知版本/codec、解压分配前预算检查、实际展开长度错误、展开 CRC 错误、无效与截断 block，
以及已通过 LZ4/CRC 的数据仍必须通过 SEG1 类型检查。单独构造的标准 LZ4 字面量/匹配/offset 向量验证块格式。

依赖保存在 `vendor/lz4_flex`，来源是官方 PSeitz/lz4_flex Git tree
`0c027fd21e7e3545c5b409f11699ac0c6a680111`，上游 manifest 标称 0.14.0。
这是固定 GitHub 树快照，未经 crates.io 发布包身份校验。
保留原始 MIT LICENSE、原 manifest 及全部 src 字节，离线 manifest 关闭 frame 和上游开发依赖，
只启用 std、safe-encode、safe-decode、checked-decode，无第三方运行依赖。
`python3 tests/compatibility/check_lz4_vendor.py` 校验 17 份原文件的 Git blob SHA-1、长度及离线 manifest SHA-256。
本项目验证不代表已运行完整上游测试套件，也不代表已验证其他平台。
