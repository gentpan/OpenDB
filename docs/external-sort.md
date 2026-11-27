# 外部排序（实验接口）

实现日期：2026-11-12。解决流式 ORDER BY 超出排序缓冲就失败的问题。
默认关闭；没有改变现有物化 API 的总结果上限。分组与 DISTINCT 已有[排序式外部聚合](external-aggregation.md)，HashAggregate本身仍限内存。
这项功能是执行能力补齐，不构成快于 SQLite/DuckDB 的性能证据。

## 使用

```rust,no_run
use opendb::{Database, Result, SpillOptions, StreamOptions};
fn sorted(db: &mut Database) -> Result<()> {
    let mut options = StreamOptions::default();
    options.query.memory_budget = 1024 * 1024;
    options.query.max_buffered_rows = 4096;
    options.spill = Some(SpillOptions::default());
    let mut rows = db.stream_sql("SELECT id, country FROM events ORDER BY country, id", &[], options)?;
    while let Some(batch) = rows.next_batch()? { println!("{} rows", batch.len()); }
    Ok(())
}
```

SpillOptions：directory为已存在的可信父目录，默认OS临时目录；max_bytes默认1 GiB，至少48；merge_fan_in默认8，范围2..32。
使用 stream_sql / stream_prepared / query_stream，有 ORDER BY 的普通投影选择外部排序，聚合使用外部聚合；LIMIT 0、无排序普通扫描不创建临时文件。
全部输入能装入一个排序缓冲时仍在内存完成，不访问临时目录。

```sh
opendb stream app.odb 'SELECT id, country FROM events ORDER BY country, id' --spill
```

CLI --spill 仅适用于 stream，采用默认配额和临时父目录。输出仍是带完成标记的NDJSON。
C使用新增 odb_execute_stream_spill / odb_statement_stream_spill；旧 odb_stream_options 布局和函数行为不变。
额外的 odb_spill_options 可为NULL采用默认值，目录指针NULL/数值0也分别采用默认值。

## 运行协议

1. 在当前只读事务视图中扫描、过滤、投影，按行数/估算字节预算积累一个分段。
2. 对分段进行可取消排序，写入带版本/CRC的私有临时run。
3. 同层达到fan-in时归并并提升一层，避免保存随输入规模线性增长的run元数据。
4. 分组归并最多打开fan-in个输入与一个输出，内存不足时减小fan-in；完成后删除输入run。
5. 最后形成一个有序run，分批读取并应用OFFSET/LIMIT。正常完成、提前结束和常规错误/取消释放所拥有的目录。

层数最多64，每层未合并run少于fan-in；不同时打开全部临时文件。
memory_budget约束初始排序缓冲与归并头的估算字节，max_buffered_rows也限制归并头数。
若连两个run的最大行估算都放不下，会显式报错；增大内存/行数预算后再试，不承诺极小预算能排序任意宽行。
IO缓冲、一个待输出行、解码帧、源批次、页访问集合和调用者持有的结果不都在预算内；它不是总RSS上限。

max_bytes统计该查询所有阶段的run文件逻辑字节，包含聚合摘要、合并输出与尚未删除的输入，归并峰值可能接近有效数据两倍。
不统计目录、文件系统块/元数据和其他查询的磁盘占用；不是文件系统级硬配额。
超配额、磁盘/权限错误、校验失败均返回错误。不会关闭持久性或修改主数据库以换取继续运行。

开启此路径时首先完整扫描/分段/归并，再按LIMIT读取最终文件；目前不在此路径保留Top-K优化。
未开启spill的既有Top-K路径保留。不能据此假定 --spill 会加快小LIMIT查询。
聚合先采用排序式外部聚合，有 ORDER BY 时再执行外部排序；各阶段共享磁盘配额，详见 external-aggregation.md。

## 临时文件隔离与清理

每查询在父目录内以原子create创建新子目录，Unix权限0700；run用create_new创建，权限0600。
只删除自己创建的目录，不扫描删除其他查询、进程或调用者的文件。父目录和活动查询路径不应被外部程序修改。
正常完成时显式关闭reader并清理，清理失败会报错；Drop/取消/报错路径也会尽力清理。
权限/介质错误、进程abort/SIGKILL或断电可能留下目录，当前没有自动清扫遗留目录的后台任务。
临时run不做fsync、不参与WAL、不用于恢复。重新打开 .odb 不依赖这些文件，不能把临时数据当持久化副本。

## Run格式

以下仅是内部临时格式，不属于 .odb 格式兼容承诺。整数小端。

| 偏移 | 长度 | 字段 |
| --- | --- | --- |
| 0 | 8 | ODBSRT01 |
| 8 | 4 | Version=1 |
| 12 | 2 | Column count |
| 14 | 2 | Reserved=0 |
| 16 | 8 | Row count |
| 24 | 8 | 最大行估算内存字节 |
| 32 | 8 | 查询内run ID |
| 40 | 4 | Reserved=0 |
| 44 | 4 | 前44字节CRC32C |

随后每条记录：payload_length(u32)、CRC32C(u32)、ROW1 payload。
记录CRC覆盖 length 的4字节和payload；单个编码payload最多16 MiB，且不能超过run声明的最大行内存。
读取先检查文件长度、头/ID/计数/版本/列数，再检查长度上限、CRC、行类型/NULL约束与排序输入顺序。
截断、额外尾部、校验或Schema错误不静默忽略。CRC只检测意外损坏，不是认证或加密。

## 验证范围

多级/多趟排序，NULL/升降序/多列/浮点负零/BLOB，跨列段、OFFSET/LIMIT、聚合后排序；
小排序不落盘，提前drop、生成run时取消、输出时取消、配额不足、无效目录、归并内存不足、临时记录损坏与清理。
实际C客户端验证普通/预备外部排序、取消、配额和目录回收；SQL差异驱动增加两种外部排序模式。
尚无长时间外部排序压力认证、真实磁盘满故障穷举或跨库速度结论。
