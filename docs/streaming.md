# 流式查询与协作取消

实现日期：2026-11-12。当前单句柄模型，不是 MVCC 或并发读取。
流式查询借用当前数据库/事务视图；无需先把全部扫描结果收集到 Vec。

## Rust 接口

| 接口 | 行为 |
| --- | --- |
| query_stream(Query, parameters, StreamOptions) | 绑定 IR，创建只读游标 |
| stream_sql(sql, parameters, options) | 只接受一条 SELECT，其他语句拒绝且不执行 |
| stream_prepared(statement, parameters, options) | 重用 AST，绑定当前 Catalog/事务与访问路径 |
| QueryStream::columns / access_path | 输出列元数据、选中的访问路径 |
| QueryStream::next_batch | Result<Option<Vec<Vec<Value>>>>，返回拥有数据的非空批次；None为结束 |
| CancellationToken::new / clone / cancel | 共享线程安全、只置位的取消标志；取消后须为新查询创建新 token |

```rust,no_run
use opendb::{CancellationToken, Database, Result, StreamOptions, Value};
fn scan(db: &mut Database) -> Result<()> {
    let token = CancellationToken::new();
    // token.clone() 可以交给另一个线程，在需要时调用 cancel()。
    let mut rows = db.stream_sql(
        "SELECT id, country FROM events WHERE id >= ?",
        &[Value::Integer(0)],
        StreamOptions { batch_rows: 256, cancellation: token, ..Default::default() },
    )?;
    while let Some(batch) = rows.next_batch()? {
        for row in batch { println!("{row:?}"); }
    }
    Ok(())
}
```

创建游标时绑定/验证元数据，首次 next_batch 才执行扫描或阻塞计划。
借用期间不能通过同一 Database 修改数据、提交或回滚；Rust 借用检查器保证这一点。
返回的行和值由调用者拥有，可在游标/数据库释放后继续使用。提前 drop 游标终止读取，数据库可继续使用。
不支持在保持游标继续可用的同时写入，也不提供历史版本快照隔离。

## 计划与内存

| 计划 | 行为与限制 |
| --- | --- |
| 无 ORDER BY 的普通投影 | 1024行输入批次过滤/投影，跨批维护 OFFSET/LIMIT，按输出预算分批返回 |
| 主键点查/范围/Empty | 延迟定位、跨叶按批读取，保留完整剩余谓词、空输入和 NULL 语义 |
| 当前列快照 | 直接读取持久化列批次，跨段维护分页 |
| ORDER BY | 默认预算内排序/Top-K；spill选项可使用外部排序。两者首次产出前均需处理完整输入 |
| GROUP BY/聚合 | 默认预算内Hash；spill选项使用排序式外部聚合，首批前完成各聚合扫描与摘要合并 |

StreamOptions 默认 batch_rows=1024，允许1..2048，实际行数再受 query.max_buffered_rows 限制。
无排序扫描的 memory_budget 与 max_buffered_rows 限制每个输出批次，因此总结果可超过它们。
相邻行超出批次字节预算时在下一批重试；单行本身超预算时返回错误，不无限重试。
默认排序/聚合仍使用 QueryOptions 对完整阻塞状态及保留结果的限制。可选外部路径把预算用于分段、归并头和单行，见 external-sort.md、external-aggregation.md；HashAggregate本身仍限内存。Top-K 在可容纳 OFFSET+LIMIT 时减少保留行。
原有 execute/query 继续完整物化并保留原来的总结果上限，没有把这些接口偷偷改成不限内存。

预算是估算记账，不是总 RSS：源列段、缓存、事务修改集、访问页集合、临时对象及调用者保留的批次不全计入。
调用者若把全部批次再次收集到 Vec，仍会占用完整结果的内存。

## 取消与错误

取消在批次、扫描行、聚合行、聚合收尾和排序堆操作之间检查，返回 Error::Cancelled。
可取消排序使用原地堆排序；普通物化查询仍沿用原排序路径。
取消不通过 panic 或改变比较器顺序来中断排序，不返回半排序结果。
系统 I/O、单个值的哈希/复制、列段解码等不会被强制打断；没有硬性取消延迟承诺或超时功能。
查询已到终态后收到取消不会撤回成功。

出错时丢弃当前未返回批次和游标内部缓冲，后续 next_batch 返回游标已失败错误；应 drop 游标。
已经返回的批次无法撤回，调用者须等待正常结束才把整个结果视为完整。
取消/读取错误不会自动回滚此前显式事务中的写入，也不会把正常连接标记成提交 I/O 失败。
数据损坏会显式报错，不以静默换用另一存储路径隐藏损坏。

## C ABI

odb_execute_stream / odb_statement_stream 通过 odb_stream_options 指定回调、上下文、批次和预算。
数值字段0表示默认值；callback必须非NULL，cancellation可为NULL（创建新token）。
odb_cancellation_create / cancel / free 管理取消句柄；cancel可从另一线程调用，活动调用期间不能释放token。
取消状态码为 ODB_CANCELLED=7；其他既有状态码与结构体布局未变。

回调的 const odb_result* 仅在回调期间借用，禁止 result_free；列名 bytes 同样在回调返回后失效。
odb_result_row 克隆独立行，使用后须 row_free，可跨回调或数据库生命周期持有。
回调返回0继续，非0表示成功提前停止。delivered_rows统计已完成回调收到的行，出错时也保留此前计数。
回调不能重入/关闭数据库、释放正在使用的语句/token、unwind或longjmp；独立结果/行访问和取消调用允许。
完整示例：examples/c/streaming.c。

## CLI NDJSON

```sh
opendb stream app.odb 'SELECT id, country FROM events'
```

逐行 JSON：先输出 columns；随后每批一个 rows 对象；成功关闭后最后输出 done=true、row_count。
空结果只有列头与完成标记。没有完成标记或退出码非0代表不完整，不能仅因已有行就认为成功。
支持 `-` 从 stdin 读取一条 SQL；只接受 SELECT。写 stdout 出错按 I/O 错误退出。
CLI stream 支持 --spill 开启默认外部排序及聚合，见 external-sort.md、external-aggregation.md。CLI没有安装协作式 Ctrl-C 处理器；取消token接口用于 Rust/C 调用者。

## 已验证

低输出预算下读取5000行、跨1024行/列段的过滤分页、主键/空/全局空聚合、Top-K与完整排序一致，
单行超预算、提前停止、跨线程取消保留事务、延迟启动、后续页面损坏、可取消排序中途退出、C回调生命周期。
SQLite脚本增加流式和预备流式模式，每种模式445个驱动步骤、176次SELECT，含Heap与重开后的列快照。
差异驱动为了JSON比较会收集输出；这不是应用流式读取的内存基准。
