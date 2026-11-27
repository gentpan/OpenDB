# 分析执行基础

当前提供绑定列编号的 Rust 批量算子，同时由 SQL 文本入口生成执行计划调用。
SQL Parser 已接入；代价Optimizer与Hash状态直接溢写仍未实现；流式查询已可选外部排序和排序式外部聚合。查询IR的Binder、规则访问选择及内存排序已实现，见query-planning.md。

## 输入路径

- `Database::aggregate_table` 优先使用有效的完整列快照，否则用 HeapCursor 按 1024 行读取并构建 typed ColumnBatch，避免物化整张 Heap 表。
- `HashAggregate::consume` 可以接收多个同 Schema 的 ColumnBatch。
- `read_column_segment` 可直接解码不可变段并交给同一聚合算子。
- HeapCursor 要求调用者维持稳定快照；公共 aggregate_table 在一个独占句柄的方法调用内完成，事务修改集对本次读保持稳定。

Heap 扫描通过 `visit_batch` 借用页内记录，`RowBatchBuilder` 直接把 ROW1 填入 typed 数组，省去每条记录的字节副本、`Vec<Value>` 与再次行转列。每批仍校验类型、NOT NULL、UTF-8、布尔编码、尾随字节和16 MiB逻辑展开预算；失败的构建器不能返回部分批次。完整列快照刷新也复用此路径。

列解码直接构建 typed 数组；字典文本以共享不可变字符串保存，过滤可借用文本比较，分组和去重可共享字典值。对外的 Value::Text 仍返回独立 String。
这不是完整 SIMD 或零拷贝执行器；Heap 仍需行转列，输出仍需物化。不能据此宣称达到 DuckDB 性能。

## 过滤

Predicate 支持列与字面量比较（=、!=、<、<=、>、>=）、IS NULL / IS NOT NULL、AND / OR / NOT。
计算三值 Truth，WHERE 只保留 TRUE。
比较严格同类型，文本按 Rust UTF-8 字符串序，BLOB 按字节序；不做隐式转换。
浮点非有限值的查询语义暂不支持并返回错误。表达式深度最多 64。

## 聚合

| 算子 | 语义 |
| --- | --- |
| CountStar | 计所有通过过滤的行 |
| Count(column) | 排除 NULL |
| CountDistinct(column) | 排除 NULL，跨 batch 去重 |
| SumInteger(column) | i64 求和，忽略 NULL，无有效输入返回 NULL，溢出报错 |

支持多列 GROUP BY，NULL 归入一个分组。浮点分组/去重仅支持有限值，正负零按相等处理。
无 GROUP BY 的空输入产生一行聚合结果：COUNT=0、SUM=NULL；有 GROUP BY 的空输入无结果行。
结果按分组键确定排序，便于检查；未来 SQL 的输出顺序仍应只由 ORDER BY 保证。

Schema 在每个 batch 验证，不允许输入类型中途变化；空表也验证列编号与过滤类型。

每个输入行只查一次分组表，再更新该组的全部聚合状态。全局/单列分组键使用内联状态，多列才分配键数组；文本键按内容比较与哈希，共享所有权不改变语义。COUNT(column) 只读取 NULL 位图，无需构造文本值。预算仍按逻辑键大小保守记账。

## 内存边界

HashAggregate 对分组状态和 DISTINCT 键进行保守字节记账。预算不足直接失败，算子失效，不返回部分结果。
此预算不等于进程 RSS 上限：不包括 batch、返回结果、HashMap 实际分配差异、HeapCursor 记录的已访问页集合、事务和缓存。
Hash聚合收尾仍物化预算内分组结果。流式入口可显式选择另一套排序式外部聚合，见external-aggregation.md；进程内存限制与准确内存跟踪待实现。
consume_with_cancellation / finish_with_cancellation 接受取消token，失效后不返回部分聚合。SQL结果流使用这些路径，见 streaming.md。

## 正确性对照

`tests/differential/sqlite_analytics.py` 对比同样 5000 条事件的：

1. Heap 流式过滤、国家 GROUP BY、COUNT/COUNT DISTINCT/SUM。
2. 持久化列段前 2048 行的同类聚合。
3. 空过滤结果的全局聚合。

另有查询绑定/排序分页/主键点查及快照路由对照，共9组。该脚本验证算子/IR，不计时。真实 SQL 文本另由 sqlite_sql.py 每种模式验证176次 SELECT。
