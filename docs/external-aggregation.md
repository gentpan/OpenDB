# 磁盘聚合（实验接口）

流式查询显式设置 `StreamOptions.spill` 后，GROUP BY 与 COUNT/COUNT DISTINCT/整数 SUM
使用排序式外部聚合。不要求所有分组或一个巨大 DISTINCT 集合同时装入内存。
默认未开启的 HashAggregate、aggregate_table 和物化 execute/query 保持原有预算限制。

```sh
opendb stream events.odb 'SELECT country,COUNT(*),COUNT(DISTINCT visitor) FROM events GROUP BY country ORDER BY country' --spill
```

Rust 使用 stream_sql、stream_prepared 或 query_stream；C 使用已有两个 `_stream_spill` 入口。
没有 ORDER BY 的聚合也采用此路径。普通无排序投影继续直接扫描，LIMIT 0 不创建文件。
SpillOptions 的目录、峰值逻辑字节配额和归并 fan-in 见 [外部排序](external-sort.md)。

## 执行协议

1. 每个聚合独立扫描同一个稳定事务视图并执行原过滤条件。分组键编码成一个内部 BLOB，
   再带上待聚合值与输入行序号，复用有界分段和多趟外部排序。
2. COUNT 与 SUM 按组键、输入序号排序。SUM 保留各组原输入顺序，继续逐行 checked i64 相加；
   中间溢出即报错。COUNT 排除 NULL；COUNT(*) 计所有过滤后的行。
3. DISTINCT 按组键、规范化值、输入序号排序，每组只记前一个有效值和计数，排除 NULL。
   分组/DISTINCT 中浮点正负零统一为正零，非有限值明确拒绝。普通 COUNT 浮点不要求值有限。
4. 每轮生成组键及聚合值的摘要文件。多聚合逐对归并摘要，验证组键及行数一致，
   避免按聚合数同时打开大量文件。摘要数量、最大行估算和 CRC 在文件收尾时回写。
5. 最后映射输出列；有 ORDER BY 时再次外部排序，无排序时直接写输出 run，
   分批应用 OFFSET/LIMIT。空全局聚合保留 COUNT=0、SUM=NULL；空分组没有结果行。

首次产出前仍需完成全部聚合，是阻塞计划。没有 ORDER BY 时不保证输出顺序。
每个聚合分别扫描与排序，聚合多时读放大和临时 IO 较高；目前没有共享聚合排序、Hash 分区溢写或代价优化。
该功能解决容量边界，不证明查询比 SQLite 或 DuckDB 快。

## 资源与失败边界

同一查询的输入 run、摘要、摘要归并输出与最终排序共享一个磁盘字节配额，包含尚未删除的输入文件。
正常结束、提前 drop、取消与错误只清理该查询拥有的目录。
临时文件无 fsync，不属于 WAL/恢复；进程强杀可能留下目录，主数据库不依赖它们。

内存预算限制记账的排序缓冲、归并头与单个组键/摘要/结果行；两路摘要归并需同时容纳两个最大输入行。
一个过宽分组键、组摘要或输出行放不下时仍返回错误。批次、IO缓冲、解码临时对象、页访问集合、
事务和调用者持有的结果不全在预算内，因此不是总 RSS 上限。

取消在扫描行、排序操作、归并及输出循环之间检查；IO/解码不能被强制中断。
失败的游标不能继续；此前显式事务修改保留。已经交给调用者的批次不能撤回，须等待正常结束确认完整结果。

## 已验证

5000个分组、单组5000个 DISTINCT、多个聚合、隐藏分组键、仅 GROUP BY、NULL/全空/空全局输入、
Heap/列快照、浮点正负零、非有限值拒绝、SUM输入顺序与溢出、共享磁盘配额、取消、提前drop和目录清理。
六种 SQL 差异模式包含相同 SQL 在此路径的结果对照；覆盖范围不等于任意规模或长期磁盘故障认证。
