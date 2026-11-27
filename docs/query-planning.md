# 查询绑定与计划执行基础

当前阶段：M3的一部分。已实现列名绑定、参数类型、投影、分组、聚合、排序、分页和基于规则的主键点查与范围。
`opendb-sql` 已通过 sqlparser-rs 生成此处的内部 Query 结构，SQL 范围见 sql-spec.md。Query 也可直接通过 Rust API 使用。

## 接口

- `Query::new(table)` 默认选择全部列，无过滤/分组/排序/分页。
- `Database::plan_query(&query, parameters)` 返回绑定后的表、输出Schema、谓词、投影、排序与访问路径。
- `Database::query(&query, parameters, options)` 在当前事务视图中执行，返回输出Schema、结果行与访问路径。

```rust,no_run
use opendb::{Compare, Filter, Operand, Query, QueryOptions, SelectItem, Value};
# fn example(db: &mut opendb::Database) -> opendb::Result<()> {
let mut query = Query::new("users");
query.select = vec![SelectItem::column("name")];
query.filter = Some(Filter::Compare {
    column: "id".into(), op: Compare::Eq, value: Operand::Parameter(0),
});
let result = db.query(&query, &[Value::Integer(1)], QueryOptions::default())?;
# Ok(()) }
```

参数编号从0起。所有传入参数都必须被引用；缺失、多余和类型不匹配在执行前返回错误。
名称使用现有Catalog的精确、区分大小写语义；SQL适配层负责未引号名称转小写、引号名称保留大小写。

## 绑定规则

- 单表查询，最多256项投影/分组/排序/参数；通配符展开后也最多256列。
- 过滤支持列与字面量/参数比较、NULL判断、AND/OR/NOT，最大深度64。
- 聚合支持COUNT(*)、COUNT(column)、COUNT DISTINCT、整数SUM。
- 只要有GROUP BY或聚合，投影中的非聚合列就必须在GROUP BY中。
- 支持仅GROUP BY、不显示聚合的去重分组。
- 输出列支持别名；ORDER BY绑定唯一输出名称或从0起的输出位置。重复输出标签允许存在，但按该名称排序会因歧义报错。
- ORDER BY暂不支持未投影源列、任意表达式或聚合表达式，需要先投影并按别名引用。
- NULLS FIRST/LAST通过OrderItem.nulls_first显式指定，与升降序独立；相同排序键的行顺序不保证。

## 物理访问选择

| 访问路径 | 当前规则 |
| --- | --- |
| HeapScan | 默认，流式1024行批次读取 |
| ColumnSnapshot | Catalog 快照 revision 等于表 revision 时优先于 Heap |
| PrimaryKeyLookup(i64) | 整数主键等值条件直接出现于谓词或AND链 |
| PrimaryKeyRange { lower, upper } | AND链中的整数主键比较归一化为有界/无界区间，游标延迟定位、跨叶分批 |
| Empty | AND链含与NULL的普通比较，或主键边界交集为空 |

优先级为Empty、主键等值或单点区间、双边有界且候选整数键不超过1024的主键范围、当前列快照、其他主键范围、Heap。
唯一i64主键使闭区间宽度成为候选行数上界，使用i128计算以避免极值溢出；不读取统计或快照页面。
宽区间和单边区间仍优先列快照。这是针对实测退化的固定规则，尚无代价模型。
OR/NOT分支不推导限制性点查或范围，以免漏行。索引查到候选后仍执行完整过滤条件。
查询会检查索引指向的行是否存在、类型是否匹配、实际主键是否等于请求键。
空访问路径仍保留全局空输入聚合语义：COUNT=0、SUM=NULL，而不是丢失聚合结果行。
范围游标只保留一个叶节点和常量大小的环检测状态，不一次物化完整范围；每个输入批次最多1024条。
底层 B+Tree 对严格追加到最右叶的溢出采用满左叶/新右叶分裂，避免顺序写入遗留半空页；内部和乱序插入仍均衡分裂。格式、主键语义与范围遍历不变，50,000键回归覆盖根/内部节点分裂、删除、极值及重插。
目前没有代价模型、统计信息、Join；已有完整列快照自动路由，尚无行列增量融合。

## 执行与内存

无排序的行投影使用流式OFFSET/LIMIT，可提前停止；带有 ORDER BY 与可容纳的 OFFSET+LIMIT 时使用有界最大堆，只保留 K=OFFSET+LIMIT 个候选再排序；否则完整缓冲匹配行。
聚合使用现有HashAggregate，结束后按输出映射重排、排序和分页。
QueryOptions默认16MiB估算预算、最多10万缓冲行；超额返回错误，不返回部分结果。
预算分别限制分组状态和结果缓冲，不是严格进程RSS，也不包含所有批次/事务/页访问集合/临时对象。
流式入口已有可选外部排序与排序式外部聚合，见 external-sort.md、external-aggregation.md；HashAggregate本身仍限内存。排序使用原地不稳定排序；无ORDER BY不承诺输出顺序。

## 验证

单元/集成测试覆盖参数与列名错误、主键+剩余谓词、OR不错误点查、矛盾条件、全局空聚合、
分组输出别名与重排、NULL排序、跨1024行分页、小预算失败和歧义排序标签。
SQLite差异脚本新增分组排序分页、参数化主键点查和带NULL排序分页，含快照新增对照共9组；实际SQL文本另有176次SELECT对照。

只读流式入口与协作取消见 streaming.md。无排序扫描可直接分批返回，排序和聚合均可显式使用磁盘，首次结果前仍是阻塞计划。
