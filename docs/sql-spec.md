# SQL 子集（开发者预览版）

SQL 文本已接入 sqlparser-rs；AST 经过严格白名单适配，进入自研 Binder / Planner / Executor。
内核不依赖 SQLite 或 DuckDB，两者仅用于外部对照。

## 已支持

| 语句/能力 | 范围 |
| --- | --- |
| CREATE TABLE [IF NOT EXISTS] | 普通持久表、类型、NULL/NOT NULL；单列整数 PRIMARY KEY，可内联或表级声明 |
| INSERT INTO ... [(columns)] VALUES (...), (...) | 多行、重排列、缺少的可空列填 NULL；整条语句原子执行 |
| SELECT ... FROM table | 单表、列名、*、输出别名 |
| WHERE | 列与字面量/参数的 =、<>、!=、<、<=、>、>=；IS NULL/IS NOT NULL；AND/OR/NOT 与括号 |
| 聚合 | COUNT(*)、COUNT(column)、COUNT(DISTINCT column)、整数 SUM(column) |
| GROUP BY | 简单源列；非聚合投影必须出现在 GROUP BY |
| ORDER BY | 唯一输出名/别名或从1起的位置；ASC/DESC、NULLS FIRST/LAST |
| LIMIT / OFFSET | 非负整数常量；不支持参数、表达式、逗号分页语法 |
| UPDATE ... SET ... [WHERE ...] | 赋值限常量/参数；报告匹配行数；同步维护索引 |
| DELETE FROM ... [WHERE ...] | 原子删除所有匹配行 |
| BEGIN [TRANSACTION] / START TRANSACTION、COMMIT、ROLLBACK | 单事务，无嵌套、隔离级别声明、保存点语句或 CHAIN |

SQL 类型：INT/INTEGER/BIGINT 均映射 i64；BOOL/BOOLEAN；REAL/FLOAT/DOUBLE/DOUBLE PRECISION 映射 f64；TEXT、无长度 VARCHAR；BLOB。
长度/精度约束（包括 VARCHAR(2)）、DECIMAL、日期、时间、JSON、自动递增均拒绝，不静默忽略。
没有隐式类型转换，整数列与浮点比较报错；布尔列使用 TRUE/FALSE。INT 不提供32位整数溢出约束。

字面量：NULL、布尔、有限整数/浮点、单引号字符串（双写单引号转义）、X'00ff' 二进制。
整数超出 i64 报错。参数只支持 `?`，按文本顺序绑定，数量须完全匹配。
输出表达式、列间比较、算术与函数赋值不支持。

## 名称、NULL 与排序

未加引号的名称转小写；双引号名称保留大小写。类型 API 创建的名称仍是精确字符串，SQL 访问混合大小写名称须加引号。
只支持无 schema 前缀的单部件名称；表别名、限定列名与 JOIN 暂不支持。
COUNT(*) 包括含 NULL 的行，COUNT(column) 排除 NULL，COUNT DISTINCT 排除 NULL 后去重。
全局空聚合返回一行 COUNT=0、SUM=NULL，分组空输入返回零行。WHERE 只保留 TRUE；普通 NULL 比较为 UNKNOWN。

默认 NULL 排序采用 SQLite 风格：ASC 时 NULL FIRST，DESC 时 NULL LAST，可显式覆盖。
ORDER BY 只能引用输出列，不能引用未投影源列或直接写聚合表达式，请给聚合起别名。
无 ORDER BY 或排序键相同时不承诺稳定顺序。文本采用二进制 UTF-8 比较，无地区排序规则。

## Rust 与 CLI

```rust,no_run
use opendb::{Database, Result, Value};
fn main() -> Result<()> {
    let mut db = Database::create("app.odb")?;
    db.execute("CREATE TABLE users(id BIGINT PRIMARY KEY, name TEXT)", &[])?;
    db.execute("BEGIN", &[])?;
    db.execute("INSERT INTO users VALUES (?,?)", &[Value::Integer(1), Value::Text("Peter".into())])?;
    db.execute("COMMIT", &[])?;
    let result = db.execute("SELECT name FROM users WHERE id=?", &[Value::Integer(1)])?;
    assert_eq!(result.rows.len(), 1);
    db.close()
}
```

`execute` 只接受一条 SQL，多语句字符串拒绝。StatementResult 提供 columns、rows、affected_rows、可选 access_path。
execute_with_options 指定查询预算；stream_sql / stream_prepared 提供SELECT批次结果与协作取消，见 streaming.md。尚无SQL batch API。
错误语句完整回退并保留显式事务此前成功操作。UPDATE 不跨页搬移，扩容超出页面空间时整条语句回退。

### 预备语句

```rust,no_run
# fn example(db: &mut opendb::Database) -> opendb::Result<()> {
let insert = db.prepare("INSERT INTO users VALUES (?,?)")?;
assert_eq!(insert.parameter_count(), 2);
db.begin()?;
for id in 1..100 {
    db.execute_prepared(&insert, &[opendb::Value::Integer(id), opendb::Value::Text("Peter".into())])?;
}
db.commit()?;
# Ok(()) }
```

prepare 解析一次并检查语法子集，保留不带参数值的 AST；表存在性、列和参数类型在执行时验证。
PreparedStatement 不借用数据库，可在关闭/重开后复用，也可用于另一兼容连接。
每次执行重新绑定当前 Catalog 与事务，并重新选择主键/列快照/Heap 路径，不缓存过期物理计划。
参数和结果不留在语句内部；失败后可继续复用。execute_prepared_with_options 可指定查询预算。
这是语法复用，不宣称已经完成代价计划缓存或零分配执行。

```sh
cargo run -p opendb-cli -- create /tmp/sql.odb
cargo run -p opendb-cli -- sql /tmp/sql.odb 'CREATE TABLE users(id BIGINT PRIMARY KEY, name TEXT)'
cargo run -p opendb-cli -- sql /tmp/sql.odb "INSERT INTO users VALUES(1,'Peter')"
cargo run -p opendb-cli -- sql /tmp/sql.odb 'SELECT * FROM users'
```

CLI 输出 JSON：columns 名称数组、rows 二维数组、affected_rows；BLOB 为 `{"blob":"00ff"}`。
第三个参数为 `-` 时从 stdin 读一条 SQL。每次命令关闭连接，跨语句事务应使用 Rust/C API。

## 边界与验证

SQL 最大64 KiB、1024个非空白 token、128个关键字/运算符等复杂 token、24层括号；Parser 递归限制32。
这些输入预算会限制大型 CREATE/VALUES；大量导入可用多次参数化 INSERT 加显式事务或类型 API。
参数最多256，投影等维度仍受 Binder 上限约束。
查询默认16 MiB估算预算、最多10万保留结果行；Top-K 限制排序保留行数。流式入口可选外部排序和排序式外部聚合；原Hash状态仍限内存，预算不是总RSS上限。

CTE、UNION、DISTINCT 投影、HAVING、窗口函数、JOIN、子查询、默认值/外键/CHECK、UPSERT、RETURNING、UPDATE FROM 等均拒绝。
完整标准 SQL、SQLite兼容方言与 PostgreSQL兼容性不是当前承诺。

SQL 集成测试覆盖参数、类型、极值、Unicode/BLOB、语句保存点、跨1024行更新删除、快照选择与失效。
`tests/differential/sqlite_sql.py` 使用同一批 SQL 文本对照 SQLite：种子20261116，5000行，普通/预备/流式/预备流式/外部排序/预备外部排序六种模式各445个 SQL/驱动步骤、176次 SELECT。
@snapshot/@reopen 只由测试驱动处理，不是 SQL 语法。
