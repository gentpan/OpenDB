# SQL 子集（开发者预览版）

SQL 文本已接入 sqlparser-rs；AST 经过严格白名单适配，进入自研 Binder / Planner / Executor。
内核不依赖 SQLite 或 DuckDB，两者仅用于外部对照。

## 原有单表执行路径

普通单表 SQL 保留原有严格类型绑定、索引、列快照和外部聚合路径；下面的限制描述该路径。扩展语法进入后文的原生关系执行路径。

| 语句/能力 | 范围 |
| --- | --- |
| CREATE TABLE [IF NOT EXISTS] | 普通持久表、类型、NULL/NOT NULL；单列整数 PRIMARY KEY，可内联或表级声明 |
| INSERT INTO ... [(columns)] VALUES (...), (...) | 多行、重排列、缺少的可空列填 NULL；整条语句原子执行 |
| SELECT ... FROM table | 单表、列名、*、输出别名 |
| WHERE | 列与字面量/参数的 =、<>、!=、<、<=、>、>=；IS NULL/IS NOT NULL；IN/NOT IN 非空值列表；BETWEEN/NOT BETWEEN；AND/OR/NOT 与括号 |
| 聚合 | COUNT(*)、COUNT(column)、COUNT(DISTINCT column)、整数 SUM(column)、MIN/MAX(column)、数值 AVG(column) |
| GROUP BY | 简单源列；非聚合投影必须出现在 GROUP BY |
| ORDER BY | 唯一输出名/别名或从1起的位置；ASC/DESC、NULLS FIRST/LAST |
| LIMIT / OFFSET | 非负整数常量；不支持参数、表达式、逗号分页语法 |
| UPDATE ... SET ... [WHERE ...] | 赋值限常量/参数；报告匹配行数；同步维护索引 |
| DELETE FROM ... [WHERE ...] | 原子删除所有匹配行 |
| BEGIN [TRANSACTION] / START TRANSACTION、COMMIT、ROLLBACK | 单事务，无嵌套、隔离级别声明、保存点语句或 CHAIN |

SQL 类型：INT/INTEGER/BIGINT 均映射 i64；BOOL/BOOLEAN；REAL/FLOAT/DOUBLE/DOUBLE PRECISION 映射 f64；TEXT、无长度 VARCHAR；BLOB。
长度/精度约束（包括 VARCHAR(2)）、DECIMAL、日期、时间、JSON 列类型仍拒绝，不静默忽略。自动编号由下文的 SQL 托管表实现。
没有隐式类型转换，整数列与浮点比较报错；布尔列使用 TRUE/FALSE。INT 不提供32位整数溢出约束。

字面量：NULL、布尔、有限整数/浮点、单引号字符串（双写单引号转义）、X'00ff' 二进制。
整数超出 i64 报错。参数只支持 `?`，按文本顺序绑定，数量须完全匹配。
该单表路径不处理输出表达式、列间比较、算术与函数赋值；这些能力由原生关系路径执行。

## 名称、NULL 与排序

未加引号的名称转小写；双引号名称保留大小写。类型 API 创建的名称仍是精确字符串，SQL 访问混合大小写名称须加引号。
对象名称仍不接受 schema 前缀；关系路径支持表别名、限定列名与 JOIN。
COUNT(*) 包括含 NULL 的行，COUNT(column) 排除 NULL，COUNT DISTINCT 排除 NULL 后去重。
全局空聚合返回一行 COUNT=0、SUM=NULL，分组空输入返回零行。WHERE 只保留 TRUE；普通 NULL 比较为 UNKNOWN。

MIN/MAX 跳过 NULL，返回输入列的原类型，支持整数、有限浮点、布尔、文本和 BLOB；文本/BLOB 按二进制字节顺序比较。
AVG 只接受整数或有限浮点列，跳过 NULL 并返回 FLOAT；使用带补偿的浮点累加，不先做可能溢出的整数 SUM。
空输入或全 NULL 的 MIN/MAX/AVG 返回 NULL。AVG 的非有限中间累加结果会明确报错，不输出 NaN/Inf。
MIN/MAX/AVG 支持 Heap、列快照、追加/更新覆盖、预备语句、流式与外部聚合；没有新增磁盘格式。

BETWEEN 包含上下界。单表路径的 IN 接受非空字面量/参数列表；关系路径另支持 IN 子查询。GLOBAL IN、UNNEST 不支持。
IN/NOT IN 与 BETWEEN/NOT BETWEEN 保留 SQL 的三值逻辑：例如 `n NOT IN (1,NULL)` 不匹配任何行，而不是把 NULL 当成可忽略的列表项。
列表被转换为平衡谓词树，仍遵守 SQL 文本、token、维度和内存预算，不创建无限递归或无界执行路径。

默认 NULL 排序采用 SQLite 风格：ASC 时 NULL FIRST，DESC 时 NULL LAST，可显式覆盖。
单表路径的 ORDER BY 引用输出列；关系路径另可绑定源列、表达式和聚合别名。
无 ORDER BY 或排序键相同时不承诺稳定顺序。文本采用二进制 UTF-8 比较，无地区排序规则。

## 原生关系执行路径（2026-12-01）

`execute`、`prepare/execute_prepared` 与 `stream_sql/stream_prepared` 已接通。仍由 Rust/OpenDB 读取自身表、执行表达式与关系运算，不调用 SQLite 或 DuckDB。`AccessPath::Relational` 表示此路径，各基表自行选择实际读取路径，不能把它当成 Heap 或列快照的性能数据。

- 表达式：COALESCE、IFNULL、NULLIF、CASE、整数/有限浮点运算、字符串拼接、CAST、SUBSTR、LENGTH、LIKE/ILIKE 与单字符 ESCAPE。数值混合比较避免把大整数先舍入到 f64；分组和 DISTINCT 合并数值相等的整数/浮点值。
- 关系：DISTINCT、非递归 WITH、UNION/UNION ALL、派生表、INNER/LEFT/CROSS JOIN ON、相关标量子查询、EXISTS、IN/NOT IN 子查询、GROUP BY 表达式和位置、HAVING、带参数的 LIMIT/OFFSET。
- 聚合：COUNT/SUM/AVG/MIN/MAX 的表达式参数、聚合 DISTINCT 与 FILTER；空集与 NULL 规则保留。多参数 MIN/MAX 是标量；嵌套聚合拒绝。
- 窗口：ROW_NUMBER 的 PARTITION BY/ORDER BY。按窗口源缓存各行排名，避免每个输出行重新计算整个窗口；其他窗口函数、命名窗口和显式帧拒绝。
- Plost 函数：JSON_EXTRACT/JSON_TYPE/JSON_VALID、JSON_EACH 的 key/value/type/atom、JSON_GROUP_ARRAY(DISTINCT ...)、PLOST_LOCAL_HOUR、PLOST_LOCAL_DAY_HOUR、STRFTIME(format,unix_timestamp,'unixepoch')。时区使用固定的 chrono-tz IANA 数据。
- 写入：表达式 UPDATE、DELETE/INSERT RETURNING、INSERT SELECT，以及与现有唯一约束匹配的 ON CONFLICT DO NOTHING/DO UPDATE（含 excluded 和更新条件）。SQL 托管表新增文本/复合唯一约束、默认值与自动编号；部分索引 UPSERT 已支持精确匹配列与谓词的冲突目标。

关系路径在返回首批前完成有预算的物化；批量读取接口不是任意大 JOIN 的增量/磁盘执行承诺。中间行、分组、去重、聚合与排序状态按估算内存计费，保留结果行数受限，另有工作量上限与取消检查。保守地将同类型的单表比较合取项下推给原生读取，并继续校验完整 WHERE；不下推 JOIN、跨表或相关条件。原生基表读取仍可用索引或当前有效列快照。

扩展关系计划显式拒绝 spill 选项；原有单表排序/聚合的外部执行继续保留。复杂查询超出默认预算会报错，不能据小型正确性测试宣称已适合生产规模或完成 Plost 切库。

关系输入仍只接受单条语句、64 KiB 文本、256 个 `?`、24 层括号与32层解析递归；该路径上限为4096个非空白 token、512个复杂 token。参数按原始词法位置编号，注释/字符串中的问号不计数。TRY_CAST/SAFE_CAST、CAST FORMAT、未实现的运算符和语句修饰不会回退成近似语义。

## SQL 托管表、约束与结构迁移（2026-12-01）

带默认值、CHECK、文本/复合主键、UNIQUE、FOREIGN KEY 或 AUTOINCREMENT 的建表由原生 SQL 规则执行；首次创建规则表时，在同一个 WAL 事务设置必需文件功能位 `0x20`。旧版本不认识该位，会拒绝打开。规则存于保留的原生元数据表，不使用外部数据库；SQL 不能直接读写该表。

- 常量 DEFAULT、NULL/NOT NULL 与确定性的行级 CHECK。CHECK 的 FALSE 拒绝、NULL 通过；子查询、窗口、聚合和非恒定默认表达式拒绝。省略列使用默认值，显式 NULL 保留 NULL 约束检查。
- 文本与复合 PRIMARY KEY/UNIQUE。主键列非空；UNIQUE 允许多组含 NULL 的键。文本按二进制比较。文本/复合约束建立原生物理唯一索引；单列整数主键继续使用原生 B+Tree。这不是大规模写入性能完成声明。
- 托管 INTEGER PRIMARY KEY 省略/NULL 时自动编号；AUTOINCREMENT 水位持久化且不因删除最大键而回退。事务/失败语句回滚水位；成功的 DO NOTHING 可消耗候选编号。整数耗尽报错，不绕回。
  活跃最大键从主键 B+Tree 的右侧路径读取，并核对对应的存活堆记录；稀疏删除留下的空叶会被跳过。自动分配和水位恢复不再为每条写入执行全表 MAX 扫描；不改变编号、事务或校验规则。
- 显式列列表的 FOREIGN KEY 绑定同类型唯一父键；执行即时检查。支持 ON DELETE CASCADE 多层删除、自引用、循环检测及事务回滚；父键改写受引用时拒绝。延迟检查、ON UPDATE CASCADE、SET NULL/SET DEFAULT 尚不支持。
- ADD COLUMN 支持可空/非空与常量默认值。既有行、整数主键索引、目录结构及规则在同一个事务迁移；页容量不足时搬移 SQL 行并重指索引。多操作或迟发错误撤销整条 ALTER。已有列段/分析快照的表暂时明确拒绝 ALTER，不重新解释旧列数据。保留查询内存和事务页数上限，大迁移可能在发布前报预算错误。
- SQL UPDATE/UPSERT 的增长行可搬移并失效分析快照；调用方不能跨 SQL 写入/DDL 保留物理 RecordId。原有无 SQL 规则的类型 API 保持既有约定。

为防止绕过外键/唯一键，带 SQL 规则的库必须使用 SQL 修改行，类型 API 的 insert/update/delete/insert_batch 及原始页写入会报 Unsupported；只读类型 API 仍可用。预备语句执行时重新检查规则模式，因此先准备后建约束表也不能绕过。打开和完整性检查会验证规则/目录、默认值类型与外键绑定。原生 backup 保存这些规则、水位及功能位；这不代表 Plost 网页备份适配已完成。

SQL AST 解析使用 sqlparser-rs 的 SQLiteDialect 处理 `key` 等合法列名；这是纯 Rust 解析，不调用 SQLite。`tests/differential/schema_sql.py` 对 SQLite 扩展能力做同 SQL 正确性对照；AUTOINCREMENT 与外键级联不伪称 DuckDB 支持或性能比较。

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

prepare 检查语法子集；原有单表路径保留不带参数值的 AST/模板，关系路径保存 SQL 文本和词法参数数量并在执行时重新解析绑定。表存在性、列和参数类型在执行时验证。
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

SQL 最大64 KiB、4096个非空白 token、512个关键字/运算符等复杂 token、24层括号；Parser 递归限制32。
这些输入预算会限制大型 CREATE/VALUES；大量导入可用多次参数化 INSERT 加显式事务或类型 API。
参数最多256，投影等维度仍受 Binder 上限约束。
查询默认16 MiB估算预算、最多10万保留结果行；Top-K 限制排序保留行数。流式入口可选外部排序和排序式外部聚合；原Hash状态仍限内存，预算不是总RSS上限。

UPDATE FROM、删除/重命名/改类型等 ALTER 操作仍未完成，保持明确报错。默认值、约束、自动编号和 ADD COLUMN 的准确范围见 SQL 托管表一节。
完整标准 SQL、SQLite兼容方言与 PostgreSQL兼容性不是当前承诺。

SQL 集成测试覆盖参数、类型、极值、Unicode/BLOB、语句保存点、跨1024行更新删除、快照选择与失效。
`tests/differential/sqlite_sql.py` 使用同一批 SQL 文本对照 SQLite：种子20261116，5000行，普通/预备/流式/预备流式/外部排序/预备外部排序六种模式各445个 SQL/驱动步骤、176次 SELECT。
@snapshot/@reopen 只由测试驱动处理，不是 SQL 语法。

`tests/differential/relational_sql.py` 使用相同 SQL 核对 SQLite、DuckDB 与 OpenDB，覆盖关系报表、相关查询、窗口、表达式写入与整数主键 UPSERT；不包含性能测量或关系 spill 支持声明。


## 原生物理二级索引与集成接口（2026-12-01）

支持 CREATE [UNIQUE] INDEX [IF NOT EXISTS]、多列 ASC/DESC 声明及确定性 WHERE 部分谓词；索引表达式、INCLUDE、DROP INDEX 等未实现语法明确拒绝。末列 INTEGER 使用前缀目录与原生 i64 B+Tree；其他键使用全键等值访问。声明的 DESC 不省略结果排序。规划仅在证明前缀/范围及部分谓词适用时采用索引，完整 WHERE 始终保留。自动文本/复合唯一键使用物理索引。

`opendb_tables()`、`opendb_columns(table)`、`opendb_sequences()`、`opendb_info()` 返回真实原生目录；不提供伪造的 SQLite PRAGMA。`CALL opendb_set_sequence(table,watermark)` 要求 AUTOINCREMENT、非负且不低于现存最大主键，与调用事务一起提交。

支持 SQLite GLOB 的大小写敏感 Unicode 字符、`*`、`?`、字符集合、范围与 `^` 取反；NULL 保留 UNKNOWN。CTE 的 MATERIALIZED/NOT MATERIALIZED 为执行提示，原生路径均物化一次。基础路径中未投影的排序字段交由关系执行路径处理。

逻辑记录最大 8 MiB；超过单页时使用原生溢出链，和行、索引及所需文件能力位同事务提交。C ABI 单个 TEXT/BLOB 输入最多 8 MiB，一次绑定所有字节缓冲最多 16 MiB；编码后的整行仍须满足记录上限。事务暂存、结果批次和查询预算独立生效。

## 商业分析、Zero-ETL 与全文检索扩展（2026-12-06）

- **现代分析与 DDL**：支持 `INNER/LEFT/RIGHT/FULL/CROSS/SEMI/ANTI JOIN`（含 `USING`、`NATURAL`）、`WITH RECURSIVE`、集合运算 `INTERSECT [ALL]` / `EXCEPT [ALL]`、窗口函数 `RANK`/`DENSE_RANK`/`NTILE`/`LAG`/`LEAD`/`FIRST_VALUE`/`LAST_VALUE`/`NTH_VALUE` 与显式帧 `ROWS/RANGE/GROUPS`、`GROUP BY ALL`/`ORDER BY ALL`、`QUALIFY`、`DISTINCT ON`、`CREATE/DROP VIEW`、`CTAS`、`SAVEPOINT`/`RELEASE`/`ROLLBACK TO` 与 `EXPLAIN [ANALYZE]`。扩展关系路径现已接通外部磁盘溢写，在配置 `SpillOptions` 后可将大表 `ORDER BY`、`GROUP BY`、`DISTINCT` 与 `Grace Hash Join` 分区溢写至受配额约束的临时目录。
- **Zero-ETL 文件直查与 SQLite 迁移**：支持免建表 `FROM 'data.parquet'`（及通配 glob）、`read_parquet(...)`、`read_csv(...)`、`read_csv_auto(...)`、`read_json(...)`、`read_ndjson(...)`、`read_sqlite(path, table)`，以及双向 `COPY ... TO/FROM`（CSV/TSV/JSON/NDJSON/Parquet，支持 `uncompressed` / `snappy` / `lz4_raw`）。
- **Okapi BM25 全文检索**：通过 `CALL create_fts_index(table, id_col, text_col...)` 与 `CALL drop_fts_index(table)` 在原生隐藏 `__opendb_fts_*` 表维护分词倒排索引；通过表函数 `fts_search(table, query, k1 := 1.2, b := 0.75, conjunctive := false)` 返回 `(doc_id, score)`。索引在 `INSERT`/`UPDATE`/`DELETE`/`COPY FROM`/`DROP TABLE` 及显式事务、Savepoint/Rollback 中保持原子同步。

## 耐久性与缓存 PRAGMA 控制（2026-12-06 v2）

为便于 SQLite 应用无缝平滑迁移与按业务场景平衡耐久性与吞吐量，新增一组真实的会话级 `PRAGMA` 控制指令（亦可通过 `OpenOptions::sync_mode(SyncMode)` 与 `Database::{sync_mode, set_sync_mode, set_cache_pages}` 编程配置）：

- `PRAGMA synchronous [= FULL | NORMAL | OFF | EXTRA | 2 | 1 | 0 | 3]`：默认 `2`（`FULL`）。禁止在活动事务中切换。
- `PRAGMA fullfsync [= ON | OFF | 1 | 0 | TRUE | FALSE]`（及 `PRAGMA checkpoint_fullfsync`）：默认 `1`（开启）。在 macOS 上结合 `FULL` 时调硬件级 `F_FULLFSYNC`（对应 `SyncMode::Full`）；关闭后改为标准 POSIX `fsync()`（`SyncMode::Fsync`）；`synchronous=NORMAL` 跳过每次提交 WAL 刷盘并在 checkpoint 时执行全量 `F_FULLFSYNC`（`SyncMode::Normal`）。
- `PRAGMA cache_size [= <pages> | <-KiB>]`：读写 B-Tree/行堆原始页缓存容量（默认 `1024` 页 = `4 MiB`，支持 SQLite 负 KiB 惯例，如 `-65536` 表示 `64 MiB` = `16,384` 页）。
- `PRAGMA journal_mode [= WAL]`（固定返回 `'wal'`）、`PRAGMA wal_autocheckpoint`、`PRAGMA wal_checkpoint[(TRUNCATE|FULL|RESTART|PASSIVE)]`（执行真实 `Storage::checkpoint`）及 `PRAGMA foreign_keys`（强制外键校验，只读返回 `1` 或接受 `ON`）。
