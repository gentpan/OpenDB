# OpenDB 版本说明

## 2026-12-06 · 生态迁移、零锁定导出与商业运维完善（P0–P3）

- **P0（纯 Rust SQLite3 生产级迁移）**：支持读取活跃 `-wal` 帧、完整 schema（外键/检查约束/默认值/索引/视图/`AUTOINCREMENT` 水位）、`WITHOUT ROWID`、UTF-16LE/BE、`--dry-run` 与流式 SHA-256 `--verify`。
- **P1（MySQL & PostgreSQL 离线/在线迁移）**：支持 `mysqldump` 与纯 Rust MySQL Wire v10（`mysql://` / `mariadb://`），`pg_dump`（`COPY FROM stdin`/`INSERT`）与纯 Rust PGWire v3.0（`postgres://`，含 MD5 与 SCRAM-SHA-256）；新增 `opendb_indexes()` 目录表函数与 `SqlDialect` 多方言语法解析。
- **P2（DuckDB / Parquet 批量导入与零锁定反向导出）**：支持 DuckDB `EXPORT DATABASE` 目录与 Parquet 文件/目录/glob 导入（含 `--compact-analytics`）；新增 `EXPORT DATABASE '<dir>' [(FORMAT PARQUET|CSV)]` SQL、CLI `opendb export`（SQLite/MySQL/PostgreSQL 确定性 `.sql` 及 DuckDB 目录导出）与 REPL `.dump`。
- **P3（运维生命周期、跨库 ATTACH 与高兼容方言）**：新增 `VACUUM` / `VACUUM INTO`、`opendb rekey` / `Database::rekey`（原子加密/改密/解密）、跨库 `ATTACH [DATABASE]` / `DETACH`（支持 `.odb` 与 `.sqlite` + WAL）与 `opendb_databases()`；支持 `SELECT * EXCLUDE (...)`、`SUMMARIZE`、`INSERT IGNORE` / `REPLACE INTO` / `ON DUPLICATE KEY UPDATE` 及 `IF`/`IIF`/`UNIX_TIMESTAMP`/`FROM_UNIXTIME` 函数。

## 2026-12-06 · 商业化单文件 HTAP 能力全面完善（Phase 1–4）

在不引入任何新增外部第三方 crate（零新增外部依赖、核心工作区保持 `unsafe_code = "forbid"`）的前提下，完成面向商业生产场景的 SQL/OLAP、Zero-ETL、安全加密、生态协议与多语言 SDK 全套能力建设：

- **现代分析与事务 SQL（Phase 1）**：完整 Hash Join（`INNER/LEFT/RIGHT/FULL/SEMI/ANTI`、`USING`、`NATURAL`）、全套窗口函数与 `ROWS/RANGE/GROUPS` 帧、`WITH RECURSIVE`、集合运算（`INTERSECT/EXCEPT`）、`GROUP BY ALL`/`ORDER BY ALL`、`QUALIFY`、`DISTINCT ON`、`CREATE/DROP VIEW`、`CTAS`、`ALTER TABLE`、`SAVEPOINT`、`EXPLAIN [ANALYZE]` 与大量分析/数学/字符串/统计/日期函数。
- **Zero-ETL 文件直查与交互式 REPL（Phase 1）**：纯 Rust Parquet（Uncompressed / Snappy / LZ4_RAW）、CSV / TSV、JSON / NDJSON 直查与通配符 glob，双向 `COPY ... TO/FROM`；支持 `:memory:`、持久化历史、`box`/`table`/`csv`/`json`/`markdown` 排版、`.import`/`.export`/`.migrate` 元命令。
- **跨平台存储、C ABI 扩展与多语言 SDK（Phase 2 & 4）**：新增零第三方依赖 Python DB-API 2.0 + Arrow PyCapsule (`__arrow_c_array__`/`__arrow_c_stream__`)、独立 Go 包 + `database/sql` 驱动、Node.js N-API 同步与 Worker 异步驱动、C11 增量导出接口（Savepoints、Arrow C Data/Stream、`odb_open_options_t` / `odb_{create,open}_with_options`）与 `.whl` / 二进制 SDK / 离线源码归档打包流。
- **大规模可靠性与差异化能力（Phase 3）**：
  - 512 MiB 流式 `ODBWAL02`、65,536 单事务暂存页阈值、`OpenOptions::busy_timeout` 阻塞锁重试。
  - 纯 safe Rust 页级 **ChaCha20-Poly1305 AEAD** 静态加密（口令 PBKDF2-HMAC-SHA256 十万次迭代 / 256-bit 原始密钥、`FEATURE_ENCRYPTED = 0x800`）。
  - 关系型查询外部磁盘溢写（`ORDER BY`、`GROUP BY`、`DISTINCT`、Grace Hash Join 共享严格配额）。
  - **Okapi BM25 全文检索**（`CALL create_fts_index`/`drop_fts_index`/`fts_search`、原子 DML 与事务回滚/Savepoint 同步）。
  - 纯 Rust 只读 SQLite3 B-tree 解析器（多级 B-tree、溢出页链、`INTEGER PRIMARY KEY`、`opendb migrate` 与 `read_sqlite()`）。
  - PostgreSQL Wire Protocol v3.0 轻量兼容服务端（`opendb serve`）。
- **加固、模糊测试与打包验证（Phase 4）**：完成加密 WAL 截断与篡改恢复、5,000+ 页大事务加密流式恢复、SQLite3 与 Parquet/CSV/JSON 对抗模糊测试、PGWire 畸形包/断线回滚/并发压测、SQLite 差分对照（不含未安装的 Python duckdb 脚本）、SIGKILL 崩溃恢复及离线源码/二进制 SDK/Python wheel 全流程验证。

## 2026-12-01 · Plost 本地接入完成验收

- 新增原生复合/部分物理索引、部分唯一索引 UPSERT、事务内维护和深度校验。
- 新增 8 MiB 逻辑行溢出链，保留页 CRC、记录校验和原有 WAL/同步，文件必需位扩展为 0x40/0x80。
- 提供真实目录、编号水位恢复和零行描述接口，Go database/sql 驱动已接入个人 Plost。
- Plost 的完整业务、便携加密备份恢复、只读 SQLite 转库、原生 Umami 暂存导入逐日核对完成本地测试；没有改动生产数据，没有性能达标声明。

## 2026-12-01 · 本地 SQL 兼容性更新

- 增加 MIN/MAX 与数值 AVG，覆盖行存、列快照、预备查询、流式及外部聚合；保留 NULL 语义、数值溢出检查和内存预算。
- 增加非空值列表 IN/NOT IN 和包含边界的 BETWEEN/NOT BETWEEN，支持绑定参数和 SQL 三值逻辑。
- 增加 Plost 集成前的统计查询回归与三引擎结果对照。此次是功能兼容性更新，不宣称性能达标或已替换生产数据库。
- WAL、文件格式、提交同步策略及文件独占规则保持不变。

## 0.1.0-alpha.1 · 首个公开预览版候选

面向本地工具、嵌入式原型和有备份的试用数据。项目源码使用 MIT 许可证，附第三方许可证和离线构建所需依赖。

- 命令行可创建数据库、执行 SQL、分批输出查询结果、校验文件及创建一致性备份。
- 行存支持事务、唯一整数主键和 WAL 恢复。列快照支持显式刷新、追加合并与有界主键更新。
- 恢复时保留完整校验，并复用已验证的列段。48 小时报表支持批量整数时间范围筛选。
- 二进制包同时提供命令行程序、实验 C API、对应的共享库和示例。Rust 和 Node.js 用户可从源码集成。
- 文件由一个进程中的一个句柄独占使用。预览期间 API、SQL 子集与文件兼容性仍在演进。

### 2026-12-01 Native relational SQL compatibility checkpoint

- Add native expression/CTE/join/subquery/HAVING/ROW_NUMBER and Plost JSON/time-zone execution through SQL, prepared and bounded batch APIs. Preserve the optimized native single-table path and distinguish relational access-path reporting.
- Add expression UPDATE, DELETE/INSERT RETURNING, INSERT SELECT and integer-primary-key UPSERT with statement savepoints; bind lexical parameter positions without SQL interpolation.
- Charge intermediate state, honor cancellation, conservatively push native single-table filters and cache window rankings. Add same-SQL SQLite/DuckDB differential correctness tests; no performance claim.
- Vendor JSON/time-zone dependencies for offline builds. Defaults, SQL constraints/indexes, schema migration and complete Plost storage integration remain unfinished; no production database change.

### 2026-12-01 Native SQL schema/write checkpoint

- Persist DEFAULT/CHECK/text/composite key/FK rules and AUTOINCREMENT watermarks with required feature0x20 in normal WAL commits; reject older readers and bypassing typed/raw writes.
- Add unique-target UPSERT, multi-level/self-referencing ON DELETE CASCADE, parent-key restrictions and ADD COLUMN. Relocate full-page SQL rows and rebuild integer-key pointers atomically; preserve rollback and native backup rules.
- Use sqlparser-rs SQLiteDialect for valid Plost identifiers. Add native schema acceptance, SQLite-extension differential and SIGKILL metadata/DDL/watermark recovery checks.
- Physical composite/partial indexes, existing-column-segment ALTER and full Plost database/sql/backup/migration integration remain incomplete. No production changes or performance claims.
