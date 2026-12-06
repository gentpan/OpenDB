# OpenDB

**单文件嵌入式 HTAP SQL 数据库（100% Safe Rust · MIT 开源）**

> *Single-file embedded HTAP SQL database written in 100% safe Rust (`unsafe_code = "forbid"`), unifying SQLite-class ACID row transactions with DuckDB-class columnar vectorized analytics, Zero-ETL file querying, cross-database migration & reverse export, ChaCha20-Poly1305 page encryption, and PostgreSQL Wire Protocol v3 in one database file or `:memory:`.*

![Rust](https://img.shields.io/badge/Rust-2024%20%7C%20MSRV%201.89-orange)
![License](https://img.shields.io/badge/License-MIT-blue)
![Version](https://img.shields.io/badge/Release-v0.1.0--alpha.1-informational)
![Safety](https://img.shields.io/badge/unsafe__code-forbid-brightgreen)

---

## 为什么选择 OpenDB？

过去，轻量应用往往要在 **“两套数据库之间撕裂”**：一边用 SQLite / MySQL 扛住主键点查与事务写入，另一边再定期同步到 DuckDB / Parquet 跑统计分析；不但多出 ETL 同步延迟、双份磁盘与内存占用，还要维护多套引擎依赖。

**OpenDB 把这两条路径融合进同一个 `.odb` 单文件引擎中**：

1. **同一份数据、同一次事务**：写入先落入行存 B-Tree 主键索引与严格刷盘的 `WAL02` 日志（macOS 下直达 `F_FULLFSYNC`）；当单表热数据累积到阈值（默认 `AUTO_TIER_HOT_ROWS = 16,384`）或显式调用 `CALL opendb_compact_analytics('table')` 时，自动/在线压缩为 **LZ4 + 字典 + 位打包** 列存分析层，同时保留 Delta Overlay 确保新写入立即可查。
2. **既快又省**：在 100 万行真实 Web 分析基准上，OpenDB 的 6 项核心 OLAP 聚合总耗时 **28.88 ms**，单文件体积仅 **10.0 MiB**，读进程峰值内存仅 **64.6 MiB**，同时主键点查仍保持 **7.0 µs (p50)**、全耐久写入速率与开启 `fullfsync=ON` 的 SQLite 相当。
3. **无锁定平滑迁移与反向导出**：内置 SQLite、MySQL（`.sql` 转储与直连）、PostgreSQL（`pg_dump` 与直连）、DuckDB（`EXPORT DATABASE` 目录）和 Parquet/CSV/JSONL 一键迁移、一致性 `--verify` 校验与零锁定反向 `export`。

![OpenDB Single-File Embedded HTAP Architecture](docs/assets/architecture.png)

---

## 实测性能基准（1,000,000 行 Web Analytics HTAP）

所有数据均来自可复现的统一 C11 原生客户端测试集（[`benchmarks/runners/native_readme_suite.c`](benchmarks/runners/native_readme_suite.c) & [`compare_readme_suite.py`](benchmarks/runners/compare_readme_suite.py)），在 **Apple M5 Max（64 GiB RAM / macOS 27.3 arm64）** 上执行：
- 3 轮轮换引擎顺序取中位数，并在 50,000 行与 1,000,000 行下完成 Python `sqlite3` 全单元格预言机校验及全结果 64-bit FNV-1a 哈希一致验证。
- 对比版本：**OpenDB `v0.1.0-alpha.1`**、**DuckDB `v2.0.0`（官方静态库 `threads=1, memory_limit=1GB`）**、**SQLite `3.54.1`（同时测试 `fullfsync=ON` 硬件同级耐久与 `fullfsync=OFF` 默认模式）**。
- *说明：测试主机未安装本地 MySQL/MariaDB 服务端（容器守护进程未启动），本报告按事实记录缺失而不做估算或替补，详情与完整原始 JSON 见 [2026-12-06 基准测试完整报告](docs/benchmarks-20261206.md)。*

![OLAP Benchmarks](docs/assets/benchmark-olap.png)

![OLTP and Resource Benchmarks](docs/assets/benchmark-oltp-resources.png)

### 核心指标汇总（1,000,000 行 · 3 轮中位数）

| 工作负载 | OpenDB (Analytics Tier) | OpenDB (Heap) | DuckDB v2.0.0 (`1T`) | SQLite 3.54.1 (`fullfsync=ON`) | SQLite 3.54.1 (`fullfsync=OFF`) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **OLAP 6 项分析查询总耗时** (暖) | **28.88 ms** | 29.04 ms | 56.22 ms | 509.00 ms | 499.81 ms |
| └─ `global_uv` (全表双列 Distinct + Sum) | **13.76 ms** | 14.03 ms | 23.51 ms | 132.51 ms | 128.82 ms |
| └─ `url_top` (Top-20 GROUP BY + Distinct) | **5.37 ms** | 5.45 ms | 11.39 ms | 92.15 ms | 90.43 ms |
| └─ `country_uv` (可空列 GROUP BY + Distinct) | **2.45 ms** | 2.49 ms | 6.02 ms | 92.66 ms | 92.07 ms |
| └─ `window_stats` (时间窗口过滤聚合) | **1.13 ms** | 1.10 ms | 2.65 ms | 35.05 ms | 34.33 ms |
| **主键点查 `WHERE id=?` (p50 / p95)** | **7.0 / 10.0 µs** | **7.0 / 10.0 µs** | 94.0 / 115.0 µs | **3.0 / 4.0 µs** | **3.0 / 5.0 µs** |
| **100 万行事务写入总耗时** (含 checkpoint) | **4.82 s** *(F_FULLFSYNC + 自动列压缩)* | 4.82 s | 25.86 s *(prepared SQL)* | 5.20 s *(同级 F_FULLFSYNC)* | **0.73 s** *(无硬件刷盘屏障)* |
| **单行自动提交 `UPDATE / DELETE` (p50)** | 4.06 / 4.00 ms | 4.01 / 3.99 ms | 166 / 129 µs | 3.99 / 3.93 ms | **57.5 / 65.5 µs** |
| **混合 HTAP (1k 行事务提交 + 实时 Top-20)** | tx **4.49 ms** · 查询 **6.27 ms** | tx 4.20 ms · 6.88 ms | tx 27.10 ms · 11.20 ms | tx 4.68 ms · 91.06 ms | tx 0.90 ms · 89.71 ms |
| **单文件磁盘占用 (WAL = 0 B)** | **10.00 MiB** | **10.00 MiB** | 28.01 MiB *(2.80×)* | 101.63 MiB *(10.16×)* | 101.63 MiB *(10.16×)* |
| **读阶段进程峰值内存 (RSS)** | **64.59 MiB** | 64.89 MiB | 95.47 MiB *(1.48×)* | 340.44 MiB *(5.27×)* | 340.34 MiB *(5.27×)* |

> **公平性提示**：纯单行 PK 点查仍是 SQLite 的绝对强项（`3.0 µs` vs `7.0 µs`），开启 `fullfsync=OFF` 时 SQLite 在 macOS 上写入也显著更快；而本轮为保证 SQL 与 C API 对齐，DuckDB 以单线程 (`threads=1`) prepared SQL 执行写入与查询——在多核 (`threads=18`) 大宽表分析或 `Appender`/`COPY FROM` 批量导入场景下 DuckDB 仍有更强的吞吐能力。

---

## 与主流数据库定位对比

| 能力维度 | **OpenDB** | **SQLite** | **DuckDB** | **MySQL / PostgreSQL** |
| :--- | :--- | :--- | :--- | :--- |
| **部署架构** | 单文件 / `:memory:` 零配置嵌入 + 可选 PGWire 服务 | 单文件 / `:memory:` 嵌入 | 单文件 / `:memory:` 嵌入 | 独立 C/S 服务端进程 |
| **OLTP 事务与点查** | B-Tree 主键 + `SAVEPOINT` + `WAL02` (`F_FULLFSYNC`) | 极强（经典行存 B-Tree） | 偏批处理（单点更新/点查开销较高） | 强（高并发多连接 MVCC） |
| **OLAP 列存聚合** | 自动分层列存 + 向量化执行 + 外部磁盘溢写 | 逐行扫描（大数据分析较慢） | 极强（列存向量化并行） | 需依赖扩展或分库读分析库 |
| **Zero-ETL 外表直查** | 原生 `SELECT` 直查 Parquet / CSV / JSONL / `read_sqlite()` | 需先导入表或扩展 | 原生直查 Parquet / CSV / JSON / SQLite | 依赖 FDW / 外部表扩展 |
| **跨库迁移与零锁定** | 内置 `migrate` & `export`（SQLite/MySQL/PG/DuckDB/Parquet） | `.dump` / 第三方脚本 | `EXPORT DATABASE` | `mysqldump` / `pg_dump` |
| **静态页级加密与改密** | 原生 **ChaCha20-Poly1305 AEAD** + 在线 `rekey` | 需 SEE 商业授权或 SQLCipher | 部分加密扩展（不支持原生跨格式改密） | 依赖盘级或 TDE 配置 |
| **全文检索** | 内置 **Okapi BM25** (`create_fts_index` / `fts_search`) | FTS5 扩展 | FTS 扩展 | Built-in `tsvector` / Full-Text |

---

## 核心功能一览

- **现代分析与事务 SQL**：支持 CTE & `WITH RECURSIVE`、Hash Join（`INNER/LEFT/RIGHT/FULL/SEMI/ANTI`、`USING`、`NATURAL`）、全套窗口函数（`RANK/DENSE_RANK/NTILE/LAG/LEAD/FIRST_VALUE/LAST_VALUE/NTH_VALUE` + `ROWS/RANGE/GROUPS`）、`INTERSECT/EXCEPT`、`GROUP BY ALL`、`ORDER BY ALL`、`QUALIFY`、`DISTINCT ON`、`SELECT * EXCLUDE (...)`、`SUMMARIZE`、`SAVEPOINT`、`EXPLAIN`、`ALTER TABLE` 与 `CREATE/DROP VIEW`。
- **MySQL / SQLite / DuckDB 语法平滑兼容**：直接支持 `INSERT IGNORE`、`REPLACE INTO`、`ON DUPLICATE KEY UPDATE`、`ON CONFLICT DO UPDATE/NOTHING`、`IF`/`IIF`/`CONCAT_WS`/`GROUP_CONCAT`/`UNIX_TIMESTAMP`/`FROM_UNIXTIME`、`ATTACH DATABASE`（可跨库联查 `.odb` 与含 WAL 的 `.sqlite`）。
- **Zero-ETL 文件直查**：无需建表即可对本地或通配符路径执行 SQL 聚合，支持 `'events/*.parquet'`、`*.csv`、`*.jsonl` 以及 `read_sqlite('app.db', 'table')`。
- **全生态迁移与零锁定反向导出**：通过 [`opendb migrate` 与 `export`](docs/migration-and-operations.md) 原生解析并迁移 SQLite3（含 `-wal`）、MySQL（`mysqldump` 与 `mysql://`）、PostgreSQL（`pg_dump` 与 `postgres://`）、DuckDB（`EXPORT DATABASE` 目录）及 Parquet，并支持 `--verify` 与 `--compact-analytics`；同时可无损反导出回 SQLite/MySQL/PostgreSQL `.sql` 或 DuckDB Parquet/CSV 目录。
- **页级 AEAD 加密、在线改密与压缩运维**：**ChaCha20-Poly1305 AEAD**（支持 `--passphrase` PBKDF2-HMAC-SHA256 与 256-bit `raw_key`）、原子 `opendb rekey`（加密 / 更换密钥 / 解密）、`VACUUM` 与 `VACUUM INTO`、**Okapi BM25 全文检索**、**512 MiB WAL02**、外部磁盘溢写算子与 `busy_timeout`。
- **PostgreSQL Wire Protocol v3 服务**：运行 `opendb serve app.odb --host 127.0.0.1 --port 5432`，兼容 `psql`、JDBC、SQLAlchemy 等标准 PostgreSQL 客户端，支持 `cleartext` 密码认证与 Simple / Extended Query（`$1..$N`）。
- **零/低依赖多语言 SDK 与 Arrow 零拷贝**：提供 **Rust** Crate、**Python** PEP 249（含 Apache Arrow PyCapsule 零拷贝）、**Go** `database/sql` 驱动、**Node.js** N-API（同步 & Async Worker）以及 **C11 ABI**。

---

## 快速开始

### 1. 构建与 CLI 交互体验

```sh
git clone https://github.com/gentpan/OpenDB.git && cd OpenDB
cargo install --path crates/opendb-cli --locked --offline

# 内存库即时查询
opendb :memory: -c "SELECT 'hello', 40 + 2 AS answer" --mode box

# Zero-ETL 直查 Parquet / CSV / JSONL
opendb :memory: -c "SELECT page, COUNT(*) AS views FROM 'events/*.parquet' GROUP BY ALL ORDER BY views DESC"
```

### 2. 持久化、列存压缩与 SQLite/DuckDB 兼容操作

```sh
opendb app.odb -c "CREATE TABLE visits(id BIGINT PRIMARY KEY, page TEXT NOT NULL, ms DOUBLE)"
opendb app.odb -c "INSERT INTO visits VALUES (1,'/home',12.5),(2,'/home',7.5),(3,'/docs',20.0)"
opendb app.odb -c "SELECT page, COUNT(*) AS views, MEDIAN(ms) AS p50 FROM visits GROUP BY ALL"
opendb app.odb -c "CALL opendb_compact_analytics('visits')"
```

### 3. 一键迁移、反向导出、加密改密与 PGWire 服务

```sh
# 迁移 SQLite / MySQL / PostgreSQL / DuckDB / Parquet，并自动校对与列存压缩
opendb migrate legacy.sqlite app.odb --verify --compact-analytics
opendb migrate mysql://user:pass@127.0.0.1:3306/shop app.odb --verify

# 零锁定反向导出至 SQL 方言或 DuckDB EXPORT 目录
opendb export app.odb backup.sql --dialect mysql
opendb export app.odb ./duckdb_dir --format duckdb

# 静态加密、在线重加密改密、VACUUM 空间回收与 PGWire 启动
opendb secret.odb --passphrase "initial-secret" -c "CREATE TABLE docs(id BIGINT PRIMARY KEY, body TEXT)"
opendb rekey secret.odb --passphrase "initial-secret" --new-passphrase "rotated-secret"
opendb vacuum app.odb
opendb serve app.odb --host 127.0.0.1 --port 5432
```

详细迁移参数、故障排查与 `ATTACH` 跨库操作见 [迁移与运维指南](docs/migration-and-operations.md)。

---

## 多语言 SDK 集成

<details>
<summary><b>Python (PEP 249 DB-API 2.0 & Apache Arrow PyCapsule)</b></summary>

```python
import opendb

conn = opendb.connect(":memory:")
conn.execute("CREATE TABLE events(id BIGINT PRIMARY KEY, country TEXT, metric DOUBLE)")
conn.executemany(
    "INSERT INTO events VALUES (?, ?, ?)",
    [(1, "US", 12.5), (2, "CN", 25.0), (3, "US", 18.0)],
)
cur = conn.execute("SELECT country, COUNT(*) AS cnt, SUM(metric) AS total FROM events GROUP BY ALL")
print(cur.fetchall())
print(cur.to_dicts())
conn.close()
```

详见 [Python SDK 文档](bindings/python/README.md)。

</details>

<details>
<summary><b>Go (标准库 database/sql 驱动 · 零第三方依赖)</b></summary>

```go
package main

import (
    "database/sql"
    "fmt"
    _ "github.com/opendb-dev/opendb/bindings/go"
)

func main() {
    db, err := sql.Open("opendb", ":memory:")
    if err != nil {
        panic(err)
    }
    defer db.Close()

    _, _ = db.Exec("CREATE TABLE users(id BIGINT PRIMARY KEY, name TEXT)")
    _, _ = db.Exec("INSERT INTO users VALUES (?, ?)", int64(1), "Alice")

    var name string
    _ = db.QueryRow("SELECT name FROM users WHERE id = ?", int64(1)).Scan(&name)
    fmt.Println(name)
}
```

详见 [Go SDK 文档](bindings/go/README.md)。

</details>

<details>
<summary><b>Node.js (N-API 同步与异步驱动)</b></summary>

```js
const { Database, float } = require('./bindings/node');

const db = Database.create('app.odb', { passphrase: 'secret', busyTimeoutMs: 500 });
db.exec('CREATE TABLE users(id BIGINT PRIMARY KEY, name TEXT, score DOUBLE PRECISION)');
const insert = db.prepare('INSERT INTO users VALUES (?, ?, ?)');
insert.run(9007199254740993n, 'Peter', float(1.5));
console.log(db.prepare('SELECT * FROM users').all());
insert.close();
db.close();
```

详见 [Node.js SDK 文档](bindings/node/README.md)。

</details>

<details>
<summary><b>Rust & C11 ABI</b></summary>

- **Rust**：直接引入 `crates/opendb`，提供 `Database::create/open/open_in_memory`、事务/`savepoint`、`read_snapshot` 与列分析接口（见 [Rust API 规范](docs/api-spec.md)）。
- **C11**：引入 `crates/opendb-ffi/include/opendb.h` 并链接 `libopendb_ffi`，支持 `odb_statement_stream`、`odb_open_options_t` 与原生 Arrow C Data/Stream Interface（见 [C ABI 文档](docs/c-abi.md)）。

</details>

---

## 文档与工程规范

- **架构与内核设计**：[架构总览](docs/architecture.md) · [磁盘文件与格式规范](docs/storage-format.md) · [WAL02 与崩溃恢复](docs/transactions.md) · [列存编码与分析层](docs/column-format.md) · [执行器与外部算子](docs/executor.md)
- **功能、迁移与性能报告**：[SQL 语法与函数规范](docs/sql-spec.md) · [迁移、导出与运维指南](docs/migration-and-operations.md) · [2026-12-06 100 万行三引擎性能报告](docs/benchmarks-20261206.md)
- **发布与开源合规**：[版本更新日志 (CHANGELOG)](CHANGELOG.md) · [第三方许可证声明](THIRD_PARTY_NOTICES.md) · [离线依赖清单](vendor/README.md) · [发布指南](RELEASING.md) · [MIT 协议](LICENSE)

---

## 开发测试与离线构建

OpenDB 已完成全量依赖离线 vendoring（`vendor/registry` + `.cargo/config.toml`），无外网环境也可直接构建并运行测试套件：

```sh
cargo fmt --all -- --check
python3 tests/compatibility/check_vendor.py
python3 tests/compatibility/check_lz4_vendor.py
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
cargo test --workspace --locked --offline
```

### 当前版本边界说明 (`v0.1.0-alpha.1`)

- OpenDB 当前采用单写入者进程文件排他锁模型（类似嵌入式文件数据库），同一进程内支持 `read_snapshot()` 并发一致性读，高并发多端网络写入场景建议使用服务进程或等待后续网络并发扩展。
- `v0.1.0-alpha.1` 为独立可用预览版：已通过全部 Rust 单元测试、SQLite 差分正确性测试、随机断电崩溃恢复测试、CLI 迁移/导出测试与 PGWire 协议测试，生产核心业务接入前建议结合自身数据模式运行 `--verify` 验证。
