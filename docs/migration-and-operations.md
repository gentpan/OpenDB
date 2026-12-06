# Migration, Reverse Export & Operational Lifecycle Guide

OpenDB provides pure-Rust (zero external C/CLI runtime dependencies) database migration, zero-lock-in reverse export, encryption key lifecycle management, compaction, cross-database `ATTACH`, and high-frequency SQL dialect compatibility across SQLite3, MySQL, PostgreSQL, and DuckDB workflows.

## 1. Migrating Into OpenDB (`opendb migrate`)

### Supported Sources
| Source | Input | Auto-Detect (`--from auto`) | Notes |
|---|---|---|---|
| **SQLite3** | `.sqlite` / `.sqlite3` / `.db` | `SQLite format 3\0` header | Reads live `-wal` frames, overflow pages, `WITHOUT ROWID`, UTF-16LE/BE |
| **MySQL Dump** | `.sql` | Dump comments & DDL markers | Two-pass streaming parser (`mysqldump`), handles FK ordering |
| **MySQL Live** | `mysql://` / `mariadb://` | URL scheme | Pure-Rust MySQL Wire v10 (`mysql_native_password`, `caching_sha2_password`) |
| **PostgreSQL Dump** | `.sql` | `pg_dump` / `COPY ... FROM stdin` markers | Two-pass `COPY` & `INSERT`, FKs, sequences, `\x` blobs |
| **PostgreSQL Live** | `postgres://` / `postgresql://` | URL scheme | Pure-Rust PGWire v3.0 (Trust, Cleartext, MD5, SCRAM-SHA-256) |
| **DuckDB Export** | Directory (`schema.sql` / `load.sql`) | Folder layout | Imports tables, sequences, indexes, views from Parquet/CSV |
| **Parquet Bulk** | File, directory, or glob | `PAR1` header / `.parquet` glob | Unifies sharded schemas when `--tables <name>` is given |

### CLI & Options

```sh
# Dry-run schema & row-count inspection without modifying any database
opendb migrate legacy.sqlite --dry-run

# Full migration with SHA-256 row-digest parity verification and analytics compaction
opendb migrate legacy.sqlite app.odb --verify --compact-analytics
opendb migrate "mysql://user:pass@127.0.0.1:3306/prod?sslmode=disable" app.odb --verify
opendb migrate "postgres://user:pass@127.0.0.1:5432/prod?sslmode=disable" app.odb --where "created_at >= '2026-01-01'"
opendb migrate ./duckdb_export app.odb --verify --compact-analytics
opendb migrate "./logs/*.parquet" app.odb --tables events --verify
```

Flags:
- `--from auto|sqlite|mysql|postgres|duckdb|parquet`
- `--dry-run` (inspects schema, counts, and compatibility warnings only)
- `--verify` (streaming canonical SHA-256 hash comparison per migrated table)
- `--compact-analytics` (runs `CALL opendb_compact_analytics(...)` after table load)
- `--tables t1,t2`, `--where <expr>`, `--batch-size N`, `--no-indexes`, `--no-views`, `--no-sequences`
- REPL equivalent: `.migrate <source> [...]`

## 2. Zero-Lock-In Reverse Export (`opendb export`, `EXPORT DATABASE`, `.dump`)

Export complete schemas, data, secondary indexes, views, and sequences out of OpenDB cleanly at any time:

```sh
# Deterministic SQL dump (.sql) loadable directly by SQLite3, MySQL, or PostgreSQL
opendb export app.odb backup_sqlite.sql --dialect sqlite
opendb export app.odb backup_mysql.sql --dialect mysql
opendb export app.odb backup_pg.sql --dialect postgres

# DuckDB-compatible EXPORT DATABASE directory (schema.sql + load.sql + Parquet/CSV)
opendb export app.odb ./export_dir --format parquet
opendb export app.odb ./export_csv --format csv
```

Inside SQL or the interactive REPL:
- SQL: `EXPORT DATABASE './export_dir' (FORMAT PARQUET);` or `EXPORT DATABASE './export_csv' (FORMAT CSV);`
- REPL: `.dump out.sql [--dialect sqlite|mysql|postgres]` (in addition to single-query `.export out.parquet SELECT ...`)

## 3. Operational Lifecycle (`VACUUM`, `rekey`, `ATTACH`)

### Compaction (`VACUUM` & `VACUUM INTO`)
Reclaim deleted heap/index space, dead WAL state, and sparse segments atomically without losing constraints, views, `AUTOINCREMENT` watermarks, FTS indexes, or analytics tier configuration:

```sql
VACUUM;
VACUUM INTO '/path/to/compacted.odb';
```

- CLI: `opendb vacuum app.odb` (in-place) or `opendb vacuum app.odb compacted.odb` (`VACUUM INTO`)
- REPL: `.vacuum` or `.vacuum compacted.odb`
- Rust: `db.vacuum()` / `db.vacuum_into(path)`

### Encryption Key Lifecycle (`opendb rekey` / `Database::rekey`)
Atomically encrypt a plaintext database, rotate passphrases/keys with a fresh UUID + PBKDF2/AEAD derivation, or decrypt back to plaintext:

```sh
opendb rekey app.odb --new-passphrase "first-secret"
opendb rekey app.odb --passphrase "first-secret" --new-passphrase "rotated-secret"
opendb rekey app.odb --passphrase "rotated-secret" --plaintext
```

- Rust: `db.rekey(Some(EncryptionKey::...))`, `db.rekey_passphrase(Some("..."))`, `db.rekey(None)`
- Safety: rejected inside active transactions or while read snapshots/streams are active.

### Cross-Database `ATTACH DATABASE` & `DETACH`
Attach encrypted or plaintext `.odb` databases as well as `.sqlite` files (with live `-wal` visibility) for cross-database JOINs, ETL `INSERT INTO ... SELECT ...`, and `SUMMARIZE`:

```sql
ATTACH DATABASE './vault.odb' AS vault (PASSPHRASE 'sec');
ATTACH DATABASE './legacy.sqlite' AS legacy;

SELECT * FROM opendb_databases() ORDER BY name;
SELECT u.id, l.sku FROM main.users u JOIN legacy.items l ON u.id = l.user_id;
SUMMARIZE vault.accounts;

DETACH DATABASE IF EXISTS vault;
DETACH DATABASE legacy;
```

- REPL: `.databases` lists `main` and all attached databases.

## 4. Drop-In Dialect Compatibility

- **DuckDB analytics syntax**:
  - `SELECT * EXCLUDE (secret, internal) FROM users;` and `SELECT u.* EXCLUDE (secret) FROM users u;`
  - `SUMMARIZE <table>;` and `SUMMARIZE <SELECT ...>;` returning 12 statistical/profile columns (`column_name`, `column_type`, `min`, `max`, `approx_unique`, `avg`, `std`, `q25`, `q50`, `q75`, `count`, `null_percentage`)
- **MySQL / SQLite conflict & UPSERT syntax**:
  - `INSERT IGNORE INTO ...`, `INSERT OR IGNORE INTO ...`
  - `REPLACE INTO ...`, `INSERT OR REPLACE INTO ...`
  - `INSERT INTO ... ON DUPLICATE KEY UPDATE col = col + VALUES(col)`
- **High-frequency scalar & aggregate compatibility**:
  - Short-circuit `IF(cond, then_expr, else_expr)` and `IIF(cond, then_expr, else_expr)`
  - `UNIX_TIMESTAMP([expr])` and `FROM_UNIXTIME(ts [, fmt])`
  - `GROUP_CONCAT(expr [, sep])`, `INSTR(s, sub)`, `CONCAT_WS(sep, ...)`
