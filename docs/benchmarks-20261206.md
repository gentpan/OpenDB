# OpenDB 1M-Row Standalone Multi-Engine Benchmark Report (2026-12-06)

This document records the complete, reproducible 1,000,000-row HTAP benchmark suite comparing **OpenDB** (`0.1.0-alpha.1`), **SQLite** (`3.54.1` under both `fullfsync=ON` and `fullfsync=OFF`), and **DuckDB** (`v2.0.0`, `threads=1`, `memory_limit=1GB`).

All native timings come from a single shared C11 benchmark harness ([`benchmarks/runners/native_readme_suite.c`](../benchmarks/runners/native_readme_suite.c)) orchestrated by [`benchmarks/runners/compare_readme_suite.py`](../benchmarks/runners/compare_readme_suite.py) and stored verbatim in [`benchmarks/results/standard-htap-20261206/results.json`](../benchmarks/results/standard-htap-20261206/results.json).

---

## 1. Environment, Versions & Engine Availability

| Component | Value |
| :--- | :--- |
| **Host Machine** | Apple M5 Max (`arm64`, 18 logical CPUs, 64 GiB RAM) |
| **Operating System** | macOS 27.3 (`macOS-27.3-arm64-arm-64bit`) |
| **Compiler** | Apple clang version 21.0.0 (`-std=c11 -O3`) & Rust release (`CARGO_PROFILE_RELEASE_STRIP=none`) |
| **OpenDB** | `v0.1.0-alpha.1` (`libopendb_ffi.dylib`) |
| **SQLite** | `3.54.1` (`/opt/homebrew/Cellar/sqlite/3.54.1/lib/libsqlite3.3.54.1.dylib`) |
| **DuckDB** | `v2.0.0` (`v0.20000.0` official `darwin-arm64` static build, SHA-256 verified) |
| **MySQL / MariaDB** | **Not installed locally** (`mysql`, `mysqld`, `mariadbd` absent; Docker daemon stopped) — omitted without fabrication or substitution |

### Build & Source Digests (SHA-256)

- `benchmarks/runners/native_readme_suite.c`: `8b585db19462131276a1caccc998c7345f7cd8013d137bca00a31e02c8c12309`
- `libopendb_ffi.dylib`: `cff6efc1f1faed49ec1a6d9979edb62e110775cb8e8defb067c616540628fb1a`
- `libsqlite3.3.54.1.dylib`: `71fe46b392955c6149b0b35d8d5008989dc41457c8c7d0091201d11d9a2a0d6b`
- `libduckdb_static.a`: `17ecfc7c2d7d776de2d1ebb023184e79e1ff1edd49c93da8c80068919a7ec1c9`

---

## 2. Methodology, Durability & Memory Audit

1. **Identical Schema & SQL**: All engines execute identical C11 prepared statements against the exact same 11-column deterministic `events` table (`id BIGINT PRIMARY KEY NOT NULL, website, visitor_id, session_id, url, event_ts, event_day, country, referrer, duration_ms, device`), populated in 20-row multi-value `INSERT` batches inside 1,000-row `BEGIN ... COMMIT` transactions. No engine-specific bulk `COPY`/`Appender` API or extra secondary indexes are used.
2. **Hardware Durability Verification (`F_FULLFSYNC`)**:
   - **OpenDB**: `otool -tvV` disassembly audit of `libopendb_ffi.dylib` confirmed `#0x33` (`fcntl(fd, F_FULLFSYNC)`) on `WAL02` commits prior to ACK (`opendb_has_darwin_F_FULLFSYNC = true`).
   - **SQLite-FullFsync (`fullfsync=ON`)**: `PRAGMA journal_mode=WAL`, `synchronous=FULL`, `fullfsync=ON`, `checkpoint_fullfsync=ON`, `wal_autocheckpoint=0`, `cache_size=-65536` (~64 MiB). Matches OpenDB's hardware drive-cache flush barrier.
   - **SQLite-Default (`fullfsync=OFF`)**: Same WAL + `synchronous=FULL` + 64 MiB cache, with `fullfsync=OFF` / `checkpoint_fullfsync=OFF` (standard `fsync` behavior without Apple `F_FULLFSYNC`). Included transparently so sync-barrier cost is separated from engine speed.
   - **DuckDB**: `threads=1`, `memory_limit=1GB`, default WAL durability.
3. **Auto-Tiered Columnar Compaction**:
   - OpenDB enables `AUTO_TIER_HOT_ROWS = 16,384` ([`crates/opendb/src/analytics.rs`](../crates/opendb/src/analytics.rs)). Sealed committed rows automatically compact into LZ4/dictionary/bitpacked Analytics Tier segments once the hot delta reaches 16,384 rows.
   - Accordingly, after 1M-row ingest (`4.823 s` total), the OpenDB fixture is already compacted to `10.00 MiB` (`10,489,856` bytes), and an explicit `CALL opendb_compact_analytics('events')` completes in `0.33 ms` (`11.89 ms` including checkpoint+close). Both `OpenDB-Analytics` (after explicit compaction) and `OpenDB-Heap` (right after ingest) are reported below.
4. **Memory Budgets & Cold vs Warm Reads**:
   - OpenDB read queries use 64 raw buffer pages + 64 MiB decoded analytics cache + `256 MiB` `odb_statement_stream` aggregation budget (still 4× smaller than DuckDB's `1GB` `memory_limit`).
   - Every read run launches a **fresh child process**. Iteration 0 executes immediately on the fresh handle *before* `COUNT(*)` (`cold_seconds`), followed by 5 warm iterations (`warm_median_seconds`) and 1,000 deterministic PK probes (`WHERE id=?`). Peak RSS (`ru_maxrss`) reflects the entire child process including linked runtime libraries.
5. **Cross-Engine Equivalence & 3 Rotated Trials**:
   - Pre-benchmark 50,000-row validation verified every cell of every query against an independent Python `sqlite3` in-memory oracle.
   - Engine execution order rotated across all 3 trials at 1,000,000 rows (`[OpenDB, SQLite-FullFsync, SQLite-Default, DuckDB]`, `[SQLite-FullFsync, SQLite-Default, DuckDB, OpenDB]`, `[SQLite-Default, DuckDB, OpenDB, SQLite-FullFsync]`). Every query result across all 5 variants produced identical 64-bit FNV-1a hashes on every trial.

---

## 3. OLAP Analytical Queries (1,000,000 Rows)

### 3.1 Warm Median Latency (3-Trial Median of Sample Medians, ms — lower is better)

| Query | OpenDB-Analytics | OpenDB-Heap | DuckDB (1T) | SQLite (`fullfsync=ON`) | SQLite (`fullfsync=OFF`) | OpenDB vs DuckDB (1T) | OpenDB vs SQLite |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `global_uv` (Full 1M COUNT DISTINCT ×2 + SUM) | **13.76 ms** | 14.03 ms | 23.51 ms | 132.51 ms | 128.82 ms | **1.71× faster** | **9.6× faster** |
| `url_top` (Top-20 GROUP BY + COUNT DISTINCT) | **5.37 ms** | 5.45 ms | 11.39 ms | 92.15 ms | 90.43 ms | **2.12× faster** | **17.1× faster** |
| `country_uv` (Nullable Country GROUP BY + DISTINCT) | **2.45 ms** | 2.49 ms | 6.02 ms | 92.66 ms | 92.07 ms | **2.45× faster** | **37.8× faster** |
| `referrer_uv` (Nullable Referrer NULLS FIRST) | **3.10 ms** | 2.99 ms | 7.11 ms | 89.13 ms | 88.12 ms | **2.30× faster** | **28.8× faster** |
| `daily_uv` (7-Day Daily Trend + DISTINCT) | **3.07 ms** | 2.99 ms | 5.55 ms | 67.50 ms | 66.06 ms | **1.81× faster** | **22.0× faster** |
| `window_stats` (Time-Range Filtered Aggregate) | **1.13 ms** | 1.10 ms | 2.65 ms | 35.05 ms | 34.33 ms | **2.33× faster** | **30.9× faster** |
| **Total (6 Queries Combined)** | **28.88 ms** | **29.04 ms** | **56.22 ms** | **509.00 ms** | **499.81 ms** | **1.95× faster** | **17.6× faster** |

### 3.2 Cold Iteration-0 Latency (First Query Execution on Fresh Handle, ms)

| Query | OpenDB-Analytics | OpenDB-Heap | DuckDB (1T) | SQLite (`fullfsync=ON`) | SQLite (`fullfsync=OFF`) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `global_uv` | 20.02 ms | **13.54 ms** | 27.87 ms | 137.68 ms | 136.49 ms |
| `url_top` | 6.41 ms | **5.52 ms** | 12.68 ms | 90.90 ms | 96.70 ms |
| `country_uv` | 2.85 ms | **2.42 ms** | 6.10 ms | 94.63 ms | 89.75 ms |
| `referrer_uv` | 3.44 ms | **3.09 ms** | 7.29 ms | 88.41 ms | 88.66 ms |
| `daily_uv` | 3.67 ms | **3.03 ms** | 6.13 ms | 64.33 ms | 64.85 ms |
| `window_stats` | 1.39 ms | **1.22 ms** | 2.93 ms | 37.37 ms | 37.93 ms |

---

## 4. OLTP Latency, Transactional Ingest & Autocommit Mutations

### 4.1 Primary-Key Point Lookups (`1,000 probes/trial`, `WHERE id=?`)

| Engine Variant | p50 Latency | p95 Latency | Notes |
| :--- | ---: | ---: | :--- |
| **SQLite (`fullfsync=ON`)** | **3.0 µs** | **4.0 µs** | Native B-Tree index |
| **SQLite (`fullfsync=OFF`)** | **3.0 µs** | 5.0 µs | Native B-Tree index |
| **OpenDB-Analytics** | **7.0 µs** | **10.0 µs** | PK index + hybrid overlay (`13.4× faster` than DuckDB) |
| **OpenDB-Heap** | **7.0 µs** | **10.0 µs** | PK index (`13.4× faster` than DuckDB) |
| **DuckDB v2.0.0 (`threads=1`)** | 94.0 µs | 115.0 µs | Columnar ART/scan point lookup overhead |

### 4.2 1,000,000-Row Transactional Ingest (`1,000-row BEGIN/COMMIT`)

| Engine | Insert + Commit | Checkpoint | Close | Total | Peak Write RSS | Sync Policy |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **SQLite (`fullfsync=OFF`)** | **0.628 s** | 0.098 s | 0.002 s | **0.725 s** | 83.05 MiB | `fsync` only (no drive cache barrier) |
| **OpenDB** | **4.781 s** | 0.044 s | 0.004 s | **4.823 s** | **35.55 MiB** | `F_FULLFSYNC` + automatic Analytics compaction |
| **SQLite (`fullfsync=ON`)** | 5.113 s | 0.085 s | 0.002 s | 5.200 s | 83.19 MiB | `F_FULLFSYNC` matched hardware flush |
| **DuckDB (`threads=1`)** | 25.801 s | 0.063 s | 0.001 s | 25.865 s | 122.28 MiB | Prepared SQL 1k tx commits (no bulk `COPY`) |

- **Explicit Analytics Compaction Cost (`OpenDB-Analytics`)**: `0.33 ms` compact + `3.56 ms` checkpoint + `7.99 ms` close = `11.89 ms` total (`6.66 MiB` peak RSS), because `AUTO_TIER_HOT_ROWS = 16,384` had already compacted sealed commits during write.

### 4.3 Single-Row Autocommit Mutations (`50 UPDATE` + `50 DELETE` on durable 1M-row copy)

| Engine Variant | Autocommit `UPDATE` p50 | Autocommit `DELETE` p50 | Peak RSS |
| :--- | ---: | ---: | ---: |
| **SQLite (`fullfsync=OFF`)** | **57.5 µs** | **65.5 µs** | 20.36 MiB |
| **DuckDB (`threads=1`)** | 166.0 µs | 128.5 µs | 46.03 MiB |
| **SQLite (`fullfsync=ON`)** | 3.986 ms | 3.930 ms | 20.36 MiB |
| **OpenDB-Heap** | **4.008 ms** | **3.989 ms** | 17.03 MiB |
| **OpenDB-Analytics** | 4.057 ms | 3.997 ms | **16.66 MiB** |

Under matching `F_FULLFSYNC` durability (`~4 ms` NVMe flush latency per autocommit WAL commit on macOS), OpenDB and SQLite perform within ~1.5% of each other. Deleting or updating rows against a compacted OpenDB Analytics Tier adds virtually zero penalty (`~0.01–0.05 ms`).

---

## 5. Mixed HTAP Workload (10 Interleaved Append/Update + Live Query Cycles)

Each step runs a single transaction inserting `1,000` new events + updating `1` hot row by PK (`COMMIT`), followed immediately by `window_stats`, `url_top`, and `country_uv`. `OpenDB-Analytics` additionally triggers `CALL opendb_compact_analytics('events')` every 5 steps (`13.41 ms` total maintenance time across 10 steps).

| Engine Variant | Tx Commit p50 | `window_stats` p50 | `url_top` p50 | `country_uv` p50 | Maintenance Compact |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **OpenDB-Analytics** | **4.49 ms** | **1.64 ms** | **6.27 ms** | **3.05 ms** | 13.41 ms total (2 runs) |
| **OpenDB-Heap** | **4.20 ms** | 2.02 ms | 6.88 ms | 3.52 ms | 0 ms |
| **SQLite (`fullfsync=ON`)** | 4.68 ms | 39.23 ms | 91.06 ms | 93.82 ms | 0 ms |
| **SQLite (`fullfsync=OFF`)** | **0.90 ms** | 38.90 ms | 89.71 ms | 91.03 ms | 0 ms |
| **DuckDB (`threads=1`)** | 27.10 ms | 2.33 ms | 11.20 ms | 5.91 ms | 0 ms |

---

## 6. Storage Footprint & Process Memory RSS (1,000,000 Rows)

| Engine Variant | File Size (Bytes) | File Size (MiB) | Peak Read RSS | Peak Write RSS |
| :--- | ---: | ---: | ---: | ---: |
| **OpenDB (`Analytics` & `Heap`)** | **10,489,856 B** | **10.00 MiB** | **64.59 / 64.89 MiB** | **35.55 MiB** |
| **DuckDB v2.0.0 (`1T`)** | 29,372,416 B | 28.01 MiB (`2.80×`) | 95.47 MiB (`1.48×`) | 122.28 MiB (`3.44×`) |
| **SQLite 3.54.1** | 106,569,728 B | 101.63 MiB (`10.16×`) | 340.44 MiB (`5.27×`) | 83.19 MiB (`2.34×`) |

---

## 7. Honest Trade-Offs & Scope Notes

- **Where SQLite wins**: Pure single-row primary-key lookups (`3.0 µs` vs OpenDB's `7.0 µs`) and high-frequency autocommit writes when `fullfsync=OFF` is acceptable (`57.5 µs` vs `4.0 ms` under `F_FULLFSYNC`).
- **Where DuckDB has unbenchmarked strengths**: DuckDB was configured with `threads=1` for single-core C-API execution parity and loaded via prepared 20-row SQL `INSERT`s (`25.86 s`). Multi-threaded execution (`threads=18`) on wider analytical queries and DuckDB's native `Appender` or `COPY FROM` bulk loader will be substantially faster than single-threaded prepared SQL.
- **Query Hash Verification (1,000,000 rows, identical across all 5 variants on all 3 trials)**:
  - `global_uv`: `0fafbaf6a7196934` | `window_stats`: `20857f93ffe35437` | `daily_uv`: `a80045cc9f937b31`
  - `url_top`: `ec2fc6992316e44b` | `referrer_uv`: `8b9db2c430f0b057` | `country_uv`: `8a4b33bc2f1ed1b3`
  - `mixed url_top`: `398880e4355c980f` | `mixed country_uv`: `d581627069a53b12`

---

## 8. Reproduction Command

```sh
CARGO_PROFILE_RELEASE_STRIP=none cargo build -p opendb-ffi -p opendb-cli --release --locked --offline
python3 benchmarks/runners/compare_readme_suite.py \
  --output benchmarks/results/standard-htap-20261206/results.json \
  --rows 1000000 \
  --trials 3
python3 benchmarks/runners/render_readme_charts.py
```
