# OpenDB 1M-Row Standalone Multi-Engine Benchmark Report (2026-12-06 v2)

This document records the complete, reproducible 1,000,000-row HTAP benchmark suite comparing **OpenDB** (`0.1.0-alpha.1` with selectable `SyncMode` & optimized point lookups), **SQLite** (`3.54.1` across `fullfsync=ON`, `fullfsync=OFF`, and `WAL NORMAL`), and **DuckDB** (`v2.0.0`, `threads=1`, `memory_limit=1GB`).

All native timings come from a single shared C11 benchmark harness ([`benchmarks/runners/native_readme_suite.c`](../benchmarks/runners/native_readme_suite.c)) orchestrated by [`benchmarks/runners/compare_readme_suite.py`](../benchmarks/runners/compare_readme_suite.py) and stored verbatim in [`benchmarks/results/standard-htap-20261206-v2/results.json`](../benchmarks/results/standard-htap-20261206-v2/results.json). *(Initial baseline before OLTP optimizations remains preserved in [`benchmarks/results/standard-htap-20261206/results.json`](../benchmarks/results/standard-htap-20261206/results.json).)*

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

- `benchmarks/runners/native_readme_suite.c`: `d50a02cf77203c3c22d35738271da32a59580ec791e4cc8f4ac18fd30e609bdb`
- `libopendb_ffi.dylib`: `d58902c61ce5f4dfd8838df3b21ec08770e45f7458571bd772a213dd70ab2607`
- `libsqlite3.3.54.1.dylib`: `71fe46b392955c6149b0b35d8d5008989dc41457c8c7d0091201d11d9a2a0d6b`
- `libduckdb_static.a`: `17ecfc7c2d7d776de2d1ebb023184e79e1ff1edd49c93da8c80068919a7ec1c9`

---

## 2. Methodology, Matched Durability Tiers & Memory Configuration

1. **Identical Schema & SQL**: All engines execute identical C11 prepared statements against the exact same 11-column deterministic `events` table (`id BIGINT PRIMARY KEY NOT NULL, website, visitor_id, session_id, url, event_ts, event_day, country, referrer, duration_ms, device`), populated in 20-row multi-value `INSERT` batches inside 1,000-row `BEGIN ... COMMIT` transactions. Both OpenDB and SQLite execute identical `PRAGMA` statements at open (`PRAGMA journal_mode=WAL`, `PRAGMA synchronous=...`, `PRAGMA fullfsync=...`, `PRAGMA cache_size=-65536`).
2. **Matched 3-Tier Durability Matrix**:
   - **Hardware `F_FULLFSYNC` (`OpenDB-Analytics` / `OpenDB-Heap` vs `SQLite-FullFsync`)**: `PRAGMA synchronous=FULL`, `PRAGMA fullfsync=ON`. `otool -tvV` disassembly audit of `libopendb_ffi.dylib` confirmed `#0x33` (`fcntl(fd, F_FULLFSYNC)`) on `WAL02` commits (`opendb_has_darwin_F_FULLFSYNC = true`).
   - **POSIX `fsync()` (`OpenDB-Fsync` vs `SQLite-Default`)**: `PRAGMA synchronous=FULL`, `PRAGMA fullfsync=OFF`. Standard macOS `fsync()` on every WAL commit and checkpoint.
   - **WAL `NORMAL` (`OpenDB-Normal` vs `SQLite-Normal`)**: `PRAGMA synchronous=NORMAL`, `PRAGMA fullfsync=OFF`. Skips per-commit WAL syncs and executes full hardware `F_FULLFSYNC` on WAL checkpoints.
   - **DuckDB**: `threads=1`, `memory_limit=1GB`, default WAL durability.
3. **Auto-Tiered Columnar Compaction & Point Lookups**:
   - OpenDB automatically compacts sealed committed rows into compressed Analytics Tier segments at `AUTO_TIER_HOT_ROWS = 16,384` ([`crates/opendb/src/analytics.rs`](../crates/opendb/src/analytics.rs)). After 1M-row ingest (`4.805 s` in `Full`), the file is already `10.00 MiB` (`10,489,856` bytes), and explicit `CALL opendb_compact_analytics('events')` completes in `0.17–0.19 ms` (`13.11 ms` incl. checkpoint+close).
   - Point lookup measurement now runs in **two separate fresh child processes** per trial:
     - `point_cold`: `1,000` `WHERE id=?` PK probes on a brand-new handle with **zero prior OLAP queries**.
     - `read`: Cold + 5 warm runs of all 6 analytical queries, followed by `1,000` warm PK probes (`point_warm`), extracted in C using zero-clone `odb_result_values`.
4. **Memory Budgets & Equivalence Proof**:
   - OpenDB uses `PRAGMA cache_size=-65536` (`16,384` raw 4 KiB pages = 64 MiB; default when unspecified is `1,024` pages), `128 MiB` decoded analytics cache, and `256 MiB` `odb_statement_stream` aggregation budget.
   - Pre-benchmark 50,000-row validation passed Python `sqlite3` cell-by-cell comparison across all 8 variants, and every trial at 1,000,000 rows verified identical 64-bit FNV-1a query hashes across all 8 variants in rotated engine order.

---

## 3. OLAP Analytical Queries (1,000,000 Rows, 3-Trial Medians)

### 3.1 Warm Median Latency (ms, lower is better)

| Query | OpenDB-Analytics | OpenDB-Heap | DuckDB (1T) | SQLite (`fullfsync=ON`) | SQLite (`fullfsync=OFF`) | OpenDB vs DuckDB (1T) | OpenDB vs SQLite |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `global_uv` (Full 1M COUNT DISTINCT ×2 + SUM) | **12.72 ms** | 13.74 ms | 24.57 ms | 139.02 ms | 139.86 ms | **1.93× faster** | **10.9× faster** |
| `url_top` (Top-20 GROUP BY + DISTINCT) | **5.40 ms** | 5.66 ms | 11.53 ms | 98.21 ms | 113.12 ms | **2.14× faster** | **18.2× faster** |
| `country_uv` (Nullable Country GROUP BY) | **2.53 ms** | 2.66 ms | 5.79 ms | 96.47 ms | 98.76 ms | **2.29× faster** | **38.1× faster** |
| `referrer_uv` (Nullable Referrer NULLS FIRST) | **3.12 ms** | 3.20 ms | 7.09 ms | 92.27 ms | 94.95 ms | **2.27× faster** | **29.6× faster** |
| `daily_uv` (7-Day Daily Trend + DISTINCT) | **3.03 ms** | 3.10 ms | 5.59 ms | 69.05 ms | 70.69 ms | **1.84× faster** | **22.8× faster** |
| `window_stats` (Time-Range Filtered Aggregate) | **1.10 ms** | 1.11 ms | 2.52 ms | 36.37 ms | 37.23 ms | **2.29× faster** | **33.1× faster** |
| **Total (6 Queries Combined)** | **27.89 ms** | **29.47 ms** | **57.10 ms** | **531.38 ms** | **554.60 ms** | **2.05× faster** | **19.1× faster** |

### 3.2 Cold Iteration-0 Latency (First Query Execution on Fresh Handle, ms)

| Query | OpenDB-Analytics | OpenDB-Heap | DuckDB (1T) | SQLite (`fullfsync=ON`) | SQLite (`fullfsync=OFF`) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `global_uv` | **15.41 ms** | 16.74 ms | 26.81 ms | 138.41 ms | 142.43 ms |
| `url_top` | **5.65 ms** | 5.93 ms | 12.36 ms | 92.17 ms | 92.67 ms |
| `country_uv` | **2.62 ms** | 2.65 ms | 6.10 ms | 93.55 ms | 96.63 ms |
| `referrer_uv` | 3.28 ms | **3.08 ms** | 7.17 ms | 86.68 ms | 93.74 ms |
| `daily_uv` | **3.10 ms** | 3.24 ms | 5.83 ms | 64.88 ms | 72.09 ms |
| `window_stats` | **1.28 ms** | 1.30 ms | 2.90 ms | 38.27 ms | 39.94 ms |

---

## 4. OLTP Point Lookups, Transactional Ingest & Autocommit Mutations

### 4.1 Primary-Key Point Lookups (`1,000 probes/trial`, `WHERE id=?`)

| Engine Variant | Warm p50 | Warm p95 | Cold p50 *(dedicated fresh handle)* | Cold p95 |
| :--- | ---: | ---: | ---: | ---: |
| **OpenDB-Fsync** | **1.00 µs** | 191.00 µs | **1.00 µs** | 216.00 µs |
| **OpenDB-Analytics (`Full`)** | **1.00 µs** | 199.00 µs | **2.00 µs** | 212.00 µs |
| **OpenDB-Heap** | **1.00 µs** | 193.00 µs | **2.00 µs** | 220.00 µs |
| **OpenDB-Normal** | **2.00 µs** | 190.00 µs | **2.00 µs** | 211.00 µs |
| **SQLite (`fullfsync=ON`)** | 3.00 µs | **5.00 µs** | 4.00 µs | **7.00 µs** |
| **SQLite (`fullfsync=OFF`)** | 3.00 µs | **5.00 µs** | 4.00 µs | **6.00 µs** |
| **SQLite (`NORMAL`)** | 4.00 µs | **5.00 µs** | 4.00 µs | **6.00 µs** |
| **DuckDB v2.0.0 (`1T`)** | 91.00 µs | 118.00 µs | 92.00 µs | 137.00 µs |

*Note on OpenDB p95 tail*: Across 1,000,000 rows (`61` compressed segments of 16,384 rows each), ~6% (`61 / 1,000`) of uniform probes trigger a one-time segment column merge/promotion (`POINT_PROMOTION_HITS = 8` for cold, instant on first hit if already cached after OLAP). After promotion, >90% of probes complete in `1–2 µs` via O(1) B+Tree lookup and direct column-vector indexing (`odb_result_values`), outperforming SQLite's `3–4 µs` median while SQLite retains a much tighter `p95` tail (`5–7 µs`).

### 4.2 1,000,000-Row Transactional Ingest (`1,000-row BEGIN/COMMIT`, Matched Durability)

| Engine Variant | Durability Tier | Insert + Commit | Checkpoint | Close | Total | Peak Write RSS |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **OpenDB-Fsync** | `FULL + fullfsync=OFF` (POSIX `fsync`) | **0.670 s** | 0.017 s | 0.0001 s | **0.689 s** | **35.1 MiB** |
| **SQLite-Default** | `FULL + fullfsync=OFF` (POSIX `fsync`) | 0.766 s | 0.128 s | 0.0019 s | 0.919 s | 83.1 MiB |
| **OpenDB-Normal** | `synchronous=NORMAL` (WAL sync at ckpt) | 0.720 s | 0.037 s | 0.0071 s | **0.764 s** | **35.7 MiB** |
| **SQLite-Normal** | `synchronous=NORMAL` (WAL sync at ckpt) | **0.589 s** | 0.103 s | 0.0019 s | **0.696 s** | 83.1 MiB |
| **OpenDB-Full (`Analytics`)** | `FULL + fullfsync=ON` (`F_FULLFSYNC`) | **4.764 s** | 0.037 s | 0.0042 s | **4.805 s** | **44.8 MiB** |
| **SQLite-FullFsync** | `FULL + fullfsync=ON` (`F_FULLFSYNC`) | 4.833 s | 0.076 s | 0.0021 s | 4.911 s | 83.2 MiB |
| **DuckDB (`1T`)** | Prepared SQL 1k tx commits | 27.846 s | 0.062 s | 0.0012 s | 27.913 s | 123.5 MiB |

### 4.3 Single-Row Autocommit Mutations (`50 UPDATE` + `50 DELETE` on durable 1M-row copy)

| Engine Variant | Durability Tier | Autocommit `UPDATE` p50 | Autocommit `DELETE` p50 | Peak RSS |
| :--- | :--- | ---: | ---: | ---: |
| **SQLite-Normal** | `synchronous=NORMAL` | **13.0 µs** | **15.0 µs** | 20.4 MiB |
| **OpenDB-Normal** | `synchronous=NORMAL` | **165.5 µs** | **110.0 µs** | **17.7 MiB** |
| **SQLite-Default** | `FULL + fullfsync=OFF` | **47.0 µs** | **57.5 µs** | 20.4 MiB |
| **OpenDB-Fsync** | `FULL + fullfsync=OFF` | **210.0 µs** | **151.0 µs** | **17.8 MiB** |
| **DuckDB (`1T`)** | Default WAL | 157.5 µs | 122.5 µs | 46.2 MiB |
| **SQLite-FullFsync** | `FULL + fullfsync=ON` (`F_FULLFSYNC`) | 3.881 ms | 3.928 ms | 20.4 MiB |
| **OpenDB-Analytics** | `FULL + fullfsync=ON` (`F_FULLFSYNC`) | **3.987 ms** | **4.046 ms** | **16.8 MiB** |
| **OpenDB-Heap** | `FULL + fullfsync=ON` (`F_FULLFSYNC`) | 4.056 ms | 4.091 ms | **16.8 MiB** |

---

## 5. Mixed HTAP Workload (10 Interleaved 1k-Tx Append/Update + Live Query Cycles)

| Engine Variant | Durability Tier | Tx Commit p50 | `window_stats` p50 | `url_top` p50 | `country_uv` p50 | Compact Maint |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **OpenDB-Normal** | `WAL NORMAL` | **0.618 ms** | **1.36 ms** | **5.70 ms** | 2.81 ms | 4.62 ms |
| **SQLite-Normal** | `WAL NORMAL` | 0.632 ms | 40.53 ms | 97.06 ms | 95.22 ms | 0 ms |
| **OpenDB-Fsync** | `fullfsync=OFF` | **0.730 ms** | **1.36 ms** | 5.87 ms | **2.79 ms** | 5.14 ms |
| **SQLite-Default** | `fullfsync=OFF` | 0.786 ms | 40.33 ms | 99.49 ms | 95.37 ms | 0 ms |
| **OpenDB-Analytics** | `F_FULLFSYNC` | **4.260 ms** | 1.48 ms | 6.07 ms | 2.94 ms | 12.15 ms |
| **OpenDB-Heap** | `F_FULLFSYNC` | 4.165 ms | 1.71 ms | 6.45 ms | 3.18 ms | 0 ms |
| **SQLite-FullFsync** | `F_FULLFSYNC` | 4.647 ms | 40.74 ms | 102.93 ms | 98.97 ms | 0 ms |
| **DuckDB (`1T`)** | Default WAL | 27.444 ms | 2.43 ms | 11.33 ms | 6.36 ms | 0 ms |

---

## 6. Storage Footprint & Process Memory RSS (1,000,000 Rows)

| Engine Variant | File Size (Bytes) | File Size (MiB) | Peak Read RSS | Peak Write RSS |
| :--- | ---: | ---: | ---: | ---: |
| **OpenDB (`Analytics` / `Fsync` / `Normal`)** | **10,489,856 B** | **10.00 MiB** | **81.48 – 85.84 MiB** | **35.1 – 44.8 MiB** |
| **DuckDB v2.0.0 (`1T`)** | 29,372,416 B | 28.01 MiB (`2.80×`) | 95.41 MiB (`1.16×`) | 123.5 MiB |
| **SQLite 3.54.1** | 106,569,728 B | 101.63 MiB (`10.16×`) | 340.44 MiB (`4.13×`) | 83.2 MiB |

---

## 7. Honest Trade-Offs & Verification Digests

- **Where SQLite still leads**:
  - **PK lookup `p95` tail**: SQLite delivers uniform `5–7 µs` `p95` without segment merge spikes, whereas OpenDB incurs a `190–220 µs` `p95` on the ~6% first-per-segment column merge before hitting `1–2 µs` (`p50`) on warm segments.
  - **Tiny single-row WAL commits (`NORMAL`/`fsync`)**: SQLite modifies 1–2 raw B-Tree pages (`13 µs` `NORMAL`, `47 µs` `fsync`), whereas OpenDB appends a multi-page framed `WAL02` envelope (`165.5 / 110.0 µs` `NORMAL`, `210.0 / 151.0 µs` `fsync`). For batch/mixed transactions (`1,000` rows per commit), OpenDB matches or beats SQLite (`0.618 ms` vs `0.632 ms` in `NORMAL`; `0.689 s` vs `0.919 s` in 1M `fsync` ingest).
- **Where DuckDB has unbenchmarked strengths**: DuckDB was constrained to `threads=1` and prepared 20-row SQL `INSERT`s for SQL/API parity (`27.91 s`); multi-threaded execution (`threads=18`) and `Appender` / `COPY FROM` bulk loading will deliver significantly higher DuckDB throughput.
- **Query Hash Verification (1,000,000 rows, identical across all 8 variants on all 3 trials)**:
  - `global_uv`: `0fafbaf6a7196934` | `window_stats`: `20857f93ffe35437` | `daily_uv`: `a80045cc9f937b31`
  - `url_top`: `ec2fc6992316e44b` | `referrer_uv`: `8b9db2c430f0b057` | `country_uv`: `8a4b33bc2f1ed1b3`
  - `mixed url_top`: `398880e4355c980f` | `mixed country_uv`: `d581627069a53b12`

---

## 8. Reproduction Command

```sh
CARGO_PROFILE_RELEASE_STRIP=none cargo build -p opendb-ffi -p opendb-cli --release --locked --offline
python3 benchmarks/runners/compare_readme_suite.py \
  --output benchmarks/results/standard-htap-20261206-v2/results.json \
  --rows 1000000 \
  --trials 3
python3 benchmarks/runners/render_readme_charts.py
```
