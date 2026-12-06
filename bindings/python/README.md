# OpenDB Python SDK

Python DB-API 2.0 (`PEP 249`) and Apache Arrow C Data Interface client for OpenDB.

- Zero required third-party dependencies (pure `ctypes` over `libopendb_ffi`).
- Optional zero-copy Arrow PyCapsule (`__arrow_c_schema__`, `__arrow_c_array__`, `__arrow_c_stream__`) support for PyArrow, Polars, Pandas, and DuckDB.
- Full support for `:memory:`, ChaCha20-Poly1305 page encryption (`passphrase` / 32-byte `raw_key`), `busy_timeout_ms`, savepoints, committed `read_snapshot`, Zero-ETL CSV/JSON/NDJSON/Parquet/SQLite (`read_sqlite`), and Okapi BM25 full-text search.

## Quick Start

```python
import opendb

conn = opendb.connect(":memory:")
conn.execute("CREATE TABLE events(id BIGINT PRIMARY KEY, country TEXT, metric DOUBLE)")
conn.executemany(
    "INSERT INTO events VALUES (?, ?, ?)",
    [(1, "US", 12.5), (2, "CN", 25.0), (3, "US", 18.0)],
)

cur = conn.execute(
    "SELECT country, COUNT(*) AS cnt, SUM(metric) AS total FROM events GROUP BY country ORDER BY total DESC"
)
print(cur.fetchall())
print(cur.to_dicts())

# Encrypted DB, Busy Timeout & FTS:
# enc = opendb.connect("app.odb", passphrase="secret", busy_timeout_ms=500)
# rows = opendb.read_sqlite("legacy.sqlite", "users").fetchall()
conn.close()
```
