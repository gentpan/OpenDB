#!/usr/bin/env python3
"""3-trial Plost-shaped 5-index 100k-row benchmark comparing OpenDB (Row+ByteBTree and HTAP),
SQLite (WAL, synchronous=NORMAL, fullfsync=OFF), and DuckDB (threads=1, memory_limit=1GB).
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "benchmarks/runners/native_plost_indexes.c"
DUCK_LIBS = (
    "duckdb_httplib",
    "duckdb_loadable_extensions",
    "autocomplete_extension",
    "core_functions_extension",
    "icu_extension",
    "json_extension",
    "parquet_extension",
    "tpcds_extension",
    "tpch_extension",
    "duckdb_static",
)
ENGINES = ("OpenDB-Row-ByteBTree", "OpenDB-HTAP-ByteBTree", "SQLite-Normal", "DuckDB")
ORDERS = [
    ["OpenDB-Row-ByteBTree", "OpenDB-HTAP-ByteBTree", "SQLite-Normal", "DuckDB"],
    ["SQLite-Normal", "DuckDB", "OpenDB-Row-ByteBTree", "OpenDB-HTAP-ByteBTree"],
    ["DuckDB", "OpenDB-HTAP-ByteBTree", "OpenDB-Row-ByteBTree", "SQLite-Normal"],
]
QUERIES = ("visitor", "session", "hash", "source", "window", "top")


def run(cmd, timeout=1800):
    res = subprocess.run([str(x) for x in cmd], text=True, capture_output=True, cwd=ROOT, timeout=timeout)
    if res.returncode != 0:
        raise RuntimeError(f"failed ({res.returncode}): {cmd}\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}")
    return res.stdout.strip()


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while blk := f.read(1048576):
            h.update(blk)
    return h.hexdigest()


def locate(env_name: str, pattern: str, req: str) -> Path:
    if env_name in os.environ:
        cand = Path(os.environ[env_name])
        if (cand / req).is_file():
            return cand
        raise RuntimeError(f"{env_name}={cand} missing {req}")
    for cand in reversed(sorted(Path.home().glob(pattern))):
        if (cand / req).is_file():
            return cand
    raise RuntimeError(f"Missing {req} under ~/{pattern}")


def build_binaries(build_dir: Path):
    sqlite_prefix = Path(os.environ.get("SQLITE_PREFIX", "/opt/homebrew/opt/sqlite"))
    duck_lib = locate("DUCKDB_LIB_DIR", "go/pkg/mod/go.duckdb.org/libduckdb/darwin-arm64@*", "libduckdb_static.a")
    duck_inc = locate("DUCKDB_INCLUDE_DIR", "go/pkg/mod/github.com/duckdb/duckdb-go-bindings@*/include", "duckdb.h")

    orig_ffi = ROOT / "target/release/libopendb_ffi.dylib"
    if not orig_ffi.is_file():
        raise RuntimeError(f"Missing {orig_ffi}")
    copied_ffi = build_dir / "libopendb_ffi.dylib"
    shutil.copy2(orig_ffi, copied_ffi)
    run(["install_name_tool", "-id", "@rpath/libopendb_ffi.dylib", copied_ffi])

    cc = ["cc", "-std=c11", "-O3", "-Wall", "-Wextra", "-Werror"]
    exes = {}

    for name, extra in (("OpenDB-Row-ByteBTree", ["-DOPENDB_TEXT_PK"]), ("OpenDB-HTAP-ByteBTree", [])):
        exe = build_dir / f"bench_{name.lower().replace('-', '_')}"
        exes[name] = exe
        run(cc + ["-DDB_OPENDB", *extra, "-I", ROOT / "crates/opendb-ffi/include",
                  SOURCE, "-L", build_dir, "-lopendb_ffi", f"-Wl,-rpath,{build_dir}", "-o", exe])

    exe_sql = build_dir / "bench_sqlite_normal"
    exes["SQLite-Normal"] = exe_sql
    run(cc + ["-DDB_SQLITE", "-I", sqlite_prefix / "include", SOURCE,
              "-L", sqlite_prefix / "lib", "-lsqlite3", f"-Wl,-rpath,{sqlite_prefix / 'lib'}", "-o", exe_sql])

    exe_duck = build_dir / "bench_duckdb"
    exes["DuckDB"] = exe_duck
    run(cc + ["-DDB_DUCKDB", "-I", duck_inc, "-c", SOURCE, "-o", build_dir / "duck.o"])
    run(["cc", "-std=c11", "-O3", "-I", duck_inc, "-I", duck_lib, "-c",
         duck_lib / "static_extension_loader.c", "-o", build_dir / "loader.o"])
    run(["clang++", build_dir / "duck.o", build_dir / "loader.o",
         *[duck_lib / f"lib{n}.a" for n in DUCK_LIBS], "-o", exe_duck])

    git_rev = run(["git", "rev-parse", "HEAD"])
    git_dirty_sha = hashlib.sha256(run(["git", "diff"]).encode()).hexdigest()
    meta = {
        "git_head": git_rev,
        "git_diff_sha256": git_dirty_sha,
        "cc": run(["cc", "--version"]).splitlines()[0],
        "opendb_ffi_sha256": digest(orig_ffi),
        "sqlite_library": str((sqlite_prefix / "lib/libsqlite3.dylib").resolve()),
        "sqlite_library_sha256": digest(sqlite_prefix / "lib/libsqlite3.dylib"),
        "duckdb_library_dir": str(duck_lib),
        "duckdb_static_sha256": digest(duck_lib / "libduckdb_static.a"),
        "native_source_sha256": digest(SOURCE),
        "binary_sha256": {k: digest(v) for k, v in exes.items()},
    }
    return exes, meta


def write_markdown(report: dict, out_md: Path):
    s = report["summary"]
    cfg = report["configuration"]
    lines = [
        "# OpenDB `ByteBTree` Secondary Index Benchmark (Plost 5-Index Workload)",
        "",
        f"- **Date (UTC)**: `{report['finished_utc']}`",
        f"- **Git Commit**: `{report['build']['git_head']}` (working tree diff SHA-256 `{report['build']['git_diff_sha256'][:16]}...`)",
        f"- **Host**: `{report['host']['cpu']}`, `{report['host']['logical_cpus']}` CPUs, `{report['host']['physical_memory_bytes'] // (1024**3)} GiB` RAM, macOS `{report['host']['os_product_version']}`",
        f"- **Dataset**: `{cfg['rows']:,}` rows x 27 Plost `events_v2` columns, 1,000 rows/tx, 30,000 distinct 38-char `user_id`, 40,000 distinct 32-char `session_id`, 50% `session_visitor_id`, 20% unique `source_id`, 5 secondary indexes created upfront.",
        f"- **Trials**: `{cfg['trials']}` (median reported; rotated engine execution order per trial; all query FNV-1a hashes verified identical across all 4 variants).",
        "",
        "## Engine Configuration & Schema Notes",
        "",
        "- **OpenDB-Row-ByteBTree**: Pure row storage + all 5 Plost `ByteBTree` secondary indexes active (uses `id TEXT PRIMARY KEY` `'00000001'..'00100000'` to stay on pure Row storage without auto-tiering to Analytics, so it carries 1 extra unique `ByteBTree` PK index + 5 secondary indexes; `PRAGMA journal_mode=WAL; synchronous=NORMAL; fullfsync=OFF; cache_size=-65536`).",
        "- **OpenDB-HTAP-ByteBTree**: Exact Plost production schema (`id BIGINT PRIMARY KEY` + 5 indexes upfront); auto-tiers hot rows past `16,384` rows into `Analytics` cold column segments while maintaining the `ByteBTree` unique partial index `events_source` (`PRAGMA synchronous=NORMAL; fullfsync=OFF; cache_size=-65536`).",
        "- **SQLite-Normal**: Exact Plost production schema (`id BIGINT PRIMARY KEY` + 5 indexes upfront; `PRAGMA journal_mode=WAL; synchronous=NORMAL; fullfsync=OFF; cache_size=-65536`).",
        "- **DuckDB**: `threads=1, memory_limit=1GB` with non-partial ART indexes (`DuckDB` does not support `WHERE` partial or `DESC` secondary indexes, so `events_hash_time` and `events_source` are non-partial non-unique ART indexes).",
        "",
        "## Summary Results (Median of 3 Trials)",
        "",
        "| Engine | DB Size (MiB) | Bytes/Row | Write+Index (s) | Ingest (rows/s) | 100x VisitorIdx (ms) | 100x SessionIdx (ms) | 100x PartialHash (ms) | 100x UniqueSrc (ms) | TimeWindow Agg (ms) | TopPathname Agg (ms) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for eng in ENGINES:
        e = s[eng]
        lines.append(
            f"| {eng} | {e['db_mib']:.2f} | {e['bytes_per_row']:.1f} | {e['write_sec']:.3f} | "
            f"{e['rows_per_sec']:,.0f} | {e['visitor_ms']:.2f} | {e['session_ms']:.2f} | "
            f"{e['hash_ms']:.2f} | {e['source_ms']:.2f} | {e['window_ms']:.2f} | {e['top_ms']:.2f} |"
        )
    lines.extend([
        "",
        "## Plan Verification (EXPLAIN on 100,000 Rows)",
        "",
        "- **OpenDB-Row-ByteBTree**:",
        f"  - visitor query: `{report['explain']['row_visitor']}`",
        f"  - session query: `{report['explain']['row_session']}`",
        f"  - hash query: `{report['explain']['row_hash']}`",
        f"  - unique source query: `{report['explain']['row_source']}`",
        "- **OpenDB-HTAP-ByteBTree**:",
        f"  - unique source query: `{report['explain']['htap_source']}`",
        f"  - window query: `{report['explain']['htap_window']}`",
        "",
        f"Note on `100x UniqueSrc`: Both `OpenDB-Row-ByteBTree` ({s['OpenDB-Row-ByteBTree']['source_ms']:.2f} ms, `EXPLAIN` above shows `SecondaryIndex(events_site_time)` scanning all rows for `site_id=1`) and `SQLite-Normal` ({s['SQLite-Normal']['source_ms']:.2f} ms) ran the same `WHERE site_id = ? AND source_id = ?` SQL without `AND source_id <> ''`, so the partial index `events_source` (`WHERE source_id <> ''`) was not matched against `site_id`+`source_id` without repeating the partial predicate.",
        "",
        "## Reproduction",
        "",
        "```bash",
        f"python3 {Path(__file__).resolve()} --rows {cfg['rows']} --trials {cfg['trials']} --probes {cfg['probes']} --output-dir {out_md.parent}",
        "```",
    ])
    out_md.write_text("\n".join(lines) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=100000)
    ap.add_argument("--trials", type=int, default=3)
    ap.add_argument("--probes", type=int, default=100)
    ap.add_argument("--output-dir", type=Path,
                    default=ROOT / "benchmarks/results/2026-12-11-byte-btree-secondary-indexes")
    args = ap.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    started = dt.datetime.now(dt.timezone.utc).isoformat()

    ext_map = {
        "OpenDB-Row-ByteBTree": ".odb",
        "OpenDB-HTAP-ByteBTree": ".odb",
        "SQLite-Normal": ".sqlite",
        "DuckDB": ".duckdb",
    }

    with tempfile.TemporaryDirectory(prefix="odb_plost_bench_") as td:
        troot = Path(td)
        bdir = troot / "bin"
        bdir.mkdir()
        exes, build_meta = build_binaries(bdir)

        trials_data = []
        explain_info = {}
        odb_cli = ROOT / "target/release/opendb"

        for t_idx in range(args.trials):
            tdir = troot / f"trial_{t_idx}"
            tdir.mkdir()
            order = ORDERS[t_idx % len(ORDERS)]
            t_res = {}
            print(f"[trial {t_idx + 1}/{args.trials}] order={order}", flush=True)
            for eng in order:
                dbp = tdir / f"{eng}{ext_map[eng]}"
                w = json.loads(run([exes[eng], "write", dbp, str(args.rows)]))
                assert w["wal_bytes"] == 0, f"{eng} non-zero WAL: {w['wal_bytes']}"
                # Read run twice to avoid cold process page-table noise or keep 1st cold+warm?
                # Wait: run 1 read after OS file exists (following 100 probes internally)
                r = json.loads(run([exes[eng], "read", dbp, str(args.rows), str(args.probes)]))
                t_res[eng] = {"write": w, "read": r}
                print(f"  {eng}: size={w['db_bytes']/(1024*1024):.2f}MiB write={w['seconds']:.3f}s "
                      f"vis={r['visitor_sec']*1e3:.2f}ms win={r['window_sec']*1e3:.2f}ms top={r['top_sec']*1e3:.2f}ms",
                      flush=True)
                if t_idx == 0 and eng in ("OpenDB-Row-ByteBTree", "OpenDB-HTAP-ByteBTree"):
                    sample = json.loads(run([
                        odb_cli, dbp, "--mode", "json", "-c",
                        "SELECT site_id, user_id, session_id, session_visitor_id, source_id "
                        "FROM events_v2 WHERE site_id=1 AND source_id <> '' AND session_visitor_id <> '' LIMIT 1"
                    ]))["rows"][0]
                    s_uid, s_sid, s_svid, s_src = sample[1], sample[2], sample[3], sample[4]
                    def grab_plan(sql):
                        out = run([odb_cli, dbp, "--mode", "json", "-c", f"EXPLAIN {sql}"])
                        rows = json.loads(out)["rows"]
                        return " -> ".join(f"{row[1]}({row[2]})" for row in rows)
                    if eng == "OpenDB-Row-ByteBTree":
                        explain_info["row_visitor"] = grab_plan(f"SELECT COUNT(*) FROM events_v2 WHERE site_id=1 AND user_id='{s_uid}'")
                        explain_info["row_session"] = grab_plan(f"SELECT COUNT(*) FROM events_v2 WHERE site_id=1 AND session_id='{s_sid}'")
                        explain_info["row_hash"] = grab_plan(f"SELECT COUNT(*) FROM events_v2 WHERE site_id=1 AND session_visitor_id='{s_svid}'")
                        explain_info["row_source"] = grab_plan(f"SELECT timestamp, pathname FROM events_v2 WHERE site_id=1 AND source_id='{s_src}'")
                    else:
                        explain_info["htap_source"] = grab_plan(f"SELECT timestamp, pathname FROM events_v2 WHERE site_id=1 AND source_id='{s_src}'")
                        explain_info["htap_window"] = grab_plan("SELECT COUNT(*) FROM events_v2 WHERE site_id=1 AND timestamp>=1794000000 AND timestamp<1794700000")

            for q in QUERIES:
                hset = {t_res[eng]["read"]["hashes"][q] for eng in ENGINES}
                assert len(hset) == 1, f"Trial {t_idx + 1} hash mismatch on {q}: {hset}"
            trials_data.append({"trial": t_idx + 1, "order": order, "engines": t_res})

    summary = {}
    for eng in ENGINES:
        wr = [t["engines"][eng]["write"] for t in trials_data]
        rd = [t["engines"][eng]["read"] for t in trials_data]
        db_bytes = statistics.median(x["db_bytes"] for x in wr)
        summary[eng] = {
            "db_bytes": int(db_bytes),
            "db_mib": db_bytes / (1024 * 1024),
            "bytes_per_row": db_bytes / args.rows,
            "write_sec": statistics.median(x["seconds"] for x in wr),
            "rows_per_sec": statistics.median(x["rows_per_sec"] for x in wr),
            "write_peak_rss_mib": statistics.median(x["peak_rss_bytes"] for x in wr) / (1024 * 1024),
            "visitor_ms": statistics.median(x["visitor_sec"] for x in rd) * 1e3,
            "session_ms": statistics.median(x["session_sec"] for x in rd) * 1e3,
            "hash_ms": statistics.median(x["hash_sec"] for x in rd) * 1e3,
            "source_ms": statistics.median(x["source_sec"] for x in rd) * 1e3,
            "window_ms": statistics.median(x["window_sec"] for x in rd) * 1e3,
            "top_ms": statistics.median(x["top_sec"] for x in rd) * 1e3,
            "read_peak_rss_mib": statistics.median(x["peak_rss_bytes"] for x in rd) / (1024 * 1024),
        }

    report = {
        "schema_version": 1,
        "profile": "plost-events-v2-5indexes-100k",
        "started_utc": started,
        "finished_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "reproduction_command": [sys.executable, str(Path(__file__).resolve()), *sys.argv[1:]],
        "configuration": {
            "rows": args.rows,
            "trials": args.trials,
            "probes": args.probes,
            "tx_rows": 1000,
            "cache": "OpenDB/SQLite cache_size=-65536 (~64 MiB); DuckDB threads=1 memory_limit=1GB",
            "durability": "OpenDB/SQLite WAL synchronous=NORMAL fullfsync=OFF checkpoint(TRUNCATE); DuckDB default CHECKPOINT",
        },
        "host": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "cpu": run(["sysctl", "-n", "machdep.cpu.brand_string"]),
            "physical_memory_bytes": int(run(["sysctl", "-n", "hw.memsize"])),
            "logical_cpus": os.cpu_count(),
            "os_product_version": run(["sw_vers", "-productVersion"]),
        },
        "build": build_meta,
        "explain": explain_info,
        "trials": trials_data,
        "summary": summary,
    }

    out_json = args.output_dir / "report.json"
    out_md = args.output_dir / "README.md"
    out_json.write_text(json.dumps(report, indent=2) + "\n")
    write_markdown(report, out_md)
    print(f"[done] Wrote {out_json} and {out_md}", flush=True)


if __name__ == "__main__":
    main()
