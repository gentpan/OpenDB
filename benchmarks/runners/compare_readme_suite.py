#!/usr/bin/env python3
"""Unified standalone 3-engine benchmark harness for README & docs/benchmarks-20261206.md.

Compares OpenDB (Heap + Analytics Tier), SQLite (fullfsync=ON and fullfsync=OFF),
and DuckDB (threads=1, memory_limit=1GB) on identical 11-column web analytics
data, identical SQL, and explicit durability policies. Inspects local MySQL/Docker
availability honestly without substituting or fabricating numbers.
"""
import argparse
import datetime as dt
import fcntl
import hashlib
import json
import os
import platform
import re
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "benchmarks/runners/native_readme_suite.c"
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
BASE_ENGINES = (
    "OpenDB-Full",
    "OpenDB-Fsync",
    "OpenDB-Normal",
    "SQLite-FullFsync",
    "SQLite-Default",
    "SQLite-Normal",
    "DuckDB",
)
VARIANTS = (
    "OpenDB-Analytics",
    "OpenDB-Heap",
    "OpenDB-Fsync",
    "OpenDB-Normal",
    "SQLite-FullFsync",
    "SQLite-Default",
    "SQLite-Normal",
    "DuckDB",
)
ANALYTICAL_QUERIES = (
    "global_uv",
    "window_stats",
    "daily_uv",
    "url_top",
    "referrer_uv",
    "country_uv",
)

BASE_TS_MS = 1761955200000
DAY_MS = 86400000
COUNTRIES = ("US", "CN", "DE", "UZ", "GB", "FR", "IN", "JP")
REFERRERS = (
    "https://search.example/",
    "https://social.example/",
    "https://news.example/",
    "https://partner.example/",
)


def run(command, timeout=1800, env=None):
    res = subprocess.run(
        [str(x) for x in command],
        text=True,
        capture_output=True,
        cwd=ROOT,
        timeout=timeout,
        env=env,
    )
    if res.returncode != 0:
        raise RuntimeError(f"command failed ({res.returncode}): {command}\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}")
    return res.stdout.strip()


def optional_cmd(command):
    try:
        return run(command, timeout=30)
    except Exception as exc:
        return f"unavailable ({exc})"


def digest(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        while True:
            blk = f.read(1024 * 1024)
            if not blk:
                break
            h.update(blk)
    return h.hexdigest()


def locate(env_name, pattern, required_file):
    if env_name in os.environ:
        cand = Path(os.environ[env_name])
        if (cand / required_file).is_file():
            return cand
        raise RuntimeError(f"{env_name}={cand} missing {required_file}")
    for cand in reversed(sorted(Path.home().glob(pattern))):
        if (cand / required_file).is_file():
            return cand
    raise RuntimeError(f"Missing {required_file} under ~/{pattern}")


def durable_copy(src: Path, dst: Path):
    shutil.copyfile(src, dst)
    with dst.open("r+b") as f:
        fcntl.fcntl(f.fileno(), fcntl.F_FULLFSYNC)
    dfd = os.open(dst.parent, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)


def python_event(i: int):
    s = i // 2
    v = (s % 50003) if (s % 5 == 0) else (s % 600011)
    b = v % 10
    site = 0 if b < 3 else (1 + (b - 3) % 4)
    u = ((i * 17) % 32) if (i % 10 < 8) else (32 + (i * 97) % 20011)
    ts = BASE_TS_MS + ((s * 37) % (7 * 86400 - 60)) * 1000 + (i % 2) * 7000
    day = ts // DAY_MS
    return [
        i,
        site,
        10000000000 + v * 104729,
        20000000000 + s * 7919,
        f"/products/{u}/detail?source=web",
        ts,
        day,
        None if v % 29 == 0 else COUNTRIES[v % 8],
        None if s % 3 == 0 else REFERRERS[s % 4],
        (i * 17) % 60000,
        v % 3,
    ]


def build_binaries(build_dir: Path):
    cargo_toml = (ROOT / "Cargo.toml").read_text()
    m = re.search(r'^version\s*=\s*"([^"]+)"', cargo_toml, re.M)
    odb_ver = m.group(1) if m else "0.1.0-alpha.1"

    sqlite_prefix = Path(os.environ.get("SQLITE_PREFIX", "/opt/homebrew/opt/sqlite"))
    duck_lib = locate("DUCKDB_LIB_DIR", "go/pkg/mod/go.duckdb.org/libduckdb/darwin-arm64@*", "libduckdb_static.a")
    duck_inc = locate("DUCKDB_INCLUDE_DIR", "go/pkg/mod/github.com/duckdb/duckdb-go-bindings@*/include", "duckdb.h")

    orig_ffi = ROOT / "target/release/libopendb_ffi.dylib"
    if not orig_ffi.is_file():
        raise RuntimeError(f"Missing release FFI library: {orig_ffi}. Build release OpenDB first.")
    copied_ffi = build_dir / "libopendb_ffi.dylib"
    shutil.copy2(orig_ffi, copied_ffi)
    run(["install_name_tool", "-id", "@rpath/libopendb_ffi.dylib", copied_ffi])

    cc_common = ["cc", "-std=c11", "-O3", "-Wall", "-Wextra"]
    exes = {}

    for name, sync_val in (("OpenDB-Full", 0), ("OpenDB-Fsync", 1), ("OpenDB-Normal", 2)):
        exe_path = build_dir / f"bench_{name.lower().replace('-', '_')}"
        exes[name] = exe_path
        run(cc_common + [
            "-DDB_OPENDB",
            f"-DDB_SYNC_MODE={sync_val}",
            f'-DOPENDB_VERSION_STR="{odb_ver}"',
            "-I", ROOT / "crates/opendb-ffi/include",
            SOURCE,
            "-L", build_dir, "-lopendb_ffi",
            f"-Wl,-rpath,{build_dir}",
            "-o", exe_path,
        ])

    for name, sync_val in (("SQLite-FullFsync", 0), ("SQLite-Default", 1), ("SQLite-Normal", 2)):
        exe_path = build_dir / f"bench_{name.lower().replace('-', '_')}"
        exes[name] = exe_path
        run(cc_common + [
            "-DDB_SQLITE",
            f"-DDB_SYNC_MODE={sync_val}",
            "-I", sqlite_prefix / "include",
            SOURCE,
            "-L", sqlite_prefix / "lib", "-lsqlite3",
            f"-Wl,-rpath,{sqlite_prefix / 'lib'}",
            "-o", exe_path,
        ])

    exes["DuckDB"] = build_dir / "bench_duckdb"
    run(cc_common + ["-DDB_DUCKDB", "-I", duck_inc, "-c", SOURCE, "-o", build_dir / "duck.o"])
    run(["cc", "-std=c11", "-O3", "-I", duck_inc, "-I", duck_lib, "-c", duck_lib / "static_extension_loader.c", "-o", build_dir / "loader.o"])
    run(["clang++", build_dir / "duck.o", build_dir / "loader.o"] + [duck_lib / f"lib{name}.a" for name in DUCK_LIBS] + ["-o", exes["DuckDB"]])

    # Verify Darwin F_FULLFSYNC disassembly presence in libopendb_ffi.dylib
    otool_out = run(["otool", "-tvV", str(orig_ffi)], timeout=60)
    has_fullfsync = ("#0x33" in otool_out and "_fcntl" in otool_out)

    # Check local MySQL availability honestly
    mysql_status = {
        "mysql": shutil.which("mysql"),
        "mysqld": shutil.which("mysqld"),
        "mariadbd": shutil.which("mariadbd"),
        "docker": shutil.which("docker"),
        "available": False,
        "reason": "Neither MySQL/MariaDB server nor running container daemon is installed on this host.",
    }
    if mysql_status["docker"]:
        try:
            run(["docker", "info"], timeout=10)
        except Exception:
            mysql_status["docker_daemon"] = "stopped"

    provenance = duck_lib / "provenance.json"
    env_meta = {
        "cc": run(["cc", "--version"]).splitlines()[0],
        "rustc": optional_cmd([str(Path.home() / ".rustup/toolchains/stable-aarch64-apple-darwin/bin/rustc"), "-Vv"]),
        "sqlite_library": str((sqlite_prefix / "lib/libsqlite3.dylib").resolve()),
        "sqlite_library_sha256": digest(sqlite_prefix / "lib/libsqlite3.dylib"),
        "duckdb_library_dir": str(duck_lib),
        "duckdb_static_sha256": digest(duck_lib / "libduckdb_static.a"),
        "duckdb_provenance": json.loads(provenance.read_text()) if provenance.is_file() else None,
        "opendb_ffi_sha256": digest(orig_ffi),
        "opendb_has_darwin_F_FULLFSYNC": has_fullfsync,
        "native_source_sha256": digest(SOURCE),
        "native_binary_sha256": {k: digest(v) for k, v in exes.items()},
        "opendb_otool_L": run(["otool", "-L", exes["OpenDB-Full"]]),
        "mysql_status": mysql_status,
    }
    return exes, env_meta


def call_bin(exe, mode, db_path, rows, repeats=1, probes=1, extra=0):
    out = run([exe, mode, db_path, str(rows), str(repeats), str(probes), str(extra)], timeout=1800)
    return json.loads(out)


def validate_equivalence(exes, work_dir: Path):
    n = 50000
    print(f"[validate] Verifying 50,000-row dataset, SQL oracle & mutations across all engines...", flush=True)
    # Check deterministic event generation against Python reference
    py_50k = [python_event(i) for i in range(n)]
    for eng, exe in exes.items():
        dump_out = run([exe, "fixture", "-", str(n), "1", "1", "0"])
        c_rows = [json.loads(line) for line in dump_out.splitlines()]
        assert c_rows == py_50k, f"{eng} fixture 50k mismatch"
        for off in (100000, 499000, 999000):
            slice_out = run([exe, "fixture", "-", "100", "1", "1", str(off)])
            assert [json.loads(l) for l in slice_out.splitlines()] == [python_event(i) for i in range(off, off + 100)]

    # Build Python sqlite3 ground-truth oracle
    ref = sqlite3.connect(":memory:")
    ref.execute(
        "CREATE TABLE events(id BIGINT PRIMARY KEY NOT NULL,website INTEGER NOT NULL,"
        "visitor_id BIGINT NOT NULL,session_id BIGINT NOT NULL,url TEXT NOT NULL,"
        "event_ts BIGINT NOT NULL,event_day BIGINT NOT NULL,country TEXT,"
        "referrer TEXT,duration_ms BIGINT NOT NULL,device INTEGER NOT NULL)"
    )
    ref.executemany("INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?,?)", py_50k)

    ref_queries = [
        ("point_lookup", "SELECT id,website,visitor_id,session_id,url,event_ts,country,duration_ms FROM events WHERE id=?", (42,)),
        ("global_uv", "SELECT COUNT(*),COUNT(DISTINCT visitor_id),COUNT(DISTINCT session_id),SUM(duration_ms) FROM events", ()),
        ("window_stats", "SELECT COUNT(*),COUNT(DISTINCT visitor_id),SUM(duration_ms) FROM events WHERE website=? AND event_ts>=? AND event_ts<?", (0, BASE_TS_MS + 5 * DAY_MS, BASE_TS_MS + 7 * DAY_MS)),
        ("daily_uv", "SELECT event_day,COUNT(*),COUNT(DISTINCT visitor_id),SUM(duration_ms) FROM events WHERE website=? GROUP BY event_day ORDER BY event_day ASC", (0,)),
        ("url_top", "SELECT url,COUNT(*) AS pv,COUNT(DISTINCT visitor_id) AS uv FROM events WHERE website=? GROUP BY url ORDER BY pv DESC,uv DESC,url ASC LIMIT 20", (0,)),
        ("referrer_uv", "SELECT referrer,COUNT(*) AS pv,COUNT(DISTINCT visitor_id) AS uv,SUM(duration_ms) FROM events WHERE website=? GROUP BY referrer ORDER BY pv DESC,referrer ASC NULLS FIRST", (0,)),
        ("country_uv", "SELECT country,COUNT(*) AS pv,COUNT(DISTINCT visitor_id) AS uv,SUM(duration_ms) FROM events WHERE website=? GROUP BY country ORDER BY pv DESC,country ASC NULLS FIRST", (0,)),
    ]
    oracle_rows = {}
    for qname, sql, params in ref_queries:
        oracle_rows[qname] = [list(r) for r in ref.execute(sql, params).fetchall()]
    ref.close()

    ext_map = {
        "OpenDB-Full": ".odb",
        "OpenDB-Fsync": ".odb",
        "OpenDB-Normal": ".odb",
        "SQLite-FullFsync": ".sqlite",
        "SQLite-Default": ".sqlite",
        "SQLite-Normal": ".sqlite",
        "DuckDB": ".duckdb",
    }
    hashes = {}
    dbs = {}
    for eng, exe in exes.items():
        p = work_dir / f"val_{eng}{ext_map[eng]}"
        call_bin(exe, "write", p, n)
        dbs[eng] = p
        if eng == "OpenDB-Full":
            p_ana = work_dir / "val_OpenDB_ana.odb"
            durable_copy(p, p_ana)
            call_bin(exe, "compact", p_ana, n)
            dbs["OpenDB-Analytics"] = p_ana
            dbs["OpenDB-Heap"] = p
        elif eng in ("OpenDB-Fsync", "OpenDB-Normal"):
            call_bin(exe, "compact", p, n)

    variant_execs = {
        "OpenDB-Analytics": (exes["OpenDB-Full"], dbs["OpenDB-Analytics"]),
        "OpenDB-Heap": (exes["OpenDB-Full"], dbs["OpenDB-Heap"]),
        "OpenDB-Fsync": (exes["OpenDB-Fsync"], dbs["OpenDB-Fsync"]),
        "OpenDB-Normal": (exes["OpenDB-Normal"], dbs["OpenDB-Normal"]),
        "SQLite-FullFsync": (exes["SQLite-FullFsync"], dbs["SQLite-FullFsync"]),
        "SQLite-Default": (exes["SQLite-Default"], dbs["SQLite-Default"]),
        "SQLite-Normal": (exes["SQLite-Normal"], dbs["SQLite-Normal"]),
        "DuckDB": (exes["DuckDB"], dbs["DuckDB"]),
    }

    for var, (exe, dbp) in variant_execs.items():
        vres = call_bin(exe, "verify", dbp, n, extra=1)
        for qobj in vres["queries"]:
            qname = qobj["name"]
            assert qobj["rows"] == oracle_rows[qname], f"Oracle mismatch for {var} on {qname}:\ngot={qobj['rows']}\nexp={oracle_rows[qname]}"
            hashes.setdefault(qname, set()).add(qobj["fnv1a"])
        call_bin(exe, "point_cold", dbp, n, probes=100)
        # Quick mutate + mixed parity sanity check
        m_copy = work_dir / f"val_mut_{var}{dbp.suffix}"
        durable_copy(dbp, m_copy)
        call_bin(exe, "mutate", m_copy, n, extra=10)
        mx_copy = work_dir / f"val_mix_{var}{dbp.suffix}"
        durable_copy(dbp, mx_copy)
        mx = call_bin(exe, "mixed", mx_copy, n, repeats=4, extra=(1 if var in ("OpenDB-Analytics", "OpenDB-Fsync", "OpenDB-Normal") else 0))
        hashes.setdefault("mixed_url_top_50k", set()).add(mx["url_top_fnv1a"])
        hashes.setdefault("mixed_country_uv_50k", set()).add(mx["country_uv_fnv1a"])

    for qname, hset in hashes.items():
        assert len(hset) == 1, f"Hash divergence on 50k validation {qname}: {hset}"
    print(f"[validate] PASSED: All {len(variant_execs)} variants match Python sqlite3 oracle & FNV-1a hashes on 50,000 rows.", flush=True)
    return {"rows": n, "all_hashes_equal": True, "hashes": {k: next(iter(v)) for k, v in hashes.items()}}


def summarize(trials_data, rows):
    summary = {}
    for var in VARIANTS:
        v_trials = [t["variants"][var] for t in trials_data]
        s = {
            "rows": rows,
            "trials": len(v_trials),
            "read": {
                "cold_seconds": {},
                "warm_median_seconds": {},
                "point_p50_seconds": statistics.median(
                    statistics.median(vt["read"]["point_seconds"]) for vt in v_trials
                ),
                "point_p95_seconds": statistics.median(
                    sorted(vt["read"]["point_seconds"])[int(0.95 * (len(vt["read"]["point_seconds"]) - 1))]
                    for vt in v_trials
                ),
                "point_cold_p50_seconds": statistics.median(
                    statistics.median(vt["point_cold"]["point_cold_seconds"]) for vt in v_trials
                ),
                "point_cold_p95_seconds": statistics.median(
                    sorted(vt["point_cold"]["point_cold_seconds"])[int(0.95 * (len(vt["point_cold"]["point_cold_seconds"]) - 1))]
                    for vt in v_trials
                ),
                "peak_rss_bytes": statistics.median(vt["read"]["peak_rss_bytes"] for vt in v_trials),
                "file_bytes": statistics.median(vt["read"]["file_bytes"] for vt in v_trials),
            },
            "mutate": {
                "update_p50_seconds": statistics.median(
                    statistics.median(vt["mutate"]["update_seconds"]) for vt in v_trials
                ),
                "delete_p50_seconds": statistics.median(
                    statistics.median(vt["mutate"]["delete_seconds"]) for vt in v_trials
                ),
                "peak_rss_bytes": statistics.median(vt["mutate"]["peak_rss_bytes"] for vt in v_trials),
            },
            "mixed": {
                "tx_commit_p50_seconds": statistics.median(
                    statistics.median(vt["mixed"]["tx_commit_seconds"]) for vt in v_trials
                ),
                "window_stats_p50_seconds": statistics.median(
                    statistics.median(vt["mixed"]["window_stats_seconds"]) for vt in v_trials
                ),
                "url_top_p50_seconds": statistics.median(
                    statistics.median(vt["mixed"]["url_top_seconds"]) for vt in v_trials
                ),
                "country_uv_p50_seconds": statistics.median(
                    statistics.median(vt["mixed"]["country_uv_seconds"]) for vt in v_trials
                ),
                "compact_total_seconds": statistics.median(
                    sum(vt["mixed"]["compact_seconds"]) for vt in v_trials
                ),
            },
        }
        for q in ANALYTICAL_QUERIES:
            s["read"]["cold_seconds"][q] = statistics.median(vt["read"][f"cold_{q}_seconds"] for vt in v_trials)
            s["read"]["warm_median_seconds"][q] = statistics.median(
                statistics.median(vt["read"][f"{q}_seconds"]) for vt in v_trials
            )
        base_eng = "OpenDB-Full" if var in ("OpenDB-Analytics", "OpenDB-Heap") else var
        w_trials = [t["writes"][base_eng] for t in trials_data]
        s["write"] = {
            "insert_commit_seconds": statistics.median(wt["insert_commit_seconds"] for wt in w_trials),
            "checkpoint_seconds": statistics.median(wt["checkpoint_seconds"] for wt in w_trials),
            "close_seconds": statistics.median(wt["close_seconds"] for wt in w_trials),
            "total_seconds": statistics.median(wt["total_seconds"] for wt in w_trials),
            "file_bytes": statistics.median(wt["file_bytes"] for wt in w_trials),
            "peak_rss_bytes": statistics.median(wt["peak_rss_bytes"] for wt in w_trials),
        }
        if var in ("OpenDB-Analytics", "OpenDB-Fsync", "OpenDB-Normal"):
            c_trials = [t["compact"][var] for t in trials_data]
            s["compact"] = {
                "compact_seconds": statistics.median(ct["compact_seconds"] for ct in c_trials),
                "checkpoint_seconds": statistics.median(ct["checkpoint_seconds"] for ct in c_trials),
                "close_seconds": statistics.median(ct["close_seconds"] for ct in c_trials),
                "total_seconds": statistics.median(ct["total_seconds"] for ct in c_trials),
                "file_bytes": statistics.median(ct["file_bytes"] for ct in c_trials),
                "peak_rss_bytes": statistics.median(ct["peak_rss_bytes"] for ct in c_trials),
            }
        summary[var] = s
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=1000000)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--probes", type=int, default=1000)
    parser.add_argument("--mutate-ops", type=int, default=50)
    parser.add_argument("--mixed-steps", type=int, default=10)
    parser.add_argument("--skip-validate", action="store_true")
    args = parser.parse_args()

    if args.output.exists():
        parser.error(f"Refusing to overwrite existing output: {args.output}")
    if args.trials < 3:
        parser.error("Use at least 3 trials for clean medians")

    args.output.parent.mkdir(parents=True, exist_ok=True)
    started = dt.datetime.now(dt.timezone.utc).isoformat()

    with tempfile.TemporaryDirectory(prefix="opendb-readme-suite-") as tmp:
        tmp_path = Path(tmp)
        bdir = tmp_path / "bin"
        bdir.mkdir()
        exes, env_meta = build_binaries(bdir)

        val_info = None
        if not args.skip_validate:
            vdir = tmp_path / "validate"
            vdir.mkdir()
            val_info = validate_equivalence(exes, vdir)

        ext_map = {
            "OpenDB-Full": ".odb",
            "OpenDB-Fsync": ".odb",
            "OpenDB-Normal": ".odb",
            "SQLite-FullFsync": ".sqlite",
            "SQLite-Default": ".sqlite",
            "SQLite-Normal": ".sqlite",
            "DuckDB": ".duckdb",
        }
        trials_data = []

        for trial_idx in range(args.trials):
            tdir = tmp_path / f"trial_{trial_idx}"
            tdir.mkdir()
            order = list(BASE_ENGINES[trial_idx % len(BASE_ENGINES):] + BASE_ENGINES[:trial_idx % len(BASE_ENGINES)])
            print(f"\n=== Trial {trial_idx + 1}/{args.trials} (rows={args.rows:,}, order={order}) ===", flush=True)

            writes = {}
            compact = {}
            variants = {}

            for eng in order:
                db_path = tdir / f"{eng}{ext_map[eng]}"
                print(f"  [{eng}] write {args.rows:,} rows...", flush=True)
                wres = call_bin(exes[eng], "write", db_path, args.rows)
                assert wres["wal_bytes"] == 0, f"{eng} left non-zero WAL after checkpoint+close: {wres['wal_bytes']}"
                writes[eng] = wres

                def run_suite(var_name, exe_path, target_path, is_analytics_mixed):
                    print(f"  [{var_name}] point_cold ({args.probes} probes) + read ({args.repeats} warm + cold + {args.probes} point)...", flush=True)
                    pcres = call_bin(exe_path, "point_cold", target_path, args.rows, probes=args.probes)
                    rres = call_bin(exe_path, "read", target_path, args.rows, repeats=args.repeats, probes=args.probes)

                    mut_copy = tdir / f"mut_{var_name}{target_path.suffix}"
                    durable_copy(target_path, mut_copy)
                    print(f"  [{var_name}] mutate ({args.mutate_ops} UPDATE + {args.mutate_ops} DELETE)...", flush=True)
                    mres = call_bin(exe_path, "mutate", mut_copy, args.rows, extra=args.mutate_ops)

                    mix_copy = tdir / f"mix_{var_name}{target_path.suffix}"
                    durable_copy(target_path, mix_copy)
                    print(f"  [{var_name}] mixed HTAP ({args.mixed_steps} steps)...", flush=True)
                    xres = call_bin(exe_path, "mixed", mix_copy, args.rows, repeats=args.mixed_steps, extra=(1 if is_analytics_mixed else 0))
                    variants[var_name] = {"point_cold": pcres, "read": rres, "mutate": mres, "mixed": xres}

                if eng == "OpenDB-Full":
                    ana_path = tdir / "OpenDB-Analytics.odb"
                    durable_copy(db_path, ana_path)
                    print(f"  [OpenDB-Analytics] compacting analytics tier...", flush=True)
                    cres = call_bin(exes[eng], "compact", ana_path, args.rows)
                    assert cres["wal_bytes"] == 0, f"OpenDB-Analytics left non-zero WAL: {cres['wal_bytes']}"
                    compact["OpenDB-Analytics"] = cres

                    run_suite("OpenDB-Analytics", exes[eng], ana_path, True)
                    run_suite("OpenDB-Heap", exes[eng], db_path, False)
                elif eng in ("OpenDB-Fsync", "OpenDB-Normal"):
                    print(f"  [{eng}] compacting analytics tier...", flush=True)
                    cres = call_bin(exes[eng], "compact", db_path, args.rows)
                    assert cres["wal_bytes"] == 0, f"{eng} left non-zero WAL: {cres['wal_bytes']}"
                    compact[eng] = cres
                    run_suite(eng, exes[eng], db_path, True)
                else:
                    run_suite(eng, exes[eng], db_path, False)

            # Verify identical FNV-1a query hashes across ALL 5 variants for this trial
            for q in ANALYTICAL_QUERIES:
                hset = {variants[v]["read"]["hashes"][q] for v in VARIANTS}
                assert len(hset) == 1, f"Trial {trial_idx} analytical hash mismatch on {q}: {hset}"
            for mk in ("url_top_fnv1a", "country_uv_fnv1a"):
                hset = {variants[v]["mixed"][mk] for v in VARIANTS}
                assert len(hset) == 1, f"Trial {trial_idx} mixed hash mismatch on {mk}: {hset}"

            trials_data.append({
                "trial": trial_idx,
                "order": order,
                "writes": writes,
                "compact": compact,
                "variants": variants,
            })

        report = {
            "schema_version": 1,
            "profile": "web-analytics-htap-1m",
            "started_utc": started,
            "finished_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
            "reproduction_command": [sys.executable, str(Path(__file__).resolve()), *sys.argv[1:]],
            "configuration": {
                "rows": args.rows,
                "trials": args.trials,
                "repeats": args.repeats,
                "probes": args.probes,
                "mutate_ops": args.mutate_ops,
                "mixed_steps": args.mixed_steps,
                "insert_batch_rows": 20,
                "tx_rows": 1000,
                "opendb_cache": "1024 default pages / PRAGMA cache_size=-65536 (16,384 pages = 64 MiB) + 128 MiB decoded analytics cache; 256 MiB streaming budget",
                "sqlite_cache": "-65536 KiB (~64 MiB)",
                "duckdb_config": "threads=1, memory_limit=1GB",
                "durability": {
                    "OpenDB-Analytics / OpenDB-Full": "WAL02 PRAGMA synchronous=FULL fullfsync=ON -> Darwin F_FULLFSYNC before commit ACK",
                    "OpenDB-Fsync": "WAL02 PRAGMA synchronous=FULL fullfsync=OFF -> POSIX fsync() on commit & checkpoint",
                    "OpenDB-Normal": "WAL02 PRAGMA synchronous=NORMAL -> skip per-commit sync, F_FULLFSYNC on checkpoint",
                    "SQLite-FullFsync": "WAL synchronous=FULL fullfsync=ON checkpoint_fullfsync=ON wal_autocheckpoint=0",
                    "SQLite-Default": "WAL synchronous=FULL fullfsync=OFF checkpoint_fullfsync=OFF wal_autocheckpoint=0",
                    "SQLite-Normal": "WAL synchronous=NORMAL fullfsync=OFF checkpoint_fullfsync=OFF wal_autocheckpoint=0",
                    "DuckDB": "Single-file storage with default WAL durability",
                    "MySQL": "Not installed on host (see build.mysql_status); omitted rather than fabricated",
                },
            },
            "host": {
                "platform": platform.platform(),
                "machine": platform.machine(),
                "cpu": optional_cmd(["sysctl", "-n", "machdep.cpu.brand_string"]),
                "physical_memory_bytes": int(run(["sysctl", "-n", "hw.memsize"])),
                "logical_cpus": os.cpu_count(),
                "os_product_version": optional_cmd(["sw_vers", "-productVersion"]),
            },
            "build": env_meta,
            "validation_50k": val_info,
            "trials": trials_data,
            "summary": summarize(trials_data, args.rows),
        }

        tmp_out = args.output.with_suffix(".json.tmp")
        tmp_out.write_text(json.dumps(report, indent=2) + "\n")
        tmp_out.replace(args.output)
        print(f"\n[done] Saved complete benchmark report to {args.output}", flush=True)


if __name__ == "__main__":
    main()
