#!/usr/bin/env python3
"""Reproducible native-C three-engine experiment; no pip dependency or substitute engine.

Requires real SQLite and DuckDB native libraries. On this Mac, DuckDB's official
static release is reused read-only from an existing Go module cache. Downloads
and relaxed durability flags are deliberately absent.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "benchmarks/runners/native_compare_mixed.c"
QUERIES = ("point", "range", "group", "distinct", "trend", "topk")
ENGINES = ("OpenDB", "SQLite", "DuckDB")
LIBS = ("duckdb_httplib", "duckdb_loadable_extensions", "autocomplete_extension",
        "core_functions_extension", "icu_extension", "json_extension",
        "parquet_extension", "tpcds_extension", "tpch_extension", "duckdb_static")


def run(command, **kwargs):
    result = subprocess.run([str(x) for x in command], text=True, capture_output=True,
                            cwd=ROOT, timeout=kwargs.pop("timeout", 180), **kwargs)
    if result.returncode:
        raise RuntimeError(f"command failed: {command}\n{result.stdout}\n{result.stderr}")
    return result.stdout.strip()


def digest(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def optional_command(command):
    try:
        return run(command)
    except RuntimeError as error:
        return {"unavailable": str(error)}


def source_snapshot():
    paths = sorted(set(ROOT.glob("crates/**/src/**/*.rs")) |
                   set(ROOT.glob("crates/**/Cargo.toml")) |
                   {ROOT / "Cargo.toml", ROOT / "Cargo.lock", SOURCE,
                    ROOT / "crates/opendb/examples/compare_bench.rs",
                    Path(__file__).resolve(), ROOT / "benchmarks/runners/native_compare_joint.c", ROOT / "crates/opendb-ffi/include/opendb.h"})
    files = {str(p.relative_to(ROOT)): digest(p) for p in paths}
    return {"sha256": hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest(),
            "files": files}


def locate(env, pattern, required):
    candidates = [Path(os.environ[env])] if env in os.environ else sorted(Path.home().glob(pattern))
    for candidate in reversed(candidates):
        if (candidate / required).is_file():
            return candidate
    raise RuntimeError(f"Missing {env}; set it to the directory containing {required}")


def build(build_dir, skip_build):
    env = os.environ.copy()
    rust_bin = Path.home() / ".rustup/toolchains/stable-aarch64-apple-darwin/bin"
    if rust_bin.exists():
        env["PATH"] = str(rust_bin) + os.pathsep + env.get("PATH", "")
    env["CARGO_PROFILE_RELEASE_STRIP"] = "none"
    if not skip_build:
        print("Building release OpenDB and snapshot converter", flush=True)
        run(["cargo", "build", "-p", "opendb-ffi", "--release", "--locked", "--offline"], env=env)
        run(["cargo", "build", "-p", "opendb", "--example", "compare_bench", "--release",
             "--locked", "--offline"], env=env)
    if platform.system() != "Darwin" or platform.machine() != "arm64":
        raise RuntimeError("This static-library discovery currently supports macOS arm64 only")
    sqlite = Path(os.environ.get("SQLITE_PREFIX", "/opt/homebrew/opt/sqlite"))
    duck = locate("DUCKDB_LIB_DIR", "go/pkg/mod/go.duckdb.org/libduckdb/darwin-arm64@*",
                  "libduckdb_static.a")
    duck_include = locate("DUCKDB_INCLUDE_DIR", "go/pkg/mod/github.com/duckdb/duckdb-go-bindings@*/include",
                          "duckdb.h")
    original_lib = ROOT / "target/release/libopendb_ffi.dylib"
    copied_lib = build_dir / original_lib.name
    shutil.copy2(original_lib, copied_lib)
    run(["install_name_tool", "-id", "@rpath/libopendb_ffi.dylib", copied_lib])
    common = ["cc", "-std=c11", "-O3"]
    executables = {engine: build_dir / engine.lower() for engine in ENGINES}
    run(common + ["-DDB_OPENDB", "-I", ROOT / "crates/opendb-ffi/include", SOURCE,
                  "-L", build_dir, "-lopendb_ffi", f"-Wl,-rpath,{build_dir}", "-o", executables["OpenDB"]])
    run(common + ["-DDB_SQLITE", "-I", sqlite / "include", SOURCE,
                  "-L", sqlite / "lib", "-lsqlite3", "-o", executables["SQLite"]])
    run(common + ["-DDB_DUCKDB", "-I", duck_include, "-c", SOURCE, "-o", build_dir / "duck.o"])
    run(common + ["-I", duck_include, "-I", duck, "-c", duck / "static_extension_loader.c",
                  "-o", build_dir / "loader.o"])
    run(["clang++", build_dir / "duck.o", build_dir / "loader.o"] +
        [duck / f"lib{name}.a" for name in LIBS] + ["-o", executables["DuckDB"]])
    helper = build_dir / "snapshot_converter"
    shutil.copy2(ROOT / "target/release/examples/compare_bench", helper)
    provenance = duck / "provenance.json"
    return executables, helper, {
        "cc": run(["cc", "--version"]), "rustc": run(["rustc", "-Vv"], env=env),
        "flags": "C -std=c11 -O3; Rust release, CARGO_PROFILE_RELEASE_STRIP=none",
        "sqlite_library": str((sqlite / "lib/libsqlite3.dylib").resolve()),
        "sqlite_library_sha256": digest(sqlite / "lib/libsqlite3.dylib"),
        "duckdb_library_directory": str(duck), "duckdb_header_directory": str(duck_include),
        "duckdb_static_sha256": digest(duck / "libduckdb_static.a"),
        "duckdb_cached_provenance": json.loads(provenance.read_text()) if provenance.exists() else None,
        "opendb_original_library_sha256": digest(original_lib),
        "opendb_loaded_library_sha256": digest(copied_lib),
        "snapshot_converter_sha256": digest(helper),
        "snapshot_converter_original_sha256": digest(ROOT / "target/release/examples/compare_bench"),
        "native_binary_sha256": {name: digest(path) for name, path in executables.items()},
        "native_source_sha256": digest(SOURCE),
        "opendb_dynamic_linkage": run(["otool", "-L", executables["OpenDB"]]),
    }


def quantile(data, percentile):
    values = sorted(data)
    index = (len(values) - 1) * percentile
    low = int(index)
    high = min(low + 1, len(values) - 1)
    return values[low] + (values[high] - values[low]) * (index - low)


def summarize(trials, sizes):
    summaries = []
    for rows in sizes:
        for engine in ENGINES + ("OpenDB-column",):
            selected = [t for t in trials if t["rows"] == rows and t["variant"] == engine]
            if not selected:
                continue
            entry = {"rows": rows, "variant": engine, "trials": len(selected), "queries": {}}
            for query in QUERIES:
                key = query + "_seconds"
                medians = [statistics.median(t["read"][key]) for t in selected]
                samples = [v for t in selected for v in t["read"][key]]
                entry["queries"][query] = {
                    "median_trial_p50_seconds": statistics.median(medians),
                    "trial_p50_seconds": medians,
                    "pooled_p50_seconds": quantile(samples, .5),
                    "pooled_p95_seconds": quantile(samples, .95),
                    "pooled_p99_seconds": quantile(samples, .99),
                    "sample_count": len(samples),
                }
            entry["median_read_peak_rss_bytes"] = statistics.median(t["read"]["peak_rss_bytes"] for t in selected)
            entry["median_file_bytes"] = statistics.median(t["read"]["file_bytes"] for t in selected)
            if "write" in selected[0]:
                entry["median_insert_commit_seconds"] = statistics.median(t["write"]["insert_commit_seconds"] for t in selected)
                entry["median_write_checkpoint_close_seconds"] = statistics.median(
                    sum(t["write"][k] for k in ("insert_commit_seconds", "checkpoint_seconds", "close_seconds"))
                    for t in selected)
                entry["median_write_peak_rss_bytes"] = statistics.median(t["write"]["peak_rss_bytes"] for t in selected)
            if "conversion" in selected[0]:
                entry["median_snapshot_conversion_seconds"] = statistics.median(t["conversion"]["snapshot_seconds"] for t in selected)
                entry["median_snapshot_close_seconds"] = statistics.median(t["conversion"]["close_seconds"] for t in selected)
            summaries.append(entry)
    return summaries


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mixed-steps", type=int, default=0)
    parser.add_argument("--process-timeout", type=int, default=600)
    parser.add_argument("--statement-rows", type=int, choices=(1,50), default=50)
    parser.add_argument("--rows", nargs="+", type=int, default=[10000, 100000])
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--batch", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=21)
    parser.add_argument("--probes", type=int, default=1000)
    parser.add_argument("--skip-build", action="store_true", help="Use already built release artifacts")
    parser.add_argument("--note", default="No explicit quiet-window declaration")
    parser.add_argument("--output", type=Path, default=ROOT / "benchmarks/results/joint-native-comparison.json")
    args = parser.parse_args()
    os.environ["BENCH_STATEMENT_ROWS"] = str(args.statement_rows)
    if args.output.exists():
        parser.error("output already exists; choose a new result set")
    if min(args.rows + [args.trials, args.batch, args.repeats, args.probes]) <= 0:
        parser.error("all workload dimensions must be positive")
    started = dt.datetime.now(dt.timezone.utc).isoformat()
    report = {"schema_version": 1, "started_utc": started, "note": args.note,
              "reproduction_command": [sys.executable, str(Path(__file__).resolve()), *sys.argv[1:]],
              "configuration": {"rows": args.rows, "trials": args.trials,
                                "mixed_steps": args.mixed_steps, "process_timeout": args.process_timeout, "statement_rows": args.statement_rows, "batch": args.batch, "repeats": args.repeats, "probes": args.probes},
              "host": {"platform": platform.platform(), "machine": platform.machine(),
                       "cpu": optional_command(["sysctl", "-n", "machdep.cpu.brand_string"]),
                       "logical_cpus": os.cpu_count(), "physical_memory_bytes": optional_command(["sysctl", "-n", "hw.memsize"])},
              "method": {
                  "dataset": "id=0..N-1; website=id%5; country=NULL if id%11=0 else [US,CN,DE,UZ][id%4]; metric=NULL if id%7=0 else id%97; month=id%12",
                  "schema": "CREATE TABLE events(id BIGINT PRIMARY KEY NOT NULL,website INTEGER NOT NULL,country TEXT,metric BIGINT,month INTEGER NOT NULL)",
                  "seed": "formula-defined, no random generator",
                  "cache": "fresh child per read; COUNT(*) correctness preflight primes caches; repeated prepared reads; OS caches uncontrolled; NOT cold-cache measurements",
                  "timing": "CLOCK_MONOTONIC API execute + native scalar result copy + independent formula validation; preparation/startup/expected-data generation excluded",
                  "durability": "OpenDB WAL02 append stream, sync_all before each commit ACK, deferred checkpoint before next commit would exceed 32 MiB (single larger transaction allowed within 64 MiB hard stream limit), plus explicit checkpoint/close; SQLite WAL synchronous=FULL fullfsync=ON checkpoint_fullfsync=ON wal_autocheckpoint=0; DuckDB default WAL durability; explicit final checkpoint/close separately recorded. Physical sync/checkpoint protocols differ.",
                  "sqlite_fullfsync": True,
                  "comparison_purpose": "macOS sync-policy sensitivity; same OpenDB kernel, SQL/data/batches; DuckDB retains default WAL",
                  "opendb_checkpoint_policy": {"mode": "deferred_multi_commit_wal", "threshold_bytes": 33554432, "hard_stream_limit_bytes": 67108864, "wal_sync_before_each_commit_ack": True},
                  "memory": "DuckDB threads=1 memory_limit=1GB; SQLite cache_size=-65536; OpenDB 64-page raw cache plus 64 MiB charged decoded immutable-data cache (from round 4 onward). No common process RSS cap. ru_maxrss includes whole child process and linked runtime, not just query state.",
                  "ingestion": "identical prepared INSERT with configured 1 or 50 rows per statement (tail uses single row); batches of explicit BEGIN/COMMIT; no appender/COPY or engine-specific SQL; schema/prepare outside write timer",
                  "checkpoint": "write_checkpoint_close excludes create/schema/prepare but includes insert+commit and final checkpoint+close; file bytes measured after close",
                  "column_variant": "OpenDB heap and primary-key index retained; explicit refresh_column_snapshot conversion and close timed separately; subsequent read in a fresh child. Selected point/range queries may retain index access.",
                  "mixed": "separate fixture clones: append, and append+committed hot-row UPDATE; SQL is identical across engines. Fresh child per clone, COUNT preflight primes caches. Same-handle interleaving, no actual concurrent readers. Explicit OpenDB column refresh every three batches, timed. Open, final checkpoint/close, RSS and DB+WAL peak reported. Initial snapshot construction, converter open, path validation and close are charged to each column cycle in summary. Commit latency is separately sampled inside each write sample. Oracle generation separately measured; raw cycle retains its cost.",
                  "statistics": "primary read number is median of each trial's sample median; pooled P95/P99 descriptive only, small analysis sample not an SLO/confidence bound; no outlier removal",
                  "correctness": "each point/range/aggregate/distinct/trend/top-K result checked cell-by-cell against independent integer formula oracle in every measured call; COUNT(*) preflight checks total N",
              }, "trials": [], "mixed_trials": []}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    def save():
        temporary = args.output.with_suffix(args.output.suffix + ".tmp")
        temporary.write_text(json.dumps(report, indent=2) + "\n")
        temporary.replace(args.output)
    with tempfile.TemporaryDirectory(prefix="opendb-native-compare-") as temporary:
        work = Path(temporary)
        executables, helper, build_metadata = build(work, args.skip_build)
        report["build"] = build_metadata
        report["source_before"] = source_snapshot()
        save()
        begin = time.monotonic()
        for rows in args.rows:
            for trial in range(args.trials):
                order = ENGINES[trial % 3:] + ENGINES[:trial % 3]
                for engine in order:
                    fixture = work / f"{rows}-{trial}-{engine}.db"
                    command = [executables[engine], "write", fixture, rows, args.batch, args.repeats, args.probes]
                    print(f"{rows} rows, trial {trial+1}/{args.trials}, {engine}: write/read", flush=True)
                    write = json.loads(run(command, timeout=args.process_timeout))
                    command[1] = "read"
                    read = json.loads(run(command, timeout=args.process_timeout))
                    report["trials"].append({"rows": rows, "trial": trial + 1, "variant": engine,
                                             "engine_order": list(order), "write": write, "read": read})
                    save()
                    def mixed_runs(variant):
                        if not args.mixed_steps:
                            return
                        for updates in (0, 1):
                            clone = Path(str(fixture) + f"-mixed-{variant}-{updates}")
                            shutil.copy2(fixture, clone)
                            mode = "mixed-column" if variant == "OpenDB-column" else "mixed-heap"
                            print(f"  mixed {variant}, updates={updates}", flush=True)
                            result = json.loads(run([executables[engine], mode, clone, rows, args.batch, args.mixed_steps, updates], timeout=600))
                            record = {"rows": rows, "trial": trial + 1, "variant": variant, "updates": bool(updates), "result": result}
                            if variant == "OpenDB-column":
                                record["initial_snapshot_seconds"] = conversion.get("total_seconds", conversion["snapshot_seconds"] + conversion["close_seconds"])
                            report["mixed_trials"].append(record)
                            save()
                    mixed_runs(engine)
                    if engine == "OpenDB":
                        conversion = json.loads(run([helper, fixture]))
                        column_read = json.loads(run(command, timeout=args.process_timeout))
                        report["trials"].append({"rows": rows, "trial": trial + 1, "variant": "OpenDB-column",
                                                 "conversion": conversion, "read": column_read})
                        save()
                        mixed_runs("OpenDB-column")
                    for candidate in work.glob(fixture.name + "*"):
                        candidate.unlink()
        report["elapsed_workload_seconds"] = time.monotonic() - begin
        report["source_after"] = source_snapshot()
        report["source_unchanged_during_measurement"] = report["source_before"] == report["source_after"]
        report["summary"] = summarize(report["trials"], args.rows)
        report["completed_utc"] = dt.datetime.now(dt.timezone.utc).isoformat()
        save()
    print(f"Saved {args.output}; source unchanged: {report['source_unchanged_during_measurement']}", flush=True)
    if not report["source_unchanged_during_measurement"]:
        raise RuntimeError("Source changed during measurement; do not present this run as a frozen-source comparison")


if __name__ == "__main__":
    main()
