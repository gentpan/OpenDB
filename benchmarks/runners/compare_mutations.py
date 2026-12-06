#!/usr/bin/env python3
"""Native autocommit DELETE/UPDATE comparison on independent temporary databases."""
import argparse
import datetime
import fcntl
import os
import json
import platform
import shutil
import tempfile
from pathlib import Path

import compare_engines as common

ROOT = common.ROOT
SOURCE = Path(__file__).with_name("native_mutations.c").resolve()
SCENARIOS = ("delete_one", "update_one", "delete_in64", "range37", "range800")


def durable_copy(source, destination):
    # Do not charge writeback of a freshly copied benchmark fixture to the
    # first autocommit. Flush both contents and the new directory entry.
    shutil.copyfile(source, destination)
    with destination.open("r+b") as db:
        fcntl.fcntl(db.fileno(), fcntl.F_FULLFSYNC)
    directory_fd = os.open(destination.parent, os.O_RDONLY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)


def engine_hashes(root):
    files = sorted(set(root.glob("crates/**/src/**/*.rs")) | set(root.glob("crates/**/Cargo.toml")) |
                   {root / "Cargo.lock", root / "Cargo.toml"})
    return {str(p.relative_to(root)): common.digest(p) for p in files}


def sync_instructions(library):
    # Rust's two File methods can share one address on optimized Darwin builds.
    symbols = common.run(["nm", library]).splitlines()
    symbol = next(line.split()[-1] for line in symbols if "File9sync_data" in line)
    disassembly = common.run(["otool", "-tvV", "-p", symbol, library]).splitlines()
    # otool can continue past the requested function. Stop at the next symbol.
    start = next(i + 1 for i, line in enumerate(disassembly) if line.endswith(("File8sync_all:", "File9sync_data:")))
    end = next((i for i in range(start, len(disassembly)) if disassembly[i].endswith(":")), len(disassembly))
    body = "\n".join(disassembly[start:end])
    assert "#0x33" in body and "_fcntl" in body, body
    return body


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-root", type=Path, required=True, help="untouched pre-change source and its release libopendb_ffi.dylib")
    parser.add_argument("--output", type=Path, required=True, help="a new JSON results file")
    parser.add_argument("--rows", type=int, default=32768, help="32768..1048576, multiple of 256")
    parser.add_argument("--trials", type=int, default=3)
    opts = parser.parse_args()
    if opts.output.exists() or opts.trials < 3:
        parser.error("use a fresh output path and at least three trials")
    if not 32768 <= opts.rows <= 1048576 or opts.rows % 256:
        parser.error("rows must be in range and a multiple of 256")
    baseline = opts.baseline_root.resolve()
    common.SOURCE = SOURCE
    with tempfile.TemporaryDirectory(prefix="opendb-mutations-") as scratch:
        tmp = Path(scratch)
        exes, _, build = common.build(tmp, skip_build=True)
        old = tmp / "before"
        old.mkdir()
        libname = "libopendb_ffi.dylib"
        shutil.copy2(baseline / "target/release" / libname, old / libname)
        common.run(["install_name_tool", "-id", "@rpath/" + libname, old / libname])
        exes["OpenDB-before"] = old / "opendb"
        common.run(["cc", "-std=c11", "-O3", "-DDB_OPENDB", "-I", ROOT / "crates/opendb-ffi/include",
                    SOURCE, "-L", old, "-lopendb_ffi", "-Wl,-rpath," + str(old), "-o", exes["OpenDB-before"]])
        build["baseline_binary_sha256"] = common.digest(exes["OpenDB-before"])
        build["baseline_loaded_library_sha256"] = common.digest(old / libname)
        build["baseline_unmodified_library_sha256"] = common.digest(baseline / "target/release" / libname)
        build["shared_native_adapter_sha256"] = common.digest(SOURCE.with_name("native_web_analytics.c"))
        build["runner_sha256"] = common.digest(Path(__file__))
        build["opendb_fullfsync_instructions"] = sync_instructions(tmp / libname)
        build["baseline_fullfsync_instructions"] = sync_instructions(old / libname)
        report = dict(started_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                      host=platform.uname()._asdict(), cpu=common.run(["sysctl", "-n", "machdep.cpu.brand_string"]),
                      build=build, engine_sources=engine_hashes(ROOT), baseline_sources=engine_hashes(baseline),
                      rows=opts.rows, insert_rows=32, transaction_rows=256,
                      fixture_copy_sync="Darwin F_FULLFSYNC(file), fsync(parent), before opening",
                      cache_limits={"OpenDB": "64 pages x 4096 bytes; 64 MiB decoded columns; default 16 MiB query budget",
                                   "SQLite": "64 MiB page cache", "DuckDB": "1 GB memory_limit, threads=1"},
                      settings={}, fixtures={}, snapshots=[], trials=[])

        def invoke(exe, mode, path):
            return json.loads(common.run([exe, mode, path, opts.rows], timeout=600))

        seeds = {}
        for engine, exe in exes.items():
            seeds[engine] = tmp / (engine + ".db")
            report["fixtures"][engine] = invoke(exe, "seed", seeds[engine])
            report["settings"][engine] = invoke(exe, "settings", seeds[engine])
            print(f"Prepared {engine} fixture ({opts.rows:,} rows)", flush=True)
        variants = ["OpenDB-before", "OpenDB", "SQLite", "DuckDB", "OpenDB-before-column", "OpenDB-column"]
        for trial in range(opts.trials):
            # Every statement, including snapshot variants, starts from a copy
            # of a closed, checkpointed fixture and a fresh connection.
            for engine in ("OpenDB-before", "OpenDB"):
                variant = engine + "-column"
                seeds[variant] = tmp / (variant + ".db")
                durable_copy(seeds[engine], seeds[variant])
                snap = invoke(exes[engine], "snapshot", seeds[variant])
                report["snapshots"].append(dict(trial=trial + 1, variant=variant, **snap))
            for j, scenario in enumerate(SCENARIOS):
                offset = (trial + j) % len(variants)
                for variant in variants[offset:] + variants[:offset]:
                    engine = variant.replace("-column", "")
                    with tempfile.TemporaryDirectory(dir=tmp) as folder:
                        db = Path(folder) / "trial.db"
                        durable_copy(seeds[variant], db)
                        result = invoke(exes[engine], scenario, db)
                    report["trials"].append(dict(trial=trial + 1, variant=variant, **result))
            print(f"Finished trial {trial+1}/{opts.trials}", flush=True)
        opts.output.parent.mkdir(parents=True, exist_ok=True)
        with opts.output.open("x") as out:
            json.dump(report, out, indent=2)
            out.write("\n")


if __name__ == "__main__":
    main()
