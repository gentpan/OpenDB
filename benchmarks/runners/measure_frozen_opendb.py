"""Measure a frozen OpenDB C client/library using the common native workload.

Build metadata is emitted by compare_engines.build before any source changes.
Every write, heap query and column-snapshot query validates its result in C.
This is an OpenDB version comparison; it does not rank unrelated workloads.
"""
import argparse
import datetime
import hashlib
import json
from pathlib import Path
import statistics
import subprocess

ROOT = Path(__file__).resolve().parents[2]
QUERIES = ("point", "range", "group", "distinct", "trend", "topk")


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rows", type=int, nargs="+", default=[100_000, 1_000_000])
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--repeats", type=int, default=21)
    parser.add_argument("--probes", type=int, default=1000)
    args = parser.parse_args()
    if min(args.rows + [args.trials, args.repeats, args.probes]) <= 0:
        parser.error("workload dimensions must be positive")
    build = json.loads(args.build.read_text())
    work = Path(build["work"])
    client, helper = work / "opendb", work / "snapshot_converter"
    assert digest(client) == build["build"]["native_binary_sha256"]["OpenDB"]
    assert digest(work / "libopendb_ffi.dylib") == build["build"]["opendb_loaded_library_sha256"]
    assert digest(helper) == build["build"]["snapshot_converter_sha256"]
    report = {"build": build, "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
              "configuration": {"rows": args.rows, "trials": args.trials, "batch": 1000,
                                "repeats": args.repeats, "probes": args.probes}, "trials": []}

    def save():
        args.output.parent.mkdir(parents=True, exist_ok=True)
        temporary = args.output.with_suffix(".tmp")
        temporary.write_text(json.dumps(report, indent=2) + "\n")
        temporary.replace(args.output)

    def run(command):
        process = subprocess.run(list(map(str, command)), text=True, capture_output=True, timeout=1800)
        if process.returncode:
            raise RuntimeError(f"{command}: {process.stderr}")
        return json.loads(process.stdout)

    save()
    for rows in args.rows:
        for trial in range(1, args.trials + 1):
            path = work / f"version-{rows}-{trial}.odb"
            print(f"{rows} rows; trial {trial}/{args.trials}: write + heap + column", flush=True)
            common = [path, rows, 1000, args.repeats, args.probes]
            entry = {"rows": rows, "trial": trial, "write": run([client, "write", *common])}
            entry["heap"] = run([client, "read", *common])
            entry["conversion"] = run([helper, path])
            entry["column"] = run([client, "read", *common])
            report["trials"].append(entry)
            save()
            path.unlink()
            assert not Path(str(path) + "-wal").exists()
    report["summary"] = []
    for rows in args.rows:
        selected = [entry for entry in report["trials"] if entry["rows"] == rows]
        entry = {"rows": rows,
                 "insert_commit_seconds": statistics.median(v["write"]["insert_commit_seconds"] for v in selected),
                 "snapshot_seconds": statistics.median(v["conversion"]["snapshot_seconds"] for v in selected)}
        for variant in ("heap", "column"):
            entry[variant] = {query + "_seconds": statistics.median(
                statistics.median(v[variant][query + "_seconds"]) for v in selected) for query in QUERIES}
            entry[variant]["file_bytes"] = statistics.median(v[variant]["file_bytes"] for v in selected)
            entry[variant]["peak_rss_bytes"] = statistics.median(v[variant]["peak_rss_bytes"] for v in selected)
        report["summary"].append(entry)
    report["completed_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    save()
    print(json.dumps(report["summary"], indent=2), flush=True)


if __name__ == "__main__":
    main()
