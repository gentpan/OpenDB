"""Capture an OpenDB-only baseline; no SQLite/DuckDB speed claims.

Usage: cargo build -p opendb --example core_bench --release
       python3 benchmarks/runners/local_core.py --output benchmarks/results/core-before.json
"""
import argparse
import hashlib
import json
import pathlib
import platform
import subprocess
import tempfile

ROOT=pathlib.Path(__file__).resolve().parents[2]

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows",type=int,default=10000)
    parser.add_argument("--output",type=pathlib.Path,required=True)
    args=parser.parse_args()
    if args.rows<=0:
        parser.error("rows must be positive")
    digest=hashlib.sha256()
    for path in sorted((ROOT/"crates").glob("*/src/*.rs")):
        digest.update(str(path.relative_to(ROOT)).encode())
        digest.update(path.read_bytes())
    with tempfile.TemporaryDirectory(prefix="opendb-core-bench-") as folder:
        result=subprocess.run([str(ROOT/"target/release/examples/core_bench"),str(pathlib.Path(folder)/"bench.odb"),str(args.rows)],
                              check=True,text=True,capture_output=True,timeout=180)
        measured=json.loads(result.stdout)
    measured["platform"]=platform.platform()
    measured["source_sha256"]=digest.hexdigest()
    measured["scope"]="single local run; same-engine comparison; OS caches uncontrolled; timings are observations"
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(measured,indent=2)+"\n",encoding="utf-8")
    print(json.dumps(measured))

if __name__=="__main__":
    main()
