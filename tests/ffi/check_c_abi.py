"""Compile and run the C client against the actual dynamic library.

Usage: cargo build -p opendb-ffi && python3 tests/ffi/check_c_abi.py [debug|release]
"""
import argparse
import os
import pathlib
import subprocess
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", choices=("debug", "release"), nargs="?", default="debug")
    parser.add_argument("--sdk", type=pathlib.Path, help="Test a distributed SDK directory")
    args = parser.parse_args()
    if args.sdk is None:
        target = ROOT / "target" / args.profile
        headers = ROOT / "crates/opendb-ffi/include"
        examples = ROOT / "examples/c"
    else:
        sdk = args.sdk.resolve()
        target = sdk / "lib"
        headers = sdk / "include"
        examples = sdk / "examples/c"
    with tempfile.TemporaryDirectory(prefix="opendb-c-abi-") as folder:
        for client in ("basic", "streaming", "aggregation", "relational", "arrow", "encryption"):
            executable = pathlib.Path(folder) / f"c_{client}"
            database = pathlib.Path(folder) / f"{client}.odb"
            subprocess.run([os.environ.get("CC", "cc"), "-std=c11", "-Wall", "-Wextra", "-Werror",
                            "-I", str(headers), str(examples / f"{client}.c"),
                            "-L", str(target), "-lopendb_ffi",
                            f"-Wl,-rpath,{target}", "-o", str(executable)], check=True)
            subprocess.run([str(executable), str(database)], check=True)
            assert not pathlib.Path(str(database) + "-wal").exists()
            if client == "basic":
                for suffix in ("-backup", "-token-backup"):
                    backup = pathlib.Path(str(database) + suffix)
                    assert backup.is_file()
                    assert not pathlib.Path(str(backup) + "-wal").exists()
                    data = backup.read_bytes()
                    assert len(data) >= 8192 and data[:4096] == data[4096:8192]
                for suffix in ("-transaction", "-cancelled"):
                    assert not pathlib.Path(str(database) + suffix).exists()
                assert not any(p.name.startswith("opendb-backup-") for p in pathlib.Path(folder).iterdir())

if __name__ == "__main__":
    main()
