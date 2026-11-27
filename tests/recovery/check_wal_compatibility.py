"""Verify live WAL02 rejection by a frozen old CLI and clean-file interchange.

The producer is killed after acknowledged writes, leaving an actual live WAL.
This is a correctness test and does not measure speed.
"""
import argparse
import hashlib
import json
import pathlib
import select
import subprocess
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run(command, ok=True):
    result = subprocess.run(list(map(str, command)), text=True, capture_output=True, timeout=30)
    assert (result.returncode == 0) == ok, (command, result.stdout, result.stderr)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old-cli", required=True, type=pathlib.Path)
    parser.add_argument("--profile", choices=("debug", "release"), default="debug")
    parser.add_argument("--output", required=True, type=pathlib.Path)
    args = parser.parse_args()
    old_cli = args.old_cli.resolve()
    cli = ROOT / "target" / args.profile / "opendb"
    runner = ROOT / "target" / args.profile / "examples/sql_runner"
    report = {"profile": args.profile, "old_cli_sha256": digest(old_cli),
              "new_cli_sha256": digest(cli), "runner_sha256": digest(runner)}
    with tempfile.TemporaryDirectory(prefix="opendb-wal-compatibility-") as folder:
        path = pathlib.Path(folder) / "live.odb"
        wal = pathlib.Path(str(path) + "-wal")
        child = subprocess.Popen([str(runner), str(path)], stdin=subprocess.PIPE,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)
        try:
            statements = ["CREATE TABLE items(id BIGINT PRIMARY KEY, value BIGINT)"]
            for start in (0, 32):
                statements.append("INSERT INTO items VALUES " + ",".join(
                    f"({i},{i*3})" for i in range(start, start + 32)))
            statements.append("SELECT COUNT(*),SUM(value) FROM items")
            for sql in statements:
                child.stdin.write(sql + "\n")
                child.stdin.flush()
                ready, _, _ = select.select([child.stdout], [], [], 30)
                assert ready, "producer did not acknowledge statement"
                result = json.loads(child.stdout.readline())
                assert "error" not in result, result
            assert result["rows"] == [[64, 6048]], result
            child.kill()
            child.communicate(timeout=10)
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate(timeout=10)
        assert wal.read_bytes().startswith(b"ODBWAL02")
        before = [digest(path), digest(wal)]
        rejected = run([old_cli, "info", path], ok=False)
        assert before == [digest(path), digest(wal)], "old reader altered new WAL/main file"
        report["old_reader_rejected_live_wal_without_changes"] = True
        report["old_reader_error"] = rejected.stderr.strip()
        result = json.loads(run([cli, "sql", path, "SELECT COUNT(*),SUM(value) FROM items"]).stdout)
        assert result["rows"] == [[64, 6048]], result
        assert not wal.exists(), "new CLI must checkpoint/remove WAL on successful close"
        result = json.loads(run([old_cli, "sql", path, "SELECT COUNT(*),SUM(value) FROM items"]).stdout)
        assert result["rows"] == [[64, 6048]], result
        run([old_cli, "sql", path, "INSERT INTO items VALUES(64,192)"])
        result = json.loads(run([cli, "sql", path, "SELECT COUNT(*),SUM(value) FROM items"]).stdout)
        assert result["rows"] == [[65, 6240]], result
        report["new_reader_recovered_all_acknowledged_commits"] = True
        report["clean_file_old_new_read_write_interchange"] = True
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print("PASS: old CLI rejects live WAL02 without alteration; new recovers ACKs; clean files interoperate")


if __name__ == "__main__":
    main()
