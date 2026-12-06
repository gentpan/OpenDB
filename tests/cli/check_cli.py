"""Exercise the real CLI, JSON escaping, persistence and single-file close."""
import json
import pathlib
import struct
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
CLI = pathlib.Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else ROOT / "target/debug/opendb"

def main():
    version = subprocess.check_output([str(CLI), "--version"], text=True).strip()
    help_text = subprocess.check_output([str(CLI), "--help"], text=True)
    assert version.startswith("opendb ") and version.split()[1] in help_text
    assert "backup <source.odb> <target.odb>" in help_text
    assert "--spill" in help_text
    with tempfile.TemporaryDirectory(prefix="opendb-cli-") as folder:
        path = pathlib.Path(folder) / "sql.odb"
        def call(command, *arguments, sql_input=None, ok=True, database=None):
            result = subprocess.run([str(CLI), command, str(path if database is None else database), *arguments], input=sql_input,
                                    text=True, capture_output=True, timeout=30)
            assert (result.returncode == 0) == ok, (result.stdout, result.stderr)
            return result.stdout
        call("create")
        call("create", ok=False)
        call("sql", "CREATE TABLE users(id BIGINT PRIMARY KEY, name TEXT, blob BLOB)")
        text = "line\nbreak\t\"quoted\" \\ slash 中文\0"
        sql = "INSERT INTO users VALUES(1,'" + text.replace("'", "''") + "',X'00ff')"
        assert json.loads(call("sql", "-", sql_input=sql))["affected_rows"] == 1
        actual = json.loads(call("sql", "SELECT name,blob,id FROM users WHERE id=1"))
        assert actual == {"columns": ["name", "blob", "id"], "rows": [[text, {"blob": "00ff"}, 1]], "affected_rows": 0}, actual
        streamed = [json.loads(line) for line in call("stream", "SELECT name,blob,id FROM users").splitlines()]
        assert streamed == [{"columns": ["name", "blob", "id"]}, {"rows": actual["rows"]}, {"done": True, "row_count": 1}], streamed
        spilled = [json.loads(line) for line in call("stream", "SELECT name,blob,id FROM users ORDER BY id", "--spill").splitlines()]
        assert spilled == streamed
        call("sql", "SELECT id FROM users", "--spill", ok=False)
        empty = [json.loads(line) for line in call("stream", "SELECT id FROM users WHERE id<0").splitlines()]
        assert empty == [{"columns": ["id"]}, {"done": True, "row_count": 0}]
        call("stream", "DELETE FROM users", ok=False)
        call("sql", "DELETE FROM users; SELECT * FROM users", ok=False)
        call("sql", "-", sql_input=" " * 65_537, ok=False)
        assert json.loads(call("sql", "SELECT COUNT(*) FROM users"))["rows"] == [[1]]
        call("check")
        assert call("info").splitlines()[0] == version.replace("opendb ", "OpenDB ", 1)
        call("checkpoint")
        assert sorted(p.name for p in pathlib.Path(folder).iterdir()) == ["sql.odb"]
        data = path.read_bytes()
        assert data[:4096] == data[4096:8192], "latest metadata copies must match after close"
        flags = struct.unpack_from("<Q", data, 32)[0]
        assert flags == 0x203, f"expected CAT3 + persisted heap cursor feature flags (0x203), got {flags:#x}"
        backup = pathlib.Path(folder) / "backup.odb"
        assert call("backup", str(backup)).strip() == "OK: backup completed"
        assert json.loads(call("sql", "SELECT name,blob,id FROM users WHERE id=1", database=backup)) == actual
        original_backup = backup.read_bytes()
        call("backup", str(backup), ok=False)
        call("backup", str(path), ok=False)
        call("backup", ok=False)
        call("backup", str(pathlib.Path(folder) / "extra.odb"), "extra", ok=False)
        call("backup", str(pathlib.Path(folder) / "missing" / "target.odb"), ok=False)
        assert backup.read_bytes() == original_backup, "backup collision must not replace old bytes"
        assert not (pathlib.Path(folder) / "missing").exists()
        if sys.platform != "win32":
            import fcntl
            # An active database transaction owns this same exclusive OS lock.
            with path.open("r+b") as locked:
                fcntl.flock(locked, fcntl.LOCK_EX | fcntl.LOCK_NB)
                call("backup", str(pathlib.Path(folder) / "locked.odb"), ok=False)
            assert not (pathlib.Path(folder) / "locked.odb").exists()
        call("sql", "UPDATE users SET name='source changed' WHERE id=1")
        assert json.loads(call("sql", "SELECT name FROM users WHERE id=1", database=backup))["rows"] == [[text]]
        call("sql", "INSERT INTO users VALUES(2,'backup only',NULL)", database=backup)
        assert json.loads(call("sql", "SELECT id FROM users WHERE id=2"))["rows"] == []
        call("check", database=backup)
        assert sorted(p.name for p in pathlib.Path(folder).iterdir()) == ["backup.odb", "sql.odb"]
    print("PASS: CLI SQL/JSON/NDJSON, Unicode/control/blob values, input limits, persistence, backup/reopen/independent writes, no overwrite and exclusive lock")

if __name__ == "__main__":
    main()
