"""Verify CLI P2 DuckDB/Parquet migration and zero-lock-in reverse export (including real SQLite3 verification)."""
import json
import pathlib
import sqlite3
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
CLI = pathlib.Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else ROOT / "target/debug/opendb"


def run_cli(*args, stdin_text=None):
    res = subprocess.run(
        [str(CLI), *args],
        input=stdin_text,
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert res.returncode == 0, f"CLI failed: {args}\nstdout={res.stdout}\nstderr={res.stderr}"
    return res.stdout


def main():
    with tempfile.TemporaryDirectory(prefix="opendb-p2-export-") as tmp:
        d = pathlib.Path(tmp)
        src_odb = d / "source.odb"

        # Seed rich source database with AUTOINCREMENT watermark > max live id, FK cascade, empty string vs NULL, blobs, bools, index, view
        seed_sql = "\n".join(
            [
                "CREATE TABLE parent (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, note TEXT, raw BLOB, active BOOLEAN);",
                "CREATE TABLE child (cid INTEGER PRIMARY KEY AUTOINCREMENT, pid INTEGER NOT NULL REFERENCES parent(id) ON DELETE CASCADE, label TEXT);",
                "INSERT INTO parent(id, name, note, raw, active) VALUES (25, 'DeletedTmp', NULL, NULL, FALSE);",
                "DELETE FROM parent WHERE id = 25;",
                "INSERT INTO parent(id, name, note, raw, active) VALUES (1, 'Alice', '', X'cafe00beef', TRUE);",
                "INSERT INTO parent(id, name, note, raw, active) VALUES (2, 'Bob', NULL, X'0102', FALSE);",
                "INSERT INTO child(cid, pid, label) VALUES (10, 1, 'order-a'), (11, 2, 'order-b');",
                "CREATE INDEX idx_child_pid ON child(pid);",
                "CREATE VIEW v_parent_active AS SELECT id, name FROM parent WHERE active = TRUE;",
            ]
        )
        run_cli(str(src_odb), "-c", seed_sql)

        # 1. Export to SQLite SQL dump & load directly into REAL Python sqlite3
        sqlite_sql = d / "export_sqlite.sql"
        out_sq = run_cli("export", str(src_odb), str(sqlite_sql), "--dialect", "sqlite")
        assert "OK: exported 2 table(s), 4 row(s)" in out_sq, out_sq
        sqlite_db = d / "reloaded.sqlite3"
        conn = sqlite3.connect(str(sqlite_db))
        conn.executescript(sqlite_sql.read_text())
        rows = conn.execute("SELECT id, name, note, raw, active FROM parent ORDER BY id").fetchall()
        assert rows == [
            (1, "Alice", "", bytes.fromhex("cafe00beef"), 1),
            (2, "Bob", None, bytes.fromhex("0102"), 0),
        ], rows
        assert conn.execute("SELECT id, name FROM v_parent_active").fetchall() == [(1, "Alice")]
        idx_names = [
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_child_pid'"
            ).fetchall()
        ]
        assert idx_names == ["idx_child_pid"], idx_names
        conn.execute("PRAGMA foreign_keys = ON")
        cur = conn.execute("INSERT INTO parent(name, active) VALUES ('Zed', 1)")
        assert cur.lastrowid == 26, f"expected AUTOINCREMENT next id 26, got {cur.lastrowid}"
        conn.execute("DELETE FROM parent WHERE id = 1")
        assert conn.execute("SELECT COUNT(*) FROM child").fetchone()[0] == 1
        conn.close()

        # 2. Export to MySQL & PostgreSQL SQL dumps -> re-migrate with --verify
        mysql_sql = d / "export_mysql.sql"
        pg_sql = d / "export_pg.sql"
        run_cli("export", str(src_odb), str(mysql_sql), "--dialect", "mysql")
        run_cli("export", str(src_odb), str(pg_sql), "--dialect", "postgres")

        my_dst = d / "from_mysql_export.odb"
        pg_dst = d / "from_pg_export.odb"
        rep_my = json.loads(run_cli("migrate", str(mysql_sql), str(my_dst), "--verify"))
        rep_pg = json.loads(run_cli("migrate", str(pg_sql), str(pg_dst), "--verify"))
        assert rep_my["total_rows"] == 4 and all(v["matched"] for v in rep_my["verified"]), rep_my
        assert rep_pg["total_rows"] == 4 and all(v["matched"] for v in rep_pg["verified"]), rep_pg
        assert json.loads(run_cli("sql", str(my_dst), "SELECT id, name FROM v_parent_active"))["rows"] == [
            [1, "Alice"]
        ]
        assert json.loads(run_cli("sql", str(pg_dst), "SELECT id, name FROM v_parent_active"))["rows"] == [
            [1, "Alice"]
        ]

        # 3. DuckDB EXPORT DATABASE Parquet dir -> migrate with --verify --compact-analytics
        duck_pq_dir = d / "duck_pq_out"
        out_dpq = run_cli("export", str(src_odb), str(duck_pq_dir), "--format", "parquet")
        assert "format=parquet" in out_dpq, out_dpq
        assert (duck_pq_dir / "schema.sql").is_file()
        assert (duck_pq_dir / "load.sql").is_file()

        dst_dpq = d / "from_duck_pq.odb"
        rep_dpq = json.loads(
            run_cli("migrate", str(duck_pq_dir), str(dst_dpq), "--verify", "--compact-analytics")
        )
        assert rep_dpq["total_rows"] == 4, rep_dpq
        assert len(rep_dpq["verified"]) == 2 and all(v["matched"] for v in rep_dpq["verified"]), rep_dpq
        assert not any(w["object_type"] == "analytics" for w in rep_dpq["warnings"]), rep_dpq["warnings"]
        assert json.loads(
            run_cli("sql", str(dst_dpq), "INSERT INTO parent(name, active) VALUES ('Next', TRUE) RETURNING id")
        )["rows"] == [[26]]
        assert json.loads(
            run_cli("sql", str(dst_dpq), "SELECT note, raw FROM parent WHERE id = 1")
        )["rows"] == [["", {"blob": "cafe00beef"}]]

        # 4. SQL EXPORT DATABASE '...' (FORMAT CSV) via -c -> migrate --verify
        duck_csv_dir = d / "duck_csv_out"
        run_cli(str(src_odb), "-c", f"EXPORT DATABASE '{duck_csv_dir}' (FORMAT CSV);")
        dst_dcsv = d / "from_duck_csv.odb"
        rep_dcsv = json.loads(run_cli("migrate", str(duck_csv_dir), str(dst_dcsv), "--verify"))
        assert rep_dcsv["total_rows"] == 4 and all(v["matched"] for v in rep_dcsv["verified"]), rep_dcsv
        assert json.loads(
            run_cli("sql", str(dst_dcsv), "SELECT note, raw FROM parent WHERE id = 1")
        )["rows"] == [["", {"blob": "cafe00beef"}]]

        # 5. REPL `.dump <file.sql> --dialect sqlite` loaded into REAL SQLite3
        repl_dump = d / "repl_dump.sql"
        repl_out = run_cli(
            str(src_odb),
            stdin_text=f".dump {repl_dump} --dialect sqlite\n.quit\n",
        )
        assert "OK: dumped 2 table(s), 4 row(s)" in repl_out, repl_out
        conn2 = sqlite3.connect(":memory:")
        conn2.executescript(repl_dump.read_text())
        assert conn2.execute("SELECT COUNT(*) FROM parent").fetchone()[0] == 2
        conn2.close()

        # 6. Parquet glob bulk import via CLI (`--tables events --verify --compact-analytics`)
        pq_src_dir = d / "pq_shards"
        pq_src_dir.mkdir()
        pq_seed = d / "pq_seed.odb"
        part1 = pq_src_dir / "part_1.parquet"
        part2 = pq_src_dir / "part_2.parquet"
        run_cli(
            str(pq_seed),
            "-c",
            "\n".join(
                [
                    "CREATE TABLE s1 (id INTEGER, kind TEXT);",
                    "INSERT INTO s1 VALUES (1, 'click'), (2, 'view');",
                    f"COPY s1 TO '{part1}' (FORMAT PARQUET);",
                    "CREATE TABLE s2 (id INTEGER, kind TEXT);",
                    "INSERT INTO s2 VALUES (3, 'buy');",
                    f"COPY s2 TO '{part2}' (FORMAT PARQUET);",
                ]
            ),
        )
        dst_glob = d / "from_glob.odb"
        glob_pattern = str(pq_src_dir / "part_*.parquet")
        rep_glob = json.loads(
            run_cli(
                "migrate",
                glob_pattern,
                str(dst_glob),
                "--tables",
                "events",
                "--verify",
                "--compact-analytics",
            )
        )
        assert rep_glob["tables"] == [{"name": "events", "rows": 3}], rep_glob
        assert rep_glob["verified"][0]["matched"], rep_glob
        assert json.loads(
            run_cli("sql", str(dst_glob), "SELECT id, kind FROM events ORDER BY id")
        )["rows"] == [[1, "click"], [2, "view"], [3, "buy"]]

    print("check_duckdb_export.py: ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
