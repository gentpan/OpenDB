"""Verify CLI MySQL (`mysqldump`) and PostgreSQL (`pg_dump` + live `opendb serve`) migration."""
import json
import pathlib
import socket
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


def find_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def main():
    with tempfile.TemporaryDirectory(prefix="opendb-p1-mig-") as tmp:
        d = pathlib.Path(tmp)

        # 1. Auto-detected `mysqldump` SQL file
        mysql_sql = d / "sample_mysql.sql"
        mysql_odb = d / "from_mysql.odb"
        mysql_sql.write_text(
            "-- MySQL dump 10.13\n"
            "CREATE TABLE `members` (\n"
            "  `id` INT NOT NULL AUTO_INCREMENT,\n"
            "  `name` VARCHAR(100) NOT NULL,\n"
            "  `vip` TINYINT(1) NOT NULL DEFAULT 0,\n"
            "  PRIMARY KEY (`id`),\n"
            "  KEY `idx_members_name` (`name`)\n"
            ") ENGINE=InnoDB AUTO_INCREMENT=25;\n"
            "INSERT INTO `members` VALUES (1,'Alice',1),(2,'Bob',0);\n"
        )
        dry_m = json.loads(run_cli("migrate", str(mysql_sql), "--dry-run"))
        assert dry_m["dry_run"] is True and dry_m["total_rows"] == 2, dry_m
        rep_m = json.loads(run_cli("migrate", str(mysql_sql), str(mysql_odb), "--verify"))
        assert rep_m["total_rows"] == 2 and rep_m["verified"][0]["matched"], rep_m
        assert json.loads(
            run_cli("sql", str(mysql_odb), "INSERT INTO members(name) VALUES ('Carol') RETURNING id, vip")
        )["rows"] == [[25, False]]

        # 2. Auto-detected `pg_dump` SQL file (`COPY FROM stdin`) + REPL `.migrate`
        pg_sql = d / "sample_pg.sql"
        pg_odb = d / "from_pg.odb"
        pg_sql.write_text(
            "-- PostgreSQL database dump\n"
            "SET statement_timeout = 0;\n"
            "CREATE TABLE public.docs (\n"
            "    id integer NOT NULL,\n"
            "    title text NOT NULL,\n"
            "    raw bytea\n"
            ");\n"
            "ALTER TABLE ONLY public.docs ADD CONSTRAINT docs_pkey PRIMARY KEY (id);\n"
            "COPY public.docs (id, title, raw) FROM stdin;\n"
            "1\thello\\tworld\t\\\\xcafe\n"
            "2\t\\N\t\\N\n"
            "\\.\n"
        )
        # Verify missing NOT NULL fails? Notice title=\\N wouldn't fit NOT NULL, test nullable-safe fixture below:
        pg_sql.write_text(
            "-- PostgreSQL database dump\n"
            "SET statement_timeout = 0;\n"
            "CREATE TABLE public.docs (\n"
            "    id integer NOT NULL,\n"
            "    title text,\n"
            "    raw bytea\n"
            ");\n"
            "ALTER TABLE ONLY public.docs ADD CONSTRAINT docs_pkey PRIMARY KEY (id);\n"
            "COPY public.docs (id, title, raw) FROM stdin;\n"
            "1\thello\\tworld\t\\\\xcafe\n"
            "2\t\\N\t\\N\n"
            "\\.\n"
        )
        rep_p = json.loads(run_cli("migrate", str(pg_sql), str(pg_odb), "--verify"))
        assert rep_p["total_rows"] == 2 and rep_p["verified"][0]["matched"], rep_p
        rows_p = json.loads(run_cli("sql", str(pg_odb), "SELECT id, title, raw FROM docs ORDER BY id"))["rows"]
        assert rows_p == [[1, "hello\tworld", {"blob": "cafe"}], [2, None, None]], rows_p

        repl_out = run_cli(
            ":memory:",
            stdin_text=f".migrate {mysql_sql} --verify\nSELECT COUNT(*) FROM members;\n.quit\n",
        )
        assert "OK: migrated 1 table(s), 2 row(s)" in repl_out and "verified=1" in repl_out, repl_out

        # 3. Live `opendb serve` PGWire -> `opendb migrate postgres://...` end-to-end!
        srv_odb = d / "live_source.odb"
        dst_odb = d / "live_replica.odb"
        run_cli("create", str(srv_odb))
        run_cli(
            "sql",
            str(srv_odb),
            "CREATE TABLE depts(did INTEGER PRIMARY KEY AUTOINCREMENT, dname TEXT NOT NULL UNIQUE)",
        )
        run_cli(
            "sql",
            str(srv_odb),
            "CREATE TABLE emps(eid INTEGER PRIMARY KEY, did INTEGER NOT NULL REFERENCES depts(did) ON DELETE CASCADE, salary DOUBLE, pic BLOB)",
        )
        run_cli("sql", str(srv_odb), "CREATE INDEX idx_emps_sal ON emps(salary DESC)")
        run_cli(
            "sql",
            str(srv_odb),
            "CREATE VIEW v_dept_pay AS SELECT d.dname, SUM(e.salary) AS total FROM depts d JOIN emps e ON d.did = e.did GROUP BY d.dname",
        )
        run_cli("sql", str(srv_odb), "INSERT INTO depts(did, dname) VALUES (1, 'Eng'), (2, 'Sales')")
        run_cli(
            "sql",
            str(srv_odb),
            "INSERT INTO emps VALUES (10, 1, 150.5, X'0102ff'), (20, 2, 95.0, NULL)",
        )

        port = find_free_port()
        proc = subprocess.Popen(
            [
                str(CLI),
                "serve",
                str(srv_odb),
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--password",
                "pgsecret",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            ready = proc.stdout.readline()
            assert "OpenDB PGWire listening" in ready, (ready, proc.stderr.read())

            url = f"postgres://postgres:pgsecret@127.0.0.1:{port}/main"
            dry_live = json.loads(run_cli("migrate", url, "--dry-run"))
            assert dry_live["dry_run"] is True and dry_live["total_rows"] == 4, dry_live

            rep_live = json.loads(
                run_cli(
                    "migrate",
                    url,
                    str(dst_odb),
                    "--verify",
                    "--passphrase",
                    "rep-secret",
                )
            )
            assert rep_live["total_rows"] == 4, rep_live
            assert len(rep_live["verified"]) == 2 and all(v["matched"] for v in rep_live["verified"]), rep_live
            assert rep_live["indexes"] == ["idx_emps_sal"], rep_live
            assert rep_live["views"] == ["v_dept_pay"], rep_live
            assert {"table": "depts", "sequence": 2} in rep_live["sequences"], rep_live["sequences"]
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)

        vrows = json.loads(
            run_cli(
                "sql",
                str(dst_odb),
                "SELECT dname, total FROM v_dept_pay ORDER BY dname",
                "--passphrase",
                "rep-secret",
            )
        )["rows"]
        assert vrows == [["Eng", 150.5], ["Sales", 95.0]], vrows

    print("PASS: CLI MySQL (mysqldump) + PostgreSQL (pg_dump COPY + live PGWire) migration & --verify")


if __name__ == "__main__":
    main()
