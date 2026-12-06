"""Verify pure-Rust SQLite3 file migration (`opendb migrate`, `.migrate`, and `read_sqlite`)."""
import base64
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
    with tempfile.TemporaryDirectory(prefix="opendb-sqlite-mig-") as tmp:
        tmp_dir = pathlib.Path(tmp)
        sqlite_path = tmp_dir / "source.sqlite"
        odb_path = tmp_dir / "migrated.odb"
        enc_odb_path = tmp_dir / "migrated_enc.odb"

        # Build a realistic SQLite3 file containing all serial types, rowid aliases,
        # UTF-8 text, >6 KiB overflow payloads, and interior B-tree pages (>260 rows).
        con = sqlite3.connect(str(sqlite_path))
        cur = con.cursor()
        cur.execute(
            """
            CREATE TABLE items (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                price REAL,
                qty INTEGER,
                raw BLOB,
                bio TEXT
            )
            """
        )
        long_text = "OpenDB-SQLite-Overflow-中文-" * 350  # ~9.8 KiB -> spans multiple overflow pages
        long_blob = bytes((i * 37) & 0xFF for i in range(7500))  # 7.5 KiB -> spans overflow pages
        items_expected = [
            (-9_000_000_000_001, "neg-64", -12.5, -3_000_000, b"\x00\x01\xff", "short"),
            (0, "zero", 0.0, 0, b"", ""),
            (1, "one", 1.25, 1, b"ab", "alpha"),
            (42, "overflow-utf8-中文", 99.95, 8_388_607, long_blob, long_text),
            (100, "nullable", None, None, None, None),
        ]
        for row in items_expected:
            cur.execute("INSERT INTO items VALUES (?, ?, ?, ?, ?, ?)", row)

        cur.execute("CREATE TABLE events (eid INTEGER PRIMARY KEY, tag TEXT, val INTEGER)")
        for i in range(280):
            cur.execute(
                "INSERT INTO events VALUES (?, ?, ?)",
                (i + 1, f"tag-{i % 17}-{'x' * 60}", i * 100 - 500),
            )
        con.commit()
        con.close()

        # 1. Test `opendb migrate <src.sqlite> <target.odb>`
        out = run_cli("migrate", str(sqlite_path), str(odb_path))
        report = json.loads(out)
        assert report["total_rows"] == 5 + 280, report
        counts = {t["name"]: t["rows"] for t in report["tables"]}
        assert counts == {"items": 5, "events": 280}, counts

        # 2. Verify every column and row in migrated OpenDB
        res = json.loads(
            run_cli(
                "sql",
                str(odb_path),
                "SELECT id, name, price, qty, raw, bio FROM items ORDER BY id",
            )
        )
        assert len(res["rows"]) == 5, res
        for got, exp in zip(res["rows"], items_expected):
            exp_blob = {"blob": exp[4].hex()} if exp[4] is not None else None
            assert got == [exp[0], exp[1], exp[2], exp[3], exp_blob, exp[5]], (got, exp)

        ev_cnt = json.loads(
            run_cli("sql", str(odb_path), "SELECT COUNT(*), SUM(val) FROM events")
        )
        expected_sum = sum(i * 100 - 500 for i in range(280))
        assert ev_cnt["rows"] == [[280, expected_sum]], ev_cnt

        # 3. Verify `SELECT ... FROM read_sqlite(...)` table function directly
        sql_path_esc = str(sqlite_path).replace("'", "''")
        rs = json.loads(
            run_cli(
                ":memory:",
                "--mode",
                "json",
                "-c",
                f"SELECT id, name, qty FROM read_sqlite('{sql_path_esc}', 'items') WHERE id IN (-9000000000001, 42) ORDER BY id",
            )
        )
        assert rs["rows"] == [[-9_000_000_000_001, "neg-64", -3_000_000], [42, "overflow-utf8-中文", 8_388_607]], rs

        # 4. Verify encrypted migration with `--passphrase`
        enc_out = run_cli(
            "migrate",
            str(sqlite_path),
            str(enc_odb_path),
            "--passphrase",
            "mig-secret-99",
        )
        assert json.loads(enc_out)["total_rows"] == 285
        raw_bytes = enc_odb_path.read_bytes()
        assert b"overflow-utf8" not in raw_bytes, "plaintext leaked into encrypted migrated DB"
        enc_check = json.loads(
            run_cli(
                "sql",
                str(enc_odb_path),
                "SELECT COUNT(*) FROM events",
                "--passphrase",
                "mig-secret-99",
            )
        )
        assert enc_check["rows"] == [[280]], enc_check

        # 5. Verify REPL `.migrate` (including --dry-run and --verify)
        repl_out = run_cli(
            ":memory:",
            stdin_text=(
                f".migrate {sqlite_path} --dry-run\n"
                f".migrate {sqlite_path} --verify\n"
                "SELECT COUNT(*) FROM items;\n"
                ".quit\n"
            ),
        )
        assert "DRY-RUN 2 table(s), 285 row(s)" in repl_out, repl_out
        assert "OK: migrated 2 table(s), 285 row(s)" in repl_out and "verified=2" in repl_out, repl_out

        # 6. Live uncheckpointed `-wal` migration + `--verify`
        wal_db = tmp_dir / "live_wal.sqlite"
        wal_odb = tmp_dir / "live_wal.odb"
        wcon = sqlite3.connect(str(wal_db))
        try:
            wcon.execute("PRAGMA journal_mode=WAL")
            wcon.execute("PRAGMA wal_autocheckpoint=0")
            wcon.execute("CREATE TABLE base(id INTEGER PRIMARY KEY, v TEXT)")
            wcon.execute("INSERT INTO base VALUES (1, 'checkpointed')")
            wcon.commit()
            wcon.execute("PRAGMA wal_checkpoint(TRUNCATE)")

            # Write new table + updates solely into `-wal` without checkpointing
            wcon.execute("CREATE TABLE wal_events(id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
            wcon.executemany(
                "INSERT INTO wal_events VALUES (?, ?)",
                [(10, "in-wal-a"), (20, "in-wal-b"), (30, "in-wal-c")],
            )
            wcon.execute("INSERT INTO base VALUES (2, 'added-in-wal')")
            wcon.commit()

            wal_sidecar = tmp_dir / "live_wal.sqlite-wal"
            assert wal_sidecar.exists() and wal_sidecar.stat().st_size > 32
            wal_report = json.loads(run_cli("migrate", str(wal_db), str(wal_odb), "--verify"))
            assert wal_report["wal_frames_applied"] > 0, wal_report
            assert wal_report["total_rows"] == 5, wal_report
            assert len(wal_report["verified"]) == 2 and all(v["matched"] for v in wal_report["verified"]), wal_report
        finally:
            wcon.close()

        wal_rows = json.loads(run_cli("sql", str(wal_odb), "SELECT id, label FROM wal_events ORDER BY id"))["rows"]
        assert wal_rows == [[10, "in-wal-a"], [20, "in-wal-b"], [30, "in-wal-c"]], wal_rows
        base_rows = json.loads(run_cli("sql", str(wal_odb), "SELECT id, v FROM base ORDER BY id"))["rows"]
        assert base_rows == [[1, "checkpointed"], [2, "added-in-wal"]], base_rows

        # 7. Full Schema Fidelity: FK topological order (child before parent), ON DELETE CASCADE,
        #    AUTOINCREMENT sequence watermark, UNIQUE, CHECK, DEFAULT, partial/COLLATE indexes, VIEW, TRIGGER
        schema_db = tmp_dir / "schema_full.sqlite"
        schema_odb = tmp_dir / "schema_full.odb"
        scon = sqlite3.connect(str(schema_db))
        scon.execute("PRAGMA foreign_keys=OFF")
        scon.execute(
            """
            CREATE TABLE orders (
                oid INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                amount REAL NOT NULL CHECK(amount > 0)
            )
            """
        )
        scon.execute(
            """
            CREATE TABLE users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                email TEXT NOT NULL UNIQUE,
                tier TEXT NOT NULL DEFAULT 'free',
                age INTEGER NOT NULL DEFAULT 18 CHECK(age >= 0)
            )
            """
        )
        for uid, email in [(1, "a@x.io"), (2, "b@x.io"), (5, "del@x.io")]:
            scon.execute("INSERT INTO users(id, email) VALUES (?, ?)", (uid, email))
        scon.execute("DELETE FROM users WHERE id = 5")
        scon.execute("INSERT INTO orders(user_id, amount) VALUES (1, 25.5), (1, 5.0), (2, 40.0)")
        scon.execute("CREATE INDEX idx_orders_big ON orders(user_id, amount DESC) WHERE amount > 10")
        scon.execute("CREATE UNIQUE INDEX idx_users_email_nocase ON users(email COLLATE NOCASE)")
        scon.execute(
            "CREATE VIEW v_user_totals AS SELECT u.email, SUM(o.amount) AS total FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.email"
        )
        scon.execute("CREATE TRIGGER tr_orders_ai AFTER INSERT ON orders BEGIN SELECT 1; END")
        scon.commit()
        scon.close()

        # Dry run must NOT create target file
        dry_odb = tmp_dir / "should_not_exist.odb"
        dry_rep = json.loads(run_cli("migrate", str(schema_db), str(dry_odb), "--dry-run"))
        assert dry_rep["dry_run"] is True and not dry_odb.exists(), dry_rep
        assert {t["name"]: t["rows"] for t in dry_rep["tables"]} == {"users": 2, "orders": 3}, dry_rep
        assert set(dry_rep["indexes"]) == {"idx_orders_big", "idx_users_email_nocase"}, dry_rep
        assert dry_rep["views"] == ["v_user_totals"], dry_rep
        assert any(w["object_type"] == "trigger" and w["object_name"] == "tr_orders_ai" for w in dry_rep["warnings"]), dry_rep

        # Real migration with --verify + --batch-size 2
        srep = json.loads(run_cli("migrate", str(schema_db), str(schema_odb), "--verify", "--batch-size", "2"))
        assert srep["dry_run"] is False and all(v["matched"] for v in srep["verified"]), srep
        assert sorted(srep["indexes"]) == ["idx_orders_big", "idx_users_email_nocase"], srep
        assert srep["views"] == ["v_user_totals"], srep
        assert {"table": "users", "sequence": 5} in srep["sequences"], srep["sequences"]

        # Next AUTOINCREMENT insert in OpenDB must allocate id = 6 and apply DEFAULTs
        ins = json.loads(run_cli("sql", str(schema_odb), "INSERT INTO users(email) VALUES ('c@x.io') RETURNING id, tier, age"))
        assert ins["rows"] == [[6, "free", 18]], ins

        # View & CHECK constraint & ON DELETE CASCADE work natively in OpenDB
        vrows = json.loads(run_cli("sql", str(schema_odb), "SELECT email, total FROM v_user_totals ORDER BY email"))["rows"]
        assert vrows == [["a@x.io", 30.5], ["b@x.io", 40.0]], vrows
        res_bad = subprocess.run(
            [str(CLI), "sql", str(schema_odb), "INSERT INTO orders VALUES (99, 2, -1.0)"],
            text=True, capture_output=True, timeout=15,
        )
        assert res_bad.returncode != 0, "CHECK(amount > 0) should reject negative amount"
        run_cli("sql", str(schema_odb), "DELETE FROM users WHERE id = 1")
        rem_orders = json.loads(run_cli("sql", str(schema_odb), "SELECT COUNT(*) FROM orders"))["rows"]
        assert rem_orders == [[1]], rem_orders

        # 8. WITHOUT ROWID composite PK in reordered columns + multi-level 0x02/0x0A + overflow
        wor_db = tmp_dir / "without_rowid.sqlite"
        wor_odb = tmp_dir / "without_rowid.odb"
        w2 = sqlite3.connect(str(wor_db))
        w2.execute(
            "CREATE TABLE kv(val TEXT NOT NULL, k2 INTEGER NOT NULL, k1 TEXT NOT NULL, raw BLOB, PRIMARY KEY(k1, k2)) WITHOUT ROWID"
        )
        big_val = "WOR-" * 1400  # forces overflow page on index B-tree!
        for i in range(550):
            w2.execute(
                "INSERT INTO kv VALUES (?, ?, ?, ?)",
                (big_val if i == 42 else f"v-{i:04d}", i, f"grp-{i % 13:02d}", b"\xaa\xbb" if i % 2 == 0 else None),
            )
        w2.commit()
        w2.close()

        wrep = json.loads(run_cli("migrate", str(wor_db), str(wor_odb), "--verify", "--batch-size", "100"))
        assert wrep["total_rows"] == 550 and wrep["verified"][0]["matched"], wrep
        chk_wor = json.loads(
            run_cli("sql", str(wor_odb), "SELECT val, k2, k1 FROM kv WHERE k2 = 42")
        )["rows"]
        assert chk_wor == [[big_val, 42, "grp-03"]], chk_wor
        rs_wor = json.loads(
            run_cli(
                ":memory:", "--mode", "json", "-c",
                f"SELECT COUNT(*), SUM(k2) FROM read_sqlite('{wor_db}', 'kv')",
            )
        )["rows"]
        assert rs_wor == [[550, sum(range(550))]], rs_wor

        # 9. UTF-16LE and UTF-16BE SQLite databases
        for enc_name, tag in [("UTF-16le", "le"), ("UTF-16be", "be")]:
            u_db = tmp_dir / f"utf16_{tag}.sqlite"
            u_odb = tmp_dir / f"utf16_{tag}.odb"
            ucon = sqlite3.connect(str(u_db))
            ucon.execute(f"PRAGMA encoding = '{enc_name}'")
            ucon.execute("CREATE TABLE msgs(id INTEGER PRIMARY KEY, txt TEXT NOT NULL)")
            ucon.execute("INSERT INTO msgs VALUES (1, 'OpenDB-中文-🚀-UTF16')")
            ucon.commit()
            ucon.close()
            urep = json.loads(run_cli("migrate", str(u_db), str(u_odb), "--verify"))
            assert urep["total_rows"] == 1 and urep["verified"][0]["matched"], urep
            urows = json.loads(run_cli("sql", str(u_odb), "SELECT txt FROM msgs WHERE id = 1"))["rows"]
            assert urows == [["OpenDB-中文-🚀-UTF16"]], urows

        # 10. --tables filtered migration
        filt_odb = tmp_dir / "filtered.odb"
        frep = json.loads(run_cli("migrate", str(schema_db), str(filt_odb), "--tables", "users", "--no-views", "--verify"))
        assert frep["tables"] == [{"name": "users", "rows": 2}] and not frep["views"], frep

    print("PASS: Pure-Rust SQLite3 migration (WAL live read, full schema fidelity, WITHOUT ROWID, UTF-16LE/BE, dry-run, streaming --verify)")


if __name__ == "__main__":
    main()
