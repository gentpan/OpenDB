"""Verify CLI P3 operational lifecycle (VACUUM/VACUUM INTO, rekey, ATTACH .odb/.sqlite+WAL) & dialect sugar."""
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
        timeout=60,
    )
    assert res.returncode == 0, f"CLI failed: {args}\nstdout={res.stdout}\nstderr={res.stderr}"
    return res.stdout


def run_cli_expect_fail(*args):
    res = subprocess.run(
        [str(CLI), *args],
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert res.returncode != 0, f"Expected failure but succeeded: {args}\nstdout={res.stdout}"
    return res.stderr


def main():
    with tempfile.TemporaryDirectory(prefix="opendb-p3-cli-") as tmp:
        d = pathlib.Path(tmp)

        # 1. CLI `vacuum` in-place + `vacuum <src> <dst>` (`VACUUM INTO`)
        vac_db = d / "vac.odb"
        vac_into = d / "vac_into.odb"
        filler = "x" * 350
        seed_lines = [
            "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
            "INSERT INTO items(id, body) VALUES (5000, 'wm-temp');",
            "DELETE FROM items WHERE id = 5000;",
        ]
        for start in range(1, 1201, 50):
            chunk = ", ".join(
                f"({i}, '{'keep' if i <= 3 else 'drop'}-{filler}')"
                for i in range(start, min(start + 50, 1201))
            )
            seed_lines.append(f"INSERT INTO items(id, body) VALUES {chunk};")
        seed_lines.append("DELETE FROM items WHERE id > 3;")
        run_cli(str(vac_db), "-c", "\n".join(seed_lines))
        run_cli("checkpoint", str(vac_db))

        before_size = vac_db.stat().st_size
        vac_out = run_cli("vacuum", str(vac_db))
        assert "OK: vacuum completed" in vac_out, vac_out
        after_size = vac_db.stat().st_size
        assert after_size < before_size / 2, f"expected shrink: before={before_size}, after={after_size}"
        run_cli("check", str(vac_db))
        assert json.loads(
            run_cli("sql", str(vac_db), "INSERT INTO items(body) VALUES ('next') RETURNING id")
        )["rows"] == [[5001]]

        vinto_out = run_cli("vacuum", str(vac_db), str(vac_into))
        assert "OK: vacuum into completed" in vinto_out, vinto_out
        assert json.loads(run_cli("sql", str(vac_into), "SELECT COUNT(*) FROM items"))["rows"] == [[4]]

        # 2. CLI `rekey` (plaintext -> p1 -> p2 -> plaintext)
        sec_db = d / "rekey.odb"
        run_cli(
            str(sec_db),
            "-c",
            "CREATE TABLE secrets(id INT PRIMARY KEY, v TEXT); INSERT INTO secrets VALUES (1, 'alpha'), (2, 'beta');",
        )
        rk1 = run_cli("rekey", str(sec_db), "--new-passphrase", "pass-one")
        assert "encrypted" in rk1, rk1
        run_cli_expect_fail("info", str(sec_db))
        run_cli("info", str(sec_db), "--passphrase", "pass-one")

        rk2 = run_cli("rekey", str(sec_db), "--passphrase", "pass-one", "--new-passphrase", "pass-two")
        assert "encrypted" in rk2, rk2
        run_cli_expect_fail("info", str(sec_db), "--passphrase", "pass-one")
        run_cli("check", str(sec_db), "--passphrase", "pass-two")

        rk3 = run_cli("rekey", str(sec_db), "--passphrase", "pass-two", "--plaintext")
        assert "plaintext" in rk3, rk3
        run_cli("check", str(sec_db))
        assert json.loads(run_cli("sql", str(sec_db), "SELECT v FROM secrets ORDER BY id"))["rows"] == [
            ["alpha"],
            ["beta"],
        ]

        # 3. Live SQLite WAL ATTACH + Cross-DB JOIN + SUMMARIZE + EXCLUDE + INSERT IGNORE + ON DUPLICATE KEY UPDATE + REPL .databases/.vacuum
        sqlite_path = d / "legacy.sqlite3"
        conn_w = sqlite3.connect(str(sqlite_path))
        conn_w.execute("PRAGMA journal_mode=WAL")
        conn_w.execute("PRAGMA wal_autocheckpoint=0")
        conn_w.execute("CREATE TABLE legacy_skus (id INTEGER PRIMARY KEY, sku TEXT NOT NULL, price REAL)")
        conn_w.execute("INSERT INTO legacy_skus VALUES (1, 'SKU-A', 12.5)")
        conn_w.commit()

        # Hold an open read transaction so committed second row stays in -wal on disk
        conn_r = sqlite3.connect(str(sqlite_path))
        conn_r.execute("BEGIN")
        conn_r.execute("SELECT COUNT(*) FROM legacy_skus").fetchone()

        conn_w.execute("INSERT INTO legacy_skus VALUES (2, 'SKU-B', 25.0)")
        conn_w.commit()
        conn_w.close()
        wal_file = pathlib.Path(f"{sqlite_path}-wal")
        assert wal_file.exists() and wal_file.stat().st_size > 0, "expected live uncheckpointed WAL frames"

        main_odb = d / "main_p3.odb"
        script = "\n".join(
            [
                "CREATE TABLE stock (id INTEGER PRIMARY KEY, qty INTEGER NOT NULL, secret TEXT NOT NULL, tag TEXT);",
                "INSERT INTO stock VALUES (1, 10, 'hidden-1', 't1');",
                "INSERT IGNORE INTO stock VALUES (1, 999, 'hidden-x', 'ig'), (2, 20, 'hidden-2', 't2');",
                "INSERT INTO stock VALUES (1, 5, 'hidden-new', 'up') ON DUPLICATE KEY UPDATE qty = qty + VALUES(qty), tag = CONCAT_WS('-', tag, VALUES(tag));",
                f"ATTACH DATABASE '{sqlite_path}' AS legacy;",
                ".databases",
                "SELECT s.id, l.sku, s.qty, s.tag, IF(s.qty > 18, 'high', 'norm'), FROM_UNIXTIME(1767225600, '%Y-%m-%d') FROM main.stock s JOIN legacy.legacy_skus l ON s.id = l.id ORDER BY s.id;",
                "SELECT * EXCLUDE (secret) FROM stock ORDER BY id;",
                "SUMMARIZE legacy.legacy_skus;",
                ".vacuum",
                "DETACH DATABASE legacy;",
                ".quit",
            ]
        )
        repl_out = run_cli(
            str(main_odb),
            "--mode",
            "json",
            stdin_text=script + "\n",
        )
        conn_r.close()

        assert "OK: vacuum completed" in repl_out, repl_out
        json_objs = [json.loads(line) for line in repl_out.splitlines() if line.startswith("{")]
        # Verify opendb_databases() output (includes main & legacy sqlite)
        db_list_rows = next(o["rows"] for o in json_objs if o["columns"] == ["name", "type", "path"])
        assert any(
            r[0] == "legacy" and r[1] == "sqlite" for r in db_list_rows
        ), db_list_rows

        # Verify joined query saw WAL-resident SKU-B (id=2) and ON DUPLICATE KEY UPDATE qty=15, tag='t1-up'
        join_obj = next(o for o in json_objs if len(o["columns"]) == 6 and o["columns"][0] == "id")
        assert join_obj["rows"] == [
            [1, "SKU-A", 15, "t1-up", "norm", "2026-01-01"],
            [2, "SKU-B", 20, "t2", "high", "2026-01-01"],
        ], join_obj

        # Verify SELECT * EXCLUDE (secret)
        excl_obj = next(
            o for o in json_objs if o["columns"] == ["id", "qty", "tag"]
        )
        assert excl_obj["rows"] == [[1, 15, "t1-up"], [2, 20, "t2"]], excl_obj

        # Verify SUMMARIZE legacy.legacy_skus saw all 2 rows (count=2, avg='18.75')
        sum_obj = next(
            o for o in json_objs if o["columns"] and o["columns"][0] == "column_name"
        )
        price_row = next(r for r in sum_obj["rows"] if r[0] == "price")
        assert price_row[5] == "18.75" and price_row[10] == 2, price_row

    print("check_p3_lifecycle.py: ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
