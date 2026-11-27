"""Compare bound OpenDB analytics operators against SQLite SQL, without third-party packages.

This validates results only. This runner exercises operators/IR; sqlite_sql.py separately checks the actual SQL parser. Neither is a speed comparison.
Usage: cargo build -p opendb --example analytics && python3 tests/differential/sqlite_analytics.py
"""
import json
import pathlib
import sqlite3
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
EXAMPLE = pathlib.Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else ROOT / "target" / "debug" / "examples" / "analytics"

def main():
    countries = ["US", "CN", "UZ", "DE"]
    rows = [(i, i % 5, None if i % 11 == 0 else countries[i % 4],
             None if i % 7 == 0 else i % 97) for i in range(5000)]
    with sqlite3.connect(":memory:") as db, tempfile.TemporaryDirectory(prefix="opendb-diff-") as folder:
        db.execute("CREATE TABLE events(id INTEGER PRIMARY KEY, website INTEGER, country TEXT, metric INTEGER)")
        db.executemany("INSERT INTO events VALUES (?, ?, ?, ?)", rows)
        columns = "COUNT(*), COUNT(metric), COUNT(DISTINCT metric), SUM(metric)"
        condition = "website = 2 AND (metric > 10 OR metric IS NULL)"
        expected = {
            "grouped": db.execute(f"SELECT country, {columns} FROM events WHERE {condition} GROUP BY country ORDER BY country").fetchall(),
            "column": db.execute(f"SELECT country, {columns} FROM events WHERE id < 2048 AND {condition} GROUP BY country ORDER BY country").fetchall(),
            "empty": db.execute(f"SELECT {columns} FROM events WHERE id < 0").fetchall(),
            "planned_group": db.execute(f"SELECT country AS nation, COUNT(*) AS visits, COUNT(DISTINCT metric), SUM(metric) FROM events WHERE {condition} GROUP BY country ORDER BY visits DESC, nation ASC NULLS FIRST LIMIT 3 OFFSET 1").fetchall(),
            "planned_lookup": db.execute("SELECT country, id, metric FROM events WHERE id = ?", (142,)).fetchall(),
            "planned_order": db.execute("SELECT id, metric, country FROM events WHERE website = ? ORDER BY metric DESC NULLS FIRST, id ASC LIMIT 10 OFFSET 140", (2,)).fetchall(),
        }
        expected["snapshot_group"] = expected["planned_group"]
        expected["snapshot_order"] = expected["planned_order"]
        db.execute("INSERT INTO events VALUES(5000, 2, 'JP', 99)")
        expected["after_write"] = db.execute("SELECT country, COUNT(*), SUM(metric) FROM events WHERE metric > 97 GROUP BY country").fetchall()
        process = subprocess.run([str(EXAMPLE), str(pathlib.Path(folder) / "fixture.odb")],
                                 check=True, capture_output=True, text=True)
        actual = json.loads(process.stdout)
        for query, result in expected.items():
            wanted = [list(row) for row in result]
            assert actual[query] == wanted, (query, actual[query], wanted)
        assert set(actual) == set(expected), (set(actual), set(expected))
        print(f"PASS: {len(expected)} SQLite result comparisons; 5000 events; heap, column, bound planning and index lookup")

if __name__ == "__main__":
    main()
