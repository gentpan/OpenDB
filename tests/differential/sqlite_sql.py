"""Run identical supported SQL text through SQLite and OpenDB's actual parser.

Seeded correctness checks only; not a performance comparison.
Usage: cargo build -p opendb --example sql_runner --offline
       python3 tests/differential/sqlite_sql.py [target/release/examples/sql_runner]
"""
import argparse
import json
import pathlib
import random
import sqlite3
import subprocess
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]

def literal(v):
    if v is None:
        return "NULL"
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    return str(v)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runner", nargs="?", type=pathlib.Path, default=ROOT / "target/debug/examples/sql_runner")
    parser.add_argument("--prepared", action="store_true")
    parser.add_argument("--stream", action="store_true")
    parser.add_argument("--spill", action="store_true")
    args = parser.parse_args()
    if args.spill and not args.stream:
        parser.error("--spill requires --stream")
    rng = random.Random(20261116)
    statements, expected = [], []
    with sqlite3.connect(":memory:", isolation_level=None) as db:
        def add(sql):
            statements.append(sql)
            if sql.startswith("@"):
                expected.append({"rows": [], "affected_rows": 0})
                return
            try:
                cursor = db.execute(sql)
                expected.append({"rows": [list(row) for row in cursor.fetchall()], "affected_rows": max(0, cursor.rowcount)})
            except sqlite3.Error:
                expected.append({"error": True})

        add("CREATE TABLE events(id BIGINT NOT NULL PRIMARY KEY, website INTEGER NOT NULL, country TEXT, metric INTEGER)")
        add("BEGIN")
        countries = ["US", "CN", "UZ", "DE", "O'Reilly", "中文"]
        rows = [(i, i % 5, None if i % 11 == 0 else countries[i % 6], None if i % 7 == 0 else i % 97) for i in range(5000)]
        for start in range(0, len(rows), 20):
            add("INSERT INTO events VALUES " + ",".join("(" + ",".join(map(literal, row)) + ")" for row in rows[start:start+20]))
        add("COMMIT")
        add("@reopen")
        queries = [
            "SELECT COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE id<0",
            "SELECT country,COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events GROUP BY country ORDER BY country NULLS FIRST",
            "SELECT id,country,metric FROM events WHERE metric=NULL ORDER BY id",
            "SELECT country FROM events WHERE id=142",
            "SELECT id,country,metric FROM events",
        ]
        operators = ["=", "<>", "<", "<=", ">", ">="]
        for _ in range(80):
            bound = rng.randrange(100)
            op = rng.choice(operators)
            condition = f"website={rng.randrange(5)} AND (metric {op} {bound} OR metric IS NULL)"
            direction = rng.choice(["ASC", "DESC"])
            nulls = rng.choice(["FIRST", "LAST"])
            if rng.randrange(2):
                queries.append(f"SELECT country AS nation,COUNT(*) AS visits,COUNT(DISTINCT metric),SUM(metric) FROM events WHERE {condition} GROUP BY country ORDER BY visits {direction},nation ASC NULLS {nulls} LIMIT {rng.randrange(1,6)} OFFSET {rng.randrange(3)}")
            else:
                queries.append(f"SELECT id,metric,country FROM events WHERE NOT ({condition}) ORDER BY metric {direction} NULLS {nulls},id ASC LIMIT {rng.randrange(1,25)} OFFSET {rng.randrange(80)}")
        for query in queries:
            add(query)
        add("@snapshot events")
        add("@reopen")
        for query in queries:
            add(query)
        add("BEGIN")
        add("INSERT INTO events VALUES(6000,2,'JP',99)")
        add("INSERT INTO events VALUES(6001,2,'UZ',1),(1,2,'DE',1)")  # Whole statement abort.
        add("SELECT id FROM events WHERE id>=6000 ORDER BY id")
        add("UPDATE events SET metric=7 WHERE metric IS NOT NULL AND id<500")
        add("UPDATE events SET id=99999 WHERE id<3")  # Late uniqueness error must restore both rows.
        add("DELETE FROM events WHERE country IS NULL AND id<1000")
        add("SELECT country,COUNT(*),SUM(metric) FROM events GROUP BY country ORDER BY country")
        add("ROLLBACK")
        add(queries[1])
        add("UPDATE events SET metric=99 WHERE metric IS NOT NULL AND id<100")
        add("DELETE FROM events WHERE id>=4900")
        add("UPDATE events SET id=10001 WHERE id=142")
        add("@reopen")
        add(queries[1])
        add("@snapshot events")
        add("@reopen")
        add(queries[1])
        add("SELECT id,metric,country FROM events WHERE id=10001")
    with tempfile.TemporaryDirectory(prefix="opendb-sql-diff-") as folder:
        command = [str(args.runner.resolve()), str(pathlib.Path(folder)/"sql.odb")]
        if args.stream:
            mode = "--stream-prepared" if args.prepared else "--stream"
            command.append(mode + ("-spill" if args.spill else ""))
        elif args.prepared:
            command.append("--prepared")
        process = subprocess.run(command,
                                 input="\n".join(statements)+"\n", text=True, capture_output=True, timeout=120, check=True)
        actual = [json.loads(line) for line in process.stdout.splitlines()]
        assert len(actual) == len(expected), (len(actual), len(expected), process.stderr)
        for sql, got, wanted in zip(statements, actual, expected):
            if sql == "SELECT id,country,metric FROM events":
                # Unordered scans have no cross-engine order contract.
                got["rows"].sort(key=lambda row: row[0])
                wanted["rows"].sort(key=lambda row: row[0])
            assert got == wanted, (sql, got, wanted)
        assert not pathlib.Path(folder,"sql.odb-wal").exists()
        if args.spill:
            assert list(pathlib.Path(folder,"sort-runs").iterdir()) == []
    selects = sum(s.startswith("SELECT") for s in statements)
    mode = ("stream-" if args.stream else "") + ("prepared" if args.prepared else "execute")
    if args.spill:
        mode += "-spill"
    print(f"PASS: {len(statements)} identical SQL/driver steps, {selects} SELECT result comparisons, 5000 rows, seed 20261116; mode={mode}; heap/snapshot/reopen and atomic mutations")

if __name__ == "__main__":
    main()
