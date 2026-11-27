"""Seeded, stateful SQL differential tests against an independent SQLite oracle.

Exercise random mutations, failed-statement rollback, transaction rollback,
snapshot invalidation and reopen through all six SQL execution modes. This is a
correctness test, not a benchmark. No third-party Python packages are required.
"""
import argparse
import collections
import hashlib
import json
import pathlib
import random
import sqlite3
import subprocess
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
MODES = {
    "execute": [],
    "prepared": ["--prepared"],
    "stream": ["--stream"],
    "stream-prepared": ["--stream-prepared"],
    "stream-spill": ["--stream-spill"],
    "stream-prepared-spill": ["--stream-prepared-spill"],
}
LABELS = ["", "US", "CN", "UZ", "O'Reilly", "中文", "é", "é", "😀", "a\\b"]
MIN_I64, MAX_I64 = -(2**63), 2**63 - 1


def literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)


def values(row):
    return "(" + ",".join(map(literal, row)) + ")"


def fixture(seed, rows, rounds):
    rng = random.Random(seed)
    statements, expected = [], []
    counts = collections.Counter()
    with sqlite3.connect(":memory:", isolation_level=None) as db:
        def add(sql):
            statements.append(sql)
            if sql.startswith("@"):
                expected.append({"rows": [], "affected_rows": 0})
                counts[sql.split()[0]] += 1
                return
            counts[sql.split()[0]] += 1
            try:
                cursor = db.execute(sql)
                expected.append({"rows": [list(row) for row in cursor.fetchall()],
                                 "affected_rows": max(0, cursor.rowcount)})
            except sqlite3.Error:
                expected.append({"error": True})
                counts["expected_errors"] += 1

        def row(key):
            return [key, rng.randrange(-5, 6), rng.choice(LABELS + [None]),
                    rng.choice([None, -999, -1, 0, 1, 999, rng.randrange(-500, 501)])]

        def current_key():
            keys = [record[0] for record in db.execute("SELECT id FROM events ORDER BY id")]
            return rng.choice(keys)

        def verify():
            # A total ordering makes every comparison independent of Heap, B+Tree,
            # snapshot and external-sort physical iteration order.
            # The full unordered scan is sorted only in the Python comparator,
            # preserving the stream's bounded per-batch output budget.
            add("SELECT id,g,label,metric FROM events")
            add("SELECT id,g,label,metric FROM events ORDER BY id LIMIT 93")
            add("SELECT id,g,label,metric FROM events ORDER BY id DESC LIMIT 53 OFFSET 17")
            add("SELECT g,COUNT(*) AS n,COUNT(metric),COUNT(DISTINCT metric),SUM(metric) "
                "FROM events GROUP BY g ORDER BY n DESC,g ASC")
            add("SELECT COUNT(*),COUNT(metric),COUNT(DISTINCT label),SUM(metric) FROM events")
            bound = rng.randrange(-500, 501)
            condition = (f"g {rng.choice(['=', '<>', '<', '<=', '>', '>='])} {rng.randrange(-5, 6)} "
                         f"AND (metric>{bound} OR metric IS NULL)")
            add(f"SELECT id,label,metric FROM events WHERE NOT ({condition}) "
                "ORDER BY metric DESC NULLS FIRST,label ASC NULLS LAST,id ASC LIMIT 51 OFFSET 7")
            low = rng.randrange(-rows, rows)
            high = low + rng.choice([0, 1, 17, 1024, 1025])
            add(f"SELECT id,metric FROM events WHERE id>={low} AND id<{high} "
                "AND (label IS NULL OR label<>'US') ORDER BY id LIMIT 79")
            for key in (MIN_I64, MAX_I64, current_key()):
                add(f"SELECT id,g,label,metric FROM events WHERE id={key}")

        add("CREATE TABLE events(id BIGINT NOT NULL PRIMARY KEY,g INTEGER NOT NULL,label TEXT,metric INTEGER)")
        add("BEGIN")
        keys = list(range(-(rows // 2), rows - rows // 2)) + [MIN_I64, MAX_I64]
        rng.shuffle(keys)
        records = [row(key) for key in keys]
        for start in range(0, len(records), 8):
            add("INSERT INTO events VALUES " + ",".join(map(values, records[start:start + 8])))
        add("COMMIT")
        verify()
        add("@snapshot events")
        add("@reopen")
        verify()
        for number in range(rounds):
            # Refresh immediately before a transaction: its first successful write
            # must invalidate the old snapshot; ROLLBACK must restore visibility.
            if number % 4 == 0:
                add("@snapshot events")
            add("BEGIN")
            inserted = 1_000_000 + number * 10
            add("INSERT INTO events VALUES " + values(row(inserted)))
            duplicate = current_key()
            # The first row must disappear when the second row violates the key.
            add("INSERT INTO events VALUES " + values(row(inserted + 1)) + "," + values(row(duplicate)))
            add(f"SELECT id FROM events WHERE id>={inserted} AND id<={inserted + 1} ORDER BY id")
            target = current_key()
            # OpenDB currently rejects growth beyond the original Heap page.
            # Keep updates equal-sized or shrinking so SQLite's overflow-page
            # capability is not mistaken for a semantic disagreement.
            old_metric, old_label = db.execute("SELECT metric,label FROM events WHERE id=?", (target,)).fetchone()
            metric = None if old_metric is None else rng.choice([None, -73, 0, 97])
            label = None if old_label is None else ""
            add(f"UPDATE events SET metric={literal(metric)},label={literal(label)} WHERE id={target}")
            destination = current_key()
            # Both engines must undo any earlier row updates in this statement.
            add(f"UPDATE events SET id={destination} WHERE id>={MIN_I64}")
            add("INSERT INTO events VALUES(NULL,0,'bad',1)")
            add("UPDATE events SET g=NULL WHERE id=" + str(target))
            new_key = 2_000_000 + number
            movable = current_key()
            add(f"UPDATE events SET id={new_key} WHERE id={movable}")
            lower = rng.randrange(-rows // 2, rows // 2)
            add(f"UPDATE events SET metric={rng.randrange(-20, 21)} WHERE id>={lower} AND id<{lower + 13} AND metric IS NOT NULL")
            add(f"DELETE FROM events WHERE id>{lower} AND id<{lower + 7} AND metric IS NULL")
            verify()
            add("ROLLBACK" if rng.randrange(2) else "COMMIT")
            verify()
            add("@reopen")
            if number % 3 == 0:
                add("@snapshot events")
                verify()
        # High-cardinality grouping and DISTINCT force multipass external work in
        # spill mode; LIMIT keeps nonspilling output below its 128-row budget.
        for snapshot in (False, True):
            if snapshot:
                add("@snapshot events")
            add("SELECT id,COUNT(*) AS n,COUNT(DISTINCT metric),SUM(metric) "
                "FROM events GROUP BY id ORDER BY n DESC,id ASC LIMIT 97 OFFSET 3")
            add("SELECT COUNT(DISTINCT id),COUNT(DISTINCT label),COUNT(DISTINCT metric) FROM events")
            add("SELECT label,metric,COUNT(*) AS n FROM events GROUP BY label,metric "
                "ORDER BY label ASC NULLS FIRST,metric DESC NULLS LAST LIMIT 89 OFFSET 7")
            add("SELECT COUNT(*),COUNT(metric),SUM(metric) FROM events WHERE id<" + str(MIN_I64))
        add("@reopen")
    return statements, expected, dict(counts)


def check(runner, mode, statements, expected, seed, timeout):
    tape = "\n".join(statements) + "\n"
    with tempfile.TemporaryDirectory(prefix="opendb-stateful-diff-") as folder:
        root = pathlib.Path(folder)
        process = subprocess.run([str(runner), str(root / "stateful.odb"), *MODES[mode]],
                                 input=tape, text=True, capture_output=True, timeout=timeout)
        if process.returncode:
            raise AssertionError(f"seed={seed} mode={mode}: runner exited {process.returncode}: {process.stderr}")
        actual = [json.loads(line) for line in process.stdout.splitlines()]
        if len(actual) != len(expected):
            raise AssertionError(f"seed={seed} mode={mode}: {len(actual)} results, expected {len(expected)}")
        for index, (sql, got, wanted) in enumerate(zip(statements, actual, expected)):
            if sql == "SELECT id,g,label,metric FROM events":
                if "rows" in got:
                    got["rows"].sort(key=lambda record: record[0])
                wanted["rows"].sort(key=lambda record: record[0])
            if got != wanted:
                raise AssertionError(json.dumps({"seed": seed, "mode": mode, "step": index,
                                                "sql": sql, "actual": got, "expected": wanted},
                                               ensure_ascii=False))
        if (root / "stateful.odb-wal").exists():
            raise AssertionError("WAL remains after successful close")
        if "spill" in mode and list((root / "sort-runs").iterdir()):
            raise AssertionError("external-sort files remain after successful queries")
    return hashlib.sha256(tape.encode()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runner", nargs="?", type=pathlib.Path, default=ROOT / "target/debug/examples/sql_runner")
    parser.add_argument("--seeds", nargs="+", type=int, default=[20261112, 20261113, 20261114])
    parser.add_argument("--rows", type=int, default=640)
    parser.add_argument("--rounds", type=int, default=24)
    parser.add_argument("--modes", nargs="+", choices=MODES, default=list(MODES))
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--output", type=pathlib.Path)
    args = parser.parse_args()
    if not 32 <= args.rows <= 5000 or not 1 <= args.rounds <= 200 or args.timeout < 1:
        parser.error("rows must be 32..5000, rounds 1..200, timeout positive")
    report = {"runner": str(args.runner.resolve()), "rows": args.rows, "rounds": args.rounds,
              "runner_sha256": hashlib.sha256(args.runner.read_bytes()).hexdigest(),
              "script_sha256": hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest(),
              "sqlite_version": sqlite3.sqlite_version, "results": []}
    for seed in args.seeds:
        statements, expected, counts = fixture(seed, args.rows, args.rounds)
        for mode in args.modes:
            digest = check(args.runner.resolve(), mode, statements, expected, seed, args.timeout)
            result = {"seed": seed, "mode": mode, "steps": len(statements), "counts": counts,
                      "sql_tape_sha256": digest, "passed": True}
            report["results"].append(result)
            print(f"PASS: seed={seed}; mode={mode}; {len(statements)} steps; "
                  f"{counts['SELECT']} SELECT comparisons; {counts['expected_errors']} expected statement failures", flush=True)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
