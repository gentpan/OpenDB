"""Same-workload native SQL correctness comparison; no performance claim.

Requires DuckDB in the Python environment and a freshly built sql_runner.
"""
import argparse
import json
import math
import pathlib
import random
import sqlite3
import subprocess
import tempfile
import duckdb


def same(a, b):
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(same(x, y) for x, y in zip(a, b))
    if isinstance(a, int) and isinstance(b, int):
        return a == b
    if isinstance(a, (float, int)) and isinstance(b, (float, int)):
        return math.isclose(a, b, rel_tol=1e-12, abs_tol=1e-12)
    return a == b


def literal(v):
    if v is None:
        return 'NULL'
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    return str(v)


def workload():
    statements = [
        'CREATE TABLE sites(id INTEGER PRIMARY KEY,domain TEXT)',
        "INSERT INTO sites VALUES(1,'one.test'),(2,'two.test'),(3,'empty.test')",
        'CREATE TABLE events(id INTEGER PRIMARY KEY,site_id INTEGER,timestamp INTEGER,session_id TEXT,visitor TEXT,user_id TEXT,name TEXT,pathname TEXT)',
        'BEGIN',
    ]
    rows = [(i, i % 2 + 1, 100 + (i % 17) * 10, f's{i % 9}', None if i % 7 == 0 else '' if i % 5 == 0 else f'v{i % 11}', f'u{i % 13}', 'click' if i % 4 == 0 else 'pageview', ['/', '/docs', '/中文'][i % 3]) for i in range(1, 49)]
    for offset in range(0, len(rows), 8):
        statements.append('INSERT INTO events VALUES ' + ','.join('(' + ','.join(map(literal, row)) + ')' for row in rows[offset:offset + 8]))
    statements += ['COMMIT', '@reopen']
    queries = [
        "SELECT DISTINCT COALESCE(NULLIF(visitor,''),user_id) AS v FROM events ORDER BY v",
        "SELECT s.id,s.domain,count(e.id) AS n FROM sites s LEFT JOIN events e ON e.site_id=s.id GROUP BY s.id,s.domain HAVING count(e.id)>=0 ORDER BY s.id",
        "SELECT s.id,COALESCE((SELECT max(e.timestamp) FROM events e WHERE e.site_id=s.id),0) FROM sites s ORDER BY s.id",
        "SELECT s.id FROM sites s WHERE NOT EXISTS(SELECT 1 FROM events e WHERE e.site_id=s.id) ORDER BY s.id",
        "SELECT id FROM events WHERE site_id IN(SELECT id FROM sites WHERE domain LIKE '%test') AND id NOT IN(SELECT id FROM events WHERE name='click') ORDER BY id",
        "SELECT pathname,count(*) FROM(SELECT pathname,row_number() OVER(PARTITION BY session_id ORDER BY timestamp DESC,id DESC) AS rn FROM events WHERE name='pageview') p WHERE rn=1 GROUP BY pathname ORDER BY pathname",
        "SELECT id,row_number() OVER(PARTITION BY site_id ORDER BY timestamp,id) AS rn FROM events ORDER BY id",
        "SELECT site_id,count(*) FILTER(WHERE name='pageview'),count(DISTINCT CASE WHEN name='pageview' THEN user_id END) FROM events GROUP BY site_id ORDER BY site_id",
        "SELECT pathname,count(*) AS n FROM events GROUP BY pathname HAVING n>2 ORDER BY n DESC,pathname LIMIT 2 OFFSET 1",
        "SELECT 9007199254740993=9007199254740992.0,9223372036854775807<9223372036854775808.0,NULL IN(SELECT id FROM sites WHERE id<0)",
        "SELECT substr('中文abcdef',2,3),length('中文'),CASE WHEN NULL IS NULL THEN 'yes' ELSE 'no' END",
        "SELECT id FROM events WHERE pathname LIKE '/do%' ESCAPE '!' ORDER BY id",
        "SELECT id FROM sites WHERE id=1 UNION SELECT id FROM sites WHERE id>=1 ORDER BY id",
        "WITH first AS(SELECT id,site_id FROM events WHERE id<8),second AS(SELECT site_id,count(*) AS n FROM first GROUP BY site_id) SELECT s.id,COALESCE(second.n,0) FROM sites s LEFT JOIN second ON second.site_id=s.id ORDER BY s.id",
    ]
    rng = random.Random(20261202)
    for _ in range(32):
        low = rng.randrange(80, 260)
        high = low + rng.randrange(10, 100)
        site = rng.randrange(1, 4)
        queries += [
            f"SELECT count(DISTINCT COALESCE(NULLIF(visitor,''),user_id)),count(*),COALESCE(avg(timestamp),0),COALESCE(100.0*sum(CASE WHEN name='pageview' THEN 1 ELSE 0 END)/count(*),0) FROM events WHERE site_id={site} AND timestamp>={low} AND timestamp<{high}",
            f"WITH ev AS(SELECT CASE WHEN timestamp<200 THEN 0 ELSE 1 END AS bucket,COALESCE(NULLIF(visitor,''),user_id) AS visitor,session_id AS visit,timestamp FROM events WHERE site_id={site} AND timestamp>={low} AND timestamp<{high} AND name='pageview'),b AS(SELECT bucket,count(*) AS pv FROM ev GROUP BY bucket),vu AS(SELECT bucket,count(DISTINCT visitor) AS n FROM ev GROUP BY bucket),vi AS(SELECT bucket,visit,count(*) AS pv,max(timestamp)-min(timestamp) AS dur FROM ev GROUP BY bucket,visit),va AS(SELECT bucket,count(*) AS n,100.0*sum(CASE WHEN pv=1 THEN 1 ELSE 0 END)/count(*) AS bounce,avg(dur) AS dur FROM vi GROUP BY bucket) SELECT b.bucket,COALESCE(vu.n,0),b.pv,COALESCE(va.n,0),COALESCE(va.bounce,0),COALESCE(va.dur,0) FROM b LEFT JOIN vu ON vu.bucket=b.bucket LEFT JOIN va ON va.bucket=b.bucket ORDER BY b.bucket",
        ]
    statements += queries
    statements += ['BEGIN', "UPDATE events SET timestamp=timestamp+7,pathname=CASE WHEN id=1 THEN '/changed' ELSE pathname END WHERE id IN(1,2,3) RETURNING id,timestamp,pathname", queries[0], 'ROLLBACK', queries[0], "DELETE FROM events WHERE timestamp>250 RETURNING id,pathname", '@reopen', queries[1]]
    statements += ["INSERT INTO sites(id,domain) VALUES(1,'replacement.test') ON CONFLICT(id) DO UPDATE SET domain=excluded.domain RETURNING id,domain", "INSERT INTO sites VALUES(1,'skip') ON CONFLICT(id) DO NOTHING RETURNING id", "INSERT INTO sites SELECT id+10,domain FROM sites WHERE id=2 RETURNING id,domain", "SELECT id,domain FROM sites ORDER BY id"]
    return statements


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('runner', type=pathlib.Path)
    args = parser.parse_args()
    statements = workload()
    expected = []
    with sqlite3.connect(':memory:', isolation_level=None) as sqlite, duckdb.connect(':memory:') as duck:
        for sql in statements:
            if sql.startswith('@'):
                expected.append(None)
                continue
            a = [list(row) for row in sqlite.execute(sql).fetchall()]
            b = [list(row) for row in duck.execute(sql).fetchall()]
            has_rows = sql.startswith(('SELECT', 'WITH')) or ' RETURNING ' in sql
            if has_rows:
                if ' RETURNING ' in sql:
                    a.sort(key=lambda row: row[0])
                    b.sort(key=lambda row: row[0])
                assert same(a, b), ('reference disagreement', sql, a, b)
                expected.append(a)
            else:
                expected.append(None)
    total = 0
    for mode in ['', '--prepared', '--stream', '--stream-prepared']:
        with tempfile.TemporaryDirectory(prefix='opendb-relational-diff-') as folder:
            run = subprocess.run([str(args.runner.resolve()), str(pathlib.Path(folder) / 'data.odb')] + ([mode] if mode else []), input='\n'.join(statements) + '\n', text=True, capture_output=True, timeout=180, check=True)
            actual = [json.loads(line) for line in run.stdout.splitlines()]
            assert len(actual) == len(expected)
            for sql, got, want in zip(statements, actual, expected):
                assert 'error' not in got, (mode, sql, got)
                if want is not None:
                    rows = got['rows']
                    if ' RETURNING ' in sql:
                        rows.sort(key=lambda row: row[0])
                    assert same(rows, want), (mode, sql, rows, want)
                    total += 1
        print('PASS', mode or 'execute', sum(v is not None for v in expected), 'result sets; OpenDB = SQLite = DuckDB')
    print('PASS', total, 'three-engine result comparisons; seed=20261202; correctness only; no relational spill claim')


if __name__ == '__main__':
    main()
