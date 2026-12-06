"""SQLite-extension schema/write correctness: native OpenDB versus SQLite.

No performance claim; no SQLite execution inside OpenDB. All data is temporary.
"""
import argparse
import json
import pathlib
import random
import sqlite3
import subprocess
import tempfile


def workload():
    sql = [
        "CREATE TABLE settings(key TEXT PRIMARY KEY,value TEXT NOT NULL DEFAULT '')",
        "CREATE TABLE sites(id INTEGER PRIMARY KEY AUTOINCREMENT,domain TEXT NOT NULL UNIQUE,public INTEGER NOT NULL DEFAULT 0 CHECK(public IN(0,1)))",
        "CREATE TABLE sessions(key TEXT PRIMARY KEY,site_id INTEGER NOT NULL REFERENCES sites(id) ON DELETE CASCADE,expires INTEGER NOT NULL DEFAULT 0)",
        "CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT,site_id INTEGER NOT NULL REFERENCES sites(id) ON DELETE CASCADE,name TEXT NOT NULL DEFAULT 'pageview',source TEXT,UNIQUE(site_id,source))",
        "INSERT INTO settings(key) VALUES('theme') RETURNING key,value",
        "INSERT INTO settings VALUES('theme','dark') ON CONFLICT(key) DO UPDATE SET value=excluded.value RETURNING key,value",
        "INSERT INTO sites(domain) VALUES('first'),('second') RETURNING id,domain,public",
        "INSERT INTO sessions(key,site_id) VALUES('a',1),('b',2)",
        "INSERT INTO sessions VALUES('bad',99,0)",
        "INSERT INTO events(site_id) VALUES(1),(1),(2) RETURNING id,name,source",
        "INSERT INTO events(site_id,source) VALUES(1,'one') RETURNING id",
        "INSERT INTO events(site_id,source) VALUES(1,'one') ON CONFLICT(site_id,source) DO NOTHING RETURNING id",
        "INSERT INTO events(site_id,source) VALUES(1,'two') RETURNING id",
        "SELECT id,site_id,name,source FROM events ORDER BY id",
        "BEGIN",
        "UPDATE settings SET value='prior' WHERE key='theme'",
        "INSERT INTO events(site_id,source) VALUES(1,'rollback'),(1,'one')",
        "SELECT value FROM settings WHERE key='theme'",
        "SELECT id,source FROM events ORDER BY id",
        "COMMIT",
        "INSERT INTO sites(id,domain) VALUES(100,'high')",
        "DELETE FROM sites WHERE id=100",
        "INSERT INTO sites(domain) VALUES('after') RETURNING id",
        "BEGIN", "INSERT INTO sites(domain) VALUES('rolled')", "ROLLBACK",
        "INSERT INTO sites(domain) VALUES('next') RETURNING id",
        "ALTER TABLE events ADD COLUMN country TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE events ADD COLUMN n INTEGER NOT NULL DEFAULT 7",
        "SELECT id,country,n FROM events ORDER BY id",
        "BEGIN", "ALTER TABLE events ADD COLUMN undone INTEGER DEFAULT 0", "ROLLBACK",
        "SELECT undone FROM events",
        "UPDATE sites SET id=10 WHERE id=1",
        "BEGIN", "DELETE FROM sites WHERE id=1", "SELECT id FROM events ORDER BY id", "ROLLBACK",
        "SELECT id,site_id FROM events ORDER BY id",
        "CREATE TABLE restrict_child(id INTEGER PRIMARY KEY,site_id INTEGER REFERENCES sites(id))",
        "INSERT INTO restrict_child VALUES(1,1)",
        "DELETE FROM sites WHERE id=1", "SELECT id FROM sites ORDER BY id",
        "DELETE FROM restrict_child", "DELETE FROM sites WHERE id=1",
        "SELECT key FROM sessions ORDER BY key", "SELECT id,site_id FROM events ORDER BY id",
        '@reopen',
    ]
    rng = random.Random(20261203)
    for i in range(70):
        key = rng.randrange(12)
        val = f'value-{i}'
        sql += [
            f"INSERT INTO settings VALUES('k{key}','{val}') ON CONFLICT(key) DO UPDATE SET value=excluded.value RETURNING key,value",
            f"INSERT INTO sites(domain,public) VALUES('d{key}',{rng.randrange(3)}) ON CONFLICT(domain) DO UPDATE SET public=excluded.public RETURNING id,domain,public",
            "SELECT id,domain,public FROM sites ORDER BY id",
            "SELECT key,value FROM settings ORDER BY key",
        ]
        if i % 13 == 0:
            sql += ['@reopen']
    sql += ["INSERT INTO sites(domain) VALUES('final') RETURNING id", "SELECT id,domain FROM sites ORDER BY id", '@reopen']
    return sql


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('runner', type=pathlib.Path)
    args = parser.parse_args()
    statements = workload()
    expected = []
    with sqlite3.connect(':memory:', isolation_level=None) as sqlite:
        sqlite.execute('PRAGMA foreign_keys=ON')
        for sql in statements:
            if sql.startswith('@'):
                expected.append(None)
                continue
            try:
                cursor = sqlite.execute(sql)
                rows = [list(row) for row in cursor.fetchall()]
                expected.append({'rows': rows} if sql.startswith('SELECT') or ' RETURNING ' in sql else {})
            except sqlite3.Error:
                expected.append({'error': True})
    compared = 0
    for mode in ['', '--prepared', '--stream', '--stream-prepared']:
        with tempfile.TemporaryDirectory(prefix='opendb-schema-diff-') as folder:
            command = [str(args.runner.resolve()), str(pathlib.Path(folder) / 'data.odb')] + ([mode] if mode else [])
            run = subprocess.run(command, input='\n'.join(statements) + '\n', text=True, capture_output=True, timeout=180, check=True)
            actual = [json.loads(line) for line in run.stdout.splitlines()]
            assert len(actual) == len(expected), (len(actual), len(expected), run.stderr)
            for sql, got, want in zip(statements, actual, expected):
                if want is None:
                    assert 'error' not in got, (mode, sql, got)
                    continue
                assert ('error' in got) == ('error' in want), (mode, sql, got, want)
                if 'rows' in want:
                    assert got['rows'] == want['rows'], (mode, sql, got, want)
                    compared += 1
        print('PASS', mode or 'execute', len(statements), 'schema/write/error/driver steps; native OpenDB = SQLite')
    print('PASS', compared, 'result comparisons; seed=20261203; correctness only; AUTOINCREMENT/FK are SQLite extensions, not a DuckDB performance comparison')


if __name__ == '__main__':
    main()
