"""Physical index/overflow SQL correctness: native OpenDB versus SQLite.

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
    sql=["CREATE TABLE sites(id INTEGER PRIMARY KEY)","INSERT INTO sites VALUES(1),(2)","CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT,site INTEGER NOT NULL REFERENCES sites(id) ON DELETE CASCADE,timestamp INTEGER NOT NULL,source TEXT NOT NULL DEFAULT '',body TEXT NOT NULL DEFAULT '')", "CREATE INDEX site_time ON events(site,timestamp DESC)","CREATE UNIQUE INDEX source_id ON events(site,source) WHERE source<>''"]
    for i in range(40):
        sql += [f"INSERT INTO events(site,timestamp,source) VALUES({i%2+1},{i//3},'s{i}') RETURNING id"]
    for i in range(12):
        sql += [f"SELECT id,timestamp FROM events WHERE site={i%2+1} AND timestamp>={i} AND timestamp<{i+3} ORDER BY timestamp,id",f"SELECT count(*),min(timestamp),max(timestamp) FROM events WHERE site={i%2+1} AND timestamp BETWEEN {i} AND {i+2}"]
    sql += ["SELECT wrong.id FROM events", "SELECT count(wrong.id) FROM events", "SELECT wrong.id FROM events GROUP BY wrong.id", "BEGIN", "UPDATE events SET timestamp=80 WHERE id=4", "UPDATE events SET source='s2' WHERE id=5", "SELECT id FROM events WHERE site=2 AND timestamp>=80 ORDER BY id", "ROLLBACK", "DELETE FROM events WHERE id=6", "INSERT INTO events(site,timestamp,source) VALUES(1,88,'s2') ON CONFLICT(site,source) WHERE source<>'' DO UPDATE SET timestamp=excluded.timestamp RETURNING id,timestamp", "SELECT id,site,timestamp,source FROM events ORDER BY id", "CREATE UNIQUE INDEX impossible ON events(site)", "@reopen", "SELECT count(*) FROM events WHERE site=1", "ALTER TABLE events ADD COLUMN extra TEXT DEFAULT 'added'", "SELECT id,extra FROM events WHERE site=2 ORDER BY id", "UPDATE events SET body='"+'x'*25000+"' WHERE id=1", "SELECT id,length(body) FROM events WHERE site=1 ORDER BY id", "@reopen", "SELECT length(body) FROM events WHERE id=1", "DELETE FROM sites WHERE id=1", "SELECT id,site FROM events ORDER BY id", "SELECT 'Google.COM' GLOB 'google.*','google.com' GLOB 'google.*','z' GLOB '[a-z]','A' GLOB '[^a-z]','🙂' GLOB '?'", "WITH q AS MATERIALIZED (SELECT id FROM events) SELECT count(*) FROM q", "SELECT source FROM events ORDER BY timestamp DESC,id LIMIT 3"]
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
    print('PASS', compared, 'result comparisons; seed=deterministic-index-01; correctness only; AUTOINCREMENT/FK are SQLite extensions, not a DuckDB performance comparison')


if __name__ == '__main__':
    main()
