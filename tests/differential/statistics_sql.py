"""Identical SQL correctness checks for OpenDB, SQLite and DuckDB; no timing claims.

Run with a Python environment containing DuckDB, after building sql_runner:
python tests/differential/statistics_sql.py target/release/examples/sql_runner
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

def literal(value):
    if value is None: return "NULL"
    if isinstance(value, str): return "'" + value.replace("'", "''") + "'"
    return repr(value)

def same(a, b):
    if isinstance(a, list) and isinstance(b, list): return len(a) == len(b) and all(same(x,y) for x,y in zip(a,b))
    if isinstance(a, (float,int)) and isinstance(b, (float,int)): return math.isclose(a,b,rel_tol=1e-12,abs_tol=1e-12)
    return a == b

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('runner',type=pathlib.Path);args=p.parse_args()
    rng=random.Random(20261201)
    sql=["CREATE TABLE events(id BIGINT NOT NULL PRIMARY KEY,g INTEGER,n INTEGER,f DOUBLE,label TEXT)","BEGIN"]
    rows=[(i,i%13,None if i%7==0 else rng.randrange(-10000,10000),None if i%11==0 else rng.randrange(-10000,10000)/4, None if i%17==0 else ['中文',"O'Reilly",'abc','z'][i%4]) for i in range(1600)]
    for i in range(0,len(rows),20):sql.append('INSERT INTO events VALUES '+','.join('('+','.join(map(literal,row))+')' for row in rows[i:i+20]))
    sql += ['COMMIT','@reopen']
    queries=[
        "SELECT COUNT(DISTINCT COALESCE(NULLIF(label,''),label)) FROM events",
        "SELECT COUNT(DISTINCT COALESCE(NULLIF(label,''),'fallback')) FROM events",
        "SELECT COUNT(DISTINCT COALESCE(NULLIF(n,0),id)) FROM events",
        "SELECT events.g,COUNT(events.n),MIN(events.n) FROM events GROUP BY 1 ORDER BY events.g NULLS FIRST",
        "SELECT events.id FROM events WHERE events.id<3 ORDER BY events.id",

        'SELECT MIN(n),MAX(n),AVG(n),MIN(f),MAX(f),AVG(f),MIN(label),MAX(label) FROM events',
        'SELECT MIN(n),MAX(f),AVG(n) FROM events WHERE id<0',
        'SELECT MIN(n),MAX(n),AVG(n) FROM events WHERE n IS NULL',
        'SELECT g,MIN(n),MAX(n),AVG(n),AVG(f) FROM events GROUP BY g ORDER BY g NULLS FIRST',
    ]
    for _ in range(70):
        low=rng.randrange(-10000,9000);high=low+rng.randrange(1000)
        negated='NOT ' if rng.randrange(2) else ''
        conditions=[f'n {negated}IN ({low},{high},NULL)',f'n {negated}BETWEEN {low} AND {high}',f'g IN (1,3,5,8) AND (n BETWEEN {low} AND {high} OR n IS NULL)']
        for where in conditions:queries.append(f'SELECT g,COUNT(*),MIN(n),MAX(n),AVG(n),MIN(label),MAX(label),AVG(f) FROM events WHERE {where} GROUP BY g ORDER BY g NULLS FIRST')
    sql += queries+['@snapshot events','@reopen']+queries
    sql += ['BEGIN','UPDATE events SET n=999 WHERE id IN (1,2,7,25)','DELETE FROM events WHERE id BETWEEN 90 AND 110',queries[0],'ROLLBACK',queries[0], 'UPDATE events SET f=1.5 WHERE id BETWEEN 1 AND 9','@reopen']+queries[:4]
    expected=[]
    with sqlite3.connect(':memory:',isolation_level=None) as sqlite, duckdb.connect(':memory:') as duck:
        for statement in sql:
            if statement.startswith('@'):expected.append(None);continue
            a=[list(row) for row in sqlite.execute(statement).fetchall()]
            b=[list(row) for row in duck.execute(statement).fetchall()]
            if statement.startswith('SELECT'):
                assert same(a,b),(statement,a,b)
                expected.append(a)
            else:expected.append(None)
    count=0
    for mode in ['', '--prepared','--stream','--stream-prepared','--stream-spill','--stream-prepared-spill']:
        with tempfile.TemporaryDirectory(prefix='opendb-statistics-diff-') as folder:
            command=[str(args.runner.resolve()),str(pathlib.Path(folder)/'data.odb')]+([mode] if mode else [])
            run=subprocess.run(command,input='\n'.join(sql)+'\n',text=True,capture_output=True,timeout=180,check=True)
            actual=[json.loads(line) for line in run.stdout.splitlines()]
            assert len(actual)==len(expected),(len(actual),len(expected),run.stderr)
            for statement,got,want in zip(sql,actual,expected):
                # Constant/numeric normalization deliberately uses the relational
                # fallback, which has no explicit spill implementation.
                relational_only = statement in ["SELECT COUNT(DISTINCT COALESCE(NULLIF(label,''),'fallback')) FROM events", "SELECT COUNT(DISTINCT COALESCE(NULLIF(n,0),id)) FROM events"]
                if 'spill' in mode and relational_only:
                    assert 'error' in got,(mode,statement,got)
                    continue
                assert 'error' not in got,(mode,statement,got)
                if want is not None:assert same(got['rows'],want),(mode,statement,got,want);count+=1
            if 'spill' in mode:assert list((pathlib.Path(folder)/'sort-runs').iterdir())==[]
        print('PASS',mode or 'execute',sum(x is not None for x in expected),'SELECT results; OpenDB = SQLite = DuckDB')
    print('PASS',count,'three-engine SELECT comparisons; seed=20261201; correctness only')

if __name__=='__main__':main()
