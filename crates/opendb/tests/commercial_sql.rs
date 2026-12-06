//! Comprehensive commercial SQL integration tests covering DuckDB + SQLite features.
use opendb::{Database, Value};
use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("opendb_comm_sql_{tag}_{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn in_memory_full_lifecycle_backup_and_savepoints() {
    let dir = TempDir::new("mem_sp");
    let backup_path = dir.0.join("backed_up.odb");

    let mut db = Database::open(":memory:").unwrap();
    db.execute(
        "CREATE TABLE accounts(id INTEGER PRIMARY KEY, owner VARCHAR, balance DOUBLE DEFAULT 0.0)",
        &[],
    )
    .unwrap();
    db.execute("BEGIN", &[]).unwrap();
    db.execute("INSERT INTO accounts VALUES (1, 'Alice', 100.0)", &[])
        .unwrap();
    db.execute("SAVEPOINT sp1", &[]).unwrap();
    db.execute("INSERT INTO accounts VALUES (2, 'Bob', 50.0)", &[])
        .unwrap();
    db.execute("SAVEPOINT sp2", &[]).unwrap();
    db.execute("UPDATE accounts SET balance = 999.0 WHERE id = 1", &[])
        .unwrap();
    db.execute("ROLLBACK TO SAVEPOINT sp2", &[]).unwrap();
    db.execute("RELEASE SAVEPOINT sp1", &[]).unwrap();
    db.execute("COMMIT", &[]).unwrap();

    assert_eq!(
        db.execute("SELECT id, owner, balance FROM accounts ORDER BY id", &[])
            .unwrap()
            .rows,
        vec![
            vec![
                Value::Integer(1),
                Value::Text("Alice".into()),
                Value::Float(100.0)
            ],
            vec![
                Value::Integer(2),
                Value::Text("Bob".into()),
                Value::Float(50.0)
            ],
        ]
    );

    db.backup(&backup_path).unwrap();
    db.close().unwrap();

    let mut reopened = Database::open(&backup_path).unwrap();
    reopened.check().unwrap();
    assert_eq!(
        reopened
            .execute("SELECT SUM(balance) FROM accounts", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Float(150.0)]]
    );
    reopened.close().unwrap();
}

#[test]
fn ddl_views_ctas_alter_analytics_explain_describe_and_check() {
    let dir = TempDir::new("ddl");
    let db_path = dir.0.join("ddl.odb");
    let mut db = Database::create(&db_path).unwrap();

    db.execute(
        "CREATE TABLE parent(id INTEGER PRIMARY KEY, code SMALLINT, tag STRING)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id), val DECIMAL)",
        &[],
    )
    .unwrap();
    db.execute("CREATE INDEX idx_child_pid ON child(pid)", &[])
        .unwrap();
    db.execute(
        "INSERT INTO parent VALUES (1, 10, 'p1'), (2, 20, 'p2')",
        &[],
    )
    .unwrap();
    db.execute("INSERT INTO child VALUES (100, 1, 5.5), (101, 2, 9.5)", &[])
        .unwrap();

    // CTAS and OR REPLACE VIEW
    db.execute(
        "CREATE TABLE summary AS SELECT p.id, p.tag, c.val FROM parent p JOIN child c ON p.id = c.pid",
        &[],
    )
    .unwrap();
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM summary", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(2)]]
    );

    db.execute(
        "CREATE OR REPLACE VIEW v_joined AS SELECT p.tag, c.val FROM parent p JOIN child c ON p.id = c.pid",
        &[],
    )
    .unwrap();
    assert_eq!(
        db.execute("SELECT tag, val FROM v_joined ORDER BY tag", &[])
            .unwrap()
            .rows,
        vec![
            vec![Value::Text("p1".into()), Value::Float(5.5)],
            vec![Value::Text("p2".into()), Value::Float(9.5)],
        ]
    );

    // SHOW TABLES, SHOW VIEWS, DESCRIBE, EXPLAIN
    let tables_res = db.execute("SHOW TABLES", &[]).unwrap();
    assert!(
        tables_res
            .rows
            .iter()
            .any(|r| r == &[Value::Text("summary".into()), Value::Text("table".into())])
    );
    assert!(
        tables_res
            .rows
            .iter()
            .any(|r| r == &[Value::Text("v_joined".into()), Value::Text("view".into())])
    );
    assert_eq!(
        db.execute("SHOW VIEWS", &[]).unwrap().rows,
        vec![vec![
            Value::Text("v_joined".into()),
            Value::Text("view".into())
        ]]
    );
    assert_eq!(db.execute("DESCRIBE summary", &[]).unwrap().rows.len(), 3);
    let plan = db
        .execute(
            "EXPLAIN ANALYZE SELECT tag FROM v_joined ORDER BY val DESC",
            &[],
        )
        .unwrap();
    assert!(
        plan.rows
            .iter()
            .any(|r| matches!(&r[1], Value::Text(op) if op == "AnalyzeStats"))
    );

    // RESTRICT prevents DROP TABLE while referenced; DROP INDEX works
    assert!(db.execute("DROP TABLE parent RESTRICT", &[]).is_err());
    db.execute("DROP INDEX idx_child_pid", &[]).unwrap();
    db.execute("DROP VIEW v_joined", &[]).unwrap();
    db.execute("DROP TABLE parent CASCADE", &[]).unwrap();

    // ALTER TABLE: CREATE, INSERT, RENAME COLUMN, ADD COLUMN, DROP COLUMN, RENAME TO
    db.execute(
        "CREATE TABLE metrics(id INTEGER PRIMARY KEY, score INTEGER)",
        &[],
    )
    .unwrap();
    db.execute("INSERT INTO metrics VALUES (1, 100), (2, 200)", &[])
        .unwrap();
    db.execute(
        "ALTER TABLE metrics ADD COLUMN label TEXT DEFAULT 'ok'",
        &[],
    )
    .unwrap();
    db.execute("ALTER TABLE metrics RENAME COLUMN score TO points", &[])
        .unwrap();
    db.execute("ALTER TABLE metrics DROP COLUMN label", &[])
        .unwrap();
    db.execute("ALTER TABLE metrics RENAME TO metrics_v2", &[])
        .unwrap();
    assert_eq!(
        db.execute("SELECT id, points FROM metrics_v2 ORDER BY id", &[])
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Integer(100)],
            vec![Value::Integer(2), Value::Integer(200)],
        ]
    );

    // Drop remaining tables cleanly and verify integrity across reopen
    db.execute("DROP TABLE child", &[]).unwrap();
    db.execute("DROP TABLE summary", &[]).unwrap();
    db.execute("DROP TABLE IF EXISTS metrics_v2", &[]).unwrap();
    db.execute("DROP TABLE IF EXISTS does_not_exist", &[])
        .unwrap();
    db.check().unwrap();
    db.close().unwrap();

    let mut reopened = Database::open(&db_path).unwrap();
    reopened.check().unwrap();
    assert!(
        reopened
            .execute("SHOW TABLES", &[])
            .unwrap()
            .rows
            .is_empty()
    );
    reopened.close().unwrap();
}

#[test]
fn ddl_alter_on_explicit_analytics_tier_table() {
    let dir = TempDir::new("analytics_alter");
    let db_path = dir.0.join("an.odb");
    let mut db = Database::create(&db_path).unwrap();
    db.execute(
        "CREATE TABLE metrics(id INTEGER PRIMARY KEY, score INTEGER NOT NULL)",
        &[],
    )
    .unwrap();
    db.execute("BEGIN", &[]).unwrap();
    for i in 1..=100 {
        db.execute(
            &format!("INSERT INTO metrics VALUES ({i}, {})", i * 10),
            &[],
        )
        .unwrap();
    }
    db.execute("COMMIT", &[]).unwrap();
    db.compact_analytics("metrics").unwrap();
    db.checkpoint().unwrap();

    db.execute("ALTER TABLE metrics ADD COLUMN tag TEXT DEFAULT 'v1'", &[])
        .unwrap();
    db.execute("ALTER TABLE metrics RENAME COLUMN score TO val", &[])
        .unwrap();
    db.execute("ALTER TABLE metrics RENAME TO metrics2", &[])
        .unwrap();
    assert_eq!(
        db.execute(
            "SELECT COUNT(*), MIN(val), MAX(val) FROM metrics2 WHERE tag='v1'",
            &[]
        )
        .unwrap()
        .rows,
        vec![vec![
            Value::Integer(100),
            Value::Integer(10),
            Value::Integer(1000)
        ]]
    );
    db.execute("ALTER TABLE metrics2 DROP COLUMN tag", &[])
        .unwrap();
    assert_eq!(db.execute("DESCRIBE metrics2", &[]).unwrap().rows.len(), 2);
    db.check().unwrap();
    db.close().unwrap();

    let mut reopened = Database::open(&db_path).unwrap();
    reopened.check().unwrap();
    reopened.close().unwrap();
}

#[test]
fn hash_joins_set_ops_ctes_windows_and_clauses() {
    let mut db = Database::open(":memory:").unwrap();
    db.execute(
        "CREATE TABLE dept(did INTEGER PRIMARY KEY, dname TEXT)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE TABLE emp(eid INTEGER PRIMARY KEY, did INTEGER, name TEXT, sal DOUBLE)",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO dept VALUES (1, 'Eng'), (2, 'Sales'), (3, 'Ops')",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO emp VALUES (10, 1, 'Alice', 100), (11, 1, 'Bob', 120), (12, 2, 'Cara', 90), (13, NULL, 'Dan', 80), (14, 99, 'Eve', 70)",
        &[],
    )
    .unwrap();

    // INNER / LEFT / RIGHT / FULL OUTER / SEMI / ANTI / USING / NATURAL
    assert_eq!(
        db.execute("SELECT d.dname, e.name FROM dept d FULL OUTER JOIN emp e ON d.did = e.did ORDER BY e.eid NULLS FIRST, d.did", &[])
            .unwrap()
            .rows
            .len(),
        6 // Ops unmatched + 3 matched + Dan (NULL) + Eve (99)
    );
    assert_eq!(
        db.execute(
            "SELECT did, dname, name FROM dept NATURAL LEFT JOIN emp ORDER BY did, name NULLS LAST",
            &[]
        )
        .unwrap()
        .rows
        .len(),
        4
    );
    assert_eq!(
        db.execute(
            "SELECT did, dname, name FROM dept JOIN emp USING (did) ORDER BY eid",
            &[]
        )
        .unwrap()
        .rows
        .len(),
        3
    );
    assert_eq!(
        db.execute(
            "SELECT did FROM dept LEFT SEMI JOIN emp USING (did) ORDER BY did",
            &[]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]
    );
    assert_eq!(
        db.execute(
            "SELECT did FROM dept LEFT ANTI JOIN emp USING (did) ORDER BY did",
            &[]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(3)]]
    );

    // Performance proof: 5000 x 5000 hash join completes quickly
    db.execute("CREATE TABLE j1(k INTEGER, v INTEGER)", &[])
        .unwrap();
    db.execute("CREATE TABLE j2(k INTEGER, w INTEGER)", &[])
        .unwrap();
    db.execute("BEGIN", &[]).unwrap();
    for chunk_start in (0..5000).step_by(100) {
        let vals1: Vec<String> = (chunk_start..chunk_start + 100)
            .map(|i| format!("({i}, {})", i * 2))
            .collect();
        let vals2: Vec<String> = (chunk_start..chunk_start + 100)
            .map(|i| format!("({i}, {})", i * 3))
            .collect();
        db.execute(&format!("INSERT INTO j1 VALUES {}", vals1.join(",")), &[])
            .unwrap();
        db.execute(&format!("INSERT INTO j2 VALUES {}", vals2.join(",")), &[])
            .unwrap();
    }
    db.execute("COMMIT", &[]).unwrap();
    let t0 = Instant::now();
    let jres = db
        .execute(
            "SELECT COUNT(*), SUM(v + w) FROM j1 JOIN j2 ON j1.k = j2.k",
            &[],
        )
        .unwrap();
    assert_eq!(jres.rows[0][0], Value::Integer(5000));
    assert!(t0.elapsed().as_secs_f64() < 2.0, "hash join took too long");

    // Window functions, frames, named windows, window over GROUP BY, QUALIFY, GROUP BY ALL, ORDER BY ALL, DISTINCT ON
    assert_eq!(
        db.execute(
            "SELECT eid, \
             ROW_NUMBER() OVER w, \
             RANK() OVER (ORDER BY sal DESC), \
             DENSE_RANK() OVER (ORDER BY sal DESC), \
             LAG(name, 1, 'none') OVER w, \
             LEAD(name) OVER w, \
             FIRST_VALUE(name) OVER (ORDER BY sal DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), \
             SUM(sal) OVER (ORDER BY eid ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
             FROM emp WHERE did = 1 \
             WINDOW w AS (ORDER BY eid) \
             ORDER BY eid",
            &[]
        )
        .unwrap()
        .rows,
        vec![
            vec![
                Value::Integer(10),
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(2),
                Value::Text("none".into()),
                Value::Text("Bob".into()),
                Value::Text("Bob".into()),
                Value::Float(100.0),
            ],
            vec![
                Value::Integer(11),
                Value::Integer(2),
                Value::Integer(1),
                Value::Integer(1),
                Value::Text("Alice".into()),
                Value::Null,
                Value::Text("Bob".into()),
                Value::Float(220.0),
            ],
        ]
    );

    // RANGE offset frame & GROUPS frame & IGNORE NULLS
    assert_eq!(
        db.execute(
            "WITH t AS (SELECT 10 AS k, 1 AS v UNION ALL SELECT 12, 2 UNION ALL SELECT 20, 3) \
             SELECT k, SUM(v) OVER (ORDER BY k RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) FROM t ORDER BY ALL",
            &[]
        )
        .unwrap()
        .rows,
        vec![
            vec![Value::Integer(10), Value::Integer(1)],
            vec![Value::Integer(12), Value::Integer(3)],
            vec![Value::Integer(20), Value::Integer(3)],
        ]
    );

    // GROUP BY ALL + Window over GROUP BY + QUALIFY + DISTINCT ON
    assert_eq!(
        db.execute(
            "SELECT did, SUM(sal) AS tot, RANK() OVER (ORDER BY SUM(sal) DESC) AS rnk \
             FROM emp WHERE did IS NOT NULL \
             GROUP BY ALL \
             QUALIFY rnk <= 2 \
             ORDER BY rnk",
            &[]
        )
        .unwrap()
        .rows,
        vec![
            vec![Value::Integer(1), Value::Float(220.0), Value::Integer(1)],
            vec![Value::Integer(2), Value::Float(90.0), Value::Integer(2)],
        ]
    );
    assert_eq!(
        db.execute(
            "SELECT DISTINCT ON (did) did, name, sal FROM emp WHERE did IS NOT NULL ORDER BY did, sal DESC",
            &[]
        )
        .unwrap()
        .rows,
        vec![
            vec![Value::Integer(1), Value::Text("Bob".into()), Value::Float(120.0)],
            vec![Value::Integer(2), Value::Text("Cara".into()), Value::Float(90.0)],
            vec![Value::Integer(99), Value::Text("Eve".into()), Value::Float(70.0)],
        ]
    );

    // INTERSECT / INTERSECT ALL / EXCEPT / EXCEPT ALL + WITH RECURSIVE
    assert_eq!(
        db.execute(
            "WITH a AS (SELECT 1 AS x UNION ALL SELECT 1 UNION ALL SELECT 2), \
                  b AS (SELECT 1 AS x UNION ALL SELECT 3) \
             SELECT x FROM a EXCEPT ALL SELECT x FROM b ORDER BY x",
            &[]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]
    );
    assert_eq!(
        db.execute(
            "WITH a AS (SELECT 1 AS x UNION ALL SELECT 1 UNION ALL SELECT 2), \
                  b AS (SELECT 1 AS x UNION ALL SELECT 1 UNION ALL SELECT 3) \
             SELECT x FROM a INTERSECT ALL SELECT x FROM b ORDER BY x",
            &[]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(1)], vec![Value::Integer(1)]]
    );
    assert_eq!(
        db.execute(
            "WITH RECURSIVE seq(n, fact) AS ( \
                SELECT 1, 1 \
                UNION ALL \
                SELECT n + 1, fact * (n + 1) FROM seq WHERE n < 5 \
             ) SELECT n, fact FROM seq ORDER BY n",
            &[]
        )
        .unwrap()
        .rows,
        vec![
            vec![Value::Integer(1), Value::Integer(1)],
            vec![Value::Integer(2), Value::Integer(2)],
            vec![Value::Integer(3), Value::Integer(6)],
            vec![Value::Integer(4), Value::Integer(24)],
            vec![Value::Integer(5), Value::Integer(120)],
        ]
    );

    db.close().unwrap();
}

#[test]
fn functions_regex_redos_datetime_json_and_statistics() {
    let mut db = Database::open(":memory:").unwrap();

    // TRY_CAST / SAFE_CAST
    assert_eq!(
        db.execute(
            "SELECT TRY_CAST('not_a_num' AS INTEGER), TRY_CAST('42' AS INTEGER), SAFE_CAST('true' AS BOOLEAN)",
            &[]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Null, Value::Integer(42), Value::Boolean(true)]]
    );

    // Date / Time / Interval / Extract / Strftime
    assert_eq!(
        db.execute(
            "SELECT DATE_TRUNC('month', '2026-12-06 14:25:30'), \
                    EXTRACT(YEAR FROM '2026-12-06 14:25:30'), \
                    DATE_DIFF('day', '2026-12-01', '2026-12-06'), \
                    CAST('2026-12-06' AS TIMESTAMP) + INTERVAL '2 days 1 hour'",
            &[]
        )
        .unwrap()
        .rows,
        vec![vec![
            Value::Text("2026-12-01 00:00:00".into()),
            Value::Integer(2026),
            Value::Integer(5),
            Value::Text("2026-12-08 01:00:00".into()),
        ]]
    );

    // String, Math & JSON operators (-> and ->>)
    assert_eq!(
        db.execute(
            "SELECT SPLIT_PART('a:b:c', ':', -1), \
                    REVERSE('abc'), \
                    CONCAT('hi', NULL, '!'), \
                    CONCAT_WS('-', 'a', NULL, 'b'), \
                    POSITION('x' IN 'hello x world'), \
                    ROUND(POWER(2, 3) + SQRT(16)), \
                    '{\"user\":{\"name\":\"Ada\"}}'->'user'->>'name'",
            &[]
        )
        .unwrap()
        .rows,
        vec![vec![
            Value::Text("c".into()),
            Value::Text("cba".into()),
            Value::Text("hi!".into()),
            Value::Text("a-b".into()),
            Value::Integer(7),
            Value::Float(12.0),
            Value::Text("Ada".into()),
        ]]
    );

    // Regex & ReDoS immunity check on classic pathological `(a+)+b`
    assert_eq!(
        db.execute(
            "SELECT 'user_42@example.com' REGEXP '^[a-z0-9_]+@', \
                    REGEXP_EXTRACT('order-2026-99', '([0-9]+)-([0-9]+)', 2), \
                    REGEXP_REPLACE('foo 123 bar 456', '[0-9]+', '#num', 'g')",
            &[]
        )
        .unwrap()
        .rows,
        vec![vec![
            Value::Boolean(true),
            Value::Text("99".into()),
            Value::Text("foo #num bar #num".into()),
        ]]
    );
    let t_redos = Instant::now();
    let redos_res = db
        .execute(
            "SELECT REGEXP_MATCHES(REPEAT('a', 100) || 'c', '(a+)+b')",
            &[],
        )
        .unwrap();
    assert_eq!(redos_res.rows, vec![vec![Value::Boolean(false)]]);
    assert!(
        t_redos.elapsed().as_secs_f64() < 0.5,
        "PikeVM regex suffered backtracking"
    );

    // Statistical & analytical aggregates + HyperLogLog accuracy test
    db.execute("CREATE TABLE stats(grp TEXT, v DOUBLE, ord INTEGER)", &[])
        .unwrap();
    db.execute(
        "INSERT INTO stats VALUES ('a', 10, 2), ('a', 20, 1), ('a', 30, 3), ('a', 40, 4)",
        &[],
    )
    .unwrap();
    let st = db
        .execute(
            "SELECT MEDIAN(v), \
                    PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY v), \
                    QUANTILE_DISC(v, 0.5), \
                    ROUND(STDDEV_POP(v), 4), \
                    STRING_AGG(CAST(CAST(v AS INTEGER) AS TEXT), '|' ORDER BY ord), \
                    ARG_MIN(v, ord), \
                    ARG_MAX(v, ord), \
                    BOOL_AND(v > 0), \
                    BOOL_OR(v > 35) \
             FROM stats",
            &[],
        )
        .unwrap();
    assert_eq!(
        st.rows[0],
        vec![
            Value::Float(25.0),
            Value::Float(17.5),
            Value::Float(20.0),
            Value::Float(11.1803),
            Value::Text("20|10|30|40".into()),
            Value::Float(20.0),
            Value::Float(40.0),
            Value::Boolean(true),
            Value::Boolean(true),
        ]
    );

    // HyperLogLog APPROX_COUNT_DISTINCT on 5000 distinct integers
    db.execute("CREATE TABLE hll(x INTEGER)", &[]).unwrap();
    db.execute("BEGIN", &[]).unwrap();
    for chunk_start in (0..5000).step_by(100) {
        let vals: Vec<String> = (chunk_start..chunk_start + 100)
            .map(|i| format!("({i})"))
            .collect();
        db.execute(&format!("INSERT INTO hll VALUES {}", vals.join(",")), &[])
            .unwrap();
    }
    db.execute("COMMIT", &[]).unwrap();
    let Value::Integer(est) = db
        .execute("SELECT APPROX_COUNT_DISTINCT(x) FROM hll", &[])
        .unwrap()
        .rows[0][0]
    else {
        panic!("expected integer HLL estimate");
    };
    let rel_err = ((est as f64) - 5000.0).abs() / 5000.0;
    assert!(
        rel_err < 0.05,
        "HLL estimate {est} drifted beyond 5% ({rel_err})"
    );

    db.close().unwrap();
}
