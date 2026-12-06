use opendb::{Database, QueryOptions, Value};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "opendb-relational-{}-{}.odb",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )))
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
        let _ = fs::remove_file(format!("{}-wal", self.0.display()));
    }
}
fn setup(f: &Fixture) -> Database {
    let mut db = Database::create(&f.0).unwrap();
    db.execute(
        "CREATE TABLE sites(id INTEGER PRIMARY KEY,domain TEXT)",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO sites VALUES(1,'example.com'),(2,'empty.test')",
        &[],
    )
    .unwrap();
    db.execute("CREATE TABLE events(id INTEGER PRIMARY KEY,site_id INTEGER,timestamp INTEGER,session_id TEXT,session_visitor_id TEXT,user_id TEXT,name TEXT,pathname TEXT,props TEXT)",&[]).unwrap();
    db.execute("INSERT INTO events VALUES(1,1,100,'a','v1','u1','pageview','/','{}'),(2,1,150,'a','v1','u1','pageview','/docs','{}'),(3,1,250,'b','','u2','pageview','/','{}'),(4,1,260,'b','','u2','click','/','{\"url\":\"https://example.org\",\"active\":true,\"n\":2}')",&[]).unwrap();
    db
}
fn q(db: &mut Database, sql: &str, args: &[Value]) -> Vec<Vec<Value>> {
    db.execute_with_options(sql, args, QueryOptions::default())
        .unwrap()
        .rows
}
#[test]
fn scalar_expressions_aggregation_parameters_and_ctes() {
    let f = Fixture::new();
    let mut db = setup(&f);
    assert_eq!(
        q(
            &mut db,
            "SELECT count(DISTINCT COALESCE(NULLIF(session_visitor_id,''),user_id)),100.0*sum(CASE WHEN name='pageview' THEN 1 ELSE 0 END)/count(*) FROM events WHERE site_id=?",
            &[Value::Integer(1)]
        ),
        vec![vec![Value::Integer(2), Value::Float(75.0)]]
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT CASE WHEN timestamp<? THEN ? ELSE ? END AS bucket,count(*) FROM events WHERE id>=? GROUP BY 1 ORDER BY 1 LIMIT ? OFFSET ?",
            &[
                Value::Integer(200),
                Value::Integer(0),
                Value::Integer(1),
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(0)
            ]
        ),
        vec![
            vec![Value::Integer(0), Value::Integer(2)],
            vec![Value::Integer(1), Value::Integer(2)]
        ]
    );
    let sql = "WITH ev AS (SELECT CASE WHEN timestamp<200 THEN 0 ELSE 1 END AS bucket,COALESCE(NULLIF(session_visitor_id,''),user_id) AS visitor,session_id AS visit,timestamp FROM events WHERE name='pageview'), b AS (SELECT bucket,count(*) AS pv FROM ev GROUP BY bucket),vu AS (SELECT bucket,count(DISTINCT visitor) AS n FROM ev GROUP BY bucket),vi AS (SELECT bucket,visit,count(*) AS pv,max(timestamp)-min(timestamp) AS dur FROM ev GROUP BY bucket,visit),va AS (SELECT bucket,count(*) AS n,100.0*sum(CASE WHEN pv=1 THEN 1 ELSE 0 END)/count(*) AS bounce,avg(dur) AS dur FROM vi GROUP BY bucket) SELECT b.bucket,COALESCE(vu.n,0),b.pv,COALESCE(va.n,0),COALESCE(va.bounce,0),COALESCE(va.dur,0) FROM b LEFT JOIN vu ON vu.bucket=b.bucket LEFT JOIN va ON va.bucket=b.bucket ORDER BY b.bucket";
    assert_eq!(
        q(&mut db, sql, &[]),
        vec![
            vec![
                Value::Integer(0),
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(1),
                Value::Float(0.0),
                Value::Float(50.0)
            ],
            vec![
                Value::Integer(1),
                Value::Integer(1),
                Value::Integer(1),
                Value::Integer(1),
                Value::Float(100.0),
                Value::Float(0.0)
            ]
        ]
    );
    db.close().unwrap();
}
#[test]
fn joins_correlated_subqueries_window_and_having() {
    let f = Fixture::new();
    let mut db = setup(&f);
    assert_eq!(
        q(
            &mut db,
            "SELECT s.domain,COALESCE((SELECT max(e.timestamp) FROM events e WHERE e.site_id=s.id),0) FROM sites s ORDER BY s.id",
            &[]
        ),
        vec![
            vec![Value::Text("example.com".into()), Value::Integer(260)],
            vec![Value::Text("empty.test".into()), Value::Integer(0)]
        ]
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT s.id FROM sites s WHERE EXISTS(SELECT 1 FROM events e WHERE e.site_id=s.id) ORDER BY s.id",
            &[]
        ),
        vec![vec![Value::Integer(1)]]
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT s.id,count(e.id) AS n FROM sites s LEFT JOIN events e ON e.site_id=s.id GROUP BY s.id HAVING n>0 ORDER BY n DESC",
            &[]
        ),
        vec![vec![Value::Integer(1), Value::Integer(4)]]
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT pathname,count(DISTINCT visitor) AS n FROM (SELECT pathname,COALESCE(NULLIF(session_visitor_id,''),user_id) AS visitor,row_number() OVER(PARTITION BY session_id ORDER BY timestamp DESC,id DESC) AS rn FROM events WHERE name='pageview') AS ordered_pages WHERE rn=1 GROUP BY pathname ORDER BY n DESC,pathname",
            &[]
        ),
        vec![
            vec![Value::Text("/".into()), Value::Integer(1)],
            vec![Value::Text("/docs".into()), Value::Integer(1)]
        ]
    );
    db.close().unwrap();
}
#[test]
fn json_functions_virtual_table_strings_and_time_zones() {
    let f = Fixture::new();
    let mut db = setup(&f);
    assert_eq!(
        q(
            &mut db,
            "SELECT events.name||' · '||j.key||' · '||CAST(j.value AS TEXT),count(*) FROM events,json_each(events.props) j WHERE name='click' AND j.type IN ('text','integer','real','true','false') GROUP BY 1 ORDER BY 1",
            &[]
        ),
        vec![
            vec![Value::Text("click · active · 1".into()), Value::Integer(1)],
            vec![Value::Text("click · n · 2".into()), Value::Integer(1)],
            vec![
                Value::Text("click · url · https://example.org".into()),
                Value::Integer(1)
            ]
        ]
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT COALESCE(json_extract(props,'$.url'),'') FROM events WHERE id=4",
            &[]
        ),
        vec![vec![Value::Text("https://example.org".into())]]
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT json_group_array(DISTINCT pathname) FROM events",
            &[]
        ),
        vec![vec![Value::Text("[\"/\",\"/docs\"]".into())]]
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT substr('中文abc',2,3),length('中文'),plost_local_day_hour(0,'Asia/Shanghai'),plost_local_hour(0,'Asia/Shanghai'),strftime('%Y-%m-%d',0,'unixepoch')",
            &[]
        ),
        vec![vec![
            Value::Text("文ab".into()),
            Value::Integer(2),
            Value::Integer(8),
            Value::Integer(104),
            Value::Text("1970-01-01".into())
        ]]
    );
    db.close().unwrap();
}

#[test]
fn prepared_streams_bind_each_execution_and_cancel_without_mutating() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let sql = "SELECT COALESCE(NULLIF(session_visitor_id,''),user_id) AS visitor,count(*) FROM events WHERE site_id=? AND timestamp>=? GROUP BY visitor ORDER BY visitor LIMIT ?";
    let prepared = db.prepare(sql).unwrap();
    assert_eq!(prepared.parameter_count(), 3);
    let args = [Value::Integer(1), Value::Integer(0), Value::Integer(10)];
    let expected = db.execute(sql, &args).unwrap().rows;
    assert_eq!(
        db.execute_prepared(&prepared, &args).unwrap().rows,
        expected
    );
    let mut stream = db
        .stream_prepared(
            &prepared,
            &args,
            opendb::StreamOptions {
                batch_rows: 1,
                ..Default::default()
            },
        )
        .unwrap();
    let mut rows = vec![];
    while let Some(batch) = stream.next_batch().unwrap() {
        assert_eq!(batch.len(), 1);
        rows.extend(batch);
    }
    drop(stream);
    assert_eq!(rows, expected);
    assert!(db.execute_prepared(&prepared, &args[..2]).is_err());
    let token = opendb::CancellationToken::new();
    token.cancel();
    assert!(
        db.stream_sql(
            sql,
            &args,
            opendb::StreamOptions {
                cancellation: token,
                ..Default::default()
            }
        )
        .is_err()
    );
    assert!(
        db.stream_sql("DELETE FROM events RETURNING id", &[], Default::default())
            .is_err()
    );
    assert_eq!(
        db.execute("SELECT count(*) FROM events", &[]).unwrap().rows,
        vec![vec![Value::Integer(4)]]
    );
    db.close().unwrap();
}
#[test]
fn expression_writes_returning_are_atomic_and_use_old_row_values() {
    let f = Fixture::new();
    let mut db = setup(&f);
    db.execute("BEGIN", &[]).unwrap();
    let result=db.execute("UPDATE events SET timestamp=timestamp+?,pathname=CASE WHEN id=1 THEN '/new' ELSE pathname END WHERE id IN (1,2) RETURNING id,timestamp,pathname",&[Value::Integer(10)]).unwrap();
    assert_eq!(result.affected_rows, 2);
    assert_eq!(
        result.rows[0],
        vec![
            Value::Integer(1),
            Value::Integer(110),
            Value::Text("/new".into())
        ]
    );
    // A later row collides with an existing integer primary key: the whole
    // statement rolls back, preserving earlier work in the transaction.
    assert!(
        db.execute(
            "UPDATE events SET id=CASE WHEN id=1 THEN 10 ELSE 4 END WHERE id<=2 RETURNING id",
            &[]
        )
        .is_err()
    );
    assert_eq!(
        db.execute("SELECT id,timestamp FROM events ORDER BY id", &[])
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Integer(110)],
            vec![Value::Integer(2), Value::Integer(160)],
            vec![Value::Integer(3), Value::Integer(250)],
            vec![Value::Integer(4), Value::Integer(260)]
        ]
    );
    db.execute("ROLLBACK", &[]).unwrap();
    let result = db
        .execute(
            "DELETE FROM events WHERE timestamp>200 RETURNING id,name",
            &[],
        )
        .unwrap();
    assert_eq!(result.affected_rows, 2);
    assert_eq!(result.rows.len(), 2);
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(
        db.execute("SELECT count(*) FROM events", &[]).unwrap().rows,
        vec![vec![Value::Integer(2)]]
    );
    db.check().unwrap();
    db.close().unwrap();
}
#[test]
fn empty_tables_validate_expressions_and_aggregate_shapes() {
    let f = Fixture::new();
    let mut db = setup(&f);
    db.execute("DELETE FROM events", &[]).unwrap();
    for sql in [
        "SELECT missing+1 FROM events",
        "SELECT ~id FROM events",
        "SELECT id & 1 FROM events",
        "SELECT CAST(id AS TEXT FORMAT 'bad') FROM events",
        "SELECT 1 FROM events ORDER BY missing",
        "SELECT 1 FROM events LEFT JOIN sites s ON missing=1",
        "SELECT count(*) FROM events WHERE sum(id)>1",
        "SELECT sum(sum(id)) FROM events",
        "SELECT CASE WHEN 1=1 THEN 1 ELSE missing END FROM events",
        "SELECT unknown_function(id) FROM events",
        "SELECT count(DISTINCT *) FROM events",
        "SELECT sum(id,id) FROM events",
        "SELECT min() FROM events",
        "SELECT id FROM events WHERE missing>0",
        "UPDATE events SET timestamp=missing+1",
        "DELETE FROM events RETURNING missing",
    ] {
        assert!(db.execute(sql, &[]).is_err(), "accepted {sql}");
    }
    assert_eq!(
        db.execute(
            "SELECT COALESCE(avg(timestamp),0),json_group_array(pathname) FROM events",
            &[]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(0), Value::Text("[]".into())]]
    );
    db.close().unwrap();
}
#[test]
fn relational_numeric_boundaries_nulls_and_budgets() {
    let f = Fixture::new();
    let mut db = setup(&f);
    assert_eq!(db.execute("SELECT 9007199254740993=9007199254740992.0,9223372036854775807<9223372036854775808.0,NULL IN (SELECT id FROM events WHERE id=99),2 NOT IN (1,NULL),substr('abcdef',0,3),substr('abcdef',-2,2)",&[]).unwrap().rows,vec![vec![Value::Boolean(false),Value::Boolean(true),Value::Boolean(false),Value::Null,Value::Text("ab".into()),Value::Text("ef".into())]]);
    assert_eq!(db.execute("SELECT count(DISTINCT x) FROM (SELECT 1 AS x UNION ALL SELECT 1.0 UNION ALL SELECT NULL) n",&[]).unwrap().rows,vec![vec![Value::Integer(1)]]);
    assert!(
        db.execute_with_options(
            "SELECT a.id,b.id FROM events a CROSS JOIN events b",
            &[],
            QueryOptions {
                memory_budget: 512,
                max_buffered_rows: 100
            }
        )
        .is_err()
    );
    assert!(
        db.execute_with_options(
            "SELECT a.id,b.id FROM events a CROSS JOIN events b",
            &[],
            QueryOptions {
                memory_budget: 1024 * 1024,
                max_buffered_rows: 4
            }
        )
        .is_err()
    );
    assert!(
        db.execute("SELECT COALESCE(?,0)", &[Value::Float(f64::NAN)])
            .is_err()
    );
    assert!(
        db.execute("SELECT ?", &[Value::Text("x".repeat(17 * 1024 * 1024))])
            .is_err()
    );
    db.check().unwrap();
    db.close().unwrap();
}

#[test]
fn literal_membership_pushdown_bounds_json_expansion_without_losing_null_semantics() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.execute(
        "CREATE TABLE ev(id INTEGER PRIMARY KEY,kind TEXT,props TEXT NOT NULL)",
        &[],
    )
    .unwrap();
    let mut rows = (1..501)
        .map(|i| {
            vec![
                Value::Integer(i),
                Value::Text("pageview".into()),
                Value::Text("{\"x\":1}".into()),
            ]
        })
        .collect::<Vec<_>>();
    rows.push(vec![
        Value::Integer(501),
        Value::Text("click".into()),
        Value::Text("{\"x\":2}".into()),
    ]);
    rows.push(vec![
        Value::Integer(502),
        Value::Null,
        Value::Text("{\"x\":3}".into()),
    ]);
    db.insert_batch("ev", &rows).unwrap();
    let options = QueryOptions {
        memory_budget: 8192,
        max_buffered_rows: 1000,
    };
    for predicate in ["kind NOT IN ('pageview','404')", "kind IN ('click')"] {
        let sql = format!(
            "SELECT ev.kind||j.key,count(*) FROM ev,json_each(ev.props) j WHERE {predicate} GROUP BY 1"
        );
        assert_eq!(
            db.execute_with_options(&sql, &[], options).unwrap().rows,
            vec![vec![Value::Text("clickx".into()), Value::Integer(1)]]
        );
    }
    assert!(db.execute("SELECT ev.kind||j.key,count(*) FROM ev,json_each(ev.props) j WHERE kind NOT IN ('pageview',NULL) GROUP BY 1",&[]).unwrap().rows.is_empty());
    db.close().unwrap();
}

#[test]
fn native_predicate_pushdown_keeps_selective_queries_bounded_and_cte_views_distinct() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let rows = (5..505)
        .map(|i| {
            vec![
                Value::Integer(i),
                Value::Integer(1),
                Value::Integer(i * 10),
                Value::Text(format!("s{i}")),
                Value::Text(format!("v{i}")),
                Value::Text(format!("u{i}")),
                Value::Text("pageview".into()),
                Value::Text("/".into()),
                Value::Text("{}".into()),
            ]
        })
        .collect::<Vec<_>>();
    db.insert_batch("events", &rows).unwrap();
    let options = QueryOptions {
        memory_budget: 4096,
        max_buffered_rows: 1000,
    };
    assert_eq!(db.execute_with_options("SELECT COALESCE(NULLIF(session_visitor_id,''),user_id) FROM events e WHERE e.id=? AND name='pageview'",&[Value::Integer(1)],options).unwrap().rows,vec![vec![Value::Text("v1".into())]]);
    assert!(
        db.execute_with_options(
            "SELECT COALESCE(NULLIF(session_visitor_id,''),user_id) FROM events",
            &[],
            options
        )
        .is_err()
    );
    assert_eq!(db.execute("WITH a AS(SELECT id FROM events WHERE id=1),b AS(SELECT id FROM events WHERE id=2) SELECT a.id,b.id FROM a CROSS JOIN b",&[]).unwrap().rows,vec![vec![Value::Integer(1),Value::Integer(2)]]);
    assert_eq!(db.execute("SELECT e.id,(SELECT count(*) FROM events x WHERE x.site_id=e.site_id) FROM events e WHERE e.id=1",&[]).unwrap().rows,vec![vec![Value::Integer(1),Value::Integer(504)]]);
    db.close().unwrap();
}

#[test]
fn native_insert_select_upsert_returning_and_conflict_savepoints() {
    let f = Fixture::new();
    let mut db = setup(&f);
    db.execute(
        "CREATE TABLE counters(id INTEGER PRIMARY KEY,n INTEGER NOT NULL,label TEXT)",
        &[],
    )
    .unwrap();
    let stmt=db.prepare("INSERT INTO counters VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET n=counters.n+excluded.n,label=excluded.label RETURNING id,n,label").unwrap();
    assert_eq!(
        db.execute_prepared(
            &stmt,
            &[
                Value::Integer(1),
                Value::Integer(3),
                Value::Text("a".into())
            ]
        )
        .unwrap()
        .rows,
        vec![vec![
            Value::Integer(1),
            Value::Integer(3),
            Value::Text("a".into())
        ]]
    );
    assert_eq!(
        db.execute_prepared(
            &stmt,
            &[
                Value::Integer(1),
                Value::Integer(7),
                Value::Text("b".into())
            ]
        )
        .unwrap()
        .rows,
        vec![vec![
            Value::Integer(1),
            Value::Integer(10),
            Value::Text("b".into())
        ]]
    );
    let none = db
        .execute(
            "INSERT INTO counters VALUES(1,0,'skip') ON CONFLICT(id) DO NOTHING RETURNING id",
            &[],
        )
        .unwrap();
    assert_eq!(none.affected_rows, 0);
    assert!(none.rows.is_empty());
    assert_eq!(none.columns.len(), 1);
    assert_eq!(db.execute("INSERT INTO counters SELECT id+10,timestamp,name FROM events WHERE id<=2 RETURNING id,n",&[]).unwrap().affected_rows,2);
    db.execute("BEGIN", &[]).unwrap();
    db.execute("UPDATE counters SET label='kept' WHERE id=1", &[])
        .unwrap();
    assert!(
        db.execute(
            "INSERT INTO counters VALUES(99,1,'rollback'),(11,1,'duplicate') RETURNING id",
            &[]
        )
        .is_err()
    );
    assert_eq!(
        db.execute("SELECT id,label FROM counters ORDER BY id", &[])
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Text("kept".into())],
            vec![Value::Integer(11), Value::Text("pageview".into())],
            vec![Value::Integer(12), Value::Text("pageview".into())]
        ]
    );
    db.execute("COMMIT", &[]).unwrap();
    assert!(
        db.execute(
            "INSERT INTO counters VALUES(2,1,'x') ON CONFLICT(label) DO NOTHING",
            &[]
        )
        .is_err()
    );
    assert!(
        db.stream_sql(
            "INSERT INTO counters VALUES(3,1,'x') RETURNING id",
            &[],
            Default::default()
        )
        .is_err()
    );
    assert_eq!(
        db.execute("UPDATE counters SET n=n+1 WHERE id<0 RETURNING n", &[])
            .unwrap()
            .columns
            .len(),
        1
    );
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    db.check().unwrap();
    assert_eq!(
        db.execute("SELECT count(*) FROM counters", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(3)]]
    );
    db.close().unwrap();
}
