use opendb::{Database, QueryOptions, SpillOptions, StreamOptions, Value};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "opendb-statistics-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn open(&self) -> Database {
        Database::create(self.0.join("test.odb")).unwrap()
    }
    fn options(&self) -> StreamOptions {
        StreamOptions {
            batch_rows: 2,
            query: QueryOptions {
                memory_budget: 8192,
                max_buffered_rows: 7,
            },
            spill: Some(SpillOptions {
                directory: self.0.clone(),
                max_bytes: 64 * 1024 * 1024,
                merge_fan_in: 3,
            }),
            ..Default::default()
        }
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn streamed(
    db: &mut Database,
    sql: &str,
    args: &[Value],
    options: StreamOptions,
) -> Vec<Vec<Value>> {
    let mut stream = db.stream_sql(sql, args, options).unwrap();
    let mut rows = vec![];
    while let Some(batch) = stream.next_batch().unwrap() {
        rows.extend(batch)
    }
    rows
}

#[test]
fn statistics_types_nulls_empty_and_large_integer_average() {
    let f = Fixture::new();
    let mut db = f.open();
    db.execute("CREATE TABLE events(id BIGINT PRIMARY KEY,g INTEGER,n INTEGER,f DOUBLE,label TEXT,flag BOOLEAN,bytes BLOB)",&[]).unwrap();
    db.execute("INSERT INTO events VALUES(1,1,-7,-1.25,'中文',TRUE,X'00ff'),(2,1,9,2.5,'abc',FALSE,X'ff00'),(3,1,NULL,NULL,NULL,NULL,NULL)",&[]).unwrap();
    let sql = "SELECT MIN(n),MAX(n),AVG(n),MIN(f),MAX(f),AVG(f),MIN(label),MAX(label),MIN(flag),MAX(flag),MIN(bytes),MAX(bytes) FROM events";
    let want = vec![vec![
        Value::Integer(-7),
        Value::Integer(9),
        Value::Float(1.0),
        Value::Float(-1.25),
        Value::Float(2.5),
        Value::Float(0.625),
        Value::Text("abc".into()),
        Value::Text("中文".into()),
        Value::Boolean(false),
        Value::Boolean(true),
        Value::Blob(vec![0, 255]),
        Value::Blob(vec![255, 0]),
    ]];
    for snapshot in [false, true] {
        if snapshot {
            db.refresh_column_snapshot("events").unwrap();
        }
        let result = db.execute(sql, &[]).unwrap();
        assert_eq!(result.rows, want);
        assert!(result.columns.iter().all(|column| column.nullable));
        assert_eq!(streamed(&mut db, sql, &[], f.options()), want);
        assert_eq!(
            db.execute(
                "SELECT MIN(n),MAX(label),AVG(f) FROM events WHERE n IS NULL",
                &[]
            )
            .unwrap()
            .rows,
            vec![vec![Value::Null, Value::Null, Value::Null]]
        );
        assert_eq!(
            db.execute(
                "SELECT MIN(n),MAX(label),AVG(f) FROM events WHERE id<0",
                &[]
            )
            .unwrap()
            .rows,
            vec![vec![Value::Null, Value::Null, Value::Null]]
        );
        assert_eq!(
            db.execute("SELECT MIN(DISTINCT n) FROM events", &[])
                .unwrap()
                .rows,
            vec![vec![Value::Integer(-7)]]
        );
        for bad in [
            "SELECT AVG(label) FROM events",
            "SELECT AVG(flag) FROM events",
        ] {
            assert!(db.execute(bad, &[]).is_err(), "{bad}")
        }
    }
    db.execute("INSERT INTO events VALUES(4,2,9223372036854775807,0.0,NULL,NULL,NULL),(5,2,9223372036854775807,0.0,NULL,NULL,NULL)",&[]).unwrap();
    assert_eq!(
        db.execute("SELECT AVG(n) FROM events WHERE g=2", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Float(i64::MAX as f64)]]
    );
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(f.0.join("test.odb")).unwrap();
    assert_eq!(
        db.execute("SELECT MIN(n),MAX(n) FROM events", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(-7), Value::Integer(i64::MAX)]]
    );
    db.close().unwrap();
}

#[test]
fn grouped_statistics_match_prepared_stream_and_spill_after_writes() {
    let f = Fixture::new();
    let mut db = f.open();
    db.execute(
        "CREATE TABLE events(id BIGINT PRIMARY KEY,g INTEGER,n INTEGER,f DOUBLE,label TEXT)",
        &[],
    )
    .unwrap();
    let rows = (0..2300)
        .map(|i| {
            vec![
                Value::Integer(i),
                Value::Integer(i % 23),
                if i % 7 == 0 {
                    Value::Null
                } else {
                    Value::Integer(i % 97 - 45)
                },
                Value::Float((i % 31) as f64 / 4.0),
                Value::Text(format!("label-{:02}", i % 17)),
            ]
        })
        .collect::<Vec<_>>();
    db.insert_batch("events", &rows).unwrap();
    let sql = "SELECT g,COUNT(*),MIN(n),MAX(n),AVG(n),MIN(label),MAX(label),AVG(f) FROM events WHERE id BETWEEN ? AND ? AND g NOT IN (?,?) GROUP BY g ORDER BY g";
    let args = [
        Value::Integer(10),
        Value::Integer(2200),
        Value::Integer(2),
        Value::Integer(4),
    ];
    let statement = db.prepare(sql).unwrap();
    for phase in 0..3 {
        if phase == 1 {
            db.refresh_column_snapshot("events").unwrap();
            db.execute("UPDATE events SET n=999 WHERE id=20", &[])
                .unwrap();
        }
        if phase == 2 {
            db.execute("DELETE FROM events WHERE id BETWEEN 30 AND 40", &[])
                .unwrap();
            db.execute("INSERT INTO events VALUES(2400,1,123,1.5,'append')", &[])
                .unwrap();
        }
        let expected = db.execute(sql, &args).unwrap().rows;
        assert_eq!(
            db.execute_prepared(&statement, &args).unwrap().rows,
            expected
        );
        assert_eq!(
            streamed(&mut db, sql, &args, StreamOptions::default()),
            expected
        );
        assert_eq!(streamed(&mut db, sql, &args, f.options()), expected);
        let mut rows = db.stream_prepared(&statement, &args, f.options()).unwrap();
        let mut actual = vec![];
        while let Some(batch) = rows.next_batch().unwrap() {
            actual.extend(batch)
        }
        drop(rows);
        assert_eq!(actual, expected);
    }
    db.check().unwrap();
    db.close().unwrap();
}

#[test]
fn membership_and_ranges_preserve_three_valued_null_logic_and_parameter_order() {
    let f = Fixture::new();
    let mut db = f.open();
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,n INTEGER)", &[])
        .unwrap();
    db.execute("INSERT INTO t VALUES(1,NULL),(2,1),(3,2),(4,3)", &[])
        .unwrap();
    for (sql, ids) in [
        ("SELECT id FROM t WHERE n IN (1,NULL) ORDER BY id", vec![2]),
        (
            "SELECT id FROM t WHERE n NOT IN (1,NULL) ORDER BY id",
            vec![],
        ),
        ("SELECT id FROM t WHERE n NOT IN (1,2) ORDER BY id", vec![4]),
        (
            "SELECT id FROM t WHERE n BETWEEN 1 AND 2 ORDER BY id",
            vec![2, 3],
        ),
        (
            "SELECT id FROM t WHERE n NOT BETWEEN 1 AND 2 ORDER BY id",
            vec![4],
        ),
        (
            "SELECT id FROM t WHERE n BETWEEN NULL AND 0 ORDER BY id",
            vec![],
        ),
        (
            "SELECT id FROM t WHERE n NOT BETWEEN NULL AND 0 ORDER BY id",
            vec![2, 3, 4],
        ),
    ] {
        let want = ids
            .into_iter()
            .map(|id| vec![Value::Integer(id)])
            .collect::<Vec<_>>();
        assert_eq!(db.execute(sql, &[]).unwrap().rows, want, "{sql}");
    }
    let sql = "SELECT id FROM t WHERE n IN (?,?) AND id BETWEEN ? AND ? ORDER BY id";
    let s = db.prepare(sql).unwrap();
    let args = [
        Value::Integer(1),
        Value::Integer(3),
        Value::Integer(3),
        Value::Integer(4),
    ];
    assert_eq!(
        db.execute_prepared(&s, &args).unwrap().rows,
        vec![vec![Value::Integer(4)]]
    );
    assert!(db.execute_prepared(&s, &args[..3]).is_err());
    assert_eq!(
        db.execute(
            "SELECT id FROM t WHERE id IN (SELECT id FROM t) ORDER BY id",
            &[]
        )
        .unwrap()
        .rows,
        (1..=4)
            .map(|id| vec![Value::Integer(id)])
            .collect::<Vec<_>>()
    );
    db.close().unwrap();
}

#[test]
fn normalized_text_distinct_is_exact_across_native_prepared_and_spill() {
    let dir = std::env::temp_dir().join(format!("normalized-text-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir(&dir).unwrap();
    let mut db = opendb::Database::create(dir.join("data.odb")).unwrap();
    db.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY,hash TEXT,user_id TEXT)",
        &[],
    )
    .unwrap();
    db.begin().unwrap();
    for i in 0..1200 {
        db.execute(
            "INSERT INTO t VALUES(?,?,?)",
            &[
                opendb::Value::Integer(i),
                if i % 3 == 0 {
                    opendb::Value::Null
                } else if i % 3 == 1 {
                    opendb::Value::Text(String::new())
                } else {
                    opendb::Value::Text(format!("v{}", i % 50))
                },
                opendb::Value::Text(format!("v{}", i % 50)),
            ],
        )
        .unwrap();
    }
    db.commit().unwrap();
    let sql = "SELECT count(DISTINCT COALESCE(NULLIF(hash,''),user_id)) FROM t";
    let expected = vec![vec![opendb::Value::Integer(50)]];
    assert_eq!(db.execute(sql, &[]).unwrap().rows, expected);
    let stmt = db.prepare(sql).unwrap();
    assert_eq!(db.execute_prepared(&stmt, &[]).unwrap().rows, expected);
    let mut options = opendb::StreamOptions::default();
    options.query.memory_budget = 32768;
    options.query.max_buffered_rows = 7;
    options.spill = Some(opendb::SpillOptions {
        directory: dir.clone(),
        max_bytes: 16 * 1024 * 1024,
        merge_fan_in: 3,
    });
    let mut stream = db.stream_sql(sql, &[], options).unwrap();
    let mut out = vec![];
    while let Some(rows) = stream.next_batch().unwrap() {
        out.extend(rows)
    }
    assert_eq!(out, expected);
    drop(stream);
    db.check().unwrap();
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}
