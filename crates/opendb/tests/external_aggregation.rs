use opendb::{
    CancellationToken, Database, Error, QueryOptions, SpillOptions, StreamOptions, Value,
};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture {
    root: PathBuf,
    scratch: PathBuf,
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "opendb-external-aggregate-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).unwrap();
        let scratch = root.join("scratch");
        fs::create_dir(&scratch).unwrap();
        Self { root, scratch }
    }
    fn db(&self, count: i64) -> Database {
        let mut db = Database::create(self.root.join("data.odb")).unwrap();
        db.execute("CREATE TABLE events(id BIGINT PRIMARY KEY,g INTEGER,metric INTEGER,label TEXT,score REAL,flag BOOLEAN,bytes BLOB)",&[]).unwrap();
        db.begin().unwrap();
        for id in 0..count {
            db.insert(
                "events",
                &[
                    Value::Integer(id),
                    if id % 13 == 0 {
                        Value::Null
                    } else {
                        Value::Integer(id % 173)
                    },
                    if id % 7 == 0 {
                        Value::Null
                    } else {
                        Value::Integer(id % 97)
                    },
                    if id % 11 == 0 {
                        Value::Null
                    } else {
                        Value::Text(format!("str-{}", id % 23))
                    },
                    Value::Float(if id % 5 == 0 { -0.0 } else { (id % 5) as f64 }),
                    Value::Boolean(id % 2 == 0),
                    Value::Blob(vec![0, (id % 61) as u8]),
                ],
            )
            .unwrap();
        }
        db.commit().unwrap();
        db
    }
    fn options(&self) -> StreamOptions {
        StreamOptions {
            query: QueryOptions {
                memory_budget: 4096,
                max_buffered_rows: 7,
            },
            batch_rows: 3,
            spill: Some(SpillOptions {
                directory: self.scratch.clone(),
                max_bytes: 16 * 1024 * 1024,
                merge_fan_in: 3,
            }),
            ..Default::default()
        }
    }
    fn clean(&self) {
        assert_eq!(fs::read_dir(&self.scratch).unwrap().count(), 0);
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}
fn collect(mut rows: opendb::QueryStream<'_>) -> Vec<Vec<Value>> {
    let mut output = vec![];
    while let Some(batch) = rows.next_batch().unwrap() {
        output.extend(batch);
    }
    assert!(rows.next_batch().unwrap().is_none());
    output
}
#[test]
fn many_groups_and_multiple_aggregates_match_hash_on_heap_and_snapshot() {
    let f = Fixture::new();
    let mut db = f.db(3000);
    let queries = [
        "SELECT g,COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric),COUNT(DISTINCT label),COUNT(DISTINCT score),COUNT(DISTINCT flag),COUNT(DISTINCT bytes) FROM events WHERE id>=3 GROUP BY g ORDER BY g NULLS FIRST",
        "SELECT COUNT(*) AS n,SUM(metric),g FROM events GROUP BY g ORDER BY n DESC,g NULLS LAST LIMIT 31 OFFSET 53",
        "SELECT COUNT(DISTINCT id) FROM events GROUP BY g ORDER BY 1 DESC LIMIT 30",
        "SELECT g,label FROM events GROUP BY g,label ORDER BY g NULLS FIRST,label NULLS LAST LIMIT 83 OFFSET 511",
    ];
    for snapshot in [false, true] {
        if snapshot {
            db.refresh_column_snapshot("events").unwrap();
        }
        for sql in queries {
            let expected = db.execute(sql, &[]).unwrap().rows;
            assert_eq!(
                collect(db.stream_sql(sql, &[], f.options()).unwrap()),
                expected,
                "{sql}; snapshot={snapshot}"
            );
            f.clean();
        }
    }
    db.check().unwrap();
}
#[test]
fn large_single_group_distinct_and_unordered_grouping_spill_with_small_budget() {
    let f = Fixture::new();
    let mut db = f.db(5000);
    let sql = "SELECT COUNT(*),COUNT(DISTINCT id),COUNT(DISTINCT metric),COUNT(metric),SUM(metric) FROM events";
    let expected = db.execute(sql, &[]).unwrap().rows;
    let mut without = f.options();
    without.spill = None;
    let mut rows = db.stream_sql(sql, &[], without).unwrap();
    assert!(matches!(rows.next_batch(), Err(Error::Invalid(_))));
    drop(rows);
    assert_eq!(
        collect(db.stream_sql(sql, &[], f.options()).unwrap()),
        expected
    );
    f.clean();
    let sql = "SELECT id,COUNT(*) FROM events GROUP BY id";
    let mut actual = collect(db.stream_sql(sql, &[], f.options()).unwrap());
    actual.sort_by_key(|row| match row[0] {
        Value::Integer(v) => v,
        _ => panic!(),
    });
    assert_eq!(
        actual,
        (0..5000)
            .map(|id| vec![Value::Integer(id), Value::Integer(1)])
            .collect::<Vec<_>>()
    );
    f.clean();
}
#[test]
fn null_empty_and_global_aggregate_semantics_and_group_by_only() {
    let f = Fixture::new();
    let mut db = f.db(40);
    for sql in [
        "SELECT COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE id<0",
        "SELECT g,COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE id<0 GROUP BY g ORDER BY g",
        "SELECT g FROM events WHERE id<0 GROUP BY g",
        "SELECT COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events WHERE metric IS NULL",
        "SELECT label FROM events GROUP BY g,label ORDER BY label NULLS FIRST LIMIT 20 OFFSET 5",
    ] {
        let expected = db.execute(sql, &[]).unwrap().rows;
        assert_eq!(
            collect(db.stream_sql(sql, &[], f.options()).unwrap()),
            expected,
            "{sql}"
        );
        f.clean();
    }
    let f2 = Fixture::new();
    let mut empty = f2.db(0);
    assert_eq!(
        collect(
            empty
                .stream_sql(
                    "SELECT COUNT(*),COUNT(metric),COUNT(DISTINCT metric),SUM(metric) FROM events",
                    &[],
                    f2.options()
                )
                .unwrap()
        ),
        vec![vec![
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(0),
            Value::Null
        ]]
    );
    f2.clean();
}
#[test]
fn signed_zero_groups_and_distinct_values_are_canonical_and_nonfinite_rejected() {
    let f = Fixture::new();
    let mut db = f.db(0);
    for (id, score) in [(0, -0.0), (1, 0.0), (2, -1.0), (3, 1.0)] {
        db.execute(
            "INSERT INTO events(id,score) VALUES(?,?)",
            &[Value::Integer(id), Value::Float(score)],
        )
        .unwrap();
    }
    for sql in [
        "SELECT score,COUNT(*) FROM events GROUP BY score ORDER BY score",
        "SELECT COUNT(DISTINCT score) FROM events",
    ] {
        assert_eq!(
            collect(db.stream_sql(sql, &[], f.options()).unwrap()),
            db.execute(sql, &[]).unwrap().rows
        );
        f.clean();
    }
    let actual = collect(
        db.stream_sql(
            "SELECT score FROM events GROUP BY score ORDER BY score",
            &[],
            f.options(),
        )
        .unwrap(),
    );
    let Value::Float(zero) = actual[1][0] else {
        panic!()
    };
    assert_eq!(zero.to_bits(), 0);
    db.insert(
        "events",
        &[
            Value::Integer(4),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Float(f64::INFINITY),
            Value::Null,
            Value::Null,
        ],
    )
    .unwrap();
    for sql in [
        "SELECT score,COUNT(*) FROM events GROUP BY score",
        "SELECT COUNT(DISTINCT score) FROM events",
    ] {
        let mut rows = db.stream_sql(sql, &[], f.options()).unwrap();
        assert!(matches!(rows.next_batch(), Err(Error::Unsupported(_))));
        drop(rows);
        f.clean();
    }
    assert_eq!(
        collect(
            db.stream_sql("SELECT COUNT(score) FROM events", &[], f.options())
                .unwrap()
        ),
        vec![vec![Value::Integer(5)]]
    );
    f.clean();
}
#[test]
fn sum_preserves_input_order_overflow_and_null_results() {
    let f = Fixture::new();
    let mut db = f.db(0);
    for (id, value) in [i64::MAX, 1, -1].into_iter().enumerate() {
        db.execute(
            "INSERT INTO events(id,g,metric) VALUES(?,0,?)",
            &[Value::Integer(id as i64), Value::Integer(value)],
        )
        .unwrap();
    }
    for sql in [
        "SELECT SUM(metric) FROM events",
        "SELECT g,SUM(metric),COUNT(*) FROM events GROUP BY g ORDER BY g",
    ] {
        assert!(matches!(db.execute(sql, &[]), Err(Error::Invalid(_))));
        let mut rows = db.stream_sql(sql, &[], f.options()).unwrap();
        assert!(
            matches!(rows.next_batch(),Err(Error::Invalid(message)) if message.contains("overflow"))
        );
        assert!(matches!(rows.next_batch(), Err(Error::Invalid(_))));
        drop(rows);
        f.clean();
    }
    db.execute("UPDATE events SET metric=-1 WHERE id=1", &[])
        .unwrap();
    db.execute("UPDATE events SET metric=1 WHERE id=2", &[])
        .unwrap();
    for sql in [
        "SELECT SUM(metric),COUNT(*) FROM events",
        "SELECT g,SUM(metric) FROM events GROUP BY g",
    ] {
        assert_eq!(
            collect(db.stream_sql(sql, &[], f.options()).unwrap()),
            db.execute(sql, &[]).unwrap().rows
        );
        f.clean();
    }
}
#[test]
fn shared_quota_between_aggregate_passes_and_cleanup_on_cancellation_or_drop() {
    let f = Fixture::new();
    let mut db = f.db(3);
    let mut options = f.options();
    options.spill.as_mut().unwrap().max_bytes = 180;
    assert_eq!(
        collect(
            db.stream_sql("SELECT COUNT(*) FROM events", &[], options.clone())
                .unwrap()
        ),
        vec![vec![Value::Integer(3)]]
    );
    f.clean();
    let mut rows = db
        .stream_sql("SELECT COUNT(*),COUNT(metric) FROM events", &[], options)
        .unwrap();
    assert!(
        matches!(rows.next_batch(),Err(Error::Invalid(message)) if message.contains("disk budget"))
    );
    drop(rows);
    f.clean();
    let f2 = Fixture::new();
    let mut many = f2.db(1000);
    fs::write(f2.scratch.join("keep"), b"unrelated").unwrap();
    let token = CancellationToken::new();
    let mut options = f2.options();
    options.cancellation = token.clone();
    let mut rows = many
        .stream_sql("SELECT id,COUNT(*) FROM events GROUP BY id", &[], options)
        .unwrap();
    assert!(rows.next_batch().unwrap().is_some());
    assert!(fs::read_dir(&f2.scratch).unwrap().count() > 1);
    token.cancel();
    assert!(matches!(rows.next_batch(), Err(Error::Cancelled)));
    drop(rows);
    assert_eq!(fs::read_dir(&f2.scratch).unwrap().count(), 1);
    let mut rows = many
        .stream_sql(
            "SELECT id,COUNT(*) FROM events GROUP BY id",
            &[],
            f2.options(),
        )
        .unwrap();
    assert!(rows.next_batch().unwrap().is_some());
    drop(rows);
    assert_eq!(fs::read_dir(&f2.scratch).unwrap().count(), 1);
    assert_eq!(fs::read(f2.scratch.join("keep")).unwrap(), b"unrelated");
}
#[test]
fn zero_limit_does_no_work_and_group_keys_and_final_rows_obey_budget() {
    let f = Fixture::new();
    let mut db = f.db(3);
    let mut options = f.options();
    options.spill.as_mut().unwrap().directory = f.root.join("missing");
    assert!(
        collect(
            db.stream_sql(
                "SELECT id,COUNT(*) FROM events GROUP BY id ORDER BY id LIMIT 0",
                &[],
                options
            )
            .unwrap()
        )
        .is_empty()
    );
    f.clean();
    db.execute("CREATE TABLE wide(g TEXT)", &[]).unwrap();
    db.execute(
        "INSERT INTO wide VALUES(?)",
        &[Value::Text("x".repeat(600))],
    )
    .unwrap();
    let mut options = f.options();
    options.query.memory_budget = 512;
    let mut rows = db
        .stream_sql("SELECT COUNT(*) FROM wide GROUP BY g", &[], options)
        .unwrap();
    assert!(matches!(rows.next_batch(), Err(Error::Invalid(_))));
    drop(rows);
    f.clean();
    let projections = (0..40)
        .map(|i| format!("COUNT(*) AS n{i}"))
        .collect::<Vec<_>>()
        .join(",");
    let mut options = f.options();
    options.query.memory_budget = 1024;
    let mut rows = db
        .stream_sql(&format!("SELECT {projections} FROM events"), &[], options)
        .unwrap();
    assert!(matches!(rows.next_batch(), Err(Error::Invalid(_))));
    drop(rows);
    f.clean();
}
