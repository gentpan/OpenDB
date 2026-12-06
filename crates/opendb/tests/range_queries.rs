use opendb::{AccessPath, Database, Error, QueryOptions, StreamOptions, Value};
use std::{
    fs,
    ops::Bound,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "opendb-range-{}-{}.odb",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )))
    }
    fn db(&self, count: i64) -> Database {
        let mut db = Database::create(&self.0).unwrap();
        db.execute(
            "CREATE TABLE events(id BIGINT PRIMARY KEY,metric INTEGER,country TEXT)",
            &[],
        )
        .unwrap();
        db.begin().unwrap();
        // Reverse insertion order makes an accidental heap scan visibly different.
        for id in (0..count).rev() {
            db.insert(
                "events",
                &[
                    Value::Integer(id),
                    if id % 7 == 0 {
                        Value::Null
                    } else {
                        Value::Integer(id % 11)
                    },
                    Value::Text(if id % 2 == 0 { "US" } else { "CN" }.into()),
                ],
            )
            .unwrap();
        }
        db.commit().unwrap();
        db
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
        let _ = fs::remove_file(format!("{}-wal", self.0.display()));
    }
}
fn keys(rows: Vec<Vec<Value>>) -> Vec<i64> {
    rows.into_iter()
        .map(|row| match row[0] {
            Value::Integer(v) => v,
            _ => panic!("integer id"),
        })
        .collect()
}
#[test]
fn sql_range_keeps_residual_filters_and_streams_across_leaf_boundaries() {
    let f = Fixture::new();
    let mut db = f.db(5000);
    let sql = "SELECT id FROM events WHERE id>=? AND id<? AND (metric>3 OR metric IS NULL) AND country='US' ORDER BY id LIMIT 93 OFFSET 170";
    let parameters = [Value::Integer(400), Value::Integer(4400)];
    let result = db.execute(sql, &parameters).unwrap();
    assert_eq!(
        result.access_path,
        Some(AccessPath::PrimaryKeyRange {
            lower: Bound::Included(400),
            upper: Bound::Excluded(4400)
        })
    );
    let expected: Vec<_> = (400..4400)
        .filter(|id| (*id % 7 == 0 || *id % 11 > 3) && *id % 2 == 0)
        .skip(170)
        .take(93)
        .collect();
    assert_eq!(keys(result.rows), expected);
    let prepared = db
        .prepare(
            "SELECT id FROM events WHERE id>100 AND id<=4100 AND country='CN' LIMIT 1200 OFFSET 20",
        )
        .unwrap();
    let mut options = StreamOptions {
        batch_rows: 13,
        ..Default::default()
    };
    options.query = QueryOptions {
        memory_budget: 4096,
        max_buffered_rows: 13,
    };
    let mut stream = db.stream_prepared(&prepared, &[], options).unwrap();
    assert!(matches!(
        stream.access_path(),
        AccessPath::PrimaryKeyRange { .. }
    ));
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        assert!(batch.len() <= 13);
        rows.extend(batch);
    }
    drop(stream);
    assert_eq!(
        keys(rows),
        (101..=4100)
            .filter(|id| id % 2 == 1)
            .skip(20)
            .take(1200)
            .collect::<Vec<_>>()
    );
    db.check().unwrap();
}
#[test]
fn equality_empty_and_narrow_range_precede_snapshot() {
    let f = Fixture::new();
    let mut db = f.db(500);
    let sql = "SELECT id FROM events WHERE id>100 AND id<=120 ORDER BY id";
    assert_eq!(
        db.execute(sql, &[]).unwrap().access_path,
        Some(AccessPath::PrimaryKeyRange {
            lower: Bound::Excluded(100),
            upper: Bound::Included(120)
        })
    );
    db.refresh_column_snapshot("events").unwrap();
    let expected = db.execute(sql, &[]).unwrap().rows;
    assert!(matches!(
        db.execute(sql, &[]).unwrap().access_path,
        Some(AccessPath::PrimaryKeyRange { .. })
    ));
    assert_eq!(
        db.execute("SELECT id FROM events WHERE id>=5 AND id<6", &[])
            .unwrap()
            .access_path,
        Some(AccessPath::PrimaryKeyLookup(5))
    );
    assert_eq!(
        db.execute("SELECT id FROM events WHERE id>100 AND id<=100", &[])
            .unwrap()
            .access_path,
        Some(AccessPath::Empty)
    );
    db.execute("INSERT INTO events VALUES(999,1,'JP')", &[])
        .unwrap();
    let result = db.execute(sql, &[]).unwrap();
    assert!(matches!(
        result.access_path,
        Some(AccessPath::PrimaryKeyRange { .. })
    ));
    assert_eq!(result.rows, expected);
    db.check().unwrap();
}
#[test]
fn snapshot_range_routing_is_bounded_and_identical_for_all_query_entrypoints() {
    let f = Fixture::new();
    let mut db = f.db(3000);
    for id in [
        i64::MIN,
        i64::MIN + 1,
        i64::MIN + 1023,
        i64::MIN + 1024,
        i64::MAX - 1024,
        i64::MAX - 1023,
        i64::MAX - 1,
        i64::MAX,
    ] {
        db.insert(
            "events",
            &[Value::Integer(id), Value::Null, Value::Text("UZ".into())],
        )
        .unwrap();
    }
    let snapshot_path = AccessPath::ColumnSnapshot {
        root: 0,
        revision: 0,
    };
    let bounded = |lower, upper| AccessPath::PrimaryKeyRange { lower, upper };
    let integer = Value::Integer;
    let cases = vec![
        (
            "SELECT id FROM events WHERE id>=? AND id<? ORDER BY id",
            vec![integer(1000), integer(1100)],
            bounded(Bound::Included(1000), Bound::Excluded(1100)),
        ),
        (
            "SELECT id FROM events WHERE id>=? AND id<? ORDER BY id",
            vec![integer(1000), integer(2024)],
            bounded(Bound::Included(1000), Bound::Excluded(2024)),
        ),
        (
            "SELECT id FROM events WHERE id>=? AND id<? ORDER BY id",
            vec![integer(1000), integer(2025)],
            snapshot_path.clone(),
        ),
        (
            "SELECT id FROM events WHERE id>=0 AND id<3000 ORDER BY id",
            vec![],
            snapshot_path.clone(),
        ),
        (
            "SELECT id FROM events WHERE id>=2990 ORDER BY id",
            vec![],
            snapshot_path.clone(),
        ),
        (
            "SELECT id FROM events WHERE id>=? AND id<=? ORDER BY id",
            vec![integer(i64::MIN), integer(i64::MIN + 1023)],
            bounded(Bound::Included(i64::MIN), Bound::Included(i64::MIN + 1023)),
        ),
        (
            "SELECT id FROM events WHERE id>=? AND id<=? ORDER BY id",
            vec![integer(i64::MAX - 1023), integer(i64::MAX)],
            bounded(Bound::Included(i64::MAX - 1023), Bound::Included(i64::MAX)),
        ),
        (
            "SELECT id FROM events WHERE id>? AND id<? ORDER BY id",
            vec![integer(i64::MIN), integer(i64::MIN + 1025)],
            bounded(Bound::Excluded(i64::MIN), Bound::Excluded(i64::MIN + 1025)),
        ),
        (
            "SELECT id FROM events WHERE id>? AND id<? ORDER BY id",
            vec![integer(i64::MAX - 1025), integer(i64::MAX)],
            bounded(Bound::Excluded(i64::MAX - 1025), Bound::Excluded(i64::MAX)),
        ),
        (
            "SELECT id FROM events WHERE id>=? AND id<=? ORDER BY id",
            vec![integer(i64::MIN), integer(i64::MAX)],
            snapshot_path.clone(),
        ),
        (
            "SELECT id FROM events WHERE id<? ORDER BY id",
            vec![integer(i64::MIN + 2)],
            snapshot_path.clone(),
        ),
        (
            "SELECT id FROM events WHERE id>=? ORDER BY id",
            vec![integer(i64::MAX - 1)],
            snapshot_path.clone(),
        ),
        (
            "SELECT id FROM events WHERE id>=? ORDER BY id",
            vec![integer(i64::MAX)],
            AccessPath::PrimaryKeyLookup(i64::MAX),
        ),
        (
            "SELECT id FROM events WHERE id>? ORDER BY id",
            vec![integer(i64::MAX)],
            AccessPath::Empty,
        ),
        (
            "SELECT id FROM events WHERE id>=? AND id<? ORDER BY id",
            vec![integer(i64::MIN + 1024), integer(i64::MIN + 1024)],
            AccessPath::Empty,
        ),
        (
            "SELECT id FROM events WHERE id IS NULL ORDER BY id",
            vec![],
            AccessPath::Empty,
        ),
        (
            "SELECT id FROM events WHERE metric=NULL AND id>=0 AND id<100 ORDER BY id",
            vec![],
            AccessPath::Empty,
        ),
        (
            "SELECT id FROM events WHERE (id>=1000 AND id<1100) OR id=1 ORDER BY id",
            vec![],
            snapshot_path.clone(),
        ),
        (
            "SELECT id FROM events WHERE NOT(id<1000 OR id>=1100) ORDER BY id",
            vec![],
            snapshot_path.clone(),
        ),
        (
            "SELECT id FROM events WHERE id>=1000 AND id<1100 AND (metric IS NULL OR country='US') ORDER BY id",
            vec![],
            bounded(Bound::Included(1000), Bound::Excluded(1100)),
        ),
        (
            "SELECT COUNT(*),SUM(metric) FROM events WHERE id>=1000 AND id<1100",
            vec![],
            bounded(Bound::Included(1000), Bound::Excluded(1100)),
        ),
    ];
    // Prepared syntax precedes snapshot publication, so it must be replanned too.
    let before = cases
        .iter()
        .map(|(sql, parameters, _)| {
            (
                db.prepare(sql).unwrap(),
                db.execute(sql, parameters).unwrap().rows,
            )
        })
        .collect::<Vec<_>>();
    let snapshot = db.refresh_column_snapshot("events").unwrap();
    for ((sql, parameters, mut path), (prepared, expected)) in cases.into_iter().zip(before) {
        if matches!(path, AccessPath::ColumnSnapshot { .. }) {
            path = AccessPath::ColumnSnapshot {
                root: snapshot.root,
                revision: snapshot.revision,
            };
        }
        let result = db.execute(sql, &parameters).unwrap();
        assert_eq!(
            result.access_path.as_ref(),
            Some(&path),
            "{sql}: {parameters:?}"
        );
        assert_eq!(result.rows, expected, "{sql}: {parameters:?}");
        let result = db.execute_prepared(&prepared, &parameters).unwrap();
        assert_eq!(result.access_path.as_ref(), Some(&path));
        assert_eq!(result.rows, expected);
        for prepared_mode in [false, true] {
            let options = StreamOptions {
                batch_rows: 17,
                ..Default::default()
            };
            let mut stream = if prepared_mode {
                db.stream_prepared(&prepared, &parameters, options).unwrap()
            } else {
                db.stream_sql(sql, &parameters, options).unwrap()
            };
            assert_eq!(stream.access_path(), &path);
            let mut rows = vec![];
            while let Some(batch) = stream.next_batch().unwrap() {
                rows.extend(batch);
            }
            assert_eq!(rows, expected, "{sql}: {parameters:?}");
        }
    }
    db.check().unwrap();
}
#[test]
fn null_or_not_and_extreme_bounds_never_prune_valid_rows() {
    let f = Fixture::new();
    let mut db = f.db(20);
    db.insert(
        "events",
        &[
            Value::Integer(i64::MIN),
            Value::Null,
            Value::Text("UZ".into()),
        ],
    )
    .unwrap();
    db.insert(
        "events",
        &[
            Value::Integer(i64::MAX),
            Value::Null,
            Value::Text("UZ".into()),
        ],
    )
    .unwrap();
    for sql in [
        "SELECT id FROM events WHERE id>9223372036854775807",
        "SELECT id FROM events WHERE id< -9223372036854775808",
        "SELECT id FROM events WHERE id=3 AND id<>3",
        "SELECT id FROM events WHERE id IS NULL",
        "SELECT id FROM events WHERE metric=NULL AND id>2",
    ] {
        let result = db.execute(sql, &[]).unwrap();
        assert_eq!(result.access_path, Some(AccessPath::Empty), "{sql}");
        assert!(result.rows.is_empty());
    }
    for (sql, key) in [
        (
            "SELECT id FROM events WHERE id>=9223372036854775807",
            i64::MAX,
        ),
        (
            "SELECT id FROM events WHERE id<= -9223372036854775808",
            i64::MIN,
        ),
    ] {
        let result = db.execute(sql, &[]).unwrap();
        assert_eq!(result.access_path, Some(AccessPath::PrimaryKeyLookup(key)));
        assert_eq!(keys(result.rows), vec![key]);
    }
    let result = db
        .execute("SELECT id FROM events WHERE id<3 OR id>17 ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        result.access_path,
        Some(AccessPath::PrimaryKeyRange {
            lower: std::ops::Bound::Unbounded,
            upper: std::ops::Bound::Unbounded
        })
    );
    assert_eq!(keys(result.rows), vec![i64::MIN, 0, 1, 2, 18, 19, i64::MAX]);
    let result = db
        .execute("SELECT id FROM events WHERE NOT(id>3) ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        result.access_path,
        Some(AccessPath::PrimaryKeyRange {
            lower: std::ops::Bound::Unbounded,
            upper: std::ops::Bound::Unbounded
        })
    );
    assert_eq!(keys(result.rows), vec![i64::MIN, 0, 1, 2, 3]);
    let result = db
        .execute(
            "SELECT id FROM events WHERE id>2 AND (id<5 OR id>17) ORDER BY id",
            &[],
        )
        .unwrap();
    assert!(matches!(
        result.access_path,
        Some(AccessPath::PrimaryKeyRange {
            lower: Bound::Excluded(2),
            upper: Bound::Unbounded
        })
    ));
    assert_eq!(keys(result.rows), vec![3, 4, 18, 19, i64::MAX]);
    db.check().unwrap();
}
#[test]
fn empty_leaves_after_deletes_and_reopen_preserve_range_results() {
    let f = Fixture::new();
    let mut db = f.db(3000);
    db.execute("DELETE FROM events WHERE id>=600 AND id<1600", &[])
        .unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    let result = db
        .execute(
            "SELECT id FROM events WHERE id>=550 AND id<1700 ORDER BY id",
            &[],
        )
        .unwrap();
    assert!(matches!(
        result.access_path,
        Some(AccessPath::PrimaryKeyRange { .. })
    ));
    assert_eq!(
        keys(result.rows),
        (550..600).chain(1600..1700).collect::<Vec<_>>()
    );
    db.check().unwrap();
}
#[test]
fn range_index_record_keys_are_validated_before_filtering() {
    let f = Fixture::new();
    let mut db = f.db(30);
    let records = db.scan("events").unwrap();
    let wrong = records
        .iter()
        .find(|(_, row)| row[0] == Value::Integer(6))
        .unwrap()
        .0;
    let anchor = db
        .tables()
        .next()
        .unwrap()
        .primary_key
        .as_ref()
        .unwrap()
        .anchor;
    let page = db.read_page(anchor).unwrap();
    let leaf = u64::from_le_bytes(page.payload[4..12].try_into().unwrap());
    let mut page = db.read_page(leaf).unwrap();
    let start = 32 + 5 * 24 + 8;
    page.payload[start..start + 8].copy_from_slice(&wrong.page.to_le_bytes());
    page.payload[start + 8..start + 10].copy_from_slice(&wrong.slot.to_le_bytes());
    page.payload[start + 10..start + 14].copy_from_slice(&wrong.generation.to_le_bytes());
    db.write_page(&page).unwrap();
    assert!(matches!(
        db.execute("SELECT id FROM events WHERE id>=5 AND id<10", &[]),
        Err(Error::Corrupt(_))
    ));
}
