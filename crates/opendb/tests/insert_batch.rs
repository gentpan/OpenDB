use opendb::{AccessPath, Database, Value};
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
            "opendb-batch-{}-{}.odb",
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
fn rows(start: i64, count: i64) -> Vec<Vec<Value>> {
    (start..start + count)
        .map(|id| vec![Value::Integer(id), Value::Text(format!("country-{id}"))])
        .collect()
}
fn setup(f: &Fixture) -> Database {
    let mut db = Database::create(&f.0).unwrap();
    db.execute(
        "CREATE TABLE events(id BIGINT PRIMARY KEY, country TEXT)",
        &[],
    )
    .unwrap();
    db
}
#[test]
fn batch_crosses_pages_preserves_revisions_index_and_reopen() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let input = rows(0, 2000);
    let ids = db.insert_batch("events", &input).unwrap();
    assert_eq!(db.tables().next().unwrap().revision, 2000);
    for index in [0, 49, 50, 167, 1999] {
        assert_eq!(
            db.get("events", ids[index]).unwrap(),
            Some(input[index].clone())
        );
        assert_eq!(
            db.get_by_key("events", index as i64).unwrap(),
            Some(input[index].clone())
        );
    }
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(db.scan("events").unwrap().len(), 2000);
    db.check().unwrap();
}
#[test]
fn failed_batch_restores_snapshot_and_prior_transaction_statements() {
    let f = Fixture::new();
    let mut db = setup(&f);
    db.insert_batch("events", &rows(0, 3)).unwrap();
    db.refresh_column_snapshot("events").unwrap();
    let previous = db.tables().next().unwrap().clone();
    let mut bad = rows(100, 2000);
    bad.push(rows(1, 1).remove(0));
    assert!(db.insert_batch("events", &bad).is_err());
    assert_eq!(*db.tables().next().unwrap(), previous);
    assert!(matches!(
        db.execute("SELECT COUNT(*) FROM events", &[])
            .unwrap()
            .access_path,
        Some(AccessPath::ColumnSnapshot { .. })
    ));
    db.begin().unwrap();
    db.insert_batch("events", &rows(20, 2)).unwrap();
    assert!(db.insert_batch("events", &bad).is_err());
    assert_eq!(db.scan("events").unwrap().len(), 5);
    let mut invalid = rows(50, 500);
    invalid.last_mut().unwrap()[0] = Value::Null;
    assert!(db.insert_batch("events", &invalid).is_err());
    assert_eq!(db.tables().next().unwrap().revision, 5);
    db.commit().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(db.scan("events").unwrap().len(), 5);
    db.check().unwrap();
}
#[test]
fn sql_multirow_mapping_empty_batches_and_disordered_keys() {
    let f = Fixture::new();
    let mut db = setup(&f);
    db.insert_batch("events", &[]).unwrap();
    assert_eq!(db.tables().next().unwrap().revision, 0);
    assert!(db.insert_batch("missing", &[]).is_err());
    let mut input = rows(0, 1000);
    input.reverse();
    input.push(vec![Value::Integer(i64::MIN), Value::Null]);
    input.push(vec![Value::Integer(i64::MAX), Value::Null]);
    db.insert_batch("events", &input).unwrap();
    db.execute(
        "INSERT INTO events(country,id) VALUES (?,?),(?,?)",
        &[
            Value::Text("CN".into()),
            Value::Integer(-2),
            Value::Null,
            Value::Integer(-1),
        ],
    )
    .unwrap();
    assert_eq!(
        db.get_by_key("events", -2).unwrap(),
        Some(vec![Value::Integer(-2), Value::Text("CN".into())])
    );
    assert!(
        db.execute("INSERT INTO events VALUES (-3,'US'),(-2,'DE')", &[])
            .is_err()
    );
    assert!(db.get_by_key("events", -3).unwrap().is_none());
    assert_eq!(db.tables().next().unwrap().revision, 1004);
    db.check().unwrap();
}

#[test]
fn unmapped_sql_batch_type_error_preserves_prior_transaction_and_revision() {
    let f = Fixture::new();
    let mut db = setup(&f);
    db.begin().unwrap();
    db.execute("INSERT INTO events VALUES(42,'prior')", &[])
        .unwrap();
    let sql = format!("INSERT INTO events VALUES{}", vec!["(?,?)"; 50].join(","));
    let statement = db.prepare(&sql).unwrap();
    let mut params = rows(100, 50).into_iter().flatten().collect::<Vec<_>>();
    params[98] = Value::Text("wrong id type".into());
    assert!(db.execute_prepared(&statement, &params).is_err());
    assert_eq!(db.tables().next().unwrap().revision, 1);
    assert_eq!(db.scan("events").unwrap().len(), 1);
    assert!(db.get_by_key("events", 100).unwrap().is_none());
    db.commit().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(
        db.get_by_key("events", 42).unwrap().unwrap()[1],
        Value::Text("prior".into())
    );
    db.check().unwrap();
}

#[test]
fn persisted_insertion_cursor_survives_reopen_rollback_and_targets_reclaimed_space() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let values = (0..40)
        .map(|i| {
            vec![
                Value::Integer(i),
                Value::Text("x".repeat(1800 + (i as usize % 7) * 11)),
            ]
        })
        .collect::<Vec<_>>();
    let ids = db.insert_batch("events", &values).unwrap();
    let saved = db.tables().next().unwrap().append_hint;
    assert_eq!(saved, Some(ids.last().unwrap().page));
    assert_ne!(saved, Some(ids[0].page));
    assert_ne!(db.info().feature_flags & 512, 0);
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(db.tables().next().unwrap().append_hint, saved);
    db.begin().unwrap();
    db.insert_batch("events", &rows(100, 200)).unwrap();
    db.rollback().unwrap();
    assert_eq!(db.tables().next().unwrap().append_hint, saved);
    db.update("events", ids[0], &values[0]).unwrap();
    assert_eq!(db.tables().next().unwrap().append_hint, saved);
    db.delete("events", ids[0]).unwrap();
    assert_eq!(db.tables().next().unwrap().append_hint, Some(ids[0].page));
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(db.tables().next().unwrap().append_hint, Some(ids[0].page));
    let replacement = db.insert("events", &values[0]).unwrap();
    assert_eq!(replacement.page, ids[0].page);
    assert_ne!(replacement.generation, ids[0].generation);
    db.check().unwrap();
}

#[test]
fn tail_delete_and_shrink_keep_first_reclaimed_page_across_rollback_and_reopen() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let values = (0..1000)
        .map(|i| vec![Value::Integer(i), Value::Text("x".repeat(1800))])
        .collect::<Vec<_>>();
    let ids = db.insert_batch("events", &values).unwrap();
    let hint = |db: &Database| {
        db.tables()
            .find(|t| t.schema.name == "events")
            .unwrap()
            .append_hint
    };
    let original = hint(&db);
    db.begin().unwrap();
    for id in &ids[980..] {
        assert!(db.delete("events", *id).unwrap());
    }
    assert_eq!(hint(&db), Some(ids[980].page));
    db.rollback().unwrap();
    assert_eq!(hint(&db), original);
    db.begin().unwrap();
    for id in &ids[980..] {
        assert!(db.delete("events", *id).unwrap());
    }
    db.commit().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(hint(&db), Some(ids[980].page));
    let row = db
        .insert(
            "events",
            &[Value::Integer(1001), Value::Text("y".repeat(1800))],
        )
        .unwrap();
    assert_eq!(row.page, ids[980].page);
    assert_ne!(row.generation, ids[980].generation);
    db.begin().unwrap();
    db.update(
        "events",
        ids[400],
        &[Value::Integer(400), Value::Text("short".into())],
    )
    .unwrap();
    db.update(
        "events",
        ids[600],
        &[Value::Integer(600), Value::Text("short".into())],
    )
    .unwrap();
    assert_eq!(hint(&db), Some(ids[400].page));
    db.rollback().unwrap();
    assert_eq!(hint(&db), Some(row.page));
    db.begin().unwrap();
    db.update(
        "events",
        ids[400],
        &[Value::Integer(400), Value::Text("short".into())],
    )
    .unwrap();
    db.commit().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(hint(&db), Some(ids[400].page));
    let replacement = db
        .insert(
            "events",
            &[Value::Integer(1002), Value::Text("z".repeat(1600))],
        )
        .unwrap();
    assert_eq!(replacement.page, ids[400].page);
    assert_eq!(db.scan("events").unwrap().len(), 982);
    db.check().unwrap();
}
