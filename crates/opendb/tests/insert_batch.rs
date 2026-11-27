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
