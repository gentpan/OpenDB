use opendb::{Column, DataType, Database, Schema, Value};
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
            "opendb-index-{}-{}.odb",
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
fn schema() -> Schema {
    Schema {
        name: "users".into(),
        columns: vec![
            Column {
                name: "id".into(),
                data_type: DataType::Integer,
                nullable: false,
            },
            Column {
                name: "name".into(),
                data_type: DataType::Text,
                nullable: true,
            },
        ],
    }
}
fn row(key: i64) -> Vec<Value> {
    vec![Value::Integer(key), Value::Text(format!("Peter-{key}"))]
}

#[test]
fn primary_key_lookup_range_and_splits_survive_reopen() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.begin().unwrap();
    db.create_table_with_primary_key(schema(), "id").unwrap();
    for i in (0..800).rev() {
        db.insert("users", &row(i)).unwrap();
    }
    db.check().unwrap();
    db.commit().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert!(db.tables().next().unwrap().primary_key.is_some());
    for i in 0..800 {
        assert_eq!(db.get_by_key("users", i).unwrap(), Some(row(i)));
    }
    assert!(db.get_by_key("users", -1).unwrap().is_none());
    assert_eq!(
        db.range_by_key("users", Bound::Included(100), Bound::Excluded(110))
            .unwrap(),
        (100..110).map(|i| (i, row(i))).collect::<Vec<_>>()
    );
    db.check().unwrap();
}

#[test]
fn duplicate_keys_fail_without_changing_heap_or_index() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table_with_primary_key(schema(), "id").unwrap();
    let one = db.insert("users", &row(1)).unwrap();
    db.insert("users", &row(2)).unwrap();
    assert!(db.insert("users", &row(1)).is_err());
    assert!(db.update("users", one, &row(2)).is_err());
    assert_eq!(db.scan("users").unwrap().len(), 2);
    assert_eq!(db.get_by_key("users", 1).unwrap(), Some(row(1)));
    assert_eq!(db.get_by_key("users", 2).unwrap(), Some(row(2)));
    db.check().unwrap();
}

#[test]
fn primary_key_updates_deletes_and_rollback_stay_consistent() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table_with_primary_key(schema(), "id").unwrap();
    let id = db.insert("users", &row(1)).unwrap();
    db.begin().unwrap();
    db.update("users", id, &row(10)).unwrap();
    assert!(db.get_by_key("users", 1).unwrap().is_none());
    assert_eq!(db.get_by_key("users", 10).unwrap(), Some(row(10)));
    db.check().unwrap();
    db.rollback().unwrap();
    assert_eq!(db.get_by_key("users", 1).unwrap(), Some(row(1)));
    assert!(db.get_by_key("users", 10).unwrap().is_none());
    db.update("users", id, &row(10)).unwrap();
    db.begin().unwrap();
    db.delete("users", id).unwrap();
    assert!(db.get_by_key("users", 10).unwrap().is_none());
    db.check().unwrap();
    db.rollback().unwrap();
    assert_eq!(db.get_by_key("users", 10).unwrap(), Some(row(10)));
    db.delete("users", id).unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert!(db.get_by_key("users", 10).unwrap().is_none());
    db.check().unwrap();
}

#[test]
fn primary_key_requires_existing_nonnullable_integer_column() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    assert!(
        db.create_table_with_primary_key(schema(), "missing")
            .is_err()
    );
    assert!(db.create_table_with_primary_key(schema(), "name").is_err());
    let mut nullable = schema();
    nullable.columns[0].nullable = true;
    assert!(db.create_table_with_primary_key(nullable, "id").is_err());
    assert_eq!(db.info().page_count, 2);
    assert_eq!(db.tables().count(), 0);
}
