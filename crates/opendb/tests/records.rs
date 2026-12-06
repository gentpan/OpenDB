use opendb::{Column, DataType, Database, Error, Schema, Value};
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
            "opendb-records-{}-{}.odb",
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
fn schema(name: &str) -> Schema {
    Schema {
        name: name.into(),
        columns: vec![
            Column {
                name: "id".into(),
                data_type: DataType::Integer,
                nullable: false,
            },
            Column {
                name: "country".into(),
                data_type: DataType::Text,
                nullable: true,
            },
        ],
    }
}

#[test]
fn catalog_and_multi_page_heap_survive_reopen() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table(schema("visitors")).unwrap();
    db.create_table(schema("events")).unwrap();
    let mut expected = Vec::new();
    for i in 0..500 {
        let values = vec![
            Value::Integer(i),
            Value::Text(format!("US-{i}-{}", "x".repeat(64))),
        ];
        let id = db.insert("visitors", &values).unwrap();
        expected.push((id, values));
    }
    db.sync().unwrap();
    drop(db);
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(db.tables().count(), 2);
    assert_eq!(db.scan("visitors").unwrap(), expected);
    assert!(db.scan("events").unwrap().is_empty());
    assert!(db.check().unwrap() > 4);
}

#[test]
fn deletes_reuse_capacity_without_aliasing_old_ids() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table(schema("users")).unwrap();
    let first = db
        .insert("users", &[Value::Integer(1), Value::Text("Peter".into())])
        .unwrap();
    assert!(db.delete("users", first).unwrap());
    assert!(!db.delete("users", first).unwrap());
    let count = db.info().page_count;
    let second = db
        .insert("users", &[Value::Integer(2), Value::Text("OpenDB".into())])
        .unwrap();
    assert_eq!(first.page, second.page);
    assert_eq!(first.slot, second.slot);
    assert_ne!(first.generation, second.generation);
    assert_eq!(count, db.info().page_count);
    assert!(db.get("users", first).unwrap().is_none());
    assert!(
        db.update("users", first, &[Value::Integer(9), Value::Null])
            .is_err()
    );
    db.update("users", second, &[Value::Integer(3), Value::Null])
        .unwrap();
    db.sync().unwrap();
    drop(db);
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(
        db.get("users", second).unwrap().unwrap(),
        vec![Value::Integer(3), Value::Null]
    );
}

#[test]
fn validation_errors_do_not_allocate_or_change_rows() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table(schema("users")).unwrap();
    let count = db.info().page_count;
    assert!(db.create_table(schema("users")).is_err());
    assert!(
        db.create_table(Schema {
            name: "".into(),
            columns: vec![]
        })
        .is_err()
    );
    let mut duplicate = schema("bad");
    duplicate.columns[1].name = "id".into();
    assert!(db.create_table(duplicate).is_err());
    assert!(db.insert("users", &[Value::Null, Value::Null]).is_err());
    assert!(
        db.insert("users", &[Value::Integer(1), Value::Boolean(true)])
            .is_err()
    );
    assert!(db.insert("users", &[Value::Integer(1)]).is_err());
    assert!(
        db.insert(
            "users",
            &[
                Value::Integer(1),
                Value::Text("x".repeat(opendb_row::MAX_LOGICAL_RECORD + 1))
            ]
        )
        .is_err()
    );
    assert_eq!(db.info().page_count, count);
    assert!(db.scan("users").unwrap().is_empty());
}

#[test]
fn record_ids_cannot_cross_tables() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table(schema("one")).unwrap();
    db.create_table(schema("two")).unwrap();
    let id = db.insert("one", &[Value::Integer(1), Value::Null]).unwrap();
    assert!(matches!(db.get("two", id), Err(Error::Corrupt(_))));
    assert!(db.delete("two", id).is_err());
}

#[test]
fn integrity_check_detects_heap_cycles() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    let table = db.create_table(schema("users")).unwrap();
    let mut page = db.read_page(table.heap_root).unwrap();
    page.payload[12..20].copy_from_slice(&table.heap_root.to_le_bytes());
    db.write_page(&page).unwrap();
    assert!(matches!(db.check(), Err(Error::Corrupt(_))));
}

#[test]
fn typed_values_preserve_binary_unicode_and_float_bits() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    let types = [
        DataType::Boolean,
        DataType::Float,
        DataType::Text,
        DataType::Blob,
    ];
    db.create_table(Schema {
        name: "数据".into(),
        columns: types
            .iter()
            .enumerate()
            .map(|(i, t)| Column {
                name: format!("c{i}"),
                data_type: *t,
                nullable: false,
            })
            .collect(),
    })
    .unwrap();
    let values = vec![
        Value::Boolean(false),
        Value::Float(-0.0),
        Value::Text("网鱼\0Peter".into()),
        Value::Blob(vec![0, 255, 0]),
    ];
    let id = db.insert("数据", &values).unwrap();
    db.sync().unwrap();
    drop(db);
    let mut db = Database::open(&f.0).unwrap();
    let row = db.get("数据", id).unwrap().unwrap();
    assert_eq!(row, values);
    if let Value::Float(v) = row[1] {
        assert_eq!(v.to_bits(), (-0.0f64).to_bits());
    } else {
        panic!("float expected");
    }
}
