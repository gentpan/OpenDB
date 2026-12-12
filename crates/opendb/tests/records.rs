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

#[test]
fn repeated_overflow_updates_and_deletes_reclaim_pages() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.execute(
        "CREATE TABLE settings(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
        &[],
    )
    .unwrap();

    let payload = |step: usize| -> String { format!("{step:04}:{}", "z".repeat(16 * 1024)) };

    // Initial large overflow row (~16 KiB -> 5 overflow pages).
    db.execute(
        "INSERT INTO settings(key, value) VALUES(?, ?)",
        &[Value::Text("cnip_stats".into()), Value::Text(payload(0))],
    )
    .unwrap();
    db.checkpoint().unwrap();
    let pages_initial = db.info().page_count;

    // 200 autocommit ON CONFLICT DO UPDATE updates must reuse freed overflow pages.
    for i in 1..=200usize {
        db.execute(
            "INSERT INTO settings(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            &[Value::Text("cnip_stats".into()), Value::Text(payload(i))],
        )
        .unwrap();
    }
    assert_eq!(
        db.execute("SELECT value FROM settings WHERE key='cnip_stats'", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Text(payload(200))]]
    );
    let pages_after_upsert = db.info().page_count;
    assert!(
        pages_after_upsert <= pages_initial + 32,
        "overflow upsert leaked pages: initial={pages_initial}, after={pages_after_upsert}"
    );

    // Explicit transaction UPDATE + DELETE + re-INSERT cycles must also reclaim overflow chains.
    for i in 201..=230usize {
        db.begin().unwrap();
        db.execute(
            "UPDATE settings SET value=? WHERE key='cnip_stats'",
            &[Value::Text(payload(i))],
        )
        .unwrap();
        db.execute("DELETE FROM settings WHERE key='cnip_stats'", &[])
            .unwrap();
        db.execute(
            "INSERT INTO settings(key, value) VALUES(?, ?)",
            &[
                Value::Text("cnip_stats".into()),
                Value::Text(payload(i + 1000)),
            ],
        )
        .unwrap();
        db.commit().unwrap();
    }
    assert_eq!(
        db.execute("SELECT value FROM settings WHERE key='cnip_stats'", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Text(payload(1230))]]
    );
    let pages_after_tx = db.info().page_count;
    assert!(
        pages_after_tx <= pages_initial + 32,
        "overflow tx update/delete leaked pages: initial={pages_initial}, after={pages_after_tx}"
    );

    db.check().unwrap();
    db.checkpoint().unwrap();
    drop(db);

    let mut reopened = Database::open(&f.0).unwrap();
    assert_eq!(
        reopened
            .execute("SELECT value FROM settings WHERE key='cnip_stats'", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Text(payload(1230))]]
    );
    reopened.check().unwrap();
}

#[test]
fn storage_stats_and_multi_index_check_cover_heap_overflow_and_indexes() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.execute(
        "CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            code TEXT NOT NULL,
            tag TEXT,
            body TEXT NOT NULL,
            ts INTEGER NOT NULL
        )",
        &[],
    )
    .unwrap();
    db.execute("CREATE UNIQUE INDEX idx_items_code ON items(code)", &[])
        .unwrap();
    db.execute("CREATE UNIQUE INDEX idx_items_tag ON items(tag)", &[])
        .unwrap();
    db.execute("CREATE INDEX idx_items_ts ON items(tag, ts)", &[])
        .unwrap();

    for i in 0..80i64 {
        let big = format!("{i:04}-{}", "z".repeat(6000));
        let tag = if i % 4 == 0 {
            Value::Null
        } else {
            Value::Text(format!("tag-{}", i))
        };
        db.execute(
            "INSERT INTO items(id, code, tag, body, ts) VALUES(?, ?, ?, ?, ?)",
            &[
                Value::Integer(i + 1),
                Value::Text(format!("code-{}", i)),
                tag,
                Value::Text(big),
                Value::Integer(1_700_000_000 + i),
            ],
        )
        .unwrap();
    }

    // Multiple NULLs in a UNIQUE index are permitted and must pass deep check.
    db.check().unwrap();
    // Active WAL must expose wal_bytes and valid storage_stats even before checkpoint.
    let stats_wal = db.storage_stats().unwrap();
    assert!(stats_wal.wal_bytes > 0);
    let items = stats_wal
        .tables
        .iter()
        .find(|t| t.name == "items")
        .expect("items table stats");
    assert!(items.heap_pages > 0);
    assert!(items.overflow_pages >= 80);
    assert!(items.pk_pages > 0);
    assert!(items.secondary_index_pages >= 6);

    db.execute("DELETE FROM items WHERE id <= 20", &[]).unwrap();
    db.check().unwrap();
    let after_del = db.storage_stats().unwrap();
    assert!(after_del.freelist_pages >= 20);

    let summary_rows = db
        .execute(
            "SELECT page_size, page_count, total_bytes, wal_bytes, freelist_pages, freelist_bytes FROM opendb_storage_stats()",
            &[],
        )
        .unwrap()
        .rows;
    assert_eq!(summary_rows.len(), 1);
    assert_eq!(
        summary_rows[0],
        vec![
            Value::Integer(after_del.page_size as i64),
            Value::Integer(after_del.page_count as i64),
            Value::Integer((after_del.page_count * after_del.page_size as u64) as i64),
            Value::Integer(after_del.wal_bytes as i64),
            Value::Integer(after_del.freelist_pages as i64),
            Value::Integer((after_del.freelist_pages * after_del.page_size as u64) as i64),
        ]
    );

    let tbl_rows = db
        .execute(
            "SELECT name, total_pages, heap_pages, overflow_pages, pk_pages, analytics_pages, secondary_index_pages FROM opendb_table_stats() WHERE name = 'items'",
            &[],
        )
        .unwrap()
        .rows;
    let items_after = after_del
        .tables
        .iter()
        .find(|t| t.name == "items")
        .expect("items table stats after delete");
    let items_total = items_after.heap_pages
        + items_after.overflow_pages
        + items_after.pk_pages
        + items_after.analytics_pages
        + items_after.secondary_index_pages;
    assert_eq!(
        tbl_rows,
        vec![vec![
            Value::Text("items".into()),
            Value::Integer(items_total as i64),
            Value::Integer(items_after.heap_pages as i64),
            Value::Integer(items_after.overflow_pages as i64),
            Value::Integer(items_after.pk_pages as i64),
            Value::Integer(items_after.analytics_pages as i64),
            Value::Integer(items_after.secondary_index_pages as i64),
        ]]
    );
}
