use opendb::{Column, DataType, Database, Schema, Value};
use std::{
    fs,
    path::PathBuf,
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "opendb-txn-{}-{}.odb",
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
        columns: vec![Column {
            name: "id".into(),
            data_type: DataType::Integer,
            nullable: false,
        }],
    }
}

#[test]
fn ddl_and_many_records_commit_together() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.begin().unwrap();
    db.create_table(schema("events")).unwrap();
    for id in 0..1000 {
        db.insert("events", &[Value::Integer(id)]).unwrap();
    }
    assert_eq!(db.scan("events").unwrap().len(), 1000);
    assert_eq!(db.info().page_count, 2); // No-steal: no new main-file pages before commit.
    assert_eq!(fs::metadata(&f.0).unwrap().len(), 8192);
    db.commit().unwrap();
    db.close().unwrap();
    assert!(!PathBuf::from(format!("{}-wal", f.0.display())).exists());
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(db.scan("events").unwrap().len(), 1000);
    db.check().unwrap();
}

#[test]
fn rollback_discards_ddl_and_page_allocations() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    let before = fs::read(&f.0).unwrap();
    db.begin().unwrap();
    db.create_table(schema("temporary")).unwrap();
    db.insert("temporary", &[Value::Integer(1)]).unwrap();
    db.rollback().unwrap();
    assert_eq!(db.tables().count(), 0);
    assert_eq!(fs::read(&f.0).unwrap(), before);
    assert!(db.scan("temporary").is_err());
}

#[test]
fn update_delete_and_insert_rollback_restores_original_rows() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table(schema("events")).unwrap();
    let one = db.insert("events", &[Value::Integer(1)]).unwrap();
    let two = db.insert("events", &[Value::Integer(2)]).unwrap();
    let before = db.scan("events").unwrap();
    db.begin().unwrap();
    db.update("events", one, &[Value::Integer(10)]).unwrap();
    db.delete("events", two).unwrap();
    db.insert("events", &[Value::Integer(3)]).unwrap();
    assert_eq!(
        db.get("events", one).unwrap().unwrap(),
        vec![Value::Integer(10)]
    );
    assert!(db.get("events", two).unwrap().is_none());
    db.rollback().unwrap();
    assert_eq!(db.scan("events").unwrap(), before);
}

#[test]
fn failed_statement_preserves_prior_transaction_changes() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.begin().unwrap();
    db.create_table(schema("events")).unwrap();
    db.insert("events", &[Value::Integer(1)]).unwrap();
    assert!(db.insert("events", &[Value::Null]).is_err());
    assert!(db.create_table(schema("events")).is_err());
    assert_eq!(db.scan("events").unwrap().len(), 1);
    db.insert("events", &[Value::Integer(2)]).unwrap();
    db.commit().unwrap();
    drop(db);
    assert_eq!(
        Database::open(&f.0).unwrap().scan("events").unwrap().len(),
        2
    );
}

#[test]
fn invalid_transaction_lifecycle_and_sync_are_rejected() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    assert!(db.commit().is_err());
    assert!(db.rollback().is_err());
    db.begin().unwrap();
    assert!(db.begin().is_err());
    assert!(db.sync().is_err());
    assert!(db.checkpoint().is_err());
    db.rollback().unwrap();
    db.begin().unwrap();
    db.commit().unwrap();
}

#[test]
fn drop_never_implicitly_commits() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table(schema("events")).unwrap();
    db.begin().unwrap();
    db.insert("events", &[Value::Integer(1)]).unwrap();
    drop(db);
    assert!(
        Database::open(&f.0)
            .unwrap()
            .scan("events")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn copy_on_write_savepoint_preserves_prior_changes_after_late_update_failure() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table_with_primary_key(
        Schema {
            name: "blobs".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    data_type: DataType::Integer,
                    nullable: false,
                },
                Column {
                    name: "payload".into(),
                    data_type: DataType::Blob,
                    nullable: false,
                },
            ],
        },
        "id",
    )
    .unwrap();
    db.begin().unwrap();
    let id = db
        .insert("blobs", &[Value::Integer(1), Value::Blob(vec![1; 1000])])
        .unwrap();
    db.insert("blobs", &[Value::Integer(2), Value::Blob(vec![2; 2900])])
        .unwrap();
    db.commit().unwrap();
    db.begin().unwrap();
    db.update(
        "blobs",
        id,
        &[Value::Integer(10), Value::Blob(vec![3; 1000])],
    )
    .unwrap();
    let revision = db.tables().next().unwrap().revision;
    // The index key is changed before Heap discovers insufficient growth space.
    assert!(
        db.update(
            "blobs",
            id,
            &[Value::Integer(3), Value::Blob(vec![4; 2000])]
        )
        .is_err()
    );
    assert!(db.get_by_key("blobs", 1).unwrap().is_none());
    assert!(db.get_by_key("blobs", 3).unwrap().is_none());
    assert_eq!(
        db.get_by_key("blobs", 10).unwrap(),
        Some(vec![Value::Integer(10), Value::Blob(vec![3; 1000])])
    );
    assert_eq!(db.tables().next().unwrap().revision, revision);
    db.check().unwrap();
    db.commit().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(
        db.get_by_key("blobs", 10).unwrap(),
        Some(vec![Value::Integer(10), Value::Blob(vec![3; 1000])])
    );
    db.check().unwrap();
}

#[test]
fn append_hint_from_rolled_back_page_never_leaks_to_next_transaction() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table_with_primary_key(
        Schema {
            name: "blobs".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    data_type: DataType::Integer,
                    nullable: false,
                },
                Column {
                    name: "payload".into(),
                    data_type: DataType::Blob,
                    nullable: false,
                },
            ],
        },
        "id",
    )
    .unwrap();
    db.insert("blobs", &[Value::Integer(1), Value::Blob(vec![1; 3500])])
        .unwrap();
    let count = db.info().page_count;
    db.begin().unwrap();
    let aborted = db
        .insert("blobs", &[Value::Integer(2), Value::Blob(vec![2; 3500])])
        .unwrap();
    assert!(aborted.page >= count);
    db.rollback().unwrap();
    db.insert("blobs", &[Value::Integer(3), Value::Blob(vec![3; 3500])])
        .unwrap();
    assert!(db.get_by_key("blobs", 2).unwrap().is_none());
    assert_eq!(db.scan("blobs").unwrap().len(), 2);
    db.check().unwrap();
}

#[test]
fn deleting_an_early_page_invalidates_the_tail_hint_and_reuses_its_slot() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table_with_primary_key(
        Schema {
            name: "blobs".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    data_type: DataType::Integer,
                    nullable: false,
                },
                Column {
                    name: "payload".into(),
                    data_type: DataType::Blob,
                    nullable: false,
                },
            ],
        },
        "id",
    )
    .unwrap();
    db.begin().unwrap();
    let mut ids = Vec::new();
    for id in 0..6 {
        ids.push(
            db.insert(
                "blobs",
                &[Value::Integer(id), Value::Blob(vec![id as u8; 1500])],
            )
            .unwrap(),
        );
    }
    db.commit().unwrap();
    assert_ne!(ids[0].page, ids[5].page);
    let count = db.info().page_count;
    db.delete("blobs", ids[0]).unwrap();
    let replacement = db
        .insert("blobs", &[Value::Integer(7), Value::Blob(vec![7; 1500])])
        .unwrap();
    assert_eq!(replacement.page, ids[0].page);
    assert_eq!(replacement.slot, ids[0].slot);
    assert_ne!(replacement.generation, ids[0].generation);
    assert_eq!(db.info().page_count, count);
    db.check().unwrap();
}

#[test]
fn process_exit_preserves_committed_batch_and_discards_uncommitted_batch() {
    for mode in ["commit", "discard"] {
        let f = Fixture::new();
        let mut db = Database::create(&f.0).unwrap();
        db.create_table(schema("events")).unwrap();
        drop(db);
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "child_exit"])
            .env("OPENDB_TEST_PATH", &f.0)
            .env("OPENDB_TEST_MODE", mode)
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
        let mut db = Database::open(&f.0).unwrap();
        assert_eq!(
            db.scan("events").unwrap().len(),
            if mode == "commit" { 100 } else { 0 }
        );
    }
}

#[test]
fn shrinking_update_still_reuses_earlier_capacity_after_same_size_update() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table_with_primary_key(
        Schema {
            name: "blobs".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    data_type: DataType::Integer,
                    nullable: false,
                },
                Column {
                    name: "data".into(),
                    data_type: DataType::Blob,
                    nullable: false,
                },
            ],
        },
        "id",
    )
    .unwrap();
    let rows = (0..3)
        .map(|id| vec![Value::Integer(id), Value::Blob(vec![id as u8; 3000])])
        .collect::<Vec<_>>();
    let ids = db.insert_batch("blobs", &rows).unwrap();
    db.update(
        "blobs",
        ids[0],
        &[Value::Integer(0), Value::Blob(vec![9; 3000])],
    )
    .unwrap();
    db.insert("blobs", &[Value::Integer(3), Value::Blob(vec![3; 1500])])
        .unwrap();
    db.update(
        "blobs",
        ids[0],
        &[Value::Integer(0), Value::Blob(vec![8; 10])],
    )
    .unwrap();
    let reused = db
        .insert("blobs", &[Value::Integer(4), Value::Blob(vec![4; 2500])])
        .unwrap();
    assert_eq!(reused.page, ids[0].page);
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(
        db.get_by_key("blobs", 0).unwrap().unwrap()[1],
        Value::Blob(vec![8; 10])
    );
    db.check().unwrap();
}

#[test]
#[ignore = "process-exit helper"]
fn child_exit() {
    let mut db = Database::open(std::env::var_os("OPENDB_TEST_PATH").unwrap()).unwrap();
    db.begin().unwrap();
    for i in 0..100 {
        db.insert("events", &[Value::Integer(i)]).unwrap();
    }
    if std::env::var("OPENDB_TEST_MODE").unwrap() == "commit" {
        db.commit().unwrap();
    }
    std::process::exit(0);
}

#[test]
fn undo_log_statement_rollback_in_tx_preserves_prior_inserts_and_table_append_state() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.execute(
        "CREATE TABLE items(id INTEGER PRIMARY KEY NOT NULL, tag TEXT NOT NULL)",
        &[],
    )
    .unwrap();
    let stmt = db.prepare("INSERT INTO items VALUES (?,?),(?,?)").unwrap();
    db.begin().unwrap();
    db.execute_prepared(
        &stmt,
        &[
            Value::Integer(1),
            Value::Text("ok1".into()),
            Value::Integer(2),
            Value::Text("ok2".into()),
        ],
    )
    .unwrap();
    // Fails on the second row due to duplicate PK 1: must undo row 3 (page/hint/catalog rev) cleanly.
    assert!(
        db.execute_prepared(
            &stmt,
            &[
                Value::Integer(3),
                Value::Text("rolled".into()),
                Value::Integer(1),
                Value::Text("dup".into()),
            ],
        )
        .is_err()
    );
    db.execute_prepared(
        &stmt,
        &[
            Value::Integer(4),
            Value::Text("ok4".into()),
            Value::Integer(5),
            Value::Text("ok5".into()),
        ],
    )
    .unwrap();
    db.commit().unwrap();
    db.check().unwrap();
    let res = db
        .execute("SELECT id, tag FROM items ORDER BY id ASC", &[])
        .unwrap();
    assert_eq!(
        res.rows,
        vec![
            vec![Value::Integer(1), Value::Text("ok1".into())],
            vec![Value::Integer(2), Value::Text("ok2".into())],
            vec![Value::Integer(4), Value::Text("ok4".into())],
            vec![Value::Integer(5), Value::Text("ok5".into())],
        ]
    );
}

#[test]
fn staged_analytics_statement_atomicity_preserves_prior_rows_on_type_null_and_dup_pk() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.execute(
        "CREATE TABLE items(id INTEGER PRIMARY KEY NOT NULL, ts INTEGER NOT NULL, tag TEXT NOT NULL)",
        &[],
    )
    .unwrap();
    db.execute("CREATE INDEX idx_items_ts ON items(ts)", &[])
        .unwrap();
    db.execute("CALL opendb_compact_analytics('items')", &[])
        .unwrap();

    let stmt = db
        .prepare("INSERT INTO items VALUES (?,?,?),(?,?,?)")
        .unwrap();

    // Seed 100 even-numbered PKs (2..=200) and commit.
    db.begin().unwrap();
    for b in 0..50i64 {
        let k1 = (b * 2 + 1) * 2;
        let k2 = (b * 2 + 2) * 2;
        db.execute_prepared(
            &stmt,
            &[
                Value::Integer(k1),
                Value::Integer(k1 * 10),
                Value::Text("init".into()),
                Value::Integer(k2),
                Value::Integer(k2 * 10),
                Value::Text("init".into()),
            ],
        )
        .unwrap();
    }
    db.commit().unwrap();

    db.begin().unwrap();
    // Stage 10 more monotonically increasing PKs (202..=220).
    for b in 50..55i64 {
        let k1 = (b * 2 + 1) * 2;
        let k2 = (b * 2 + 2) * 2;
        db.execute_prepared(
            &stmt,
            &[
                Value::Integer(k1),
                Value::Integer(k1 * 10),
                Value::Text("staged".into()),
                Value::Integer(k2),
                Value::Integer(k2 * 10),
                Value::Text("staged".into()),
            ],
        )
        .unwrap();
    }

    // 1) Statement fails on NULL in NOT NULL column -> earlier staged rows stay intact.
    assert!(
        db.execute_prepared(
            &stmt,
            &[
                Value::Integer(222),
                Value::Integer(2220),
                Value::Text("leak_null".into()),
                Value::Integer(224),
                Value::Integer(2240),
                Value::Null,
            ],
        )
        .is_err()
    );

    // 2) Statement fails on duplicate PK (first row valid, second duplicates PK 100) -> rolls back ONLY this statement.
    assert!(
        db.execute_prepared(
            &stmt,
            &[
                Value::Integer(222),
                Value::Integer(2220),
                Value::Text("leak_dup".into()),
                Value::Integer(100),
                Value::Integer(1000),
                Value::Text("dup".into()),
            ],
        )
        .is_err()
    );

    // 3) Out-of-order valid odd keys (< last_pk) fall back cleanly and succeed.
    db.execute_prepared(
        &stmt,
        &[
            Value::Integer(55),
            Value::Integer(550),
            Value::Text("odd55".into()),
            Value::Integer(222),
            Value::Integer(2220),
            Value::Text("tail222".into()),
        ],
    )
    .unwrap();
    db.commit().unwrap();
    db.check().unwrap();

    let count = db
        .execute("SELECT COUNT(*), MIN(id), MAX(id) FROM items", &[])
        .unwrap();
    assert_eq!(
        count.rows,
        vec![vec![
            Value::Integer(112),
            Value::Integer(2),
            Value::Integer(222)
        ]]
    );
    assert_eq!(
        db.get_by_key("items", 55).unwrap().unwrap()[2],
        Value::Text("odd55".into())
    );
    assert_eq!(
        db.get_by_key("items", 222).unwrap().unwrap()[2],
        Value::Text("tail222".into())
    );
}
