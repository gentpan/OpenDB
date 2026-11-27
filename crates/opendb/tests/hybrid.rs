use opendb::{
    AccessPath, Aggregate, AggregateExpr, Column, DataType, Database, Query, QueryOptions, Schema,
    SelectItem, Value,
};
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
            "opendb-hybrid-{}-{}.odb",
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
fn initialize(f: &Fixture, count: i64) -> Database {
    let mut db = Database::create(&f.0).unwrap();
    db.begin().unwrap();
    db.create_table_with_primary_key(
        Schema {
            name: "events".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    data_type: DataType::Integer,
                    nullable: false,
                },
                Column {
                    name: "metric".into(),
                    data_type: DataType::Integer,
                    nullable: true,
                },
            ],
        },
        "id",
    )
    .unwrap();
    for id in 0..count {
        db.insert(
            "events",
            &[
                Value::Integer(id),
                if id % 7 == 0 {
                    Value::Null
                } else {
                    Value::Integer(id % 13)
                },
            ],
        )
        .unwrap();
    }
    db.commit().unwrap();
    db
}
fn all(db: &mut Database) -> opendb::QueryResult {
    db.query(&Query::new("events"), &[], QueryOptions::default())
        .unwrap()
}

#[test]
fn published_multi_segment_snapshot_is_used_after_reopen() {
    let f = Fixture::new();
    let mut db = initialize(&f, 2100);
    let before = all(&mut db);
    assert_eq!(before.access_path, AccessPath::HeapScan);
    let snapshot = db.refresh_column_snapshot("events").unwrap();
    assert_eq!(db.info().feature_flags & 3, 3);
    let result = all(&mut db);
    assert_eq!(
        result.access_path,
        AccessPath::ColumnSnapshot {
            root: snapshot.root,
            revision: snapshot.revision
        }
    );
    assert_eq!(result.rows, before.rows);
    db.check().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(all(&mut db).rows, before.rows);
    assert!(matches!(
        all(&mut db).access_path,
        AccessPath::ColumnSnapshot { .. }
    ));
    assert_eq!(
        db.aggregate_table("events", vec![], vec![Aggregate::CountStar], None, 65536)
            .unwrap(),
        vec![vec![Value::Integer(2100)]]
    );
    db.check().unwrap();
}

#[test]
fn covered_mutations_and_rollback_preserve_snapshot_selection() {
    let f = Fixture::new();
    let mut db = initialize(&f, 8);
    let snapshot = db.refresh_column_snapshot("events").unwrap();
    let original = all(&mut db).rows;
    assert!(
        db.insert("events", &[Value::Integer(1), Value::Null])
            .is_err()
    );
    assert!(matches!(
        all(&mut db).access_path,
        AccessPath::ColumnSnapshot { .. }
    ));
    db.begin().unwrap();
    db.insert("events", &[Value::Integer(100), Value::Integer(5)])
        .unwrap();
    assert!(matches!(
        all(&mut db).access_path,
        AccessPath::ColumnSnapshot { .. }
    ));
    assert_eq!(all(&mut db).rows.len(), 9);
    db.rollback().unwrap();
    assert_eq!(all(&mut db).rows, original);
    assert_eq!(
        all(&mut db).access_path,
        AccessPath::ColumnSnapshot {
            root: snapshot.root,
            revision: snapshot.revision
        }
    );
    let id = db
        .scan("events")
        .unwrap()
        .into_iter()
        .find(|(_, row)| row[0] == Value::Integer(1))
        .unwrap()
        .0;
    db.update("events", id, &[Value::Integer(1), Value::Integer(999)])
        .unwrap();
    assert!(matches!(
        all(&mut db).access_path,
        AccessPath::ColumnSnapshot { .. }
    ));
    assert_eq!(
        all(&mut db).rows,
        db.scan("events")
            .unwrap()
            .into_iter()
            .map(|(_, row)| row)
            .collect::<Vec<_>>()
    );
    db.refresh_column_snapshot("events").unwrap();
    assert!(matches!(
        all(&mut db).access_path,
        AccessPath::ColumnSnapshot { .. }
    ));
    db.delete("events", id).unwrap();
    assert!(matches!(
        all(&mut db).access_path,
        AccessPath::ColumnSnapshot { .. }
    ));
    assert_eq!(
        all(&mut db).rows,
        db.scan("events")
            .unwrap()
            .into_iter()
            .map(|(_, row)| row)
            .collect::<Vec<_>>()
    );
    let revision = db.tables().next().unwrap().revision;
    assert!(!db.delete("events", id).unwrap());
    assert_eq!(db.tables().next().unwrap().revision, revision);
    db.check().unwrap();
}

#[test]
fn snapshot_publication_and_prior_writes_share_one_atomic_transaction() {
    let f = Fixture::new();
    let mut db = initialize(&f, 2);
    let before = db.info().page_count;
    db.begin().unwrap();
    db.insert("events", &[Value::Integer(10), Value::Null])
        .unwrap();
    db.refresh_column_snapshot("events").unwrap();
    assert!(matches!(
        all(&mut db).access_path,
        AccessPath::ColumnSnapshot { .. }
    ));
    assert_eq!(all(&mut db).rows.len(), 3);
    assert_eq!(db.info().page_count, before);
    db.rollback().unwrap();
    assert_eq!(db.info().page_count, before);
    assert_eq!(all(&mut db).access_path, AccessPath::HeapScan);
    assert_eq!(all(&mut db).rows.len(), 2);
    db.close().unwrap();
    assert!(
        Database::open(&f.0)
            .unwrap()
            .tables()
            .next()
            .unwrap()
            .column_snapshot
            .is_none()
    );
}

#[test]
fn empty_snapshot_keeps_global_aggregate_null_semantics() {
    let f = Fixture::new();
    let mut db = initialize(&f, 0);
    db.refresh_column_snapshot("events").unwrap();
    let mut query = Query::new("events");
    query.select = vec![
        SelectItem::aggregate(AggregateExpr::CountStar, "n"),
        SelectItem::aggregate(AggregateExpr::SumInteger("metric".into()), "sum"),
    ];
    let result = db.query(&query, &[], QueryOptions::default()).unwrap();
    assert!(matches!(
        result.access_path,
        AccessPath::ColumnSnapshot { .. }
    ));
    assert_eq!(result.rows, vec![vec![Value::Integer(0), Value::Null]]);
    db.check().unwrap();
}

#[test]
fn raw_snapshot_write_invalidates_reads_but_integrity_still_reports_corruption() {
    let f = Fixture::new();
    let mut db = initialize(&f, 5);
    let snapshot = db.refresh_column_snapshot("events").unwrap();
    let mut page = db.read_page(snapshot.root).unwrap();
    page.payload[20..28].copy_from_slice(&(snapshot.revision + 1).to_le_bytes());
    db.write_page(&page).unwrap();
    let result = db
        .query(&Query::new("events"), &[], QueryOptions::default())
        .unwrap();
    assert_eq!(result.access_path, AccessPath::HeapScan);
    assert_eq!(result.rows.len(), 5);
    assert!(db.check().is_err());
}

#[test]
fn primary_key_lookup_still_has_priority_over_snapshot_scan() {
    let f = Fixture::new();
    let mut db = initialize(&f, 5);
    db.refresh_column_snapshot("events").unwrap();
    let mut query = Query::new("events");
    query.filter = Some(opendb::Filter::Compare {
        column: "id".into(),
        op: opendb::Compare::Eq,
        value: opendb::Operand::Parameter(0),
    });
    assert_eq!(
        db.query(&query, &[Value::Integer(3)], QueryOptions::default())
            .unwrap()
            .access_path,
        AccessPath::PrimaryKeyLookup(3)
    );
}

#[test]
fn decoded_cache_reuse_disable_and_rollback_page_reuse_preserve_values() {
    let f = Fixture::new();
    let mut db = initialize(&f, 5);
    db.refresh_column_snapshot("events").unwrap();
    let expected = all(&mut db).rows;
    assert_eq!(all(&mut db).rows, expected);
    db.set_column_cache_budget(0);
    assert_eq!(all(&mut db).rows, expected);
    db.set_column_cache_budget(64 * 1024 * 1024);
    db.begin().unwrap();
    db.insert("events", &[Value::Integer(100), Value::Integer(11)])
        .unwrap();
    let first = db.refresh_column_snapshot("events").unwrap();
    assert_eq!(all(&mut db).rows.len(), 6); // Cache uncommitted segment IDs.
    db.rollback().unwrap();
    db.begin().unwrap();
    db.insert("events", &[Value::Integer(200), Value::Integer(22)])
        .unwrap();
    let second = db.refresh_column_snapshot("events").unwrap();
    assert_eq!(first.root, second.root); // Allocations are deliberately reused.
    let result = all(&mut db).rows;
    assert!(result.contains(&vec![Value::Integer(200), Value::Integer(22)]));
    assert!(!result.contains(&vec![Value::Integer(100), Value::Integer(11)]));
    db.commit().unwrap();
    db.check().unwrap();
}
