use opendb::{AccessPath, Column, DataType, Database, Query, QueryOptions, Schema, Value};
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
            "opendb-column-{}-{}.odb",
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
        name: "visitors".into(),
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
            Column {
                name: "payload".into(),
                data_type: DataType::Blob,
                nullable: false,
            },
        ],
    }
}

#[test]
fn multi_page_segment_is_atomic_persistent_and_immutable() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.begin().unwrap();
    db.create_table(schema()).unwrap();
    let rows: Vec<_> = (0..1024)
        .map(|i| {
            vec![
                Value::Integer(i),
                if i % 7 == 0 {
                    Value::Null
                } else {
                    Value::Text("US".into())
                },
                Value::Blob(vec![i as u8; 32]),
            ]
        })
        .collect();
    let segment = db.write_column_segment("visitors", &rows).unwrap();
    assert_eq!(
        db.read_column_segment("visitors", segment)
            .unwrap()
            .row_count(),
        1024
    );
    assert_eq!(db.info().page_count, 2);
    db.commit().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    let batch = db.read_column_segment("visitors", segment).unwrap();
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(&batch.row(i).unwrap(), row);
    }
    // Detached column segments do not silently become live heap rows.
    assert!(db.scan("visitors").unwrap().is_empty());
}

#[test]
fn rolled_back_segment_allocates_nothing_and_bad_rows_fail_cleanly() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table(schema()).unwrap();
    let count = db.info().page_count;
    db.begin().unwrap();
    db.write_column_segment(
        "visitors",
        &[vec![Value::Integer(1), Value::Null, Value::Blob(vec![])]],
    )
    .unwrap();
    assert!(
        db.write_column_segment("visitors", &[vec![Value::Null, Value::Null, Value::Null]])
            .is_err()
    );
    db.rollback().unwrap();
    assert_eq!(db.info().page_count, count);
}

#[test]
fn rejects_corrupt_chunk_ownership() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table(schema()).unwrap();
    let segment = db
        .write_column_segment(
            "visitors",
            &[vec![Value::Integer(1), Value::Null, Value::Blob(vec![])]],
        )
        .unwrap();
    let manifest = db.read_page(segment.anchor).unwrap();
    let id = u64::from_le_bytes(manifest.payload[28..36].try_into().unwrap());
    let mut page = db.read_page(id).unwrap();
    page.payload[4..12].copy_from_slice(&0u64.to_le_bytes());
    db.write_page(&page).unwrap();
    assert!(db.read_column_segment("visitors", segment).is_err());
    assert!(db.check().is_err());
}

fn compressible_rows(count: i64) -> Vec<Vec<Value>> {
    (0..count)
        .map(|id| {
            vec![
                Value::Integer(id),
                Value::Text("US".into()),
                Value::Blob(vec![42; 256]),
            ]
        })
        .collect()
}

#[test]
fn compressed_segment_rollback_does_not_publish_pages_or_required_feature() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table(schema()).unwrap();
    let before = db.info();
    let original = fs::read(&f.0).unwrap();
    let rows = compressible_rows(1024);
    db.begin().unwrap();
    let abandoned = db.write_column_segment("visitors", &rows).unwrap();
    assert_eq!(
        &db.read_page(abandoned.anchor).unwrap().payload[..4],
        b"CMD2"
    );
    assert_eq!(
        db.read_column_segment("visitors", abandoned)
            .unwrap()
            .row(1023)
            .unwrap(),
        rows[1023]
    );
    assert_eq!(db.info().page_count, before.page_count);
    assert_eq!(db.info().feature_flags & 4, 0);
    db.rollback().unwrap();
    assert_eq!(db.info().page_count, before.page_count);
    assert_eq!(db.info().feature_flags, before.feature_flags);
    assert_eq!(fs::read(&f.0).unwrap(), original);
    assert!(db.read_column_segment("visitors", abandoned).is_err());
    db.close().unwrap();

    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(db.info().page_count, before.page_count);
    assert_eq!(db.info().feature_flags & 4, 0);
    assert!(db.read_column_segment("visitors", abandoned).is_err());
    db.begin().unwrap();
    let committed = db.write_column_segment("visitors", &rows).unwrap();
    db.commit().unwrap();
    assert_eq!(db.info().feature_flags & 4, 4);
    assert_eq!(
        &db.read_page(committed.anchor).unwrap().payload[..4],
        b"CMD2"
    );
    db.close().unwrap();

    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(db.info().feature_flags & 4, 4);
    let batch = db.read_column_segment("visitors", committed).unwrap();
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(&batch.row(index).unwrap(), row);
    }
    let plain = db.write_column_segment("visitors", &rows[..1]).unwrap();
    assert_eq!(&db.read_page(plain.anchor).unwrap().payload[..4], b"CMD1");
    assert_eq!(db.info().feature_flags & 4, 4);
    db.check().unwrap();
}

#[test]
fn compressed_published_snapshot_is_atomic_and_survives_backup_reopen() {
    let f = Fixture::new();
    let copy = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.begin().unwrap();
    db.create_table(schema()).unwrap();
    let rows = compressible_rows(1100);
    for row in &rows {
        db.insert("visitors", row).unwrap();
    }
    db.commit().unwrap();
    let before = db.info();
    assert_eq!(before.feature_flags & 4, 0);
    db.begin().unwrap();
    let staged = db.refresh_column_snapshot("visitors").unwrap();
    let page = db.read_page(staged.root).unwrap();
    let first = u64::from_le_bytes(page.payload[48..56].try_into().unwrap());
    assert_eq!(&db.read_page(first).unwrap().payload[..4], b"CMD2");
    assert_eq!(db.info().feature_flags, before.feature_flags);
    let query = Query::new("visitors");
    assert!(matches!(
        db.query(&query, &[], QueryOptions::default())
            .unwrap()
            .access_path,
        AccessPath::ColumnSnapshot { .. }
    ));
    db.rollback().unwrap();
    assert_eq!(db.info().page_count, before.page_count);
    assert_eq!(db.info().feature_flags, before.feature_flags);
    assert!(db.tables().next().unwrap().column_snapshot.is_none());
    assert_eq!(
        db.query(&query, &[], QueryOptions::default())
            .unwrap()
            .access_path,
        AccessPath::HeapScan
    );

    let published = db.refresh_column_snapshot("visitors").unwrap();
    assert_eq!(db.info().feature_flags & 7, 7);
    assert_eq!(
        db.query(&query, &[], QueryOptions::default()).unwrap().rows,
        rows
    );
    db.check().unwrap();
    db.backup(&copy.0).unwrap();
    // Backup preserves both compressed payload bytes and their required feature
    // metadata, instead of re-encoding segments or dropping capability bits.
    assert_eq!(fs::read(&f.0).unwrap(), fs::read(&copy.0).unwrap());
    db.close().unwrap();
    for path in [&f.0, &copy.0] {
        let mut reopened = Database::open(path).unwrap();
        assert_eq!(reopened.info().feature_flags & 7, 7);
        let result = reopened
            .query(&query, &[], QueryOptions::default())
            .unwrap();
        assert_eq!(
            result.access_path,
            AccessPath::ColumnSnapshot {
                root: published.root,
                revision: published.revision
            }
        );
        assert_eq!(result.rows, rows);
        reopened.check().unwrap();
        reopened.close().unwrap();
    }
}

#[test]
fn compressed_published_snapshot_and_feature_recover_from_committed_wal() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.begin().unwrap();
    db.create_table(schema()).unwrap();
    let rows = compressible_rows(1100);
    for row in &rows {
        db.insert("visitors", row).unwrap();
    }
    db.commit().unwrap();
    let base_info = db.info();
    // This fixture explicitly constructs a legacy WAL01 frame from physical
    // images. New commits may remain in WAL02 until checkpoint.
    db.checkpoint().unwrap();
    let base = fs::read(&f.0).unwrap();
    let published = db.refresh_column_snapshot("visitors").unwrap();
    let target_info = db.info();
    db.checkpoint().unwrap();
    let target = fs::read(&f.0).unwrap();
    assert_eq!(base_info.feature_flags & 4, 0);
    assert_eq!(target_info.feature_flags & 7, 7);
    drop(db);

    // Replay a full committed frame before any of its main-file writes. The
    // fixture uses actual committed header/page images, not synthetic CMD2 data.
    let mut images = Vec::new();
    for id in 2..target_info.page_count {
        let offset = id as usize * opendb::PAGE_SIZE;
        let image = &target[offset..offset + opendb::PAGE_SIZE];
        if id >= base_info.page_count || image != &base[offset..offset + opendb::PAGE_SIZE] {
            images.push((id, image));
        }
    }
    let mut frame = b"ODBWAL01".to_vec();
    frame.extend_from_slice(&1u32.to_le_bytes());
    frame.extend_from_slice(&(opendb::PAGE_SIZE as u32).to_le_bytes());
    frame.extend_from_slice(&target_info.uuid);
    for n in [
        base_info.generation,
        target_info.generation,
        target_info.page_count,
        target_info.catalog_root,
        1,
    ] {
        frame.extend_from_slice(&n.to_le_bytes());
    }
    frame.extend_from_slice(&(images.len() as u32).to_le_bytes());
    frame.extend_from_slice(&0u32.to_le_bytes());
    frame.extend_from_slice(&target[..opendb::PAGE_SIZE]);
    for (id, image) in images {
        frame.extend_from_slice(&id.to_le_bytes());
        frame.extend_from_slice(image);
    }
    frame.extend_from_slice(b"COMMIT01");
    frame.extend_from_slice(&opendb_common::crc32c(&frame).to_le_bytes());
    fs::write(&f.0, &base).unwrap();
    let wal = format!("{}-wal", f.0.display());
    fs::write(&wal, frame).unwrap();
    for _ in 0..2 {
        let mut recovered = Database::open(&f.0).unwrap();
        assert_eq!(recovered.info().feature_flags & 7, 7);
        assert_eq!(recovered.info().generation, target_info.generation);
        assert_eq!(recovered.info().page_count, target_info.page_count);
        let result = recovered
            .query(&Query::new("visitors"), &[], QueryOptions::default())
            .unwrap();
        assert_eq!(
            result.access_path,
            AccessPath::ColumnSnapshot {
                root: published.root,
                revision: published.revision
            }
        );
        assert_eq!(result.rows, rows);
        recovered.check().unwrap();
        assert_eq!(fs::metadata(&wal).unwrap().len(), 0);
    }
}
