use opendb::{CancellationToken, Database, Error, Value};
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
            "opendb-check-{}-{}.odb",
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

#[test]
fn cancellation_preserves_the_transaction_and_checks_its_current_view() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.execute("CREATE TABLE users(id BIGINT PRIMARY KEY, label TEXT)", &[])
        .unwrap();
    db.begin().unwrap();
    for id in 0..1200 {
        db.execute(
            "INSERT INTO users VALUES(?,?)",
            &[Value::Integer(id), Value::Text(format!("user-{id}"))],
        )
        .unwrap();
    }
    db.refresh_column_snapshot("users").unwrap();
    assert!(
        db.check_with_cancellation(&CancellationToken::new())
            .unwrap()
            > 2
    );
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(matches!(
        db.check_with_cancellation(&cancelled),
        Err(Error::Cancelled)
    ));
    assert!(db.in_transaction());
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM users", &[]).unwrap().rows,
        vec![vec![Value::Integer(1200)]]
    );
    db.commit().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    db.check_with_cancellation(&CancellationToken::new())
        .unwrap();
    db.begin().unwrap();
    db.execute("DELETE FROM users WHERE id>=500", &[]).unwrap();
    db.check().unwrap();
    db.rollback().unwrap();
    db.check().unwrap();
}

#[test]
fn streaming_bijection_rejects_missing_extra_wrong_and_duplicate_heap_keys() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.execute("CREATE TABLE users(id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    db.execute("INSERT INTO users VALUES(1),(2)", &[]).unwrap();
    let table = db.tables().next().unwrap().clone();
    let anchor = db
        .read_page(table.primary_key.as_ref().unwrap().anchor)
        .unwrap();
    let root = u64::from_le_bytes(anchor.payload[4..12].try_into().unwrap());
    let original = db.read_page(root).unwrap();
    assert_eq!(&original.payload[..4], b"BTL1");
    for case in 0..3 {
        db.begin().unwrap();
        let mut leaf = original.clone();
        match case {
            0 => {
                // Structurally valid tree with a missing key.
                leaf.payload[20..22].copy_from_slice(&1u16.to_le_bytes());
                leaf.payload.truncate(32 + 24);
            }
            1 => {
                // Extra entry, but all original heap -> index lookups still match.
                leaf.payload[20..22].copy_from_slice(&3u16.to_le_bytes());
                leaf.payload.extend_from_slice(&3i64.to_le_bytes());
                leaf.payload.extend_from_slice(&original.payload[40..56]);
            }
            _ => {
                // Existing key points to the other heap record.
                leaf.payload[40..56].copy_from_slice(&original.payload[64..80]);
            }
        }
        db.write_page(&leaf).unwrap();
        assert!(matches!(db.check(), Err(Error::Corrupt(_))), "case {case}");
        db.rollback().unwrap();
        db.check().unwrap();
    }
    db.begin().unwrap();
    let records = db.scan("users").unwrap();
    let (id, _) = records[1];
    let page = db.read_page(id.page).unwrap();
    let mut heap = opendb_row::SlottedPage::decode(&page, table.id).unwrap();
    heap.update(
        id.slot,
        id.generation,
        &opendb_common::encode_record(&[Value::Integer(1)]).unwrap(),
    )
    .unwrap();
    db.write_page(&heap.encode(id.page).unwrap()).unwrap();
    assert!(matches!(db.check(), Err(Error::Corrupt(_))));
    db.rollback().unwrap();
    db.check().unwrap();
}

#[test]
fn persisted_cursor_valid_crc_corruption_and_missing_feature_are_rejected() {
    for damage in ["reserved", "outside", "owner", "unreachable", "feature"] {
        let f = Fixture::new();
        let mut db = Database::create(&f.0).unwrap();
        db.execute("CREATE TABLE items(id INTEGER PRIMARY KEY)", &[])
            .unwrap();
        let table = db.tables().next().unwrap().clone();
        let orphan = db.allocate_page().unwrap();
        db.write_page(
            &opendb_row::SlottedPage::new(table.id)
                .encode(orphan)
                .unwrap(),
        )
        .unwrap();
        db.execute("INSERT INTO items VALUES(1)", &[]).unwrap();
        let root = db.info().catalog_root;
        let page_count = db.info().page_count;
        db.close().unwrap();
        let mut bytes = fs::read(&f.0).unwrap();
        if damage == "feature" {
            for offset in [0, 4096] {
                let page = &mut bytes[offset..offset + 4096];
                let flags = u64::from_le_bytes(page[32..40].try_into().unwrap());
                page[32..40].copy_from_slice(&(flags & !512).to_le_bytes());
                page[4092..].fill(0);
                let crc = opendb_common::crc32c(page);
                page[4092..].copy_from_slice(&crc.to_le_bytes());
            }
        } else {
            let offset = root as usize * 4096;
            let page = &mut bytes[offset..offset + 4096];
            assert_eq!(&page[32..36], b"CAT6");
            let hint = match damage {
                "reserved" => 1,
                "outside" => page_count,
                "owner" => root,
                "unreachable" => orphan,
                _ => unreachable!(),
            };
            page[32 + 29..32 + 37].copy_from_slice(&hint.to_le_bytes());
            page[28..32].fill(0);
            let crc = opendb_common::crc32c(page);
            page[28..32].copy_from_slice(&crc.to_le_bytes());
        }
        fs::write(&f.0, bytes).unwrap();
        match Database::open(&f.0) {
            Ok(mut db) => {
                assert_eq!(damage, "unreachable");
                assert!(matches!(db.check(), Err(Error::Corrupt(_))));
            }
            Err(_) => assert_ne!(damage, "unreachable"),
        }
    }
}
