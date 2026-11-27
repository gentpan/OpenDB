use opendb::{
    AccessPath, CancellationToken, Database, Error, PAGE_SIZE, Query, QueryOptions, Value,
};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "opendb-backup-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
    fn assert_no_temporary(&self) {
        assert!(fs::read_dir(&self.0).unwrap().all(|entry| {
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("opendb-backup-")
        }));
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn initialize(path: &Path, count: i64) -> Database {
    let mut db = Database::create(path).unwrap();
    db.begin().unwrap();
    db.execute(
        "CREATE TABLE events(id BIGINT PRIMARY KEY, metric INTEGER, country TEXT)",
        &[],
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
                Value::Text(if id % 2 == 0 { "US" } else { "CN" }.into()),
            ],
        )
        .unwrap();
    }
    db.commit().unwrap();
    db
}
fn rows(db: &mut Database) -> Vec<Vec<Value>> {
    db.query(&Query::new("events"), &[], QueryOptions::default())
        .unwrap()
        .rows
}

#[test]
fn backup_reopens_indexes_and_multi_segment_snapshots_and_both_files_can_evolve() {
    let f = Fixture::new();
    let mut source = initialize(&f.path("source.odb"), 2100);
    source.refresh_column_snapshot("events").unwrap();
    let expected = rows(&mut source);
    let expected_info = source.info();
    let expected_aggregation = source
        .execute("SELECT country, COUNT(*), SUM(metric), COUNT(DISTINCT metric) FROM events GROUP BY country ORDER BY country", &[])
        .unwrap().rows;
    let destination = f.path("backup.odb");
    source.backup(&destination).unwrap();
    assert!(!f.path("backup.odb-wal").exists());
    assert!(!f.path("source.odb-wal").exists());
    assert_eq!(
        fs::metadata(&destination).unwrap().len(),
        expected_info.page_count * PAGE_SIZE as u64
    );
    let bytes = fs::read(&destination).unwrap();
    assert_eq!(&bytes[..PAGE_SIZE], &bytes[PAGE_SIZE..2 * PAGE_SIZE]);

    let mut backup = Database::open(&destination).unwrap();
    assert_eq!(backup.info().uuid, expected_info.uuid);
    assert_eq!(backup.info().generation, expected_info.generation);
    assert_eq!(rows(&mut backup), expected);
    assert!(matches!(
        backup
            .query(&Query::new("events"), &[], QueryOptions::default())
            .unwrap()
            .access_path,
        AccessPath::ColumnSnapshot { .. }
    ));
    let lookup = backup
        .execute("SELECT * FROM events WHERE id = ?", &[Value::Integer(1250)])
        .unwrap();
    assert_eq!(lookup.access_path, Some(AccessPath::PrimaryKeyLookup(1250)));
    assert_eq!(lookup.rows, vec![expected[1250].clone()]);
    assert_eq!(backup.execute("SELECT country, COUNT(*), SUM(metric), COUNT(DISTINCT metric) FROM events GROUP BY country ORDER BY country", &[]).unwrap().rows, expected_aggregation);
    backup.check().unwrap();

    source
        .insert(
            "events",
            &[
                Value::Integer(3000),
                Value::Integer(10),
                Value::Text("JP".into()),
            ],
        )
        .unwrap();
    assert!(backup.get_by_key("events", 3000).unwrap().is_none());
    backup
        .insert(
            "events",
            &[Value::Integer(4000), Value::Null, Value::Text("DE".into())],
        )
        .unwrap();
    assert!(source.get_by_key("events", 4000).unwrap().is_none());
    source.check().unwrap();
    backup.check().unwrap();
    source.close().unwrap();
    backup.close().unwrap();
    let mut reopened = Database::open(&destination).unwrap();
    assert!(reopened.get_by_key("events", 4000).unwrap().is_some());
    assert!(reopened.get_by_key("events", 3000).unwrap().is_none());
    reopened.close().unwrap();
    f.assert_no_temporary();
}

#[test]
fn transaction_boundary_requires_explicit_rollback_or_commit() {
    let f = Fixture::new();
    let mut source = initialize(&f.path("source.odb"), 1);
    source.begin().unwrap();
    source
        .insert(
            "events",
            &[Value::Integer(2), Value::Null, Value::Text("US".into())],
        )
        .unwrap();
    assert!(matches!(
        source.backup(f.path("uncommitted.odb")),
        Err(Error::Invalid(_))
    ));
    assert!(!f.path("uncommitted.odb").exists());
    assert!(source.in_transaction());
    assert!(source.get_by_key("events", 2).unwrap().is_some());
    source.rollback().unwrap();
    source.backup(f.path("rolled-back.odb")).unwrap();
    let mut old = Database::open(f.path("rolled-back.odb")).unwrap();
    assert_eq!(rows(&mut old).len(), 1);
    assert!(old.get_by_key("events", 2).unwrap().is_none());
    old.close().unwrap();
    source.begin().unwrap();
    source
        .insert(
            "events",
            &[Value::Integer(2), Value::Null, Value::Text("US".into())],
        )
        .unwrap();
    source.commit().unwrap();
    source.backup(f.path("committed.odb")).unwrap();
    let mut committed = Database::open(f.path("committed.odb")).unwrap();
    assert_eq!(rows(&mut committed).len(), 2);
    assert!(committed.get_by_key("events", 2).unwrap().is_some());
    committed.close().unwrap();
    source.close().unwrap();
    f.assert_no_temporary();
}

#[test]
fn existing_target_and_its_wal_are_never_overwritten() {
    let f = Fixture::new();
    let mut source = initialize(&f.path("source.odb"), 1);
    let before = fs::read(f.path("source.odb")).unwrap();
    fs::write(f.path("target.odb"), b"keep existing target").unwrap();
    fs::write(f.path("sidecar.odb-wal"), b"keep existing WAL").unwrap();
    for path in [
        f.path("source.odb"),
        f.path("target.odb"),
        f.path("sidecar.odb"),
        f.0.clone(),
    ] {
        assert!(source.backup(path).is_err());
    }
    assert_eq!(fs::read(f.path("source.odb")).unwrap(), before);
    assert_eq!(
        fs::read(f.path("target.odb")).unwrap(),
        b"keep existing target"
    );
    assert_eq!(
        fs::read(f.path("sidecar.odb-wal")).unwrap(),
        b"keep existing WAL"
    );
    assert!(!f.path("sidecar.odb").exists());
    source.check().unwrap();
    f.assert_no_temporary();
}

#[cfg(unix)]
#[test]
fn symlink_and_hard_link_aliases_are_rejected() {
    use std::os::unix::fs::symlink;
    let f = Fixture::new();
    let mut source = initialize(&f.path("source.odb"), 1);
    symlink(f.path("source.odb"), f.path("symlink.odb")).unwrap();
    symlink(f.path("missing.odb"), f.path("dangling.odb")).unwrap();
    fs::hard_link(f.path("source.odb"), f.path("alias.odb")).unwrap();
    for name in ["symlink.odb", "alias.odb", "dangling.odb"] {
        assert!(source.backup(f.path(name)).is_err());
    }
    // Even a fresh target cannot be used while the source has a second WAL alias.
    assert!(matches!(
        source.backup(f.path("fresh.odb")),
        Err(Error::Unsupported(_))
    ));
    assert!(!f.path("fresh.odb").exists());
    fs::remove_file(f.path("alias.odb")).unwrap();
    source.backup(f.path("fresh.odb")).unwrap();
    Database::open(f.path("fresh.odb"))
        .unwrap()
        .close()
        .unwrap();
    source.check().unwrap();
    f.assert_no_temporary();
}

#[test]
fn cancellation_and_invalid_parent_leave_no_target_or_temporary_copy() {
    let f = Fixture::new();
    let mut source = initialize(&f.path("source.odb"), 10);
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    assert!(matches!(
        source.backup_with_cancellation(f.path("cancelled.odb"), &cancellation),
        Err(Error::Cancelled)
    ));
    assert!(!f.path("cancelled.odb").exists());
    assert!(source.backup(f.path("missing/target.odb")).is_err());
    fs::write(f.path("not-directory"), b"ordinary file").unwrap();
    assert!(source.backup(f.path("not-directory/target.odb")).is_err());
    assert!(!f.path("missing").exists());
    source
        .insert(
            "events",
            &[Value::Integer(30), Value::Null, Value::Text("US".into())],
        )
        .unwrap();
    source.check().unwrap();
    f.assert_no_temporary();
}

#[test]
fn backup_omits_uncommitted_physical_tail_and_never_invents_a_wal() {
    let f = Fixture::new();
    let source_path = f.path("source.odb");
    let source = initialize(&source_path, 10);
    let info = source.info();
    source.close().unwrap();
    OpenOptions::new()
        .append(true)
        .open(&source_path)
        .unwrap()
        .write_all(&[0xaa; PAGE_SIZE + 123])
        .unwrap();
    let mut source = Database::open(&source_path).unwrap();
    source.backup(f.path("trimmed.odb")).unwrap();
    assert_eq!(
        fs::metadata(f.path("trimmed.odb")).unwrap().len(),
        info.page_count * PAGE_SIZE as u64
    );
    assert!(fs::metadata(&source_path).unwrap().len() > info.page_count * PAGE_SIZE as u64);
    let mut backup = Database::open(f.path("trimmed.odb")).unwrap();
    assert_eq!(rows(&mut backup), rows(&mut source));
    backup.check().unwrap();
    backup.close().unwrap();
    assert!(!f.path("trimmed.odb-wal").exists());
    f.assert_no_temporary();
}

#[test]
fn corrupt_published_snapshot_is_rejected_before_creating_a_backup() {
    let f = Fixture::new();
    let mut source = initialize(&f.path("source.odb"), 5);
    let snapshot = source.refresh_column_snapshot("events").unwrap();
    let mut page = source.read_page(snapshot.root).unwrap();
    page.payload[20..28].copy_from_slice(&(snapshot.revision + 1).to_le_bytes());
    source.write_page(&page).unwrap();
    assert!(matches!(
        source.backup(f.path("corrupt.odb")),
        Err(Error::Corrupt(_))
    ));
    assert!(!f.path("corrupt.odb").exists());
    f.assert_no_temporary();
}
