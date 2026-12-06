use opendb_common::{Error, crc32c};
use opendb_storage::{MAX_PAYLOAD, PAGE_SIZE, Page, PageStore, Storage};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::PathBuf,
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

static SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[test]
fn opens_independently_encoded_v1_fixture() {
    let f = Fixture::new();
    fs::write(
        &f.0,
        include_bytes!("../../../tests/fixtures/storage-v1.odb.bin"),
    )
    .unwrap();
    let mut db = Storage::open(&f.0, 0).unwrap();
    assert_eq!(db.info().generation, 1);
    assert_eq!(db.info().page_count, 3);
    assert_eq!(db.read_page(2).unwrap().payload, b"OpenDB fixture v1\0\xff");
}

#[test]
#[cfg(unix)]
fn hardlink_alias_is_rejected_and_symlink_alias_uses_canonical_wal() {
    let f = Fixture::new();
    let alias = Fixture::new();
    drop(Storage::create(&f.0, 0).unwrap());
    fs::hard_link(&f.0, &alias.0).unwrap();
    assert!(matches!(
        Storage::open(&alias.0, 0),
        Err(Error::Unsupported(_))
    ));
    fs::remove_file(&alias.0).unwrap();
    std::os::unix::fs::symlink(&f.0, &alias.0).unwrap();
    let mut db = Storage::open(&alias.0, 0).unwrap();
    let pages = std::collections::BTreeMap::from([(
        2,
        Page::new(2, 0, b"canonical alias".to_vec()).unwrap(),
    )]);
    db.commit_pages(&pages, 3, 0).unwrap();
    drop(db);
    let mut db = Storage::open(&f.0, 0).unwrap();
    assert_eq!(db.read_page(2).unwrap().payload, b"canonical alias");
    db.checkpoint().unwrap();
}

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "opendb-m0-{}-{}.odb",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        )))
    }
    fn corrupt(&self, offset: u64) {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.0)
            .unwrap();
        f.seek(SeekFrom::Start(offset)).unwrap();
        let mut b = [0];
        f.read_exact(&mut b).unwrap();
        b[0] ^= 0x80;
        f.seek(SeekFrom::Start(offset)).unwrap();
        f.write_all(&b).unwrap();
        f.sync_all().unwrap();
    }
    fn rewrite_header(&self, slot: u64, offset: usize, value: &[u8]) {
        let mut bytes = fs::read(&self.0).unwrap();
        let start = slot as usize * PAGE_SIZE;
        bytes[start + offset..start + offset + value.len()].copy_from_slice(value);
        let crc = crc32c(&bytes[start..start + PAGE_SIZE - 4]);
        bytes[start + PAGE_SIZE - 4..start + PAGE_SIZE].copy_from_slice(&crc.to_le_bytes());
        fs::write(&self.0, bytes).unwrap();
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[test]
fn create_reopen_preserves_identity_and_empty_layout() {
    let f = Fixture::new();
    let db = Storage::create(&f.0, 2).unwrap();
    let uuid = db.info().uuid;
    assert_eq!(db.info().page_count, 2);
    assert_eq!(uuid[6] >> 4, 4);
    assert_eq!(uuid[8] >> 6, 2);
    drop(db);
    assert_eq!(fs::metadata(&f.0).unwrap().len(), (2 * PAGE_SIZE) as u64);
    assert_eq!(Storage::open(&f.0, 2).unwrap().info().uuid, uuid);
}

#[test]
fn allocation_and_binary_payload_survive_reopen_and_eviction() {
    let f = Fixture::new();
    let mut db = Storage::create(&f.0, 1).unwrap();
    for i in 0..5 {
        let id = db.allocate_page().unwrap();
        assert_eq!(id, i + 2);
        db.write_page(&Page::new(id, 42, vec![i as u8; MAX_PAYLOAD]).unwrap())
            .unwrap();
        assert!(db.cached_pages() <= 1);
    }
    db.sync().unwrap();
    drop(db);
    let mut db = Storage::open(&f.0, 0).unwrap();
    for i in 0..5 {
        assert_eq!(
            db.read_page(i + 2).unwrap(),
            Page::new(i + 2, 42, vec![i as u8; MAX_PAYLOAD]).unwrap()
        );
    }
    assert_eq!(db.cached_pages(), 0);
}

#[test]
fn overwrite_updates_cached_and_persisted_page() {
    let f = Fixture::new();
    let mut db = Storage::create(&f.0, 2).unwrap();
    let id = db.allocate_page().unwrap();
    assert!(db.read_page(id).unwrap().payload.is_empty());
    let page = Page::new(id, 1, b"Peter\0OpenDB".to_vec()).unwrap();
    db.write_page(&page).unwrap();
    assert_eq!(db.read_page(id).unwrap(), page);
    db.sync().unwrap();
    drop(db);
    assert_eq!(Storage::open(&f.0, 2).unwrap().read_page(id).unwrap(), page);
}

#[test]
fn cache_evicts_least_recently_used_page() {
    let f = Fixture::new();
    let mut db = Storage::create(&f.0, 2).unwrap();
    for _ in 0..3 {
        db.allocate_page().unwrap();
    }
    // Allocation leaves pages 3, 4. Touch 3, then read 2 to evict 4.
    db.read_page(3).unwrap();
    db.read_page(2).unwrap();
    // Test-only out-of-band corruption reveals whether page 4 was evicted.
    f.corrupt((4 * PAGE_SIZE + 32) as u64);
    assert!(matches!(db.read_page(4), Err(Error::Corrupt(_))));
    assert_eq!(db.cached_pages(), 2);
}

#[test]
fn rejects_bad_ids_and_oversized_mutated_pages() {
    let f = Fixture::new();
    let mut db = Storage::create(&f.0, 1).unwrap();
    for id in [0, 1, 2, u64::MAX] {
        assert!(matches!(db.read_page(id), Err(Error::Invalid(_))));
    }
    assert!(Page::new(2, 0, vec![0; MAX_PAYLOAD + 1]).is_err());
    let id = db.allocate_page().unwrap();
    let mut page = Page::new(id, 0, vec![]).unwrap();
    page.payload.resize(MAX_PAYLOAD + 1, 0);
    assert!(db.write_page(&page).is_err());
}

#[test]
fn existing_file_is_never_truncated() {
    let f = Fixture::new();
    fs::write(&f.0, b"valuable existing bytes").unwrap();
    assert!(Storage::create(&f.0, 0).is_err());
    assert!(Storage::open(&f.0, 0).is_err());
    assert_eq!(fs::read(&f.0).unwrap(), b"valuable existing bytes");
}

#[test]
fn missing_file_is_not_created_by_open() {
    let f = Fixture::new();
    assert!(Storage::open(&f.0, 0).is_err());
    assert!(!f.0.exists());
}

#[test]
fn lock_excludes_other_handles_and_releases_on_drop() {
    let f = Fixture::new();
    let db = Storage::create(&f.0, 0).unwrap();
    assert!(matches!(Storage::open(&f.0, 0), Err(Error::Locked)));
    drop(db);
    assert!(Storage::open(&f.0, 0).is_ok());
}

#[test]
fn lock_excludes_other_processes() {
    let f = Fixture::new();
    let _db = Storage::create(&f.0, 0).unwrap();
    let result = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "child_lock_probe"])
        .env("OPENDB_TEST_PATH", &f.0)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
#[ignore = "subprocess helper"]
fn child_lock_probe() {
    let path = std::env::var_os("OPENDB_TEST_PATH").unwrap();
    assert!(matches!(Storage::open(path, 0), Err(Error::Locked)));
}

#[test]
fn payload_corruption_is_detected() {
    let f = Fixture::new();
    let mut db = Storage::create(&f.0, 0).unwrap();
    let id = db.allocate_page().unwrap();
    drop(db);
    f.corrupt(id * PAGE_SIZE as u64 + 32);
    assert!(matches!(
        Storage::open(&f.0, 0).unwrap().read_page(id),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn torn_latest_metadata_falls_back_to_previous_generation() {
    let f = Fixture::new();
    let mut db = Storage::create(&f.0, 0).unwrap();
    db.allocate_page().unwrap(); // Generation 1 in slot 1.
    drop(db);
    f.corrupt(PAGE_SIZE as u64 + 64);
    let mut db = Storage::open(&f.0, 0).unwrap();
    assert_eq!(db.info().generation, 0);
    assert_eq!(db.info().page_count, 2);
    // Orphan tail page is safely reused on the next allocation.
    assert_eq!(db.allocate_page().unwrap(), 2);
}

#[test]
fn both_corrupt_headers_fail_closed() {
    let f = Fixture::new();
    drop(Storage::create(&f.0, 0).unwrap());
    f.corrupt(0);
    f.corrupt(PAGE_SIZE as u64);
    assert!(matches!(Storage::open(&f.0, 0), Err(Error::Corrupt(_))));
}

#[test]
fn checksummed_unknown_format_is_rejected_without_fallback() {
    let f = Fixture::new();
    drop(Storage::create(&f.0, 0).unwrap());
    f.rewrite_header(1, 8, &99u32.to_le_bytes());
    assert!(matches!(Storage::open(&f.0, 0), Err(Error::Unsupported(_))));
}

#[test]
fn unknown_required_features_are_rejected_without_older_header_fallback() {
    let f = Fixture::new();
    drop(Storage::create(&f.0, 0).unwrap());
    f.rewrite_header(1, 32, &(1u64 << 63).to_le_bytes());
    assert!(matches!(Storage::open(&f.0, 0), Err(Error::Unsupported(_))));
}

#[test]
fn required_feature_flags_cannot_be_removed_by_later_commits() {
    let f = Fixture::new();
    let mut db = Storage::create(&f.0, 0).unwrap();
    let pages = std::collections::BTreeMap::new();
    db.commit_pages_with_features(&pages, 2, 0, 2).unwrap();
    assert!(db.commit_pages_with_features(&pages, 2, 0, 0).is_err());
    db.commit_pages(&pages, 2, 0).unwrap();
    drop(db);
    let mut db = Storage::open(&f.0, 0).unwrap();
    assert_eq!(db.info().feature_flags, 2);
    db.checkpoint().unwrap();
}

#[test]
fn either_metadata_copy_can_be_lost_without_reverting_committed_page_count() {
    for slot in 0..2 {
        let f = Fixture::new();
        let mut db = Storage::create(&f.0, 0).unwrap();
        let pages = std::collections::BTreeMap::from([(
            2,
            Page::new(2, 0, b"latest committed data".to_vec()).unwrap(),
        )]);
        db.commit_pages(&pages, 3, 0).unwrap();
        drop(db);
        f.corrupt(slot * PAGE_SIZE as u64);
        let mut db = Storage::open(&f.0, 0).unwrap();
        assert_eq!(db.info().page_count, 3);
        assert_eq!(db.read_page(2).unwrap().payload, b"latest committed data");
        db.checkpoint().unwrap();
        let bytes = fs::read(&f.0).unwrap();
        assert_eq!(&bytes[..PAGE_SIZE], &bytes[PAGE_SIZE..2 * PAGE_SIZE]);
    }
}

#[test]
fn headers_from_different_databases_are_rejected() {
    let f = Fixture::new();
    drop(Storage::create(&f.0, 0).unwrap());
    f.rewrite_header(1, 16, &[0; 16]);
    assert!(matches!(Storage::open(&f.0, 0), Err(Error::Corrupt(_))));
}

#[test]
fn truncated_allocated_page_is_rejected_at_open() {
    let f = Fixture::new();
    let mut db = Storage::create(&f.0, 0).unwrap();
    db.allocate_page().unwrap();
    drop(db);
    OpenOptions::new()
        .write(true)
        .open(&f.0)
        .unwrap()
        .set_len((2 * PAGE_SIZE + 1) as u64)
        .unwrap();
    assert!(matches!(Storage::open(&f.0, 0), Err(Error::Corrupt(_))));
}

#[test]
fn synced_data_survives_process_exit_without_destructors() {
    let f = Fixture::new();
    let result = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "child_write_and_exit"])
        .env("OPENDB_TEST_PATH", &f.0)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let mut db = Storage::open(&f.0, 0).unwrap();
    assert_eq!(db.read_page(2).unwrap().payload, b"durable before exit");
}

#[test]
#[ignore = "subprocess helper"]
fn child_write_and_exit() {
    let path = std::env::var_os("OPENDB_TEST_PATH").unwrap();
    let mut db = Storage::create(path, 0).unwrap();
    let id = db.allocate_page().unwrap();
    db.write_page(&Page::new(id, 1, b"durable before exit".to_vec()).unwrap())
        .unwrap();
    db.sync().unwrap();
    std::process::exit(0); // Skips Drop. Not a power-loss or mid-write recovery test.
}

#[test]
fn shared_commit_map_preserves_exact_wal_checkpoint_bytes_and_metadata_validation() {
    use std::{collections::BTreeMap, sync::Arc};
    let a = Fixture::new();
    let b = Fixture::new();
    drop(Storage::create(&a.0, 0).unwrap());
    fs::copy(&a.0, &b.0).unwrap();
    let mut left = Storage::open(&a.0, 0).unwrap();
    let mut right = Storage::open(&b.0, 0).unwrap();
    let owned = BTreeMap::from([
        (2, Page::new(2, 0, vec![0, 1, 255]).unwrap()),
        (3, Page::new(3, 0, vec![4; 300]).unwrap()),
    ]);
    let shared = owned
        .iter()
        .map(|(id, page)| (*id, Arc::new(page.clone())))
        .collect();
    left.commit_pages_with_features(&owned, 4, 0, 0).unwrap();
    right
        .commit_shared_pages_with_features(&shared, 4, 0, 0)
        .unwrap();
    assert_eq!(
        fs::read(format!("{}-wal", a.0.display())).unwrap(),
        fs::read(format!("{}-wal", b.0.display())).unwrap()
    );
    left.checkpoint().unwrap();
    right.checkpoint().unwrap();
    assert_eq!(fs::read(&a.0).unwrap(), fs::read(&b.0).unwrap());
    let generation = right.info().generation;
    let mismatched = BTreeMap::from([(2, Arc::new(Page::new(3, 0, vec![]).unwrap()))]);
    assert!(
        right
            .commit_shared_pages_with_features(&mismatched, 4, 0, 0)
            .is_err()
    );
    let missing = BTreeMap::from([(4, Arc::new(Page::new(4, 0, vec![]).unwrap()))]);
    assert!(
        right
            .commit_shared_pages_with_features(&missing, 6, 0, 0)
            .is_err()
    );
    assert_eq!(right.info().generation, generation);
}

#[test]
fn retained_wal_over_four_mib_recovers_and_corrupt_early_commit_fails_before_replay() {
    use std::collections::BTreeMap;
    let good = Fixture::new();
    let bad = Fixture::new();
    let mut db = Storage::create(&good.0, 0).unwrap();
    let base = fs::read(&good.0).unwrap();
    let generation = db.info().generation;
    for value in 0..12u8 {
        let pages = (2..130)
            .map(|id| (id, Page::new(id, 9, vec![value; 2000]).unwrap()))
            .collect::<BTreeMap<_, _>>();
        db.commit_pages(&pages, 130, 0).unwrap();
    }
    let wal = fs::read(format!("{}-wal", good.0.display())).unwrap();
    assert!(wal.len() > 4 * 1024 * 1024 && wal.len() < opendb_storage::WAL_CHECKPOINT_BYTES);
    assert_eq!(fs::read(&good.0).unwrap(), base);
    drop(db);
    fs::write(&bad.0, &base).unwrap();
    let mut damaged = wal.clone();
    let offset = opendb_wal::STREAM_HEADER_SIZE
        + opendb_wal::ENVELOPE_SIZE
        + opendb_wal::PAGE_IMAGES_OFFSET
        + 8
        + 40;
    damaged[offset] ^= 0x80;
    let bad_wal = format!("{}-wal", bad.0.display());
    fs::write(&bad_wal, &damaged).unwrap();
    assert!(Storage::open(&bad.0, 0).is_err());
    assert_eq!(fs::read(&bad.0).unwrap(), base);
    assert_eq!(fs::read(&bad_wal).unwrap(), damaged);
    let mut reopened = Storage::open(&good.0, 0).unwrap();
    assert_eq!(reopened.info().generation, generation + 12);
    assert_eq!(reopened.read_page(129).unwrap().payload, vec![11; 2000]);
}

#[test]
fn sql_schema_feature_survives_reopen_and_cannot_be_downgraded() {
    let f = Fixture::new();
    let mut db = Storage::create(&f.0, 0).unwrap();
    let pages = std::collections::BTreeMap::new();
    db.commit_pages_with_features(&pages, 2, 0, 32).unwrap();
    assert!(db.commit_pages_with_features(&pages, 2, 0, 0).is_err());
    db.checkpoint().unwrap();
    drop(db);
    let mut db = Storage::open(&f.0, 0).unwrap();
    assert_eq!(db.info().feature_flags, 32);
    db.checkpoint().unwrap();
}

#[test]
fn streaming_checkpoint_over_four_mib_wal_merges_latest_pages_and_reopens() {
    use std::collections::BTreeMap;
    let f = Fixture::new();
    let mut db = Storage::create(&f.0, 0).unwrap();
    let generation = db.info().generation;
    for value in 0..14u8 {
        let pages = (2..130)
            .map(|id| (id, Page::new(id, 9, vec![value; 2000]).unwrap()))
            .collect::<BTreeMap<_, _>>();
        db.commit_pages(&pages, 130, 0).unwrap();
    }
    let wal_path = format!("{}-wal", f.0.display());
    assert!(fs::metadata(&wal_path).unwrap().len() > 4 * 1024 * 1024);
    db.checkpoint().unwrap();
    assert!(!fs::exists(&wal_path).unwrap());
    drop(db);

    let mut reopened = Storage::open(&f.0, 0).unwrap();
    assert_eq!(reopened.info().generation, generation + 14);
    for id in 2..130 {
        assert_eq!(reopened.read_page(id).unwrap().payload, vec![13; 2000]);
    }
}

#[test]
fn read_pages_batch_coalesces_contiguous_runs_respects_wal_and_detects_corruption() {
    use std::collections::BTreeMap;
    use std::io::{Seek, SeekFrom, Write};
    let f = Fixture::new();
    let mut db = Storage::create(&f.0, 16).unwrap();
    let pages = (2..30)
        .map(|id| (id, Page::new(id, 6, vec![id as u8; 512]).unwrap()))
        .collect::<BTreeMap<_, _>>();
    db.commit_pages(&pages, 30, 0).unwrap();
    db.checkpoint().unwrap();

    // Update a middle page in the live WAL while earlier/later pages remain only on disk.
    let mut wal_patch = BTreeMap::new();
    wal_patch.insert(10, Page::new(10, 6, vec![99u8; 512]).unwrap());
    db.commit_pages(&wal_patch, 30, 0).unwrap();

    let req: Vec<u64> = (2..26).collect();
    let got = db.read_pages_batch(&req).unwrap();
    assert_eq!(got.len(), req.len());
    for (idx, page) in got.iter().enumerate() {
        let id = req[idx];
        let expected = if id == 10 { 99u8 } else { id as u8 };
        assert_eq!(page.id, id);
        assert_eq!(page.payload, vec![expected; 512]);
    }
    // Kind 6 is not raw-cached; sequential read_pages_batch must not pollute cache.
    db.checkpoint().unwrap();
    drop(db);

    // Corrupt page 15 on disk and confirm batch read detects the checksum error.
    {
        let mut raw = fs::OpenOptions::new().write(true).open(&f.0).unwrap();
        raw.seek(SeekFrom::Start(15 * PAGE_SIZE as u64 + 64))
            .unwrap();
        raw.write_all(&[0xff]).unwrap();
    }
    let mut reopened = Storage::open(&f.0, 16).unwrap();
    assert!(
        reopened
            .read_pages_batch(&(2..26).collect::<Vec<_>>())
            .is_err()
    );
    assert!(reopened.read_pages_batch(&[1, 2]).is_err());
    assert!(reopened.read_pages_batch(&[]).unwrap().is_empty());
}
