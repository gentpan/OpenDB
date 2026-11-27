//! Required LZ4 capability recovery using actual Storage-produced page images.
use opendb_storage::{PAGE_SIZE, Page, PageStore, Storage};
use opendb_wal::Batch;
use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "opendb-lz4-recovery-{}-{}.odb",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )))
    }
    fn wal(&self) -> PathBuf {
        PathBuf::from(format!("{}-wal", self.0.display()))
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
        let _ = fs::remove_file(self.wal());
    }
}
fn committed_fixture(f: &Fixture) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let mut db = Storage::create(&f.0, 0).unwrap();
    let base = fs::read(&f.0).unwrap();
    let base_info = db.info();
    // Storage treats page payloads as opaque; semantic LZ4 validation belongs to
    // opendb-column and the Database-level recovery tests.
    let pages = BTreeMap::from([(
        2,
        Page::new(2, 7, b"CMD2 opaque recovery image".to_vec()).unwrap(),
    )]);
    db.commit_pages_with_features(&pages, 3, 0, 4).unwrap();
    // Produce physical images for the legacy WAL01 compatibility fixture.
    db.checkpoint().unwrap();
    let target = fs::read(&f.0).unwrap();
    let batch = Batch {
        uuid: db.info().uuid,
        base_generation: base_info.generation,
        target_generation: db.info().generation,
        page_count: 3,
        catalog_root: 0,
        header_slot: 1,
        header: target[..PAGE_SIZE].try_into().unwrap(),
        pages: vec![(2, target[2 * PAGE_SIZE..3 * PAGE_SIZE].try_into().unwrap())],
    };
    (base, target, opendb_wal::encode(&batch).unwrap())
}

#[test]
fn required_lz4_feature_and_pages_recover_at_partial_main_file_boundaries() {
    for stage in 0..6 {
        let f = Fixture::new();
        let (base, target, wal) = committed_fixture(&f);
        let mut partial = base;
        if stage >= 1 {
            partial.extend_from_slice(&target[2 * PAGE_SIZE..2 * PAGE_SIZE + 128]);
        }
        if stage >= 2 {
            partial.resize(target.len(), 0);
            partial[2 * PAGE_SIZE..].copy_from_slice(&target[2 * PAGE_SIZE..]);
        }
        if stage >= 3 {
            partial[PAGE_SIZE..PAGE_SIZE + 128]
                .copy_from_slice(&target[PAGE_SIZE..PAGE_SIZE + 128]);
        }
        if stage >= 4 {
            partial[PAGE_SIZE..2 * PAGE_SIZE].copy_from_slice(&target[PAGE_SIZE..2 * PAGE_SIZE]);
        }
        if stage >= 5 {
            partial[..PAGE_SIZE].copy_from_slice(&target[..PAGE_SIZE]);
        }
        fs::write(&f.0, partial).unwrap();
        fs::write(f.wal(), wal).unwrap();
        for _ in 0..2 {
            let mut recovered = Storage::open(&f.0, 0).unwrap();
            assert_eq!(recovered.info().feature_flags, 4, "stage {stage}");
            assert_eq!(recovered.info().generation, 1, "stage {stage}");
            assert_eq!(recovered.info().page_count, 3, "stage {stage}");
            assert_eq!(
                recovered.read_page(2).unwrap().payload,
                b"CMD2 opaque recovery image"
            );
            assert_eq!(fs::read(&f.0).unwrap(), target, "stage {stage}");
            assert_eq!(fs::metadata(f.wal()).unwrap().len(), 0);
        }
    }
}

#[test]
fn published_header_with_missing_data_redoes_from_durable_wal() {
    let f = Fixture::new();
    let (mut base, target, wal) = committed_fixture(&f);
    // Model a new header reaching storage ahead of its data pages. The other
    // old header and the fully durable redo frame must suffice to recover.
    base[PAGE_SIZE..2 * PAGE_SIZE].copy_from_slice(&target[PAGE_SIZE..2 * PAGE_SIZE]);
    fs::write(&f.0, base).unwrap();
    fs::write(f.wal(), wal).unwrap();
    for _ in 0..2 {
        let mut recovered = Storage::open(&f.0, 0).unwrap();
        assert_eq!(recovered.info().generation, 1);
        assert_eq!(
            recovered.read_page(2).unwrap().payload,
            b"CMD2 opaque recovery image"
        );
        assert_eq!(fs::read(&f.0).unwrap(), target);
    }
}

#[test]
fn incomplete_lz4_commit_does_not_publish_required_feature_or_pages() {
    let f = Fixture::new();
    let (base, _, mut wal) = committed_fixture(&f);
    wal.pop();
    fs::write(&f.0, &base).unwrap();
    fs::write(f.wal(), wal).unwrap();
    let mut recovered = Storage::open(&f.0, 0).unwrap();
    assert_eq!(recovered.info().feature_flags, 0);
    assert_eq!(recovered.info().generation, 0);
    assert_eq!(recovered.info().page_count, 2);
    assert!(recovered.read_page(2).is_err());
    assert_eq!(fs::read(&f.0).unwrap(), base);
    assert_eq!(fs::metadata(f.wal()).unwrap().len(), 0);
}
