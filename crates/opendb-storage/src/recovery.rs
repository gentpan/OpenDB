use crate::{PAGE_SIZE, Page, format::Header};
use opendb_common::{Error, Result};
use opendb_wal::{Batch, MAX_WAL_BYTES};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

pub(crate) fn wal_path(path: &Path) -> Result<PathBuf> {
    let path = fs::canonicalize(path)?;
    let mut name = path.as_os_str().to_owned();
    name.push("-wal");
    Ok(PathBuf::from(name))
}

fn sync_parent(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path.parent().unwrap_or(Path::new(".")))?.sync_all()?;
    Ok(())
}

pub(crate) fn remove_empty_wal(path: &Path) -> Result<()> {
    match fs::metadata(path) {
        Ok(meta) if meta.len() == 0 => {
            fs::remove_file(path)?;
            sync_parent(path)
        }
        Ok(_) => Err(Error::Invalid("nonempty WAL requires recovery".into())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

pub(crate) struct WalState {
    file: File,
    pub(crate) bytes: usize,
    pages: HashMap<u64, u64>,
}
impl WalState {
    pub(crate) fn read_page(&mut self, id: u64) -> Result<Option<Page>> {
        let Some(offset) = self.pages.get(&id) else {
            return Ok(None);
        };
        let mut bytes = [0; PAGE_SIZE];
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file.read_exact_at(&mut bytes, *offset)?;
        }
        #[cfg(not(unix))]
        {
            self.file.seek(SeekFrom::Start(*offset))?;
            self.file.read_exact(&mut bytes)?;
        }
        Ok(Some(Page::decode(bytes, id)?))
    }
}

/// Publish only after the complete frame has been synchronized. The index is
/// transient and reconstructible; it never replaces the durable WAL contents.
pub(crate) fn append(
    path: &Path,
    state: &mut Option<WalState>,
    base: &Header,
    batch: &Batch,
    bytes: &[u8],
    directory_synced: &mut bool,
) -> Result<()> {
    if state.is_none() {
        let (wal, created) = match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
        {
            Ok(wal) => (wal, true),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let wal = OpenOptions::new().read(true).write(true).open(path)?;
                if wal.metadata()?.len() != 0 {
                    return Err(Error::Corrupt(
                        "nonempty WAL before commit; reopen required".into(),
                    ));
                }
                (wal, false)
            }
            Err(e) => return Err(e.into()),
        };
        if created || !*directory_synced {
            sync_parent(path)?;
            *directory_synced = true;
        }
        *state = Some(WalState {
            file: wal,
            bytes: 0,
            pages: HashMap::new(),
        });
    }
    let state = state.as_mut().expect("WAL initialized");
    let header = if state.bytes == 0 {
        opendb_wal::encode_stream_header(&base.encode())
    } else {
        Vec::new()
    };
    let target_len = state
        .bytes
        .checked_add(header.len())
        .and_then(|n| n.checked_add(bytes.len()))
        .filter(|n| *n <= MAX_WAL_BYTES)
        .ok_or_else(|| Error::Invalid("WAL stream exceeds 64 MiB".into()))?;
    if state.file.metadata()?.len() != state.bytes as u64 {
        return Err(Error::Corrupt(
            "WAL size changed while database is open".into(),
        ));
    }
    state.file.seek(SeekFrom::Start(state.bytes as u64))?;
    point("before_wal_write")?;
    state.file.write_all(&header)?;
    state.file.write_all(&bytes[..bytes.len() / 2])?;
    point("mid_wal_write")?;
    state.file.write_all(&bytes[bytes.len() / 2..])?;
    point("before_wal_sync")?;
    state.file.sync_all()?;
    point("after_wal_sync")?;
    let images =
        state.bytes + header.len() + opendb_wal::ENVELOPE_SIZE + opendb_wal::PAGE_IMAGES_OFFSET;
    for (index, (id, _)) in batch.pages.iter().enumerate() {
        state
            .pages
            .insert(*id, (images + index * (8 + PAGE_SIZE) + 8) as u64);
    }
    state.bytes = target_len;
    Ok(())
}

pub(crate) fn checkpoint(file: &mut File, state: &mut WalState, expected: &Header) -> Result<()> {
    state.file.seek(SeekFrom::Start(0))?;
    let bytes = read_wal(&mut state.file)?;
    if bytes.len() != state.bytes {
        return Err(Error::Corrupt("WAL size changed before checkpoint".into()));
    }
    let stream = opendb_wal::decode_stream(&bytes)?
        .ok_or_else(|| Error::Corrupt("incomplete live WAL header".into()))?;
    if stream.committed_bytes != bytes.len() {
        return Err(Error::Corrupt("incomplete live WAL transaction".into()));
    }
    let batch = merge_stream(file, stream)?
        .ok_or_else(|| Error::Corrupt("live WAL has no committed transaction".into()))?;
    if Header::decode(&batch.header)? != *expected {
        return Err(Error::Corrupt(
            "live WAL differs from published logical metadata".into(),
        ));
    }
    apply(file, &batch)?;
    point("before_wal_clear")?;
    state.file.set_len(0)?;
    state.file.sync_all()?;
    point("after_wal_clear")?;
    Ok(())
}

fn read_wal(wal: &mut File) -> Result<Vec<u8>> {
    if wal.metadata()?.len() > MAX_WAL_BYTES as u64 {
        return Err(Error::Corrupt("WAL exceeds size limit".into()));
    }
    let mut bytes = Vec::new();
    Read::by_ref(wal)
        .take(MAX_WAL_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_WAL_BYTES {
        return Err(Error::Corrupt("WAL exceeds size limit".into()));
    }
    Ok(bytes)
}

pub(crate) fn recover(file: &mut File, path: &Path) -> Result<()> {
    let mut wal = match OpenOptions::new().read(true).write(true).open(path) {
        Ok(wal) => wal,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let bytes = read_wal(&mut wal)?;
    if bytes.starts_with(opendb_wal::STREAM_MAGIC) {
        if let Some(stream) = opendb_wal::decode_stream(&bytes)?
            && let Some(batch) = merge_stream(file, stream)?
        {
            apply(file, &batch)?;
        }
    } else if let Some(batch) = opendb_wal::decode(&bytes)? {
        validate(file, &batch)?;
        apply(file, &batch)?;
    }
    // An incomplete tail never reaches main-file writes. A full frame is redoable.
    if !bytes.is_empty() {
        wal.set_len(0)?;
        wal.sync_all()?;
    }
    Ok(())
}

/// Validate the entire chain and physical base/target metadata before touching
/// the main file. A checkpoint writes only each page's newest committed image.
fn merge_stream(file: &mut File, stream: opendb_wal::Stream) -> Result<Option<Batch>> {
    let base = Header::decode(&stream.base_header)?;
    let mut current = base.clone();
    let mut pages = BTreeMap::new();
    let mut targets = BTreeMap::from([(base.generation, base.clone())]);
    for batch in &stream.batches {
        let target = Header::decode(&batch.header)?;
        if batch.uuid != base.uuid
            || target.uuid != base.uuid
            || batch.base_generation != current.generation
            || current.generation.checked_add(1) != Some(batch.target_generation)
            || target.generation != batch.target_generation
            || target.page_count != batch.page_count
            || target.catalog_root != batch.catalog_root
            || target.page_count < current.page_count
            || target.features & current.features != current.features
        {
            return Err(Error::Corrupt(
                "WAL transaction chain or metadata mismatch".into(),
            ));
        }
        let mut seen = HashSet::new();
        for (id, image) in &batch.pages {
            if *id < 2 || *id >= target.page_count || !seen.insert(*id) {
                return Err(Error::Corrupt("WAL duplicate or out-of-range page".into()));
            }
            Page::validate_image(*image, *id)?;
            // Borrow validated frame images while assembling the latest-page
            // map. Inline 4 KiB map values otherwise multiply checkpoint memory.
            pages.insert(*id, image);
        }
        if target.page_count - current.page_count > batch.pages.len() as u64 {
            return Err(Error::Corrupt("WAL omits allocated pages".into()));
        }
        for id in current.page_count..target.page_count {
            if !seen.contains(&id) {
                return Err(Error::Corrupt("WAL missing allocated page image".into()));
            }
        }
        targets.insert(target.generation, target.clone());
        current = target;
    }
    let mut anchor: Option<(u64, u64)> = None;
    for slot in 0..2 {
        let mut bytes = [0; PAGE_SIZE];
        file.seek(SeekFrom::Start(slot * PAGE_SIZE as u64))?;
        match file.read_exact(&mut bytes) {
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => continue,
            Err(e) => return Err(e.into()),
            Ok(()) => {}
        }
        match Header::decode(&bytes) {
            Ok(header) => {
                if header.uuid != base.uuid || header.generation > current.generation {
                    return Err(Error::Corrupt("foreign or stale WAL stream".into()));
                }
                if let Some(expected) = targets.get(&header.generation) {
                    if &header != expected {
                        return Err(Error::Corrupt(
                            "WAL conflicts with physical metadata".into(),
                        ));
                    }
                    if anchor.is_none_or(|(_, generation)| header.generation > generation) {
                        anchor = Some((slot, header.generation));
                    }
                } else if header.generation >= base.generation {
                    return Err(Error::Corrupt("physical metadata not in WAL chain".into()));
                }
            }
            Err(e @ Error::Unsupported(_)) => return Err(e),
            Err(_) => {}
        }
    }
    let (anchor_slot, _) =
        anchor.ok_or_else(|| Error::Corrupt("no physical metadata matches WAL stream".into()))?;
    Ok(stream.batches.last().map(|_| Batch {
        uuid: base.uuid,
        base_generation: base.generation,
        target_generation: current.generation,
        page_count: current.page_count,
        catalog_root: current.catalog_root,
        // Logical slots can flip many times while the physical base stays put.
        // Preserve a validated physical header until the new state is durable,
        // including when its peer is corrupt or predates the WAL base.
        header_slot: 1 - anchor_slot,
        header: current.encode(),
        pages: pages.into_iter().map(|(id, image)| (id, *image)).collect(),
    }))
}

fn validate(file: &mut File, batch: &Batch) -> Result<()> {
    let target = Header::decode(&batch.header)?;
    if target.uuid != batch.uuid
        || target.generation != batch.target_generation
        || target.page_count != batch.page_count
        || target.catalog_root != batch.catalog_root
    {
        return Err(Error::Corrupt("WAL target metadata mismatch".into()));
    }
    let mut base_count = None;
    let mut found = false;
    for slot in 0..2 {
        let mut bytes = [0; PAGE_SIZE];
        file.seek(SeekFrom::Start(slot * PAGE_SIZE as u64))?;
        match file.read_exact(&mut bytes) {
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => continue,
            Err(e) => return Err(e.into()),
            Ok(()) => {}
        }
        match Header::decode(&bytes) {
            Ok(header) => {
                if header.uuid != batch.uuid || header.generation > batch.target_generation {
                    return Err(Error::Corrupt(
                        "WAL belongs to a different database or older generation".into(),
                    ));
                }
                if header.generation == batch.base_generation {
                    if header.page_count > batch.page_count {
                        return Err(Error::Corrupt("WAL shrinks database".into()));
                    }
                    base_count = Some(header.page_count);
                    found = true;
                } else if header.generation == batch.target_generation {
                    if header != target {
                        return Err(Error::Corrupt(
                            "WAL conflicts with published metadata".into(),
                        ));
                    }
                    found = true;
                }
            }
            Err(e @ Error::Unsupported(_)) => return Err(e),
            Err(_) => {}
        }
    }
    if !found {
        return Err(Error::Corrupt(
            "no database metadata matches WAL base or target".into(),
        ));
    }
    let mut seen = HashSet::new();
    for (id, image) in &batch.pages {
        if *id < 2 || *id >= batch.page_count || !seen.insert(*id) {
            return Err(Error::Corrupt("WAL duplicate or out-of-range page".into()));
        }
        Page::validate_image(*image, *id)?;
    }
    if let Some(count) = base_count {
        // Bounded by the frame size before iterating, preventing hostile huge ranges.
        if batch.page_count - count > batch.pages.len() as u64 {
            return Err(Error::Corrupt("WAL omits new pages".into()));
        }
        for id in count..batch.page_count {
            if !seen.contains(&id) {
                return Err(Error::Corrupt("WAL missing allocated page image".into()));
            }
        }
    }
    Ok(())
}

fn apply(file: &mut File, batch: &Batch) -> Result<()> {
    for (id, bytes) in &batch.pages {
        file.seek(SeekFrom::Start(id * PAGE_SIZE as u64))?;
        file.write_all(&bytes[..128])?;
        point("mid_page_write")?;
        file.write_all(&bytes[128..])?;
        point("after_page_write")?;
    }
    point("after_data_write")?;
    file.seek(SeekFrom::Start(batch.header_slot * PAGE_SIZE as u64))?;
    file.write_all(&batch.header[..128])?;
    point("mid_header_write")?;
    file.write_all(&batch.header[128..])?;
    point("after_header_write")?;
    // The already-synchronized redo frame protects both data pages and this
    // first header, including storage reordering them before this shared sync.
    // Keep the other old header intact until this complete state is durable.
    file.sync_all()?;
    point("after_header_sync")?;
    // Keep two copies of the latest committed root/count before clearing redo.
    // The first copy is durable before the previous metadata is overwritten.
    file.seek(SeekFrom::Start((1 - batch.header_slot) * PAGE_SIZE as u64))?;
    file.write_all(&batch.header[..128])?;
    point("mid_mirror_write")?;
    file.write_all(&batch.header[128..])?;
    file.sync_all()?;
    point("after_mirror_sync")?;
    Ok(())
}

#[cfg(test)]
std::thread_local! {
    static IO_FAULT: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}
fn point(stage: &str) -> Result<()> {
    crash_at(stage);
    #[cfg(test)]
    if IO_FAULT.with(|fault| fault.get() == Some(stage)) {
        return Err(std::io::Error::other(format!("injected I/O failure at {stage}")).into());
    }
    Ok(())
}

// Crash controls exist only in the storage unit-test binary, never in production.
#[cfg(test)]
fn crash_at(stage: &str) {
    if std::env::var("OPENDB_CRASH_STAGE").ok().as_deref() == Some(stage) {
        std::process::exit(86);
    }
}
#[cfg(not(test))]
fn crash_at(_: &str) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PageStore, Storage};
    use std::{
        collections::BTreeMap,
        process::Command,
        sync::atomic::{AtomicU64, Ordering},
    };
    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Fixture(PathBuf);
    impl Fixture {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!(
                "opendb-recovery-{}-{}.odb",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            )))
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
            let _ = fs::remove_file(wal_path_without_resolve(&self.0));
        }
    }
    fn wal_path_without_resolve(path: &Path) -> PathBuf {
        let mut name = path.as_os_str().to_owned();
        name.push("-wal");
        PathBuf::from(name)
    }

    #[test]
    fn committed_batch_recovers_at_each_write_boundary() {
        for stage in [
            "after_wal_sync",
            "mid_page_write",
            "after_page_write",
            "after_data_write",
            "mid_header_write",
            "after_header_write",
            "after_header_sync",
            "mid_mirror_write",
            "after_mirror_sync",
            "before_wal_clear",
            "after_wal_clear",
        ] {
            let f = Fixture::new();
            let mut db = Storage::create(&f.0, 0).unwrap();
            let id = db.allocate_page().unwrap();
            db.write_page(&Page::new(id, 9, b"before".to_vec()).unwrap())
                .unwrap();
            db.sync().unwrap();
            drop(db);
            let child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "recovery::tests::child_commit_crash",
                ])
                .env("OPENDB_TEST_PATH", &f.0)
                .env("OPENDB_CRASH_STAGE", stage)
                .output()
                .unwrap();
            assert_eq!(
                child.status.code(),
                Some(86),
                "stage {stage}: {}",
                String::from_utf8_lossy(&child.stderr)
            );
            for _ in 0..2 {
                // Replay must be idempotent.
                let mut db = Storage::open(&f.0, 0).unwrap();
                assert_eq!(db.info().page_count, 4, "{stage}");
                assert_eq!(db.read_page(2).unwrap().payload, vec![7; 2000], "{stage}");
                assert_eq!(db.read_page(3).unwrap().payload, b"new page", "{stage}");
            }
        }
    }

    #[test]
    #[ignore = "crash subprocess helper"]
    fn child_commit_crash() {
        let path = std::env::var_os("OPENDB_TEST_PATH").unwrap();
        let mut db = Storage::open(path, 0).unwrap();
        let pages = BTreeMap::from([
            (2, Page::new(2, 9, vec![7; 2000]).unwrap()),
            (3, Page::new(3, 9, b"new page".to_vec()).unwrap()),
        ]);
        db.commit_pages(&pages, 4, 0).unwrap();
        db.checkpoint().unwrap();
        panic!("configured crash stage not reached");
    }

    #[test]
    fn incomplete_tail_is_discarded_without_touching_data() {
        let f = Fixture::new();
        drop(Storage::create(&f.0, 0).unwrap());
        let path = wal_path(&f.0).unwrap();
        fs::write(&path, b"ODBWAL").unwrap();
        let db = Storage::open(&f.0, 0).unwrap();
        assert_eq!(db.info().page_count, 2);
        assert_eq!(fs::metadata(path).unwrap().len(), 0);
    }

    #[test]
    fn io_failures_poison_handle_and_reopen_resolves_commit_status() {
        for stage in [
            "before_wal_write",
            "mid_wal_write",
            "before_wal_sync",
            "after_wal_sync",
            "mid_page_write",
            "after_data_write",
            "mid_header_write",
            "mid_mirror_write",
            "after_mirror_sync",
            "before_wal_clear",
        ] {
            let f = Fixture::new();
            let mut db = Storage::create(&f.0, 2).unwrap();
            let id = db.allocate_page().unwrap();
            db.write_page(&Page::new(id, 9, b"old".to_vec()).unwrap())
                .unwrap();
            db.sync().unwrap();
            let pages = BTreeMap::from([(id, Page::new(id, 9, b"new".to_vec()).unwrap())]);
            IO_FAULT.with(|fault| fault.set(Some(stage)));
            let result = db.commit_pages(&pages, 3, 0).and_then(|()| db.checkpoint());
            IO_FAULT.with(|fault| fault.set(None));
            assert!(matches!(result, Err(Error::Io(_))), "{stage}");
            assert!(db.read_page(id).is_err());
            assert!(db.sync().is_err());
            assert!(db.commit_pages(&pages, 3, 0).is_err());
            drop(db);
            let mut db = Storage::open(&f.0, 0).unwrap();
            assert_eq!(
                db.read_page(id).unwrap().payload,
                if stage == "before_wal_write" || stage == "mid_wal_write" {
                    b"old"
                } else {
                    b"new"
                }
            );
        }
    }

    #[test]
    fn complete_corrupt_log_is_retained_and_database_is_not_modified() {
        let f = Fixture::new();
        let db = Storage::create(&f.0, 0).unwrap();
        let original = fs::read(&f.0).unwrap();
        let header = Header {
            uuid: db.info().uuid,
            features: 0,
            catalog_root: 0,
            generation: 1,
            page_count: 2,
        };
        let batch = Batch {
            uuid: header.uuid,
            base_generation: 0,
            target_generation: 1,
            page_count: 2,
            catalog_root: 0,
            header_slot: 1,
            header: header.encode(),
            pages: vec![],
        };
        let mut bytes = opendb_wal::encode(&batch).unwrap();
        bytes[100] ^= 1;
        let path = wal_path(&f.0).unwrap();
        fs::write(&path, &bytes).unwrap();
        drop(db);
        assert!(matches!(Storage::open(&f.0, 0), Err(Error::Corrupt(_))));
        assert_eq!(fs::read(&f.0).unwrap(), original);
        assert_eq!(fs::read(path).unwrap(), bytes);
    }

    #[test]
    fn unknown_required_wal_feature_is_rejected_before_replay() {
        let f = Fixture::new();
        let db = Storage::create(&f.0, 0).unwrap();
        let original = fs::read(&f.0).unwrap();
        let header = Header {
            uuid: db.info().uuid,
            features: 32,
            catalog_root: 0,
            generation: 1,
            page_count: 2,
        };
        let batch = Batch {
            uuid: header.uuid,
            base_generation: 0,
            target_generation: 1,
            page_count: 2,
            catalog_root: 0,
            header_slot: 1,
            header: header.encode(),
            pages: vec![],
        };
        let path = wal_path(&f.0).unwrap();
        fs::write(&path, opendb_wal::encode(&batch).unwrap()).unwrap();
        drop(db);
        assert!(matches!(Storage::open(&f.0, 0), Err(Error::Unsupported(_))));
        assert_eq!(fs::read(&f.0).unwrap(), original);
        assert!(fs::metadata(path).unwrap().len() > 0);
    }

    #[test]
    fn foreign_database_wal_is_rejected_without_modifying_file() {
        let f = Fixture::new();
        let db = Storage::create(&f.0, 0).unwrap();
        let original = fs::read(&f.0).unwrap();
        let header = Header {
            uuid: [99; 16],
            features: 0,
            catalog_root: 0,
            generation: 1,
            page_count: 2,
        };
        let batch = Batch {
            uuid: header.uuid,
            base_generation: 0,
            target_generation: 1,
            page_count: 2,
            catalog_root: 0,
            header_slot: 1,
            header: header.encode(),
            pages: vec![],
        };
        let path = wal_path(&f.0).unwrap();
        fs::write(path, opendb_wal::encode(&batch).unwrap()).unwrap();
        drop(db);
        let error = Storage::open(&f.0, 0)
            .err()
            .expect("foreign WAL must be rejected");
        assert!(
            matches!(error, Error::Corrupt(_)),
            "unexpected recovery error: {error:?}"
        );
        assert_eq!(fs::read(&f.0).unwrap(), original);
    }

    #[test]
    fn many_commits_read_latest_wal_pages_without_cache_or_main_file_writes() {
        let f = Fixture::new();
        let mut db = Storage::create(&f.0, 0).unwrap();
        let original = fs::read(&f.0).unwrap();
        for n in 0..64u8 {
            let pages = BTreeMap::from([
                (2, Page::new(2, 9, vec![n; 2000]).unwrap()),
                (3, Page::new(3, 9, vec![63 - n; 2000]).unwrap()),
            ]);
            db.commit_pages(&pages, 4, 0).unwrap();
            assert_eq!(db.read_page(2).unwrap().payload, vec![n; 2000]);
            assert_eq!(db.read_page(3).unwrap().payload, vec![63 - n; 2000]);
            assert_eq!(db.cached_pages(), 0);
        }
        assert_eq!(db.info().generation, 64);
        assert_eq!(fs::read(&f.0).unwrap(), original);
        assert!(fs::metadata(wal_path(&f.0).unwrap()).unwrap().len() > 0);
        drop(db); // No close/checkpoint: recovery must obtain every commit from WAL.
        for _ in 0..2 {
            let mut reopened = Storage::open(&f.0, 0).unwrap();
            assert_eq!(reopened.info().generation, 64);
            assert_eq!(reopened.info().page_count, 4);
            assert_eq!(reopened.read_page(2).unwrap().payload, vec![63; 2000]);
            assert_eq!(reopened.read_page(3).unwrap().payload, vec![0; 2000]);
        }
    }

    #[test]
    fn multi_commit_checkpoint_recovers_at_each_torn_page_and_header_boundary() {
        for stage in [
            "mid_page_write",
            "after_page_write",
            "after_data_write",
            "mid_header_write",
            "after_header_write",
            "after_header_sync",
            "mid_mirror_write",
            "after_mirror_sync",
            "before_wal_clear",
            "after_wal_clear",
        ] {
            let f = Fixture::new();
            drop(Storage::create(&f.0, 0).unwrap());
            let child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "recovery::tests::child_multi_commit_crash",
                ])
                .env("OPENDB_TEST_PATH", &f.0)
                .env("OPENDB_CRASH_STAGE", stage)
                .output()
                .unwrap();
            assert_eq!(
                child.status.code(),
                Some(86),
                "{stage}: {}",
                String::from_utf8_lossy(&child.stderr)
            );
            for _ in 0..2 {
                let mut db = Storage::open(&f.0, 0).unwrap();
                assert_eq!(db.info().generation, 32, "{stage}");
                assert_eq!(db.read_page(2).unwrap().payload, vec![31; 2000], "{stage}");
                assert_eq!(db.read_page(3).unwrap().payload, vec![32; 2000], "{stage}");
            }
        }
    }

    #[test]
    fn checkpoint_preserves_the_only_matching_physical_header_until_new_state_is_durable() {
        for older_other_header in [false, true] {
            for stage in ["mid_header_write", "after_header_write", "mid_mirror_write"] {
                let f = Fixture::new();
                let mut db = Storage::create(&f.0, 0).unwrap();
                if older_other_header {
                    db.allocate_page().unwrap();
                    db.sync().unwrap();
                }
                let base_generation = db.info().generation;
                drop(db);
                if !older_other_header {
                    let mut bytes = fs::read(&f.0).unwrap();
                    bytes[0] ^= 1; // slot 1 is the sole valid physical base.
                    fs::write(&f.0, bytes).unwrap();
                }
                let child = Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--ignored",
                        "--exact",
                        "recovery::tests::child_multi_commit_crash",
                    ])
                    .env("OPENDB_TEST_PATH", &f.0)
                    .env("OPENDB_CRASH_STAGE", stage)
                    .output()
                    .unwrap();
                assert_eq!(
                    child.status.code(),
                    Some(86),
                    "{older_other_header}/{stage}: {}",
                    String::from_utf8_lossy(&child.stderr)
                );
                for _ in 0..2 {
                    let mut db = Storage::open(&f.0, 0).unwrap_or_else(|error| {
                        panic!("only matching physical header lost: {older_other_header}/{stage}: {error}")
                    });
                    assert_eq!(db.info().generation, base_generation + 32);
                    assert_eq!(db.read_page(2).unwrap().payload, vec![31; 2000]);
                    assert_eq!(db.read_page(3).unwrap().payload, vec![32; 2000]);
                }
            }
        }
    }

    #[test]
    #[ignore = "crash subprocess helper"]
    fn child_multi_commit_crash() {
        let path = std::env::var_os("OPENDB_TEST_PATH").unwrap();
        let mut db = Storage::open(path, 0).unwrap();
        for n in 0..32u8 {
            db.commit_pages(
                &BTreeMap::from([
                    (2, Page::new(2, 9, vec![n; 2000]).unwrap()),
                    (3, Page::new(3, 9, vec![n + 1; 2000]).unwrap()),
                ]),
                4,
                0,
            )
            .unwrap();
        }
        db.checkpoint().unwrap();
        panic!("configured checkpoint crash stage not reached");
    }

    #[test]
    fn checksummed_invalid_chains_and_foreign_streams_are_retained_without_replay() {
        for case in [
            "gap",
            "missing_page",
            "duplicate",
            "foreign",
            "unsupported",
            "downgrade",
        ] {
            let f = Fixture::new();
            let db = Storage::create(&f.0, 0).unwrap();
            let original = fs::read(&f.0).unwrap();
            let base = db.header.clone();
            drop(db);
            let mut header = base.clone();
            header.generation = 1;
            header.page_count = 3;
            header.features = if case == "downgrade" { 2 } else { 0 };
            let first = Batch {
                uuid: header.uuid,
                base_generation: 0,
                target_generation: 1,
                page_count: 3,
                catalog_root: 0,
                header_slot: 1,
                header: header.encode(),
                pages: vec![(
                    2,
                    Page::new(2, 9, b"first".to_vec())
                        .unwrap()
                        .encode()
                        .unwrap(),
                )],
            };
            let mut second = first.clone();
            second.base_generation = if case == "gap" { 2 } else { 1 };
            second.target_generation = second.base_generation + 1;
            header.generation = second.target_generation;
            match case {
                "foreign" => {
                    header.uuid = [9; 16];
                    second.uuid = header.uuid;
                }
                "missing_page" => {
                    header.page_count = 4;
                    second.page_count = 4;
                }
                "duplicate" => {
                    second.pages.push(second.pages[0]);
                }
                "unsupported" => header.features = 32,
                "downgrade" => header.features = 0,
                _ => {}
            }
            second.header = header.encode();
            let mut bytes = opendb_wal::encode_stream_header(&base.encode());
            for batch in [first, second] {
                bytes.extend_from_slice(
                    &opendb_wal::wrap_frame(&opendb_wal::encode(&batch).unwrap()).unwrap(),
                );
            }
            let path = wal_path(&f.0).unwrap();
            fs::write(&path, &bytes).unwrap();
            assert!(Storage::open(&f.0, 0).is_err(), "{case}");
            assert_eq!(fs::read(&f.0).unwrap(), original, "{case}");
            assert_eq!(fs::read(path).unwrap(), bytes, "{case}");
        }
    }

    #[test]
    fn threshold_checkpoint_bounds_wal_and_raw_mutations_do_not_resurrect_old_images() {
        let f = Fixture::new();
        let mut db = Storage::create(&f.0, 0).unwrap();
        let rounds =
            u8::try_from(crate::WAL_CHECKPOINT_BYTES / (128 * (PAGE_SIZE + 8)) + 3).unwrap();
        for n in 0..rounds {
            let pages = (2..130)
                .map(|id| (id, Page::new(id, 9, vec![n; 2000]).unwrap()))
                .collect();
            db.commit_pages(&pages, 130, 0).unwrap();
            assert!(
                fs::metadata(wal_path(&f.0).unwrap()).unwrap().len()
                    <= crate::WAL_CHECKPOINT_BYTES as u64
            );
        }
        let physical = fs::read(&f.0).unwrap();
        let header = Header::decode(physical[..PAGE_SIZE].try_into().unwrap()).unwrap();
        assert!(header.generation > 0 && header.generation < db.info().generation);
        for id in 2..130 {
            assert_eq!(db.read_page(id).unwrap().payload, vec![rounds - 1; 2000]);
        }
        db.write_page(&Page::new(2, 9, b"raw replacement".to_vec()).unwrap())
            .unwrap();
        let extra = db.allocate_page().unwrap();
        assert_eq!(extra, 130);
        db.set_catalog_root(3).unwrap();
        db.sync().unwrap();
        drop(db);
        let mut reopened = Storage::open(&f.0, 0).unwrap();
        assert_eq!(reopened.info().catalog_root, 3);
        assert_eq!(reopened.info().page_count, 131);
        assert_eq!(reopened.read_page(2).unwrap().payload, b"raw replacement");
        assert_eq!(
            reopened.read_page(129).unwrap().payload,
            vec![rounds - 1; 2000]
        );
    }

    #[test]
    fn incomplete_append_preserves_all_preceding_commits() {
        for tail_bytes in [0, 7, 27, 28, 80, 4096, 8000] {
            let f = Fixture::new();
            let mut db = Storage::create(&f.0, 0).unwrap();
            for n in 0..3u8 {
                db.commit_pages(
                    &BTreeMap::from([(2, Page::new(2, 9, vec![n]).unwrap())]),
                    3,
                    0,
                )
                .unwrap();
            }
            let mut target = db.header.clone();
            target.generation += 1;
            let batch = Batch {
                uuid: target.uuid,
                base_generation: 3,
                target_generation: 4,
                page_count: 3,
                catalog_root: 0,
                header_slot: 1 - db.active_header,
                header: target.encode(),
                pages: vec![(
                    2,
                    Page::new(2, 9, b"uncommitted".to_vec())
                        .unwrap()
                        .encode()
                        .unwrap(),
                )],
            };
            let frame = opendb_wal::wrap_frame(&opendb_wal::encode(&batch).unwrap()).unwrap();
            assert!(tail_bytes < frame.len());
            let path = db.wal_path.clone();
            drop(db);
            let mut wal = OpenOptions::new().append(true).open(&path).unwrap();
            wal.write_all(&frame[..tail_bytes]).unwrap();
            wal.sync_all().unwrap();
            drop(wal);
            let mut reopened = Storage::open(&f.0, 0).unwrap();
            assert_eq!(reopened.info().generation, 3, "tail {tail_bytes}");
            assert_eq!(reopened.read_page(2).unwrap().payload, vec![2]);
        }
    }

    #[test]
    fn corruption_of_an_earlier_commit_is_rejected_before_any_replay() {
        let f = Fixture::new();
        let mut db = Storage::create(&f.0, 0).unwrap();
        let original = fs::read(&f.0).unwrap();
        for n in 0..3u8 {
            db.commit_pages(
                &BTreeMap::from([(2, Page::new(2, 9, vec![n]).unwrap())]),
                3,
                0,
            )
            .unwrap();
        }
        let path = db.wal_path.clone();
        drop(db);
        let mut bytes = fs::read(&path).unwrap();
        bytes[opendb_wal::STREAM_HEADER_SIZE + opendb_wal::ENVELOPE_SIZE + 100] ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert!(matches!(Storage::open(&f.0, 0), Err(Error::Corrupt(_))));
        assert_eq!(fs::read(&f.0).unwrap(), original);
        assert_eq!(fs::read(path).unwrap(), bytes);
    }

    #[test]
    fn checkpoint_validates_uncached_wal_and_poisoning_preserves_recovery_evidence() {
        let f = Fixture::new();
        let mut db = Storage::create(&f.0, 4).unwrap();
        db.commit_pages(
            &BTreeMap::from([(2, Page::new(2, 9, b"cached".to_vec()).unwrap())]),
            3,
            0,
        )
        .unwrap();
        let original = fs::read(&f.0).unwrap();
        let mut bytes = fs::read(&db.wal_path).unwrap();
        let index = db.wal.as_ref().unwrap().pages[&2] as usize + 40;
        bytes[index] ^= 1;
        fs::write(&db.wal_path, &bytes).unwrap();
        assert_eq!(db.read_page(2).unwrap().payload, b"cached");
        assert!(matches!(db.checkpoint(), Err(Error::Corrupt(_))));
        assert!(db.read_page(2).is_err());
        assert_eq!(fs::read(&f.0).unwrap(), original);
        assert_eq!(fs::read(&db.wal_path).unwrap(), bytes);
    }

    #[test]
    fn multi_commit_replay_handles_new_header_persisted_before_any_data_pages() {
        let f = Fixture::new();
        let mut db = Storage::create(&f.0, 0).unwrap();
        for n in 0..3u8 {
            db.commit_pages(
                &BTreeMap::from([
                    (2, Page::new(2, 9, vec![n; 1000]).unwrap()),
                    (3, Page::new(3, 9, vec![n + 1; 1000]).unwrap()),
                ]),
                4,
                0,
            )
            .unwrap();
        }
        let target = db.header.encode();
        let slot = db.active_header as usize;
        drop(db);
        let mut physical = fs::read(&f.0).unwrap();
        assert_eq!(physical.len(), 2 * PAGE_SIZE);
        physical[slot * PAGE_SIZE..(slot + 1) * PAGE_SIZE].copy_from_slice(&target);
        fs::write(&f.0, &physical).unwrap();
        for _ in 0..2 {
            let mut db = Storage::open(&f.0, 0).unwrap();
            assert_eq!(db.info().generation, 3);
            assert_eq!(db.read_page(2).unwrap().payload, vec![2; 1000]);
            assert_eq!(db.read_page(3).unwrap().payload, vec![3; 1000]);
        }
    }
}
