//! Page storage, exclusive ownership, bounded cache and durable multi-commit redo.
//! Raw PageStore replacements are nontransactional; commit_pages is the WAL boundary.

mod backup;
mod format;
mod recovery;
use format::Header;
pub use format::{FORMAT_VERSION, MAX_PAYLOAD, PAGE_HEADER_SIZE, PAGE_SIZE, Page};
use opendb_common::{Error, PageId, Result};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fs::{File, OpenOptions, TryLockError},
    io::{Read, Seek, SeekFrom, Write},
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
};

/// Checkpoint before the next commit would exceed this size. A single larger
/// transaction is allowed within the hard 64 MiB stream limit.
pub const WAL_CHECKPOINT_BYTES: usize = 32 * 1024 * 1024;

pub trait PageStore {
    fn read_page(&mut self, id: PageId) -> Result<Page>;
    /// Sequential cursors may avoid admitting one-use pages into the lookup
    /// cache. The default preserves owned-read behavior for other stores.
    fn read_scan_page(&mut self, id: PageId) -> Result<Page> {
        self.read_page(id)
    }
    /// Read through a scoped immutable borrow. The callback cannot retain the
    /// page; implementations preserve the same validation/cache semantics.
    fn with_page<R>(&mut self, id: PageId, visitor: impl FnOnce(&Page) -> Result<R>) -> Result<R>
    where
        Self: Sized,
    {
        visitor(&self.read_page(id)?)
    }
    fn write_page(&mut self, page: &Page) -> Result<()>;
    /// Transfers an owned page when the store can retain it without a copy.
    /// The default preserves the exact borrowed-write contract.
    fn write_owned_page(&mut self, page: Page) -> Result<()> {
        self.write_page(&page)
    }
    fn allocate_page(&mut self) -> Result<PageId>;
    fn sync(&mut self) -> Result<()>;
}

#[derive(Clone, Debug)]
pub struct DatabaseInfo {
    pub uuid: [u8; 16],
    pub feature_flags: u64,
    pub catalog_root: PageId,
    pub generation: u64,
    /// Includes the two reserved metadata pages.
    pub page_count: u64,
    pub format_version: u32,
    pub page_size: usize,
}

pub struct Storage {
    file: LockedFile,
    header: Header,
    active_header: u64,
    cache: HashMap<PageId, Page>,
    lru: VecDeque<PageId>,
    capacity: usize,
    poisoned: bool,
    wal_path: PathBuf,
    wal_directory_synced: bool,
    wal: Option<recovery::WalState>,
}

// Closing a File alone may retain a flock while another thread's forked child
// still holds the inherited open-file description before exec. Explicit unlock
// releases ownership at every exit, including validation/open error paths.
struct LockedFile(File);
impl LockedFile {
    fn acquire(file: File) -> Result<Self> {
        lock(&file)?;
        Ok(Self(file))
    }
}
impl Deref for LockedFile {
    type Target = File;
    fn deref(&self) -> &File {
        &self.0
    }
}
impl DerefMut for LockedFile {
    fn deref_mut(&mut self) -> &mut File {
        &mut self.0
    }
}
impl Drop for LockedFile {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

impl Storage {
    /// Fails if the path exists; never truncates an existing file.
    pub fn create(path: impl AsRef<Path>, cache_pages: usize) -> Result<Self> {
        let uuid = new_uuid()?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path.as_ref())?;
        let mut file = LockedFile::acquire(file)?;
        let header = Header {
            uuid,
            features: 0,
            catalog_root: 0,
            generation: 0,
            page_count: 2,
        };
        file.write_all(&header.encode())?;
        file.write_all(&header.encode())?;
        file.sync_all()?;
        #[cfg(unix)]
        {
            let parent = path
                .as_ref()
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            File::open(parent)?.sync_all()?;
        }
        let wal_path = recovery::wal_path(path.as_ref())?;
        Ok(Self::from_parts(file, header, 0, cache_pages, wal_path))
    }

    /// Opens an existing database with an exclusive OS file lock.
    pub fn open(path: impl AsRef<Path>, cache_pages: usize) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path.as_ref())?;
        let mut file = LockedFile::acquire(file)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if file.metadata()?.nlink() != 1 {
                return Err(Error::Unsupported(
                    "hard-linked databases cannot safely locate a unique WAL".into(),
                ));
            }
        }
        let wal_path = recovery::wal_path(path.as_ref())?;
        recovery::recover(&mut file, &wal_path)?;
        let mut headers = Vec::new();
        for slot in 0..2 {
            let mut bytes = [0; PAGE_SIZE];
            file.seek(SeekFrom::Start(slot * PAGE_SIZE as u64))?;
            match file.read_exact(&mut bytes) {
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => continue,
                Err(e) => return Err(e.into()),
                Ok(()) => {}
            }
            {
                match Header::decode(&bytes) {
                    Ok(header) => headers.push((slot, header)),
                    // Never fall back over a valid but unsupported format.
                    Err(e @ Error::Unsupported(_)) => return Err(e),
                    Err(_) => {}
                }
            }
        }
        if headers.len() == 2
            && (headers[0].1.uuid != headers[1].1.uuid
                || (headers[0].1.generation == headers[1].1.generation
                    && headers[0].1 != headers[1].1))
        {
            return Err(Error::Corrupt("inconsistent superblocks".into()));
        }
        let (active, header) = headers
            .into_iter()
            .max_by_key(|(_, h)| h.generation)
            .ok_or_else(|| Error::Corrupt("no valid superblock".into()))?;
        if file.metadata()?.len() < header.page_count * PAGE_SIZE as u64 {
            return Err(Error::Corrupt(
                "file is shorter than committed page count".into(),
            ));
        }
        Ok(Self::from_parts(
            file,
            header,
            active,
            cache_pages,
            wal_path,
        ))
    }

    fn from_parts(
        file: LockedFile,
        header: Header,
        active_header: u64,
        capacity: usize,
        wal_path: PathBuf,
    ) -> Self {
        Self {
            file,
            header,
            active_header,
            cache: HashMap::new(),
            lru: VecDeque::new(),
            capacity,
            poisoned: false,
            wal_path,
            wal_directory_synced: false,
            wal: None,
        }
    }

    pub fn info(&self) -> DatabaseInfo {
        DatabaseInfo {
            uuid: self.header.uuid,
            feature_flags: self.header.features | u64::from(self.header.catalog_root != 0),
            catalog_root: self.header.catalog_root,
            generation: self.header.generation,
            page_count: self.header.page_count,
            format_version: FORMAT_VERSION,
            page_size: PAGE_SIZE,
        }
    }

    pub fn cached_pages(&self) -> usize {
        self.cache.len()
    }

    /// Synchronizes and publishes a no-steal redo batch, deferring checkpoint.
    /// Any failure after
    /// WAL publication has uncertain commit status: drop and reopen to recover.
    pub fn commit_pages(
        &mut self,
        pages: &BTreeMap<PageId, Page>,
        page_count: u64,
        catalog_root: PageId,
    ) -> Result<()> {
        self.commit_pages_with_features(pages, page_count, catalog_root, self.header.features)
    }
    /// Extension flags are monotonic. An older engine must reject required
    /// capabilities before recovering or opening a newer logical format.
    pub fn commit_pages_with_features(
        &mut self,
        pages: &BTreeMap<PageId, Page>,
        page_count: u64,
        catalog_root: PageId,
        features: u64,
    ) -> Result<()> {
        self.commit_page_map(pages, page_count, catalog_root, features)
    }
    /// Same commit protocol, borrowing the statement-savepoint page map directly.
    pub fn commit_shared_pages_with_features(
        &mut self,
        pages: &BTreeMap<PageId, std::sync::Arc<Page>>,
        page_count: u64,
        catalog_root: PageId,
        features: u64,
    ) -> Result<()> {
        self.commit_page_map(pages, page_count, catalog_root, features)
    }
    fn commit_page_map<P: std::borrow::Borrow<Page>>(
        &mut self,
        pages: &BTreeMap<PageId, P>,
        page_count: u64,
        catalog_root: PageId,
        features: u64,
    ) -> Result<()> {
        self.healthy()?;
        if features & !30 != 0 || features & self.header.features != self.header.features {
            return Err(Error::Invalid(
                "unsupported or downgraded file features".into(),
            ));
        }
        if page_count < self.header.page_count
            || page_count.checked_mul(PAGE_SIZE as u64).is_none()
            || (catalog_root != 0 && (catalog_root < 2 || catalog_root >= page_count))
        {
            return Err(Error::Invalid("invalid commit metadata".into()));
        }
        let generation = self
            .header
            .generation
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("metadata generation exhausted".into()))?;
        for id in self.header.page_count..page_count {
            if !pages.contains_key(&id) {
                return Err(Error::Invalid("new page missing from commit".into()));
            }
        }
        let mut images = Vec::with_capacity(pages.len());
        for (id, page) in pages {
            let page: &Page = page.borrow();
            if *id != page.id || *id < 2 || *id >= page_count {
                return Err(Error::Invalid("commit page outside allocated range".into()));
            }
            images.push((*id, page.encode()?));
        }
        let header = Header {
            features,
            generation,
            page_count,
            catalog_root,
            ..self.header.clone()
        };
        let slot = 1 - self.active_header;
        let batch = opendb_wal::Batch {
            uuid: header.uuid,
            base_generation: self.header.generation,
            target_generation: generation,
            page_count,
            catalog_root,
            header_slot: slot,
            header: header.encode(),
            pages: images,
        };
        let bytes = opendb_wal::encode_wrapped(&batch)?;
        if self
            .wal
            .as_ref()
            .is_some_and(|wal| wal.bytes + bytes.len() > WAL_CHECKPOINT_BYTES)
        {
            self.flush_wal()?;
        }
        if let Err(e) = recovery::append(
            &self.wal_path,
            &mut self.wal,
            &self.header,
            &batch,
            &bytes,
            &mut self.wal_directory_synced,
        ) {
            self.poisoned = true;
            self.cache.clear();
            self.lru.clear();
            return Err(e);
        }
        self.header = header;
        self.active_header = slot;
        for page in pages.values() {
            self.remember_borrowed(page.borrow());
        }
        Ok(())
    }

    /// Removes only an empty checkpointed WAL, while the database lock is held.
    pub fn checkpoint(&mut self) -> Result<()> {
        self.healthy()?;
        self.flush_wal()?;
        self.sync()?;
        let bytes = self.header.encode();
        if let Err(error) = self
            .put(1 - self.active_header, &bytes)
            .and_then(|()| self.file.sync_all().map_err(Error::from))
        {
            self.poisoned = true;
            return Err(error);
        }
        self.wal_directory_synced = false;
        recovery::remove_empty_wal(&self.wal_path)
    }

    fn flush_wal(&mut self) -> Result<()> {
        if let Some(wal) = &mut self.wal {
            if let Err(error) = recovery::checkpoint(&mut self.file, wal, &self.header) {
                self.poisoned = true;
                self.cache.clear();
                self.lru.clear();
                return Err(error);
            }
            self.wal = None;
        }
        Ok(())
    }

    pub fn healthy(&self) -> Result<()> {
        if self.poisoned {
            Err(Error::Invalid(
                "storage requires reopen after write failure".into(),
            ))
        } else {
            Ok(())
        }
    }

    /// Publishes the first catalog page. This metadata change is not transactional yet.
    pub fn set_catalog_root(&mut self, root: PageId) -> Result<()> {
        self.check_id(root)?;
        self.flush_wal()?;
        let mut header = self.header.clone();
        header.catalog_root = root;
        header.generation = header
            .generation
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("metadata generation exhausted".into()))?;
        let slot = 1 - self.active_header;
        let result = (|| {
            self.file.sync_all()?;
            self.put(slot, &header.encode())?;
            self.file.sync_all()?;
            Ok(())
        })();
        if let Err(e) = result {
            self.poisoned = true;
            return Err(e);
        }
        self.header = header;
        self.active_header = slot;
        Ok(())
    }

    fn check_id(&self, id: PageId) -> Result<()> {
        if self.poisoned {
            return Err(Error::Invalid(
                "storage requires reopen after write failure".into(),
            ));
        }
        if id < 2 || id >= self.header.page_count {
            return Err(Error::Invalid(format!(
                "page {id} is outside allocated range"
            )));
        }
        Ok(())
    }

    fn cache_admits(&self, page: &Page) -> bool {
        // Immutable column chunks/manifests have a separate decoded-data cache.
        // Snapshot-list metadata (kind 8) remains eligible for raw-page caching.
        self.capacity != 0 && !matches!(page.kind, 6 | 7)
    }
    fn forget(&mut self, id: PageId) {
        if self.cache.remove(&id).is_some() {
            self.lru.retain(|cached| *cached != id);
        }
    }
    fn remember_borrowed(&mut self, page: &Page) {
        if self.cache_admits(page) {
            self.remember(page.clone());
        } else {
            // Public raw replacements may change a cached page's kind.
            self.forget(page.id);
        }
    }
    fn remember(&mut self, page: Page) {
        if !self.cache_admits(&page) {
            self.forget(page.id);
            return;
        }
        self.lru.retain(|id| *id != page.id);
        if !self.cache.contains_key(&page.id)
            && self.cache.len() == self.capacity
            && let Some(id) = self.lru.pop_front()
        {
            self.cache.remove(&id);
        }
        self.lru.push_back(page.id);
        self.cache.insert(page.id, page);
    }

    // Callers validate the page ID/handle first. This shared loader retains
    // the full WAL and physical image validation of the owned-read path.
    fn load_uncached_page(&mut self, id: PageId) -> Result<Page> {
        if let Some(wal) = &mut self.wal
            && let Some(page) = wal.read_page(id)?
        {
            return Ok(page);
        }
        let mut bytes = [0; PAGE_SIZE];
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file.read_exact_at(&mut bytes, id * PAGE_SIZE as u64)?;
        }
        #[cfg(not(unix))]
        {
            self.file.seek(SeekFrom::Start(id * PAGE_SIZE as u64))?;
            self.file.read_exact(&mut bytes)?;
        }
        let page = Page::decode(bytes, id)?;
        Ok(page)
    }

    fn put(&mut self, id: PageId, bytes: &[u8; PAGE_SIZE]) -> Result<()> {
        self.file.seek(SeekFrom::Start(id * PAGE_SIZE as u64))?;
        self.file.write_all(bytes)?;
        Ok(())
    }
}

impl PageStore for Storage {
    fn read_scan_page(&mut self, id: PageId) -> Result<Page> {
        self.check_id(id)?;
        if let Some(page) = self.cache.get(&id) {
            // A sequential hit must not promote a one-use page over lookups.
            return Ok(page.clone());
        }
        self.load_uncached_page(id)
    }
    fn with_page<R>(&mut self, id: PageId, visitor: impl FnOnce(&Page) -> Result<R>) -> Result<R> {
        self.check_id(id)?;
        if let Some(page) = self.cache.get(&id) {
            self.lru.retain(|cached| *cached != id);
            self.lru.push_back(id);
            return visitor(page);
        }
        let page = self.load_uncached_page(id)?;
        if !self.cache_admits(&page) {
            return visitor(&page);
        }
        self.remember(page);
        visitor(self.cache.get(&id).expect("inserted validated page"))
    }
    fn read_page(&mut self, id: PageId) -> Result<Page> {
        self.check_id(id)?;
        if let Some(page) = self.cache.get(&id).cloned() {
            // The cached bytes are already present; only advance recency.
            // Re-inserting a cloned Page would allocate/copy its payload again.
            self.lru.retain(|cached| *cached != id);
            self.lru.push_back(id);
            return Ok(page);
        }
        let page = self.load_uncached_page(id)?;
        self.remember_borrowed(&page);
        Ok(page)
    }

    /// Writes through to the OS. Call sync() for an explicit durability boundary.
    fn write_page(&mut self, page: &Page) -> Result<()> {
        self.check_id(page.id)?;
        let bytes = page.encode()?;
        self.flush_wal()?;
        if let Err(e) = self.put(page.id, &bytes) {
            self.poisoned = true;
            self.cache.clear();
            self.lru.clear();
            return Err(e);
        }
        self.remember_borrowed(page);
        Ok(())
    }

    fn allocate_page(&mut self) -> Result<PageId> {
        if self.poisoned {
            return Err(Error::Invalid(
                "storage requires reopen after write failure".into(),
            ));
        }
        self.flush_wal()?;
        let id = self.header.page_count;
        let count = id
            .checked_add(1)
            .filter(|n| n.checked_mul(PAGE_SIZE as u64).is_some())
            .ok_or_else(|| Error::Invalid("file size limit reached".into()))?;
        let generation = self
            .header
            .generation
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("metadata generation exhausted".into()))?;
        let page = Page::new(id, 0, Vec::new())?;
        let header = Header {
            page_count: count,
            generation,
            ..self.header.clone()
        };
        let slot = 1 - self.active_header;
        let result = (|| {
            self.put(id, &page.encode()?)?;
            // The page must be durable before metadata references it.
            self.file.sync_all()?;
            self.put(slot, &header.encode())?;
            self.file.sync_all()?;
            Ok(())
        })();
        if let Err(e) = result {
            self.poisoned = true;
            return Err(e);
        }
        self.header = header;
        self.active_header = slot;
        self.remember(page);
        Ok(id)
    }

    fn sync(&mut self) -> Result<()> {
        if self.poisoned {
            return Err(Error::Invalid(
                "storage requires reopen after write failure".into(),
            ));
        }
        self.flush_wal()?;
        if let Err(e) = self.file.sync_all() {
            self.poisoned = true;
            return Err(e.into());
        }
        Ok(())
    }
}

fn lock(file: &File) -> Result<()> {
    match file.try_lock() {
        Ok(()) => Ok(()),
        Err(TryLockError::WouldBlock) => Err(Error::Locked),
        Err(TryLockError::Error(e)) => Err(e.into()),
    }
}

#[cfg(unix)]
fn new_uuid() -> Result<[u8; 16]> {
    let mut uuid = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut uuid)?;
    uuid[6] = (uuid[6] & 0x0f) | 0x40;
    uuid[8] = (uuid[8] & 0x3f) | 0x80;
    Ok(uuid)
}

#[cfg(not(unix))]
fn new_uuid() -> Result<[u8; 16]> {
    Err(Error::Unsupported(
        "database creation currently requires Unix OS entropy".into(),
    ))
}

#[cfg(all(test, unix))]
mod ownership_tests {
    use super::*;
    use std::process::{Command, Stdio};

    #[test]
    fn close_releases_lock_even_when_child_inherits_file_description() {
        let suffix: String = new_uuid()
            .unwrap()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let path = std::env::temp_dir().join(format!("opendb-inherited-{suffix}.odb"));
        let db = Storage::create(&path, 0).unwrap();
        // Reproduce the fork-before-exec interval deterministically by mapping
        // the same open-file description into an idle child's stdout.
        let mut command = Command::new("/bin/sh");
        command
            .args(["-c", "read -r ignored"])
            .stdin(Stdio::piped())
            .stdout(db.file.try_clone().unwrap())
            .stderr(Stdio::null());
        let mut child = command.spawn().unwrap();
        drop(command);
        drop(db);
        let reopened = Storage::open(&path, 0);
        drop(child.stdin.take());
        child.wait().unwrap();
        let error = reopened.err();
        std::fs::remove_file(path).unwrap();
        assert!(
            error.is_none(),
            "closing owner retained inherited lock: {error:?}"
        );
    }
}

#[cfg(test)]
mod borrowed_page_tests {
    use super::*;
    #[test]
    fn borrowed_cache_reads_preserve_lru_errors_and_allocation() {
        let path = std::env::temp_dir().join(format!("opendb-borrow-cache-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut db = Storage::create(&path, 2).unwrap();
        let pages = (2..5)
            .map(|id| (id, Page::new(id, 9, vec![id as u8; 64]).unwrap()))
            .collect();
        db.commit_pages(&pages, 5, 0).unwrap();
        let pointer = db.cache[&3].payload.as_ptr();
        db.with_page(3, |page| {
            assert_eq!(page.payload.as_ptr(), pointer);
            assert_eq!(page.payload, vec![3; 64]);
            Ok(())
        })
        .unwrap();
        assert_eq!(db.lru.back(), Some(&3));
        assert!(
            db.with_page(4, |_| Err::<(), _>(Error::Invalid("visitor".into())))
                .is_err()
        );
        assert_eq!(db.lru.back(), Some(&4));
        assert_eq!(
            db.with_page(2, |page| Ok(page.payload.clone())).unwrap(),
            vec![2; 64]
        );
        assert!(!db.cache.contains_key(&3));
        let missed = db.with_page(3, |page| Ok(page.payload.as_ptr())).unwrap();
        assert_eq!(missed, db.cache[&3].payload.as_ptr());
        let mut called = false;
        assert!(
            db.with_page(1, |_| {
                called = true;
                Ok(())
            })
            .is_err()
        );
        assert!(!called);
        db.checkpoint().unwrap();
        drop(db);
        let mut uncached = Storage::open(&path, 0).unwrap();
        assert_eq!(
            uncached
                .with_page(3, |page| Ok(page.payload.clone()))
                .unwrap(),
            vec![3; 64]
        );
        assert!(uncached.cache.is_empty());
        drop(uncached);
        let mut file = OpenOptions::new().write(true).open(&path).unwrap();
        file.seek(SeekFrom::Start(3 * PAGE_SIZE as u64 + 64))
            .unwrap();
        file.write_all(&[0xff]).unwrap();
        drop(file);
        let mut damaged = Storage::open(&path, 2).unwrap();
        let mut visited = false;
        assert!(
            damaged
                .with_page(3, |_| {
                    visited = true;
                    Ok(())
                })
                .is_err()
        );
        assert!(!visited);
        drop(damaged);
        let wal_path = recovery::wal_path(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        let _ = std::fs::remove_file(wal_path);
    }
}

#[cfg(test)]
mod scan_admission_tests {
    use super::*;
    #[test]
    fn scans_preserve_hot_lru_and_kind_replacements_never_return_stale_or_unchecked_pages() {
        let path =
            std::env::temp_dir().join(format!("opendb-scan-admission-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut db = Storage::create(&path, 2).unwrap();
        let pages = (2..76)
            .map(|id| {
                (
                    id,
                    Page::new(
                        id,
                        match id {
                            4 => 6,
                            5 => 7,
                            _ => 9,
                        },
                        vec![id as u8; 32],
                    )
                    .unwrap(),
                )
            })
            .collect();
        db.commit_pages(&pages, 76, 0).unwrap();
        db.read_page(2).unwrap();
        db.read_page(3).unwrap();
        assert_eq!(db.lru.iter().copied().collect::<Vec<_>>(), vec![2, 3]);
        for id in 4..76 {
            assert_eq!(db.read_scan_page(id).unwrap().payload, vec![id as u8; 32]);
        }
        assert_eq!(db.lru.iter().copied().collect::<Vec<_>>(), vec![2, 3]);
        db.read_scan_page(2).unwrap();
        assert_eq!(db.lru.front(), Some(&2));
        for id in [4, 5] {
            assert_eq!(
                db.with_page(id, |page| Ok(page.payload.clone())).unwrap(),
                vec![id as u8; 32]
            );
            assert!(!db.cache.contains_key(&id));
        }
        db.read_page(2).unwrap();
        assert_eq!(db.lru.back(), Some(&2));
        let update = BTreeMap::from([(2, Page::new(2, 6, vec![99; 32]).unwrap())]);
        db.commit_pages(&update, 76, 0).unwrap();
        assert!(!db.cache.contains_key(&2));
        assert_eq!(db.read_page(2).unwrap().payload, vec![99; 32]);
        assert!(!db.cache.contains_key(&2));
        assert_eq!(
            db.with_page(2, |page| Ok(page.payload.clone())).unwrap(),
            vec![99; 32]
        );
        let update = BTreeMap::from([(2, Page::new(2, 9, vec![100; 32]).unwrap())]);
        db.commit_pages(&update, 76, 0).unwrap();
        assert_eq!(db.cache[&2].payload, vec![100; 32]);
        db.checkpoint().unwrap();
        drop(db);
        let mut zero = Storage::open(&path, 0).unwrap();
        assert_eq!(zero.read_scan_page(4).unwrap().payload, vec![4; 32]);
        assert_eq!(zero.cached_pages(), 0);
        drop(zero);
        let mut file = OpenOptions::new().write(true).open(&path).unwrap();
        file.seek(SeekFrom::Start(6 * PAGE_SIZE as u64 + 64))
            .unwrap();
        file.write_all(&[255]).unwrap();
        drop(file);
        let mut damaged = Storage::open(&path, 2).unwrap();
        assert!(matches!(damaged.read_scan_page(6), Err(Error::Corrupt(_))));
        assert!(matches!(damaged.read_page(6), Err(Error::Corrupt(_))));
        let mut called = false;
        assert!(
            damaged
                .with_page(6, |_| {
                    called = true;
                    Ok(())
                })
                .is_err()
        );
        assert!(!called);
        assert_eq!(damaged.read_page(2).unwrap().payload, vec![100; 32]);
        drop(damaged);
        let wal = recovery::wal_path(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        let _ = std::fs::remove_file(wal);
    }
}
