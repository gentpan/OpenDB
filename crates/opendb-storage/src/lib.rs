#![deny(unsafe_code)]
//! Page storage, exclusive ownership, bounded cache and durable multi-commit redo.
//! Raw PageStore replacements are nontransactional; commit_pages is the WAL boundary.

mod backup;
mod crypto;
mod format;
mod mmap;
mod recovery;
mod snapshot;
pub use crypto::EncryptionKey;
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
/// transaction is allowed within the hard 512 MiB stream limit.
pub const WAL_CHECKPOINT_BYTES: usize = 32 * 1024 * 1024;

/// WAL and commit durability policy.
///
/// Matches SQLite semantics while defaulting to strict hardware durability:
/// - `Full`: macOS `F_FULLFSYNC` / OS full hardware flush on every WAL commit and checkpoint.
/// - `Fsync`: POSIX `fsync()` on macOS (matching SQLite `synchronous=FULL, fullfsync=OFF`) / `sync_data()` elsewhere.
/// - `Normal`: skip per-commit WAL syncs, syncing cleanly on WAL checkpoints (matching SQLite WAL `synchronous=NORMAL`).
/// - `Off`: skip OS flush calls entirely for maximum ingestion throughput without power-loss durability.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SyncMode {
    #[default]
    Full,
    Fsync,
    Normal,
    Off,
}

/// Configuration options for opening or creating a page store.
#[derive(Clone, Debug, Default)]
pub struct StorageOptions {
    pub cache_pages: usize,
    pub busy_timeout: std::time::Duration,
    pub encryption: Option<EncryptionKey>,
    pub sync_mode: SyncMode,
    pub wal_checkpoint_bytes: Option<usize>,
}

impl StorageOptions {
    pub fn new(cache_pages: usize) -> Self {
        Self {
            cache_pages,
            busy_timeout: std::time::Duration::ZERO,
            encryption: None,
            sync_mode: SyncMode::Full,
            wal_checkpoint_bytes: None,
        }
    }

    pub fn with_busy_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.busy_timeout = timeout;
        self
    }

    pub fn with_encryption(mut self, key: EncryptionKey) -> Self {
        self.encryption = Some(key);
        self
    }

    pub fn with_sync_mode(mut self, sync_mode: SyncMode) -> Self {
        self.sync_mode = sync_mode;
        self
    }

    pub fn with_wal_checkpoint_bytes(mut self, bytes: usize) -> Self {
        self.wal_checkpoint_bytes = Some(bytes);
        self
    }
}

pub trait PageStore {
    fn read_page(&mut self, id: PageId) -> Result<Page>;
    /// Sequential cursors may avoid admitting one-use pages into the lookup
    /// cache. The default preserves owned-read behavior for other stores.
    fn read_scan_page(&mut self, id: PageId) -> Result<Page> {
        self.read_page(id)
    }
    /// Read multiple pages, coalescing contiguous uncached on-disk runs when
    /// supported while preserving exact validation and WAL/snapshot precedence.
    fn read_pages_batch(&mut self, ids: &[PageId]) -> Result<Vec<Page>> {
        let mut out = Vec::with_capacity(ids.len());
        for &id in ids {
            out.push(self.read_scan_page(id)?);
        }
        Ok(out)
    }
    /// Read through a scoped immutable borrow. The callback cannot retain the
    /// page; implementations preserve the same validation/cache semantics.
    fn with_page<R>(&mut self, id: PageId, visitor: impl FnOnce(&Page) -> Result<R>) -> Result<R>
    where
        Self: Sized,
    {
        visitor(&self.read_page(id)?)
    }
    /// Read through a scoped immutable borrow yielding `(kind, payload)` without
    /// admitting the page into the lookup cache or cloning payload bytes.
    fn with_point_page<R>(
        &mut self,
        id: PageId,
        visitor: impl FnOnce(u16, &[u8]) -> Result<R>,
    ) -> Result<R>
    where
        Self: Sized,
    {
        self.with_page(id, |page| visitor(page.kind, &page.payload))
    }
    /// Read an owned page for single-row lookups without admitting it into the
    /// lookup cache.
    fn read_point_page(&mut self, id: PageId) -> Result<Page> {
        self.read_scan_page(id)
    }
    fn write_page(&mut self, page: &Page) -> Result<()>;
    /// Transfers an owned page when the store can retain it without a copy.
    /// The default preserves the exact borrowed-write contract.
    fn write_owned_page(&mut self, page: Page) -> Result<()> {
        self.write_page(&page)
    }
    fn allocate_page(&mut self) -> Result<PageId>;
    fn sync(&mut self) -> Result<()>;
    /// True when the backing store already validates a page-level checksum
    /// (`ODBPAGE1` CRC32C) before delivering page payloads.
    fn verifies_page_checksums(&self) -> bool {
        false
    }
    fn has_zero_copy_store(&self) -> bool {
        false
    }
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
    // Dropped before `file` so read-only mmap always munmaps while LockedFile holds flock.
    mmap: Option<std::sync::Arc<mmap::ReadOnlyMmap>>,
    file: Option<LockedFile>,
    memory: Option<Vec<std::sync::Arc<Page>>>,
    header: Header,
    active_header: u64,
    cache: HashMap<PageId, Page>,
    lru: VecDeque<PageId>,
    capacity: usize,
    poisoned: bool,
    wal_path: PathBuf,
    wal_directory_synced: bool,
    wal: Option<recovery::WalState>,
    wal_encode_buf: Vec<u8>,
    wal_checkpoint_bytes: usize,
    sync_mode: SyncMode,
    cipher: Option<std::sync::Arc<crypto::PageCipher>>,
    read_view: Option<std::sync::Arc<snapshot::ReadView>>,
    readers: Vec<std::sync::Weak<snapshot::ReadView>>,
}

// Closing a File alone may retain a flock while another thread's forked child
// still holds the inherited open-file description before exec. Explicit unlock
// releases ownership at every exit, including validation/open error paths.
pub(crate) struct LockedFile {
    file: File,
    lease: std::sync::Arc<LockLease>,
    #[cfg(windows)]
    io_guard: std::sync::Arc<std::sync::Mutex<()>>,
}
struct LockLease(File);
impl Drop for LockLease {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}
impl LockedFile {
    #[allow(dead_code)]
    fn acquire(file: File) -> Result<Self> {
        Self::acquire_with_timeout(file, std::time::Duration::ZERO)
    }
    fn acquire_with_timeout(file: File, timeout: std::time::Duration) -> Result<Self> {
        let lease = file.try_clone()?;
        lock_with_timeout(&file, timeout)?;
        Ok(Self {
            file,
            lease: std::sync::Arc::new(LockLease(lease)),
            #[cfg(windows)]
            io_guard: std::sync::Arc::new(std::sync::Mutex::new(())),
        })
    }
    pub(crate) fn clone_shared(&self) -> Result<Self> {
        Ok(Self {
            file: self.file.try_clone()?,
            lease: self.lease.clone(),
            #[cfg(windows)]
            io_guard: self.io_guard.clone(),
        })
    }
    pub(crate) fn with_io_lock<R>(&mut self, f: impl FnOnce(&mut File) -> R) -> R {
        #[cfg(windows)]
        let _guard = self.io_guard.lock().unwrap_or_else(|p| p.into_inner());
        f(&mut self.file)
    }
    pub(crate) fn read_exact_at_guarded(&self, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
        #[cfg(windows)]
        let _guard = self.io_guard.lock().unwrap_or_else(|p| p.into_inner());
        read_exact_at_file(&self.file, buf, offset)
    }
}
impl Deref for LockedFile {
    type Target = File;
    fn deref(&self) -> &File {
        &self.file
    }
}
impl DerefMut for LockedFile {
    fn deref_mut(&mut self) -> &mut File {
        &mut self.file
    }
}

impl Storage {
    /// Fails if the path exists; never truncates an existing file.
    pub fn create(path: impl AsRef<Path>, cache_pages: usize) -> Result<Self> {
        Self::create_with_options(path, StorageOptions::new(cache_pages))
    }

    /// Fails if the path exists; configures lock acquisition and cache size.
    pub fn create_with_options(path: impl AsRef<Path>, options: StorageOptions) -> Result<Self> {
        let uuid = new_uuid()?;
        let (features, key_check, cipher) = match options.encryption.as_ref() {
            Some(key) => {
                let cipher = std::sync::Arc::new(crypto::PageCipher::from_key(key, uuid));
                (format::FEATURE_ENCRYPTED, cipher.key_check(), Some(cipher))
            }
            None => (0, [0; 16], None),
        };
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path.as_ref())?;
        let mut file = LockedFile::acquire_with_timeout(file, options.busy_timeout)?;
        let header = Header {
            uuid,
            features,
            catalog_root: 0,
            generation: 0,
            page_count: 2,
            key_check,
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
        let mut storage =
            Self::from_parts(Some(file), header, 0, options.cache_pages, wal_path, cipher);
        storage.sync_mode = options.sync_mode;
        if let Some(bytes) = options.wal_checkpoint_bytes {
            storage.set_wal_checkpoint_bytes(bytes);
        }
        Ok(storage)
    }

    /// Creates an ephemeral in-memory page store with no file or WAL I/O.
    pub fn in_memory(cache_pages: usize) -> Result<Self> {
        Self::in_memory_with_options(StorageOptions::new(cache_pages))
    }

    /// Creates an ephemeral in-memory page store with configured options.
    pub fn in_memory_with_options(options: StorageOptions) -> Result<Self> {
        let uuid = new_uuid()?;
        let (features, key_check, cipher) = match options.encryption.as_ref() {
            Some(key) => {
                let cipher = std::sync::Arc::new(crypto::PageCipher::from_key(key, uuid));
                (format::FEATURE_ENCRYPTED, cipher.key_check(), Some(cipher))
            }
            None => (0, [0; 16], None),
        };
        let header = Header {
            uuid,
            features,
            catalog_root: 0,
            generation: 0,
            page_count: 2,
            key_check,
        };
        let mut storage =
            Self::from_parts(None, header, 0, options.cache_pages, PathBuf::new(), cipher);
        storage.memory = Some(Vec::new());
        Ok(storage)
    }

    #[inline]
    pub fn is_in_memory(&self) -> bool {
        self.memory.is_some()
    }

    pub fn has_active_readers(&mut self) -> bool {
        self.readers.retain(|v| v.strong_count() > 0);
        !self.readers.is_empty()
    }

    pub fn wal_path(&self) -> &Path {
        &self.wal_path
    }

    pub fn rekey_in_memory(&mut self, new_key: Option<&EncryptionKey>) -> Result<()> {
        if !self.is_in_memory() {
            return Err(Error::Invalid(
                "rekey_in_memory requires an in-memory store".into(),
            ));
        }
        let uuid = new_uuid()?;
        let (cipher, key_check) = match new_key {
            Some(key) => {
                let cipher = std::sync::Arc::new(crypto::PageCipher::from_key(key, uuid));
                let kc = cipher.key_check();
                (Some(cipher), kc)
            }
            None => (None, [0; 16]),
        };
        self.header.uuid = uuid;
        if cipher.is_some() {
            self.header.features |= format::FEATURE_ENCRYPTED;
        } else {
            self.header.features &= !format::FEATURE_ENCRYPTED;
        }
        self.header.key_check = key_check;
        self.cipher = cipher;
        Ok(())
    }

    /// Opens an existing database with an exclusive OS file lock.
    pub fn open(path: impl AsRef<Path>, cache_pages: usize) -> Result<Self> {
        Self::open_with_options(path, StorageOptions::new(cache_pages))
    }

    fn read_valid_headers(file: &mut File) -> Result<Vec<(u64, Header)>> {
        let mut headers = Vec::new();
        for slot in 0..2 {
            let mut bytes = [0; PAGE_SIZE];
            file.seek(SeekFrom::Start(slot * PAGE_SIZE as u64))?;
            match file.read_exact(&mut bytes) {
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => continue,
                Err(e) => return Err(e.into()),
                Ok(()) => {}
            }
            match Header::decode(&bytes) {
                Ok(header) => headers.push((slot, header)),
                // Never fall back over a valid but unsupported format.
                Err(e @ Error::Unsupported(_)) => return Err(e),
                Err(_) => {}
            }
        }
        if headers.len() == 2
            && (headers[0].1.uuid != headers[1].1.uuid
                || (headers[0].1.generation == headers[1].1.generation
                    && headers[0].1 != headers[1].1))
        {
            return Err(Error::Corrupt("inconsistent superblocks".into()));
        }
        Ok(headers)
    }

    fn derive_open_cipher(
        pre_headers: &[(u64, Header)],
        encryption: Option<&EncryptionKey>,
    ) -> Result<Option<std::sync::Arc<crypto::PageCipher>>> {
        let Some((_, hdr)) = pre_headers.iter().max_by_key(|(_, h)| h.generation) else {
            return Ok(None);
        };
        if hdr.features & format::FEATURE_ENCRYPTED != 0 {
            let Some(key) = encryption else {
                return Err(Error::Invalid(
                    "encrypted database requires encryption key or passphrase".into(),
                ));
            };
            let cipher = std::sync::Arc::new(crypto::PageCipher::from_key(key, hdr.uuid));
            if !cipher.verify_key_check(&hdr.key_check) {
                return Err(Error::Invalid(
                    "invalid encryption passphrase or key".into(),
                ));
            }
            Ok(Some(cipher))
        } else if encryption.is_some() {
            Err(Error::Invalid("database is not encrypted".into()))
        } else {
            Ok(None)
        }
    }

    /// Opens an existing database with configurable lock busy timeout, cache size, and cipher.
    pub fn open_with_options(path: impl AsRef<Path>, options: StorageOptions) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path.as_ref())?;
        let mut file = LockedFile::acquire_with_timeout(file, options.busy_timeout)?;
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
        let pre_headers = Self::read_valid_headers(&mut file)?;
        let cipher = Self::derive_open_cipher(&pre_headers, options.encryption.as_ref())?;
        recovery::recover_with_cipher(&mut file, &wal_path, cipher.as_deref())?;
        let headers = Self::read_valid_headers(&mut file)?;
        let (active, header) = headers
            .into_iter()
            .max_by_key(|(_, h)| h.generation)
            .ok_or_else(|| Error::Corrupt("no valid superblock".into()))?;
        if (header.features & format::FEATURE_ENCRYPTED != 0) != cipher.is_some()
            || cipher
                .as_ref()
                .is_some_and(|c| !c.verify_key_check(&header.key_check))
        {
            return Err(Error::Corrupt(
                "recovered superblock encryption state mismatch".into(),
            ));
        }
        if file.metadata()?.len() < header.page_count * PAGE_SIZE as u64 {
            return Err(Error::Corrupt(
                "file is shorter than committed page count".into(),
            ));
        }
        let mut storage = Self::from_parts(
            Some(file),
            header,
            active,
            options.cache_pages,
            wal_path,
            cipher,
        );
        storage.sync_mode = options.sync_mode;
        if let Some(bytes) = options.wal_checkpoint_bytes {
            storage.set_wal_checkpoint_bytes(bytes);
        }
        storage.remap_committed();
        Ok(storage)
    }

    fn from_parts(
        file: Option<LockedFile>,
        header: Header,
        active_header: u64,
        capacity: usize,
        wal_path: PathBuf,
        cipher: Option<std::sync::Arc<crypto::PageCipher>>,
    ) -> Self {
        Self {
            mmap: None,
            file,
            memory: None,
            header,
            active_header,
            cache: HashMap::new(),
            lru: VecDeque::new(),
            capacity,
            poisoned: false,
            wal_path,
            wal_directory_synced: false,
            wal: None,
            wal_encode_buf: Vec::new(),
            wal_checkpoint_bytes: WAL_CHECKPOINT_BYTES,
            sync_mode: SyncMode::Full,
            cipher,
            read_view: None,
            readers: Vec::new(),
        }
    }

    #[inline]
    pub fn sync_mode(&self) -> SyncMode {
        self.sync_mode
    }

    #[inline]
    pub fn set_sync_mode(&mut self, sync_mode: SyncMode) {
        self.sync_mode = sync_mode;
    }

    #[inline]
    pub fn wal_checkpoint_bytes(&self) -> usize {
        self.wal_checkpoint_bytes
    }

    pub fn set_wal_checkpoint_bytes(&mut self, bytes: usize) {
        self.wal_checkpoint_bytes = bytes.clamp(1024 * 1024, opendb_wal::MAX_WAL_BYTES);
    }

    #[inline]
    pub fn wal_bytes(&self) -> usize {
        self.wal.as_ref().map_or(0, |w| w.bytes)
    }

    #[inline]
    pub fn cache_pages(&self) -> usize {
        self.capacity
    }

    pub fn set_cache_pages(&mut self, pages: usize) {
        self.capacity = pages;
        if pages == 0 {
            self.cache.clear();
            self.lru.clear();
            return;
        }
        while self.cache.len() > self.capacity {
            if let Some(id) = self.lru.pop_front() {
                self.cache.remove(&id);
            } else {
                break;
            }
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
        self.writable()?;
        if features & !(format::KNOWN_FEATURES & !1) != 0
            || features & self.header.features != self.header.features
            || (features & format::FEATURE_ENCRYPTED != 0)
                != (self.header.features & format::FEATURE_ENCRYPTED != 0)
        {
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
        let mut page_refs: Vec<&Page> = Vec::with_capacity(pages.len());
        for (id, page) in pages {
            let page: &Page = page.borrow();
            if *id != page.id || *id < 2 || *id >= page_count {
                return Err(Error::Invalid("commit page outside allocated range".into()));
            }
            page_refs.push(page);
        }
        let needed = opendb_wal::wrapped_frame_size(page_refs.len())?;
        let header = Header {
            features,
            generation,
            page_count,
            catalog_root,
            ..self.header.clone()
        };
        let slot = 1 - self.active_header;
        let meta = opendb_wal::FrameMeta {
            uuid: header.uuid,
            base_generation: self.header.generation,
            target_generation: generation,
            page_count,
            catalog_root,
            header_slot: slot,
            header: header.encode(),
        };
        self.retain_before_images(pages.keys().copied())?;
        if self.is_in_memory() {
            let new_len = usize::try_from(page_count - 2)
                .map_err(|_| Error::Invalid("in-memory page limit exceeded".into()))?;
            let mem = self.memory.as_mut().expect("in-memory store");
            if mem.len() < new_len {
                mem.resize_with(new_len, || {
                    std::sync::Arc::new(Page {
                        id: 2,
                        kind: 0,
                        payload: Vec::new(),
                    })
                });
            }
            for (id, page) in pages {
                mem[(id - 2) as usize] = std::sync::Arc::new(page.borrow().clone());
            }
            self.header = header;
            self.active_header = slot;
            for page in pages.values() {
                self.remember_borrowed(page.borrow());
            }
            return Ok(());
        }
        if self
            .wal
            .as_ref()
            .is_some_and(|wal| wal.bytes + needed > self.wal_checkpoint_bytes)
        {
            self.flush_wal()?;
        }
        let append_res = if page_refs.len() > 4096 {
            recovery::append_streamed(
                &self.wal_path,
                &mut self.wal,
                &self.header,
                &meta,
                &page_refs,
                self.cipher.as_deref(),
                &mut self.wal_directory_synced,
                self.sync_mode,
            )
        } else {
            let mut wal_buf = std::mem::take(&mut self.wal_encode_buf);
            let cipher = self.cipher.clone();
            let encode_res = opendb_wal::encode_wrapped_pages_direct(
                &mut wal_buf,
                &meta,
                page_refs.len(),
                |idx, dst| {
                    let page = page_refs[idx];
                    format::encode_page_into(cipher.as_deref(), page, dst)?;
                    Ok(page.id)
                },
            );
            if let Err(e) = encode_res {
                self.wal_encode_buf = wal_buf;
                return Err(e);
            }
            let res = recovery::append(
                &self.wal_path,
                &mut self.wal,
                &self.header,
                pages.keys().copied(),
                &wal_buf,
                &mut self.wal_directory_synced,
                self.sync_mode,
            );
            if wal_buf.capacity() > 4 * 1024 * 1024 {
                wal_buf.clear();
                wal_buf.shrink_to(256 * 1024);
            }
            self.wal_encode_buf = wal_buf;
            res
        };
        if let Err(e) = append_res {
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
        if self.is_read_snapshot() || self.is_in_memory() {
            return Ok(());
        }
        self.healthy()?;
        self.flush_wal()?;
        let ckpt_sync = match self.sync_mode {
            SyncMode::Normal => SyncMode::Full,
            other => other,
        };
        if let Err(error) =
            recovery::sync_file(self.file.as_ref().expect("file-backed storage"), ckpt_sync)
        {
            self.poisoned = true;
            return Err(error.into());
        }
        let bytes = self.header.encode();
        if let Err(error) = self.put(1 - self.active_header, &bytes).and_then(|()| {
            recovery::sync_file(self.file.as_ref().expect("file-backed storage"), ckpt_sync)
                .map_err(Error::from)
        }) {
            self.poisoned = true;
            return Err(error);
        }
        self.wal_directory_synced = false;
        recovery::remove_empty_wal(&self.wal_path)?;
        self.remap_committed();
        Ok(())
    }

    fn remap_committed(&mut self) {
        self.mmap = None;
        if self.cipher.is_none()
            && self.read_view.is_none()
            && let Some(file) = &self.file
        {
            let file_pages = file
                .metadata()
                .ok()
                .map_or(0, |m| m.len() / PAGE_SIZE as u64);
            let main_pages = file_pages.min(self.header.page_count);
            self.mmap =
                mmap::ReadOnlyMmap::map_committed(file, main_pages).map(std::sync::Arc::new);
        }
    }

    /// Returns a shareable zero-copy read-only mmap page store backed by the
    /// committed base mapping plus any active WAL or read-snapshot overlay.
    pub fn committed_mmap_store(&self) -> Option<CommittedMmapStore> {
        if self.poisoned || self.cipher.is_some() {
            return None;
        }
        let mmap = self.mmap.as_ref()?.clone();
        Some(CommittedMmapStore {
            mmap,
            page_count: self.header.page_count,
            wal: if self.read_view.is_some() {
                None
            } else {
                self.wal.as_ref().map(|w| w.shared_overlay())
            },
            read_view: self.read_view.clone(),
        })
    }

    fn flush_wal(&mut self) -> Result<()> {
        let cipher = self.cipher.clone();
        let sync_mode = self.sync_mode;
        if let Some(wal) = &mut self.wal {
            // Unmap before mutating file in place during checkpoint.
            self.mmap = None;
            let header = &self.header;
            let res = self
                .file
                .as_mut()
                .expect("file-backed storage")
                .with_io_lock(|file| {
                    recovery::checkpoint(file, wal, header, cipher.as_deref(), sync_mode)
                });
            if let Err(error) = res {
                self.poisoned = true;
                self.cache.clear();
                self.lru.clear();
                return Err(error);
            }
            self.wal = None;
            self.remap_committed();
        }
        Ok(())
    }

    pub fn healthy(&self) -> Result<()> {
        self.view_healthy()?;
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
        self.writable()?;
        self.check_id(root)?;
        self.flush_wal()?;
        let mut header = self.header.clone();
        header.catalog_root = root;
        header.generation = header
            .generation
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("metadata generation exhausted".into()))?;
        let slot = 1 - self.active_header;
        if self.is_in_memory() {
            self.header = header;
            self.active_header = slot;
            return Ok(());
        }
        let result = self
            .file
            .as_mut()
            .expect("file-backed storage")
            .with_io_lock(|file| -> Result<()> {
                file.sync_all()?;
                file.seek(SeekFrom::Start(slot * PAGE_SIZE as u64))?;
                file.write_all(&header.encode())?;
                file.sync_all()?;
                Ok(())
            });
        if let Err(e) = result {
            self.poisoned = true;
            return Err(e);
        }
        self.header = header;
        self.active_header = slot;
        Ok(())
    }

    fn check_id(&self, id: PageId) -> Result<()> {
        self.view_healthy()?;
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
    #[inline]
    fn remove_lru_entry(lru: &mut VecDeque<PageId>, id: PageId) {
        if let Some(pos) = lru.iter().rposition(|cached| *cached == id) {
            lru.remove(pos);
        }
    }
    #[inline]
    fn touch_lru(&mut self, id: PageId) {
        if self.lru.back() != Some(&id) {
            Self::remove_lru_entry(&mut self.lru, id);
            self.lru.push_back(id);
        }
    }
    fn forget(&mut self, id: PageId) {
        if self.cache.remove(&id).is_some() {
            Self::remove_lru_entry(&mut self.lru, id);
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
        if self.cache.contains_key(&page.id) {
            if self.lru.back() != Some(&page.id) {
                Self::remove_lru_entry(&mut self.lru, page.id);
                self.lru.push_back(page.id);
            }
        } else {
            while self.cache.len() >= self.capacity {
                if let Some(id) = self.lru.pop_front() {
                    self.cache.remove(&id);
                } else {
                    break;
                }
            }
            self.lru.push_back(page.id);
        }
        self.cache.insert(page.id, page);
    }

    #[inline]
    fn load_mmap_page(&self, id: PageId) -> Option<Result<Page>> {
        if self.read_view.is_some() {
            return None;
        }
        let res = self.mmap.as_ref()?.validated_payload(id)?;
        Some(res.map(|(kind, payload)| Page {
            id,
            kind,
            payload: payload.to_vec(),
        }))
    }

    #[inline]
    fn memory_page_ref(&self, id: PageId) -> Option<&std::sync::Arc<Page>> {
        self.memory
            .as_ref()
            .and_then(|mem| mem.get((id - 2) as usize))
    }

    fn load_point_uncached_page(&mut self, id: PageId) -> Result<Page> {
        if let Some(page) = self.load_read_view(id)? {
            return Ok(page);
        }
        if let Some(page) = self.memory_page_ref(id) {
            return Ok(page.as_ref().clone());
        }
        if let Some(wal) = &mut self.wal
            && let Some(page) = wal.read_page(id, self.cipher.as_deref())?
        {
            return Ok(page);
        }
        if let Some(res) = self.load_mmap_page(id) {
            return res;
        }
        #[cfg(any(unix, windows))]
        {
            self.read_disk_page(id)
        }
        #[cfg(not(any(unix, windows)))]
        {
            let mut bytes = [0; PAGE_SIZE];
            let file = self.file.as_mut().expect("file-backed storage");
            file.seek(SeekFrom::Start(id * PAGE_SIZE as u64))?;
            file.read_exact(&mut bytes)?;
            format::decode_page(self.cipher.as_deref(), bytes, id)
        }
    }

    // Callers validate the page ID/handle first. This shared loader retains
    // the full WAL and physical image validation of the owned-read path.
    fn load_uncached_page(&mut self, id: PageId) -> Result<Page> {
        if let Some(page) = self.load_read_view(id)? {
            return Ok(page);
        }
        if let Some(page) = self.memory_page_ref(id) {
            return Ok(page.as_ref().clone());
        }
        if let Some(wal) = &mut self.wal
            && let Some(page) = wal.read_page(id, self.cipher.as_deref())?
        {
            return Ok(page);
        }
        if let Some(res) = self.load_mmap_page(id) {
            return res;
        }
        #[cfg(any(unix, windows))]
        {
            self.read_disk_page(id)
        }
        #[cfg(not(any(unix, windows)))]
        {
            let mut bytes = [0; PAGE_SIZE];
            let file = self.file.as_mut().expect("file-backed storage");
            file.seek(SeekFrom::Start(id * PAGE_SIZE as u64))?;
            file.read_exact(&mut bytes)?;
            format::decode_page(self.cipher.as_deref(), bytes, id)
        }
    }

    #[cfg(any(unix, windows))]
    fn read_disk_page(&self, id: PageId) -> Result<Page> {
        let mut bytes = [0; PAGE_SIZE];
        self.file
            .as_ref()
            .expect("file-backed storage")
            .read_exact_at_guarded(&mut bytes, id * PAGE_SIZE as u64)?;
        format::decode_page(self.cipher.as_deref(), bytes, id)
    }

    /// Positional lookups can share the committed image while a writer holds
    /// it immutably. Reader snapshots and live WAL pages take precedence here too.
    #[cfg(any(unix, windows))]
    pub fn read_shared_page(&self, id: PageId) -> Result<Page> {
        self.check_id(id)?;
        if let Some(page) = self.cache.get(&id) {
            return Ok(page.clone());
        }
        if let Some(page) = self.load_read_view(id)? {
            return Ok(page);
        }
        if let Some(page) = self.memory_page_ref(id) {
            return Ok(page.as_ref().clone());
        }
        if let Some(wal) = &self.wal
            && let Some(page) = wal.read_page(id, self.cipher.as_deref())?
        {
            return Ok(page);
        }
        if let Some(res) = self.load_mmap_page(id) {
            return res;
        }
        self.read_disk_page(id)
    }

    /// Scoped zero-copy immutable page payload access over committed mmap or cache.
    #[cfg(any(unix, windows))]
    pub fn with_shared_page_payload<R>(
        &self,
        id: PageId,
        visitor: impl FnOnce(u16, &[u8]) -> Result<R>,
    ) -> Result<R> {
        self.check_id(id)?;
        if let Some(page) = self.cache.get(&id) {
            return visitor(page.kind, &page.payload);
        }
        if let Some(page) = self.load_read_view(id)? {
            return visitor(page.kind, &page.payload);
        }
        if let Some(page) = self.memory_page_ref(id) {
            return visitor(page.kind, &page.payload);
        }
        if let Some(wal) = &self.wal
            && let Some(page) = wal.read_page(id, self.cipher.as_deref())?
        {
            return visitor(page.kind, &page.payload);
        }
        if self.read_view.is_none()
            && let Some(res) = self.mmap.as_ref().and_then(|m| m.validated_payload(id))
        {
            let (kind, payload) = res?;
            return visitor(kind, payload);
        }
        let page = self.read_disk_page(id)?;
        visitor(page.kind, &page.payload)
    }

    fn put(&mut self, id: PageId, bytes: &[u8; PAGE_SIZE]) -> Result<()> {
        self.file
            .as_mut()
            .expect("file-backed storage")
            .with_io_lock(|file| -> Result<()> {
                file.seek(SeekFrom::Start(id * PAGE_SIZE as u64))?;
                file.write_all(bytes)?;
                Ok(())
            })
    }
}

impl PageStore for Storage {
    fn verifies_page_checksums(&self) -> bool {
        true
    }
    #[inline]
    fn has_zero_copy_store(&self) -> bool {
        self.mmap.is_some() && !self.poisoned && self.cipher.is_none()
    }
    fn read_scan_page(&mut self, id: PageId) -> Result<Page> {
        self.check_id(id)?;
        if let Some(page) = self.cache.get(&id) {
            // A sequential hit must not promote a one-use page over lookups.
            return Ok(page.clone());
        }
        self.load_uncached_page(id)
    }
    fn read_pages_batch(&mut self, ids: &[PageId]) -> Result<Vec<Page>> {
        if ids.len() <= 1 {
            let mut out = Vec::with_capacity(ids.len());
            if let Some(&id) = ids.first() {
                out.push(self.read_scan_page(id)?);
            }
            return Ok(out);
        }
        for &id in ids {
            self.check_id(id)?;
        }
        if self.read_view.is_some() || self.is_in_memory() {
            let mut out = Vec::with_capacity(ids.len());
            for &id in ids {
                out.push(self.read_scan_page(id)?);
            }
            return Ok(out);
        }
        if self.mmap.is_some() {
            let mut out = Vec::with_capacity(ids.len());
            for &id in ids {
                if self.cache.contains_key(&id)
                    || self.wal.as_ref().is_some_and(|w| w.contains_page(id))
                {
                    out.push(self.read_scan_page(id)?);
                } else if let Some(res) = self.load_mmap_page(id) {
                    out.push(res?);
                } else {
                    out.push(self.load_uncached_page(id)?);
                }
            }
            return Ok(out);
        }
        let mut out = Vec::with_capacity(ids.len());
        #[cfg(any(unix, windows))]
        let mut scratch = Vec::new();
        let mut i = 0usize;
        while i < ids.len() {
            let id = ids[i];
            if self.cache.contains_key(&id)
                || self.wal.as_ref().is_some_and(|w| w.contains_page(id))
            {
                out.push(self.read_scan_page(id)?);
                i += 1;
                continue;
            }
            #[cfg(any(unix, windows))]
            {
                let max_run = 16usize.min(ids.len() - i);
                let mut run = 1usize;
                while run < max_run {
                    let next_id = ids[i + run];
                    if next_id != id + run as u64
                        || self.cache.contains_key(&next_id)
                        || self.wal.as_ref().is_some_and(|w| w.contains_page(next_id))
                    {
                        break;
                    }
                    run += 1;
                }
                if run >= 2 {
                    scratch.resize(run * PAGE_SIZE, 0);
                    self.file
                        .as_ref()
                        .expect("file-backed storage")
                        .read_exact_at_guarded(
                            &mut scratch[..run * PAGE_SIZE],
                            id * PAGE_SIZE as u64,
                        )?;
                    for k in 0..run {
                        let page_bytes: [u8; PAGE_SIZE] = scratch
                            [k * PAGE_SIZE..(k + 1) * PAGE_SIZE]
                            .try_into()
                            .expect("fixed page chunk");
                        out.push(format::decode_page(
                            self.cipher.as_deref(),
                            page_bytes,
                            ids[i + k],
                        )?);
                    }
                    i += run;
                    continue;
                }
            }
            out.push(self.load_uncached_page(id)?);
            i += 1;
        }
        Ok(out)
    }
    fn with_point_page<R>(
        &mut self,
        id: PageId,
        visitor: impl FnOnce(u16, &[u8]) -> Result<R>,
    ) -> Result<R> {
        self.check_id(id)?;
        if let Some(page) = self.cache.get(&id) {
            return visitor(page.kind, &page.payload);
        }
        if let Some(page) = self.load_read_view(id)? {
            return visitor(page.kind, &page.payload);
        }
        if let Some(page) = self.memory_page_ref(id) {
            return visitor(page.kind, &page.payload);
        }
        if let Some(wal) = &mut self.wal
            && let Some(page) = wal.read_page(id, self.cipher.as_deref())?
        {
            return visitor(page.kind, &page.payload);
        }
        if self.read_view.is_none()
            && let Some(res) = self.mmap.as_ref().and_then(|m| m.validated_payload(id))
        {
            let (kind, payload) = res?;
            return visitor(kind, payload);
        }
        let page = self.load_uncached_page(id)?;
        visitor(page.kind, &page.payload)
    }
    fn read_point_page(&mut self, id: PageId) -> Result<Page> {
        self.check_id(id)?;
        if let Some(page) = self.cache.get(&id) {
            return Ok(page.clone());
        }
        self.load_point_uncached_page(id)
    }
    fn with_page<R>(&mut self, id: PageId, visitor: impl FnOnce(&Page) -> Result<R>) -> Result<R> {
        self.check_id(id)?;
        if self.cache.contains_key(&id) {
            self.touch_lru(id);
            return visitor(self.cache.get(&id).expect("cached page"));
        }
        let page = self.load_point_uncached_page(id)?;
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
            self.touch_lru(id);
            return Ok(page);
        }
        let page = self.load_point_uncached_page(id)?;
        self.remember_borrowed(&page);
        Ok(page)
    }

    /// Writes through to the OS. Call sync() for an explicit durability boundary.
    fn write_page(&mut self, page: &Page) -> Result<()> {
        self.writable()?;
        self.check_id(page.id)?;
        let bytes = format::encode_page(self.cipher.as_deref(), page)?;
        self.retain_before_images([page.id])?;
        if let Some(mem) = &mut self.memory {
            mem[(page.id - 2) as usize] = std::sync::Arc::new(page.clone());
            self.remember_borrowed(page);
            return Ok(());
        }
        self.flush_wal()?;
        self.mmap = None;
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
        self.writable()?;
        if self.poisoned {
            return Err(Error::Invalid(
                "storage requires reopen after write failure".into(),
            ));
        }
        self.flush_wal()?;
        self.mmap = None;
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
        if let Some(mem) = &mut self.memory {
            mem.push(std::sync::Arc::new(page.clone()));
            self.header = header;
            self.active_header = slot;
            self.remember(page);
            return Ok(id);
        }
        let page_bytes = format::encode_page(self.cipher.as_deref(), &page)?;
        let header_bytes = header.encode();
        let result = self
            .file
            .as_mut()
            .expect("file-backed storage")
            .with_io_lock(|file| -> Result<()> {
                file.seek(SeekFrom::Start(id * PAGE_SIZE as u64))?;
                file.write_all(&page_bytes)?;
                // The page must be durable before metadata references it.
                file.sync_all()?;
                file.seek(SeekFrom::Start(slot * PAGE_SIZE as u64))?;
                file.write_all(&header_bytes)?;
                file.sync_all()?;
                Ok(())
            });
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
        if self.is_read_snapshot() || self.is_in_memory() {
            return self.healthy();
        }
        if self.poisoned {
            return Err(Error::Invalid(
                "storage requires reopen after write failure".into(),
            ));
        }
        self.flush_wal()?;
        let ckpt_sync = match self.sync_mode {
            SyncMode::Normal => SyncMode::Full,
            other => other,
        };
        if let Err(e) =
            recovery::sync_file(self.file.as_ref().expect("file-backed storage"), ckpt_sync)
        {
            self.poisoned = true;
            return Err(e.into());
        }
        if self.mmap.is_none() {
            self.remap_committed();
        }
        Ok(())
    }
}

type SharedWalOverlay = (std::sync::Arc<File>, std::sync::Arc<HashMap<PageId, u64>>);

/// Shareable read-only [`PageStore`] backed by a validated committed mmap window
/// with safe overlays for live WAL frames and isolated read snapshots.
#[derive(Clone)]
pub struct CommittedMmapStore {
    mmap: std::sync::Arc<mmap::ReadOnlyMmap>,
    page_count: u64,
    wal: Option<SharedWalOverlay>,
    read_view: Option<std::sync::Arc<snapshot::ReadView>>,
}

impl CommittedMmapStore {
    #[inline]
    fn check_id(&self, id: PageId) -> Result<()> {
        if id < 2 || id >= self.page_count {
            return Err(Error::Invalid(format!(
                "page {id} is outside allocated range"
            )));
        }
        Ok(())
    }

    #[inline]
    fn validated_payload(&self, id: PageId) -> Result<(u16, &[u8])> {
        self.check_id(id)?;
        match self.mmap.validated_payload(id) {
            Some(res) => res,
            None => Err(Error::Corrupt("missing committed mmap page".into())),
        }
    }

    fn read_wal_page(wal_file: &File, id: PageId, offset: u64) -> Result<Page> {
        let mut bytes = [0; PAGE_SIZE];
        #[cfg(any(unix, windows))]
        {
            read_exact_at_file(wal_file, &mut bytes, offset)?;
        }
        #[cfg(not(any(unix, windows)))]
        {
            let mut f = wal_file;
            f.seek(SeekFrom::Start(offset))?;
            f.read_exact(&mut bytes)?;
        }
        format::decode_page(None, bytes, id)
    }
}

impl PageStore for CommittedMmapStore {
    fn verifies_page_checksums(&self) -> bool {
        true
    }

    #[inline]
    fn has_zero_copy_store(&self) -> bool {
        true
    }

    fn read_page(&mut self, id: PageId) -> Result<Page> {
        self.check_id(id)?;
        if let Some(view) = &self.read_view {
            let pages = view
                .pages
                .read()
                .map_err(|_| Error::Invalid("snapshot retention mutex poisoned".into()))?;
            if !view.valid.load(std::sync::atomic::Ordering::Acquire) {
                return Err(Error::Invalid(
                    "read snapshot retention budget exceeded".into(),
                ));
            }
            if let Some(page) = pages.get(&id) {
                return Ok(page.as_ref().clone());
            }
            let (kind, payload) = self.validated_payload(id)?;
            return Ok(Page {
                id,
                kind,
                payload: payload.to_vec(),
            });
        }
        if let Some((wal_file, wal_offsets)) = &self.wal
            && let Some(&offset) = wal_offsets.get(&id)
        {
            return Self::read_wal_page(wal_file, id, offset);
        }
        let (kind, payload) = self.validated_payload(id)?;
        Ok(Page {
            id,
            kind,
            payload: payload.to_vec(),
        })
    }

    fn read_scan_page(&mut self, id: PageId) -> Result<Page> {
        self.read_page(id)
    }

    fn read_point_page(&mut self, id: PageId) -> Result<Page> {
        self.read_page(id)
    }

    fn with_point_page<R>(
        &mut self,
        id: PageId,
        visitor: impl FnOnce(u16, &[u8]) -> Result<R>,
    ) -> Result<R> {
        self.check_id(id)?;
        if let Some(view) = &self.read_view {
            let pages = view
                .pages
                .read()
                .map_err(|_| Error::Invalid("snapshot retention mutex poisoned".into()))?;
            if !view.valid.load(std::sync::atomic::Ordering::Acquire) {
                return Err(Error::Invalid(
                    "read snapshot retention budget exceeded".into(),
                ));
            }
            if let Some(page) = pages.get(&id) {
                return visitor(page.kind, &page.payload);
            }
            let (kind, payload) = self.validated_payload(id)?;
            return visitor(kind, payload);
        }
        if let Some((wal_file, wal_offsets)) = &self.wal
            && let Some(&offset) = wal_offsets.get(&id)
        {
            let page = Self::read_wal_page(wal_file, id, offset)?;
            return visitor(page.kind, &page.payload);
        }
        let (kind, payload) = self.validated_payload(id)?;
        visitor(kind, payload)
    }

    fn write_page(&mut self, _page: &Page) -> Result<()> {
        Err(Error::Invalid("read-only committed mmap store".into()))
    }

    fn allocate_page(&mut self) -> Result<PageId> {
        Err(Error::Invalid("read-only committed mmap store".into()))
    }

    fn sync(&mut self) -> Result<()> {
        Err(Error::Invalid("read-only committed mmap store".into()))
    }
}

fn lock_with_timeout(file: &File, timeout: std::time::Duration) -> Result<()> {
    let deadline = if timeout.is_zero() {
        None
    } else {
        Some(std::time::Instant::now() + timeout)
    };
    let mut backoff = std::time::Duration::from_millis(1);
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(()),
            Err(TryLockError::WouldBlock) => {
                let Some(deadline) = deadline else {
                    return Err(Error::Locked);
                };
                let now = std::time::Instant::now();
                if now >= deadline {
                    return Err(Error::Locked);
                }
                std::thread::sleep(backoff.min(deadline - now));
                backoff = (backoff * 2).min(std::time::Duration::from_millis(25));
            }
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }
    }
}

pub(crate) fn read_exact_at_file(
    file: &File,
    mut buf: &mut [u8],
    mut offset: u64,
) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        let _ = (&mut buf, &mut offset);
        file.read_exact_at(buf, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        while !buf.is_empty() {
            let n = file.seek_read(buf, offset)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "failed to fill whole buffer",
                ));
            }
            buf = &mut buf[n..];
            offset = offset.saturating_add(n as u64);
        }
        Ok(())
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (file, buf, offset);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "positional file IO requires Unix or Windows",
        ))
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
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(1);

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = u64::from(std::process::id());

    let mut h1 = RandomState::new().build_hasher();
    h1.write_u64(nanos);
    h1.write_u64(seq);
    h1.write_u64(pid);
    let hi = h1.finish();

    let mut h2 = RandomState::new().build_hasher();
    h2.write_u64(hi.wrapping_add(0x9e37_79b9_7f4a_7c15));
    h2.write_u64(seq.wrapping_mul(0xbf58_476d_1ce4_e5b9));
    let lo = h2.finish();

    let mut uuid = [0u8; 16];
    uuid[..8].copy_from_slice(&hi.to_le_bytes());
    uuid[8..].copy_from_slice(&lo.to_le_bytes());
    uuid[6] = (uuid[6] & 0x0f) | 0x40;
    uuid[8] = (uuid[8] & 0x3f) | 0x80;
    Ok(uuid)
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
            .stdout(db.file.as_ref().unwrap().try_clone().unwrap())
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

    #[test]
    fn mmap_point_reads_preserve_cache_wal_and_corruption_detection() {
        let path = std::env::temp_dir().join(format!("opendb-mmap-point-{}", std::process::id()));
        let wal_hint = PathBuf::from(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal_hint);

        let mut db = Storage::create(&path, 2).unwrap();
        let wal = recovery::wal_path(&path).unwrap();
        let pages: BTreeMap<PageId, Page> = (2..10u64)
            .map(|id| (id, Page::new(id, 9, vec![id as u8; 128]).unwrap()))
            .collect();
        db.commit_pages(&pages, 10, 0).unwrap();
        // Cache is already bounded by capacity=2 after commit; point reads must not displace it.
        let initial_lru: Vec<PageId> = db.lru.iter().copied().collect();
        assert_eq!(db.read_point_page(4).unwrap().payload, vec![4; 128]);
        assert_eq!(
            db.with_point_page(5, |kind, payload| Ok((kind, payload.to_vec())))
                .unwrap(),
            (9, vec![5; 128])
        );
        assert_eq!(db.lru.iter().copied().collect::<Vec<_>>(), initial_lru);
        db.checkpoint().unwrap();
        drop(db);

        let mut reopened = Storage::open(&path, 2).unwrap();
        assert_eq!(reopened.cached_pages(), 0);
        // Seed one cached page so LRU is untouched by point reads even for cache-admissible kind=9.
        assert_eq!(reopened.read_page(2).unwrap().payload, vec![2; 128]);
        assert_eq!(reopened.cached_pages(), 1);
        assert!(
            reopened
                .with_point_page(6, |kind, payload| {
                    assert_eq!(kind, 9);
                    assert_eq!(payload, vec![6; 128].as_slice());
                    Ok(true)
                })
                .unwrap()
        );
        assert!(reopened.mmap.as_ref().is_some_and(|m| m.is_validated(6)));
        assert!(
            reopened
                .with_point_page(6, |kind, payload| {
                    assert_eq!(kind, 9);
                    assert_eq!(payload, vec![6; 128].as_slice());
                    Ok(true)
                })
                .unwrap()
        );
        assert_eq!(reopened.read_point_page(7).unwrap().payload, vec![7; 128]);
        assert!(reopened.mmap.as_ref().is_some_and(|m| m.is_validated(7)));
        assert_eq!(reopened.cached_pages(), 1);
        assert_eq!(reopened.lru.iter().copied().collect::<Vec<_>>(), vec![2]);

        // WAL overwrite shadows mmap cleanly, and checkpoint resets validated_bits.
        let wal_override = BTreeMap::from([(6, Page::new(6, 9, vec![0xaa; 64]).unwrap())]);
        reopened.commit_pages(&wal_override, 10, 0).unwrap();
        assert_eq!(reopened.read_point_page(6).unwrap().payload, vec![0xaa; 64]);
        reopened
            .with_point_page(6, |_, payload| {
                assert_eq!(payload, vec![0xaa; 64].as_slice());
                Ok(())
            })
            .unwrap();
        reopened.checkpoint().unwrap();
        assert!(
            reopened
                .mmap
                .as_ref()
                .is_some_and(|m| !m.is_validated(6) && !m.is_validated(7))
        );
        assert_eq!(reopened.read_point_page(6).unwrap().payload, vec![0xaa; 64]);
        assert_eq!(reopened.read_point_page(7).unwrap().payload, vec![7; 128]);
        assert!(reopened.mmap.as_ref().is_some_and(|m| m.is_validated(7)));
        drop(reopened);

        // Corrupt a committed mmap page and verify point reads reject it cleanly.
        let mut raw = OpenOptions::new().write(true).open(&path).unwrap();
        raw.seek(SeekFrom::Start(7 * PAGE_SIZE as u64 + 40))
            .unwrap();
        raw.write_all(&[0xff]).unwrap();
        drop(raw);

        let mut damaged = Storage::open(&path, 2).unwrap();
        assert!(matches!(damaged.read_point_page(7), Err(Error::Corrupt(_))));
        assert!(matches!(
            damaged.with_point_page(7, |_, _| Ok(())),
            Err(Error::Corrupt(_))
        ));
        assert_eq!(damaged.read_point_page(6).unwrap().payload, vec![0xaa; 64]);
        drop(damaged);

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
    }

    #[test]
    fn committed_mmap_store_serves_zero_copy_concurrent_reads_and_respects_wal() {
        let path =
            std::env::temp_dir().join(format!("opendb-committed-mmap-{}", std::process::id()));
        if let Ok(wal_hint) = recovery::wal_path(&path) {
            let _ = std::fs::remove_file(&wal_hint);
        }
        let _ = std::fs::remove_file(&path);

        let mut db = Storage::create(&path, 4).unwrap();
        let wal = recovery::wal_path(&path).unwrap();
        let base_pages: BTreeMap<PageId, Page> = (2..12u64)
            .map(|id| (id, Page::new(id, 6, vec![(id * 7) as u8; 256]).unwrap()))
            .collect();
        db.commit_pages(&base_pages, 12, 0).unwrap();
        db.checkpoint().unwrap();

        // Active WAL updates existing pages (2, 3) and allocates new pages (12, 13);
        // CommittedMmapStore must remain active and merge WAL overlays cleanly.
        let wal_pages = BTreeMap::from([
            (2, Page::new(2, 6, vec![0xAA; 256]).unwrap()),
            (3, Page::new(3, 6, vec![0xBB; 256]).unwrap()),
            (12, Page::new(12, 6, vec![0xCC; 256]).unwrap()),
            (13, Page::new(13, 6, vec![0xDD; 256]).unwrap()),
        ]);
        db.commit_pages(&wal_pages, 14, 0).unwrap();

        let shared_wal = db.committed_mmap_store().expect("WAL-aware mmap store");
        let handles: Vec<_> = (0..4)
            .map(|t| {
                let mut local = shared_wal.clone();
                std::thread::spawn(move || {
                    for id in 2..14u64 {
                        let expected = match id {
                            2 => 0xAA,
                            3 => 0xBB,
                            12 => 0xCC,
                            13 => 0xDD,
                            other => (other * 7) as u8,
                        };
                        local
                            .with_point_page(id, |kind, payload| {
                                assert_eq!(kind, 6);
                                assert_eq!(payload, vec![expected; 256].as_slice());
                                Ok(())
                            })
                            .unwrap();
                        assert_eq!(local.read_page(id).unwrap().payload, vec![expected; 256]);
                    }
                    assert!(local.read_page(14).is_err());
                    assert!(local.allocate_page().is_err());
                    t
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        drop(shared_wal);

        db.checkpoint().unwrap();
        let shared = db.committed_mmap_store().expect("checkpointed mmap store");
        assert_eq!(
            shared.clone().read_page(12).unwrap().payload,
            vec![0xCC; 256]
        );
        drop(shared);
        drop(db);

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
    }

    #[test]
    fn read_snapshot_committed_mmap_store_stays_isolated_across_concurrent_checkpoint() {
        let path = std::env::temp_dir().join(format!(
            "opendb-snapshot-mmap-isolation-{}",
            std::process::id()
        ));
        if let Ok(wal_hint) = recovery::wal_path(&path) {
            let _ = std::fs::remove_file(&wal_hint);
        }
        let _ = std::fs::remove_file(&path);

        let mut writer = Storage::create(&path, 4).unwrap();
        let wal = recovery::wal_path(&path).unwrap();
        let base: BTreeMap<PageId, Page> = (2..10u64)
            .map(|id| (id, Page::new(id, 6, vec![(id * 3) as u8; 128]).unwrap()))
            .collect();
        writer.commit_pages(&base, 10, 0).unwrap();
        writer.checkpoint().unwrap();

        // Include a live WAL mutation before taking the snapshot.
        writer
            .commit_pages(
                &BTreeMap::from([(2, Page::new(2, 6, vec![0x11; 128]).unwrap())]),
                10,
                0,
            )
            .unwrap();

        let reader = writer.read_snapshot().unwrap();
        let snap_store = reader
            .committed_mmap_store()
            .expect("snapshot exposes WAL/before-image safe mmap store");

        // Mutate the writer and checkpoint directly into the main DB while reader runs concurrently.
        writer
            .commit_pages(
                &BTreeMap::from([
                    (2, Page::new(2, 6, vec![0x99; 128]).unwrap()),
                    (5, Page::new(5, 6, vec![0x77; 128]).unwrap()),
                ]),
                10,
                0,
            )
            .unwrap();
        writer.checkpoint().unwrap();

        let handles: Vec<_> = (0..4)
            .map(|_| {
                let mut local = snap_store.clone();
                std::thread::spawn(move || {
                    assert_eq!(local.read_page(2).unwrap().payload, vec![0x11; 128]);
                    assert_eq!(local.read_page(5).unwrap().payload, vec![15; 128]);
                    local
                        .with_point_page(5, |kind, payload| {
                            assert_eq!(kind, 6);
                            assert_eq!(payload, vec![15; 128].as_slice());
                            Ok(())
                        })
                        .unwrap();
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(writer.read_page(2).unwrap().payload, vec![0x99; 128]);
        assert_eq!(writer.read_page(5).unwrap().payload, vec![0x77; 128]);

        drop(snap_store);
        drop(reader);
        drop(writer);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
    }
}
