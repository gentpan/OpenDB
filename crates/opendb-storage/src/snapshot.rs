//! In-process committed read views. Before-images protect readers across WAL
//! checkpointing; the sole writer and all OS durability boundaries are unchanged.
use super::*;
use std::sync::{
    Arc, RwLock, Weak,
    atomic::{AtomicBool, Ordering},
};
const MAX_RETAINED_PAGES: usize = 65536;
const MAX_READ_SNAPSHOTS: usize = 64;
pub(crate) struct ReadView {
    limit: u64,
    pub(crate) pages: RwLock<BTreeMap<PageId, Arc<Page>>>,
    pub(crate) valid: AtomicBool,
    max_pages: usize,
}
impl Storage {
    pub fn is_read_snapshot(&self) -> bool {
        self.read_view.is_some()
    }
    pub fn read_snapshot(&mut self) -> Result<Self> {
        self.read_snapshot_with_budget(MAX_RETAINED_PAGES * PAGE_SIZE)
    }
    pub fn read_snapshot_with_budget(&mut self, budget: usize) -> Result<Self> {
        let max_pages = (budget / PAGE_SIZE).min(MAX_RETAINED_PAGES);
        if max_pages == 0 {
            return Err(Error::Invalid(
                "snapshot retention budget is too small".into(),
            ));
        }
        self.healthy()?;
        if self.read_view.is_some() {
            return Err(Error::Unsupported("nested read snapshots".into()));
        }
        if let Some(mem) = &self.memory {
            self.readers.retain(|v| v.strong_count() > 0);
            if self.readers.len() >= MAX_READ_SNAPSHOTS {
                return Err(Error::Invalid("too many read snapshots".into()));
            }
            let view = Arc::new(ReadView {
                limit: self.header.page_count,
                pages: RwLock::new(BTreeMap::new()),
                valid: AtomicBool::new(true),
                max_pages,
            });
            let mut reader = Self::from_parts(
                None,
                self.header.clone(),
                self.active_header,
                self.capacity,
                PathBuf::new(),
                self.cipher.clone(),
            );
            reader.memory = Some(mem.clone());
            reader.read_view = Some(view.clone());
            self.readers.push(Arc::downgrade(&view));
            return Ok(reader);
        }
        #[cfg(not(any(unix, windows)))]
        {
            return Err(Error::Unsupported(
                "read snapshots require positional file IO".into(),
            ));
        }
        #[cfg(any(unix, windows))]
        {
            self.readers.retain(|v| v.strong_count() > 0);
            if self.readers.len() >= MAX_READ_SNAPSHOTS {
                return Err(Error::Invalid("too many read snapshots".into()));
            }
            if self.cipher.is_none() && self.mmap.is_none() {
                self.remap_committed();
            }
            let pages = if let Some(wal) = &mut self.wal {
                wal.snapshot_pages(self.cipher.as_deref())?
            } else {
                BTreeMap::new()
            };
            if pages.len() > max_pages {
                return Err(Error::Invalid(
                    "snapshot initial retention budget exceeded".into(),
                ));
            }
            let view = Arc::new(ReadView {
                limit: self.header.page_count,
                pages: RwLock::new(pages),
                valid: AtomicBool::new(true),
                max_pages,
            });
            let src_file = self.file.as_ref().expect("file-backed storage");
            let file = src_file.clone_shared()?;
            let mut reader = Self::from_parts(
                Some(file),
                self.header.clone(),
                self.active_header,
                self.capacity,
                self.wal_path.clone(),
                self.cipher.clone(),
            );
            reader.mmap = if self.cipher.is_none() {
                self.mmap.clone()
            } else {
                None
            };
            reader.read_view = Some(view.clone());
            self.readers.push(Arc::downgrade(&view));
            Ok(reader)
        }
    }
    pub fn writable(&self) -> Result<()> {
        self.healthy()?;
        if self.read_view.is_some() {
            return Err(Error::Invalid("read snapshot is read-only".into()));
        }
        Ok(())
    }
    pub(crate) fn view_healthy(&self) -> Result<()> {
        if self
            .read_view
            .as_ref()
            .is_some_and(|v| !v.valid.load(Ordering::Acquire))
        {
            return Err(Error::Invalid(
                "read snapshot retention budget exceeded".into(),
            ));
        }
        Ok(())
    }
    pub(crate) fn retain_before_images(
        &mut self,
        ids: impl IntoIterator<Item = PageId>,
    ) -> Result<()> {
        if self.readers.is_empty() {
            return Ok(());
        }
        self.readers.retain(|v| v.strong_count() > 0);
        let readers = self
            .readers
            .iter()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>();
        for id in ids {
            if id >= self.header.page_count {
                continue;
            }
            let mut old = None;
            for reader in &readers {
                if id >= reader.limit || !reader.valid.load(Ordering::Acquire) {
                    continue;
                }
                let mut pages = match reader.pages.write() {
                    Ok(p) => p,
                    Err(p) => {
                        reader.valid.store(false, Ordering::Release);
                        p.into_inner().clear();
                        continue;
                    }
                };
                if pages.contains_key(&id) {
                    continue;
                }
                if pages.len() >= reader.max_pages {
                    reader.valid.store(false, Ordering::Release);
                    pages.clear();
                    continue;
                }
                let page = if let Some(page) = &old {
                    Arc::clone(page)
                } else {
                    let page = Arc::new(self.read_page(id)?);
                    old = Some(page.clone());
                    page
                };
                pages.insert(id, page);
            }
        }
        Ok(())
    }
    pub(crate) fn load_read_view(&self, id: PageId) -> Result<Option<Page>> {
        let Some(view) = &self.read_view else {
            return Ok(None);
        };
        let pages = view
            .pages
            .read()
            .map_err(|_| Error::Invalid("snapshot retention mutex poisoned".into()))?;
        if !view.valid.load(Ordering::Acquire) {
            return Err(Error::Invalid(
                "read snapshot retention budget exceeded".into(),
            ));
        }
        if let Some(page) = pages.get(&id) {
            return Ok(Some(page.as_ref().clone()));
        }
        if let Some(mem) = &self.memory {
            let page = mem
                .get((id - 2) as usize)
                .ok_or_else(|| Error::Corrupt(format!("missing in-memory page {id}")))?;
            return Ok(Some(page.as_ref().clone()));
        }
        if let Some(mmap) = &self.mmap
            && let Some(res) = mmap.validated_payload(id)
        {
            let (kind, payload) = res?;
            return Ok(Some(Page {
                id,
                kind,
                payload: payload.to_vec(),
            }));
        }
        let mut bytes = [0; PAGE_SIZE];
        #[cfg(any(unix, windows))]
        {
            self.file
                .as_ref()
                .expect("file-backed storage")
                .read_exact_at_guarded(&mut bytes, id * PAGE_SIZE as u64)?;
        }
        #[cfg(not(any(unix, windows)))]
        {
            return Err(Error::Unsupported("snapshot positional IO".into()));
        }
        Ok(Some(crate::format::decode_page(
            self.cipher.as_deref(),
            bytes,
            id,
        )?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn expiring_reader_does_not_fail_or_slow_durable_writes() {
        let path =
            std::env::temp_dir().join(format!("opendb-reader-budget-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut writer = Storage::create(&path, 2).unwrap();
        let mut ids = vec![];
        for _ in 0..5 {
            let id = writer.allocate_page().unwrap();
            writer
                .write_page(&Page::new(id, 90, vec![1]).unwrap())
                .unwrap();
            ids.push(id);
        }
        writer.sync().unwrap();
        let mut reader = writer.read_snapshot_with_budget(2 * PAGE_SIZE).unwrap();
        assert_eq!(reader.read_page(ids[0]).unwrap().payload, vec![1]);
        for id in &ids {
            writer
                .write_page(&Page::new(*id, 90, vec![2]).unwrap())
                .unwrap();
        }
        writer.sync().unwrap();
        assert!(reader.read_page(ids[0]).is_err());
        assert_eq!(writer.read_page(ids[0]).unwrap().payload, vec![2]);
        drop(writer);
        assert!(Storage::open(&path, 2).is_err());
        drop(reader);
        let mut current = Storage::open(&path, 2).unwrap();
        assert_eq!(current.read_page(ids[4]).unwrap().payload, vec![2]);
        drop(current);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn supports_many_concurrent_read_snapshots_on_file_storage() {
        let path =
            std::env::temp_dir().join(format!("opendb-many-snapshots-{}.odb", std::process::id()));
        let wal = format!("{}-wal", path.display());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);

        let mut writer = Storage::create(&path, 4).unwrap();
        let id = writer.allocate_page().unwrap();
        writer
            .write_page(&Page::new(id, 90, vec![7, 8, 9]).unwrap())
            .unwrap();
        writer.sync().unwrap();

        let mut snapshots = Vec::new();
        for _ in 0..16 {
            snapshots.push(writer.read_snapshot().unwrap());
        }
        for snap in &mut snapshots {
            assert_eq!(snap.read_page(id).unwrap().payload, vec![7, 8, 9]);
        }
        drop(snapshots);
        drop(writer);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
    }
}
