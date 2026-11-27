use crate::{Error, Page, PageId, PageStore, Result};
use opendb_catalog::Catalog;
use opendb_storage::{MAX_PAYLOAD, Storage};
use std::{collections::BTreeMap, sync::Arc};

// Bound staged payloads to 16 MiB. Savepoints/serialization add overhead.
const MAX_STAGED_PAGES: usize = 4096;

#[derive(Clone)]
pub(crate) struct Changes {
    pub pages: BTreeMap<PageId, Arc<Page>>,
    pub page_count: u64,
    pub catalog_root: PageId,
    pub features: u64,
    pub heap_hints: BTreeMap<u64, PageId>,
}
impl Changes {
    pub fn new(storage: &Storage) -> Self {
        let info = storage.info();
        Self {
            pages: BTreeMap::new(),
            page_count: info.page_count,
            catalog_root: info.catalog_root,
            features: info.feature_flags & !1,
            heap_hints: BTreeMap::new(),
        }
    }
}
#[derive(Clone)]
pub(crate) struct Pending {
    pub changes: Changes,
    pub catalog: Catalog,
}

pub(crate) struct View<'a> {
    pub storage: &'a mut Storage,
    pub changes: &'a mut Changes,
    pub columns: &'a mut crate::column_cache::ColumnCache,
}
impl View<'_> {
    pub fn load_column(
        &mut self,
        segment: crate::ColumnSegment,
    ) -> Result<Arc<crate::ColumnBatch>> {
        let identity = (segment.table_id, segment.anchor);
        if let Some(batch) = self.columns.get(identity)? {
            return Ok(batch);
        }
        let batch = Arc::new(segment.load(self)?);
        self.columns.insert(identity, batch.clone());
        Ok(batch)
    }
    pub fn set_catalog_root(&mut self, root: PageId) {
        self.changes.catalog_root = root;
    }
    fn check_id(&self, id: PageId) -> Result<()> {
        if id < 2 || id >= self.changes.page_count {
            Err(Error::Invalid("page outside transaction range".into()))
        } else {
            Ok(())
        }
    }
}
impl PageStore for View<'_> {
    fn read_scan_page(&mut self, id: PageId) -> Result<Page> {
        self.check_id(id)?;
        if let Some(page) = self.changes.pages.get(&id) {
            return Ok(page.as_ref().clone());
        }
        self.storage.read_scan_page(id)
    }
    fn with_page<R>(&mut self, id: PageId, visitor: impl FnOnce(&Page) -> Result<R>) -> Result<R> {
        self.check_id(id)?;
        if let Some(page) = self.changes.pages.get(&id) {
            return visitor(page);
        }
        self.storage.with_page(id, visitor)
    }
    fn read_page(&mut self, id: PageId) -> Result<Page> {
        self.check_id(id)?;
        if let Some(page) = self.changes.pages.get(&id) {
            return Ok(page.as_ref().clone());
        }
        self.storage.read_page(id)
    }
    fn write_page(&mut self, page: &Page) -> Result<()> {
        self.write_owned_page(page.clone())
    }
    fn write_owned_page(&mut self, page: Page) -> Result<()> {
        self.check_id(page.id)?;
        if page.payload.len() > MAX_PAYLOAD {
            return Err(Error::Invalid("oversized page payload".into()));
        }
        // CAT3 carries table revisions and published analytical-snapshot metadata.
        if page.kind == 2
            && (page.payload.starts_with(b"CAT3")
                || page.payload.starts_with(b"CAT4")
                || page.payload.starts_with(b"CAT5"))
        {
            self.changes.features |= 2;
        }
        if page.kind == 2
            && (page.payload.starts_with(b"CAT4") || page.payload.starts_with(b"CAT5"))
        {
            self.changes.features |= 8;
        }
        if page.kind == 2 && page.payload.starts_with(b"CAT5") {
            self.changes.features |= 16;
        }
        // CMD2 requires the LZ4 column-segment reader, atomically with its pages.
        if page.kind == 7 && page.payload.starts_with(b"CMD2") {
            self.changes.features |= 4;
        }
        if !self.changes.pages.contains_key(&page.id)
            && self.changes.pages.len() >= MAX_STAGED_PAGES
        {
            return Err(Error::Invalid(
                "transaction exceeds 4096 staged pages".into(),
            ));
        }
        self.changes.pages.insert(page.id, Arc::new(page));
        Ok(())
    }
    fn allocate_page(&mut self) -> Result<PageId> {
        if self.changes.pages.len() >= MAX_STAGED_PAGES {
            return Err(Error::Invalid(
                "transaction exceeds 4096 staged pages".into(),
            ));
        }
        let id = self.changes.page_count;
        let next = id
            .checked_add(1)
            .filter(|n| n.checked_mul(4096).is_some())
            .ok_or_else(|| Error::Invalid("file size limit reached".into()))?;
        self.changes
            .pages
            .insert(id, Arc::new(Page::new(id, 0, vec![])?));
        self.changes.page_count = next;
        Ok(id)
    }
    fn sync(&mut self) -> Result<()> {
        Err(Error::Invalid(
            "cannot sync uncommitted transaction; use commit".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn owned_writes_share_borrowed_validation_and_preserve_payload_allocation() {
        let path = std::env::temp_dir().join(format!("opendb-owned-page-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut storage = Storage::create(&path, 64).unwrap();
        let mut changes = Changes::new(&storage);
        let mut columns = crate::column_cache::ColumnCache::new(64 * 1024 * 1024);
        let mut view = View {
            storage: &mut storage,
            changes: &mut changes,
            columns: &mut columns,
        };
        let id = view.allocate_page().unwrap();
        let page = Page::new(id, 9, vec![42; 100]).unwrap();
        let allocation = page.payload.as_ptr();
        view.write_owned_page(page).unwrap();
        assert_eq!(view.changes.pages[&id].payload.as_ptr(), allocation);
        view.with_page(id, |page| {
            assert_eq!(page.payload.as_ptr(), allocation);
            Ok(())
        })
        .unwrap();
        assert!(view.with_page(1, |_| Ok(())).is_err());
        assert!(
            view.with_page(id, |_| Err::<(), _>(Error::Invalid("visitor".into())))
                .is_err()
        );
        assert_eq!(view.read_page(id).unwrap().payload, vec![42; 100]);
        assert_eq!(view.read_scan_page(id).unwrap().payload, vec![42; 100]);
        assert!(view.read_scan_page(1).is_err());
        for page in [
            Page {
                id: 1,
                kind: 9,
                payload: vec![],
            },
            Page {
                id,
                kind: 9,
                payload: vec![0; MAX_PAYLOAD + 1],
            },
        ] {
            assert!(view.write_page(&page).is_err());
            assert!(view.write_owned_page(page).is_err());
        }
        assert_eq!(view.changes.pages[&id].payload, vec![42; 100]);
        drop(storage);
        std::fs::remove_file(&path).unwrap();
    }
}
