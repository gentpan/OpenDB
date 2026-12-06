//! Immutable lookups during a SQL mutation. Workers borrow the same statement
//! overlay, then join before the writer can change any page.
use super::*;
use std::thread;

pub(crate) struct LookupPages<'a> {
    storage: &'a Storage,
    changes: &'a Changes,
    // A few repeated roots per worker; collisions only trigger a validated reread.
    cache: [Option<Page>; 8],
}
impl<'a> LookupPages<'a> {
    pub(crate) fn new(storage: &'a Storage, changes: &'a Changes) -> Self {
        Self {
            storage,
            changes,
            cache: Default::default(),
        }
    }
    #[inline]
    fn check_overflow_feature(&self, kind: u16) -> Result<()> {
        if kind == opendb_row::OVERFLOW_PAGE_KIND && self.changes.features & 128 == 0 {
            return Err(Error::Corrupt(
                "overflow page without required file feature".into(),
            ));
        }
        Ok(())
    }
}
impl PageStore for LookupPages<'_> {
    fn verifies_page_checksums(&self) -> bool {
        self.storage.verifies_page_checksums()
    }
    fn with_page<R>(&mut self, id: PageId, visit: impl FnOnce(&Page) -> Result<R>) -> Result<R> {
        if id < 2 || id >= self.changes.page_count {
            return Err(Error::Invalid("page outside transaction range".into()));
        }
        if let Some(page) = self.changes.pages.get(&id) {
            return visit(page);
        }
        let slot = &mut self.cache[id as usize % 8];
        if slot.as_ref().is_none_or(|page| page.id != id) {
            *slot = Some(self.storage.read_shared_page(id)?);
        }
        visit(slot.as_ref().expect("loaded page"))
    }
    fn read_scan_page(&mut self, id: PageId) -> Result<Page> {
        if id < 2 || id >= self.changes.page_count {
            return Err(Error::Invalid("page outside transaction range".into()));
        }
        if let Some(page) = self.changes.pages.get(&id) {
            self.check_overflow_feature(page.kind)?;
            return Ok(page.as_ref().clone());
        }
        let page = self.storage.read_shared_page(id)?;
        self.check_overflow_feature(page.kind)?;
        Ok(page)
    }
    fn read_point_page(&mut self, id: PageId) -> Result<Page> {
        self.read_scan_page(id)
    }
    fn with_point_page<R>(
        &mut self,
        id: PageId,
        visitor: impl FnOnce(u16, &[u8]) -> Result<R>,
    ) -> Result<R> {
        if id < 2 || id >= self.changes.page_count {
            return Err(Error::Invalid("page outside transaction range".into()));
        }
        if let Some(page) = self.changes.pages.get(&id) {
            self.check_overflow_feature(page.kind)?;
            return visitor(page.kind, &page.payload);
        }
        self.storage.with_shared_page_payload(id, |kind, payload| {
            self.check_overflow_feature(kind)?;
            visitor(kind, payload)
        })
    }
    fn read_pages_batch(&mut self, ids: &[PageId]) -> Result<Vec<Page>> {
        let mut out = Vec::with_capacity(ids.len());
        for &id in ids {
            out.push(self.read_scan_page(id)?);
        }
        Ok(out)
    }
    fn read_page(&mut self, id: PageId) -> Result<Page> {
        let page = self.with_page(id, |page| Ok(page.clone()))?;
        self.check_overflow_feature(page.kind)?;
        Ok(page)
    }
    fn write_page(&mut self, _: &Page) -> Result<()> {
        Err(read_only())
    }
    fn allocate_page(&mut self) -> Result<PageId> {
        Err(read_only())
    }
    fn sync(&mut self) -> Result<()> {
        Err(read_only())
    }
}
fn read_only() -> Error {
    Error::Invalid("immutable batch lookup".into())
}

impl View<'_> {
    pub(crate) fn lookup_batch<T: Sync, R: Send>(
        &self,
        items: &[T],
        lookup: impl Fn(&mut LookupPages<'_>, &T) -> Result<R> + Sync,
    ) -> Result<Vec<R>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let read = |chunk: &[T]| {
            let mut pages = LookupPages {
                storage: self.storage,
                changes: self.changes,
                cache: Default::default(),
            };
            chunk
                .iter()
                .map(|item| lookup(&mut pages, item))
                .collect::<Result<Vec<_>>>()
        };
        if items.len() < 32 {
            return read(items);
        }
        thread::scope(|scope| {
            let mut workers = Vec::new();
            for chunk in items.chunks(items.len().div_ceil(8)) {
                // Thread quotas are common in embedded callers. The same lookup
                // remains valid on the caller's thread if a worker is unavailable.
                workers.push(
                    match thread::Builder::new().spawn_scoped(scope, || read(chunk)) {
                        Ok(worker) => Ok(worker),
                        Err(_) => Err(read(chunk)),
                    },
                );
            }
            let mut results = Vec::with_capacity(items.len());
            for worker in workers {
                let batch = match worker {
                    Ok(worker) => worker
                        .join()
                        .map_err(|_| Error::Invalid("batch lookup worker panicked".into()))?,
                    Err(batch) => batch,
                };
                results.extend(batch?);
            }
            Ok(results)
        })
    }
}
