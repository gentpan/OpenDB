use crate::{Error, Page, PageId, PageStore, Result};
use opendb_catalog::Catalog;
use opendb_storage::{MAX_PAYLOAD, Storage};
use std::{collections::BTreeMap, sync::Arc};

// Bound staged payloads to 256 MiB (65,536 pages). Savepoints/serialization add overhead.
const MAX_STAGED_PAGES: usize = 65_536;

pub(crate) struct TxStagedTable {
    pub table_name: String,
    pub table_id: u64,
    pub pk_col: usize,
    pub pk_anchor: PageId,
    pub last_pk: Option<i64>,
    pub stager: opendb_column::AnalyticsColumnStager,
}

#[derive(Clone)]
pub(crate) struct Changes {
    pub pages: BTreeMap<PageId, Arc<Page>>,
    pub page_count: u64,
    pub catalog_root: PageId,
    pub features: u64,
    pub heap_hints: BTreeMap<u64, PageId>,
    // First reclaimed page since the last insertion in this transaction.
    pub reclaim_hints: BTreeMap<u64, PageId>,
    pub freelist_root: PageId,
    pub freelist_head: Option<crate::freelist::FreelistHead>,
    page_undo: Vec<(PageId, Option<Arc<Page>>)>,
    undo_active: bool,
}
pub(crate) struct ChangesCheckpoint {
    undo_start: usize,
    had_undo: bool,
    page_count: u64,
    catalog_root: PageId,
    features: u64,
    freelist_root: PageId,
    freelist_head: Option<crate::freelist::FreelistHead>,
    heap_hints: BTreeMap<u64, PageId>,
    reclaim_hints: BTreeMap<u64, PageId>,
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
            reclaim_hints: BTreeMap::new(),
            freelist_root: 0,
            freelist_head: None,
            page_undo: Vec::new(),
            undo_active: false,
        }
    }
    #[inline]
    pub fn set_page(&mut self, id: PageId, page: Arc<Page>) {
        let prev = self.pages.insert(id, page);
        if self.undo_active {
            self.page_undo.push((id, prev));
        }
    }
    #[inline]
    pub fn remove_page(&mut self, id: PageId) {
        let prev = self.pages.remove(&id);
        if prev.is_some() && self.undo_active {
            self.page_undo.push((id, prev));
        }
    }
    pub fn begin_undo(&mut self) -> ChangesCheckpoint {
        let had_undo = self.undo_active;
        self.undo_active = true;
        let undo_start = self.page_undo.len();
        ChangesCheckpoint {
            undo_start,
            had_undo,
            page_count: self.page_count,
            catalog_root: self.catalog_root,
            features: self.features,
            freelist_root: self.freelist_root,
            freelist_head: self.freelist_head.clone(),
            heap_hints: self.heap_hints.clone(),
            reclaim_hints: self.reclaim_hints.clone(),
        }
    }
    pub fn commit_undo(&mut self, cp: &ChangesCheckpoint) {
        if !cp.had_undo {
            self.page_undo.clear();
            self.undo_active = false;
        }
    }
    pub fn rollback_undo(&mut self, cp: ChangesCheckpoint) {
        while self.page_undo.len() > cp.undo_start {
            if let Some((id, prev)) = self.page_undo.pop() {
                match prev {
                    Some(page) => {
                        self.pages.insert(id, page);
                    }
                    None => {
                        self.pages.remove(&id);
                    }
                }
            }
        }
        if !cp.had_undo {
            self.undo_active = false;
        }
        self.page_count = cp.page_count;
        self.catalog_root = cp.catalog_root;
        self.features = cp.features;
        self.freelist_root = cp.freelist_root;
        self.freelist_head = cp.freelist_head;
        self.heap_hints = cp.heap_hints;
        self.reclaim_hints = cp.reclaim_hints;
    }
}
pub(crate) struct Pending {
    pub changes: Changes,
    pub catalog: Catalog,
    pub staged: Option<TxStagedTable>,
}
impl Clone for Pending {
    fn clone(&self) -> Self {
        assert!(
            self.staged.is_none(),
            "staged analytics rows must be materialized before cloning pending"
        );
        Self {
            changes: self.changes.clone(),
            catalog: self.catalog.clone(),
            staged: None,
        }
    }
}

pub(crate) struct View<'a> {
    pub storage: &'a mut Storage,
    pub changes: &'a mut Changes,
    pub columns: &'a mut crate::column_cache::ColumnCache,
}
#[cfg(any(unix, windows))]
pub(crate) mod lookup;

pub(crate) enum AnalyticsStage1 {
    Covered(Arc<crate::ColumnBatch>),
    PredicateOnly {
        batch: Arc<crate::ColumnBatch>,
        manifest: Option<opendb_column::ParsedSegmentManifest>,
        chunk_cache: Option<opendb_column::Cmd3ChunkCache>,
        cache_after_stage1: bool,
    },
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
    pub fn load_analytics_manifest(
        &mut self,
        table: &opendb_catalog::Table,
    ) -> Result<Arc<opendb_column::AnalyticsManifest>> {
        let Some(meta) = &table.analytics else {
            return Ok(Arc::new(opendb_column::AnalyticsManifest::empty(table.id)));
        };
        let key = (table.id, table.revision, meta.manifest_root);
        if let Some(cached) = self.columns.get_manifest(key) {
            return Ok(cached);
        }
        let manifest = Arc::new(opendb_column::AnalyticsManifest::load(
            self,
            meta.manifest_root,
            table.id,
        )?);
        self.columns.insert_manifest(key, manifest.clone());
        Ok(manifest)
    }
    pub fn load_deletion_bits(
        &mut self,
        table: &opendb_catalog::Table,
        seg_id: u64,
        del_page: PageId,
    ) -> Result<Arc<[u8]>> {
        self.load_deletion_bits_by_id(table.id, table.revision, seg_id, del_page)
    }
    pub fn load_deletion_bits_by_id(
        &mut self,
        table_id: u64,
        table_revision: u64,
        seg_id: u64,
        del_page: PageId,
    ) -> Result<Arc<[u8]>> {
        let key = (table_id, table_revision, del_page);
        if let Some(cached) = self.columns.get_deletion_bits(key) {
            return Ok(cached);
        }
        let page = self.read_point_page(del_page)?;
        let del = opendb_column::DeletionBitmap::decode(&page, table_id, seg_id)?;
        let bits: Arc<[u8]> = Arc::from(del.bits);
        self.columns.insert_deletion_bits(key, bits.clone());
        Ok(bits)
    }
    #[inline]
    pub fn has_cached_analytics_entry(&self, table_id: u64, seg_id: u64) -> bool {
        let identity = (table_id, seg_id | opendb_column::COLD_RECORD_FLAG);
        self.columns.has_entry(identity)
    }
    #[inline]
    pub fn with_covered_analytics<R>(
        &self,
        table_id: u64,
        seg_id: u64,
        req: &[bool],
        f: impl FnOnce(&crate::ColumnBatch) -> Result<R>,
    ) -> Option<Result<R>> {
        let identity = (table_id, seg_id | opendb_column::COLD_RECORD_FLAG);
        self.columns.with_covered_batch(identity, req, f)
    }
    pub fn has_cached_analytics(
        &self,
        table_id: u64,
        seg_id: u64,
        retained: Option<&[bool]>,
    ) -> bool {
        let identity = (table_id, seg_id | opendb_column::COLD_RECORD_FLAG);
        self.columns.covers(identity, retained.unwrap_or(&[]))
    }
    pub fn record_cold_point_lookup(&mut self, table_id: u64, seg_id: u64) -> bool {
        let identity = (table_id, seg_id | opendb_column::COLD_RECORD_FLAG);
        self.columns.should_promote_point_lookup(identity)
    }
    pub fn load_analytics_column(
        &mut self,
        table_id: u64,
        seg_id: u64,
        segment: crate::ColumnSegment,
        retained: Option<&[bool]>,
    ) -> Result<Arc<crate::ColumnBatch>> {
        self.load_analytics_column_with_manifest_page(table_id, seg_id, segment, retained, None)
    }
    pub fn load_analytics_column_with_manifest_page(
        &mut self,
        table_id: u64,
        seg_id: u64,
        segment: crate::ColumnSegment,
        retained: Option<&[bool]>,
        manifest_page: Option<&Page>,
    ) -> Result<Arc<crate::ColumnBatch>> {
        let identity = (table_id, seg_id | opendb_column::COLD_RECORD_FLAG);
        let req = retained.unwrap_or(&[]);
        if let Some(cached) = self.columns.get(identity)? {
            if cached.covers(req) {
                return Ok(cached);
            }
            let missing = cached.missing_mask(req);
            let delta = match manifest_page {
                Some(page) => segment.load_projected_analytics_from_page(self, page, &missing)?,
                None => segment.load_projected_analytics(self, &missing)?,
            };
            let merged = cached.merge_projected(&delta)?;
            return self.columns.insert_analytics(identity, merged);
        }
        let batch = match (retained, manifest_page) {
            (Some(mask), Some(page)) => {
                segment.load_projected_analytics_from_page(self, page, mask)?
            }
            (None, Some(page)) => segment.load_projected_analytics_from_page(self, page, &[])?,
            (Some(mask), None) => segment.load_projected_analytics(self, mask)?,
            (None, None) => segment.load_projected_analytics(self, &[])?,
        };
        self.columns.insert_analytics(identity, batch)
    }
    pub fn load_analytics_column_stage1(
        &mut self,
        table_id: u64,
        seg_id: u64,
        segment: crate::ColumnSegment,
        pred_mask: &[bool],
        full_mask: Option<&[bool]>,
    ) -> Result<AnalyticsStage1> {
        self.load_analytics_column_stage1_with_page(
            table_id, seg_id, segment, pred_mask, full_mask, None,
        )
    }
    pub fn load_analytics_column_stage1_with_page(
        &mut self,
        table_id: u64,
        seg_id: u64,
        segment: crate::ColumnSegment,
        pred_mask: &[bool],
        full_mask: Option<&[bool]>,
        manifest_page: Option<&Page>,
    ) -> Result<AnalyticsStage1> {
        let identity = (table_id, seg_id | opendb_column::COLD_RECORD_FLAG);
        let full_req = full_mask.unwrap_or(&[]);
        if let Some(cached) = self.columns.get(identity)? {
            if cached.covers(full_req) {
                return Ok(AnalyticsStage1::Covered(cached));
            }
            if cached.covers(pred_mask) {
                return Ok(AnalyticsStage1::PredicateOnly {
                    batch: cached,
                    manifest: None,
                    chunk_cache: None,
                    cache_after_stage1: false,
                });
            }
            let manifest = match manifest_page {
                Some(page) => segment.parse_manifest_page(page)?,
                None => segment.read_manifest(self)?,
            };
            let mut chunk_cache = match &manifest {
                opendb_column::ParsedSegmentManifest::Cmd3(m) => {
                    Some(opendb_column::Cmd3ChunkCache::new(m.chunk_count()))
                }
                opendb_column::ParsedSegmentManifest::Legacy => None,
            };
            let missing = cached.missing_mask(pred_mask);
            let delta = segment.load_projected_analytics_cached(
                self,
                &manifest,
                &missing,
                chunk_cache.as_mut(),
            )?;
            let merged = Arc::new(cached.merge_projected(&delta)?);
            return Ok(AnalyticsStage1::PredicateOnly {
                batch: merged,
                manifest: Some(manifest),
                chunk_cache,
                cache_after_stage1: true,
            });
        }
        let manifest = match manifest_page {
            Some(page) => segment.parse_manifest_page(page)?,
            None => segment.read_manifest(self)?,
        };
        let mut chunk_cache = match &manifest {
            opendb_column::ParsedSegmentManifest::Cmd3(m) => {
                Some(opendb_column::Cmd3ChunkCache::new(m.chunk_count()))
            }
            opendb_column::ParsedSegmentManifest::Legacy => None,
        };
        let batch = Arc::new(segment.load_projected_analytics_cached(
            self,
            &manifest,
            pred_mask,
            chunk_cache.as_mut(),
        )?);
        Ok(AnalyticsStage1::PredicateOnly {
            batch,
            manifest: Some(manifest),
            chunk_cache,
            cache_after_stage1: true,
        })
    }
    pub fn cache_analytics_batch(
        &mut self,
        table_id: u64,
        seg_id: u64,
        batch: &Arc<crate::ColumnBatch>,
    ) {
        let identity = (table_id, seg_id | opendb_column::COLD_RECORD_FLAG);
        let _ = self
            .columns
            .insert_analytics(identity, batch.as_ref().clone());
    }
    #[allow(clippy::too_many_arguments)]
    pub fn load_analytics_column_stage2(
        &mut self,
        table_id: u64,
        seg_id: u64,
        segment: crate::ColumnSegment,
        base: Arc<crate::ColumnBatch>,
        full_mask: Option<&[bool]>,
        manifest: Option<&opendb_column::ParsedSegmentManifest>,
        chunk_cache: Option<&mut opendb_column::Cmd3ChunkCache>,
        cache_after_stage1: bool,
    ) -> Result<Arc<crate::ColumnBatch>> {
        let identity = (table_id, seg_id | opendb_column::COLD_RECORD_FLAG);
        let full_req = full_mask.unwrap_or(&[]);
        if base.covers(full_req) {
            if cache_after_stage1 {
                return self
                    .columns
                    .insert_analytics(identity, base.as_ref().clone());
            }
            return Ok(base);
        }
        let missing = base.missing_mask(full_req);
        let delta = match manifest {
            Some(m) => segment.load_projected_analytics_cached(self, m, &missing, chunk_cache)?,
            None => segment.load_projected_analytics(self, &missing)?,
        };
        let merged = base.merge_projected(&delta)?;
        self.columns.insert_analytics(identity, merged)
    }
    pub fn set_catalog_root(&mut self, root: PageId) {
        self.changes.catalog_root = root;
    }
    fn check_staged_page_limit(&self, already_staged: bool) -> Result<()> {
        if !already_staged && self.changes.pages.len() >= MAX_STAGED_PAGES {
            return Err(Error::Invalid(format!(
                "transaction exceeds {MAX_STAGED_PAGES} staged pages"
            )));
        }
        Ok(())
    }

    fn allocate_raw_page(&mut self) -> Result<PageId> {
        self.check_staged_page_limit(false)?;
        let id = self.changes.page_count;
        let next = id
            .checked_add(1)
            .filter(|n| n.checked_mul(4096).is_some())
            .ok_or_else(|| Error::Invalid("file size limit reached".into()))?;
        self.changes
            .set_page(id, Arc::new(Page::new(id, 0, vec![])?));
        self.changes.page_count = next;
        Ok(id)
    }
    fn ensure_freelist_head(&mut self) -> Result<()> {
        if self.changes.freelist_head.is_none() && self.changes.freelist_root != 0 {
            let page = self.read_page(self.changes.freelist_root)?;
            self.changes.freelist_head = Some(crate::freelist::FreelistHead::decode(&page)?);
        }
        Ok(())
    }
    pub fn free_pages(&mut self, ids: &[PageId]) -> Result<()> {
        for &id in ids {
            self.check_id(id)?;
            self.ensure_freelist_head()?;
            match &mut self.changes.freelist_head {
                None => {
                    self.changes.freelist_root = id;
                    self.changes.freelist_head = Some(crate::freelist::FreelistHead {
                        page_id: id,
                        next: 0,
                        pages: Vec::new(),
                        dirty: true,
                    });
                }
                Some(head) if head.pages.len() >= crate::freelist::FREELIST_CAP => {
                    let full = head.encode()?;
                    let old_id = head.page_id;
                    *head = crate::freelist::FreelistHead {
                        page_id: id,
                        next: old_id,
                        pages: Vec::new(),
                        dirty: true,
                    };
                    self.changes.freelist_root = id;
                    self.changes.set_page(old_id, Arc::new(full));
                }
                Some(head) => {
                    head.pages.push(id);
                    head.dirty = true;
                }
            }
        }
        Ok(())
    }
    pub fn flush_freelist(&mut self, catalog: &mut Catalog) -> Result<()> {
        let dirty_page = if let Some(head) = self.changes.freelist_head.as_mut()
            && head.dirty
        {
            head.dirty = false;
            Some(head.encode()?)
        } else {
            None
        };
        if let Some(page) = dirty_page {
            self.write_owned_page(page)?;
        }
        if self.changes.freelist_root != catalog.freelist_root() {
            catalog.set_freelist_root(self, self.changes.freelist_root)?;
        }
        Ok(())
    }
    fn check_id(&self, id: PageId) -> Result<()> {
        if id < 2 || id >= self.changes.page_count {
            Err(Error::Invalid("page outside transaction range".into()))
        } else {
            Ok(())
        }
    }
}
pub(crate) fn is_compact_index_kind(kind: u16) -> bool {
    matches!(
        kind,
        opendb_index::BYTE_LEAF_KIND
            | opendb_index::BYTE_INTERNAL_KIND
            | opendb_index::BYTE_ANCHOR_KIND
    )
}

pub(crate) fn check_page_kind_feature(features: u64, kind: u16) -> Result<()> {
    if kind == opendb_row::OVERFLOW_PAGE_KIND && features & 128 == 0 {
        return Err(Error::Corrupt(
            "overflow page without required file feature".into(),
        ));
    }
    if is_compact_index_kind(kind) && features & 4096 == 0 {
        return Err(Error::Corrupt(
            "compact index page without required file feature".into(),
        ));
    }
    Ok(())
}

impl PageStore for View<'_> {
    fn verifies_page_checksums(&self) -> bool {
        self.storage.verifies_page_checksums()
    }
    fn read_scan_page(&mut self, id: PageId) -> Result<Page> {
        self.check_id(id)?;
        let page = if let Some(page) = self.changes.pages.get(&id) {
            page.as_ref().clone()
        } else {
            self.storage.read_scan_page(id)?
        };
        check_page_kind_feature(self.changes.features, page.kind)?;
        Ok(page)
    }
    fn read_pages_batch(&mut self, ids: &[PageId]) -> Result<Vec<Page>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        for &id in ids {
            self.check_id(id)?;
        }
        let out = if self.changes.pages.is_empty()
            || ids.iter().all(|id| !self.changes.pages.contains_key(id))
        {
            self.storage.read_pages_batch(ids)?
        } else {
            let mut out = Vec::with_capacity(ids.len());
            let mut i = 0usize;
            while i < ids.len() {
                if let Some(page) = self.changes.pages.get(&ids[i]) {
                    out.push(page.as_ref().clone());
                    i += 1;
                } else {
                    let start = i;
                    i += 1;
                    while i < ids.len() && !self.changes.pages.contains_key(&ids[i]) {
                        i += 1;
                    }
                    out.extend(self.storage.read_pages_batch(&ids[start..i])?);
                }
            }
            out
        };
        for page in &out {
            check_page_kind_feature(self.changes.features, page.kind)?;
        }
        Ok(out)
    }
    fn with_page<R>(&mut self, id: PageId, visitor: impl FnOnce(&Page) -> Result<R>) -> Result<R> {
        self.check_id(id)?;
        let features = self.changes.features;
        if let Some(page) = self.changes.pages.get(&id) {
            check_page_kind_feature(features, page.kind)?;
            return visitor(page);
        }
        self.storage.with_page(id, |page| {
            check_page_kind_feature(features, page.kind)?;
            visitor(page)
        })
    }
    fn with_point_page<R>(
        &mut self,
        id: PageId,
        visitor: impl FnOnce(u16, &[u8]) -> Result<R>,
    ) -> Result<R> {
        self.check_id(id)?;
        let features = self.changes.features;
        if let Some(page) = self.changes.pages.get(&id) {
            check_page_kind_feature(features, page.kind)?;
            return visitor(page.kind, &page.payload);
        }
        self.storage.with_point_page(id, |kind, payload| {
            check_page_kind_feature(features, kind)?;
            visitor(kind, payload)
        })
    }
    fn read_point_page(&mut self, id: PageId) -> Result<Page> {
        self.check_id(id)?;
        let page = if let Some(page) = self.changes.pages.get(&id) {
            page.as_ref().clone()
        } else {
            self.storage.read_point_page(id)?
        };
        check_page_kind_feature(self.changes.features, page.kind)?;
        Ok(page)
    }
    fn read_page(&mut self, id: PageId) -> Result<Page> {
        self.check_id(id)?;
        let page = if let Some(page) = self.changes.pages.get(&id) {
            page.as_ref().clone()
        } else {
            self.storage.read_page(id)?
        };
        check_page_kind_feature(self.changes.features, page.kind)?;
        Ok(page)
    }
    fn write_page(&mut self, page: &Page) -> Result<()> {
        self.write_owned_page(page.clone())
    }
    fn write_owned_page(&mut self, page: Page) -> Result<()> {
        self.check_id(page.id)?;
        if page.payload.len() > MAX_PAYLOAD {
            return Err(Error::Invalid("oversized page payload".into()));
        }
        // CAT6 wraps the existing snapshot layout with a persisted heap cursor.
        // CAT7 adds analytics tier and/or freelist metadata.
        let catalog_version = if page.kind == 2 && page.payload.starts_with(b"CAT7") {
            let flags = page.payload.get(29).copied().unwrap_or(0);
            if flags & 1 != 0 {
                self.changes.features |= 512;
            }
            if flags & 6 != 0 {
                self.changes.features |= 1024;
            }
            page.payload.get(28).copied()
        } else if page.kind == 2 && page.payload.starts_with(b"CAT6") {
            self.changes.features |= 512;
            page.payload.get(28).copied()
        } else if page.kind == 2 && page.payload.starts_with(b"CAT") {
            page.payload.get(3).copied()
        } else {
            None
        };
        if matches!(catalog_version, Some(b'3' | b'4' | b'5')) {
            self.changes.features |= 2;
        }
        if matches!(catalog_version, Some(b'4' | b'5')) {
            self.changes.features |= 8;
        }
        if catalog_version == Some(b'5') {
            self.changes.features |= 16;
        }
        if page.kind == opendb_row::OVERFLOW_PAGE_KIND {
            self.changes.features |= 128;
        }
        if is_compact_index_kind(page.kind) {
            self.changes.features |= 4096;
        }
        // CMD2/CMD3 require the LZ4 column-segment reader, atomically with their pages.
        if page.kind == 7
            && (page.payload.starts_with(b"CMD2") || page.payload.starts_with(b"CMD3"))
        {
            self.changes.features |= 4;
        }
        self.check_staged_page_limit(self.changes.pages.contains_key(&page.id))?;
        self.changes.set_page(page.id, Arc::new(page));
        Ok(())
    }
    fn allocate_page(&mut self) -> Result<PageId> {
        self.check_staged_page_limit(false)?;
        self.ensure_freelist_head()?;
        if let Some(head) = &mut self.changes.freelist_head {
            let id = if let Some(id) = head.pages.pop() {
                head.dirty = true;
                id
            } else {
                let id = head.page_id;
                let next = head.next;
                self.changes.freelist_root = next;
                self.changes.freelist_head = None;
                id
            };
            self.changes
                .set_page(id, Arc::new(Page::new(id, 0, vec![])?));
            return Ok(id);
        }
        self.allocate_raw_page()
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
        let mut columns = crate::column_cache::ColumnCache::new(128 * 1024 * 1024);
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
