//! Structural validation without collecting all heap records or index entries.
use crate::{
    BTree, CancellationToken, Catalog, ColumnSegment, ColumnSnapshot, Database, Error, PAGE_SIZE,
    Page, PageId, PageStore, Result, decode_record, hybrid, integer_key,
};
use std::{collections::BTreeMap, ops::Bound};

/// Lightweight whole-database storage metrics for runtime `opendb_storage_stats()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageSummary {
    pub page_size: usize,
    pub page_count: u64,
    pub wal_bytes: usize,
    pub freelist_pages: u64,
}

/// Per-table page breakdown returned by [`Database::storage_stats`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableStorageStats {
    pub name: String,
    pub heap_pages: u64,
    pub overflow_pages: u64,
    pub pk_pages: u64,
    pub analytics_pages: u64,
    pub secondary_index_pages: u64,
}

/// Whole-database storage layout summary returned by [`Database::storage_stats`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageStats {
    pub page_size: usize,
    pub page_count: u64,
    pub wal_bytes: usize,
    pub freelist_pages: u64,
    pub kind_counts: BTreeMap<u16, u64>,
    pub tables: Vec<TableStorageStats>,
}

enum ReadBackend<'a, 'b> {
    View(&'a mut crate::transaction::View<'b>),
    Mmap(opendb_storage::CommittedMmapStore),
}

impl PageStore for ReadBackend<'_, '_> {
    fn verifies_page_checksums(&self) -> bool {
        match self {
            Self::View(v) => v.verifies_page_checksums(),
            Self::Mmap(m) => m.verifies_page_checksums(),
        }
    }
    fn has_zero_copy_store(&self) -> bool {
        match self {
            Self::View(v) => v.has_zero_copy_store(),
            Self::Mmap(m) => m.has_zero_copy_store(),
        }
    }
    fn read_page(&mut self, id: PageId) -> Result<Page> {
        match self {
            Self::View(v) => v.read_page(id),
            Self::Mmap(m) => m.read_page(id),
        }
    }
    fn read_scan_page(&mut self, id: PageId) -> Result<Page> {
        match self {
            Self::View(v) => v.read_scan_page(id),
            Self::Mmap(m) => m.read_scan_page(id),
        }
    }
    fn read_point_page(&mut self, id: PageId) -> Result<Page> {
        match self {
            Self::View(v) => v.read_point_page(id),
            Self::Mmap(m) => m.read_point_page(id),
        }
    }
    fn with_point_page<R>(
        &mut self,
        id: PageId,
        visitor: impl FnOnce(u16, &[u8]) -> Result<R>,
    ) -> Result<R> {
        match self {
            Self::View(v) => v.with_point_page(id, visitor),
            Self::Mmap(m) => m.with_point_page(id, visitor),
        }
    }
    fn write_page(&mut self, _: &Page) -> Result<()> {
        Err(Error::Invalid("integrity check is read-only".into()))
    }
    fn allocate_page(&mut self) -> Result<PageId> {
        Err(Error::Invalid("integrity check is read-only".into()))
    }
    fn sync(&mut self) -> Result<()> {
        Err(Error::Invalid("integrity check is read-only".into()))
    }
}

/// All nested structural traversals observe cancellation between page reads,
/// including catalog chains, column chunks and B+Tree recursion.
struct CheckedStore<'a, S> {
    inner: &'a mut S,
    cancellation: &'a CancellationToken,
}
impl<S: PageStore> PageStore for CheckedStore<'_, S> {
    fn verifies_page_checksums(&self) -> bool {
        self.inner.verifies_page_checksums()
    }
    fn has_zero_copy_store(&self) -> bool {
        self.inner.has_zero_copy_store()
    }
    fn read_page(&mut self, id: PageId) -> Result<Page> {
        self.cancellation.check()?;
        let page = self.inner.read_page(id)?;
        self.cancellation.check()?;
        Ok(page)
    }
    fn read_scan_page(&mut self, id: PageId) -> Result<Page> {
        self.cancellation.check()?;
        let page = self.inner.read_scan_page(id)?;
        self.cancellation.check()?;
        Ok(page)
    }
    fn read_point_page(&mut self, id: PageId) -> Result<Page> {
        self.cancellation.check()?;
        let page = self.inner.read_point_page(id)?;
        self.cancellation.check()?;
        Ok(page)
    }
    fn with_point_page<R>(
        &mut self,
        id: PageId,
        visitor: impl FnOnce(u16, &[u8]) -> Result<R>,
    ) -> Result<R> {
        self.cancellation.check()?;
        let res = self.inner.with_point_page(id, visitor)?;
        self.cancellation.check()?;
        Ok(res)
    }
    fn write_page(&mut self, _: &Page) -> Result<()> {
        Err(Error::Invalid("integrity check is read-only".into()))
    }
    fn allocate_page(&mut self) -> Result<PageId> {
        Err(Error::Invalid("integrity check is read-only".into()))
    }
    fn sync(&mut self) -> Result<()> {
        Err(Error::Invalid("integrity check is read-only".into()))
    }
}

impl Database {
    pub fn check(&mut self) -> Result<u64> {
        self.check_with_cancellation(&CancellationToken::new())
    }

    /// Validates the current transaction view. Does not commit, roll back, or
    /// change connection health when cancelled. Memory includes page-visit sets
    /// and one heap batch, rather than complete heap and index result sets.
    /// Individual I/O, decoding and allocation operations are not preemptible.
    pub fn check_with_cancellation(&mut self, cancellation: &CancellationToken) -> Result<u64> {
        cancellation.check()?;
        self.materialize_tx_staging()?;
        self.validate_sql_schema(cancellation)?;
        self.validate_sql_indexes(cancellation, true)?;
        let tables: Vec<_> = self.active_catalog().tables().cloned().collect();
        self.read(|view| {
            let page_count = view.changes.page_count;
            let catalog_root = view.changes.catalog_root;
            let mut backend = if view.changes.pages.is_empty()
                && let Some(mmap) = view.storage.committed_mmap_store()
            {
                ReadBackend::Mmap(mmap)
            } else {
                ReadBackend::View(view)
            };
            let mut store = CheckedStore {
                inner: &mut backend,
                cancellation,
            };
            let loaded = Catalog::load(&mut store, catalog_root)?;
            if loaded.tables().cloned().collect::<Vec<_>>() != tables {
                return Err(Error::Corrupt(
                    "catalog cache differs from stored metadata".into(),
                ));
            }
            let freed_pages =
                crate::freelist::collect_all(&mut store, loaded.freelist_root(), page_count)?;
            for id in 2..page_count {
                if freed_pages.contains(&id) {
                    continue;
                }
                let kind = store.with_point_page(id, |kind, _| Ok(kind))?;
                if kind == opendb_column::SNAPSHOT_MANIFEST_KIND {
                    let page = store.read_point_page(id)?;
                    let mut decoder = opendb_common::Decoder::new(&page.payload);
                    decoder.take(4)?;
                    let root = decoder.u64()?;
                    let table_id = decoder.u64()?;
                    let revision = decoder.u64()?;
                    if root < 2 || root >= page_count {
                        return Err(Error::Corrupt(
                            "snapshot owner is outside allocated range".into(),
                        ));
                    }
                    if root == id {
                        let table = tables
                            .iter()
                            .find(|table| table.id == table_id)
                            .ok_or_else(|| {
                                Error::Corrupt("snapshot references an unknown table".into())
                            })?;
                        if !table.column_snapshot.as_ref().is_some_and(|snapshot| {
                            snapshot.root == root && snapshot.revision == revision
                        }) {
                            hybrid::check_snapshot(
                                &mut store,
                                table,
                                ColumnSnapshot {
                                    root,
                                    table_id,
                                    revision,
                                },
                                false,
                                cancellation,
                            )?;
                        }
                    }
                } else if kind == opendb_column::COLUMN_MANIFEST_KIND {
                    let page = store.read_point_page(id)?;
                    let mut decoder = opendb_common::Decoder::new(&page.payload);
                    decoder.take(4)?;
                    let table_id = decoder.u64()?;
                    let table = tables.iter().find(|t| t.id == table_id).ok_or_else(|| {
                        Error::Corrupt("column manifest references an unknown table".into())
                    })?;
                    let batch = ColumnSegment {
                        anchor: id,
                        table_id,
                    }
                    .load(&mut store)?;
                    hybrid::validate_batch(table, &batch)?;
                }
            }
            for table in tables {
                cancellation.check()?;
                if let Some(snapshot) = &table.column_snapshot {
                    hybrid::check_snapshot(
                        &mut store,
                        &table,
                        ColumnSnapshot {
                            root: snapshot.root,
                            table_id: table.id,
                            revision: snapshot.revision,
                        },
                        snapshot.usable_at(table.revision),
                        cancellation,
                    )?;
                    hybrid::validate_coverage(&mut store, &table)?;
                }
                let tree = table
                    .primary_key
                    .as_ref()
                    .map(|pk| BTree { anchor: pk.anchor });
                // Validate tree topology before looking up each heap key. Every heap
                // record must map back to its exact physical ID; uniqueness follows
                // because one unique index key cannot reference two different IDs.
                if let Some(tree) = &tree {
                    tree.check(&mut store)?;
                }
                let mut heap = table.heap().cursor();
                let mut heap_count = 0u64;
                loop {
                    let records = heap.next_batch(&mut store, 1024)?;
                    if records.is_empty() {
                        break;
                    }
                    for (id, bytes) in records {
                        cancellation.check()?;
                        let values = decode_record(&bytes)?;
                        table
                            .schema
                            .validate_row(&values)
                            .map_err(|e| Error::Corrupt(e.to_string()))?;
                        if let (Some(tree), Some(pk)) = (&tree, &table.primary_key)
                            && tree.get(&mut store, integer_key(&values, pk.column)?)? != Some(id)
                        {
                            return Err(Error::Corrupt("index and heap disagree".into()));
                        }
                        heap_count = heap_count
                            .checked_add(1)
                            .ok_or_else(|| Error::Corrupt("heap count overflow".into()))?;
                    }
                }
                if let Some(hint) = table.append_hint
                    && !heap.visited_page(hint)
                {
                    return Err(Error::Corrupt(
                        "persisted heap cursor is outside the live heap chain".into(),
                    ));
                }
                let mut cold_expected = 0u64;
                let mut cold_manifest = None;
                let mut cold_bitmaps = std::collections::HashMap::new();
                if let Some(analytics) = &table.analytics {
                    let manifest = opendb_column::AnalyticsManifest::load(
                        &mut store,
                        analytics.manifest_root,
                        table.id,
                    )?;
                    let mut live_sum = 0u64;
                    for leaf in &manifest.leaves {
                        for seg in &leaf.segments {
                            cancellation.check()?;
                            let batch = seg.segment.load(&mut store)?;
                            hybrid::validate_batch(&table, &batch)?;
                            if batch.row_count() != seg.rows as usize {
                                return Err(Error::Corrupt(
                                    "analytics segment row count mismatch".into(),
                                ));
                            }
                            let maps = opendb_column::compute_zone_maps(&batch)?;
                            if maps != seg.zone_maps {
                                return Err(Error::Corrupt(
                                    "analytics segment zone map mismatch".into(),
                                ));
                            }
                            if seg.has_text_zone_maps
                                && opendb_column::compute_text_zone_maps(&batch)?
                                    != seg.text_zone_maps
                            {
                                return Err(Error::Corrupt(
                                    "analytics segment text zone map mismatch".into(),
                                ));
                            }
                            if seg.del_page != 0 {
                                let del = opendb_column::DeletionBitmap::decode(
                                    &store.read_page(seg.del_page)?,
                                    table.id,
                                    seg.segment_id,
                                )?;
                                if del.live_count() != seg.live_rows {
                                    return Err(Error::Corrupt(
                                        "deletion bitmap live row mismatch".into(),
                                    ));
                                }
                                cold_bitmaps.insert(seg.segment_id, del);
                            }
                            live_sum += u64::from(seg.live_rows);
                        }
                    }
                    if live_sum != analytics.cold_live_rows {
                        return Err(Error::Corrupt(
                            "analytics cold live row count mismatch".into(),
                        ));
                    }
                    cold_expected = analytics.cold_live_rows;
                    cold_manifest = Some(manifest);
                }
                if let Some(analytics) = &table.analytics
                    && analytics.hot_rows != heap_count
                {
                    return Err(Error::Corrupt(
                        "analytics hot row count differs from heap".into(),
                    ));
                }
                if let Some(tree) = &tree {
                    // Heap -> index bijection plus equal counts rejects dangling or
                    // extra index entries without materializing a second result set.
                    let mut index = tree.range_cursor(Bound::Unbounded, Bound::Unbounded);
                    let mut index_count = 0u64;
                    let mut cold_seen = 0u64;
                    loop {
                        let entries = index.next_batch(&mut store, 1024)?;
                        if entries.is_empty() {
                            break;
                        }
                        for (_, id) in &entries {
                            if crate::analytics::is_cold_record(*id) {
                                let Some(manifest) = &cold_manifest else {
                                    return Err(Error::Corrupt(
                                        "cold primary key without analytics manifest".into(),
                                    ));
                                };
                                let (seg_id, row_idx) = crate::analytics::decode_cold_record(*id);
                                let seg = manifest.find_segment(seg_id).ok_or_else(|| {
                                    Error::Corrupt("dangling cold segment reference".into())
                                })?;
                                if row_idx >= seg.rows as usize
                                    || cold_bitmaps
                                        .get(&seg_id)
                                        .is_some_and(|b| b.is_deleted(row_idx))
                                {
                                    return Err(Error::Corrupt(
                                        "cold primary key points to deleted row".into(),
                                    ));
                                }
                                cold_seen += 1;
                            }
                        }
                        index_count = index_count
                            .checked_add(entries.len() as u64)
                            .ok_or_else(|| Error::Corrupt("index count overflow".into()))?;
                    }
                    if cold_seen != cold_expected || index_count != heap_count + cold_expected {
                        return Err(Error::Corrupt("index and heap disagree".into()));
                    }
                }
            }
            cancellation.check()?;
            Ok(page_count - 2)
        })
    }

    /// Collects lightweight storage totals and freelist headroom in O(freelist) without scanning data pages.
    pub fn storage_summary(&mut self) -> Result<StorageSummary> {
        self.materialize_tx_staging()?;
        let wal_bytes = self.storage.wal_bytes();
        let freelist_root = self.active_catalog().freelist_root();
        self.read(|view| {
            let page_count = view.changes.page_count;
            let mut backend = if view.changes.pages.is_empty()
                && let Some(mmap) = view.storage.committed_mmap_store()
            {
                ReadBackend::Mmap(mmap)
            } else {
                ReadBackend::View(view)
            };
            let freed_pages =
                crate::freelist::collect_all(&mut backend, freelist_root, page_count)?;
            Ok(StorageSummary {
                page_size: PAGE_SIZE,
                page_count,
                wal_bytes,
                freelist_pages: freed_pages.len() as u64,
            })
        })
    }

    /// Collects page-kind distribution, freelist headroom, and per-table physical page counts.
    pub fn storage_stats(&mut self) -> Result<StorageStats> {
        self.materialize_tx_staging()?;
        let wal_bytes = self.storage.wal_bytes();
        let (freelist_root, tables) = {
            let catalog = self.active_catalog();
            (
                catalog.freelist_root(),
                catalog.tables().cloned().collect::<Vec<_>>(),
            )
        };
        let index_pages = crate::relational::index::index_pages_by_table(self)?;
        self.read(|view| {
            let page_count = view.changes.page_count;
            let mut backend = if view.changes.pages.is_empty()
                && let Some(mmap) = view.storage.committed_mmap_store()
            {
                ReadBackend::Mmap(mmap)
            } else {
                ReadBackend::View(view)
            };
            let freed_pages =
                crate::freelist::collect_all(&mut backend, freelist_root, page_count)?;
            let mut kind_counts: BTreeMap<u16, u64> = BTreeMap::new();
            for id in 2..page_count {
                if freed_pages.contains(&id) {
                    continue;
                }
                backend.with_point_page(id, |kind, _| {
                    *kind_counts.entry(kind).or_insert(0) += 1;
                    Ok(())
                })?;
            }

            let mut table_stats = Vec::new();
            for table in &tables {
                if table.schema.name.starts_with("__opendb_") {
                    continue;
                }
                let mut heap_pages = 0u64;
                let mut overflow_pages = 0u64;
                for pid in table.heap().collect_pages(&mut backend)? {
                    let kind = backend.with_point_page(pid, |k, _| Ok(k))?;
                    if kind == opendb_row::OVERFLOW_PAGE_KIND {
                        overflow_pages += 1;
                    } else {
                        heap_pages += 1;
                    }
                }
                let pk_pages = if let Some(pk) = &table.primary_key {
                    BTree { anchor: pk.anchor }
                        .collect_pages(&mut backend)?
                        .len() as u64
                } else {
                    0
                };
                let mut analytics_pages = 0u64;
                if let Some(meta) = &table.analytics
                    && meta.manifest_root != 0
                {
                    let manifest = opendb_column::AnalyticsManifest::load(
                        &mut backend,
                        meta.manifest_root,
                        table.id,
                    )?;
                    analytics_pages += manifest.collect_owned_pages().len() as u64;
                    for leaf in &manifest.leaves {
                        for seg in &leaf.segments {
                            analytics_pages +=
                                seg.segment.collect_pages(&mut backend)?.len() as u64;
                            if seg.del_page != 0 {
                                analytics_pages += 1;
                            }
                        }
                    }
                }
                table_stats.push(TableStorageStats {
                    name: table.schema.name.clone(),
                    heap_pages,
                    overflow_pages,
                    pk_pages,
                    analytics_pages,
                    secondary_index_pages: index_pages
                        .get(&table.schema.name)
                        .copied()
                        .unwrap_or(0),
                });
            }
            Ok(StorageStats {
                page_size: PAGE_SIZE,
                page_count,
                wal_bytes,
                freelist_pages: freed_pages.len() as u64,
                kind_counts,
                tables: table_stats,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct CancellingStore {
        calls: usize,
        token: CancellationToken,
    }
    impl PageStore for CancellingStore {
        fn read_page(&mut self, id: PageId) -> Result<Page> {
            self.calls += 1;
            if self.calls == 3 {
                self.token.cancel();
            }
            Page::new(id, 0, vec![])
        }
        fn write_page(&mut self, _: &Page) -> Result<()> {
            unreachable!()
        }
        fn allocate_page(&mut self) -> Result<PageId> {
            unreachable!()
        }
        fn sync(&mut self) -> Result<()> {
            unreachable!()
        }
    }
    #[test]
    fn nested_traversals_observe_cancellation_between_page_reads() {
        let token = CancellationToken::new();
        let mut inner = CancellingStore {
            calls: 0,
            token: token.clone(),
        };
        let mut store = CheckedStore {
            inner: &mut inner,
            cancellation: &token,
        };
        store.read_page(2).unwrap();
        store.read_page(3).unwrap();
        assert!(matches!(store.read_page(4), Err(Error::Cancelled)));
        assert!(matches!(store.read_page(5), Err(Error::Cancelled)));
        assert_eq!(inner.calls, 3);
    }
}
