//! Structural validation without collecting all heap records or index entries.
use crate::{
    BTree, CancellationToken, Catalog, ColumnSegment, ColumnSnapshot, Database, Error, Page,
    PageId, PageStore, Result, decode_record, hybrid, integer_key,
};
use std::ops::Bound;

/// All nested structural traversals observe cancellation between page reads,
/// including catalog chains, column chunks and B+Tree recursion.
struct CheckedStore<'a, S> {
    inner: &'a mut S,
    cancellation: &'a CancellationToken,
}
impl<S: PageStore> PageStore for CheckedStore<'_, S> {
    fn read_page(&mut self, id: PageId) -> Result<Page> {
        self.cancellation.check()?;
        let page = self.inner.read_page(id)?;
        self.cancellation.check()?;
        Ok(page)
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
        let tables: Vec<_> = self.active_catalog().tables().cloned().collect();
        self.read(|view| {
            let page_count = view.changes.page_count;
            let catalog_root = view.changes.catalog_root;
            let mut store = CheckedStore {
                inner: view,
                cancellation,
            };
            let loaded = Catalog::load(&mut store, catalog_root)?;
            if loaded.tables().cloned().collect::<Vec<_>>() != tables {
                return Err(Error::Corrupt(
                    "catalog cache differs from stored metadata".into(),
                ));
            }
            for id in 2..page_count {
                let page = store.read_page(id)?;
                if page.kind == opendb_column::SNAPSHOT_MANIFEST_KIND {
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
                }
                if page.kind == opendb_column::COLUMN_MANIFEST_KIND {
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
                if let Some(tree) = &tree {
                    // Heap -> index bijection plus equal counts rejects dangling or
                    // extra index entries without materializing a second result set.
                    let mut index = tree.range_cursor(Bound::Unbounded, Bound::Unbounded);
                    let mut index_count = 0u64;
                    loop {
                        let entries = index.next_batch(&mut store, 1024)?;
                        if entries.is_empty() {
                            break;
                        }
                        index_count = index_count
                            .checked_add(entries.len() as u64)
                            .ok_or_else(|| Error::Corrupt("index count overflow".into()))?;
                    }
                    if index_count != heap_count {
                        return Err(Error::Corrupt("index and heap disagree".into()));
                    }
                }
            }
            cancellation.check()?;
            Ok(page_count - 2)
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
