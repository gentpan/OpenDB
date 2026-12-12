//! Resolve independent index reads against the current statement overlay.
//! Legacy indexes unlink promoted trees without duplicate chains directly;
//! compact `ByteBTree` indexes remove exact `(key, target)` batches directly.
use super::*;
use crate::PageId;
use opendb_index::ByteBTree;
use std::collections::BTreeMap;

struct Removal {
    tree: BTree,
    key: i64,
    entry: RecordId,
}

impl IndexDef {
    fn plan_removal(
        &self,
        view: &mut impl PageStore,
        target: RecordId,
        values: &[Value],
    ) -> Result<Option<Removal>> {
        let IndexStorage::Legacy { entries, .. } = &self.storage else {
            return Ok(None);
        };
        let (prefix, key, full) = self.split(values)?;
        let IndexStorage::Legacy {
            buckets, prefixes, ..
        } = &self.storage
        else {
            unreachable!()
        };
        let (_, row) = lookup_legacy_prefix(view, buckets, prefixes, &prefix)?
            .ok_or_else(|| err("missing index prefix"))?;
        let Value::Integer(root) = row[1] else {
            return Err(err("index tree type"));
        };
        if root < 2 {
            return Ok(None);
        }
        let tree = BTree {
            anchor: root as u64,
        };
        let entry = tree
            .get(view, key)?
            .ok_or_else(|| err("index entry missing for live row"))?;
        let row = index_row(view, entries, entry)?;
        if !matches!(&row[0], Value::Blob(k) if *k == full) {
            return Err(err("index removal key mismatch"));
        }
        if unptr(&row[1])? == Some(target) && unptr(&row[2])?.is_none() {
            Ok(Some(Removal { tree, key, entry }))
        } else {
            Ok(None)
        }
    }
}

enum PlannedIndexDelete<'a> {
    Legacy {
        removals: Vec<Removal>,
        fallbacks: Vec<(RecordId, &'a Row)>,
    },
    Compact {
        anchor: PageId,
        pairs: Vec<(Vec<u8>, RecordId)>,
    },
}

impl Engine<'_> {
    pub(in crate::relational) fn delete_independent_rows(
        &mut self,
        name: &str,
        records: &[(RecordId, Row)],
    ) -> Result<()> {
        let has_analytics = self.db.active_catalog().table(name)?.analytics.is_some();
        let indexes: Vec<_> = self
            .indexes(Some(name))?
            .into_iter()
            .filter(|ix| !has_analytics || ix.unique)
            .collect();
        let chunk_size = (1024 / (indexes.len() + 1).max(1)).clamp(32, 256);
        for batch in records.chunks(chunk_size) {
            let mut per_index: Vec<PlannedIndexDelete<'_>> = Vec::with_capacity(indexes.len());
            for index in &indexes {
                match &index.storage {
                    IndexStorage::Compact { anchor } => {
                        let mut pairs = Vec::with_capacity(batch.len());
                        for (id, row) in batch {
                            self.budget.step()?;
                            if !self.index_applies(index, &row.values)? {
                                continue;
                            }
                            let selected = selected_values(&index.columns, &row.values);
                            let (encoded_key, _) = encode_compact_key(index.ordered, &selected)?;
                            pairs.push((encoded_key, *id));
                        }
                        per_index.push(PlannedIndexDelete::Compact {
                            anchor: *anchor,
                            pairs,
                        });
                    }
                    IndexStorage::Legacy { .. } => {
                        let mut removals = Vec::new();
                        let mut fallbacks = Vec::new();
                        if index.predicate.is_some() {
                            for (id, row) in batch {
                                self.budget.step()?;
                                fallbacks.push((*id, row));
                            }
                        } else {
                            let budget = &self.budget;
                            #[cfg(unix)]
                            let planned = if batch.len() >= 4 {
                                self.db.read(|view| {
                                    view.lookup_batch(batch, |pages, (id, row)| {
                                        budget.step()?;
                                        index.plan_removal(pages, *id, &row.values)
                                    })
                                })?
                            } else {
                                self.db.read(|view| {
                                    batch
                                        .iter()
                                        .map(|(id, row)| {
                                            budget.step()?;
                                            index.plan_removal(view, *id, &row.values)
                                        })
                                        .collect::<Result<Vec<_>>>()
                                })?
                            };
                            #[cfg(not(unix))]
                            let planned = self.db.read(|view| {
                                batch
                                    .iter()
                                    .map(|(id, row)| {
                                        budget.step()?;
                                        index.plan_removal(view, *id, &row.values)
                                    })
                                    .collect::<Result<Vec<_>>>()
                            })?;
                            for ((id, row), removal) in batch.iter().zip(planned) {
                                self.budget.step()?;
                                if let Some(removal) = removal {
                                    removals.push(removal);
                                } else {
                                    fallbacks.push((*id, row));
                                }
                            }
                        }
                        per_index.push(PlannedIndexDelete::Legacy {
                            removals,
                            fallbacks,
                        });
                    }
                }
            }

            for (index, item) in indexes.iter().zip(&per_index) {
                if let PlannedIndexDelete::Legacy { fallbacks, .. } = item {
                    for (id, row) in fallbacks {
                        self.index_remove(index, *id, &row.values)?;
                    }
                }
            }

            self.db.mutate(|view, catalog| {
                for (index, item) in indexes.iter().zip(per_index) {
                    match item {
                        PlannedIndexDelete::Compact { anchor, mut pairs } => {
                            let expected = pairs.len();
                            if expected > 0 {
                                let removed =
                                    ByteBTree { anchor }.remove_batch(view, &mut pairs)?;
                                if removed != expected {
                                    return Err(err("index entry missing for live row"));
                                }
                            }
                        }
                        PlannedIndexDelete::Legacy { removals, .. } => {
                            if removals.is_empty() {
                                continue;
                            }
                            let IndexStorage::Legacy { entries, .. } = &index.storage else {
                                unreachable!()
                            };
                            let mut by_tree: BTreeMap<PageId, Vec<(i64, RecordId)>> =
                                BTreeMap::new();
                            let mut entry_ids = Vec::with_capacity(removals.len());
                            let mut min_entry_page = u64::MAX;
                            for removal in removals {
                                by_tree
                                    .entry(removal.tree.anchor)
                                    .or_default()
                                    .push((removal.key, removal.entry));
                                min_entry_page = min_entry_page.min(removal.entry.page);
                                entry_ids.push(removal.entry);
                            }
                            for (anchor, targets) in by_tree {
                                (BTree { anchor }).remove_matching_batch(view, &targets)?;
                            }
                            let (deleted_entries, freed_entries) = entries
                                .heap()
                                .delete_batch_returning_freed(view, &entry_ids)?;
                            if !freed_entries.is_empty() {
                                view.free_pages(&freed_entries)?;
                            }
                            if deleted_entries != entry_ids.len() {
                                return Err(err("index entry already deleted"));
                            }
                            let entry_table_id = catalog.table(&entries.schema.name)?.id;
                            let hint = Some(min_entry_page);
                            catalog.record_mutations_with_hint(
                                view,
                                entry_table_id,
                                entry_ids.len() as u64,
                                hint,
                            )?;
                            view.changes
                                .heap_hints
                                .insert(entry_table_id, min_entry_page);
                        }
                    }
                }
                let table = catalog.table(name)?.clone();
                let mut row_ids = Vec::with_capacity(batch.len());
                let mut min_row_page = u64::MAX;
                let mut pk_pairs = Vec::new();
                for (id, row) in batch {
                    row_ids.push(*id);
                    min_row_page = min_row_page.min(id.page);
                    if let Some(pk) = &table.primary_key {
                        let key = crate::integer_key(&row.values, pk.column)?;
                        pk_pairs.push((key, *id));
                    }
                }
                let covered = if table.primary_key.is_some() {
                    let deleted_pairs: Vec<_> =
                        pk_pairs.iter().map(|&(key, id)| (id, key)).collect();
                    crate::overlay::prepare_delete_batch(view, &table, &deleted_pairs)?
                } else {
                    None
                };
                if let Some(pk) = &table.primary_key {
                    (BTree { anchor: pk.anchor }).remove_matching_batch(view, &pk_pairs)?;
                }
                let (deleted_rows, freed_rows) =
                    table.heap().delete_batch_returning_freed(view, &row_ids)?;
                if !freed_rows.is_empty() {
                    view.free_pages(&freed_rows)?;
                }
                if deleted_rows != row_ids.len() {
                    return Err(err("missing batch DELETE row"));
                }
                let table_id = table.id;
                let count = row_ids.len() as u64;
                if let Some(covered) = covered {
                    catalog.record_covered_mutations(view, table_id, covered, count)?;
                    view.changes.heap_hints.remove(&table_id);
                    view.changes.reclaim_hints.remove(&table_id);
                } else {
                    let hint = *view
                        .changes
                        .reclaim_hints
                        .entry(table_id)
                        .or_insert(min_row_page);
                    if table.analytics.is_some() {
                        catalog.record_hot_deletions(view, table_id, count, Some(hint))?;
                    } else {
                        catalog.record_mutations_with_hint(view, table_id, count, Some(hint))?;
                    }
                    view.changes.heap_hints.insert(table_id, hint);
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}
