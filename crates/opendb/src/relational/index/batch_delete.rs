//! Resolve independent index reads against the current statement overlay.
//! Only promoted trees with a single matching entry can unlink directly.
//! Inline prefixes and duplicate chains must observe earlier removals.
use super::*;
use crate::PageId;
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
        let (prefix, key, full) = self.split(values)?;
        let (_, row) = self
            .lookup_prefix(view, &prefix)?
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
        let row = index_row(view, &self.entries, entry)?;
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
            let mut per_index_removals: Vec<Vec<Removal>> =
                (0..indexes.len()).map(|_| Vec::new()).collect();
            let mut per_index_fallbacks: Vec<Vec<(RecordId, &Row)>> =
                (0..indexes.len()).map(|_| Vec::new()).collect();
            for (idx, index) in indexes.iter().enumerate() {
                if index.predicate.is_some() {
                    for (id, row) in batch {
                        self.budget.step()?;
                        per_index_fallbacks[idx].push((*id, row));
                    }
                    continue;
                }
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
                        per_index_removals[idx].push(removal);
                    } else {
                        per_index_fallbacks[idx].push((*id, row));
                    }
                }
            }
            for (index, fallbacks) in indexes.iter().zip(&per_index_fallbacks) {
                for (id, row) in fallbacks {
                    self.index_remove(index, *id, &row.values)?;
                }
            }
            self.db.mutate(|view, catalog| {
                for (index, removals) in indexes.iter().zip(per_index_removals) {
                    if removals.is_empty() {
                        continue;
                    }
                    let mut by_tree: BTreeMap<PageId, Vec<(i64, RecordId)>> = BTreeMap::new();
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
                    let deleted_entries = index.entries.heap().delete_batch(view, &entry_ids)?;
                    if deleted_entries != entry_ids.len() {
                        return Err(err("index entry already deleted"));
                    }
                    let entry_table_id = catalog.table(&index.entries.schema.name)?.id;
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
                let deleted_rows = table.heap().delete_batch(view, &row_ids)?;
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
