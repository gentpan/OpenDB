//! Exact, bounded changes to a PK snapshot's physical prefix. Old snapshot keys
//! identify masks; stable record IDs identify current values, even after PK edits.
use crate::{BTree, ColumnBatch, Error, HeapBoundary, PageStore, RecordId, Result, Table, Value};
use opendb_catalog::{MAX_OVERLAY_ROWS, PublishedOverlay};
use std::{
    collections::{BTreeMap, HashSet},
    ops::Bound,
    sync::Arc,
};

pub(crate) fn in_prefix(id: RecordId, boundary: HeapBoundary) -> bool {
    id.page < boundary.page || (id.page == boundary.page && id.slot < boundary.slot)
}
pub(crate) fn tail_rows(table: &Table) -> u64 {
    table.column_snapshot.as_ref().map_or(0, |snapshot| {
        snapshot
            .overlay
            .map_or(table.revision - snapshot.revision, |overlay| {
                overlay.tail_rows
            })
    })
}
#[derive(Default)]
pub(crate) struct Shadow {
    pub keys: BTreeMap<i64, RecordId>,
    pub ids: HashSet<RecordId>,
    pub records: Vec<RecordId>,
}
impl Shadow {
    pub fn load(store: &mut impl PageStore, table: &Table) -> Result<Self> {
        let mut result = Self::default();
        let Some(snapshot) = &table.column_snapshot else {
            return Ok(result);
        };
        let Some(meta) = snapshot.overlay else {
            return Ok(result);
        };
        let boundary = snapshot
            .boundary
            .ok_or_else(|| Error::Corrupt("overlay has no boundary".into()))?;
        if meta.count > MAX_OVERLAY_ROWS || (meta.anchor == 0) != (meta.count == 0) {
            return Err(Error::Corrupt("invalid overlay dimensions".into()));
        }
        if meta.count == 0 {
            return Ok(result);
        }
        let mut cursor = (BTree {
            anchor: meta.anchor,
        })
        .range_cursor(Bound::Unbounded, Bound::Unbounded);
        loop {
            let batch = cursor.next_batch(store, 2048)?;
            if batch.is_empty() {
                break;
            }
            if result.keys.len() + batch.len() > meta.count as usize {
                return Err(Error::Corrupt("overlay exceeds catalog count".into()));
            }
            for (key, id) in batch {
                if !in_prefix(id, boundary) || !result.ids.insert(id) {
                    return Err(Error::Corrupt("invalid or duplicate overlay record".into()));
                }
                table.heap().get_covered(store, id)?;
                result.keys.insert(key, id);
                result.records.push(id);
            }
        }
        if result.keys.len() != meta.count as usize {
            return Err(Error::Corrupt("overlay omits catalog entries".into()));
        }
        Ok(result)
    }
    pub fn intersects(&self, batch: &ColumnBatch, column: usize) -> Result<bool> {
        Ok(batch.columns()[column]
            .integer_bounds()?
            .is_some_and(|(low, high)| self.keys.range(low..=high).next().is_some()))
    }
    pub fn apply(
        &self,
        store: &mut impl PageStore,
        table: &Table,
        batch: Arc<ColumnBatch>,
        column: usize,
    ) -> Result<Arc<ColumnBatch>> {
        let affected = self.affected_rows(&batch, column)?;
        Self::apply_affected(store, table, batch, &affected)
    }
    pub fn affected_rows(
        &self,
        batch: &ColumnBatch,
        column: usize,
    ) -> Result<Vec<(usize, i64, RecordId)>> {
        if self.keys.is_empty() {
            return Ok(Vec::new());
        }
        let vector = &batch.columns()[column];
        let Some((low, high)) = vector.integer_bounds()? else {
            return Ok(Vec::new());
        };
        let mut keys = self.keys.range(low..=high).peekable();
        if keys.peek().is_none() {
            return Ok(Vec::new());
        }
        if let Some((start, step)) = vector.cached_integer_sequence()
            && step != 0
        {
            let stride = step.unsigned_abs();
            let mut affected = Vec::new();
            for (&key, &id) in keys {
                // The key range already excludes values on the wrong side
                // of start. An unsigned distance also handles i64 extremes.
                let distance = key.abs_diff(start);
                if distance % stride == 0 {
                    let row = distance / stride;
                    if row < batch.row_count() as u64 {
                        affected.push((row as usize, key, id));
                    }
                }
            }
            if step < 0 {
                affected.reverse();
            }
            return Ok(affected);
        }
        Ok(vector
            .integer_values()?
            .iter()
            .enumerate()
            .filter_map(|(row, key)| self.keys.get(key).map(|id| (row, *key, *id)))
            .collect())
    }
    pub fn apply_affected(
        store: &mut impl PageStore,
        table: &Table,
        batch: Arc<ColumnBatch>,
        affected: &[(usize, i64, RecordId)],
    ) -> Result<Arc<ColumnBatch>> {
        if affected.is_empty() {
            return Ok(batch);
        }
        let replacements = affected
            .iter()
            .map(|&(row, _, id)| Ok((row, Self::current_row(store, table, id)?)))
            .collect::<Result<Vec<_>>>()?;
        if replacements.iter().all(|(_, values)| values.is_some()) {
            let replacements = replacements
                .into_iter()
                .map(|(row, values)| (row, values.expect("all replacement rows present")))
                .collect::<Vec<_>>();
            return Ok(Arc::new(batch.with_replaced_rows(&replacements)?));
        }
        let mut replacements = replacements.into_iter().peekable();
        let mut rows = Vec::with_capacity(batch.row_count());
        // Keep replacements at their physical position: checked SUM is ordered.
        for row in 0..batch.row_count() {
            if replacements.peek().is_some_and(|(index, _)| *index == row) {
                if let Some(values) = replacements.next().and_then(|(_, values)| values) {
                    rows.push(values);
                }
            } else {
                rows.push(batch.row(row)?);
            }
        }
        let types = batch
            .columns()
            .iter()
            .map(|column| column.data_type())
            .collect::<Vec<_>>();
        Ok(Arc::new(ColumnBatch::from_rows(&types, &rows)?))
    }
    pub fn current_row(
        store: &mut impl PageStore,
        table: &Table,
        id: RecordId,
    ) -> Result<Option<Vec<Value>>> {
        let Some(bytes) = table.heap().get_covered(store, id)? else {
            return Ok(None);
        };
        let row = crate::decode_table_row(table, &bytes)?;
        let pk = table
            .primary_key
            .as_ref()
            .ok_or_else(|| Error::Corrupt("overlay table has no primary key".into()))?;
        let key = crate::integer_key(&row, pk.column)?;
        if (BTree { anchor: pk.anchor }).get(store, key)? != Some(id) {
            return Err(Error::Corrupt(
                "overlay row differs from current primary index".into(),
            ));
        }
        Ok(Some(row))
    }
}
/// Capacity exhaustion safely falls back instead of publishing an unbounded view.
pub(crate) fn prepare_change(
    store: &mut impl PageStore,
    table: &Table,
    id: RecordId,
    old_key: i64,
    deleted: bool,
) -> Result<Option<PublishedOverlay>> {
    let Some(snapshot) = table
        .column_snapshot
        .as_ref()
        .filter(|snapshot| snapshot.usable_at(table.revision))
    else {
        return Ok(None);
    };
    let Some(mut meta) = snapshot.overlay else {
        return Ok(None);
    };
    let boundary = snapshot
        .boundary
        .ok_or_else(|| Error::Corrupt("overlay boundary absent".into()))?;
    if !in_prefix(id, boundary) {
        if deleted {
            meta.tail_rows = meta
                .tail_rows
                .checked_sub(1)
                .ok_or_else(|| Error::Corrupt("tail deletion underflow".into()))?;
        }
        return Ok(Some(meta));
    }
    if meta.anchor != 0 {
        let tree = BTree {
            anchor: meta.anchor,
        };
        if tree.get(store, old_key)? == Some(id) {
            return Ok(Some(meta));
        }
        // PK edits retain the base key. Search only bounded index metadata;
        // validating every covered Heap row on every write would be quadratic
        // in I/O. Reopen/check/query validate the complete overlay separately.
        let mut cursor = tree.range_cursor(Bound::Unbounded, Bound::Unbounded);
        let mut observed = 0u32;
        loop {
            let entries = cursor.next_batch(store, 2048)?;
            if entries.is_empty() {
                break;
            }
            observed = observed
                .checked_add(entries.len() as u32)
                .filter(|n| *n <= meta.count)
                .ok_or_else(|| Error::Corrupt("overlay exceeds catalog count".into()))?;
            if entries.iter().any(|(_, record)| *record == id) {
                return Ok(Some(meta));
            }
        }
        if observed != meta.count {
            return Err(Error::Corrupt("overlay omits catalog count".into()));
        }
    }
    if meta.count == MAX_OVERLAY_ROWS {
        return Ok(None);
    }
    if meta.anchor == 0 {
        meta.anchor = BTree::create(store)?.anchor;
    }
    (BTree {
        anchor: meta.anchor,
    })
    .insert(store, old_key, id)?;
    meta.count += 1;
    Ok(Some(meta))
}

pub(crate) fn prepare_delete_batch(
    store: &mut impl PageStore,
    table: &Table,
    deleted: &[(RecordId, i64)],
) -> Result<Option<PublishedOverlay>> {
    let Some(snapshot) = table
        .column_snapshot
        .as_ref()
        .filter(|snapshot| snapshot.usable_at(table.revision))
    else {
        return Ok(None);
    };
    let Some(mut meta) = snapshot.overlay else {
        return Ok(None);
    };
    let boundary = snapshot
        .boundary
        .ok_or_else(|| Error::Corrupt("overlay boundary absent".into()))?;
    let mut existing = HashSet::new();
    let mut existing_records = HashSet::new();
    if meta.anchor != 0 && deleted.iter().any(|(id, _)| in_prefix(*id, boundary)) {
        let mut cursor = (BTree {
            anchor: meta.anchor,
        })
        .range_cursor(Bound::Unbounded, Bound::Unbounded);
        let mut observed = 0u32;
        loop {
            let entries = cursor.next_batch(store, 2048)?;
            if entries.is_empty() {
                break;
            }
            observed = observed
                .checked_add(entries.len() as u32)
                .filter(|n| *n <= meta.count)
                .ok_or_else(|| Error::Corrupt("overlay exceeds catalog count".into()))?;
            for (key, record) in entries {
                existing.insert((key, record));
                existing_records.insert(record);
            }
        }
        if observed != meta.count {
            return Err(Error::Corrupt("overlay omits catalog count".into()));
        }
    }
    let mut to_insert = Vec::new();
    for &(id, old_key) in deleted {
        if !in_prefix(id, boundary) {
            meta.tail_rows = meta
                .tail_rows
                .checked_sub(1)
                .ok_or_else(|| Error::Corrupt("tail deletion underflow".into()))?;
            continue;
        }
        if existing.contains(&(old_key, id)) || existing_records.contains(&id) {
            continue;
        }
        if meta.count == MAX_OVERLAY_ROWS {
            return Ok(None);
        }
        existing.insert((old_key, id));
        existing_records.insert(id);
        to_insert.push((old_key, id));
        meta.count += 1;
    }
    if !to_insert.is_empty() {
        if meta.anchor == 0 {
            meta.anchor = BTree::create(store)?.anchor;
        }
        to_insert.sort_unstable_by_key(|(key, _)| *key);
        (BTree {
            anchor: meta.anchor,
        })
        .insert_batch(store, &to_insert)?;
    }
    Ok(Some(meta))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DataType;

    #[test]
    fn cached_sequence_matches_physical_row_order_and_ignores_gaps() {
        let keys = [i64::MAX, 0, -i64::MAX];
        let rows = keys.map(|key| vec![Value::Integer(key)]);
        let batch = ColumnBatch::from_rows(&[DataType::Integer], &rows).unwrap();
        let cached = batch.cache_compacted().unwrap();
        assert_eq!(
            cached.columns()[0].cached_integer_sequence(),
            Some((i64::MAX, -i64::MAX))
        );
        let mut shadow = Shadow::default();
        for (slot, key) in [i64::MIN, i64::MIN + 1, -2, -1, 0, i64::MAX]
            .into_iter()
            .enumerate()
        {
            shadow.keys.insert(
                key,
                RecordId {
                    page: 2,
                    slot: slot as u16,
                    generation: 1,
                },
            );
        }
        let affected = shadow.affected_rows(&cached, 0).unwrap();
        assert_eq!(affected, shadow.affected_rows(&batch, 0).unwrap());
        assert_eq!(
            affected
                .iter()
                .map(|&(row, key, _)| (row, key))
                .collect::<Vec<_>>(),
            [(0, i64::MAX), (1, 0), (2, -i64::MAX)]
        );
    }
}
