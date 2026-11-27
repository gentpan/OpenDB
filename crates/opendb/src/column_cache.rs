//! Bounded immutable column data; decoded while it fits, deferred under pressure.
use crate::{ColumnBatch, Result};
use std::{collections::HashMap, sync::Arc};
type Identity = (u64, u64); // table ID, immutable segment anchor
struct Entry {
    identity: Identity,
    charge: usize,
    payload: Payload,
    previous: Option<usize>,
    next: Option<usize>,
}
enum Payload {
    Decoded(Arc<ColumnBatch>),
    Canonical(Box<ColumnBatch>),
}
// Canonicalization is a memory-pressure response, not query-result caching.
// Small or incompressible batches retain the original decoded representation.
fn canonical(batch: &ColumnBatch, decoded_charge: usize) -> Option<Box<ColumnBatch>> {
    if decoded_charge < 8192 {
        return None;
    }
    let compact = batch.cache_compacted().ok()?;
    (compact.retained_bytes().saturating_add(256) <= decoded_charge * 3 / 4)
        .then(|| Box::new(compact))
}
/// Exact LRU with stable arena indices and a fixed charged-data budget.
/// Under pressure, suitable batches retain canonical bytes and decode on hits.
pub(crate) struct ColumnCache {
    index: HashMap<Identity, usize>,
    slots: Vec<Option<Entry>>,
    free: Vec<usize>,
    oldest: Option<usize>,
    newest: Option<usize>,
    used: usize,
    budget: usize,
    compact: bool,
}
impl ColumnCache {
    pub fn new(budget: usize) -> Self {
        Self {
            index: HashMap::new(),
            slots: Vec::new(),
            free: Vec::new(),
            oldest: None,
            newest: None,
            used: 0,
            budget,
            compact: false,
        }
    }
    pub fn clear(&mut self) {
        self.index.clear();
        self.slots = Vec::new();
        self.free = Vec::new();
        self.oldest = None;
        self.newest = None;
        self.used = 0;
        self.compact = false;
    }
    /// Drop obsolete immutable segments after refresh, retaining unchanged
    /// anchors. Eviction is safe even if the enclosing commit later fails.
    pub fn retain_table(&mut self, table: u64, anchors: &std::collections::HashSet<u64>) {
        let obsolete: Vec<_> = self
            .index
            .iter()
            .filter_map(|(&(id, anchor), &slot)| {
                (id == table && !anchors.contains(&anchor)).then_some(slot)
            })
            .collect();
        for slot in obsolete {
            self.remove(slot);
        }
    }
    fn unlink(&mut self, slot: usize) {
        let entry = self.slots[slot].as_ref().expect("live cache slot");
        let (previous, next) = (entry.previous, entry.next);
        if let Some(previous) = previous {
            self.slots[previous]
                .as_mut()
                .expect("previous cache slot")
                .next = next;
        } else {
            self.oldest = next;
        }
        if let Some(next) = next {
            self.slots[next].as_mut().expect("next cache slot").previous = previous;
        } else {
            self.newest = previous;
        }
    }
    fn append(&mut self, slot: usize) {
        let entry = self.slots[slot].as_mut().expect("live cache slot");
        entry.previous = self.newest;
        entry.next = None;
        if let Some(previous) = self.newest {
            self.slots[previous]
                .as_mut()
                .expect("previous cache slot")
                .next = Some(slot);
        } else {
            self.oldest = Some(slot);
        }
        self.newest = Some(slot);
    }
    fn remove(&mut self, slot: usize) {
        self.unlink(slot);
        let entry = self.slots[slot].take().expect("live cache slot");
        self.index.remove(&entry.identity);
        self.used -= entry.charge;
        self.free.push(slot);
    }
    pub fn get(&mut self, identity: Identity) -> Result<Option<Arc<ColumnBatch>>> {
        let Some(slot) = self.index.get(&identity).copied() else {
            return Ok(None);
        };
        if self.newest != Some(slot) {
            self.unlink(slot);
            self.append(slot);
        }
        let batch = match &self.slots[slot].as_ref().expect("live slot").payload {
            Payload::Decoded(batch) => batch.clone(),
            Payload::Canonical(bytes) => Arc::new(bytes.as_ref().clone()),
        };
        Ok(Some(batch))
    }
    /// Metadata-only inspection must never access deferred payloads. It shares
    /// the same identity and LRU rules as full reads, without cloning a reader.
    pub fn inspect_metadata(
        &mut self,
        identity: Identity,
        inspect: impl FnOnce(&ColumnBatch) -> Result<bool>,
    ) -> Result<Option<bool>> {
        let Some(slot) = self.index.get(&identity).copied() else {
            return Ok(None);
        };
        if self.newest != Some(slot) {
            self.unlink(slot);
            self.append(slot);
        }
        let batch = match &self.slots[slot].as_ref().expect("live slot").payload {
            Payload::Decoded(batch) => batch.as_ref(),
            Payload::Canonical(batch) => batch.as_ref(),
        };
        inspect(batch).map(Some)
    }
    fn compact_entries(&mut self) {
        for entry in self.slots.iter_mut().flatten() {
            if let Payload::Decoded(batch) = &entry.payload
                && let Some(bytes) = canonical(batch, entry.charge)
            {
                let charge = bytes.retained_bytes() + 256;
                self.used -= entry.charge - charge;
                entry.charge = charge;
                entry.payload = Payload::Canonical(bytes);
            }
        }
        self.compact = true;
    }
    pub fn insert(&mut self, identity: Identity, batch: Arc<ColumnBatch>) {
        if self.budget == 0 {
            return;
        }
        let decoded_charge = batch.retained_bytes().saturating_add(256);
        let mut payload = Payload::Decoded(batch.clone());
        let mut charge = decoded_charge;
        // Avoid retaining a large decoded dictionary working set only to
        // compact it in bulk later. Eligibility is metadata-only; acceptance
        // still requires the same conservative 25% saving and charge limit.
        let eager = decoded_charge >= 8192
            && batch
                .columns()
                .iter()
                .any(|column| column.has_text_dictionary());
        if (self.compact || charge > self.budget || eager)
            && let Some(bytes) = canonical(&batch, decoded_charge)
        {
            charge = bytes.retained_bytes() + 256;
            payload = Payload::Canonical(bytes);
        }
        if charge > self.budget {
            return;
        }
        if let Some(slot) = self.index.get(&identity).copied() {
            self.remove(slot);
        }
        if !self.compact && self.used > self.budget - charge {
            self.compact_entries();
            if let Some(bytes) = canonical(&batch, decoded_charge) {
                charge = bytes.retained_bytes() + 256;
                payload = Payload::Canonical(bytes);
            }
        }
        while self.used > self.budget - charge {
            let slot = self.oldest.expect("charged cache has an oldest entry");
            self.remove(slot);
        }
        let slot = self.free.pop().unwrap_or_else(|| {
            self.slots.push(None);
            self.slots.len() - 1
        });
        self.slots[slot] = Some(Entry {
            identity,
            charge,
            payload,
            previous: None,
            next: None,
        });
        self.index.insert(identity, slot);
        self.used += charge;
        self.append(slot);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DataType, Value};
    #[test]
    fn bounded_lru_retains_values_and_zero_budget_disables_it() {
        let batch = Arc::new(
            ColumnBatch::from_rows(&[DataType::Integer], &[vec![Value::Integer(9)]]).unwrap(),
        );
        let charge = batch.retained_bytes() + 256;
        let mut cache = ColumnCache::new(2 * charge);
        cache.insert((1, 1), batch.clone());
        cache.insert((1, 2), batch.clone());
        assert_eq!(
            cache.get((1, 1)).unwrap().unwrap().row(0).unwrap(),
            vec![Value::Integer(9)]
        );
        cache.insert((1, 3), batch.clone());
        assert!(cache.get((1, 2)).unwrap().is_none());
        assert!(cache.used <= cache.budget);
        cache.clear();
        assert_eq!(cache.used, 0);
        let mut cache = ColumnCache::new(0);
        cache.insert((1, 1), batch);
        assert!(cache.get((1, 1)).unwrap().is_none());
    }
}

#[cfg(test)]
mod reference_tests {
    use super::*;
    use crate::{DataType, Value};
    use std::collections::VecDeque;
    #[test]
    fn exact_lru_matches_reference_for_variable_charges_replacement_and_clear() {
        let batches = [1, 80, 600, 5000].map(|len| {
            Arc::new(
                ColumnBatch::from_rows(&[DataType::Blob], &[vec![Value::Blob(vec![7; len])]])
                    .unwrap(),
            )
        });
        let budget = 2000;
        let mut cache = ColumnCache::new(budget);
        let mut reference: VecDeque<(Identity, usize, Arc<ColumnBatch>)> = VecDeque::new();
        let mut seed = 20261113u64;
        for step in 0..2000 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let identity = (1, (seed >> 16) % 13);
            let action = seed % 11;
            if action == 0 {
                cache.clear();
                reference.clear();
            } else if action < 6 {
                let batch = batches[((seed >> 32) % 4) as usize].clone();
                let charge = batch.retained_bytes() + 256;
                cache.insert(identity, batch.clone());
                if charge <= budget {
                    if let Some(index) = reference.iter().position(|(id, _, _)| *id == identity) {
                        reference.remove(index);
                    }
                    while reference.iter().map(|(_, cost, _)| *cost).sum::<usize>()
                        > budget - charge
                    {
                        reference.pop_front();
                    }
                    reference.push_back((identity, charge, batch));
                }
            } else {
                let actual = cache.get(identity).unwrap();
                let expected =
                    reference
                        .iter()
                        .position(|(id, _, _)| *id == identity)
                        .map(|index| {
                            let item = reference.remove(index).unwrap();
                            let value = item.2.clone();
                            reference.push_back(item);
                            value
                        });
                assert_eq!(actual.is_some(), expected.is_some(), "step {step}");
                if let (Some(a), Some(b)) = (actual, expected) {
                    assert!(Arc::ptr_eq(&a, &b));
                }
            }
            assert_eq!(
                cache.used,
                reference.iter().map(|(_, cost, _)| *cost).sum::<usize>()
            );
            assert!(cache.used <= budget);
            assert_eq!(cache.index.len(), reference.len());
            let mut order = Vec::new();
            let mut cursor = cache.oldest;
            let mut previous = None;
            while let Some(slot) = cursor {
                assert!(order.len() < reference.len());
                let entry = cache.slots[slot].as_ref().unwrap();
                assert_eq!(entry.previous, previous);
                assert_eq!(cache.index[&entry.identity], slot);
                order.push(entry.identity);
                previous = Some(slot);
                cursor = entry.next;
            }
            assert_eq!(previous, cache.newest);
            assert_eq!(
                order,
                reference.iter().map(|(id, _, _)| *id).collect::<Vec<_>>()
            );
            assert_eq!(cache.free.len() + cache.index.len(), cache.slots.len());
        }
    }
    #[test]
    fn eviction_reuses_slots_and_clear_drops_cache_owned_batches() {
        let batch = Arc::new(
            ColumnBatch::from_rows(&[DataType::Integer], &[vec![Value::Integer(1)]]).unwrap(),
        );
        let charge = batch.retained_bytes() + 256;
        let mut cache = ColumnCache::new(charge);
        for id in 0..1000 {
            cache.insert((1, id), batch.clone());
            assert_eq!(cache.slots.len(), 1);
        }
        let retained = cache.get((1, 999)).unwrap().unwrap();
        cache.clear();
        assert!(cache.slots.is_empty() && cache.free.is_empty());
        assert_eq!(Arc::strong_count(&batch), 2);
        assert_eq!(retained.row(0).unwrap(), vec![Value::Integer(1)]);
    }
}

#[cfg(test)]
mod canonical_tests {
    use super::*;
    use crate::{DataType, Value};
    #[test]
    fn pressure_compacts_without_evicting_valid_data_and_checks_cached_bytes() {
        let rows = (0..1024)
            .map(|i| {
                vec![
                    Value::Integer(i),
                    Value::Text(if i % 3 == 0 { "unicode \u{4e2d}" } else { "US" }.into()),
                ]
            })
            .collect::<Vec<_>>();
        let batch =
            Arc::new(ColumnBatch::from_rows(&[DataType::Integer, DataType::Text], &rows).unwrap());
        let charge = batch.retained_bytes() + 256;
        let mut cache = ColumnCache::new(charge * 2 - 1);
        cache.insert((1, 1), batch.clone());
        assert!(!cache.compact);
        assert!(Arc::ptr_eq(&cache.get((1, 1)).unwrap().unwrap(), &batch));
        cache.insert((1, 2), batch.clone());
        assert!(cache.compact);
        assert_eq!(cache.index.len(), 2);
        assert!(cache.used <= cache.budget);
        for key in [1, 2] {
            let actual = cache.get((1, key)).unwrap().unwrap();
            assert_eq!(actual.encode().unwrap(), batch.encode().unwrap());
        }
        // On-disk and untrusted encoded bytes still use the full decoder.
        assert!(ColumnBatch::decode(b"invalid").is_err());
        cache.clear();
        assert!(!cache.compact);
        assert_eq!(cache.used, 0);
    }
}

#[cfg(test)]
mod refresh_tests {
    use super::*;
    #[test]
    fn refresh_keeps_unchanged_anchors_and_other_tables_with_exact_lru_charge() {
        let batch = Arc::new(
            ColumnBatch::from_rows(
                &[crate::DataType::Integer],
                &[vec![crate::Value::Integer(1)]],
            )
            .unwrap(),
        );
        let mut cache = ColumnCache::new(1024 * 1024);
        for id in [(1, 2), (1, 3), (2, 4)] {
            cache.insert(id, batch.clone());
        }
        let before = cache.used;
        cache.retain_table(1, &[3].into_iter().collect());
        assert_eq!(cache.used, before * 2 / 3);
        assert!(cache.get((1, 2)).unwrap().is_none());
        assert!(Arc::ptr_eq(&cache.get((1, 3)).unwrap().unwrap(), &batch));
        assert!(cache.get((2, 4)).unwrap().is_some());
        assert_eq!(cache.index.len(), 2);
    }
}

#[cfg(test)]
mod eager_dictionary_tests {
    use super::*;
    use crate::{DataType, Value};
    #[test]
    fn decoded_dictionaries_compact_before_pressure_without_growing_budget_or_mutating_readers() {
        let rows = (0..2048)
            .map(|i| {
                vec![
                    Value::Integer(i),
                    Value::Text(if i % 2 == 0 { "repeat" } else { "中文" }.into()),
                ]
            })
            .collect::<Vec<_>>();
        let source = Arc::new(
            ColumnBatch::decode(
                &ColumnBatch::from_rows(&[DataType::Integer, DataType::Text], &rows)
                    .unwrap()
                    .encode()
                    .unwrap(),
            )
            .unwrap(),
        );
        let decoded = source.retained_bytes() + 256;
        let mut cache = ColumnCache::new(decoded * 4);
        cache.insert((1, 1), source.clone());
        assert!(!cache.compact);
        assert!(matches!(
            &cache.slots[cache.index[&(1, 1)]].as_ref().unwrap().payload,
            Payload::Canonical(_)
        ));
        assert!(cache.used <= decoded * 3 / 4);
        let charge = cache.used;
        assert_eq!(
            cache.get((1, 1)).unwrap().unwrap().encode().unwrap(),
            source.encode().unwrap()
        );
        assert_eq!(cache.used, charge);
        assert_eq!(source.row(1).unwrap(), rows[1]);
        cache.clear();
        assert_eq!(source.row(0).unwrap(), rows[0]);
    }
}
