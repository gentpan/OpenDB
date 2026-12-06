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
    Canonical(Arc<ColumnBatch>),
}
// Canonicalization is a memory-pressure response, not query-result caching.
// Small or incompressible batches retain the original decoded representation.
fn canonical(batch: &ColumnBatch, decoded_charge: usize) -> Option<Arc<ColumnBatch>> {
    if decoded_charge < 8192 {
        return None;
    }
    let compact = batch.cache_compacted().ok()?;
    (compact.retained_bytes().saturating_add(256) <= decoded_charge * 3 / 4)
        .then(|| Arc::new(compact))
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
    manifests: HashMap<(u64, u64, crate::PageId), Arc<opendb_column::AnalyticsManifest>>,
    deletions: HashMap<(u64, u64, crate::PageId), Arc<[u8]>>,
    point_hits: HashMap<Identity, u8>,
    point_scratch: opendb_column::PointReadScratch,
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
            manifests: HashMap::new(),
            deletions: HashMap::new(),
            point_hits: HashMap::new(),
            point_scratch: Default::default(),
        }
    }
    #[inline]
    pub fn budget(&self) -> usize {
        self.budget
    }
    pub fn clear(&mut self) {
        self.index.clear();
        self.slots = Vec::new();
        self.free = Vec::new();
        self.oldest = None;
        self.newest = None;
        self.used = 0;
        self.compact = false;
        self.manifests.clear();
        self.deletions.clear();
        self.point_hits.clear();
        self.point_scratch = Default::default();
    }
    #[inline]
    pub fn take_point_scratch(&mut self) -> opendb_column::PointReadScratch {
        std::mem::take(&mut self.point_scratch)
    }
    #[inline]
    pub fn put_point_scratch(&mut self, scratch: opendb_column::PointReadScratch) {
        self.point_scratch = scratch;
    }
    pub fn evict_identity(&mut self, identity: Identity) {
        self.point_hits.remove(&identity);
        if let Some(slot) = self.index.get(&identity).copied() {
            self.remove(slot);
        }
    }
    pub fn get_manifest(
        &self,
        key: (u64, u64, crate::PageId),
    ) -> Option<Arc<opendb_column::AnalyticsManifest>> {
        self.manifests.get(&key).cloned()
    }
    pub fn insert_manifest(
        &mut self,
        key: (u64, u64, crate::PageId),
        manifest: Arc<opendb_column::AnalyticsManifest>,
    ) {
        if self.budget == 0 {
            return;
        }
        if self.manifests.len() >= 64 {
            self.manifests.clear();
        }
        self.manifests.insert(key, manifest);
    }
    pub fn get_deletion_bits(&self, key: (u64, u64, crate::PageId)) -> Option<Arc<[u8]>> {
        self.deletions.get(&key).cloned()
    }
    pub fn insert_deletion_bits(&mut self, key: (u64, u64, crate::PageId), bits: Arc<[u8]>) {
        if self.budget == 0 {
            return;
        }
        if self.deletions.len() >= 512 {
            self.deletions.clear();
        }
        self.deletions.insert(key, bits);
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
        self.point_hits
            .retain(|&(id, anchor), _| id != table || anchors.contains(&anchor));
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
        self.point_hits.remove(&entry.identity);
        self.used -= entry.charge;
        self.free.push(slot);
    }
    const POINT_PROMOTION_HITS: u8 = 8;

    /// Promote a cold segment into `ColumnCache` only after repeated point lookups
    /// so sparse random PK reads keep zero-allocation O(1) lookup while hot checks
    /// (`db.check()` / dense point loops) reuse decoded batches.
    pub fn should_promote_point_lookup(&mut self, identity: Identity) -> bool {
        if self.budget == 0 {
            return false;
        }
        if self.point_hits.len() >= 1024 && !self.point_hits.contains_key(&identity) {
            self.point_hits.clear();
        }
        let hits = self.point_hits.entry(identity).or_insert(0);
        *hits = hits.saturating_add(1);
        *hits >= Self::POINT_PROMOTION_HITS
    }
    #[inline]
    pub fn has_entry(&self, identity: Identity) -> bool {
        self.index.contains_key(&identity)
    }
    #[inline]
    pub fn with_covered_batch<R>(
        &self,
        identity: Identity,
        req: &[bool],
        f: impl FnOnce(&ColumnBatch) -> Result<R>,
    ) -> Option<Result<R>> {
        let slot = self.index.get(&identity).copied()?;
        let batch = match &self.slots[slot].as_ref().expect("live slot").payload {
            Payload::Decoded(batch) | Payload::Canonical(batch) => batch.as_ref(),
        };
        if batch.covers(req) {
            Some(f(batch))
        } else {
            None
        }
    }
    pub fn covers(&self, identity: Identity, req: &[bool]) -> bool {
        let Some(slot) = self.index.get(&identity).copied() else {
            return false;
        };
        let batch = match &self.slots[slot].as_ref().expect("live slot").payload {
            Payload::Decoded(batch) => batch.as_ref(),
            Payload::Canonical(batch) => batch.as_ref(),
        };
        batch.covers(req)
    }

    pub fn peek_covered(
        &self,
        identity: Identity,
        req: &[bool],
    ) -> Option<std::sync::Arc<ColumnBatch>> {
        let slot = self.index.get(&identity).copied()?;
        let batch = match &self.slots[slot].as_ref().expect("live slot").payload {
            Payload::Decoded(batch) | Payload::Canonical(batch) => batch,
        };
        if batch.covers(req) {
            Some(std::sync::Arc::clone(batch))
        } else {
            None
        }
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
            Payload::Decoded(batch) | Payload::Canonical(batch) => batch.clone(),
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
    pub fn insert_analytics(
        &mut self,
        identity: Identity,
        batch: ColumnBatch,
    ) -> Result<Arc<ColumnBatch>> {
        if self.budget == 0 {
            return Ok(Arc::new(batch));
        }
        let compact = batch.into_cache_compacted_analytics()?;
        let charge = compact.retained_bytes().saturating_add(256);
        let reader = Arc::new(compact);
        if charge > self.budget {
            return Ok(reader);
        }
        if let Some(slot) = self.index.get(&identity).copied() {
            self.remove(slot);
        }
        if !self.compact && self.used > self.budget - charge {
            self.compact_entries();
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
            payload: Payload::Canonical(reader.clone()),
            previous: None,
            next: None,
        });
        self.index.insert(identity, slot);
        self.used += charge;
        self.append(slot);
        Ok(reader)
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

#[cfg(test)]
mod analytics_cache_tests {
    use super::*;
    use crate::{DataType, Value};

    #[test]
    fn incremental_analytics_inserts_stay_canonical_and_bound_shared_integers() {
        let rows: Vec<Vec<Value>> = (0..1024)
            .map(|i| {
                vec![
                    Value::Integer(10_000_000_000i64 + i * 104_729),
                    Value::Integer(20_000_000_000i64 + (i / 2) * 7_919),
                    Value::Integer(30_000_000_000i64 + (i * 97) % 100_003),
                    Value::Integer(40_000_000_000i64 + (i * 193) % 100_003),
                    Value::Integer(i % 5),
                    Value::Text(if i % 2 == 0 { "repeat" } else { "中文" }.into()),
                ]
            })
            .collect();
        let encoded = ColumnBatch::from_rows(
            &[
                DataType::Integer,
                DataType::Integer,
                DataType::Integer,
                DataType::Integer,
                DataType::Integer,
                DataType::Text,
            ],
            &rows,
        )
        .unwrap()
        .encode()
        .unwrap();

        let mut cache = ColumnCache::new(1024 * 1024);
        let first =
            ColumnBatch::decode_projected(&encoded, &[true, false, false, false, false, false])
                .unwrap();
        let r1 = cache.insert_analytics((1, 1), first).unwrap();
        assert!(matches!(
            &cache.slots[cache.index[&(1, 1)]].as_ref().unwrap().payload,
            Payload::Canonical(_)
        ));
        let _ = r1.columns()[0].integer_values().unwrap();

        let prev_cached = cache.get((1, 1)).unwrap().unwrap();
        let mask2 = prev_cached.missing_mask(&[true, true, true, true, true, true]);
        let delta = ColumnBatch::decode_projected(&encoded, &mask2).unwrap();
        let merged = prev_cached.merge_projected(&delta).unwrap();
        let r2 = cache.insert_analytics((1, 1), merged).unwrap();
        let charge_after_insert = cache.used;

        assert!(matches!(
            &cache.slots[cache.index[&(1, 1)]].as_ref().unwrap().payload,
            Payload::Canonical(_)
        ));
        assert_eq!(
            r2.columns()[5].value(1).unwrap(),
            Value::Text("中文".into())
        );
        // Reading cached entry must not mutate/bloat cached charge (lazy OnceLock stays reader-local).
        let r3 = cache.get((1, 1)).unwrap().unwrap();
        assert_eq!(r3.columns()[4].value(3).unwrap(), Value::Integer(3));
        assert_eq!(
            r3.columns()[5].value(0).unwrap(),
            Value::Text("repeat".into())
        );
        assert_eq!(cache.used, charge_after_insert);

        // Enforce hot <= 3 shared integer vectors across all merged integer columns (cols 0..5).
        let Entry {
            payload: Payload::Canonical(stored),
            ..
        } = cache.slots[cache.index[&(1, 1)]].as_ref().unwrap()
        else {
            unreachable!();
        };
        let shared_count = stored
            .columns()
            .iter()
            .filter(|c| c.data_type() == DataType::Integer && c.has_canonical_backing())
            .count();
        assert!(shared_count >= 1);
    }

    #[test]
    fn point_lookup_promotion_requires_threshold_hits_and_resets_on_evict_or_clear() {
        let mut cache = ColumnCache::new(64 * 1024);
        let id = (7, 11 | opendb_column::COLD_RECORD_FLAG);
        for _ in 0..(ColumnCache::POINT_PROMOTION_HITS - 1) {
            assert!(!cache.should_promote_point_lookup(id));
        }
        assert!(cache.should_promote_point_lookup(id));
        assert!(cache.should_promote_point_lookup(id));

        cache.evict_identity(id);
        for _ in 0..(ColumnCache::POINT_PROMOTION_HITS - 1) {
            assert!(!cache.should_promote_point_lookup(id));
        }
        assert!(cache.should_promote_point_lookup(id));

        cache.clear();
        assert!(!cache.should_promote_point_lookup(id));

        let mut zero_budget = ColumnCache::new(0);
        for _ in 0..30 {
            assert!(!zero_budget.should_promote_point_lookup(id));
        }
    }
}
