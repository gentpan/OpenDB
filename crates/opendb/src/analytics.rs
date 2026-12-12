//! Hybrid analytics tier: hot row window + cold compressed column segments with
//! zone maps, deletion vectors, and transactional page reclamation.
use crate::{
    BTree, CancellationToken, ColumnBatch, ColumnSegment, Database, Error, PageId, PageStore,
    Predicate, QueryOptions, RecordId, Result, Table, Value, integer_key,
    relational::{
        Engine,
        index::{
            IndexDef, IndexStorage, encode_compact_key, lookup_legacy_prefix, selected_values,
        },
    },
    transaction::View,
};
use opendb_catalog::AnalyticsTierMeta;
use opendb_column::{
    AnalyticsManifest, AnalyticsSegmentRef, COLD_RECORD_FLAG, DeletionBitmap,
    MAX_ANALYTICS_SEGMENT_ROWS, MAX_BATCH_ROWS, compute_text_zone_maps, compute_zone_maps,
};
use opendb_executor::zone_maps_match_all;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

pub(crate) const AUTO_TIER_HOT_ROWS: u64 = 16_384;
pub(crate) const DIRECT_COLD_FLUSH_MIN_ROWS: usize = 8_192;
const FLUSH_BATCH_ROWS: usize = 32_768;
const VACUUM_AUTO_MIN_DEAD_ROWS: u64 = MAX_BATCH_ROWS as u64;
const VACUUM_BATCH_MAX_SEGS: usize = 16;

fn is_sparse_segment(seg: &AnalyticsSegmentRef) -> bool {
    seg.live_rows < seg.rows && seg.live_rows * 2 <= seg.rows
}

pub(crate) fn is_cold_record(id: RecordId) -> bool {
    id.page & COLD_RECORD_FLAG != 0
}

pub(crate) fn cold_record_id(segment_id: u64, row: usize) -> RecordId {
    RecordId {
        page: COLD_RECORD_FLAG | segment_id,
        slot: row as u16,
        generation: 1,
    }
}

pub(crate) fn decode_cold_record(id: RecordId) -> (u64, usize) {
    (id.page & !COLD_RECORD_FLAG, id.slot as usize)
}

impl Database {
    pub(crate) fn load_analytics_manifest(
        &mut self,
        table: &Table,
    ) -> Result<Arc<AnalyticsManifest>> {
        let Some(meta) = &table.analytics else {
            return Ok(Arc::new(AnalyticsManifest::empty(table.id)));
        };
        if let Some(cached) = self.analytics_manifests.get(&(table.id, table.revision)) {
            return Ok(cached.clone());
        }
        let manifest =
            self.read(|view| AnalyticsManifest::load(view, meta.manifest_root, table.id))?;
        let arc = Arc::new(manifest);
        if self.analytics_manifests.len() >= 64 {
            self.analytics_manifests.clear();
        }
        self.analytics_manifests
            .insert((table.id, table.revision), arc.clone());
        Ok(arc)
    }

    pub(crate) fn load_point_segment_index(
        &mut self,
        table_id: u64,
        table_revision: u64,
        manifest_root: PageId,
    ) -> Result<Arc<opendb_column::PointSegmentIndex>> {
        if manifest_root == 0 {
            return Ok(Arc::new(opendb_column::PointSegmentIndex::empty(table_id)));
        }
        if let Some(cached) = self.point_segment_indices.get(&(table_id, table_revision)) {
            return Ok(cached.clone());
        }
        let index = self
            .read(|view| opendb_column::PointSegmentIndex::load(view, manifest_root, table_id))?;
        let arc = Arc::new(index);
        if self.point_segment_indices.len() >= 64 {
            self.point_segment_indices.clear();
        }
        self.point_segment_indices
            .insert((table_id, table_revision), arc.clone());
        Ok(arc)
    }

    pub(crate) fn maybe_auto_compact_analytics(&mut self) -> Result<()> {
        if self.compacting_analytics || self.in_transaction() || self.sql_atomic_scope {
            return Ok(());
        }
        let candidates: Vec<(String, Option<AnalyticsTierMeta>, u64)> = self
            .catalog
            .tables()
            .filter(|t| {
                !t.schema.name.starts_with("__opendb_")
                    && t.column_snapshot.is_none()
                    && t.primary_key.is_some()
            })
            .map(|t| (t.schema.name.clone(), t.analytics, t.revision))
            .collect();
        for (name, analytics, revision) in candidates {
            let should_compact = match analytics {
                Some(meta) => meta.hot_rows >= AUTO_TIER_HOT_ROWS,
                None => {
                    if revision < AUTO_TIER_HOT_ROWS {
                        false
                    } else {
                        let hot_count = self.count_hot_rows(&name)?;
                        hot_count >= AUTO_TIER_HOT_ROWS
                    }
                }
            };
            if should_compact {
                self.compact_analytics(&name)?;
            }
        }
        let vacuum_candidates: Vec<String> = self.tables_needing_vacuum.drain().collect();
        for name in vacuum_candidates {
            let Ok(table) = self.catalog.table(&name).cloned() else {
                continue;
            };
            if table.schema.name.starts_with("__opendb_")
                || table.column_snapshot.is_some()
                || table.analytics.is_none()
            {
                continue;
            }
            let Some(pk) = table.primary_key.clone() else {
                continue;
            };
            let manifest = self.load_analytics_manifest(&table)?;
            let dead_in_sparse: u64 = manifest
                .leaves
                .iter()
                .flat_map(|leaf| leaf.segments.iter())
                .filter(|seg| is_sparse_segment(seg))
                .map(|seg| u64::from(seg.rows - seg.live_rows))
                .sum();
            let pk_del = self.pk_deleted_rows.get(&name).copied().unwrap_or(0);
            if dead_in_sparse >= VACUUM_AUTO_MIN_DEAD_ROWS {
                self.compacting_analytics = true;
                let res = self.vacuum_sparse_cold_segments_inner(&name, &pk);
                self.compacting_analytics = false;
                res?;
            } else if pk_del >= VACUUM_AUTO_MIN_DEAD_ROWS {
                self.compacting_analytics = true;
                let res = self.compact_pk_btree_inner(&name, &pk);
                self.compacting_analytics = false;
                res?;
            } else if dead_in_sparse > 0 || pk_del > 0 {
                self.tables_needing_vacuum.insert(name);
            }
        }
        Ok(())
    }

    pub(crate) fn has_sparse_cold_segments(&mut self, table: &Table) -> Result<bool> {
        if table.analytics.is_none() {
            return Ok(false);
        }
        let manifest = self.load_analytics_manifest(table)?;
        Ok(manifest
            .leaves
            .iter()
            .flat_map(|leaf| leaf.segments.iter())
            .any(is_sparse_segment))
    }

    pub(crate) fn has_sparse_pk_btree(&mut self, table: &Table) -> Result<bool> {
        let (Some(meta), Some(pk)) = (table.analytics, &table.primary_key) else {
            return Ok(false);
        };
        let live = meta.cold_live_rows.saturating_add(meta.hot_rows);
        self.read(|view| (BTree { anchor: pk.anchor }).is_likely_sparse(view, live))
    }

    fn compact_pk_rightmost_inner(&mut self, pk: &opendb_catalog::PrimaryKey) -> Result<()> {
        loop {
            let reclaimed = self.mutate(|view, _| {
                let freed = (BTree { anchor: pk.anchor }).compact_rightmost_cold_leaves(view)?;
                if freed.is_empty() {
                    return Ok(false);
                }
                view.free_pages(&freed)?;
                Ok(true)
            })?;
            if !reclaimed {
                break;
            }
        }
        Ok(())
    }

    fn compact_pk_btree_inner(
        &mut self,
        name: &str,
        pk: &opendb_catalog::PrimaryKey,
    ) -> Result<()> {
        loop {
            let reclaimed = self.mutate(|view, _| {
                let btree = BTree { anchor: pk.anchor };
                let mut freed = btree.compact_sparse_step(view, 520)?;
                if freed.is_empty() {
                    freed = btree.compact_cold_leaves_step(view, 256)?;
                }
                if freed.is_empty() {
                    return Ok(false);
                }
                view.free_pages(&freed)?;
                Ok(true)
            })?;
            if !reclaimed {
                break;
            }
        }
        self.pk_deleted_rows.remove(name);
        Ok(())
    }

    fn count_hot_rows(&mut self, name: &str) -> Result<u64> {
        let table = self.active_catalog().table(name)?.clone();
        self.read(|view| {
            let mut cursor = table.heap().cursor();
            let mut total = 0u64;
            loop {
                let n = cursor.visit_batch(view, 2048, |_, _| Ok(()))? as u64;
                if n == 0 {
                    break;
                }
                total += n;
            }
            Ok(total)
        })
    }

    /// Freeze committed hot rows of `name` into compressed cold column segments,
    /// resetting the hot heap and non-unique secondary indexes and reclaiming old pages.
    pub fn compact_analytics(&mut self, name: &str) -> Result<()> {
        if self.in_transaction() {
            return Err(Error::Invalid(
                "analytics compaction requires committed state".into(),
            ));
        }
        self.storage.writable()?;
        let table = self.catalog.table(name)?.clone();
        if table.column_snapshot.is_some() {
            return Err(Error::Invalid(
                "cannot compact table with legacy column snapshot".into(),
            ));
        }
        let Some(pk) = table.primary_key.clone() else {
            return Err(Error::Invalid(
                "analytics compaction requires a primary key".into(),
            ));
        };
        self.compacting_analytics = true;
        let result = self.compact_analytics_inner(name, &pk);
        self.compacting_analytics = false;
        result
    }

    fn compact_analytics_inner(
        &mut self,
        name: &str,
        pk: &opendb_catalog::PrimaryKey,
    ) -> Result<()> {
        let table = self.catalog.table(name)?.clone();
        let mut hot_rows = self.read(|view| {
            let mut cursor = table.heap().cursor();
            let mut rows = Vec::new();
            loop {
                let n = cursor.visit_batch(view, 2048, |id, bytes| {
                    rows.push((id, crate::decode_table_row(&table, bytes)?));
                    Ok(())
                })?;
                if n == 0 {
                    break;
                }
            }
            Ok(rows)
        })?;

        if hot_rows.is_empty() {
            if table.analytics.is_none() {
                self.mutate(|view, catalog| {
                    let meta = AnalyticsTierMeta {
                        manifest_root: 0,
                        next_segment_id: 1,
                        cold_live_rows: 0,
                        hot_rows: 0,
                    };
                    catalog.update_analytics(view, table.id, None, table.append_hint, meta, 0)
                })?;
            } else {
                self.vacuum_sparse_cold_segments_inner(name, pk)?;
            }
            self.tables_needing_vacuum.remove(name);
            return Ok(());
        }

        // Gather SQL indexes if SQL schema is active.
        let (cluster_cols, non_unique_indexes, unique_indexes) = self.analytics_index_plan(name)?;
        let active_non_unique = if table.analytics.is_none() {
            &non_unique_indexes[..]
        } else {
            &[]
        };

        // Sort hot rows by clustering columns (e.g., site_id, timestamp, id) so
        // cold segments have tight zone maps and high dictionary/LZ4 compression.
        if !hot_rows_sorted(&hot_rows, &cluster_cols, pk.column) {
            hot_rows.sort_by(|(_, a), (_, b)| compare_row_order(a, b, &cluster_cols, pk.column));
        }

        let types: Vec<_> = table.schema.columns.iter().map(|c| c.data_type).collect();
        // If hot_rows exceeds FLUSH_BATCH_ROWS (e.g. giant single transaction), flush
        // prefix chunks by keeping remainder in a temporary slice or writing in one pass
        // if page count allows; flush in FLUSH_BATCH_ROWS chunks by deleting flushed
        // hot rows until <= FLUSH_BATCH_ROWS remain, then do O(1) full hot reset!
        while hot_rows.len() > FLUSH_BATCH_ROWS {
            let chunk: Vec<_> = hot_rows.drain(..FLUSH_BATCH_ROWS).collect();
            self.flush_chunk_keeping_hot(
                name,
                &table,
                pk,
                &types,
                chunk,
                active_non_unique,
                &unique_indexes,
            )?;
            self.compact_pk_rightmost_inner(pk)?;
        }

        self.flush_full_hot_window(
            name,
            &types,
            hot_rows,
            pk,
            active_non_unique,
            &unique_indexes,
        )?;
        self.invalidate_metadata_caches();
        self.vacuum_sparse_cold_segments_inner(name, pk)?;
        self.tables_needing_vacuum.remove(name);
        Ok(())
    }

    /// Recompresses sparse cold segments (>=50% dead rows) into dense CMD3
    /// segments, updating PK & unique index pointers and freeing reclaimed pages.
    fn vacuum_sparse_cold_segments_inner(
        &mut self,
        name: &str,
        pk: &opendb_catalog::PrimaryKey,
    ) -> Result<()> {
        let (cluster_cols, _, unique_indexes) = self.analytics_index_plan(name)?;
        let types: Vec<_> = self
            .catalog
            .table(name)?
            .schema
            .columns
            .iter()
            .map(|c| c.data_type)
            .collect();
        let mut vacuumed_any = false;
        loop {
            let table = self.catalog.table(name)?.clone();
            if table.analytics.is_none() {
                break;
            }
            let manifest = (*self.load_analytics_manifest(&table)?).clone();
            let mut selected_segs = Vec::new();
            let mut batch_live = 0usize;
            'outer: for leaf in &manifest.leaves {
                for seg in &leaf.segments {
                    if !is_sparse_segment(seg) {
                        continue;
                    }
                    if selected_segs.len() >= VACUUM_BATCH_MAX_SEGS {
                        break 'outer;
                    }
                    let seg_live = seg.live_rows as usize;
                    if !selected_segs.is_empty()
                        && batch_live + seg_live > MAX_ANALYTICS_SEGMENT_ROWS
                    {
                        break 'outer;
                    }
                    batch_live += seg_live;
                    selected_segs.push(seg.clone());
                }
            }
            if selected_segs.is_empty() {
                break;
            }
            vacuumed_any = true;

            let mut live_rows: Vec<(RecordId, Vec<Value>)> = Vec::with_capacity(batch_live);
            self.read(|view| {
                for seg in &selected_segs {
                    let batch = seg.segment.load(view)?;
                    let del = if seg.del_page != 0 {
                        Some(view.load_deletion_bits(&table, seg.segment_id, seg.del_page)?)
                    } else {
                        None
                    };
                    for row_idx in 0..batch.row_count() {
                        if let Some(bits) = &del
                            && bits.get(row_idx / 8).copied().unwrap_or(0) & (1 << (row_idx % 8))
                                != 0
                        {
                            continue;
                        }
                        live_rows
                            .push((cold_record_id(seg.segment_id, row_idx), batch.row(row_idx)?));
                    }
                }
                Ok(())
            })?;
            live_rows.sort_by(|(_, a), (_, b)| {
                for &col in &cluster_cols {
                    let ord = compare_cluster_value(&a[col], &b[col]);
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                compare_cluster_value(&a[pk.column], &b[pk.column])
            });

            self.mutate(|view, catalog| {
                let cur_table = catalog.table(name)?.clone();
                let mut cur_manifest = manifest.clone();
                let mut meta = cur_table
                    .analytics
                    .ok_or_else(|| Error::Corrupt("missing analytics tier metadata".into()))?;
                let mut to_free = Vec::new();
                let mut old_ids = HashSet::with_capacity(selected_segs.len());
                for seg in &selected_segs {
                    old_ids.insert(seg.segment_id);
                    to_free.extend(seg.segment.collect_pages(view)?);
                    if seg.del_page != 0 {
                        to_free.push(seg.del_page);
                    }
                    view.columns
                        .evict_identity((cur_table.id, seg.segment_id | COLD_RECORD_FLAG));
                }
                for leaf in &mut cur_manifest.leaves {
                    let before = leaf.segments.len();
                    leaf.segments.retain(|s| !old_ids.contains(&s.segment_id));
                    if leaf.segments.len() != before {
                        leaf.dirty = true;
                    }
                }

                let mut pk_updates = Vec::with_capacity(live_rows.len());
                let mut target_map: HashMap<(String, RecordId), RecordId> = HashMap::new();
                let compact_unique_source = if unique_indexes
                    .iter()
                    .any(|ix| matches!(ix.storage, IndexStorage::Compact { .. }))
                {
                    live_rows.clone()
                } else {
                    Vec::new()
                };
                let new_segs = create_analytics_segments(
                    view,
                    cur_table.id,
                    pk.column,
                    &types,
                    live_rows,
                    &mut meta,
                    &mut pk_updates,
                    if unique_indexes.is_empty() {
                        None
                    } else {
                        Some(&mut target_map)
                    },
                )?;
                if !unique_indexes.is_empty() {
                    update_unique_targets(
                        view,
                        &unique_indexes,
                        &target_map,
                        &compact_unique_source,
                    )?;
                }
                if !pk_updates.is_empty() {
                    (BTree { anchor: pk.anchor }).update_matching_batch(view, &pk_updates)?;
                }
                cur_manifest.append_segments(new_segs);
                let (new_root, obsolete_manifest) = cur_manifest.save(view)?;
                to_free.extend(obsolete_manifest);
                view.free_pages(&to_free)?;

                meta.manifest_root = new_root;
                catalog.update_analytics(view, cur_table.id, None, None, meta, 1)?;
                Ok(())
            })?;
            self.invalidate_metadata_caches();
        }
        let needs_pk_compact = vacuumed_any
            || self.pk_deleted_rows.get(name).copied().unwrap_or(0) > 0
            || self.tables_needing_vacuum.contains(name);
        if needs_pk_compact {
            self.compact_pk_btree_inner(name, pk)?;
        }
        Ok(())
    }

    fn analytics_index_plan(
        &mut self,
        name: &str,
    ) -> Result<(Vec<usize>, Vec<IndexDef>, Vec<IndexDef>)> {
        if !self.has_sql_indexes() {
            return Ok((Vec::new(), Vec::new(), Vec::new()));
        }
        let mut engine = Engine::new(self, &[], QueryOptions::default(), CancellationToken::new());
        let indexes = engine.indexes(Some(name))?;
        let table = engine.db.active_catalog().table(name)?;
        let mut cluster = Vec::new();
        let mut non_unique = Vec::new();
        let mut unique = Vec::new();
        for ix in indexes {
            if !ix.unique && ix.predicate.is_none() && cluster.is_empty() {
                for &col in &ix.columns {
                    if matches!(
                        table.schema.columns[col].data_type,
                        crate::DataType::Integer | crate::DataType::Text
                    ) {
                        cluster.push(col);
                    }
                }
            }
            if ix.unique {
                unique.push(ix);
            } else {
                non_unique.push(ix);
            }
        }
        Ok((cluster, non_unique, unique))
    }

    #[allow(clippy::too_many_arguments)]
    fn flush_chunk_keeping_hot(
        &mut self,
        name: &str,
        _table: &Table,
        pk: &opendb_catalog::PrimaryKey,
        types: &[crate::DataType],
        mut chunk: Vec<(RecordId, Vec<Value>)>,
        non_unique_indexes: &[IndexDef],
        unique_indexes: &[IndexDef],
    ) -> Result<()> {
        let flushed_count = chunk.len() as u64;
        let row_ids: Vec<RecordId> = chunk.iter().map(|(id, _)| *id).collect();
        let current_table = self.catalog.table(name)?.clone();
        let mut meta = current_table.analytics.unwrap_or(AnalyticsTierMeta {
            manifest_root: 0,
            next_segment_id: 1,
            cold_live_rows: 0,
            hot_rows: 0,
        });

        // Remove flushed rows from non-unique indexes and hot heap, update PK + unique indexes,
        // and write compressed cold segments.
        type CompactChunkRemoval = Option<(PageId, Vec<(Vec<u8>, RecordId)>)>;
        let mut legacy_simple = vec![Vec::new(); non_unique_indexes.len()];
        let mut compact_removals: Vec<CompactChunkRemoval> = vec![None; non_unique_indexes.len()];
        let mut fallback_rem = vec![Vec::new(); non_unique_indexes.len()];
        for (i, ix) in non_unique_indexes.iter().enumerate() {
            match &ix.storage {
                IndexStorage::Compact { anchor } => {
                    if ix.predicate.is_some() {
                        for (id, values) in &chunk {
                            fallback_rem[i].push((*id, values));
                        }
                    } else {
                        let mut pairs = Vec::with_capacity(chunk.len());
                        for (id, values) in &chunk {
                            let selected = selected_values(&ix.columns, values);
                            let (encoded_key, _) = encode_compact_key(ix.ordered, &selected)?;
                            pairs.push((encoded_key, *id));
                        }
                        compact_removals[i] = Some((*anchor, pairs));
                    }
                }
                IndexStorage::Legacy { .. } => {
                    if ix.predicate.is_some() {
                        for (id, values) in &chunk {
                            fallback_rem[i].push((*id, values));
                        }
                    } else {
                        let planned = self.read(|view| {
                            chunk
                                .iter()
                                .map(|(id, values)| plan_index_removal(ix, view, *id, values))
                                .collect::<Result<Vec<_>>>()
                        })?;
                        for ((id, values), opt) in chunk.iter().zip(planned) {
                            if let Some(rem) = opt {
                                legacy_simple[i].push(rem);
                            } else {
                                fallback_rem[i].push((*id, values));
                            }
                        }
                    }
                }
            }
        }
        if fallback_rem.iter().any(|v| !v.is_empty()) {
            let mut engine =
                Engine::new(self, &[], QueryOptions::default(), CancellationToken::new());
            for (ix, items) in non_unique_indexes.iter().zip(fallback_rem) {
                for (id, values) in items {
                    engine.index_remove(ix, id, values)?;
                }
            }
        }

        let compact_unique_source = if unique_indexes
            .iter()
            .any(|ix| matches!(ix.storage, IndexStorage::Compact { .. }))
        {
            chunk.clone()
        } else {
            Vec::new()
        };

        self.mutate(|view, catalog| {
            let cur_table = catalog.table(name)?.clone();
            let mut pk_updates = Vec::with_capacity(flushed_count as usize);
            let mut unique_updates: HashMap<(String, RecordId), RecordId> = HashMap::new();
            let drained = std::mem::take(&mut chunk);
            let new_segs = create_analytics_segments(
                view,
                cur_table.id,
                pk.column,
                types,
                drained,
                &mut meta,
                &mut pk_updates,
                if unique_indexes.is_empty() {
                    None
                } else {
                    Some(&mut unique_updates)
                },
            )?;
            for (ix, (rems, compact_opt)) in non_unique_indexes
                .iter()
                .zip(legacy_simple.into_iter().zip(compact_removals))
            {
                if let Some((anchor, mut pairs)) = compact_opt {
                    if !pairs.is_empty() {
                        opendb_index::ByteBTree { anchor }.remove_batch(view, &mut pairs)?;
                    }
                    continue;
                }
                if rems.is_empty() {
                    continue;
                }
                let IndexStorage::Legacy { entries, .. } = &ix.storage else {
                    unreachable!()
                };
                let mut by_tree: BTreeMap<PageId, Vec<(i64, RecordId)>> = BTreeMap::new();
                let mut entry_ids = Vec::with_capacity(rems.len());
                for (anchor, key, entry) in rems {
                    by_tree.entry(anchor).or_default().push((key, entry));
                    entry_ids.push(entry);
                }
                for (anchor, targets) in by_tree {
                    (BTree { anchor }).remove_matching_batch(view, &targets)?;
                }
                let (_, freed) = entries
                    .heap()
                    .delete_batch_returning_freed(view, &entry_ids)?;
                if !freed.is_empty() {
                    view.free_pages(&freed)?;
                }
                let entry_table_id = catalog.table(&entries.schema.name)?.id;
                catalog.record_mutations(view, entry_table_id, entry_ids.len() as u64)?;
            }
            if !unique_indexes.is_empty() {
                update_unique_targets(
                    view,
                    unique_indexes,
                    &unique_updates,
                    &compact_unique_source,
                )?;
            }
            (BTree { anchor: pk.anchor }).update_matching_batch(view, &pk_updates)?;
            let (_, freed) = cur_table
                .heap()
                .delete_batch_returning_freed(view, &row_ids)?;
            if !freed.is_empty() {
                view.free_pages(&freed)?;
            }

            meta.manifest_root = AnalyticsManifest::append_segments_tail(
                view,
                meta.manifest_root,
                cur_table.id,
                new_segs,
            )?;
            meta.cold_live_rows += flushed_count;
            if meta.hot_rows >= flushed_count {
                meta.hot_rows -= flushed_count;
            }
            catalog.update_analytics(view, cur_table.id, None, cur_table.append_hint, meta, 1)?;
            Ok(())
        })?;
        self.invalidate_metadata_caches();
        Ok(())
    }

    pub(crate) fn flush_staged_direct_cold(
        &mut self,
        mut pending: crate::transaction::Pending,
        mut staged: crate::transaction::TxStagedTable,
    ) -> Result<crate::transaction::Pending> {
        let index_rev = pending
            .catalog
            .table(crate::relational::index::INDEX_META)
            .map_or(0, |t| t.revision);
        let cluster_cols =
            if let Some(cols) = self.cluster_cols_cache.get(&(staged.table_id, index_rev)) {
                cols.clone()
            } else {
                debug_assert!(self.pending.is_none());
                debug_assert!(pending.staged.is_none());
                self.pending = Some(pending);
                let plan_res = self.analytics_index_plan(&staged.table_name);
                pending = self.pending.take().expect("pending restored");
                let (cols, _, unique_indexes) = plan_res?;
                if !unique_indexes.is_empty() {
                    return Err(Error::Invalid(
                        "staged direct flush unsupported with unique secondary indexes".into(),
                    ));
                }
                if self.cluster_cols_cache.len() >= 128 {
                    self.cluster_cols_cache.clear();
                }
                self.cluster_cols_cache
                    .insert((staged.table_id, index_rev), cols.clone());
                cols
            };

        if !staged
            .stager
            .is_sorted_by_cols(&cluster_cols, staged.pk_col)
        {
            staged.stager.sort_by_cols(&cluster_cols, staged.pk_col);
        }

        let cur_table = pending.catalog.table(&staged.table_name)?.clone();
        let mut meta = cur_table
            .analytics
            .ok_or_else(|| Error::Corrupt("missing analytics tier metadata".into()))?;
        let segment_id = meta.next_segment_id;
        meta.next_segment_id += 1;

        let pks = staged.stager.pk_slice(staged.pk_col)?;
        let staged_rows = pks.len();
        let mut pk_entries = Vec::with_capacity(staged_rows);
        for (row_idx, &key) in pks.iter().enumerate() {
            pk_entries.push((key, cold_record_id(segment_id, row_idx)));
        }
        if !pk_entries.windows(2).all(|w| w[0].0 < w[1].0) {
            pk_entries.sort_unstable_by_key(|&(k, _)| k);
        }

        let batch = staged.stager.into_column_batch()?;
        let zone_maps = compute_zone_maps(&batch)?;
        let text_zone_maps = compute_text_zone_maps(&batch)?;

        let mut view = View {
            storage: &mut self.storage,
            changes: &mut pending.changes,
            columns: &mut self.column_cache,
        };
        let segments =
            ColumnSegment::create_analytics_batch_owned(&mut view, staged.table_id, vec![batch])?;
        let segment = segments.into_iter().next().expect("single staged segment");
        let seg_ref = AnalyticsSegmentRef {
            segment_id,
            segment,
            rows: staged_rows as u32,
            live_rows: staged_rows as u32,
            del_page: 0,
            zone_maps,
            text_zone_maps,
            has_text_zone_maps: true,
        };
        let new_root = AnalyticsManifest::append_segments_tail(
            &mut view,
            meta.manifest_root,
            staged.table_id,
            vec![seg_ref],
        )?;
        (BTree {
            anchor: staged.pk_anchor,
        })
        .append_sorted_cold_entries(&mut view, &pk_entries)?;

        meta.manifest_root = new_root;
        meta.cold_live_rows += staged_rows as u64;
        pending.catalog.update_analytics(
            &mut view,
            staged.table_id,
            None,
            cur_table.append_hint,
            meta,
            staged_rows as u64,
        )?;
        view.flush_freelist(&mut pending.catalog)?;
        Ok(pending)
    }

    fn flush_direct_cold_stager(
        &mut self,
        table_name: &str,
        table_id: u64,
        pk_col: usize,
        pk_anchor: PageId,
        stager: opendb_column::AnalyticsColumnStager,
    ) -> Result<()> {
        let staged = crate::transaction::TxStagedTable {
            table_name: table_name.to_owned(),
            table_id,
            pk_col,
            pk_anchor,
            last_pk: None,
            stager,
        };
        let pending = crate::transaction::Pending {
            changes: self.new_changes(),
            catalog: self.catalog.clone(),
            staged: None,
        };
        let pending = self.flush_staged_direct_cold(pending, staged)?;
        self.publish(pending)
    }

    /// Streams rows directly from `src` into cold CMD3 segments on `self` without
    /// writing temporary heap or primary-key B+Tree pages. Returns `Ok(false)`
    /// without mutating `self` if constraints require standard SQL row insertion.
    pub(crate) fn bulk_load_analytics_direct(
        &mut self,
        src: &mut Database,
        select_sql: &str,
        table_name: &str,
    ) -> Result<bool> {
        if self.in_transaction() || self.has_fts_index_fast(table_name) {
            return Ok(false);
        }
        let (table_id, pk_col, pk_anchor, types, nullable) = {
            let table = self.active_catalog().table(table_name)?;
            if table.analytics.is_none()
                || table.column_snapshot.is_some()
                || table.schema.columns.len() > 256
            {
                return Ok(false);
            }
            let Some(pk) = &table.primary_key else {
                return Ok(false);
            };
            (
                table.id,
                pk.column,
                pk.anchor,
                table
                    .schema
                    .columns
                    .iter()
                    .map(|c| c.data_type)
                    .collect::<Vec<_>>(),
                table
                    .schema
                    .columns
                    .iter()
                    .map(|c| c.nullable)
                    .collect::<Vec<_>>(),
            )
        };

        let eligible = if self.has_sql_schema() {
            let mut engine =
                Engine::new(self, &[], QueryOptions::default(), CancellationToken::new());
            let rules = engine.rules(table_name)?;
            // `VACUUM` streams from a committed source in topological parent-first order,
            // so parent rows already exist for FK references on child analytics tables.
            let rules_ok = rules.checks.is_empty()
                && rules.unique.iter().all(|u| {
                    u.predicate.is_none() && u.columns.len() == 1 && u.columns[0] == pk_col
                });
            let indexes = engine.indexes(Some(table_name))?;
            rules_ok && indexes.iter().all(|ix| !ix.unique)
        } else {
            true
        };
        if !eligible {
            return Ok(false);
        }

        let mut stager = opendb_column::AnalyticsColumnStager::new_with_initial(
            &types,
            &nullable,
            MAX_ANALYTICS_SEGMENT_ROWS,
            4096,
        )?;
        let width = types.len();
        let mut stream = src.stream_sql(select_sql, &[], crate::StreamOptions::default())?;
        while let Some(batch) = stream.next_batch()? {
            for row in batch {
                if row.len() != width {
                    return Err(Error::Invalid("INSERT value count".into()));
                }
                let mut row_bytes = 0usize;
                for val in &row {
                    row_bytes = row_bytes.saturating_add(match val {
                        Value::Null => 0,
                        Value::Integer(_) => 8,
                        Value::Boolean(_) => 1,
                        Value::Float(f) => {
                            if !f.is_finite() {
                                return Err(Error::Invalid("non-finite FLOAT value".into()));
                            }
                            8
                        }
                        Value::Text(s) => s.len(),
                        Value::Blob(b) => b.len(),
                    });
                }
                if !stager.is_empty()
                    && (stager.len() >= MAX_ANALYTICS_SEGMENT_ROWS
                        || stager.expanded_bytes().saturating_add(row_bytes) > SEG_BYTE_SOFT_CAP)
                {
                    let full = std::mem::replace(
                        &mut stager,
                        opendb_column::AnalyticsColumnStager::new_with_initial(
                            &types,
                            &nullable,
                            MAX_ANALYTICS_SEGMENT_ROWS,
                            4096,
                        )?,
                    );
                    self.flush_direct_cold_stager(table_name, table_id, pk_col, pk_anchor, full)?;
                }
                let mut borrowed = [opendb_common::RecordValue::Null; 256];
                for (dst, val) in borrowed[..width].iter_mut().zip(row.iter()) {
                    *dst = opendb_common::RecordValue::from(val);
                }
                if row_bytes > SEG_BYTE_SOFT_CAP && stager.is_empty() {
                    self.insert_record_values_batch(table_name, &borrowed[..width], width)?;
                } else {
                    stager.push_record_values(&borrowed[..width])?;
                }
            }
        }
        drop(stream);
        if !stager.is_empty() {
            self.flush_direct_cold_stager(table_name, table_id, pk_col, pk_anchor, stager)?;
        }
        Ok(true)
    }

    pub(crate) fn try_fuse_analytics_compaction(
        &mut self,
        pending: crate::transaction::Pending,
    ) -> crate::transaction::Pending {
        if self.compacting_analytics || self.sql_atomic_scope || pending.changes.pages.len() > 2048
        {
            return pending;
        }
        let candidates: Vec<(String, opendb_catalog::PrimaryKey)> = pending
            .catalog
            .tables()
            .filter_map(|t| {
                if !t.schema.name.starts_with("__opendb_")
                    && t.column_snapshot.is_none()
                    && let Some(pk) = t.primary_key.as_ref()
                    && let Some(meta) = t.analytics
                    && meta.hot_rows >= AUTO_TIER_HOT_ROWS
                    && meta.hot_rows <= FLUSH_BATCH_ROWS as u64
                {
                    Some((t.schema.name.clone(), pk.clone()))
                } else {
                    None
                }
            })
            .collect();
        if candidates.is_empty() {
            return pending;
        }
        debug_assert!(self.pending.is_none());
        self.pending = Some(pending);
        let mut plans = Vec::with_capacity(candidates.len());
        let plan_res = (|| -> Result<()> {
            for (name, pk) in candidates {
                let (cluster_cols, _non_unique, unique_indexes) =
                    self.analytics_index_plan(&name)?;
                plans.push((name, pk, cluster_cols, unique_indexes));
            }
            Ok(())
        })();
        let pending = self.pending.take().expect("pending restored");
        if plan_res.is_err() {
            return pending;
        }
        let committed_page_count = self.storage.info().page_count;
        let mut pending = pending;
        let cp_changes = pending.changes.begin_undo();
        let cat_backup = pending.catalog.clone();
        let fuse_res = (|| -> Result<()> {
            let mut view = View {
                storage: &mut self.storage,
                changes: &mut pending.changes,
                columns: &mut self.column_cache,
            };
            for (name, pk, cluster_cols, unique_indexes) in &plans {
                let flushed = flush_full_hot_window_on_view(
                    &mut view,
                    &mut pending.catalog,
                    committed_page_count,
                    name,
                    pk,
                    cluster_cols,
                    None,
                    &[],
                    unique_indexes,
                    true,
                    true,
                )?;
                if !flushed {
                    return Err(Error::Invalid("fused flush deferred to fallback".into()));
                }
            }
            Ok(())
        })();
        if fuse_res.is_ok() {
            pending.changes.commit_undo(&cp_changes);
        } else {
            pending.changes.rollback_undo(cp_changes);
            pending.catalog = cat_backup;
        }
        pending
    }

    fn flush_full_hot_window(
        &mut self,
        name: &str,
        _types: &[crate::DataType],
        hot_rows: Vec<(RecordId, Vec<Value>)>,
        pk: &opendb_catalog::PrimaryKey,
        non_unique_indexes: &[IndexDef],
        unique_indexes: &[IndexDef],
    ) -> Result<()> {
        let committed_page_count = self.storage.info().page_count;
        self.mutate(|view, catalog| {
            let _ = flush_full_hot_window_on_view(
                view,
                catalog,
                committed_page_count,
                name,
                pk,
                &[],
                Some(hot_rows),
                non_unique_indexes,
                unique_indexes,
                true,
                false,
            )?;
            Ok(())
        })
    }
}

fn prune_freed_pending_pages(
    changes: &mut crate::transaction::Changes,
    freed: &[PageId],
    committed_page_count: u64,
) {
    for &pid in freed {
        if pid < committed_page_count {
            changes.remove_page(pid);
        }
    }
}

struct RawHotRow {
    id: RecordId,
    raw: Vec<u8>,
    k0: i64,
    k1: i64,
    pk: i64,
}

fn extract_row1_int_keys(
    raw: &[u8],
    expected_cols: usize,
    cluster_cols: &[usize],
    pk_col: usize,
) -> Result<Option<(i64, i64, i64)>> {
    let mut d = opendb_common::Decoder::new(raw);
    if d.take(4)? != b"ROW1" {
        return Err(Error::Corrupt("record magic".into()));
    }
    let count = usize::from(d.u16()?);
    if count != expected_cols || count > 256 {
        return Ok(None);
    }
    let c0 = cluster_cols.first().copied();
    let c1 = cluster_cols.get(1).copied();
    let mut k0 = 0i64;
    let mut k1 = 0i64;
    let mut pk = 0i64;
    let mut got_pk = false;
    for col in 0..count {
        let tag = d.u8()?;
        let is_c0 = c0 == Some(col);
        let is_c1 = c1 == Some(col);
        let is_pk = pk_col == col;
        match tag {
            0 => {
                if is_c0 || is_c1 || is_pk {
                    return Ok(None);
                }
            }
            1 => {
                let v = i64::from_le_bytes(d.take(8)?.try_into().expect("checked len"));
                if is_c0 {
                    k0 = v;
                }
                if is_c1 {
                    k1 = v;
                }
                if is_pk {
                    pk = v;
                    got_pk = true;
                }
            }
            2 => {
                if d.u8()? > 1 {
                    return Err(Error::Corrupt("invalid boolean".into()));
                }
            }
            3 => {
                d.take(8)?;
            }
            4 | 5 => {
                let len = usize::try_from(d.u32()?)
                    .map_err(|_| Error::Corrupt("record length overflow".into()))?;
                d.take(len)?;
            }
            other => return Err(Error::Corrupt(format!("unknown value tag {other}"))),
        }
        if (is_c0 || is_c1 || is_pk) && tag != 1 {
            return Ok(None);
        }
    }
    d.finish()?;
    if !got_pk {
        return Ok(None);
    }
    Ok(Some((k0, k1, pk)))
}

enum HotFlushInput {
    Decoded(Vec<(RecordId, Vec<Value>)>),
    Raw(Vec<RawHotRow>),
}

enum HotFlushRemainder {
    Decoded(Vec<(RecordId, Vec<Value>)>),
    Raw(Vec<RawHotRow>),
}

#[allow(clippy::too_many_arguments)]
fn flush_full_hot_window_on_view(
    view: &mut View<'_>,
    catalog: &mut opendb_catalog::Catalog,
    committed_page_count: u64,
    name: &str,
    pk: &opendb_catalog::PrimaryKey,
    cluster_cols: &[usize],
    pre_scanned_rows: Option<Vec<(RecordId, Vec<Value>)>>,
    non_unique_indexes: &[IndexDef],
    unique_indexes: &[IndexDef],
    compact_rightmost_btree: bool,
    keep_partial_tail: bool,
) -> Result<bool> {
    let cur_table = catalog.table(name)?.clone();
    let types: Vec<_> = cur_table
        .schema
        .columns
        .iter()
        .map(|c| c.data_type)
        .collect();
    let nullable: Vec<_> = cur_table
        .schema
        .columns
        .iter()
        .map(|c| c.nullable)
        .collect();
    let can_raw = pre_scanned_rows.is_none()
        && cluster_cols.len() <= 2
        && cluster_cols
            .iter()
            .all(|&c| types.get(c).copied() == Some(crate::DataType::Integer));
    let cap = cur_table
        .analytics
        .map_or(0, |m| (m.hot_rows as usize).min(FLUSH_BATCH_ROWS));
    let mut input = if let Some(rows) = pre_scanned_rows {
        HotFlushInput::Decoded(rows)
    } else if can_raw {
        let mut cursor = cur_table.heap().cursor();
        let mut raw_rows = Vec::with_capacity(cap);
        let mut need_fallback = false;
        let mut total_seen = 0usize;
        loop {
            let n = cursor.visit_batch(view, 2048, |id, bytes| {
                total_seen += 1;
                if total_seen <= FLUSH_BATCH_ROWS && !need_fallback {
                    match extract_row1_int_keys(bytes, types.len(), cluster_cols, pk.column)? {
                        Some((k0, k1, pk_val)) => raw_rows.push(RawHotRow {
                            id,
                            raw: bytes.to_vec(),
                            k0,
                            k1,
                            pk: pk_val,
                        }),
                        None => need_fallback = true,
                    }
                }
                Ok(())
            })?;
            if n == 0 {
                break;
            }
            if total_seen > FLUSH_BATCH_ROWS {
                return Ok(false);
            }
            if need_fallback {
                break;
            }
        }
        if need_fallback {
            drop(raw_rows);
            let mut cursor = cur_table.heap().cursor();
            let mut rows = Vec::with_capacity(cap);
            loop {
                let n = cursor.visit_batch(view, 2048, |id, bytes| {
                    rows.push((id, crate::decode_table_row(&cur_table, bytes)?));
                    Ok(())
                })?;
                if n == 0 {
                    break;
                }
                if rows.len() > FLUSH_BATCH_ROWS {
                    return Ok(false);
                }
            }
            if !hot_rows_sorted(&rows, cluster_cols, pk.column) {
                rows.sort_by(|(_, a), (_, b)| compare_row_order(a, b, cluster_cols, pk.column));
            }
            HotFlushInput::Decoded(rows)
        } else {
            let sorted = raw_rows
                .windows(2)
                .all(|w| (w[0].k0, w[0].k1, w[0].pk) <= (w[1].k0, w[1].k1, w[1].pk));
            if !sorted {
                raw_rows.sort_by_key(|r| (r.k0, r.k1, r.pk));
            }
            HotFlushInput::Raw(raw_rows)
        }
    } else {
        let mut cursor = cur_table.heap().cursor();
        let mut rows = Vec::with_capacity(cap);
        loop {
            let n = cursor.visit_batch(view, 2048, |id, bytes| {
                rows.push((id, crate::decode_table_row(&cur_table, bytes)?));
                Ok(())
            })?;
            if n == 0 {
                break;
            }
            if rows.len() > FLUSH_BATCH_ROWS {
                return Ok(false);
            }
        }
        if !hot_rows_sorted(&rows, cluster_cols, pk.column) {
            rows.sort_by(|(_, a), (_, b)| compare_row_order(a, b, cluster_cols, pk.column));
        }
        HotFlushInput::Decoded(rows)
    };

    let input_len = match &input {
        HotFlushInput::Decoded(rows) => rows.len(),
        HotFlushInput::Raw(rows) => rows.len(),
    };
    if input_len == 0 {
        return Ok(false);
    }
    let remainder = if keep_partial_tail
        && non_unique_indexes.is_empty()
        && input_len > MAX_ANALYTICS_SEGMENT_ROWS
        && input_len - MAX_ANALYTICS_SEGMENT_ROWS < AUTO_TIER_HOT_ROWS as usize
    {
        match &mut input {
            HotFlushInput::Decoded(rows) => {
                HotFlushRemainder::Decoded(rows.split_off(MAX_ANALYTICS_SEGMENT_ROWS))
            }
            HotFlushInput::Raw(rows) => {
                HotFlushRemainder::Raw(rows.split_off(MAX_ANALYTICS_SEGMENT_ROWS))
            }
        }
    } else {
        HotFlushRemainder::Decoded(Vec::new())
    };
    let (flushed_count_usize, tail_len) = match (&input, &remainder) {
        (HotFlushInput::Decoded(rows), HotFlushRemainder::Decoded(rem)) => (rows.len(), rem.len()),
        (HotFlushInput::Raw(rows), HotFlushRemainder::Raw(rem)) => (rows.len(), rem.len()),
        (HotFlushInput::Raw(rows), HotFlushRemainder::Decoded(rem)) => (rows.len(), rem.len()),
        (HotFlushInput::Decoded(rows), HotFlushRemainder::Raw(rem)) => (rows.len(), rem.len()),
    };
    let total_flushed = flushed_count_usize as u64;
    let total_tail = tail_len as u64;
    let mut meta = cur_table.analytics.unwrap_or(AnalyticsTierMeta {
        manifest_root: 0,
        next_segment_id: 1,
        cold_live_rows: 0,
        hot_rows: 0,
    });

    let old_heap_pages = cur_table.heap().collect_pages(view)?;
    let mut old_index_pages = Vec::new();
    let mut reset_indexes = Vec::new();
    for ix in non_unique_indexes {
        match &ix.storage {
            IndexStorage::Compact { anchor } => {
                old_index_pages.extend(opendb_index::ByteBTree { anchor: *anchor }.reset(view)?);
            }
            IndexStorage::Legacy {
                buckets,
                prefixes,
                entries,
            } => {
                collect_index_pages(view, ix, &mut old_index_pages)?;
                let new_buckets_heap = opendb_row::Heap::create(view, buckets.id)?.root;
                let new_buckets_pk = BTree::create(view)?.anchor;
                let new_prefixes_heap = opendb_row::Heap::create(view, prefixes.id)?.root;
                let new_entries_heap = opendb_row::Heap::create(view, entries.id)?.root;
                reset_indexes.push((
                    buckets.id,
                    prefixes.id,
                    entries.id,
                    new_buckets_heap,
                    new_buckets_pk,
                    new_prefixes_heap,
                    new_entries_heap,
                ));
            }
        }
    }
    if !old_heap_pages.is_empty() {
        prune_freed_pending_pages(view.changes, &old_heap_pages, committed_page_count);
        view.free_pages(&old_heap_pages)?;
    }

    let mut compact_unique_source: Vec<(RecordId, Vec<Value>)> = Vec::new();
    if unique_indexes
        .iter()
        .any(|ix| matches!(ix.storage, IndexStorage::Compact { .. }))
    {
        match &input {
            HotFlushInput::Decoded(rows) => {
                compact_unique_source.extend(rows.iter().cloned());
            }
            HotFlushInput::Raw(rows) => {
                for r in rows {
                    compact_unique_source
                        .push((r.id, crate::decode_table_row(&cur_table, &r.raw)?));
                }
            }
        }
        match &remainder {
            HotFlushRemainder::Decoded(rows) => {
                compact_unique_source.extend(rows.iter().cloned());
            }
            HotFlushRemainder::Raw(rows) => {
                for r in rows {
                    compact_unique_source
                        .push((r.id, crate::decode_table_row(&cur_table, &r.raw)?));
                }
            }
        }
    }

    let mut pk_updates = Vec::with_capacity((total_flushed + total_tail) as usize);
    let mut unique_updates: HashMap<(String, RecordId), RecordId> = HashMap::new();
    let new_segs = match input {
        HotFlushInput::Decoded(drained) => create_analytics_segments(
            view,
            cur_table.id,
            pk.column,
            &types,
            drained,
            &mut meta,
            &mut pk_updates,
            if unique_indexes.is_empty() {
                None
            } else {
                Some(&mut unique_updates)
            },
        )?,
        HotFlushInput::Raw(raw_rows) => create_analytics_segments_raw(
            view,
            cur_table.id,
            &types,
            &nullable,
            raw_rows,
            &mut meta,
            &mut pk_updates,
            if unique_indexes.is_empty() {
                None
            } else {
                Some(&mut unique_updates)
            },
        )?,
    };

    let new_heap_root = opendb_row::Heap::create(view, cur_table.id)?.root;
    let append_hint = match remainder {
        HotFlushRemainder::Decoded(rem) => {
            if !rem.is_empty() {
                let mut encoded_tail = Vec::with_capacity(rem.len());
                for (_, values) in &rem {
                    encoded_tail.push(crate::encode_record(values)?);
                }
                let new_hot_ids = opendb_row::Heap {
                    root: new_heap_root,
                    table_id: cur_table.id,
                }
                .insert_batch_with_hint(
                    view,
                    &encoded_tail,
                    Some(new_heap_root),
                )?;
                let hint = new_hot_ids.last().map_or(new_heap_root, |rid| rid.page);
                for ((old_id, values), new_hot_id) in rem.into_iter().zip(new_hot_ids) {
                    let key = integer_key(&values, pk.column)?;
                    pk_updates.push((key, new_hot_id));
                    if !unique_indexes.is_empty() {
                        unique_updates.insert((String::new(), old_id), new_hot_id);
                    }
                }
                hint
            } else {
                new_heap_root
            }
        }
        HotFlushRemainder::Raw(rem) => {
            if !rem.is_empty() {
                let encoded_tail: Vec<Vec<u8>> = rem.iter().map(|r| r.raw.clone()).collect();
                let new_hot_ids = opendb_row::Heap {
                    root: new_heap_root,
                    table_id: cur_table.id,
                }
                .insert_batch_with_hint(
                    view,
                    &encoded_tail,
                    Some(new_heap_root),
                )?;
                drop(encoded_tail);
                let hint = new_hot_ids.last().map_or(new_heap_root, |rid| rid.page);
                for (r, new_hot_id) in rem.into_iter().zip(new_hot_ids) {
                    pk_updates.push((r.pk, new_hot_id));
                    if !unique_indexes.is_empty() {
                        unique_updates.insert((String::new(), r.id), new_hot_id);
                    }
                }
                hint
            } else {
                new_heap_root
            }
        }
    };

    if !unique_indexes.is_empty() {
        update_unique_targets(
            view,
            unique_indexes,
            &unique_updates,
            &compact_unique_source,
        )?;
    }

    (BTree { anchor: pk.anchor }).update_matching_batch(view, &pk_updates)?;

    for (b_id, p_id, e_id, b_heap, b_pk, p_heap, e_heap) in reset_indexes {
        catalog.reset_table_storage(view, b_id, b_heap, Some(b_pk))?;
        catalog.reset_table_storage(view, p_id, p_heap, None)?;
        catalog.reset_table_storage(view, e_id, e_heap, None)?;
        view.changes.heap_hints.remove(&b_id);
        view.changes.reclaim_hints.remove(&b_id);
        view.changes.heap_hints.remove(&p_id);
        view.changes.reclaim_hints.remove(&p_id);
        view.changes.heap_hints.remove(&e_id);
        view.changes.reclaim_hints.remove(&e_id);
    }

    let new_root =
        AnalyticsManifest::append_segments_tail(view, meta.manifest_root, cur_table.id, new_segs)?;

    if !old_index_pages.is_empty() {
        prune_freed_pending_pages(view.changes, &old_index_pages, committed_page_count);
        view.free_pages(&old_index_pages)?;
    }

    if compact_rightmost_btree {
        loop {
            let freed = (BTree { anchor: pk.anchor }).compact_rightmost_cold_leaves(view)?;
            if freed.is_empty() {
                break;
            }
            prune_freed_pending_pages(view.changes, &freed, committed_page_count);
            view.free_pages(&freed)?;
        }
    }

    meta.manifest_root = new_root;
    meta.cold_live_rows += total_flushed;
    meta.hot_rows = total_tail;
    view.changes.heap_hints.insert(cur_table.id, append_hint);
    view.changes.reclaim_hints.remove(&cur_table.id);
    catalog.update_analytics(
        view,
        cur_table.id,
        Some(new_heap_root),
        Some(append_hint),
        meta,
        1,
    )?;
    view.flush_freelist(catalog)?;
    Ok(true)
}

fn approx_row_bytes(row: &[Value]) -> usize {
    row.iter()
        .map(|v| match v {
            Value::Null => 0,
            Value::Integer(_) | Value::Float(_) => 8,
            Value::Boolean(_) => 1,
            Value::Text(s) => s.len(),
            Value::Blob(b) => b.len(),
        })
        .sum()
}

pub(crate) const SEG_BYTE_SOFT_CAP: usize = 12 * 1024 * 1024;

type PreparedSegmentMeta = (
    Vec<RecordId>,
    Vec<i64>,
    usize,
    Vec<opendb_column::IntZoneMap>,
    Vec<opendb_column::TextZoneMap>,
);

fn finalize_analytics_segments(
    view: &mut View<'_>,
    table_id: u64,
    batches: Vec<ColumnBatch>,
    slices_meta: Vec<PreparedSegmentMeta>,
    meta: &mut AnalyticsTierMeta,
    pk_updates: &mut Vec<(i64, RecordId)>,
    mut unique_updates: Option<&mut HashMap<(String, RecordId), RecordId>>,
) -> Result<Vec<AnalyticsSegmentRef>> {
    let segments = ColumnSegment::create_analytics_batch(view, table_id, &batches)?;
    drop(batches);
    let mut new_segs = Vec::with_capacity(segments.len());
    for (segment, (slice_ids, pk_keys, row_len, zone_maps, text_zone_maps)) in
        segments.into_iter().zip(slices_meta)
    {
        let segment_id = meta.next_segment_id;
        meta.next_segment_id += 1;
        for (row_idx, (old_id, key)) in slice_ids.into_iter().zip(pk_keys).enumerate() {
            let new_id = cold_record_id(segment_id, row_idx);
            pk_updates.push((key, new_id));
            if let Some(map) = unique_updates.as_deref_mut() {
                map.insert((String::new(), old_id), new_id);
            }
        }
        new_segs.push(AnalyticsSegmentRef {
            segment_id,
            segment,
            rows: row_len as u32,
            live_rows: row_len as u32,
            del_page: 0,
            zone_maps,
            text_zone_maps,
            has_text_zone_maps: true,
        });
    }
    Ok(new_segs)
}

#[allow(clippy::too_many_arguments)]
fn create_analytics_segments_raw(
    view: &mut View<'_>,
    table_id: u64,
    types: &[crate::DataType],
    nullable: &[bool],
    rows: Vec<RawHotRow>,
    meta: &mut AnalyticsTierMeta,
    pk_updates: &mut Vec<(i64, RecordId)>,
    unique_updates: Option<&mut HashMap<(String, RecordId), RecordId>>,
) -> Result<Vec<AnalyticsSegmentRef>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let seg_count = rows.len().div_ceil(MAX_ANALYTICS_SEGMENT_ROWS);
    let mut batches = Vec::with_capacity(seg_count);
    let mut slices_meta: Vec<PreparedSegmentMeta> = Vec::with_capacity(seg_count);
    let cap = rows.len().min(MAX_ANALYTICS_SEGMENT_ROWS);
    let mut builder = opendb_column::RowBatchBuilder::new_analytics(types, nullable, cap)?;
    let mut slice_ids = Vec::with_capacity(cap);
    let mut pk_keys = Vec::with_capacity(cap);
    let remaining = rows.len();
    for (idx, row) in rows.into_iter().enumerate() {
        if !builder.is_empty()
            && (builder.len() >= MAX_ANALYTICS_SEGMENT_ROWS
                || builder.expanded_bytes() + row.raw.len() > SEG_BYTE_SOFT_CAP)
        {
            let row_len = builder.len();
            let batch = builder.finish()?;
            let zone_maps = compute_zone_maps(&batch)?;
            let text_zone_maps = compute_text_zone_maps(&batch)?;
            batches.push(batch);
            slices_meta.push((slice_ids, pk_keys, row_len, zone_maps, text_zone_maps));
            let next_cap = (remaining - idx).min(MAX_ANALYTICS_SEGMENT_ROWS);
            builder = opendb_column::RowBatchBuilder::new_analytics(types, nullable, next_cap)?;
            slice_ids = Vec::with_capacity(next_cap);
            pk_keys = Vec::with_capacity(next_cap);
        }
        builder.push_record(&row.raw)?;
        slice_ids.push(row.id);
        pk_keys.push(row.pk);
    }
    if !builder.is_empty() {
        let row_len = builder.len();
        let batch = builder.finish()?;
        let zone_maps = compute_zone_maps(&batch)?;
        let text_zone_maps = compute_text_zone_maps(&batch)?;
        batches.push(batch);
        slices_meta.push((slice_ids, pk_keys, row_len, zone_maps, text_zone_maps));
    }
    finalize_analytics_segments(
        view,
        table_id,
        batches,
        slices_meta,
        meta,
        pk_updates,
        unique_updates,
    )
}

#[allow(clippy::too_many_arguments)]
fn create_analytics_segments(
    view: &mut View<'_>,
    table_id: u64,
    pk_col: usize,
    types: &[crate::DataType],
    rows: Vec<(RecordId, Vec<Value>)>,
    meta: &mut AnalyticsTierMeta,
    pk_updates: &mut Vec<(i64, RecordId)>,
    unique_updates: Option<&mut HashMap<(String, RecordId), RecordId>>,
) -> Result<Vec<AnalyticsSegmentRef>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let seg_count = rows.len().div_ceil(MAX_ANALYTICS_SEGMENT_ROWS);
    let mut batches = Vec::with_capacity(seg_count);
    let mut slices_meta: Vec<PreparedSegmentMeta> = Vec::with_capacity(seg_count);
    let mut iter = rows.into_iter().peekable();
    while iter.peek().is_some() {
        let mut slice_ids = Vec::with_capacity(MAX_ANALYTICS_SEGMENT_ROWS);
        let mut row_values = Vec::with_capacity(MAX_ANALYTICS_SEGMENT_ROWS);
        let mut est_bytes = 0usize;
        while row_values.len() < MAX_ANALYTICS_SEGMENT_ROWS {
            let Some((_, next_vals)) = iter.peek() else {
                break;
            };
            let row_bytes = approx_row_bytes(next_vals);
            if !row_values.is_empty() && est_bytes + row_bytes > SEG_BYTE_SOFT_CAP {
                break;
            }
            let (id, values) = iter.next().expect("peeked row");
            est_bytes += row_bytes;
            slice_ids.push(id);
            row_values.push(values);
        }
        let row_len = row_values.len();
        let mut pk_keys = Vec::with_capacity(row_len);
        for values in &row_values {
            pk_keys.push(integer_key(values, pk_col)?);
        }
        let batch = ColumnBatch::from_rows_analytics(types, &row_values)?;
        drop(row_values);
        let zone_maps = compute_zone_maps(&batch)?;
        let text_zone_maps = compute_text_zone_maps(&batch)?;
        batches.push(batch);
        slices_meta.push((slice_ids, pk_keys, row_len, zone_maps, text_zone_maps));
    }
    finalize_analytics_segments(
        view,
        table_id,
        batches,
        slices_meta,
        meta,
        pk_updates,
        unique_updates,
    )
}

pub(crate) fn get_cold_row(
    view: &mut View<'_>,
    table: &Table,
    manifest: &AnalyticsManifest,
    id: RecordId,
) -> Result<Option<Vec<Value>>> {
    get_cold_row_projected(view, table, manifest, id, None)
}

pub(crate) fn get_cold_row_projected(
    view: &mut View<'_>,
    table: &Table,
    manifest: &AnalyticsManifest,
    id: RecordId,
    retained: Option<&[bool]>,
) -> Result<Option<Vec<Value>>> {
    let (segment_id, row_idx) = decode_cold_record(id);
    let Some(seg) = manifest.find_segment(segment_id) else {
        return Ok(None);
    };
    if row_idx >= seg.rows as usize {
        return Err(Error::Corrupt(
            "cold record row out of segment bounds".into(),
        ));
    }
    if seg.del_page != 0 {
        let bits = view.load_deletion_bits(table, segment_id, seg.del_page)?;
        if bits.get(row_idx / 8).copied().unwrap_or(0) & (1 << (row_idx % 8)) != 0 {
            return Ok(None);
        }
    }
    if let Some(res) =
        view.with_covered_analytics(table.id, segment_id, retained.unwrap_or(&[]), |batch| {
            batch.row(row_idx)
        })
    {
        return Ok(Some(res?));
    }
    if view.has_cached_analytics_entry(table.id, segment_id)
        || view.record_cold_point_lookup(table.id, segment_id)
    {
        let batch = view.load_analytics_column(table.id, segment_id, seg.segment, retained)?;
        return Ok(Some(batch.row(row_idx)?));
    }
    let mut scratch = view.columns.take_point_scratch();
    let res =
        seg.segment
            .load_single_row_analytics_with_scratch(view, row_idx, retained, &mut scratch);
    view.columns.put_point_scratch(scratch);
    Ok(Some(res?))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn get_cold_row_projected_point_into(
    view: &mut View<'_>,
    table_id: u64,
    table_revision: u64,
    index: &opendb_column::PointSegmentIndex,
    pk_col: usize,
    col_count: usize,
    id: RecordId,
    proj_cols: &[usize],
    out_values: &mut [Value],
) -> Result<Option<Value>> {
    let (segment_id, row_idx) = decode_cold_record(id);
    let Some(seg) = index.find_segment(segment_id) else {
        return Ok(None);
    };
    if row_idx >= seg.rows as usize {
        return Err(Error::Corrupt(
            "cold record row out of segment bounds".into(),
        ));
    }
    if seg.del_page != 0 {
        let bits =
            view.load_deletion_bits_by_id(table_id, table_revision, segment_id, seg.del_page)?;
        if bits.get(row_idx / 8).copied().unwrap_or(0) & (1 << (row_idx % 8)) != 0 {
            return Ok(None);
        }
    }
    let mut need_stack = [false; 64];
    let mut need_heap;
    let need: &mut [bool] = if col_count <= need_stack.len() {
        &mut need_stack[..col_count]
    } else {
        need_heap = vec![false; col_count];
        &mut need_heap
    };
    need[pk_col] = true;
    for &idx in proj_cols {
        need[idx] = true;
    }
    if let Some(res) = view.with_covered_analytics(table_id, segment_id, need, |batch| {
        let batch_cols = batch.columns();
        let pk_val = batch_cols[pk_col].value(row_idx)?;
        for (slot, &idx) in out_values.iter_mut().zip(proj_cols) {
            *slot = batch_cols[idx].value(row_idx)?;
        }
        Ok(pk_val)
    }) {
        return Ok(Some(res?));
    }
    if view.has_cached_analytics_entry(table_id, segment_id)
        || view.record_cold_point_lookup(table_id, segment_id)
    {
        let batch = view.load_analytics_column(table_id, segment_id, seg.segment, Some(need))?;
        let batch_cols = batch.columns();
        let pk_val = batch_cols[pk_col].value(row_idx)?;
        for (slot, &idx) in out_values.iter_mut().zip(proj_cols) {
            *slot = batch_cols[idx].value(row_idx)?;
        }
        return Ok(Some(pk_val));
    }
    let mut scratch = view.columns.take_point_scratch();
    let res = seg
        .segment
        .load_single_row_analytics_projected_with_scratch(
            view,
            row_idx,
            pk_col,
            col_count,
            proj_cols,
            out_values,
            &mut scratch,
        );
    view.columns.put_point_scratch(scratch);
    Ok(Some(res?))
}

pub(crate) fn segment_matches_predicate(
    seg: &AnalyticsSegmentRef,
    predicate: Option<&Predicate>,
) -> bool {
    predicate.is_none_or(|p| zone_maps_match_all(&seg.zone_maps, &seg.text_zone_maps, p))
}

fn compare_row_order(
    a: &[Value],
    b: &[Value],
    cluster_cols: &[usize],
    pk_col: usize,
) -> std::cmp::Ordering {
    for &col in cluster_cols {
        let ord = compare_cluster_value(&a[col], &b[col]);
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    compare_cluster_value(&a[pk_col], &b[pk_col])
}

fn hot_rows_sorted(rows: &[(RecordId, Vec<Value>)], cluster_cols: &[usize], pk_col: usize) -> bool {
    rows.windows(2).all(|w| {
        compare_row_order(&w[0].1, &w[1].1, cluster_cols, pk_col) != std::cmp::Ordering::Greater
    })
}

fn compare_cluster_value(a: &Value, b: &Value) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        (Value::Integer(x), Value::Integer(y)) => x.cmp(y),
        (Value::Boolean(x), Value::Boolean(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => x.total_cmp(y),
        (Value::Text(x), Value::Text(y)) => x.cmp(y),
        (Value::Blob(x), Value::Blob(y)) => x.cmp(y),
        _ => Ordering::Equal,
    }
}

fn plan_index_removal(
    index: &IndexDef,
    view: &mut impl PageStore,
    target: RecordId,
    values: &[Value],
) -> Result<Option<(PageId, i64, RecordId)>> {
    let IndexStorage::Legacy {
        buckets,
        prefixes,
        entries,
    } = &index.storage
    else {
        return Ok(None);
    };
    let (prefix, key, full) = index.split(values)?;
    let Some((_, row)) = lookup_legacy_prefix(view, buckets, prefixes, &prefix)? else {
        return Err(Error::Corrupt("missing index prefix".into()));
    };
    let Value::Integer(root) = row[1] else {
        return Err(Error::Corrupt("index tree type".into()));
    };
    if root < 2 {
        return Ok(None);
    }
    let tree = BTree {
        anchor: root as u64,
    };
    let Some(entry) = tree.get(view, key)? else {
        return Err(Error::Corrupt("index entry missing for live row".into()));
    };
    let bytes = entries
        .heap()
        .get(view, entry)?
        .ok_or_else(|| Error::Corrupt("index entry missing".into()))?;
    let erow = crate::decode_table_row(entries, &bytes)?;
    if !matches!(&erow[0], Value::Blob(k) if *k == full) {
        return Err(Error::Corrupt("index removal key mismatch".into()));
    }
    if crate::relational::index::unptr(&erow[1])? == Some(target)
        && crate::relational::index::unptr(&erow[2])?.is_none()
    {
        Ok(Some((root as u64, key, entry)))
    } else {
        Ok(None)
    }
}

fn collect_index_pages(
    view: &mut impl PageStore,
    ix: &IndexDef,
    out: &mut Vec<PageId>,
) -> Result<()> {
    match &ix.storage {
        IndexStorage::Compact { anchor } => {
            out.extend(opendb_index::ByteBTree { anchor: *anchor }.collect_pages(view)?);
            Ok(())
        }
        IndexStorage::Legacy {
            buckets,
            prefixes,
            entries,
        } => {
            let mut cursor = prefixes.heap().cursor();
            loop {
                let batch = cursor.next_batch(view, 512)?;
                if batch.is_empty() {
                    break;
                }
                for (_, bytes) in batch {
                    let row = crate::decode_table_row(prefixes, &bytes)?;
                    if let Value::Integer(root) = row[1]
                        && root >= 2
                    {
                        let tree = BTree {
                            anchor: root as u64,
                        };
                        out.extend(tree.collect_pages(view)?);
                    }
                }
            }
            out.extend(buckets.heap().collect_pages(view)?);
            if let Some(bpk) = &buckets.primary_key {
                out.extend((BTree { anchor: bpk.anchor }).collect_pages(view)?);
            }
            out.extend(prefixes.heap().collect_pages(view)?);
            out.extend(entries.heap().collect_pages(view)?);
            Ok(())
        }
    }
}

fn update_unique_targets(
    view: &mut View<'_>,
    unique_indexes: &[IndexDef],
    mapping: &HashMap<(String, RecordId), RecordId>,
    moved_source: &[(RecordId, Vec<Value>)],
) -> Result<()> {
    for ix in unique_indexes {
        update_unique_entry_targets(view, ix, mapping, moved_source)?;
    }
    Ok(())
}

fn update_unique_entry_targets(
    view: &mut View<'_>,
    ix: &IndexDef,
    mapping: &HashMap<(String, RecordId), RecordId>,
    moved_source: &[(RecordId, Vec<Value>)],
) -> Result<()> {
    match &ix.storage {
        IndexStorage::Compact { anchor } => {
            if moved_source.is_empty() {
                return Ok(());
            }
            let mut candidates: Vec<((Vec<u8>, RecordId), RecordId)> =
                Vec::with_capacity(moved_source.len());
            for (old_id, values) in moved_source {
                if let Some(&new_id) = mapping.get(&(String::new(), *old_id)) {
                    let selected = selected_values(&ix.columns, values);
                    let (encoded_key, _) = encode_compact_key(ix.ordered, &selected)?;
                    candidates.push(((encoded_key, *old_id), new_id));
                }
            }
            if candidates.is_empty() {
                return Ok(());
            }
            candidates.sort_unstable_by(|a, b| {
                a.0.0.cmp(&b.0.0).then_with(|| {
                    a.0.1
                        .page
                        .cmp(&b.0.1.page)
                        .then_with(|| a.0.1.slot.cmp(&b.0.1.slot))
                        .then_with(|| a.0.1.generation.cmp(&b.0.1.generation))
                })
            });
            let mut to_remove: Vec<(Vec<u8>, RecordId)> =
                candidates.iter().map(|(kr, _)| kr.clone()).collect();
            let tree = opendb_index::ByteBTree { anchor: *anchor };
            let present = tree.remove_batch_present(view, &mut to_remove)?;
            let mut to_insert = Vec::with_capacity(present.len());
            let mut c_idx = 0usize;
            for (k, old_id) in present {
                while c_idx < candidates.len()
                    && (
                        candidates[c_idx].0.0.as_slice(),
                        candidates[c_idx].0.1.page,
                        candidates[c_idx].0.1.slot,
                        candidates[c_idx].0.1.generation,
                    ) != (k.as_slice(), old_id.page, old_id.slot, old_id.generation)
                {
                    c_idx += 1;
                }
                if c_idx < candidates.len() {
                    to_insert.push((k, candidates[c_idx].1));
                    c_idx += 1;
                }
            }
            tree.insert_batch(view, &mut to_insert)?;
            Ok(())
        }
        IndexStorage::Legacy { entries, .. } => {
            let mut cursor = entries.heap().cursor();
            let mut updates = Vec::new();
            loop {
                let batch = cursor.next_batch(view, 512)?;
                if batch.is_empty() {
                    break;
                }
                for (entry_id, bytes) in batch {
                    let mut row = crate::decode_table_row(entries, &bytes)?;
                    if let Some(old_target) = crate::relational::index::unptr(&row[1])?
                        && let Some(&new_target) = mapping.get(&(String::new(), old_target))
                    {
                        row[1] = crate::relational::index::ptr(Some(new_target));
                        updates.push((entry_id, crate::encode_record(&row)?));
                    }
                }
            }
            for (entry_id, bytes) in updates {
                let freed = entries
                    .heap()
                    .update_returning_freed(view, entry_id, &bytes)?;
                if !freed.is_empty() {
                    view.free_pages(&freed)?;
                }
            }
            Ok(())
        }
    }
}

/// Apply deletions on cold segments, updating deletion vectors, dropping empty
/// segments, freeing reclaimed pages, removing primary keys, and updating catalog.
pub(crate) fn delete_cold_matches(
    db: &mut Database,
    name: &str,
    per_segment_rows: BTreeMap<u64, Vec<(usize, i64)>>,
    unique_indexes: &[IndexDef],
) -> Result<u64> {
    if per_segment_rows.is_empty() {
        return Ok(0);
    }
    let table = db.active_catalog().table(name)?.clone();
    let pk = table
        .primary_key
        .as_ref()
        .ok_or_else(|| Error::Invalid("analytics delete requires primary key".into()))?
        .clone();
    let mut manifest = (*db.load_analytics_manifest(&table)?).clone();
    let mut total_deleted = 0u64;

    // If unique indexes exist, fetch old values for unique index cleanup before deleting.
    let mut unique_removals = Vec::new();
    if !unique_indexes.is_empty() {
        let mut needed_cols = vec![false; table.schema.columns.len()];
        for ix in unique_indexes {
            for &c in &ix.columns {
                needed_cols[c] = true;
            }
        }
        db.read(|view| {
            for (&seg_id, rows) in &per_segment_rows {
                let seg = manifest
                    .find_segment(seg_id)
                    .ok_or_else(|| Error::Corrupt("missing cold segment".into()))?;
                let batch = seg.segment.load_projected(view, &needed_cols)?;
                for &(row_idx, _) in rows {
                    unique_removals.push((cold_record_id(seg_id, row_idx), batch.row(row_idx)?));
                }
            }
            Ok(())
        })?;
    }
    if !unique_removals.is_empty() {
        let mut engine = Engine::new(db, &[], QueryOptions::default(), CancellationToken::new());
        for ix in unique_indexes {
            for (rid, values) in &unique_removals {
                engine.index_remove(ix, *rid, values)?;
            }
        }
    }

    let mut created_sparse = false;
    db.mutate(|view, catalog| {
        let cur_table = catalog.table(name)?.clone();
        let mut meta = cur_table
            .analytics
            .ok_or_else(|| Error::Corrupt("missing analytics tier metadata".into()))?;
        let mut pk_removals = Vec::new();
        let mut to_free = Vec::new();
        let mut dropped_segments = HashSet::new();

        for (&seg_id, rows) in &per_segment_rows {
            let (seg_ref, leaf_dirty) = manifest
                .find_segment_mut(seg_id)
                .ok_or_else(|| Error::Corrupt("missing cold segment for delete".into()))?;
            let mut bitmap = if seg_ref.del_page != 0 {
                DeletionBitmap::decode(&view.read_page(seg_ref.del_page)?, cur_table.id, seg_id)?
            } else {
                DeletionBitmap::new(cur_table.id, seg_id, seg_ref.rows)?
            };
            let mut newly_deleted = 0u32;
            for &(row_idx, pk_key) in rows {
                if bitmap.mark_deleted(row_idx)? {
                    newly_deleted += 1;
                    pk_removals.push((pk_key, cold_record_id(seg_id, row_idx)));
                }
            }
            if newly_deleted == 0 {
                continue;
            }
            total_deleted += u64::from(newly_deleted);
            let remaining = bitmap.live_count();
            if remaining == 0 {
                to_free.extend(seg_ref.segment.collect_pages(view)?);
                if seg_ref.del_page != 0 {
                    to_free.push(seg_ref.del_page);
                }
                dropped_segments.insert(seg_id);
                *leaf_dirty = true;
            } else {
                if seg_ref.del_page == 0 {
                    seg_ref.del_page = view.allocate_page()?;
                }
                view.write_owned_page(bitmap.encode(seg_ref.del_page)?)?;
                seg_ref.live_rows = remaining;
                if is_sparse_segment(seg_ref) {
                    created_sparse = true;
                }
                *leaf_dirty = true;
            }
        }

        if !dropped_segments.is_empty() {
            for &seg_id in &dropped_segments {
                view.columns
                    .evict_identity((cur_table.id, seg_id | COLD_RECORD_FLAG));
            }
            for leaf in &mut manifest.leaves {
                let before = leaf.segments.len();
                leaf.segments
                    .retain(|s| !dropped_segments.contains(&s.segment_id));
                if leaf.segments.len() != before {
                    leaf.dirty = true;
                }
            }
        }

        if !pk_removals.is_empty() {
            (BTree { anchor: pk.anchor }).remove_matching_batch(view, &pk_removals)?;
        }

        let (new_root, obsolete_manifest) = manifest.save(view)?;
        to_free.extend(obsolete_manifest);
        view.free_pages(&to_free)?;

        meta.manifest_root = new_root;
        meta.cold_live_rows = meta
            .cold_live_rows
            .checked_sub(total_deleted)
            .ok_or_else(|| Error::Corrupt("cold live row underflow".into()))?;
        catalog.update_analytics(
            view,
            cur_table.id,
            None,
            cur_table.append_hint,
            meta,
            total_deleted,
        )?;
        Ok(())
    })?;
    if total_deleted > 0 {
        *db.pk_deleted_rows.entry(name.to_string()).or_default() += total_deleted;
    }
    if created_sparse || total_deleted > 0 {
        db.tables_needing_vacuum.insert(name.to_string());
    }
    db.invalidate_metadata_caches();
    Ok(total_deleted)
}

type ColdDeleteScanResult = (
    BTreeMap<u64, Vec<(usize, i64)>>,
    Vec<(RecordId, Vec<Value>)>,
);

/// Evaluate cold segment matches for a delete statement with optional predicate & selection.
pub(crate) fn scan_cold_delete_targets(
    db: &mut Database,
    name: &str,
    exact_predicate: bool,
    predicate: Option<&Predicate>,
    retained: &[bool],
) -> Result<ColdDeleteScanResult> {
    let table = db.active_catalog().table(name)?.clone();
    let pk = table
        .primary_key
        .as_ref()
        .ok_or_else(|| Error::Invalid("analytics delete requires primary key".into()))?
        .clone();
    let manifest = db.load_analytics_manifest(&table)?;
    let mut need = retained.to_vec();
    if let Some(flag) = need.get_mut(pk.column) {
        *flag = true;
    }
    let need_count = need.iter().filter(|&&b| b).count();
    let late_pred_mask = predicate.and_then(|p| {
        let mut pred_mask = vec![false; table.schema.columns.len()];
        p.mark_columns(&mut pred_mask);
        let pred_cols = pred_mask.iter().filter(|&&b| b).count();
        (pred_cols > 0 && pred_cols < need_count).then_some(pred_mask)
    });

    let mut per_seg: BTreeMap<u64, Vec<(usize, i64)>> = BTreeMap::new();
    let mut fallback_rows = Vec::new();
    for leaf in &manifest.leaves {
        for seg in &leaf.segments {
            if !segment_matches_predicate(seg, predicate) {
                continue;
            }
            let (batch, selected) = if let Some(pred_mask) = late_pred_mask.as_deref() {
                db.read(|view| {
                    let bits = if seg.del_page != 0 {
                        Some(view.load_deletion_bits(&table, seg.segment_id, seg.del_page)?)
                    } else {
                        None
                    };
                    match view.load_analytics_column_stage1(
                        table.id,
                        seg.segment_id,
                        seg.segment,
                        pred_mask,
                        Some(&need),
                    )? {
                        crate::transaction::AnalyticsStage1::Covered(batch) => {
                            let selected = opendb_executor::filter_excluding(
                                &batch,
                                predicate,
                                bits.as_deref(),
                            )?;
                            Ok((batch, selected))
                        }
                        crate::transaction::AnalyticsStage1::PredicateOnly {
                            batch: pred_batch,
                            manifest,
                            mut chunk_cache,
                            cache_after_stage1,
                        } => {
                            let selected = opendb_executor::filter_excluding(
                                &pred_batch,
                                predicate,
                                bits.as_deref(),
                            )?;
                            if selected.is_empty() {
                                if cache_after_stage1 {
                                    view.cache_analytics_batch(
                                        table.id,
                                        seg.segment_id,
                                        &pred_batch,
                                    );
                                }
                                return Ok((pred_batch, selected));
                            }
                            let full = view.load_analytics_column_stage2(
                                table.id,
                                seg.segment_id,
                                seg.segment,
                                pred_batch,
                                Some(&need),
                                manifest.as_ref(),
                                chunk_cache.as_mut(),
                                cache_after_stage1,
                            )?;
                            Ok((full, selected))
                        }
                    }
                })?
            } else {
                let (batch, bits) = db.read(|view| {
                    let batch = view.load_analytics_column(
                        table.id,
                        seg.segment_id,
                        seg.segment,
                        Some(&need),
                    )?;
                    let bits = if seg.del_page != 0 {
                        Some(view.load_deletion_bits(&table, seg.segment_id, seg.del_page)?)
                    } else {
                        None
                    };
                    Ok((batch, bits))
                })?;
                let selected =
                    opendb_executor::filter_excluding(&batch, predicate, bits.as_deref())?;
                (batch, selected)
            };
            if selected.is_empty() {
                continue;
            }
            if exact_predicate {
                let pk_vals = batch.columns()[pk.column].integer_values()?;
                let matched: Vec<(usize, i64)> = selected
                    .into_iter()
                    .map(|row_idx| (row_idx, pk_vals[row_idx]))
                    .collect();
                per_seg.insert(seg.segment_id, matched);
            } else {
                for row_idx in selected {
                    fallback_rows
                        .push((cold_record_id(seg.segment_id, row_idx), batch.row(row_idx)?));
                }
            }
        }
    }
    Ok((per_seg, fallback_rows))
}

pub(crate) fn primary_key_list_from_predicate(
    predicate: &Predicate,
    pk: usize,
) -> Option<Vec<i64>> {
    fn collect(p: &Predicate, pk: usize, keys: &mut Vec<i64>) -> bool {
        match p {
            Predicate::Or(a, b) => collect(a, pk, keys) && collect(b, pk, keys),
            Predicate::Compare {
                column,
                op: opendb_executor::Compare::Eq,
                value,
            } if *column == pk => match value {
                Value::Integer(n) => {
                    keys.push(*n);
                    true
                }
                Value::Null => true,
                _ => false,
            },
            _ => false,
        }
    }
    match predicate {
        Predicate::Compare {
            column,
            op: opendb_executor::Compare::Eq,
            value: Value::Integer(n),
        } if *column == pk => Some(vec![*n]),
        Predicate::And(a, b) => primary_key_list_from_predicate(a, pk)
            .or_else(|| primary_key_list_from_predicate(b, pk)),
        Predicate::Or(_, _) => {
            let mut keys = Vec::new();
            if !collect(predicate, pk, &mut keys) {
                return None;
            }
            keys.sort_unstable();
            keys.dedup();
            Some(keys)
        }
        _ => None,
    }
}

pub(crate) fn predicate_only_pk_eq_or(pred: &Predicate, pk_col: usize) -> bool {
    match pred {
        Predicate::Compare {
            column,
            op: opendb_executor::Compare::Eq,
            value: Value::Integer(_),
        } => *column == pk_col,
        Predicate::Or(a, b) => {
            predicate_only_pk_eq_or(a, pk_col) && predicate_only_pk_eq_or(b, pk_col)
        }
        _ => false,
    }
}
