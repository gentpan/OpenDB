use crate::{
    CancellationToken, ColumnBatch, Database, Error, HashAggregate, PageStore, Predicate, RecordId,
    Result, Value, decode_table_row, transaction::View,
};
use opendb_catalog::Table;
use opendb_index::BTree;
use opendb_planner::{AccessPath, BoundOrder, BoundQuery, OutputColumn, Projection, Query, bind};
use opendb_row::HeapCursor;
use std::{cmp::Ordering, mem::size_of};

#[derive(Clone, Copy, Debug)]
pub struct QueryOptions {
    /// Estimated buffering/group-state budget; not a complete process RSS limit.
    pub memory_budget: usize,
    /// Caps retained rows (Top-K keeps OFFSET+LIMIT rows for bounded ORDER BY).
    pub max_buffered_rows: usize,
}
impl Default for QueryOptions {
    fn default() -> Self {
        Self {
            memory_budget: 16 * 1024 * 1024,
            max_buffered_rows: 100_000,
        }
    }
}
#[derive(Debug)]
pub struct QueryResult {
    pub columns: Vec<OutputColumn>,
    pub rows: Vec<Vec<Value>>,
    pub access_path: AccessPath,
}

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum PointRow {
    Inline { values: [Value; 8], len: u8 },
    Heap(Vec<Value>),
}
pub(crate) type LoadedSegmentBatch = (
    std::sync::Arc<ColumnBatch>,
    Option<std::sync::Arc<[u8]>>,
    BatchSelection,
);
type SegmentCacheSnapshot = (
    Vec<Option<std::sync::Arc<ColumnBatch>>>,
    Vec<Option<std::sync::Arc<[u8]>>>,
);
impl PointRow {
    #[inline]
    pub fn with_len(len: usize) -> Self {
        if len <= 8 {
            Self::Inline {
                values: std::array::from_fn(|_| Value::Null),
                len: len as u8,
            }
        } else {
            Self::Heap(vec![Value::Null; len])
        }
    }
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Heap(v) => v.len(),
        }
    }
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    #[inline]
    pub fn as_slice(&self) -> &[Value] {
        match self {
            Self::Inline { values, len } => &values[..usize::from(*len)],
            Self::Heap(v) => v.as_slice(),
        }
    }
    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [Value] {
        match self {
            Self::Inline { values, len } => &mut values[..usize::from(*len)],
            Self::Heap(v) => v.as_mut_slice(),
        }
    }
}

#[derive(Debug)]
pub struct SingleRowResult {
    pub columns: std::sync::Arc<[OutputColumn]>,
    pub row: Option<PointRow>,
    pub access_path: AccessPath,
}

pub(crate) struct CachedPointPlan {
    stmt_id: u64,
    storage_gen: u64,
    catalog_root: crate::PageId,
    table_id: u64,
    table_rev: u64,
    pk_col: usize,
    pk_anchor: crate::PageId,
    heap_root: crate::PageId,
    col_count: usize,
    indices: [usize; 32],
    indices_len: usize,
    columns: std::sync::Arc<[OutputColumn]>,
    col_schema: std::sync::Arc<[(crate::DataType, bool)]>,
    point_index: Option<std::sync::Arc<opendb_column::PointSegmentIndex>>,
}

#[derive(Clone, Default)]
pub(crate) struct CandidateSegments {
    manifest: Option<std::sync::Arc<opendb_column::AnalyticsManifest>>,
    indices: std::sync::Arc<[(u32, u32)]>,
}

impl CandidateSegments {
    pub(crate) fn from_manifest(
        manifest: std::sync::Arc<opendb_column::AnalyticsManifest>,
    ) -> Self {
        let mut indices = Vec::new();
        for (leaf_idx, leaf) in manifest.leaves.iter().enumerate() {
            for seg_idx in 0..leaf.segments.len() {
                indices.push((leaf_idx as u32, seg_idx as u32));
            }
        }
        Self {
            manifest: Some(manifest),
            indices: std::sync::Arc::from(indices),
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.indices.len()
    }

    #[inline]
    pub(crate) fn seg(&self, idx: usize) -> &opendb_column::AnalyticsSegmentRef {
        let (leaf_idx, seg_idx) = self.indices[idx];
        let manifest = self.manifest.as_ref().expect("candidate manifest");
        &manifest.leaves[leaf_idx as usize].segments[seg_idx as usize]
    }

    pub(crate) fn filter_live(&self) -> Self {
        let Some(manifest) = &self.manifest else {
            return Self::default();
        };
        let mut live = Vec::with_capacity(self.indices.len());
        for &(leaf_idx, seg_idx) in self.indices.iter() {
            let seg = &manifest.leaves[leaf_idx as usize].segments[seg_idx as usize];
            if seg.live_rows > 0 {
                live.push((leaf_idx, seg_idx));
            }
        }
        Self {
            manifest: Some(std::sync::Arc::clone(manifest)),
            indices: std::sync::Arc::from(live),
        }
    }
}

pub(crate) enum BatchSelection {
    Unfiltered,
    PredicateSatisfied,
    Selected(Vec<usize>),
}

// A query owns one source; keep its bounded cursors inline without adding a
// heap allocation to every fused scan. The larger variant includes CAT5 masks.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Source {
    NonemptyText {
        inner: Box<Source>,
        columns: Vec<(usize, usize)>,
    },
    Heap(HeapCursor),
    SparseHeap {
        cursor: HeapCursor,
        retained: Vec<bool>,
    },
    Secondary(Box<crate::secondary::SecondaryCursor>),
    Columns(opendb_column::SnapshotCursor),
    ColumnsThenTail {
        columns: opendb_column::SnapshotCursor,
        tail: HeapCursor,
        columns_done: bool,
        expected: u64,
        observed: u64,
        shadow: Option<crate::overlay::Shadow>,
    },
    Analytics {
        loaded: bool,
        segments: CandidateSegments,
        cursor: usize,
        prefetched_manifests: std::collections::VecDeque<(usize, opendb_storage::Page)>,
        tail: HeapCursor,
        retained: Option<Vec<bool>>,
        output_mask: Option<Vec<bool>>,
        bypass_cache: bool,
        predicate: Option<Predicate>,
        late_checked: usize,
        late_skipped: usize,
        disable_stage2: bool,
    },
    Lookup {
        id: Option<RecordId>,
        key: i64,
    },
    Range(opendb_index::RangeCursor),
    Empty,
}
impl Source {
    pub(crate) fn scan(table: &Table) -> Self {
        if table.analytics.is_some() {
            Self::Analytics {
                loaded: false,
                segments: CandidateSegments::default(),
                cursor: 0,
                prefetched_manifests: std::collections::VecDeque::new(),
                tail: table.heap().cursor(),
                retained: None,
                output_mask: None,
                bypass_cache: false,
                predicate: None,
                late_checked: 0,
                late_skipped: 0,
                disable_stage2: false,
            }
        } else if let Some(snapshot) = crate::hybrid::current_snapshot(table) {
            if let Some(boundary) = table
                .column_snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.boundary)
                && table.revision > snapshot.revision
            {
                Self::ColumnsThenTail {
                    columns: snapshot.cursor(),
                    tail: table.heap().cursor_after(boundary),
                    columns_done: false,
                    expected: crate::overlay::tail_rows(table),
                    observed: 0,
                    shadow: None,
                }
            } else {
                Self::Columns(snapshot.cursor())
            }
        } else {
            Self::Heap(table.heap().cursor())
        }
    }
    pub(crate) fn new(plan: &BoundQuery, view: &mut View<'_>) -> Result<Self> {
        Self::new_with_cache_mode(plan, view, false)
    }
    pub(crate) fn new_for_stream(plan: &BoundQuery, view: &mut View<'_>) -> Result<Self> {
        let bypass = plan.predicate.is_none()
            && required_heap_columns(plan).iter().filter(|&&b| b).count() >= 4;
        Self::new_with_cache_mode(plan, view, bypass)
    }
    fn new_with_cache_mode(
        plan: &BoundQuery,
        view: &mut View<'_>,
        bypass_analytics_cache: bool,
    ) -> Result<Self> {
        let source = match plan.access_path {
            AccessPath::Relational => {
                return Err(Error::Invalid(
                    "relational plan is not a native row source".into(),
                ));
            }
            AccessPath::SecondaryIndex(_) => {
                Self::Secondary(Box::new(crate::secondary::SecondaryCursor::new(
                    plan.secondary
                        .clone()
                        .ok_or_else(|| Error::Corrupt("secondary access missing".into()))?,
                )))
            }
            AccessPath::HeapScan => {
                let retained = required_heap_columns(plan);
                if retained.iter().all(|v| *v) {
                    Self::Heap(plan.table.heap().cursor())
                } else {
                    Self::SparseHeap {
                        cursor: plan.table.heap().cursor(),
                        retained,
                    }
                }
            }
            AccessPath::Empty => Self::Empty,
            AccessPath::ColumnSnapshot { root, revision } => {
                if !crate::hybrid::current_snapshot(&plan.table)
                    .is_some_and(|snapshot| snapshot.root == root && snapshot.revision == revision)
                {
                    return Err(Error::Corrupt("planned snapshot is not current".into()));
                }
                Self::scan(&plan.table)
            }
            AccessPath::Analytics { root, revision } => {
                let segments = analytics_candidate_segments(plan, view, root, revision)?;
                let retained = required_heap_columns(plan);
                let retained = if retained.iter().all(|v| *v) {
                    None
                } else {
                    Some(retained)
                };
                let (output_mask, predicate) = if plan.nonempty_text.is_empty() {
                    let out = required_output_columns(plan);
                    let out = if out.iter().all(|v| *v) {
                        None
                    } else {
                        Some(out)
                    };
                    (out, plan.predicate.clone())
                } else {
                    (retained.clone(), None)
                };
                Self::Analytics {
                    loaded: true,
                    segments,
                    cursor: 0,
                    prefetched_manifests: std::collections::VecDeque::new(),
                    tail: plan.table.heap().cursor(),
                    retained,
                    output_mask,
                    bypass_cache: bypass_analytics_cache,
                    predicate,
                    late_checked: 0,
                    late_skipped: 0,
                    disable_stage2: false,
                }
            }
            AccessPath::PrimaryKeyLookup(key) => {
                let pk = plan
                    .table
                    .primary_key
                    .as_ref()
                    .ok_or_else(|| Error::Invalid("planned index is absent".into()))?;
                Self::Lookup {
                    id: BTree { anchor: pk.anchor }.get(view, key)?,
                    key,
                }
            }
            AccessPath::PrimaryKeyRange { lower, upper } => {
                let pk = plan
                    .table
                    .primary_key
                    .as_ref()
                    .ok_or_else(|| Error::Invalid("planned range index is absent".into()))?;
                Self::Range(BTree { anchor: pk.anchor }.range_cursor(lower, upper))
            }
        };
        Ok(if plan.nonempty_text.is_empty() {
            source
        } else {
            Self::NonemptyText {
                inner: Box::new(source),
                columns: plan.nonempty_text.clone(),
            }
        })
    }
    pub(crate) fn next_batch(
        &mut self,
        view: &mut View<'_>,
        table: &Table,
    ) -> Result<Option<std::sync::Arc<ColumnBatch>>> {
        loop {
            let Some((batch, deleted, selection)) = self.next_batch_with_selection(view, table)?
            else {
                return Ok(None);
            };
            debug_assert!(matches!(
                selection,
                BatchSelection::Unfiltered | BatchSelection::PredicateSatisfied
            ));
            let _ = selection;
            if let Some(bits) = deleted {
                let filtered = batch.filter_bitmap(&bits)?;
                if filtered.row_count() == 0 {
                    continue;
                }
                return Ok(Some(std::sync::Arc::new(filtered)));
            }
            return Ok(Some(batch));
        }
    }
    pub(crate) fn next_batch_with_selection(
        &mut self,
        view: &mut View<'_>,
        table: &Table,
    ) -> Result<Option<LoadedSegmentBatch>> {
        let rows = match self {
            Self::NonemptyText { inner, columns } => {
                let Some((batch, deleted, preselected)) =
                    inner.next_batch_with_selection(view, table)?
                else {
                    return Ok(None);
                };
                let mut added = Vec::new();
                for &(a, b) in columns.iter() {
                    let mut values = Vec::with_capacity(batch.row_count());
                    for i in 0..batch.row_count() {
                        let first = batch.columns()[a].value(i)?;
                        values.push(
                            if matches!(&first, Value::Null)
                                || matches!(&first,Value::Text(t) if t.is_empty())
                            {
                                batch.columns()[b].value(i)?
                            } else {
                                first
                            },
                        );
                    }
                    added.push(opendb_column::ColumnVector::from_values(
                        crate::DataType::Text,
                        &values,
                    )?);
                }
                return Ok(Some((
                    std::sync::Arc::new(batch.with_appended_columns(added)?),
                    deleted,
                    preselected,
                )));
            }
            Self::Secondary(cursor) => cursor.next_batch(view, table, |_, values| values)?,
            Self::ColumnsThenTail {
                columns,
                tail,
                columns_done,
                expected,
                observed,
                shadow,
            } => {
                if shadow.is_none() {
                    *shadow = Some(crate::overlay::Shadow::load(view, table)?);
                }
                if !*columns_done {
                    while let Some(batch) =
                        columns.next_batch_with(view, |view, segment| view.load_column(segment))?
                    {
                        crate::hybrid::validate_batch(table, &batch)?;
                        let batch = if let Some(pk) = &table.primary_key {
                            shadow
                                .as_ref()
                                .expect("loaded overlay")
                                .apply(view, table, batch, pk.column)?
                        } else {
                            batch
                        };
                        if batch.row_count() > 0 {
                            return Ok(Some((batch, None, BatchSelection::Unfiltered)));
                        }
                    }
                    *columns_done = true;
                }
                let batch = Self::heap_batch(tail, view, table)?;
                if let Some(batch) = &batch {
                    *observed = observed
                        .checked_add(batch.row_count() as u64)
                        .filter(|n| *n <= *expected)
                        .ok_or_else(|| {
                            Error::Corrupt("tail exceeds covered revision delta".into())
                        })?;
                } else if observed != expected {
                    return Err(Error::Corrupt("tail omits covered revision delta".into()));
                }
                return Ok(batch.map(|b| (b, None, BatchSelection::Unfiltered)));
            }
            Self::Columns(cursor) => {
                let batch =
                    cursor.next_batch_with(view, |view, segment| view.load_column(segment))?;
                if let Some(batch) = &batch {
                    crate::hybrid::validate_batch(table, batch)?;
                }
                return Ok(batch.map(|b| (b, None, BatchSelection::Unfiltered)));
            }
            Self::Analytics {
                loaded,
                segments,
                cursor,
                prefetched_manifests,
                tail,
                retained,
                output_mask,
                bypass_cache,
                predicate,
                late_checked,
                late_skipped,
                disable_stage2,
            } => {
                if !*loaded {
                    let manifest = view.load_analytics_manifest(table)?;
                    *segments = CandidateSegments::from_manifest(manifest);
                    *loaded = true;
                }
                while *cursor < segments.len() {
                    let cur_idx = *cursor;
                    let seg = segments.seg(cur_idx);
                    *cursor += 1;
                    if seg.live_rows == 0 {
                        continue;
                    }
                    while prefetched_manifests
                        .front()
                        .is_some_and(|(idx, _)| *idx < cur_idx)
                    {
                        prefetched_manifests.pop_front();
                    }
                    let mut manifest_page = if prefetched_manifests
                        .front()
                        .is_some_and(|(idx, _)| *idx == cur_idx)
                    {
                        Some(prefetched_manifests.pop_front().expect("checked front").1)
                    } else {
                        None
                    };
                    if manifest_page.is_none()
                        && (*bypass_cache
                            || !view.has_cached_analytics(
                                table.id,
                                seg.segment_id,
                                output_mask.as_deref(),
                            ))
                    {
                        let mut batch_indices = Vec::with_capacity(16);
                        let mut batch_ids = Vec::with_capacity(16);
                        for idx in cur_idx..segments.len() {
                            let cand = segments.seg(idx);
                            if cand.live_rows == 0 {
                                continue;
                            }
                            if !*bypass_cache
                                && view.has_cached_analytics(
                                    table.id,
                                    cand.segment_id,
                                    output_mask.as_deref(),
                                )
                            {
                                break;
                            }
                            batch_indices.push(idx);
                            batch_ids.push(cand.segment.anchor);
                            if batch_ids.len() >= 16 {
                                break;
                            }
                        }
                        if batch_ids.len() > 1 {
                            let pages = view.read_pages_batch(&batch_ids)?;
                            let mut iter = batch_indices.into_iter().zip(pages);
                            if let Some((_, first_page)) = iter.next() {
                                manifest_page = Some(first_page);
                            }
                            prefetched_manifests.extend(iter);
                        }
                    }
                    if let Some(found) = load_analytics_segment_on_view(
                        view,
                        table,
                        seg,
                        output_mask.as_deref(),
                        predicate.as_ref(),
                        manifest_page.as_ref(),
                        *bypass_cache,
                        disable_stage2,
                        late_checked,
                        late_skipped,
                    )? {
                        return Ok(Some(found));
                    }
                }
                if table.analytics.is_some_and(|m| m.hot_rows == 0) {
                    return Ok(None);
                }
                return Ok(
                    Self::heap_batch_with_retained(tail, view, table, retained.as_deref())?
                        .map(|b| (b, None, BatchSelection::Unfiltered)),
                );
            }
            Self::Heap(cursor) => {
                return Ok(Self::heap_batch(cursor, view, table)?
                    .map(|b| (b, None, BatchSelection::Unfiltered)));
            }
            Self::SparseHeap { cursor, retained } => {
                return Ok(
                    Self::heap_batch_with_retained(cursor, view, table, Some(retained))?
                        .map(|b| (b, None, BatchSelection::Unfiltered)),
                );
            }
            Self::Empty => return Ok(None),
            Self::Lookup { id, key: requested } => {
                let Some(id) = id.take() else {
                    return Ok(None);
                };
                let values = lookup_row(view, table, id, *requested)?;
                vec![values]
            }
            Self::Range(cursor) => {
                let pk = table
                    .primary_key
                    .as_ref()
                    .ok_or_else(|| Error::Invalid("planned range index is absent".into()))?;
                cursor.next_batch(view,if view.changes.features&128!=0{1}else{1024})?.into_iter().map(|(key,id)| {
                    if crate::analytics::is_cold_record(id) {
                        return lookup_row(view, table, id, key);
                    }
                    let bytes=table.heap().get(view,id)?.ok_or_else(||Error::Corrupt("range index points to a deleted row".into()))?;
                    let values=decode_table_row(table,&bytes)?;
                    if !matches!(values.get(pk.column),Some(Value::Integer(actual)) if *actual==key) {return Err(Error::Corrupt("range index key does not match heap row".into()));}
                    Ok(values)
                }).collect::<Result<Vec<_>>>()?
            }
        };
        if rows.is_empty() {
            return Ok(None);
        }
        let types: Vec<_> = table
            .schema
            .columns
            .iter()
            .map(|column| column.data_type)
            .collect();
        Ok(Some((
            std::sync::Arc::new(ColumnBatch::from_rows(&types, &rows)?),
            None,
            BatchSelection::Unfiltered,
        )))
    }
    pub(crate) fn heap_tail_source(plan: &BoundQuery) -> Option<Self> {
        if plan.table.analytics.is_some_and(|m| m.hot_rows == 0) {
            return None;
        }
        let retained = required_heap_columns(plan);
        let source = if retained.iter().all(|&v| v) {
            Self::Heap(plan.table.heap().cursor())
        } else {
            Self::SparseHeap {
                cursor: plan.table.heap().cursor(),
                retained,
            }
        };
        Some(source)
    }
    fn heap_batch(
        cursor: &mut HeapCursor,
        view: &mut View<'_>,
        table: &Table,
    ) -> Result<Option<std::sync::Arc<ColumnBatch>>> {
        Self::heap_batch_with_retained(cursor, view, table, None)
    }
    pub(crate) fn heap_batch_with_retained(
        cursor: &mut HeapCursor,
        view: &mut View<'_>,
        table: &Table,
        retained: Option<&[bool]>,
    ) -> Result<Option<std::sync::Arc<ColumnBatch>>> {
        let types = table
            .schema
            .columns
            .iter()
            .map(|column| column.data_type)
            .collect::<Vec<_>>();
        let nullable = table
            .schema
            .columns
            .iter()
            .map(|column| column.nullable)
            .collect::<Vec<_>>();
        let mut builder = if let Some(retained) = retained {
            opendb_column::RowBatchBuilder::new_sparse(&types, &nullable, 1024, retained)?
        } else {
            opendb_column::RowBatchBuilder::new(&types, &nullable, 1024)?
        };
        if cursor.visit_batch(view, 1024, |_, bytes| builder.push_record(bytes))? == 0 {
            Ok(None)
        } else {
            Ok(Some(std::sync::Arc::new(builder.finish()?)))
        }
    }
}

pub(crate) fn required_heap_columns(plan: &BoundQuery) -> Vec<bool> {
    required_columns(plan, true)
}

pub(crate) fn required_output_columns(plan: &BoundQuery) -> Vec<bool> {
    required_columns(plan, false)
}

fn required_columns(plan: &BoundQuery, include_predicate: bool) -> Vec<bool> {
    use opendb_executor::{Aggregate, Predicate};
    let mut used = vec![false; plan.table.schema.columns.len()];
    fn mark(used: &mut [bool], column: usize) {
        if let Some(v) = used.get_mut(column) {
            *v = true;
        }
    }
    fn predicate(used: &mut [bool], p: &Predicate) {
        match p {
            Predicate::Compare { column, .. } | Predicate::IsNull { column, .. } => {
                mark(used, *column)
            }
            Predicate::And(a, b) | Predicate::Or(a, b) => {
                predicate(used, a);
                predicate(used, b);
            }
            Predicate::Not(p) => predicate(used, p),
        }
    }
    match &plan.projection {
        Projection::Rows(columns) => {
            for c in columns {
                mark(&mut used, *c);
            }
        }
        Projection::Aggregate {
            keys, aggregates, ..
        } => {
            for c in keys {
                mark(&mut used, *c);
            }
            for a in aggregates {
                match a {
                    Aggregate::CountStar => {}
                    Aggregate::Count { column }
                    | Aggregate::CountDistinct { column }
                    | Aggregate::SumInteger { column }
                    | Aggregate::Min { column }
                    | Aggregate::Max { column }
                    | Aggregate::Average { column } => mark(&mut used, *column),
                }
            }
        }
    }
    if include_predicate && let Some(p) = &plan.predicate {
        predicate(&mut used, p);
    }
    // These pairs feed virtual normalized visitor columns after the heap scan.
    for &(a, b) in &plan.nonempty_text {
        mark(&mut used, a);
        mark(&mut used, b);
    }
    used
}

pub(crate) fn analytics_candidate_segments(
    plan: &BoundQuery,
    view: &mut View<'_>,
    root: crate::PageId,
    revision: u64,
) -> Result<CandidateSegments> {
    let Some(analytics) = &plan.table.analytics else {
        return Err(Error::Corrupt("planned analytics tier is absent".into()));
    };
    if analytics.manifest_root != root || plan.table.revision != revision {
        return Err(Error::Corrupt(
            "planned analytics manifest is not current".into(),
        ));
    }
    let manifest = view.load_analytics_manifest(&plan.table)?;
    let mut indices = Vec::new();
    for (leaf_idx, leaf) in manifest.leaves.iter().enumerate() {
        for (seg_idx, seg) in leaf.segments.iter().enumerate() {
            if crate::analytics::segment_matches_predicate(seg, plan.predicate.as_ref()) {
                indices.push((leaf_idx as u32, seg_idx as u32));
            }
        }
    }
    Ok(CandidateSegments {
        manifest: Some(manifest),
        indices: std::sync::Arc::from(indices),
    })
}

fn segment_residual_and_masks(
    ncols: usize,
    seg: &opendb_column::AnalyticsSegmentRef,
    output_mask: Option<&[bool]>,
    full_predicate: Option<&Predicate>,
) -> (Option<Predicate>, Option<Vec<bool>>, Option<Vec<bool>>) {
    let residual = full_predicate.and_then(|pred| {
        opendb_executor::residual_predicate_for_segment(
            &seg.zone_maps,
            if seg.has_text_zone_maps {
                &seg.text_zone_maps
            } else {
                &[]
            },
            pred,
        )
    });
    let Some(rpred) = residual else {
        return (None, None, None);
    };
    let mut pred_mask = vec![false; ncols];
    rpred.mark_columns(&mut pred_mask);
    let mut req = output_mask.map_or_else(|| vec![true; ncols], |m| m.to_vec());
    for (dst, &src) in req.iter_mut().zip(&pred_mask) {
        *dst |= src;
    }
    let req_mask = if req.iter().all(|&b| b) {
        None
    } else {
        Some(req)
    };
    (Some(rpred), Some(pred_mask), req_mask)
}

#[allow(clippy::too_many_arguments)]
fn load_analytics_segment_on_view(
    view: &mut View<'_>,
    table: &Table,
    seg: &opendb_column::AnalyticsSegmentRef,
    output_mask: Option<&[bool]>,
    full_predicate: Option<&Predicate>,
    manifest_page: Option<&opendb_storage::Page>,
    bypass_cache: bool,
    disable_stage2: &mut bool,
    late_checked: &mut usize,
    late_skipped: &mut usize,
) -> Result<Option<LoadedSegmentBatch>> {
    if seg.live_rows == 0 {
        return Ok(None);
    }
    let ncols = table.schema.columns.len();
    let (residual, pred_mask_opt, req_mask) =
        segment_residual_and_masks(ncols, seg, output_mask, full_predicate);
    if let (Some(rpred), Some(pred_mask)) = (residual.as_ref(), pred_mask_opt.as_deref()) {
        let pred_cols = pred_mask.iter().filter(|&&b| b).count();
        let req_cols = req_mask
            .as_deref()
            .map_or(ncols, |m| m.iter().filter(|&&b| b).count());
        if !*disable_stage2 && pred_cols > 0 && pred_cols < req_cols {
            match view.load_analytics_column_stage1_with_page(
                table.id,
                seg.segment_id,
                seg.segment,
                pred_mask,
                req_mask.as_deref(),
                manifest_page,
            )? {
                crate::transaction::AnalyticsStage1::Covered(batch) => {
                    crate::hybrid::validate_projected_batch(table, &batch, req_mask.as_deref())?;
                    let bits = if seg.del_page != 0 {
                        Some(view.load_deletion_bits(table, seg.segment_id, seg.del_page)?)
                    } else {
                        None
                    };
                    let selected =
                        opendb_executor::filter_excluding(&batch, Some(rpred), bits.as_deref())?;
                    if !selected.is_empty() {
                        return Ok(Some((batch, bits, BatchSelection::Selected(selected))));
                    }
                    return Ok(None);
                }
                crate::transaction::AnalyticsStage1::PredicateOnly {
                    batch: pred_batch,
                    manifest,
                    mut chunk_cache,
                    cache_after_stage1,
                } => {
                    crate::hybrid::validate_projected_batch(table, &pred_batch, Some(pred_mask))?;
                    let bits = if seg.del_page != 0 {
                        Some(view.load_deletion_bits(table, seg.segment_id, seg.del_page)?)
                    } else {
                        None
                    };
                    let selected = opendb_executor::filter_excluding(
                        &pred_batch,
                        Some(rpred),
                        bits.as_deref(),
                    )?;
                    *late_checked += 1;
                    if selected.is_empty() {
                        *late_skipped += 1;
                        if cache_after_stage1 {
                            view.cache_analytics_batch(table.id, seg.segment_id, &pred_batch);
                        }
                        return Ok(None);
                    }
                    let full = view.load_analytics_column_stage2(
                        table.id,
                        seg.segment_id,
                        seg.segment,
                        pred_batch,
                        req_mask.as_deref(),
                        manifest.as_ref(),
                        chunk_cache.as_mut(),
                        cache_after_stage1,
                    )?;
                    crate::hybrid::validate_projected_batch(table, &full, req_mask.as_deref())?;
                    if *late_checked >= 8 && *late_skipped == 0 {
                        *disable_stage2 = true;
                    }
                    return Ok(Some((full, bits, BatchSelection::Selected(selected))));
                }
            }
        }
        let batch = if bypass_cache {
            let mask = req_mask.as_deref().unwrap_or(&[]);
            let b = match manifest_page {
                Some(page) => seg
                    .segment
                    .load_projected_analytics_from_page(view, page, mask)?,
                None => seg.segment.load_projected_analytics(view, mask)?,
            };
            std::sync::Arc::new(b)
        } else {
            view.load_analytics_column_with_manifest_page(
                table.id,
                seg.segment_id,
                seg.segment,
                req_mask.as_deref(),
                manifest_page,
            )?
        };
        crate::hybrid::validate_projected_batch(table, &batch, req_mask.as_deref())?;
        let bits = if seg.del_page != 0 {
            Some(view.load_deletion_bits(table, seg.segment_id, seg.del_page)?)
        } else {
            None
        };
        let selected = opendb_executor::filter_excluding(&batch, Some(rpred), bits.as_deref())?;
        if selected.is_empty() {
            return Ok(None);
        }
        return Ok(Some((batch, bits, BatchSelection::Selected(selected))));
    }
    let batch = if bypass_cache {
        let mask = output_mask.unwrap_or(&[]);
        let b = match manifest_page {
            Some(page) => seg
                .segment
                .load_projected_analytics_from_page(view, page, mask)?,
            None => seg.segment.load_projected_analytics(view, mask)?,
        };
        std::sync::Arc::new(b)
    } else {
        view.load_analytics_column_with_manifest_page(
            table.id,
            seg.segment_id,
            seg.segment,
            output_mask,
            manifest_page,
        )?
    };
    crate::hybrid::validate_projected_batch(table, &batch, output_mask)?;
    if batch.row_count() == 0 {
        return Ok(None);
    }
    let bits = if seg.del_page != 0 {
        Some(view.load_deletion_bits(table, seg.segment_id, seg.del_page)?)
    } else {
        None
    };
    let sel = if full_predicate.is_some() {
        BatchSelection::PredicateSatisfied
    } else {
        BatchSelection::Unfiltered
    };
    Ok(Some((batch, bits, sel)))
}

pub(crate) fn snapshot_segment_cache_hits(
    col_cache: &crate::column_cache::ColumnCache,
    table: &Table,
    segments: &CandidateSegments,
    start: usize,
    len: usize,
    output_mask: &[bool],
    full_predicate: Option<&Predicate>,
) -> SegmentCacheSnapshot {
    let ncols = table.schema.columns.len();
    let mut batches = Vec::with_capacity(len);
    let mut dels = Vec::with_capacity(len);
    for idx in start..start + len {
        let seg = segments.seg(idx);
        let identity = (table.id, seg.segment_id | opendb_column::COLD_RECORD_FLAG);
        let (_, _, req_mask_opt) =
            segment_residual_and_masks(ncols, seg, Some(output_mask), full_predicate);
        let req_slice = req_mask_opt.as_deref().unwrap_or(output_mask);
        batches.push(col_cache.peek_covered(identity, req_slice));
        let del = if seg.del_page != 0 {
            col_cache.get_deletion_bits((table.id, table.revision, seg.del_page))
        } else {
            None
        };
        dels.push(del);
    }
    (batches, dels)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn load_analytics_segment_with_store<P: PageStore>(
    pages: &mut P,
    col_cache: Option<&crate::column_cache::ColumnCache>,
    pre_cached_batch: Option<std::sync::Arc<ColumnBatch>>,
    pre_cached_del: Option<std::sync::Arc<[u8]>>,
    table: &Table,
    seg: &opendb_column::AnalyticsSegmentRef,
    output_mask: &[bool],
    full_predicate: Option<&Predicate>,
    disable_stage2: &mut bool,
    late_checked: &mut usize,
    late_skipped: &mut usize,
    any_sparse_hit: &mut bool,
) -> Result<Option<LoadedSegmentBatch>> {
    if seg.live_rows == 0 {
        return Ok(None);
    }
    let ncols = table.schema.columns.len();
    let identity = (table.id, seg.segment_id | opendb_column::COLD_RECORD_FLAG);
    let load_del = |pages: &mut P| -> Result<Option<std::sync::Arc<[u8]>>> {
        if seg.del_page == 0 {
            return Ok(None);
        }
        if let Some(ref cached) = pre_cached_del {
            return Ok(Some(std::sync::Arc::clone(cached)));
        }
        if let Some(cache) = col_cache
            && let Some(cached) = cache.get_deletion_bits((table.id, table.revision, seg.del_page))
        {
            return Ok(Some(cached));
        }
        let page = pages.read_point_page(seg.del_page)?;
        let del = opendb_column::DeletionBitmap::decode(&page, table.id, seg.segment_id)?;
        Ok(Some(std::sync::Arc::from(del.bits)))
    };
    let peek_cached = |mask: &[bool]| -> Option<std::sync::Arc<ColumnBatch>> {
        if let Some(ref cached) = pre_cached_batch
            && cached.covers(mask)
        {
            return Some(std::sync::Arc::clone(cached));
        }
        col_cache.and_then(|cache| cache.peek_covered(identity, mask))
    };

    let (residual, pred_mask_opt, req_mask_opt) =
        segment_residual_and_masks(ncols, seg, Some(output_mask), full_predicate);
    if let (Some(rpred), Some(pred_mask)) = (residual.as_ref(), pred_mask_opt.as_deref()) {
        let req_slice = req_mask_opt.as_deref().unwrap_or(output_mask);
        if let Some(cached) = peek_cached(req_slice) {
            crate::hybrid::validate_projected_batch(table, &cached, Some(req_slice))?;
            let bits = load_del(pages)?;
            let selected =
                opendb_executor::filter_excluding(&cached, Some(rpred), bits.as_deref())?;
            if selected.is_empty() {
                return Ok(None);
            }
            return Ok(Some((cached, bits, BatchSelection::Selected(selected))));
        }
        let pred_cols = pred_mask.iter().filter(|&&b| b).count();
        let req_cols = req_slice.iter().filter(|&&b| b).count();
        if !*disable_stage2 && pred_cols > 0 && pred_cols < req_cols {
            let manifest = seg.segment.read_manifest_zero_copy(pages)?;
            let mut chunk_cache = if !pages.verifies_page_checksums() {
                match &manifest {
                    opendb_column::ParsedSegmentManifest::Cmd3(m) => {
                        Some(opendb_column::Cmd3ChunkCache::new(m.chunk_count()))
                    }
                    opendb_column::ParsedSegmentManifest::Legacy => None,
                }
            } else {
                None
            };
            let pred_batch = if let Some(cached) = peek_cached(pred_mask) {
                cached
            } else {
                std::sync::Arc::new(seg.segment.load_projected_analytics_cached(
                    pages,
                    &manifest,
                    pred_mask,
                    chunk_cache.as_mut(),
                )?)
            };
            crate::hybrid::validate_projected_batch(table, &pred_batch, Some(pred_mask))?;
            let bits = load_del(pages)?;
            let selected =
                opendb_executor::filter_excluding(&pred_batch, Some(rpred), bits.as_deref())?;
            *late_checked += 1;
            if selected.is_empty() {
                *late_skipped += 1;
                return Ok(None);
            }
            if !pred_batch.covers(req_slice)
                && let opendb_column::ParsedSegmentManifest::Cmd3(cmd3) = &manifest
                && selected.len() * 4 <= seg.rows as usize
            {
                *any_sparse_hit = true;
                let missing = pred_batch.missing_mask(req_slice);
                let verify_crc = !pages.verifies_page_checksums();
                let sparse_cols = seg.segment.load_selected_rows_cmd3(
                    pages,
                    cmd3,
                    &missing,
                    &selected,
                    verify_crc,
                    chunk_cache.as_mut(),
                )?;
                let sparse_len = selected.len();
                let mut sparse_iter = sparse_cols.into_iter().peekable();
                let mut out_cols = Vec::with_capacity(ncols);
                for col_idx in 0..ncols {
                    let dt = table.schema.columns[col_idx].data_type;
                    if !req_slice[col_idx] {
                        out_cols.push(opendb_column::ColumnVector::placeholder(dt, sparse_len));
                    } else if !missing[col_idx] {
                        out_cols.push(pred_batch.columns()[col_idx].gather(&selected)?);
                    } else if let Some((_, vec)) = sparse_iter.next_if(|&(idx, _)| idx == col_idx) {
                        out_cols.push(vec);
                    } else {
                        return Err(Error::Corrupt("sparse Stage-2 column mismatch".into()));
                    }
                }
                let compact = std::sync::Arc::new(opendb_column::ColumnBatch::from_vectors(
                    out_cols, sparse_len,
                )?);
                crate::hybrid::validate_projected_batch(table, &compact, Some(req_slice))?;
                return Ok(Some((compact, None, BatchSelection::PredicateSatisfied)));
            }
            let full = if pred_batch.covers(req_slice) {
                pred_batch
            } else {
                let missing = pred_batch.missing_mask(req_slice);
                let delta = seg.segment.load_projected_analytics_cached(
                    pages,
                    &manifest,
                    &missing,
                    chunk_cache.as_mut(),
                )?;
                std::sync::Arc::new(pred_batch.merge_projected(&delta)?)
            };
            crate::hybrid::validate_projected_batch(table, &full, Some(req_slice))?;
            if *late_checked >= 8 && *late_skipped == 0 && !*any_sparse_hit {
                *disable_stage2 = true;
            }
            return Ok(Some((full, bits, BatchSelection::Selected(selected))));
        }
        let batch = std::sync::Arc::new(seg.segment.load_projected_analytics(pages, req_slice)?);
        crate::hybrid::validate_projected_batch(table, &batch, Some(req_slice))?;
        let bits = load_del(pages)?;
        let selected = opendb_executor::filter_excluding(&batch, Some(rpred), bits.as_deref())?;
        if selected.is_empty() {
            return Ok(None);
        }
        return Ok(Some((batch, bits, BatchSelection::Selected(selected))));
    }
    let batch = if let Some(cached) = peek_cached(output_mask) {
        cached
    } else {
        std::sync::Arc::new(seg.segment.load_projected_analytics(pages, output_mask)?)
    };
    crate::hybrid::validate_projected_batch(table, &batch, Some(output_mask))?;
    if batch.row_count() == 0 {
        return Ok(None);
    }
    let bits = load_del(pages)?;
    let sel = if full_predicate.is_some() {
        BatchSelection::PredicateSatisfied
    } else {
        BatchSelection::Unfiltered
    };
    Ok(Some((batch, bits, sel)))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn load_analytics_segment_worker(
    pages: &mut crate::transaction::lookup::LookupPages<'_>,
    col_cache: &crate::column_cache::ColumnCache,
    table: &Table,
    seg: &opendb_column::AnalyticsSegmentRef,
    output_mask: &[bool],
    full_predicate: Option<&Predicate>,
    disable_stage2: &mut bool,
    late_checked: &mut usize,
    late_skipped: &mut usize,
) -> Result<Option<LoadedSegmentBatch>> {
    let mut any_sparse = false;
    load_analytics_segment_with_store(
        pages,
        Some(col_cache),
        None,
        None,
        table,
        seg,
        output_mask,
        full_predicate,
        disable_stage2,
        late_checked,
        late_skipped,
        &mut any_sparse,
    )
}

// The entire record is still decoded and schema/index/predicate checked first.
// Ordered unique projections can transfer owned strings instead of cloning them.
fn project_owned(values: Vec<Value>, columns: &[usize]) -> Vec<Value> {
    if columns.len() == values.len() && columns.iter().enumerate().all(|(i, &c)| i == c) {
        return values;
    }
    if columns.windows(2).all(|pair| pair[0] < pair[1]) {
        let mut result = Vec::with_capacity(columns.len());
        let mut wanted = columns.iter().copied().peekable();
        for (index, value) in values.into_iter().enumerate() {
            if wanted.peek() == Some(&index) {
                result.push(value);
                wanted.next();
            }
        }
        result
    } else if columns.len() <= 32 {
        let mut unique = true;
        for (i, &c) in columns.iter().enumerate() {
            if columns[..i].contains(&c) {
                unique = false;
                break;
            }
        }
        if unique {
            let mut slots: Vec<Option<Value>> = values.into_iter().map(Some).collect();
            columns
                .iter()
                .map(|&c| slots[c].take().expect("unique projection index"))
                .collect()
        } else {
            columns
                .iter()
                .map(|column| values[*column].clone())
                .collect()
        }
    } else {
        columns
            .iter()
            .map(|column| values[*column].clone())
            .collect()
    }
}

fn lookup_row(
    view: &mut View<'_>,
    table: &Table,
    id: RecordId,
    requested: i64,
) -> Result<Vec<Value>> {
    let pk = table.primary_key.as_ref().expect("planned index exists");
    if crate::analytics::is_cold_record(id) {
        if table.analytics.is_none() {
            return Err(Error::Corrupt(
                "cold primary key without analytics tier".into(),
            ));
        }
        let manifest = view.load_analytics_manifest(table)?;
        let Some(values) = crate::analytics::get_cold_row(view, table, &manifest, id)? else {
            return Err(Error::Corrupt(
                "planned index points to a deleted cold row".into(),
            ));
        };
        if !matches!(values.get(pk.column), Some(Value::Integer(key)) if *key == requested) {
            return Err(Error::Corrupt("index key does not match cold row".into()));
        }
        return Ok(values);
    }
    let bytes = table
        .heap()
        .with_record(view, id, |bytes| decode_table_row(table, bytes))?
        .ok_or_else(|| Error::Corrupt("planned index points to a deleted row".into()))?;
    let values = bytes;
    if !matches!(values.get(pk.column), Some(Value::Integer(key)) if *key == requested) {
        return Err(Error::Corrupt("index key does not match heap row".into()));
    }
    Ok(values)
}

fn project_record_into(
    col_schema: &[(crate::DataType, bool)],
    pk_col: usize,
    bytes: &[u8],
    indices: &[usize],
    requested: i64,
    out: &mut [Value],
) -> Result<()> {
    let mut fields_stack = [opendb_common::RecordValue::Null; 32];
    let mut fields_heap = Vec::new();
    let use_stack = col_schema.len() <= fields_stack.len();
    if !use_stack {
        fields_heap.reserve(col_schema.len());
    }
    let count = opendb_common::visit_record(bytes, |pos, value| {
        if use_stack {
            if pos < fields_stack.len() {
                fields_stack[pos] = value;
            }
        } else {
            fields_heap.push(value);
        }
        Ok(())
    })?;
    if count != col_schema.len() {
        return Err(Error::Corrupt("record column count".into()));
    }
    let fields: &[opendb_common::RecordValue<'_>] = if use_stack {
        &fields_stack[..col_schema.len()]
    } else {
        &fields_heap
    };
    for (&(data_type, nullable), value) in col_schema.iter().zip(fields) {
        match value.data_type() {
            Some(ty) if ty != data_type => {
                return Err(Error::Corrupt("record schema mismatch".into()));
            }
            None if !nullable => return Err(Error::Corrupt("record schema mismatch".into())),
            _ => {}
        }
    }
    if !matches!(fields[pk_col], opendb_common::RecordValue::Integer(v) if v == requested) {
        return Err(Error::Corrupt("index key does not match heap row".into()));
    }
    for (slot, &index) in out.iter_mut().zip(indices) {
        *slot = fields[index].into_owned();
    }
    Ok(())
}

fn project_record(
    table: &Table,
    bytes: &[u8],
    indices: &[usize],
    requested: i64,
) -> Result<Vec<Value>> {
    let mut schema_stack = [(crate::DataType::Integer, false); 32];
    let schema_heap: Vec<(crate::DataType, bool)>;
    let col_len = table.schema.columns.len();
    let schema: &[(crate::DataType, bool)] = if col_len <= schema_stack.len() {
        for (i, c) in table.schema.columns.iter().enumerate() {
            schema_stack[i] = (c.data_type, c.nullable);
        }
        &schema_stack[..col_len]
    } else {
        schema_heap = table
            .schema
            .columns
            .iter()
            .map(|c| (c.data_type, c.nullable))
            .collect();
        &schema_heap
    };
    let pk = table
        .primary_key
        .as_ref()
        .expect("planned index exists")
        .column;
    let mut out = vec![Value::Null; indices.len()];
    project_record_into(schema, pk, bytes, indices, requested, &mut out)?;
    Ok(out)
}

struct RowBuffer {
    rows: Vec<Vec<Value>>,
    bytes: usize,
    options: QueryOptions,
    topk: Option<usize>,
    order: Vec<BoundOrder>,
}
impl RowBuffer {
    fn new(
        options: QueryOptions,
        order: &[BoundOrder],
        limit: Option<usize>,
        offset: usize,
    ) -> Self {
        let topk = if order.is_empty() {
            None
        } else {
            limit
                .and_then(|limit| offset.checked_add(limit))
                .filter(|count| *count > 0 && *count <= options.max_buffered_rows)
        };
        Self {
            rows: Vec::new(),
            bytes: 0,
            options,
            topk,
            order: order.to_vec(),
        }
    }
    fn charge(&mut self, removed: usize, added: usize) -> Result<()> {
        self.bytes = (self.bytes - removed)
            .checked_add(added)
            .filter(|bytes| *bytes <= self.options.memory_budget)
            .ok_or_else(|| {
                Error::Invalid(
                    "query result buffer budget exceeded; spilling not implemented".into(),
                )
            })?;
        Ok(())
    }
    fn push(&mut self, row: Vec<Value>) -> Result<()> {
        if let Some(count) = self.topk {
            validate_order_row(&row, &self.order)?;
            if self.rows.len() == count {
                if compare_rows(&row, &self.rows[0], &self.order) != Ordering::Less {
                    return Ok(());
                }
                self.charge(row_bytes(&self.rows[0]), row_bytes(&row))?;
                self.rows[0] = row;
                self.sift_down();
                return Ok(());
            }
        }
        if self.rows.len() >= self.options.max_buffered_rows {
            return Err(Error::Invalid("query buffered-row limit exceeded".into()));
        }
        self.charge(0, row_bytes(&row))?;
        self.rows.push(row);
        if self.topk.is_some() {
            let mut child = self.rows.len() - 1;
            while child > 0 {
                let parent = (child - 1) / 2;
                if compare_rows(&self.rows[parent], &self.rows[child], &self.order)
                    != Ordering::Less
                {
                    break;
                }
                self.rows.swap(parent, child);
                child = parent;
            }
        }
        Ok(())
    }
    fn push_selected(
        &mut self,
        batch: &ColumnBatch,
        columns: &[usize],
        rows: &[usize],
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        let integer_order = if self.topk.is_some()
            && self.order.iter().all(|item| {
                batch.columns()[columns[item.column]].data_type() == crate::DataType::Integer
            }) {
            Some(
                self.order
                    .iter()
                    .map(|item| {
                        let vector = &batch.columns()[columns[item.column]];
                        Ok((
                            item.column,
                            item.descending,
                            item.nulls_first,
                            vector,
                            vector.integer_values()?,
                            vector.null_count() == 0,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?,
            )
        } else {
            None
        };
        for row in rows {
            if let Some(token) = token {
                token.check()?;
            }
            if let Some(order) = &integer_order
                && self.topk.is_some_and(|count| self.rows.len() == count)
            {
                let mut comparison = Ordering::Equal;
                for (column, descending, nulls_first, vector, values, all_valid) in order {
                    let null = !*all_valid && vector.is_null(*row)?;
                    comparison = match (null, &self.rows[0][*column]) {
                        (true, Value::Null) => Ordering::Equal,
                        (true, _) => {
                            if *nulls_first {
                                Ordering::Less
                            } else {
                                Ordering::Greater
                            }
                        }
                        (false, Value::Null) => {
                            if *nulls_first {
                                Ordering::Greater
                            } else {
                                Ordering::Less
                            }
                        }
                        (false, Value::Integer(expected)) => {
                            let order = values[*row].cmp(expected);
                            if *descending { order.reverse() } else { order }
                        }
                        _ => {
                            return Err(Error::Invalid("ORDER BY comparison type mismatch".into()));
                        }
                    };
                    // All ordering columns were validated as integer vectors.
                    // There can be no hidden nonfinite float error in later keys.
                    if comparison != Ordering::Equal {
                        break;
                    }
                }
                if comparison != Ordering::Less {
                    continue;
                }
                self.push(
                    columns
                        .iter()
                        .map(|column| batch.columns()[*column].value(*row))
                        .collect::<Result<Vec<_>>>()?,
                )?;
            } else {
                self.push_projected(batch, columns, *row)?;
            }
        }
        Ok(())
    }
    fn push_projected(&mut self, batch: &ColumnBatch, columns: &[usize], row: usize) -> Result<()> {
        if self.topk.is_some_and(|count| self.rows.len() == count) {
            let worst = &self.rows[0];
            let mut comparison = Ordering::Equal;
            // Validate every ORDER BY field even when an earlier key already
            // determines rejection, preserving errors for nonfinite values.
            for item in &self.order {
                let order = batch.columns()[columns[item.column]].compare_value(
                    row,
                    &worst[item.column],
                    item.nulls_first,
                    item.descending,
                )?;
                if comparison == Ordering::Equal {
                    comparison = order;
                }
            }
            if comparison != Ordering::Less {
                return Ok(());
            }
        }
        self.push(
            columns
                .iter()
                .map(|column| batch.columns()[*column].value(row))
                .collect::<Result<Vec<_>>>()?,
        )
    }
    fn sift_down(&mut self) {
        let mut parent = 0;
        loop {
            let left = parent * 2 + 1;
            if left >= self.rows.len() {
                break;
            }
            let right = left + 1;
            let worst = if right < self.rows.len()
                && compare_rows(&self.rows[left], &self.rows[right], &self.order) == Ordering::Less
            {
                right
            } else {
                left
            };
            if compare_rows(&self.rows[parent], &self.rows[worst], &self.order) != Ordering::Less {
                break;
            }
            self.rows.swap(parent, worst);
            parent = worst;
        }
    }
}
pub(crate) fn row_bytes(row: &[Value]) -> usize {
    size_of::<Vec<Value>>()
        + std::mem::size_of_val(row)
        + row
            .iter()
            .map(|value| match value {
                Value::Text(value) => value.len(),
                Value::Blob(value) => value.len(),
                _ => 0,
            })
            .sum::<usize>()
}

impl Database {
    pub(crate) fn maximum_integer_key(&mut self, name: &str) -> Result<Option<i64>> {
        self.materialize_tx_staging()?;
        let table = self.active_catalog().table(name)?.clone();
        let pk = table
            .primary_key
            .as_ref()
            .ok_or_else(|| Error::Corrupt("integer sequence lacks primary index".into()))?;
        self.read(|view| {
            let Some((key, id)) = (BTree { anchor: pk.anchor }).last_entry(view)? else {
                return Ok(None);
            };
            // Keep the same live-row/CRC/type/key checks as an indexed lookup.
            lookup_row(view, &table, id, key)?;
            Ok(Some(key))
        })
    }
    /// Narrow materialized PK SELECT path. Borrow the live table instead of
    /// cloning its schema into a general plan. All other shapes use the binder.
    pub(crate) fn query_point_template(
        &mut self,
        query: &Query,
        parameters: &[Value],
        options: QueryOptions,
    ) -> Result<Option<QueryResult>> {
        use opendb_planner::{Filter, Operand, SelectItem};
        if !query.group_by.is_empty()
            || !query.order_by.is_empty()
            || query.limit.is_some()
            || query.offset != 0
            || query.select.is_empty()
            || query.select.len() > 256
            || !query
                .select
                .iter()
                .all(|item| matches!(item, SelectItem::Column { alias: None, .. }))
        {
            return Ok(None);
        }
        let Some(Filter::Compare {
            column,
            op: opendb_executor::Compare::Eq,
            value,
        }) = &query.filter
        else {
            return Ok(None);
        };
        let key = match (value, parameters) {
            (Operand::Literal(Value::Integer(key)), []) => *key,
            (Operand::Parameter(0), [Value::Integer(key)]) => *key,
            _ => return Ok(None),
        };
        self.materialize_tx_staging()?;
        let mut empty = crate::transaction::Changes::new(&self.storage);
        let (table, changes) = match &mut self.pending {
            Some(crate::transaction::Pending {
                catalog, changes, ..
            }) => (catalog.table(&query.table)?, changes),
            None => (self.catalog.table(&query.table)?, &mut empty),
        };
        let Some(pk) = &table.primary_key else {
            return Ok(None);
        };
        if table.schema.columns.get(pk.column).is_none_or(|field| {
            field.name != *column || field.data_type != crate::DataType::Integer
        }) {
            return Ok(None);
        }
        let mut output = Vec::with_capacity(query.select.len());
        let mut indices_stack = [0usize; 32];
        let mut indices_heap = Vec::new();
        let mut indices_len = 0usize;
        let use_stack = query.select.len() <= indices_stack.len();
        if !use_stack {
            indices_heap.reserve(query.select.len());
        }
        for item in &query.select {
            let SelectItem::Column { name, .. } = item else {
                unreachable!("shape checked")
            };
            let Some(index) = table
                .schema
                .columns
                .iter()
                .position(|field| field.name == *name)
            else {
                return Ok(None);
            };
            let field = &table.schema.columns[index];
            if use_stack {
                indices_stack[indices_len] = index;
                indices_len += 1;
            } else {
                indices_heap.push(index);
            }
            output.push(OutputColumn {
                name: field.name.clone(),
                data_type: field.data_type,
                nullable: field.nullable,
            });
        }
        let indices: &[usize] = if use_stack {
            &indices_stack[..indices_len]
        } else {
            &indices_heap
        };
        if options.memory_budget == 0 || options.max_buffered_rows == 0 {
            return Err(Error::Invalid("query budgets must be nonzero".into()));
        }
        self.storage.healthy()?;
        let table_id = table.id;
        let table_rev = table.revision;
        let col_count = table.schema.columns.len();
        let analytics_root = table.analytics.map_or(0, |meta| meta.manifest_root);
        let pk_col = pk.column;
        let pk_anchor = pk.anchor;
        let hit = {
            let mut view = View {
                storage: &mut self.storage,
                changes,
                columns: &mut self.column_cache,
            };
            if let Some(id) = (BTree { anchor: pk_anchor }).get(&mut view, key)? {
                if crate::analytics::is_cold_record(id) {
                    Some(Err(id))
                } else {
                    let values = table
                        .heap()
                        .with_record(&mut view, id, |bytes| {
                            project_record(table, bytes, indices, key)
                        })?
                        .ok_or_else(|| {
                            Error::Corrupt("planned index points to a deleted row".into())
                        })?;
                    Some(Ok(values))
                }
            } else {
                None
            }
        };
        let rows = match hit {
            Some(Ok(values)) => {
                if row_bytes(&values) > options.memory_budget {
                    return Err(Error::Invalid(
                        "query result buffer budget exceeded; spilling not implemented".into(),
                    ));
                }
                vec![values]
            }
            Some(Err(id)) => {
                let index = self.load_point_segment_index(table_id, table_rev, analytics_root)?;
                let mut out_values = vec![Value::Null; indices.len()];
                let pk_val = self
                    .read(|view| {
                        crate::analytics::get_cold_row_projected_point_into(
                            view,
                            table_id,
                            table_rev,
                            &index,
                            pk_col,
                            col_count,
                            id,
                            indices,
                            &mut out_values,
                        )
                    })?
                    .ok_or_else(|| {
                        Error::Corrupt("planned index points to a deleted cold row".into())
                    })?;
                if !matches!(pk_val, Value::Integer(actual) if actual == key) {
                    return Err(Error::Corrupt("index key does not match cold row".into()));
                }
                if row_bytes(&out_values) > options.memory_budget {
                    return Err(Error::Invalid(
                        "query result buffer budget exceeded; spilling not implemented".into(),
                    ));
                }
                vec![out_values]
            }
            None => Vec::new(),
        };
        let _ = (table_id, table_rev);
        Ok(Some(QueryResult {
            columns: output,
            rows,
            access_path: AccessPath::PrimaryKeyLookup(key),
        }))
    }

    pub fn execute_prepared_point_fast(
        &mut self,
        statement: &crate::PreparedStatement,
        key: i64,
        options: QueryOptions,
    ) -> Result<Option<SingleRowResult>> {
        use opendb_planner::{Filter, Operand, SelectItem};

        if self.pending.is_some() || statement.is_relational() {
            return Ok(None);
        }
        let storage_gen = self.storage.info().generation;
        let catalog_root = self.storage.info().catalog_root;
        let stmt_id = statement.id();
        let cached = self
            .point_plan_cache
            .as_ref()
            .filter(|plan| {
                plan.stmt_id == stmt_id
                    && plan.storage_gen == storage_gen
                    && plan.catalog_root == catalog_root
            })
            .cloned();
        let plan = match cached {
            Some(plan) => plan,
            None => {
                let Some(syntax) = statement.native_syntax() else {
                    return Ok(None);
                };
                let key_param = [Value::Integer(key)];
                let Some(query) = syntax.query_template(&key_param)? else {
                    return Ok(None);
                };
                if query.table.starts_with("__opendb_") {
                    return Err(Error::Invalid("reserved SQL schema name".into()));
                }
                if self.normalization_fallback(query, &key_param) {
                    return Ok(None);
                }
                if !query.group_by.is_empty()
                    || !query.order_by.is_empty()
                    || query.limit.is_some()
                    || query.offset != 0
                    || query.select.is_empty()
                    || query.select.len() > 32
                    || !query
                        .select
                        .iter()
                        .all(|item| matches!(item, SelectItem::Column { alias: None, .. }))
                {
                    return Ok(None);
                }
                let Some(Filter::Compare {
                    column,
                    op: opendb_executor::Compare::Eq,
                    value: Operand::Parameter(0),
                }) = &query.filter
                else {
                    return Ok(None);
                };
                let table = self.catalog.table(&query.table)?;
                let Some(pk) = &table.primary_key else {
                    return Ok(None);
                };
                if table.schema.columns.len() > 64
                    || table.schema.columns.get(pk.column).is_none_or(|field| {
                        field.name != *column || field.data_type != crate::DataType::Integer
                    })
                {
                    return Ok(None);
                }
                let mut indices = [0usize; 32];
                let indices_len = query.select.len();
                let mut output = Vec::with_capacity(indices_len);
                for (pos, item) in query.select.iter().enumerate() {
                    let SelectItem::Column { name, .. } = item else {
                        unreachable!("shape checked")
                    };
                    let Some(index) = table
                        .schema
                        .columns
                        .iter()
                        .position(|field| field.name == *name)
                    else {
                        return Ok(None);
                    };
                    let field = &table.schema.columns[index];
                    indices[pos] = index;
                    output.push(OutputColumn {
                        name: field.name.clone(),
                        data_type: field.data_type,
                        nullable: field.nullable,
                    });
                }
                let col_schema: Vec<(crate::DataType, bool)> = table
                    .schema
                    .columns
                    .iter()
                    .map(|c| (c.data_type, c.nullable))
                    .collect();
                let table_id = table.id;
                let table_rev = table.revision;
                let col_count = col_schema.len();
                let pk_col = pk.column;
                let pk_anchor = pk.anchor;
                let heap_root = table.heap_root;
                let analytics_root = table.analytics.map_or(0, |meta| meta.manifest_root);
                let point_index = if analytics_root != 0 {
                    Some(self.load_point_segment_index(table_id, table_rev, analytics_root)?)
                } else {
                    None
                };
                let built = std::sync::Arc::new(CachedPointPlan {
                    stmt_id,
                    storage_gen,
                    catalog_root,
                    table_id,
                    table_rev,
                    pk_col,
                    pk_anchor,
                    heap_root,
                    col_count,
                    indices,
                    indices_len,
                    columns: std::sync::Arc::from(output),
                    col_schema: std::sync::Arc::from(col_schema),
                    point_index,
                });
                self.point_plan_cache = Some(std::sync::Arc::clone(&built));
                built
            }
        };

        if options.memory_budget == 0 || options.max_buffered_rows == 0 {
            return Err(Error::Invalid("query budgets must be nonzero".into()));
        }
        self.storage.healthy()?;
        let indices = &plan.indices[..plan.indices_len];
        let mut empty = crate::transaction::Changes::new(&self.storage);
        let mut view = View {
            storage: &mut self.storage,
            changes: &mut empty,
            columns: &mut self.column_cache,
        };
        let row = if let Some(id) = (BTree {
            anchor: plan.pk_anchor,
        })
        .get(&mut view, key)?
        {
            let mut out_row = PointRow::with_len(plan.indices_len);
            if crate::analytics::is_cold_record(id) {
                let point_index = plan.point_index.as_ref().ok_or_else(|| {
                    Error::Corrupt("cold record without analytics manifest".into())
                })?;
                let pk_val = crate::analytics::get_cold_row_projected_point_into(
                    &mut view,
                    plan.table_id,
                    plan.table_rev,
                    point_index,
                    plan.pk_col,
                    plan.col_count,
                    id,
                    indices,
                    out_row.as_mut_slice(),
                )?
                .ok_or_else(|| {
                    Error::Corrupt("planned index points to a deleted cold row".into())
                })?;
                if !matches!(pk_val, Value::Integer(actual) if actual == key) {
                    return Err(Error::Corrupt("index key does not match cold row".into()));
                }
            } else {
                let heap = opendb_row::Heap {
                    table_id: plan.table_id,
                    root: plan.heap_root,
                };
                heap.with_record(&mut view, id, |bytes| {
                    project_record_into(
                        &plan.col_schema,
                        plan.pk_col,
                        bytes,
                        indices,
                        key,
                        out_row.as_mut_slice(),
                    )
                })?
                .ok_or_else(|| Error::Corrupt("planned index points to a deleted row".into()))?;
            }
            if row_bytes(out_row.as_slice()) > options.memory_budget {
                return Err(Error::Invalid(
                    "query result buffer budget exceeded; spilling not implemented".into(),
                ));
            }
            Some(out_row)
        } else {
            None
        };
        Ok(Some(SingleRowResult {
            columns: std::sync::Arc::clone(&plan.columns),
            row,
            access_path: AccessPath::PrimaryKeyLookup(key),
        }))
    }
    /// Bind parser-independent query IR. This is not an SQL string interface.
    pub fn plan_query(&mut self, query: &Query, parameters: &[Value]) -> Result<BoundQuery> {
        self.materialize_tx_staging()?;
        let mut plan = bind(
            self.active_catalog().table(&query.table)?,
            query,
            parameters,
        )?;
        // Choose the source before proving its output order. A secondary
        // index selected for a broad ID watermark is not primary-key ordered.
        self.secondary_plan(&mut plan, true)?;
        // An ascending unique integer key is already in BTree order. Preserve
        // the full predicate and let the stream apply OFFSET/LIMIT after it.
        if let (Some(pk), Projection::Rows(columns), [order]) = (
            &plan.table.primary_key,
            &plan.projection,
            plan.order.as_slice(),
        ) && !order.descending
            && columns[order.column] == pk.column
            && matches!(
                plan.access_path,
                AccessPath::HeapScan
                    | AccessPath::PrimaryKeyRange { .. }
                    | AccessPath::PrimaryKeyLookup(_)
            )
        {
            if matches!(plan.access_path, AccessPath::HeapScan) {
                plan.access_path = AccessPath::PrimaryKeyRange {
                    lower: std::ops::Bound::Unbounded,
                    upper: std::ops::Bound::Unbounded,
                };
            }
            plan.order.clear();
        }
        Ok(plan)
    }
    pub fn query(
        &mut self,
        query: &Query,
        parameters: &[Value],
        options: QueryOptions,
    ) -> Result<QueryResult> {
        let plan = self.plan_query(query, parameters)?;
        if options.memory_budget == 0 || options.max_buffered_rows == 0 {
            return Err(Error::Invalid("query budgets must be nonzero".into()));
        }
        let rows = self.read(|view| execute(&plan, view, options, None))?;
        Ok(QueryResult {
            columns: plan.columns,
            rows,
            access_path: plan.access_path,
        })
    }
}

pub(crate) fn execute(
    plan: &BoundQuery,
    view: &mut View<'_>,
    options: QueryOptions,
    token: Option<&CancellationToken>,
) -> Result<Vec<Vec<Value>>> {
    if let Some(token) = token {
        token.check()?;
    }
    let types = plan.input_types();
    opendb_executor::validate_predicate(&types, plan.predicate.as_ref())?;
    if plan.limit == Some(0) {
        return Ok(Vec::new());
    }
    let use_analytics_agg_fast = matches!(plan.access_path, AccessPath::Analytics { .. })
        && matches!(plan.projection, Projection::Aggregate { .. })
        && plan.nonempty_text.is_empty();
    let mut source = if use_analytics_agg_fast {
        None
    } else {
        Some(Source::new(plan, view)?)
    };
    let mut buffer = RowBuffer::new(options, &plan.order, plan.limit, plan.offset);
    if let (Some(Source::Lookup { id, key }), Projection::Rows(columns)) =
        (&source, &plan.projection)
    {
        if let Some(id) = id {
            let values = lookup_row(view, &plan.table, *id, *key)?;
            if let Some(token) = token {
                token.check()?;
            }
            if opendb_executor::matches_row(&values, plan.predicate.as_ref())?
                && (!plan.order.is_empty() || plan.offset == 0)
            {
                buffer.push(project_owned(values, columns))?;
            }
        }
        order_rows_control(&mut buffer.rows, &plan.order, token)?;
        return Ok(buffer
            .rows
            .into_iter()
            .skip(if plan.order.is_empty() {
                0
            } else {
                plan.offset
            })
            .take(plan.limit.unwrap_or(usize::MAX))
            .collect());
    }
    let already_paged = match &plan.projection {
        Projection::Rows(columns) => {
            let source = source.as_mut().expect("row source initialized");
            let mut skipped = 0usize;
            let ordered = !plan.order.is_empty();
            'scan: while let Some((batch, deleted, selection)) =
                source.next_batch_with_selection(view, &plan.table)?
            {
                if let Some(token) = token {
                    token.check()?;
                }
                let selected = match selection {
                    BatchSelection::Selected(sel) => sel,
                    BatchSelection::PredicateSatisfied => {
                        opendb_executor::filter_excluding(&batch, None, deleted.as_deref())?
                    }
                    BatchSelection::Unfiltered => opendb_executor::filter_excluding(
                        &batch,
                        plan.predicate.as_ref(),
                        deleted.as_deref(),
                    )?,
                };
                if ordered {
                    buffer.push_selected(&batch, columns, &selected, token)?;
                    continue;
                }
                for row in selected {
                    if let Some(token) = token {
                        token.check()?;
                    }
                    if !ordered && skipped < plan.offset {
                        skipped += 1;
                        continue;
                    }
                    buffer.push_projected(&batch, columns, row)?;
                    if !ordered && plan.limit.is_some_and(|limit| buffer.rows.len() >= limit) {
                        break 'scan;
                    }
                }
            }
            !ordered
        }
        Projection::Aggregate {
            keys,
            aggregates,
            output,
        } => {
            let mut operator =
                HashAggregate::new(keys.clone(), aggregates.clone(), options.memory_budget)?;
            operator.consume(
                &ColumnBatch::from_rows(&types, &[])?,
                plan.predicate.as_ref(),
            )?;
            let consume_batch = |op: &mut HashAggregate,
                                 batch: &ColumnBatch,
                                 deleted: Option<&[u8]>,
                                 selection: BatchSelection|
             -> Result<()> {
                match selection {
                    BatchSelection::Selected(sel) => op.consume_selected(batch, &sel, token),
                    BatchSelection::PredicateSatisfied => {
                        op.consume_excluding(batch, None, deleted, token)
                    }
                    BatchSelection::Unfiltered => {
                        op.consume_excluding(batch, plan.predicate.as_ref(), deleted, token)
                    }
                }
            };
            if use_analytics_agg_fast
                && let AccessPath::Analytics { root, revision } = plan.access_path
            {
                let out_mask = required_output_columns(plan);
                let out_mask_opt = (!out_mask.iter().all(|&b| b)).then_some(out_mask.clone());
                let flat_count_topk_spec: Option<(usize, Vec<(u8, bool)>)> = (|| {
                    if keys.len() != 1
                        || types[keys[0]] != crate::DataType::Text
                        || aggregates.len() != 1
                        || !matches!(aggregates[0], opendb_executor::Aggregate::CountStar)
                        || plan.order.is_empty()
                    {
                        return None;
                    }
                    let lim = plan.limit?;
                    let target = plan.offset.checked_add(lim)?;
                    if !(1..=4096).contains(&target) || target > options.max_buffered_rows {
                        return None;
                    }
                    let mut raw_order = Vec::with_capacity(plan.order.len());
                    for item in &plan.order {
                        let raw_col = *output.get(item.column)?;
                        if raw_col > 1 {
                            return None;
                        }
                        raw_order.push((raw_col as u8, item.descending));
                    }
                    Some((target, raw_order))
                })();
                let allow_parallel_flat_count = keys.len() == 1
                    && types[keys[0]] == crate::DataType::Text
                    && aggregates.len() == 1
                    && matches!(aggregates[0], opendb_executor::Aggregate::CountStar);
                let topk_prune = (|| -> Option<(usize, usize, bool, bool)> {
                    if keys.len() != 1 || types[keys[0]] != crate::DataType::Integer {
                        return None;
                    }
                    let lim = plan.limit?;
                    if lim == 0 || options.memory_budget < 1024 * 1024 {
                        return None;
                    }
                    let target = plan.offset.checked_add(lim)?;
                    if !(1..=4096).contains(&target) {
                        return None;
                    }
                    let ord0 = plan.order.first()?;
                    if output.get(ord0.column) != Some(&0) {
                        return None;
                    }
                    let safe_aggs = aggregates.iter().all(|a| match a {
                        opendb_executor::Aggregate::CountStar
                        | opendb_executor::Aggregate::Count { .. } => true,
                        opendb_executor::Aggregate::Min { column }
                        | opendb_executor::Aggregate::Max { column }
                        | opendb_executor::Aggregate::Average { column } => {
                            types[*column] != crate::DataType::Float
                        }
                        opendb_executor::Aggregate::CountDistinct { .. }
                        | opendb_executor::Aggregate::SumInteger { .. } => false,
                    });
                    safe_aggs.then_some((keys[0], target, ord0.descending, ord0.nulls_first))
                })();
                let segments =
                    analytics_candidate_segments(plan, view, root, revision)?.filter_live();
                let hot_nonempty = !plan.table.analytics.is_some_and(|m| m.hot_rows == 0);
                let mut parallel_rows = None;
                if let Some((key_col, target, descending, nulls_first)) = topk_prune {
                    if hot_nonempty {
                        consume_hot_heap_tail(plan, view, token, &mut operator)?;
                    }
                    let mut cand: Vec<(usize, Option<opendb_column::IntZoneMap>)> = (0..segments
                        .len())
                        .map(|idx| {
                            let zm = segments
                                .seg(idx)
                                .zone_maps
                                .iter()
                                .find(|z| usize::from(z.column) == key_col)
                                .copied();
                            (idx, zm)
                        })
                        .collect();
                    cand.sort_by(|(_, za), (_, zb)| match (za, zb) {
                        (None, None) => Ordering::Equal,
                        (None, Some(_)) => Ordering::Less,
                        (Some(_), None) => Ordering::Greater,
                        (Some(a), Some(b)) => {
                            if descending {
                                b.max.cmp(&a.max)
                            } else {
                                a.min.cmp(&b.min)
                            }
                        }
                    });
                    let mut threshold = operator.top_int_key_threshold(target, descending);
                    let mut disable_stage2 = false;
                    let mut late_checked = 0usize;
                    let mut late_skipped = 0usize;
                    let mut any_sparse = false;
                    let mut mmap_store = if view.changes.pages.is_empty() {
                        view.storage.committed_mmap_store()
                    } else {
                        None
                    };
                    for &(seg_idx, zm) in &cand {
                        if let Some(token) = token {
                            token.check()?;
                        }
                        if let (Some(thresh), Some(z)) = (threshold, zm)
                            && !(nulls_first && z.has_null)
                            && ((descending && z.max < thresh) || (!descending && z.min > thresh))
                        {
                            if !nulls_first {
                                break;
                            }
                            continue;
                        }
                        let seg = segments.seg(seg_idx);
                        let loaded = if let Some(ref mut store) = mmap_store {
                            load_analytics_segment_with_store(
                                store,
                                Some(view.columns),
                                None,
                                None,
                                &plan.table,
                                seg,
                                &out_mask,
                                plan.predicate.as_ref(),
                                &mut disable_stage2,
                                &mut late_checked,
                                &mut late_skipped,
                                &mut any_sparse,
                            )?
                        } else {
                            load_analytics_segment_on_view(
                                view,
                                &plan.table,
                                seg,
                                out_mask_opt.as_deref(),
                                plan.predicate.as_ref(),
                                None,
                                false,
                                &mut disable_stage2,
                                &mut late_checked,
                                &mut late_skipped,
                            )?
                        };
                        if let Some((batch, deleted, selection)) = loaded {
                            consume_batch(&mut operator, &batch, deleted.as_deref(), selection)?;
                            threshold = operator.top_int_key_threshold(target, descending);
                        }
                    }
                } else {
                    parallel_rows = run_analytics_agg_workers(
                        plan,
                        view,
                        options,
                        keys,
                        aggregates,
                        token,
                        &segments,
                        &out_mask,
                        hot_nonempty,
                        &mut operator,
                        allow_parallel_flat_count,
                        flat_count_topk_spec
                            .as_ref()
                            .map(|(target, raw_order)| (*target, raw_order.as_slice())),
                        plan.order.is_empty(),
                    )?;
                }
                let rows = if let Some(rows) = parallel_rows {
                    rows
                } else if let Some((target, ref raw_order)) = flat_count_topk_spec
                    && let Some(rows) =
                        operator.finish_top_k_1key_count(target, raw_order, token)?
                {
                    rows
                } else if !plan.order.is_empty() {
                    if let Some(token) = token {
                        operator.finish_unsorted_with_cancellation(token)?
                    } else {
                        operator.finish_unsorted()?
                    }
                } else if let Some(token) = token {
                    operator.finish_with_cancellation(token)?
                } else {
                    operator.finish()?
                };
                for row in rows {
                    if let Some(token) = token {
                        token.check()?;
                    }
                    buffer.push(project_owned(row, output))?;
                }
            } else {
                let source = source.as_mut().expect("agg source initialized");
                while let Some((batch, deleted, selection)) =
                    source.next_batch_with_selection(view, &plan.table)?
                {
                    consume_batch(&mut operator, &batch, deleted.as_deref(), selection)?;
                }
                let rows = if !plan.order.is_empty() {
                    if let Some(token) = token {
                        operator.finish_unsorted_with_cancellation(token)?
                    } else {
                        operator.finish_unsorted()?
                    }
                } else if let Some(token) = token {
                    operator.finish_with_cancellation(token)?
                } else {
                    operator.finish()?
                };
                for row in rows {
                    if let Some(token) = token {
                        token.check()?;
                    }
                    buffer.push(project_owned(row, output))?;
                }
            }
            false
        }
    };
    if let Some(token) = token {
        order_rows_control(&mut buffer.rows, &plan.order, Some(token))?;
    } else {
        order_rows(&mut buffer.rows, &plan.order)?;
    }
    if already_paged {
        return Ok(buffer.rows);
    }
    Ok(buffer
        .rows
        .into_iter()
        .skip(plan.offset)
        .take(plan.limit.unwrap_or(usize::MAX))
        .collect())
}

pub(crate) enum AggregateStreamResult {
    Columnar {
        batch: ColumnBatch,
        projection: Vec<usize>,
    },
    Rows(Vec<Vec<Value>>),
}

fn consume_hot_heap_tail(
    plan: &BoundQuery,
    view: &mut View<'_>,
    token: Option<&CancellationToken>,
    operator: &mut HashAggregate,
) -> Result<()> {
    let retained = required_heap_columns(plan);
    let retained_ref = (!retained.iter().all(|&b| b)).then_some(retained);
    let mut tail = plan.table.heap().cursor();
    while let Some(batch) =
        Source::heap_batch_with_retained(&mut tail, view, &plan.table, retained_ref.as_deref())?
    {
        operator.consume_excluding(&batch, plan.predicate.as_ref(), None, token)?;
    }
    Ok(())
}

fn reduce_flat_count_shards_parallel(
    locals: Vec<HashAggregate>,
    shard_count: usize,
    budget: usize,
    topk: Option<(usize, &[(u8, bool)])>,
    sort_by_key: bool,
    token: Option<&CancellationToken>,
) -> Result<Vec<Vec<Value>>> {
    let shared_locals = std::sync::Arc::new(locals);
    type SharedTopKSpec = Option<(usize, std::sync::Arc<[(u8, bool)]>)>;
    let shared_topk: SharedTopKSpec =
        topk.map(|(target, ord)| (target, std::sync::Arc::from(ord.to_vec())));
    let shared_token = token.cloned();
    let aborted = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    type ShardResultSlot = std::sync::Mutex<Option<Result<(usize, Vec<Vec<Value>>)>>>;
    let slots: std::sync::Arc<Vec<ShardResultSlot>> = std::sync::Arc::new(
        (0..shard_count)
            .map(|_| std::sync::Mutex::new(None))
            .collect(),
    );

    let w_locals = shared_locals.clone();
    let w_slots = slots.clone();
    let w_aborted = aborted.clone();
    crate::pool::run_analytics_workers(shard_count, move |shard_idx| {
        let res = if w_aborted.load(std::sync::atomic::Ordering::Relaxed) {
            Ok((0, Vec::new()))
        } else {
            let r = HashAggregate::reduce_flat_count_shard(
                &w_locals,
                shard_idx,
                budget,
                shared_topk
                    .as_ref()
                    .map(|(target, ord)| (*target, ord.as_ref())),
                shared_token.as_ref(),
            );
            if r.is_err() {
                w_aborted.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            r
        };
        *w_slots[shard_idx].lock().expect("shard slot mutex") = Some(res);
    });

    let mut charged_sum = 0usize;
    let mut all_rows = Vec::new();
    for slot in slots.iter() {
        let (charged, mut rows) = slot
            .lock()
            .expect("shard slot mutex")
            .take()
            .expect("populated shard slot")?;
        charged_sum = charged_sum
            .checked_add(charged)
            .filter(|&bytes| bytes <= budget)
            .ok_or_else(|| {
                Error::Invalid(
                    "aggregation memory budget exceeded; spilling not implemented".into(),
                )
            })?;
        all_rows.append(&mut rows);
    }
    if sort_by_key {
        let cmp_keys = |a: &Vec<Value>, b: &Vec<Value>| match (&a[0], &b[0]) {
            (Value::Text(sa), Value::Text(sb)) => sa.cmp(sb),
            _ => Ordering::Equal,
        };
        if let Some(t) = token {
            opendb_common::sort_with_cancellation(&mut all_rows, cmp_keys, t)?;
        } else {
            all_rows.sort_unstable_by(cmp_keys);
        }
    }
    Ok(all_rows)
}

#[allow(clippy::too_many_arguments)]
fn run_analytics_agg_workers(
    plan: &BoundQuery,
    view: &mut View<'_>,
    options: QueryOptions,
    keys: &[usize],
    aggregates: &[opendb_executor::Aggregate],
    token: Option<&CancellationToken>,
    segments: &CandidateSegments,
    out_mask: &[bool],
    hot_nonempty: bool,
    operator: &mut HashAggregate,
    allow_parallel_flat_count: bool,
    parallel_flat_count_topk: Option<(usize, &[(u8, bool)])>,
    sort_unsorted_flat_rows: bool,
) -> Result<Option<Vec<Vec<Value>>>> {
    let max_workers = if options.memory_budget <= 32 * 1024 * 1024 {
        2
    } else if options.memory_budget <= 64 * 1024 * 1024 {
        4
    } else {
        8
    };
    let workers = if segments.len() >= 8 {
        std::thread::available_parallelism()
            .map_or(1, usize::from)
            .min(max_workers)
            .min(segments.len() / 2)
            .max(1)
    } else {
        1
    };
    if workers <= 1 {
        let mut single = Source::new(plan, view)?;
        while let Some((batch, deleted, selection)) =
            single.next_batch_with_selection(view, &plan.table)?
        {
            match selection {
                BatchSelection::Selected(sel) => operator.consume_selected(&batch, &sel, token)?,
                BatchSelection::PredicateSatisfied => {
                    operator.consume_excluding(&batch, None, deleted.as_deref(), token)?
                }
                BatchSelection::Unfiltered => operator.consume_excluding(
                    &batch,
                    plan.predicate.as_ref(),
                    deleted.as_deref(),
                    token,
                )?,
            }
        }
        return Ok(None);
    }

    let n = segments.len();
    let chunk_size = (n / (workers * 4)).clamp(1, 16);
    let shard_count = if workers >= 16 {
        16
    } else if workers >= 8 {
        8
    } else if workers >= 4 {
        4
    } else {
        2
    };

    let mut locals = Vec::with_capacity(workers + 1);
    if view.changes.pages.is_empty()
        && let Some(mmap_store) = view.storage.committed_mmap_store()
    {
        let (cached_batches, cached_dels) = snapshot_segment_cache_hits(
            view.columns,
            &plan.table,
            segments,
            0,
            n,
            out_mask,
            plan.predicate.as_ref(),
        );
        let shared_segs = segments.clone();
        let shared_next = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let shared_table = std::sync::Arc::new(plan.table.clone());
        let shared_mask: std::sync::Arc<[bool]> = std::sync::Arc::from(out_mask.to_vec());
        let shared_pred = plan.predicate.clone().map(std::sync::Arc::new);
        let shared_keys: std::sync::Arc<[usize]> = std::sync::Arc::from(keys.to_vec());
        let shared_aggs: std::sync::Arc<[opendb_executor::Aggregate]> =
            std::sync::Arc::from(aggregates.to_vec());
        let shared_batches = std::sync::Arc::new(cached_batches);
        let shared_dels = std::sync::Arc::new(cached_dels);
        let shared_token = token.cloned();
        let aborted = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let slots: std::sync::Arc<Vec<std::sync::Mutex<Option<Result<HashAggregate>>>>> =
            std::sync::Arc::new((0..workers).map(|_| std::sync::Mutex::new(None)).collect());

        let worker_slots = slots.clone();
        let worker_aborted = aborted.clone();
        crate::pool::run_analytics_workers(workers, move |worker_id| {
            let res: Result<HashAggregate> = (|| {
                let mut local = HashAggregate::new(
                    shared_keys.to_vec(),
                    shared_aggs.to_vec(),
                    options.memory_budget,
                )?;
                let mut local_store = mmap_store.clone();
                let mut disable_stage2 = false;
                let mut late_checked = 0usize;
                let mut late_skipped = 0usize;
                let mut any_sparse = false;
                let pred_ref = shared_pred.as_deref();
                let tok_ref = shared_token.as_ref();
                loop {
                    if worker_aborted.load(std::sync::atomic::Ordering::Relaxed) {
                        break;
                    }
                    let start =
                        shared_next.fetch_add(chunk_size, std::sync::atomic::Ordering::Relaxed);
                    if start >= n {
                        break;
                    }
                    let end = (start + chunk_size).min(n);
                    for idx in start..end {
                        if worker_aborted.load(std::sync::atomic::Ordering::Relaxed) {
                            break;
                        }
                        if let Some(t) = tok_ref
                            && let Err(err) = t.check()
                        {
                            worker_aborted.store(true, std::sync::atomic::Ordering::Relaxed);
                            return Err(err);
                        }
                        let seg = shared_segs.seg(idx);
                        match load_analytics_segment_with_store(
                            &mut local_store,
                            None,
                            shared_batches[idx].clone(),
                            shared_dels[idx].clone(),
                            &shared_table,
                            seg,
                            &shared_mask,
                            pred_ref,
                            &mut disable_stage2,
                            &mut late_checked,
                            &mut late_skipped,
                            &mut any_sparse,
                        ) {
                            Ok(None) => {}
                            Ok(Some((batch, deleted, selection))) => {
                                let c_res = match selection {
                                    BatchSelection::Selected(sel) => {
                                        local.consume_selected(&batch, &sel, tok_ref)
                                    }
                                    BatchSelection::PredicateSatisfied => local.consume_excluding(
                                        &batch,
                                        None,
                                        deleted.as_deref(),
                                        tok_ref,
                                    ),
                                    BatchSelection::Unfiltered => local.consume_excluding(
                                        &batch,
                                        pred_ref,
                                        deleted.as_deref(),
                                        tok_ref,
                                    ),
                                };
                                if let Err(err) = c_res {
                                    worker_aborted
                                        .store(true, std::sync::atomic::Ordering::Relaxed);
                                    return Err(err);
                                }
                            }
                            Err(err) => {
                                worker_aborted.store(true, std::sync::atomic::Ordering::Relaxed);
                                return Err(err);
                            }
                        }
                    }
                }
                if allow_parallel_flat_count {
                    local.prepare_flat_count_shards(shard_count);
                }
                Ok(local)
            })();
            *worker_slots[worker_id].lock().expect("agg worker slot") = Some(res);
        });

        for slot in slots.iter() {
            locals.push(
                slot.lock()
                    .expect("agg worker slot")
                    .take()
                    .expect("populated agg slot")?,
            );
        }
    } else {
        let storage = &*view.storage;
        let changes = &*view.changes;
        let col_cache = &*view.columns;
        let table = &plan.table;
        let aborted = std::sync::atomic::AtomicBool::new(false);
        let aborted_ref = &aborted;
        let next_seg = std::sync::atomic::AtomicUsize::new(0);
        let next_ref = &next_seg;
        let results: Vec<Result<HashAggregate>> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..workers)
                .map(|_| {
                    s.spawn(move || {
                        let mut local = HashAggregate::new(
                            keys.to_vec(),
                            aggregates.to_vec(),
                            options.memory_budget,
                        )?;
                        let mut pages =
                            crate::transaction::lookup::LookupPages::new(storage, changes);
                        let mut disable_stage2 = false;
                        let mut late_checked = 0usize;
                        let mut late_skipped = 0usize;
                        loop {
                            if aborted_ref.load(std::sync::atomic::Ordering::Relaxed) {
                                break;
                            }
                            let start = next_ref
                                .fetch_add(chunk_size, std::sync::atomic::Ordering::Relaxed);
                            if start >= n {
                                break;
                            }
                            let end = (start + chunk_size).min(n);
                            for idx in start..end {
                                if aborted_ref.load(std::sync::atomic::Ordering::Relaxed) {
                                    break;
                                }
                                if let Some(token) = token
                                    && let Err(err) = token.check()
                                {
                                    aborted_ref.store(true, std::sync::atomic::Ordering::Relaxed);
                                    return Err(err);
                                }
                                let seg = segments.seg(idx);
                                match load_analytics_segment_worker(
                                    &mut pages,
                                    col_cache,
                                    table,
                                    seg,
                                    out_mask,
                                    plan.predicate.as_ref(),
                                    &mut disable_stage2,
                                    &mut late_checked,
                                    &mut late_skipped,
                                ) {
                                    Ok(None) => {}
                                    Ok(Some((batch, deleted, selection))) => {
                                        let c_res = match selection {
                                            BatchSelection::Selected(sel) => {
                                                local.consume_selected(&batch, &sel, token)
                                            }
                                            BatchSelection::PredicateSatisfied => local
                                                .consume_excluding(
                                                    &batch,
                                                    None,
                                                    deleted.as_deref(),
                                                    token,
                                                ),
                                            BatchSelection::Unfiltered => local.consume_excluding(
                                                &batch,
                                                plan.predicate.as_ref(),
                                                deleted.as_deref(),
                                                token,
                                            ),
                                        };
                                        if let Err(err) = c_res {
                                            aborted_ref
                                                .store(true, std::sync::atomic::Ordering::Relaxed);
                                            return Err(err);
                                        }
                                    }
                                    Err(err) => {
                                        aborted_ref
                                            .store(true, std::sync::atomic::Ordering::Relaxed);
                                        return Err(err);
                                    }
                                }
                            }
                        }
                        if allow_parallel_flat_count {
                            local.prepare_flat_count_shards(shard_count);
                        }
                        Ok(local)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().expect("analytics worker panicked"))
                .collect()
        });
        for res in results {
            locals.push(res?);
        }
    }

    let mut hot_consumed = false;
    if hot_nonempty
        && allow_parallel_flat_count
        && locals.iter().all(HashAggregate::is_flat_count_1key_only)
    {
        let mut hot_local =
            HashAggregate::new(keys.to_vec(), aggregates.to_vec(), options.memory_budget)?;
        consume_hot_heap_tail(plan, view, token, &mut hot_local)?;
        hot_local.prepare_flat_count_shards(shard_count);
        locals.push(hot_local);
        hot_consumed = true;
    }

    if allow_parallel_flat_count && locals.iter().all(HashAggregate::is_flat_count_1key_only) {
        let non_empty_locals = locals
            .iter()
            .filter(|l| l.flat_count_active_groups() > 0)
            .count();
        let total_local_groups: usize = locals
            .iter()
            .map(HashAggregate::flat_count_active_groups)
            .sum();
        if non_empty_locals >= 2 && total_local_groups >= 1024 {
            let rows = reduce_flat_count_shards_parallel(
                locals,
                shard_count,
                options.memory_budget,
                parallel_flat_count_topk,
                sort_unsorted_flat_rows,
                token,
            )?;
            return Ok(Some(rows));
        }
    }

    for local in locals {
        operator.merge(local)?;
    }
    if hot_nonempty && !hot_consumed {
        consume_hot_heap_tail(plan, view, token, operator)?;
    }
    Ok(None)
}

pub(crate) fn execute_aggregate_columnar_or_rows(
    plan: &BoundQuery,
    view: &mut View<'_>,
    options: QueryOptions,
    token: Option<&CancellationToken>,
) -> Result<AggregateStreamResult> {
    let Projection::Aggregate {
        keys,
        aggregates,
        output,
    } = &plan.projection
    else {
        return Ok(AggregateStreamResult::Rows(execute(
            plan, view, options, token,
        )?));
    };

    let raw_order: Option<Vec<(usize, bool)>> = (|| {
        if plan.offset != 0
            || plan.limit.is_some()
            || !plan.nonempty_text.is_empty()
            || !matches!(plan.access_path, AccessPath::Analytics { .. })
        {
            return None;
        }
        let types = plan.input_types();
        let raw_order = match keys.len() {
            1 => {
                if types[keys[0]] != crate::DataType::Text {
                    return None;
                }
                match plan.order.as_slice() {
                    [] => Vec::new(),
                    [o0] if output.get(o0.column) == Some(&0) => vec![(0, o0.descending)],
                    _ => return None,
                }
            }
            2 => {
                if types[keys[0]] != crate::DataType::Integer
                    || types[keys[1]] != crate::DataType::Text
                {
                    return None;
                }
                match plan.order.as_slice() {
                    [] => Vec::new(),
                    [o0] if output.get(o0.column) == Some(&0) => vec![(0, o0.descending)],
                    [o0, o1]
                        if output.get(o0.column) == Some(&0)
                            && output.get(o1.column) == Some(&1) =>
                    {
                        vec![(0, o0.descending), (1, o1.descending)]
                    }
                    _ => return None,
                }
            }
            _ => return None,
        };
        let agg_ok = aggregates.iter().all(|a| match a {
            opendb_executor::Aggregate::CountStar | opendb_executor::Aggregate::Count { .. } => {
                true
            }
            opendb_executor::Aggregate::Min { column }
            | opendb_executor::Aggregate::Max { column }
            | opendb_executor::Aggregate::Average { column } => {
                types[*column] == crate::DataType::Integer
            }
            opendb_executor::Aggregate::CountDistinct { .. }
            | opendb_executor::Aggregate::SumInteger { .. } => false,
        });
        agg_ok.then_some(raw_order)
    })();

    let Some(raw_order) = raw_order else {
        return Ok(AggregateStreamResult::Rows(execute(
            plan, view, options, token,
        )?));
    };

    if let Some(t) = token {
        t.check()?;
    }
    let types = plan.input_types();
    opendb_executor::validate_predicate(&types, plan.predicate.as_ref())?;
    let AccessPath::Analytics { root, revision } = plan.access_path else {
        unreachable!("checked Analytics access path");
    };

    let mut operator = HashAggregate::new(keys.clone(), aggregates.clone(), options.memory_budget)?;
    operator.consume(
        &ColumnBatch::from_rows(&types, &[])?,
        plan.predicate.as_ref(),
    )?;
    let out_mask = required_output_columns(plan);
    let segments = analytics_candidate_segments(plan, view, root, revision)?.filter_live();
    let hot_nonempty = !plan.table.analytics.is_some_and(|m| m.hot_rows == 0);
    let _ = run_analytics_agg_workers(
        plan,
        view,
        options,
        keys,
        aggregates,
        token,
        &segments,
        &out_mask,
        hot_nonempty,
        &mut operator,
        false,
        None,
        false,
    )?;

    if let Some(batch) = operator.finish_flat_dict_columnar(&raw_order, output)? {
        if batch.row_count() > options.max_buffered_rows {
            return Err(Error::Invalid("query buffered-row limit exceeded".into()));
        }
        if batch.payload_bytes() > options.memory_budget {
            return Err(Error::Invalid(
                "query result buffer budget exceeded; spilling not implemented".into(),
            ));
        }
        return Ok(AggregateStreamResult::Columnar {
            batch,
            projection: (0..output.len()).collect(),
        });
    }

    let raw_rows = if !plan.order.is_empty() {
        if let Some(t) = token {
            operator.finish_unsorted_with_cancellation(t)?
        } else {
            operator.finish_unsorted()?
        }
    } else if let Some(t) = token {
        operator.finish_with_cancellation(t)?
    } else {
        operator.finish()?
    };
    let mut buffer = RowBuffer::new(options, &plan.order, None, 0);
    for row in raw_rows {
        if let Some(t) = token {
            t.check()?;
        }
        buffer.push(project_owned(row, output))?;
    }
    if let Some(t) = token {
        order_rows_control(&mut buffer.rows, &plan.order, Some(t))?;
    } else {
        order_rows(&mut buffer.rows, &plan.order)?;
    }
    Ok(AggregateStreamResult::Rows(buffer.rows))
}

pub(crate) fn validate_order_row(row: &[Value], order: &[BoundOrder]) -> Result<()> {
    for item in order {
        if matches!(row[item.column],Value::Float(value) if !value.is_finite()) {
            return Err(Error::Unsupported(
                "nonfinite float ORDER BY semantics".into(),
            ));
        }
    }
    Ok(())
}
pub(crate) fn compare_rows(left: &[Value], right: &[Value], order: &[BoundOrder]) -> Ordering {
    for item in order {
        let a = &left[item.column];
        let b = &right[item.column];
        let result = match (a, b) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Null, _) => {
                if item.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (_, Value::Null) => {
                if item.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            _ => {
                let result = compare_nonnull(a, b);
                if item.descending {
                    result.reverse()
                } else {
                    result
                }
            }
        };
        if result != Ordering::Equal {
            return result;
        }
    }
    Ordering::Equal
}
fn order_rows(rows: &mut [Vec<Value>], order: &[BoundOrder]) -> Result<()> {
    order_rows_control(rows, order, None)
}
fn order_rows_control(
    rows: &mut [Vec<Value>],
    order: &[BoundOrder],
    token: Option<&CancellationToken>,
) -> Result<()> {
    for row in rows.iter() {
        if let Some(token) = token {
            token.check()?;
        }
        validate_order_row(row, order)?;
    }
    if !order.is_empty() {
        if let Some(token) = token {
            opendb_common::sort_with_cancellation(
                rows,
                |left, right| compare_rows(left, right, order),
                token,
            )?;
        } else {
            rows.sort_unstable_by(|left, right| compare_rows(left, right, order));
        }
    }
    Ok(())
}

pub(crate) fn compare_nonnull(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Integer(a), Value::Integer(b)) => a.cmp(b),
        (Value::Boolean(a), Value::Boolean(b)) => a.cmp(b),
        (Value::Text(a), Value::Text(b)) => a.cmp(b),
        (Value::Blob(a), Value::Blob(b)) => a.cmp(b),
        (Value::Float(a), Value::Float(b)) => {
            a.partial_cmp(b).expect("finite sort values validated")
        }
        _ => unreachable!("binding and row decoding enforce homogeneous sort columns"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn topk_matches_full_sort_for_nulls_directions_and_offset() {
        let rows: Vec<_> = (0..1000)
            .map(|id| {
                vec![
                    if id % 7 == 0 {
                        Value::Null
                    } else {
                        Value::Integer((id * 97) % 131)
                    },
                    Value::Integer(id),
                ]
            })
            .collect();
        for descending in [true, false] {
            for nulls_first in [true, false] {
                let order = vec![
                    BoundOrder {
                        column: 0,
                        descending,
                        nulls_first,
                    },
                    BoundOrder {
                        column: 1,
                        descending: false,
                        nulls_first: false,
                    },
                ];
                let mut expected = rows.clone();
                order_rows(&mut expected, &order).unwrap();
                let mut buffer = RowBuffer::new(
                    QueryOptions {
                        memory_budget: 65536,
                        max_buffered_rows: 23,
                    },
                    &order,
                    Some(13),
                    10,
                );
                for row in &rows {
                    buffer.push(row.clone()).unwrap();
                    assert!(buffer.rows.len() <= 23);
                }
                order_rows(&mut buffer.rows, &order).unwrap();
                assert_eq!(buffer.rows[10..], expected[10..23]);
            }
        }
    }
    #[test]
    fn topk_replacement_accounts_for_variable_payload_bytes() {
        let order = vec![BoundOrder {
            column: 0,
            descending: false,
            nulls_first: false,
        }];
        let mut buffer = RowBuffer::new(
            QueryOptions {
                memory_budget: 512,
                max_buffered_rows: 1,
            },
            &order,
            Some(1),
            0,
        );
        buffer
            .push(vec![Value::Integer(2), Value::Text("x".into())])
            .unwrap();
        let before = buffer.bytes;
        buffer
            .push(vec![Value::Integer(3), Value::Text("z".repeat(4096))])
            .unwrap();
        assert_eq!(buffer.bytes, before); // Discarding a worse row consumes no retained budget.
        buffer
            .push(vec![Value::Integer(1), Value::Text("y".repeat(100))])
            .unwrap();
        assert_eq!(buffer.bytes, before + 99);
        assert!(
            buffer
                .push(vec![Value::Integer(0), Value::Text("z".repeat(4096))])
                .is_err()
        );
    }
}

#[cfg(test)]
mod borrowed_order_tests {
    use super::*;
    use crate::DataType;
    #[test]
    fn projected_topk_matches_owned_comparisons_for_all_orderable_types() {
        for (ty, values) in [
            (
                DataType::Integer,
                vec![
                    Value::Integer(i64::MIN),
                    Value::Integer(7),
                    Value::Integer(i64::MAX),
                ],
            ),
            (
                DataType::Boolean,
                vec![Value::Boolean(false), Value::Boolean(true)],
            ),
            (
                DataType::Float,
                vec![
                    Value::Float(-1.5),
                    Value::Float(-0.0),
                    Value::Float(0.0),
                    Value::Float(2.5),
                ],
            ),
            (
                DataType::Text,
                vec![
                    Value::Text("a".into()),
                    Value::Text("é".into()),
                    Value::Text("e\u{301}".into()),
                    Value::Text("😀".into()),
                ],
            ),
            (
                DataType::Blob,
                vec![
                    Value::Blob(vec![]),
                    Value::Blob(vec![0]),
                    Value::Blob(vec![255]),
                ],
            ),
        ] {
            let rows = (0..100)
                .map(|id| {
                    vec![
                        if id % 7 == 0 {
                            Value::Null
                        } else {
                            values[id % values.len()].clone()
                        },
                        Value::Integer(id as i64),
                    ]
                })
                .collect::<Vec<_>>();
            let batch = ColumnBatch::from_rows(&[ty, DataType::Integer], &rows).unwrap();
            for descending in [false, true] {
                for nulls_first in [false, true] {
                    let order = vec![
                        BoundOrder {
                            column: 0,
                            descending,
                            nulls_first,
                        },
                        BoundOrder {
                            column: 1,
                            descending: false,
                            nulls_first: false,
                        },
                    ];
                    let mut expected = rows.clone();
                    order_rows(&mut expected, &order).unwrap();
                    let mut buffer = RowBuffer::new(QueryOptions::default(), &order, Some(10), 0);
                    buffer
                        .push_selected(&batch, &[0, 1], &(0..rows.len()).collect::<Vec<_>>(), None)
                        .unwrap();
                    order_rows(&mut buffer.rows, &order).unwrap();
                    assert_eq!(buffer.rows, expected[..10]);
                }
            }
        }
    }
    #[test]
    fn rejected_topk_row_still_validates_later_nonfinite_order_field() {
        let rows = vec![
            vec![Value::Integer(0), Value::Float(0.0)],
            vec![Value::Integer(1), Value::Float(f64::NAN)],
        ];
        let batch = ColumnBatch::from_rows(&[DataType::Integer, DataType::Float], &rows).unwrap();
        let order = vec![
            BoundOrder {
                column: 0,
                descending: false,
                nulls_first: false,
            },
            BoundOrder {
                column: 1,
                descending: false,
                nulls_first: false,
            },
        ];
        let mut buffer = RowBuffer::new(QueryOptions::default(), &order, Some(1), 0);
        buffer.push_selected(&batch, &[0, 1], &[0], None).unwrap();
        assert!(buffer.push_selected(&batch, &[0, 1], &[1], None).is_err());
    }
}

#[cfg(test)]
mod owned_projection_tests {
    use super::*;
    #[test]
    fn moves_ordered_projection_and_preserves_duplicate_order_and_nulls() {
        let values = vec![
            Value::Null,
            Value::Integer(-1),
            Value::Text("large 中文".repeat(100)),
            Value::Blob(vec![0, 255]),
        ];
        for columns in [
            vec![],
            vec![0, 2, 3],
            vec![3, 0, 2],
            vec![2, 2, 0],
            vec![0, 1, 2, 3],
        ] {
            let expected: Vec<_> = columns.iter().map(|i| values[*i].clone()).collect();
            assert_eq!(project_owned(values.clone(), &columns), expected);
        }
        let Value::Text(ref text) = values[2] else {
            unreachable!()
        };
        let pointer = text.as_ptr();
        let result = project_owned(values, &[2]);
        let Value::Text(ref text) = result[0] else {
            unreachable!()
        };
        assert_eq!(pointer, text.as_ptr());
    }
}

#[cfg(test)]
mod point_plan_tests {
    use super::*;

    #[test]
    fn cached_point_plan_handles_hot_cold_misses_duplicates_tx_and_ddl_invalidation() {
        let dir = std::env::temp_dir().join(format!("opendb-point-plan-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("test.odb");

        let mut db = Database::create(&db_path).unwrap();
        db.execute(
            "CREATE TABLE events (id INTEGER PRIMARY KEY NOT NULL, tag TEXT NOT NULL, score INTEGER)",
            &[],
        )
        .unwrap();

        let n = 17_000i64;
        db.begin().unwrap();
        let mut insert_rows = Vec::with_capacity(n as usize);
        for i in 0..n {
            insert_rows.push(vec![
                Value::Integer(i),
                Value::Text(format!("slug-{:04}", (i * 97) % 500)),
                if i % 7 == 0 {
                    Value::Null
                } else {
                    Value::Integer(i * 11)
                },
            ]);
        }
        for chunk in insert_rows.chunks(500) {
            let owned: Vec<Vec<Value>> = chunk.to_vec();
            db.insert_batch("events", &owned).unwrap();
        }
        db.commit().unwrap();
        db.checkpoint().unwrap();

        let stmt = db
            .prepare("SELECT score, tag, tag FROM events WHERE id=?")
            .unwrap();
        // Cold hit (row 100 in segment 0), hot hit (row 16999 in heap), and miss.
        for &k in &[100i64, 16_999, 999_999] {
            let single = db
                .execute_prepared_point_fast(&stmt, k, QueryOptions::default())
                .unwrap()
                .expect("point plan match");
            let slow = db.execute_prepared(&stmt, &[Value::Integer(k)]).unwrap();
            assert_eq!(&*single.columns, slow.columns.as_slice());
            assert_eq!(
                single.row.as_ref().map(|r| r.as_slice().to_vec()),
                slow.rows.into_iter().next()
            );
        }
        // Repeated call hits cached plan and unprepared execute also uses query_point_template.
        assert!(db.point_plan_cache.is_some());
        let again = db
            .execute_prepared_point_fast(&stmt, 100, QueryOptions::default())
            .unwrap()
            .unwrap();
        assert_eq!(
            again.row.unwrap().as_slice(),
            &[
                Value::Integer(1100),
                Value::Text(format!("slug-{:04}", (100 * 97) % 500)),
                Value::Text(format!("slug-{:04}", (100 * 97) % 500)),
            ]
        );
        let unprepared = db
            .execute("SELECT score, tag FROM events WHERE id=100", &[])
            .unwrap();
        assert_eq!(
            unprepared.access_path,
            Some(AccessPath::PrimaryKeyLookup(100))
        );
        assert_eq!(
            unprepared.rows,
            vec![vec![
                Value::Integer(1100),
                Value::Text(format!("slug-{:04}", (100 * 97) % 500)),
            ]]
        );

        // Zero memory budget errors cleanly without poisoning subsequent reads.
        assert!(
            db.execute_prepared_point_fast(
                &stmt,
                100,
                QueryOptions {
                    memory_budget: 0,
                    max_buffered_rows: 10,
                },
            )
            .is_err()
        );

        // Active transaction invalidates cached plan and returns None for fast path fallback.
        db.begin().unwrap();
        assert!(db.point_plan_cache.is_none());
        assert!(
            db.execute_prepared_point_fast(&stmt, 100, QueryOptions::default())
                .unwrap()
                .is_none()
        );
        db.execute("DELETE FROM events WHERE id=100", &[]).unwrap();
        db.rollback().unwrap();
        assert!(
            db.execute_prepared_point_fast(&stmt, 100, QueryOptions::default())
                .unwrap()
                .unwrap()
                .row
                .is_some()
        );

        // Compaction invalidates cached plan and rebuilds cleanly for newly compacted cold rows.
        db.begin().unwrap();
        let hot_id = 17_001i64;
        let expected_tag = format!("slug-{:04}", (hot_id * 97) % 500);
        db.insert_batch(
            "events",
            &[vec![
                Value::Integer(hot_id),
                Value::Text(expected_tag.clone()),
                Value::Integer(hot_id * 11),
            ]],
        )
        .unwrap();
        db.commit().unwrap();
        let before_compact = db
            .execute_prepared_point_fast(&stmt, hot_id, QueryOptions::default())
            .unwrap()
            .unwrap();
        assert_eq!(
            before_compact.row.unwrap().as_slice(),
            &[
                Value::Integer(hot_id * 11),
                Value::Text(expected_tag.clone()),
                Value::Text(expected_tag.clone()),
            ]
        );
        assert!(db.point_plan_cache.is_some());
        db.execute("CALL opendb_compact_analytics('events')", &[])
            .unwrap();
        assert!(db.point_plan_cache.is_none());
        let compacted = db
            .execute_prepared_point_fast(&stmt, hot_id, QueryOptions::default())
            .unwrap()
            .unwrap();
        assert!(db.point_plan_cache.is_some());
        assert_eq!(
            compacted.row.unwrap().as_slice(),
            &[
                Value::Integer(hot_id * 11),
                Value::Text(expected_tag.clone()),
                Value::Text(expected_tag),
            ]
        );

        // DDL invalidation (ALTER TABLE ... ADD COLUMN) clears old cached plan and rebuilds cleanly.
        db.execute(
            "CREATE TABLE t_alter (id INTEGER PRIMARY KEY NOT NULL, v INTEGER NOT NULL)",
            &[],
        )
        .unwrap();
        db.begin().unwrap();
        db.insert_batch("t_alter", &[vec![Value::Integer(1), Value::Integer(10)]])
            .unwrap();
        db.commit().unwrap();
        let alter_stmt = db.prepare("SELECT v FROM t_alter WHERE id = ?").unwrap();
        let before_alter = db
            .execute_prepared_point_fast(&alter_stmt, 1, QueryOptions::default())
            .unwrap()
            .unwrap();
        assert_eq!(before_alter.row.unwrap().as_slice(), &[Value::Integer(10)]);
        assert!(db.point_plan_cache.is_some());
        db.execute("ALTER TABLE t_alter ADD COLUMN extra INTEGER", &[])
            .unwrap();
        assert!(db.point_plan_cache.is_none());
        let after_alter = db
            .execute_prepared_point_fast(&alter_stmt, 1, QueryOptions::default())
            .unwrap()
            .unwrap();
        assert_eq!(after_alter.row.unwrap().as_slice(), &[Value::Integer(10)]);
        let full_after_alter = db
            .execute("SELECT v, extra FROM t_alter WHERE id = 1", &[])
            .unwrap();
        assert_eq!(
            full_after_alter.rows,
            vec![vec![Value::Integer(10), Value::Null]]
        );

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
