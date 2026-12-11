use crate::{
    AccessPath, BoundQuery, CancellationToken, ColumnBatch, Database, Error, OutputColumn, Query,
    QueryOptions, Result, Value,
};
use crate::{
    query::{self, Source, row_bytes},
    transaction::View,
};
use opendb_planner::Projection;

pub enum StreamBatch {
    Columnar {
        batch: std::sync::Arc<ColumnBatch>,
        projection: Vec<usize>,
        rows: Option<std::sync::Arc<[usize]>>,
        offset: usize,
        len: usize,
    },
    Rows(Vec<Vec<Value>>),
}
impl StreamBatch {
    pub fn len(&self) -> usize {
        match self {
            Self::Columnar { len, .. } => *len,
            Self::Rows(rows) => rows.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Clone, Debug)]
pub struct StreamOptions {
    /// For scans, bounds each returned batch; blocking plans retain QueryOptions limits.
    pub query: QueryOptions,
    /// 1..=2048 rows, further capped by query.max_buffered_rows.
    pub batch_rows: usize,
    pub cancellation: CancellationToken,
    /// Opt-in external ORDER BY and aggregation, using query-private temporary runs.
    pub spill: Option<crate::SpillOptions>,
}
impl Default for StreamOptions {
    fn default() -> Self {
        Self {
            query: QueryOptions::default(),
            batch_rows: 1024,
            cancellation: CancellationToken::new(),
            spill: None,
        }
    }
}

/// Borrows the connection exclusively, keeping its transaction view stable until drop.
/// Unordered projections stream; ORDER BY and aggregation are budgeted blocking plans.
/// Later errors/cancellation cannot retract batches already handed to the caller.
///
/// ```compile_fail
/// # fn example(db: &mut opendb::Database) -> opendb::Result<()> {
/// let mut rows=db.stream_sql("SELECT * FROM events",&[],opendb::StreamOptions::default())?;
/// db.execute("DELETE FROM events",&[])?; // Cannot mutate a borrowed connection.
/// rows.next_batch()?;
/// # Ok(()) }
/// ```
pub struct QueryStream<'db> {
    inner: StreamInner<'db>,
}
enum StreamInner<'db> {
    Native(Box<NativeQueryStream<'db>>),
    Relational {
        _db: &'db mut Database,
        columns: Vec<OutputColumn>,
        access_path: AccessPath,
        rows: std::vec::IntoIter<Vec<Value>>,
        options: StreamOptions,
        failed: bool,
    },
}
impl QueryStream<'_> {
    pub fn columns(&self) -> &[OutputColumn] {
        match &self.inner {
            StreamInner::Native(s) => s.columns(),
            StreamInner::Relational { columns, .. } => columns,
        }
    }
    pub fn access_path(&self) -> &AccessPath {
        match &self.inner {
            StreamInner::Native(s) => s.access_path(),
            StreamInner::Relational { access_path, .. } => access_path,
        }
    }
    pub fn next_batch(&mut self) -> Result<Option<Vec<Vec<Value>>>> {
        match &mut self.inner {
            StreamInner::Native(s) => s.next_batch(),
            StreamInner::Relational {
                rows,
                options,
                failed,
                ..
            } => {
                if *failed {
                    return Err(Error::Invalid("query stream previously failed".into()));
                }
                if rows.len() == 0 {
                    return Ok(None);
                }
                if let Err(e) = options.cancellation.check() {
                    *failed = true;
                    *rows = Vec::new().into_iter();
                    return Err(e);
                }
                let batch = rows
                    .by_ref()
                    .take(options.batch_rows.min(options.query.max_buffered_rows))
                    .collect::<Vec<_>>();
                Ok((!batch.is_empty()).then_some(batch))
            }
        }
    }
    pub fn next_stream_batch(&mut self) -> Result<Option<StreamBatch>> {
        match &mut self.inner {
            StreamInner::Native(s) => s.next_stream_batch(),
            StreamInner::Relational { .. } => Ok(self.next_batch()?.map(StreamBatch::Rows)),
        }
    }
}
impl Database {
    pub(crate) fn stream_relational<'db>(
        &'db mut self,
        sql: &str,
        parameters: &[Value],
        options: StreamOptions,
    ) -> Result<QueryStream<'db>> {
        if !(1..=2048).contains(&options.batch_rows) {
            return Err(Error::Invalid("stream batch_rows 1..2048".into()));
        }
        let (statement, _) = opendb_sql::relational_syntax(sql)?;
        if !matches!(statement.as_ref(), opendb_sql::ast::Statement::Query(_)) {
            return Err(Error::Unsupported("streaming requires SELECT".into()));
        }
        let result = if let Some(spill) = options.spill.clone() {
            self.execute_relational_with_spill(
                sql,
                parameters,
                options.query,
                spill,
                options.cancellation.clone(),
            )?
        } else {
            self.execute_relational_with_cancellation(
                sql,
                parameters,
                options.query,
                options.cancellation.clone(),
            )?
        };
        Ok(QueryStream {
            inner: StreamInner::Relational {
                _db: self,
                columns: result.columns,
                access_path: result.access_path.expect("query access path"),
                rows: result.rows.into_iter(),
                options,
                failed: false,
            },
        })
    }
}
struct NativeQueryStream<'db> {
    db: &'db mut Database,
    plan: BoundQuery,
    options: StreamOptions,
    state: State,
}
enum State {
    Scan(Box<RowScan>),
    Blocking,
    Buffered(std::vec::IntoIter<Vec<Value>>),
    ColumnarBuffered {
        batch: std::sync::Arc<ColumnBatch>,
        projection: Vec<usize>,
        offset: usize,
    },
    External,
    ExternalAggregate,
    Sorted(Box<crate::spill::SortedRows>),
    Done,
    Failed,
}
struct AnalyticsWaveState {
    segments: query::CandidateSegments,
    cursor: usize,
    next_wave_len: usize,
    max_wave_bytes: usize,
    max_dense_wave: usize,
    ready: std::collections::VecDeque<query::LoadedSegmentBatch>,
    out_mask: Vec<bool>,
}
#[derive(Default)]
struct RowScan {
    source: Option<Source>,
    wave: Option<AnalyticsWaveState>,
    wave_checked: bool,
    batch: Option<std::sync::Arc<ColumnBatch>>,
    selected: Option<std::sync::Arc<[usize]>>,
    position: usize,
    skipped: usize,
    emitted: usize,
}
impl Database {
    pub fn query_stream<'db>(
        &'db mut self,
        query: &Query,
        parameters: &[Value],
        options: StreamOptions,
    ) -> Result<QueryStream<'db>> {
        self.storage.healthy()?;
        if options.query.memory_budget == 0
            || options.query.max_buffered_rows == 0
            || !(1..=2048).contains(&options.batch_rows)
        {
            return Err(Error::Invalid(
                "stream requires nonzero budgets and batch_rows 1..2048".into(),
            ));
        }
        options.cancellation.check()?;
        if let Some(spill) = &options.spill {
            spill.validate()?;
        }
        let plan = self.plan_query(query, parameters)?;
        let types = plan
            .table
            .schema
            .columns
            .iter()
            .map(|c| c.data_type)
            .collect::<Vec<_>>();
        opendb_executor::filter(
            &ColumnBatch::from_rows(&types, &[])?,
            plan.predicate.as_ref(),
        )?;
        let state = if plan.limit == Some(0) {
            State::Done
        } else if matches!(plan.projection, Projection::Aggregate { .. }) && options.spill.is_some()
        {
            State::ExternalAggregate
        } else if !plan.order.is_empty() && options.spill.is_some() {
            State::External
        } else if matches!(plan.projection, Projection::Rows(_)) && plan.order.is_empty() {
            State::Scan(Box::default())
        } else {
            State::Blocking
        };
        Ok(QueryStream {
            inner: StreamInner::Native(Box::new(NativeQueryStream {
                db: self,
                plan,
                options,
                state,
            })),
        })
    }
}
impl NativeQueryStream<'_> {
    pub fn columns(&self) -> &[OutputColumn] {
        &self.plan.columns
    }
    pub fn access_path(&self) -> &AccessPath {
        &self.plan.access_path
    }
    /// Returns None only at end. On error, staged buffers are released and the cursor
    /// becomes failed; drop it before continuing to use the database.
    pub fn next_batch(&mut self) -> Result<Option<Vec<Vec<Value>>>> {
        match self.next_stream_batch()? {
            None => Ok(None),
            Some(StreamBatch::Rows(rows)) => Ok(Some(rows)),
            Some(StreamBatch::Columnar {
                batch,
                projection,
                rows,
                offset,
                len,
            }) => {
                let mut out = Vec::with_capacity(len);
                let columns = batch.columns();
                match rows {
                    Some(selected) => {
                        for &row in &selected[offset..offset + len] {
                            out.push(
                                projection
                                    .iter()
                                    .map(|&col| columns[col].value(row))
                                    .collect::<Result<Vec<_>>>()?,
                            );
                        }
                    }
                    None => {
                        for row in offset..offset + len {
                            out.push(
                                projection
                                    .iter()
                                    .map(|&col| columns[col].value(row))
                                    .collect::<Result<Vec<_>>>()?,
                            );
                        }
                    }
                }
                Ok(Some(out))
            }
        }
    }
    pub fn next_stream_batch(&mut self) -> Result<Option<StreamBatch>> {
        let state = std::mem::replace(&mut self.state, State::Failed);
        if matches!(state, State::Done) {
            self.state = State::Done;
            return Ok(None);
        }
        if matches!(state, State::Failed) {
            return Err(Error::Invalid("query stream previously failed".into()));
        }
        self.options.cancellation.check()?;
        let max_rows = self
            .options
            .batch_rows
            .min(self.options.query.max_buffered_rows);
        match state {
            State::External | State::ExternalAggregate | State::Sorted(_) => {
                let mut sorted = match state {
                    State::Sorted(rows) => rows,
                    State::ExternalAggregate => Box::new(self.db.read(|view| {
                        crate::spill::aggregate_plan(
                            &self.plan,
                            view,
                            self.options.query,
                            self.options.spill.clone().expect("spill selected"),
                            &self.options.cancellation,
                        )
                    })?),
                    _ => Box::new(self.db.read(|view| {
                        crate::spill::sort_plan(
                            &self.plan,
                            view,
                            self.options.query,
                            self.options.spill.clone().expect("spill selected"),
                            &self.options.cancellation,
                        )
                    })?),
                };
                let (rows, done) = sorted.fill(
                    max_rows,
                    self.options.query.memory_budget,
                    &self.options.cancellation,
                )?;
                self.state = if done {
                    State::Done
                } else {
                    State::Sorted(sorted)
                };
                Ok((!rows.is_empty()).then_some(StreamBatch::Rows(rows)))
            }
            State::Scan(mut scan) => {
                let (batch, done) = self
                    .db
                    .read(|view| scan.fill_columnar(view, &self.plan, &self.options, max_rows))?;
                self.state = if done { State::Done } else { State::Scan(scan) };
                Ok(batch)
            }
            State::ColumnarBuffered {
                batch,
                projection,
                offset,
            } => {
                let remaining = batch.row_count().saturating_sub(offset);
                let take = remaining.min(max_rows);
                if take == 0 {
                    self.state = State::Done;
                    return Ok(None);
                }
                let next_offset = offset + take;
                let cols = batch.columns();
                let per_row = std::mem::size_of::<Vec<Value>>().saturating_add(
                    projection
                        .len()
                        .saturating_mul(std::mem::size_of::<Value>()),
                );
                let upper_bound = take
                    .saturating_mul(per_row)
                    .saturating_add(batch.payload_bytes());
                let out = if upper_bound <= self.options.query.memory_budget {
                    self.state = if next_offset >= batch.row_count() {
                        State::Done
                    } else {
                        State::ColumnarBuffered {
                            batch: batch.clone(),
                            projection: projection.clone(),
                            offset: next_offset,
                        }
                    };
                    StreamBatch::Columnar {
                        batch,
                        projection,
                        rows: None,
                        offset,
                        len: take,
                    }
                } else {
                    let mut rows = Vec::with_capacity(take);
                    for row in offset..next_offset {
                        self.options.cancellation.check()?;
                        rows.push(
                            projection
                                .iter()
                                .map(|&col| cols[col].value(row))
                                .collect::<Result<Vec<_>>>()?,
                        );
                    }
                    self.state = if next_offset >= batch.row_count() {
                        State::Done
                    } else {
                        State::ColumnarBuffered {
                            batch,
                            projection,
                            offset: next_offset,
                        }
                    };
                    StreamBatch::Rows(rows)
                };
                Ok(Some(out))
            }
            State::Blocking => {
                if matches!(self.plan.projection, Projection::Aggregate { .. }) {
                    match self.db.read(|view| {
                        query::execute_aggregate_columnar_or_rows(
                            &self.plan,
                            view,
                            self.options.query,
                            Some(&self.options.cancellation),
                        )
                    })? {
                        query::AggregateStreamResult::Columnar { batch, projection } => {
                            let total = batch.row_count();
                            let take = total.min(max_rows);
                            if take == 0 {
                                self.state = State::Done;
                                return Ok(None);
                            }
                            let batch_arc = std::sync::Arc::new(batch);
                            let cols = batch_arc.columns();
                            let per_row = std::mem::size_of::<Vec<Value>>().saturating_add(
                                projection
                                    .len()
                                    .saturating_mul(std::mem::size_of::<Value>()),
                            );
                            let upper_bound = take
                                .saturating_mul(per_row)
                                .saturating_add(batch_arc.payload_bytes());
                            let out = if upper_bound <= self.options.query.memory_budget {
                                self.state = if take >= total {
                                    State::Done
                                } else {
                                    State::ColumnarBuffered {
                                        batch: batch_arc.clone(),
                                        projection: projection.clone(),
                                        offset: take,
                                    }
                                };
                                StreamBatch::Columnar {
                                    batch: batch_arc,
                                    projection,
                                    rows: None,
                                    offset: 0,
                                    len: take,
                                }
                            } else {
                                let mut rows = Vec::with_capacity(take);
                                for row in 0..take {
                                    self.options.cancellation.check()?;
                                    rows.push(
                                        projection
                                            .iter()
                                            .map(|&col| cols[col].value(row))
                                            .collect::<Result<Vec<_>>>()?,
                                    );
                                }
                                self.state = if take >= total {
                                    State::Done
                                } else {
                                    State::ColumnarBuffered {
                                        batch: batch_arc,
                                        projection,
                                        offset: take,
                                    }
                                };
                                StreamBatch::Rows(rows)
                            };
                            return Ok(Some(out));
                        }
                        query::AggregateStreamResult::Rows(raw_rows) => {
                            let mut rows = raw_rows.into_iter();
                            let mut batch = Vec::new();
                            for _ in 0..max_rows {
                                self.options.cancellation.check()?;
                                match rows.next() {
                                    Some(row) => batch.push(row),
                                    None => break,
                                }
                            }
                            self.options.cancellation.check()?;
                            self.state = if rows.len() == 0 {
                                State::Done
                            } else {
                                State::Buffered(rows)
                            };
                            return Ok((!batch.is_empty()).then_some(StreamBatch::Rows(batch)));
                        }
                    }
                }
                let mut rows = self
                    .db
                    .read(|view| {
                        query::execute(
                            &self.plan,
                            view,
                            self.options.query,
                            Some(&self.options.cancellation),
                        )
                    })?
                    .into_iter();
                let mut batch = Vec::new();
                for _ in 0..max_rows {
                    self.options.cancellation.check()?;
                    match rows.next() {
                        Some(row) => batch.push(row),
                        None => break,
                    }
                }
                self.options.cancellation.check()?;
                self.state = if rows.len() == 0 {
                    State::Done
                } else {
                    State::Buffered(rows)
                };
                Ok((!batch.is_empty()).then_some(StreamBatch::Rows(batch)))
            }
            State::Buffered(mut rows) => {
                let mut batch = Vec::new();
                for _ in 0..max_rows {
                    self.options.cancellation.check()?;
                    match rows.next() {
                        Some(row) => batch.push(row),
                        None => break,
                    }
                }
                self.options.cancellation.check()?;
                self.state = if rows.len() == 0 {
                    State::Done
                } else {
                    State::Buffered(rows)
                };
                Ok((!batch.is_empty()).then_some(StreamBatch::Rows(batch)))
            }
            State::Done | State::Failed => unreachable!("terminal states handled above"),
        }
    }
}
impl RowScan {
    #[inline]
    fn available(&self) -> usize {
        match (&self.selected, &self.batch) {
            (Some(selected), _) => selected.len(),
            (None, Some(batch)) => batch.row_count(),
            (None, None) => 0,
        }
    }
    #[inline]
    fn row_index(&self, pos: usize) -> usize {
        match &self.selected {
            Some(selected) => selected[pos],
            None => pos,
        }
    }
    fn apply_loaded_batch(
        &mut self,
        plan: &BoundQuery,
        batch: std::sync::Arc<ColumnBatch>,
        deleted: Option<std::sync::Arc<[u8]>>,
        selection: query::BatchSelection,
    ) -> Result<()> {
        self.selected = match selection {
            query::BatchSelection::Selected(sel) => Some(sel.into()),
            query::BatchSelection::PredicateSatisfied => {
                if deleted.is_none() {
                    None
                } else {
                    Some(
                        opendb_executor::filter_excluding(&batch, None, deleted.as_deref())?.into(),
                    )
                }
            }
            query::BatchSelection::Unfiltered => {
                if plan.predicate.is_none() && deleted.is_none() {
                    None
                } else {
                    Some(
                        opendb_executor::filter_excluding(
                            &batch,
                            plan.predicate.as_ref(),
                            deleted.as_deref(),
                        )?
                        .into(),
                    )
                }
            }
        };
        self.batch = Some(batch);
        Ok(())
    }
    fn load_next_source_batch(
        &mut self,
        view: &mut View<'_>,
        plan: &BoundQuery,
        memory_budget: usize,
        token: Option<&CancellationToken>,
    ) -> Result<bool> {
        self.batch = None;
        self.selected = None;
        self.position = 0;
        if !self.wave_checked {
            self.wave_checked = true;
            if plan.nonempty_text.is_empty()
                && plan.limit.is_none_or(|l| l > 1024)
                && let AccessPath::Analytics { root, revision } = plan.access_path
            {
                let segments =
                    query::analytics_candidate_segments(plan, view, root, revision)?.filter_live();
                if segments.len() >= 8 {
                    let out_mask = query::required_output_columns(plan);
                    let max_wave_bytes =
                        (memory_budget / 2).clamp(4 * 1024 * 1024, 32 * 1024 * 1024);
                    let workers = std::thread::available_parallelism()
                        .map_or(1, usize::from)
                        .clamp(1, 8);
                    let max_dense_wave = workers.clamp(1, 4);
                    self.wave = Some(AnalyticsWaveState {
                        segments,
                        cursor: 0,
                        next_wave_len: max_dense_wave,
                        max_wave_bytes,
                        max_dense_wave,
                        ready: std::collections::VecDeque::new(),
                        out_mask,
                    });
                } else {
                    self.source = Some(Source::new_for_stream(plan, view)?);
                }
            } else {
                self.source = Some(Source::new_for_stream(plan, view)?);
            }
        }
        if let Some(wave) = &mut self.wave {
            while wave.ready.is_empty() && wave.cursor < wave.segments.len() {
                if let Some(t) = token {
                    t.check()?;
                }
                let workers = std::thread::available_parallelism()
                    .map_or(1, usize::from)
                    .clamp(1, 8);
                let wave_len = wave.next_wave_len.min(wave.segments.len() - wave.cursor);
                let wave_start = wave.cursor;
                wave.cursor += wave_len;
                let active_workers = workers.min(wave_len).max(1);
                let mut wave_matched_segs = 0usize;
                let mut wave_retained_bytes = 0usize;

                if view.changes.pages.is_empty()
                    && let Some(mmap_store) = view.storage.committed_mmap_store()
                {
                    let (cached_batches, cached_dels) = query::snapshot_segment_cache_hits(
                        view.columns,
                        &plan.table,
                        &wave.segments,
                        wave_start,
                        wave_len,
                        &wave.out_mask,
                        plan.predicate.as_ref(),
                    );
                    let shared_segs = wave.segments.clone();
                    let shared_table = std::sync::Arc::new(plan.table.clone());
                    let shared_mask: std::sync::Arc<[bool]> =
                        std::sync::Arc::from(wave.out_mask.clone());
                    let shared_pred = plan.predicate.clone().map(std::sync::Arc::new);
                    let shared_batches = std::sync::Arc::new(cached_batches);
                    let shared_dels = std::sync::Arc::new(cached_dels);
                    let shared_token = token.cloned();
                    let next_idx = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
                    let aborted = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                    type WaveSlot =
                        std::sync::Mutex<Option<Result<Option<query::LoadedSegmentBatch>>>>;
                    let slots: std::sync::Arc<Vec<WaveSlot>> = std::sync::Arc::new(
                        (0..wave_len).map(|_| std::sync::Mutex::new(None)).collect(),
                    );

                    let w_slots = slots.clone();
                    let w_aborted = aborted.clone();
                    let w_next = next_idx.clone();
                    crate::pool::run_analytics_workers(active_workers, move |_| {
                        let mut local_store = mmap_store.clone();
                        let mut disable_stage2 = false;
                        let mut late_checked = 0usize;
                        let mut late_skipped = 0usize;
                        let mut any_sparse = false;
                        let pred_ref = shared_pred.as_deref();
                        let tok_ref = shared_token.as_ref();
                        loop {
                            if w_aborted.load(std::sync::atomic::Ordering::Relaxed) {
                                break;
                            }
                            if let Some(t) = tok_ref
                                && let Err(err) = t.check()
                            {
                                w_aborted.store(true, std::sync::atomic::Ordering::Relaxed);
                                let idx = w_next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                if let Some(slot) = w_slots.get(idx) {
                                    *slot.lock().expect("wave slot mutex") = Some(Err(err));
                                }
                                break;
                            }
                            let idx = w_next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            if idx >= wave_len {
                                break;
                            }
                            let seg = shared_segs.seg(wave_start + idx);
                            let res = query::load_analytics_segment_with_store(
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
                            );
                            if res.is_err() {
                                w_aborted.store(true, std::sync::atomic::Ordering::Relaxed);
                            }
                            *w_slots[idx].lock().expect("wave slot mutex") = Some(res);
                        }
                    });
                    for slot in slots.iter() {
                        if let Some(res) = slot.lock().expect("wave slot mutex").take()
                            && let Some(found) = res?
                        {
                            wave_matched_segs += 1;
                            wave_retained_bytes =
                                wave_retained_bytes.saturating_add(found.0.retained_bytes());
                            wave.ready.push_back(found);
                        }
                    }
                } else {
                    let storage = &*view.storage;
                    let changes = &*view.changes;
                    let col_cache = &*view.columns;
                    let table = &plan.table;
                    let out_mask = &wave.out_mask;
                    let segs_ref = &wave.segments;
                    let next_idx = std::sync::atomic::AtomicUsize::new(0);
                    let aborted = std::sync::atomic::AtomicBool::new(false);
                    let slots: Vec<_> =
                        (0..wave_len).map(|_| std::sync::Mutex::new(None)).collect();
                    std::thread::scope(|s| {
                        for _ in 0..active_workers {
                            s.spawn(|| {
                                let mut pages =
                                    crate::transaction::lookup::LookupPages::new(storage, changes);
                                let mut disable_stage2 = false;
                                let mut late_checked = 0usize;
                                let mut late_skipped = 0usize;
                                loop {
                                    if aborted.load(std::sync::atomic::Ordering::Relaxed) {
                                        break;
                                    }
                                    if let Some(t) = token
                                        && let Err(err) = t.check()
                                    {
                                        aborted.store(true, std::sync::atomic::Ordering::Relaxed);
                                        let idx = next_idx
                                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                        if let Some(slot) = slots.get(idx) {
                                            *slot.lock().expect("wave slot mutex") = Some(Err(err));
                                        }
                                        break;
                                    }
                                    let idx =
                                        next_idx.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                    if idx >= wave_len {
                                        break;
                                    }
                                    let seg = segs_ref.seg(wave_start + idx);
                                    let res = query::load_analytics_segment_worker(
                                        &mut pages,
                                        col_cache,
                                        table,
                                        seg,
                                        out_mask,
                                        plan.predicate.as_ref(),
                                        &mut disable_stage2,
                                        &mut late_checked,
                                        &mut late_skipped,
                                    );
                                    if res.is_err() {
                                        aborted.store(true, std::sync::atomic::Ordering::Relaxed);
                                    }
                                    *slots[idx].lock().expect("wave slot mutex") = Some(res);
                                }
                            });
                        }
                    });
                    for slot in slots {
                        if let Some(res) = slot.into_inner().expect("wave slot mutex")
                            && let Some(found) = res?
                        {
                            wave_matched_segs += 1;
                            wave_retained_bytes =
                                wave_retained_bytes.saturating_add(found.0.retained_bytes());
                            wave.ready.push_back(found);
                        }
                    }
                }
                wave.next_wave_len = match wave_retained_bytes.checked_div(wave_matched_segs) {
                    None => (wave_len * 2).clamp(wave.max_dense_wave, 32),
                    Some(avg_seg_bytes) => {
                        (wave.max_wave_bytes / avg_seg_bytes.max(1)).clamp(1, wave.max_dense_wave)
                    }
                };
            }
            if let Some((batch, deleted, selection)) = wave.ready.pop_front() {
                self.apply_loaded_batch(plan, batch, deleted, selection)?;
                return Ok(true);
            }
            self.wave = None;
            self.source = Source::heap_tail_source(plan);
        }
        let Some(source) = &mut self.source else {
            return Ok(false);
        };
        let Some((batch, deleted, selection)) =
            source.next_batch_with_selection(view, &plan.table)?
        else {
            return Ok(false);
        };
        self.apply_loaded_batch(plan, batch, deleted, selection)?;
        Ok(true)
    }
    fn fill_columnar(
        &mut self,
        view: &mut View<'_>,
        plan: &BoundQuery,
        options: &StreamOptions,
        max_rows: usize,
    ) -> Result<(Option<StreamBatch>, bool)> {
        let Projection::Rows(columns) = &plan.projection else {
            unreachable!("row stream bound at creation")
        };
        options.cancellation.check()?;
        loop {
            if plan.limit.is_some_and(|limit| self.emitted >= limit) {
                return Ok((None, true));
            }
            let avail = self.available();
            if self.position >= avail {
                options.cancellation.check()?;
                if !self.load_next_source_batch(
                    view,
                    plan,
                    options.query.memory_budget,
                    Some(&options.cancellation),
                )? {
                    return Ok((None, true));
                }
                continue;
            }
            if self.skipped < plan.offset {
                let skip = (plan.offset - self.skipped).min(avail - self.position);
                self.skipped += skip;
                self.position += skip;
                continue;
            }
            let remaining_limit = plan
                .limit
                .map_or(usize::MAX, |limit| limit.saturating_sub(self.emitted));
            let take = (avail - self.position).min(max_rows).min(remaining_limit);
            if take == 0 {
                return Ok((None, true));
            }
            let batch = self.batch.as_ref().expect("selection owns a batch");
            let per_row = std::mem::size_of::<Vec<Value>>()
                .saturating_add(columns.len().saturating_mul(std::mem::size_of::<Value>()));
            let upper_bound = take
                .saturating_mul(per_row)
                .saturating_add(batch.payload_bytes());
            if upper_bound <= options.query.memory_budget {
                let start = self.position;
                self.position += take;
                self.emitted += take;
                let done = plan.limit.is_some_and(|limit| self.emitted >= limit);
                options.cancellation.check()?;
                return Ok((
                    Some(StreamBatch::Columnar {
                        batch: batch.clone(),
                        projection: columns.clone(),
                        rows: self.selected.clone(),
                        offset: start,
                        len: take,
                    }),
                    done,
                ));
            }
            let (rows, done) = self.fill(view, plan, options, max_rows)?;
            return Ok(((!rows.is_empty()).then_some(StreamBatch::Rows(rows)), done));
        }
    }
    fn fill(
        &mut self,
        view: &mut View<'_>,
        plan: &BoundQuery,
        options: &StreamOptions,
        max_rows: usize,
    ) -> Result<(Vec<Vec<Value>>, bool)> {
        let Projection::Rows(columns) = &plan.projection else {
            unreachable!("row stream bound at creation")
        };
        let mut output = Vec::new();
        let mut bytes = 0usize;
        while output.len() < max_rows {
            options.cancellation.check()?;
            if plan.limit.is_some_and(|limit| self.emitted >= limit) {
                return Ok((output, true));
            }
            let avail = self.available();
            if self.position >= avail {
                if !self.load_next_source_batch(
                    view,
                    plan,
                    options.query.memory_budget,
                    Some(&options.cancellation),
                )? {
                    return Ok((output, true));
                }
                continue;
            }
            if self.skipped < plan.offset {
                self.skipped += 1;
                self.position += 1;
                continue;
            }
            let row = self.row_index(self.position);
            let batch = self.batch.as_ref().expect("selection owns a batch");
            let values = columns
                .iter()
                .map(|column| batch.columns()[*column].value(row))
                .collect::<Result<Vec<_>>>()?;
            let size = row_bytes(&values);
            if size > options.query.memory_budget {
                return Err(Error::Invalid(
                    "stream row exceeds output batch memory budget".into(),
                ));
            }
            let new_bytes = bytes
                .checked_add(size)
                .ok_or_else(|| Error::Invalid("stream batch size overflow".into()))?;
            if new_bytes > options.query.memory_budget {
                break;
            } // Retry this row in the next batch.
            bytes = new_bytes;
            self.position += 1;
            self.emitted += 1;
            output.push(values);
        }
        options.cancellation.check()?;
        Ok((
            output,
            plan.limit.is_some_and(|limit| self.emitted >= limit),
        ))
    }
}
