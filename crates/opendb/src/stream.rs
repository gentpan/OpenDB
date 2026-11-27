use crate::{
    AccessPath, BoundQuery, CancellationToken, ColumnBatch, Database, Error, OutputColumn, Query,
    QueryOptions, Result, Value,
};
use crate::{
    query::{self, Source, row_bytes},
    transaction::View,
};
use opendb_planner::Projection;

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
    db: &'db mut Database,
    plan: BoundQuery,
    options: StreamOptions,
    state: State,
}
enum State {
    Scan(Box<RowScan>),
    Blocking,
    Buffered(std::vec::IntoIter<Vec<Value>>),
    External,
    ExternalAggregate,
    Sorted(Box<crate::spill::SortedRows>),
    Done,
    Failed,
}
#[derive(Default)]
struct RowScan {
    source: Option<Source>,
    batch: Option<std::sync::Arc<ColumnBatch>>,
    selected: Vec<usize>,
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
            db: self,
            plan,
            options,
            state,
        })
    }
}
impl QueryStream<'_> {
    pub fn columns(&self) -> &[OutputColumn] {
        &self.plan.columns
    }
    pub fn access_path(&self) -> &AccessPath {
        &self.plan.access_path
    }
    /// Returns None only at end. On error, staged buffers are released and the cursor
    /// becomes failed; drop it before continuing to use the database.
    pub fn next_batch(&mut self) -> Result<Option<Vec<Vec<Value>>>> {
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
                Ok((!rows.is_empty()).then_some(rows))
            }
            State::Scan(mut scan) => {
                let (rows, done) = self
                    .db
                    .read(|view| scan.fill(view, &self.plan, &self.options, max_rows))?;
                self.state = if done { State::Done } else { State::Scan(scan) };
                Ok((!rows.is_empty()).then_some(rows))
            }
            State::Blocking | State::Buffered(_) => {
                let mut rows = match state {
                    State::Buffered(rows) => rows,
                    _ => self
                        .db
                        .read(|view| {
                            query::execute(
                                &self.plan,
                                view,
                                self.options.query,
                                Some(&self.options.cancellation),
                            )
                        })?
                        .into_iter(),
                };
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
                Ok((!batch.is_empty()).then_some(batch))
            }
            State::Done | State::Failed => unreachable!("terminal states handled above"),
        }
    }
}
impl RowScan {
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
        if self.source.is_none() {
            self.source = Some(Source::new(plan, view)?);
        }
        let mut output = Vec::new();
        let mut bytes = 0usize;
        while output.len() < max_rows {
            options.cancellation.check()?;
            if plan.limit.is_some_and(|limit| self.emitted >= limit) {
                return Ok((output, true));
            }
            if self.position >= self.selected.len() {
                self.batch = None;
                self.selected.clear();
                self.position = 0;
                let Some(batch) = self
                    .source
                    .as_mut()
                    .expect("source initialized")
                    .next_batch(view, &plan.table)?
                else {
                    return Ok((output, true));
                };
                self.selected = opendb_executor::filter(&batch, plan.predicate.as_ref())?;
                self.batch = Some(batch);
                continue;
            }
            if self.skipped < plan.offset {
                self.skipped += 1;
                self.position += 1;
                continue;
            }
            let row = self.selected[self.position];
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
