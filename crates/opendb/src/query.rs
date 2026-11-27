use crate::{
    CancellationToken, ColumnBatch, Database, Error, HashAggregate, RecordId, Result, Value,
    decode_table_row, transaction::View,
};
use opendb_catalog::Table;
use opendb_executor::filter;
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

// A query owns one source; keep its bounded cursors inline without adding a
// heap allocation to every fused scan. The larger variant includes CAT5 masks.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Source {
    Heap(HeapCursor),
    Columns(opendb_column::SnapshotCursor),
    ColumnsThenTail {
        columns: opendb_column::SnapshotCursor,
        tail: HeapCursor,
        columns_done: bool,
        expected: u64,
        observed: u64,
        shadow: Option<crate::overlay::Shadow>,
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
        if let Some(snapshot) = crate::hybrid::current_snapshot(table) {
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
        Ok(match plan.access_path {
            AccessPath::HeapScan => Self::Heap(plan.table.heap().cursor()),
            AccessPath::Empty => Self::Empty,
            AccessPath::ColumnSnapshot { root, revision } => {
                if !crate::hybrid::current_snapshot(&plan.table)
                    .is_some_and(|snapshot| snapshot.root == root && snapshot.revision == revision)
                {
                    return Err(Error::Corrupt("planned snapshot is not current".into()));
                }
                Self::scan(&plan.table)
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
        })
    }
    pub(crate) fn next_batch(
        &mut self,
        view: &mut View<'_>,
        table: &Table,
    ) -> Result<Option<std::sync::Arc<ColumnBatch>>> {
        let rows = match self {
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
                            return Ok(Some(batch));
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
                return Ok(batch);
            }
            Self::Columns(cursor) => {
                let batch =
                    cursor.next_batch_with(view, |view, segment| view.load_column(segment))?;
                if let Some(batch) = &batch {
                    crate::hybrid::validate_batch(table, batch)?;
                }
                return Ok(batch);
            }
            Self::Heap(cursor) => {
                return Self::heap_batch(cursor, view, table);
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
                cursor.next_batch(view,1024)?.into_iter().map(|(key,id)| {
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
        Ok(Some(std::sync::Arc::new(ColumnBatch::from_rows(
            &types, &rows,
        )?)))
    }
    fn heap_batch(
        cursor: &mut HeapCursor,
        view: &mut View<'_>,
        table: &Table,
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
        let mut builder = opendb_column::RowBatchBuilder::new(&types, &nullable, 1024)?;
        if cursor.visit_batch(view, 1024, |_, bytes| builder.push_record(bytes))? == 0 {
            Ok(None)
        } else {
            Ok(Some(std::sync::Arc::new(builder.finish()?)))
        }
    }
}

// The entire record is still decoded and schema/index/predicate checked first.
// Ordered unique projections can transfer owned strings instead of cloning them.
fn project_owned(values: Vec<Value>, columns: &[usize]) -> Vec<Value> {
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
    let bytes = table
        .heap()
        .with_record(view, id, |bytes| decode_table_row(table, bytes))?
        .ok_or_else(|| Error::Corrupt("planned index points to a deleted row".into()))?;
    let values = bytes;
    let pk = table.primary_key.as_ref().expect("planned index exists");
    if !matches!(values.get(pk.column), Some(Value::Integer(key)) if *key == requested) {
        return Err(Error::Corrupt("index key does not match heap row".into()));
    }
    Ok(values)
}

fn project_record(
    table: &Table,
    bytes: &[u8],
    indices: &[usize],
    requested: i64,
) -> Result<Vec<Value>> {
    let mut fields = Vec::with_capacity(table.schema.columns.len());
    let count = opendb_common::visit_record(bytes, |_, value| {
        fields.push(value);
        Ok(())
    })?;
    if count != table.schema.columns.len() {
        return Err(Error::Corrupt("record column count".into()));
    }
    for (field, value) in table.schema.columns.iter().zip(&fields) {
        match value.data_type() {
            Some(ty) if ty != field.data_type => {
                return Err(Error::Corrupt("record schema mismatch".into()));
            }
            None if !field.nullable => return Err(Error::Corrupt("record schema mismatch".into())),
            _ => {}
        }
    }
    let pk = table
        .primary_key
        .as_ref()
        .expect("planned index exists")
        .column;
    if !matches!(fields[pk], opendb_common::RecordValue::Integer(v) if v == requested) {
        return Err(Error::Corrupt("index key does not match heap row".into()));
    }
    Ok(indices
        .iter()
        .map(|&index| fields[index].into_owned())
        .collect())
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
        let mut empty = crate::transaction::Changes::new(&self.storage);
        let (table, changes) = match &mut self.pending {
            Some(crate::transaction::Pending { catalog, changes }) => {
                (catalog.table(&query.table)?, changes)
            }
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
        let mut indices = Vec::with_capacity(query.select.len());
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
            indices.push(index);
            output.push(OutputColumn {
                name: field.name.clone(),
                data_type: field.data_type,
                nullable: field.nullable,
            });
        }
        if options.memory_budget == 0 || options.max_buffered_rows == 0 {
            return Err(Error::Invalid("query budgets must be nonzero".into()));
        }
        self.storage.healthy()?;
        let mut view = View {
            storage: &mut self.storage,
            changes,
            columns: &mut self.column_cache,
        };
        let mut buffer = RowBuffer::new(options, &[], None, 0);
        if let Some(id) = (BTree { anchor: pk.anchor }).get(&mut view, key)? {
            // Includes complete record/schema validation and index-key checking.
            let values = table
                .heap()
                .with_record(&mut view, id, |bytes| {
                    project_record(table, bytes, &indices, key)
                })?
                .ok_or_else(|| Error::Corrupt("planned index points to a deleted row".into()))?;
            buffer.push(values)?;
        }
        Ok(Some(QueryResult {
            columns: output,
            rows: buffer.rows,
            access_path: AccessPath::PrimaryKeyLookup(key),
        }))
    }
    /// Bind parser-independent query IR. This is not an SQL string interface.
    pub fn plan_query(&self, query: &Query, parameters: &[Value]) -> Result<BoundQuery> {
        bind(
            self.active_catalog().table(&query.table)?,
            query,
            parameters,
        )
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
    let types: Vec<_> = plan
        .table
        .schema
        .columns
        .iter()
        .map(|c| c.data_type)
        .collect();
    opendb_executor::validate_predicate(&types, plan.predicate.as_ref())?;
    if plan.limit == Some(0) {
        return Ok(Vec::new());
    }
    let mut source = Source::new(plan, view)?;
    let mut buffer = RowBuffer::new(options, &plan.order, plan.limit, plan.offset);
    if let (Source::Lookup { id, key }, Projection::Rows(columns)) = (&source, &plan.projection) {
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
            let mut skipped = 0usize;
            let ordered = !plan.order.is_empty();
            'scan: while let Some(batch) = source.next_batch(view, &plan.table)? {
                if let Some(token) = token {
                    token.check()?;
                }
                let selected = filter(&batch, plan.predicate.as_ref())?;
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
            while let Some(batch) = source.next_batch(view, &plan.table)? {
                if let Some(token) = token {
                    operator.consume_with_cancellation(&batch, plan.predicate.as_ref(), token)?;
                } else {
                    operator.consume(&batch, plan.predicate.as_ref())?;
                }
            }
            let rows = if let Some(token) = token {
                operator.finish_with_cancellation(token)?
            } else {
                operator.finish()?
            };
            for row in rows {
                if let Some(token) = token {
                    token.check()?;
                }
                buffer.push(output.iter().map(|column| row[*column].clone()).collect())?;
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

fn compare_nonnull(a: &Value, b: &Value) -> Ordering {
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
