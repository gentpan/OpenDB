//! Bounded-state external aggregation. Each aggregate sorts a separate stable scan;
//! intermediate summaries are joined two at a time using the shared spill quota.
use super::*;
use crate::DataType;
use opendb_executor::{Aggregate, RunningAverage};

fn column(data_type: DataType, nullable: bool) -> OutputColumn {
    OutputColumn {
        name: String::new(),
        data_type,
        nullable,
    }
}
fn ascending(column: usize) -> BoundOrder {
    BoundOrder {
        column,
        descending: false,
        nulls_first: true,
    }
}
fn summary_columns() -> Vec<OutputColumn> {
    vec![column(DataType::Blob, false), column(DataType::Blob, false)]
}
fn normalize(value: Value) -> Result<Value> {
    match value {
        Value::Float(value) if !value.is_finite() => Err(Error::Unsupported(
            "nonfinite float grouping/distinct semantics".into(),
        )),
        Value::Float(0.0) => Ok(Value::Float(0.0)),
        value => Ok(value),
    }
}
fn check_row(row: &[Value], query: QueryOptions) -> Result<()> {
    if row_bytes(row) > query.memory_budget {
        Err(Error::Invalid(
            "external aggregate row exceeds memory budget".into(),
        ))
    } else {
        Ok(())
    }
}
fn blob(value: Value) -> Result<Vec<u8>> {
    match value {
        Value::Blob(value) => Ok(value),
        _ => Err(Error::Corrupt("external aggregate summary schema".into())),
    }
}
fn unpack(row: Vec<Value>) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut row = row.into_iter();
    let key = blob(
        row.next()
            .ok_or_else(|| Error::Corrupt("missing summary key".into()))?,
    )?;
    let values = blob(
        row.next()
            .ok_or_else(|| Error::Corrupt("missing summary values".into()))?,
    )?;
    if row.next().is_some() {
        return Err(Error::Corrupt("extra summary column".into()));
    }
    Ok((key, values))
}
struct Summary {
    space: Space,
    run: Run,
}
#[derive(Default)]
struct State {
    count: i64,
    sum: i64,
    seen: bool,
    previous: Option<Value>,
    extreme: Option<Value>,
    average: RunningAverage,
}
impl State {
    fn consume(&mut self, spec: &Aggregate, value: Value) -> Result<()> {
        if matches!(value, Value::Null) {
            return Ok(());
        }
        match spec {
            Aggregate::CountStar | Aggregate::Count { .. } => self.increment()?,
            Aggregate::CountDistinct { .. } => {
                if self.previous.as_ref() != Some(&value) {
                    self.increment()?;
                    self.previous = Some(value);
                }
            }
            Aggregate::SumInteger { .. } => {
                let Value::Integer(value) = value else {
                    return Err(Error::Corrupt("external SUM input type".into()));
                };
                self.sum = self
                    .sum
                    .checked_add(value)
                    .ok_or_else(|| Error::Invalid("SUM INTEGER overflow".into()))?;
                self.seen = true;
            }
            Aggregate::Min { .. } | Aggregate::Max { .. } => {
                let replace = self.extreme.as_ref().is_none_or(|old| {
                    let order = crate::query::compare_nonnull(&value, old);
                    if matches!(spec, Aggregate::Min { .. }) {
                        order.is_lt()
                    } else {
                        order.is_gt()
                    }
                });
                if replace {
                    self.extreme = Some(value);
                }
            }
            Aggregate::Average { .. } => self.average.consume(&value)?,
        }
        Ok(())
    }
    fn increment(&mut self) -> Result<()> {
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
        Ok(())
    }
    fn value(&self, spec: &Aggregate) -> Value {
        if matches!(spec, Aggregate::Min { .. } | Aggregate::Max { .. }) {
            return self.extreme.clone().unwrap_or(Value::Null);
        }
        if matches!(spec, Aggregate::Average { .. }) {
            return self.average.value();
        }
        if matches!(spec, Aggregate::SumInteger { .. }) {
            if self.seen {
                Value::Integer(self.sum)
            } else {
                Value::Null
            }
        } else {
            Value::Integer(self.count)
        }
    }
}
fn emit_summary(
    writer: &mut Writer,
    space: &mut Space,
    key: Vec<u8>,
    value: Value,
    query: QueryOptions,
) -> Result<()> {
    let row = [Value::Blob(key), Value::Blob(encode_record(&[value])?)];
    check_row(&row, query)?;
    writer.push(space, &row)
}
fn one_aggregate(
    plan: &BoundQuery,
    view: &mut View<'_>,
    keys: &[usize],
    spec: &Aggregate,
    base: &Space,
    query: QueryOptions,
    token: &CancellationToken,
) -> Result<Summary> {
    let ty = match spec {
        Aggregate::CountStar | Aggregate::Count { .. } | Aggregate::SumInteger { .. } => {
            DataType::Integer
        }
        Aggregate::CountDistinct { column }
        | Aggregate::Min { column }
        | Aggregate::Max { column }
        | Aggregate::Average { column } => plan.input_types()[*column],
    };
    let mut order = vec![ascending(0)];
    if matches!(spec, Aggregate::CountDistinct { .. }) {
        order.push(ascending(1));
    }
    order.push(ascending(2));
    let columns = vec![
        column(DataType::Blob, false),
        column(ty, true),
        column(DataType::Integer, false),
    ];
    let mut sorter = Sorter::new(base.fork(), query, columns, order, token);
    opendb_executor::validate_predicate(&plan.input_types(), plan.predicate.as_ref())?;
    let mut source = Source::new(plan, view)?;
    let mut ordinal = 0i64;
    while let Some((batch, deleted, selection)) =
        source.next_batch_with_selection(view, &plan.table)?
    {
        token.check()?;
        let rows = match selection {
            crate::query::BatchSelection::Selected(sel) => sel,
            crate::query::BatchSelection::PredicateSatisfied => {
                opendb_executor::filter_excluding(&batch, None, deleted.as_deref())?
            }
            crate::query::BatchSelection::Unfiltered => opendb_executor::filter_excluding(
                &batch,
                plan.predicate.as_ref(),
                deleted.as_deref(),
            )?,
        };
        for row in rows {
            token.check()?;
            let key = keys
                .iter()
                .map(|key| normalize(batch.columns()[*key].value(row)?))
                .collect::<Result<Vec<_>>>()?;
            // Group-key state, including hidden GROUP BY columns, must fit too.
            check_row(&key, query)?;
            let value = match spec {
                Aggregate::CountStar => Value::Integer(1),
                Aggregate::Count { column } => {
                    if matches!(batch.columns()[*column].value(row)?, Value::Null) {
                        Value::Null
                    } else {
                        Value::Integer(1)
                    }
                }
                Aggregate::SumInteger { column } => batch.columns()[*column].value(row)?,
                Aggregate::Min { column }
                | Aggregate::Max { column }
                | Aggregate::Average { column } => normalize(batch.columns()[*column].value(row)?)?,
                Aggregate::CountDistinct { column } => {
                    normalize(batch.columns()[*column].value(row)?)?
                }
            };
            sorter.push(vec![
                Value::Blob(encode_record(&key)?),
                value,
                Value::Integer(ordinal),
            ])?;
            ordinal = ordinal.checked_add(1).ok_or_else(|| {
                Error::Invalid("external aggregate input ordinal overflow".into())
            })?;
        }
    }
    let mut rows = sorter.finish(0, None)?;
    let mut space = base.fork();
    let mut writer = Writer::dynamic(&mut space, 2)?;
    let mut key: Option<Vec<u8>> = None;
    let mut state = State::default();
    loop {
        token.check()?;
        let (mut batch, _) = rows.fill(1, query.memory_budget, token)?;
        let Some(row) = batch.pop() else {
            break;
        };
        let mut row = row.into_iter();
        let next = blob(row.next().expect("sort input key"))?;
        if key.as_ref().is_some_and(|previous| *previous != next) {
            emit_summary(
                &mut writer,
                &mut space,
                key.take().expect("group exists"),
                state.value(spec),
                query,
            )?;
            state = State::default();
        }
        key = Some(next);
        state.consume(spec, row.next().expect("sort input value"))?;
    }
    if let Some(key) = key {
        emit_summary(&mut writer, &mut space, key, state.value(spec), query)?;
    } else if keys.is_empty() {
        emit_summary(
            &mut writer,
            &mut space,
            encode_record(&[])?,
            state.value(spec),
            query,
        )?;
    }
    token.check()?;
    Ok(Summary {
        space,
        run: writer.finish()?,
    })
}
fn join_summaries(
    mut left: Summary,
    mut right: Summary,
    base: &Space,
    query: QueryOptions,
    width: usize,
    token: &CancellationToken,
) -> Result<Summary> {
    let columns = summary_columns();
    let order = [ascending(0)];
    if left
        .run
        .max_row
        .checked_add(right.run.max_row)
        .is_none_or(|n| n > query.memory_budget)
    {
        return Err(Error::Invalid(
            "external aggregate summary merge exceeds memory budget".into(),
        ));
    }
    let mut a = Reader::open(&left.space, &left.run, 2)?;
    let mut b = Reader::open(&right.space, &right.run, 2)?;
    let mut space = base.fork();
    let mut writer = Writer::dynamic(&mut space, 2)?;
    loop {
        token.check()?;
        match (a.next(&columns, &order)?, b.next(&columns, &order)?) {
            (None, None) => break,
            (Some(a), Some(b)) => {
                let (key, values) = unpack(a)?;
                let (other_key, other_values) = unpack(b)?;
                if key != other_key {
                    return Err(Error::Corrupt("aggregate summary groups differ".into()));
                }
                let mut values = decode_record(&values)?;
                let mut next = decode_record(&other_values)?;
                if values.len() != width || next.len() != 1 {
                    return Err(Error::Corrupt("aggregate summary width".into()));
                }
                values.append(&mut next);
                let row = [Value::Blob(key), Value::Blob(encode_record(&values)?)];
                check_row(&values, query)?;
                check_row(&row, query)?;
                writer.push(&mut space, &row)?;
            }
            _ => return Err(Error::Corrupt("aggregate summary row counts differ".into())),
        }
    }
    let run = writer.finish()?;
    drop((a, b));
    left.space.cleanup()?;
    right.space.cleanup()?;
    Ok(Summary { space, run })
}
pub(crate) fn aggregate_plan(
    plan: &BoundQuery,
    view: &mut View<'_>,
    query: QueryOptions,
    options: SpillOptions,
    token: &CancellationToken,
) -> Result<SortedRows> {
    let Projection::Aggregate {
        keys,
        aggregates,
        output,
    } = &plan.projection
    else {
        return Err(Error::Invalid(
            "external aggregation needs an aggregate plan".into(),
        ));
    };
    token.check()?;
    let base = Space::new(options);
    let mut summary: Option<Summary> = None;
    for (index, spec) in aggregates.iter().enumerate() {
        token.check()?;
        let next = one_aggregate(plan, view, keys, spec, &base, query, token)?;
        summary = Some(match summary {
            Some(previous) => join_summaries(previous, next, &base, query, index, token)?,
            None => next,
        });
    }
    let mut summary =
        summary.ok_or_else(|| Error::Invalid("external aggregation dimensions".into()))?;
    let columns = summary_columns();
    let order = [ascending(0)];
    let mut reader = Reader::open(&summary.space, &summary.run, 2)?;
    let mut sorter = Sorter::new(
        base.fork(),
        query,
        plan.columns.clone(),
        plan.order.clone(),
        token,
    );
    let mut output_space = base.fork();
    let mut writer = if plan.order.is_empty() {
        Some(Writer::dynamic(&mut output_space, plan.columns.len())?)
    } else {
        None
    };
    while let Some(row) = reader.next(&columns, &order)? {
        token.check()?;
        let (key, values) = unpack(row)?;
        let mut values = decode_record(&values)?;
        let mut all = decode_record(&key)?;
        if all.len() != keys.len() || values.len() != aggregates.len() {
            return Err(Error::Corrupt("external aggregate result width".into()));
        }
        all.append(&mut values);
        check_row(&all, query)?;
        let row = output
            .iter()
            .map(|index| all[*index].clone())
            .collect::<Vec<_>>();
        check_row(&row, query)?;
        if let Some(writer) = &mut writer {
            writer.push(&mut output_space, &row)?;
        } else {
            sorter.push(row)?;
        }
    }
    drop(reader);
    summary.space.cleanup()?;
    token.check()?;
    if let Some(writer) = writer {
        let run = writer.finish()?;
        SortedRows::from_run(
            output_space,
            &run,
            plan.columns.clone(),
            vec![],
            plan.offset,
            plan.limit,
        )
    } else {
        sorter.finish(plan.offset, plan.limit)
    }
}
