//! Batch filter and incremental hash aggregation foundation, without SQL planning.
mod filter;
pub use filter::{Compare, Predicate, Truth, filter, matches_row, validate_predicate};
use opendb_column::{ColumnBatch, ColumnVector, MAX_BATCH_ROWS};
use opendb_common::{CancellationToken, DataType, Error, Result, Value, sort_with_cancellation};
use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::sync::Arc;

static ALL_ROWS: [usize; MAX_BATCH_ROWS] = {
    let mut rows = [0; MAX_BATCH_ROWS];
    let mut index = 0;
    while index < rows.len() {
        rows[index] = index;
        index += 1;
    }
    rows
};

#[derive(Clone, Debug)]
pub enum Aggregate {
    CountStar,
    Count { column: usize },
    CountDistinct { column: usize },
    SumInteger { column: usize },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Key {
    Null,
    Integer(i64),
    Boolean(bool),
    Float(u64),
    Text(Arc<str>),
    Blob(Vec<u8>),
}
impl Key {
    fn from_value(value: Value) -> Result<Self> {
        Ok(match value {
            Value::Null => Self::Null,
            Value::Integer(v) => Self::Integer(v),
            Value::Boolean(v) => Self::Boolean(v),
            Value::Text(v) => Self::Text(Arc::from(v)),
            Value::Blob(v) => Self::Blob(v),
            Value::Float(v) => {
                if !v.is_finite() {
                    return Err(Error::Unsupported(
                        "nonfinite float grouping/distinct semantics".into(),
                    ));
                }
                let bits = if v == 0.0 { 0 } else { v.to_bits() };
                Self::Float(if bits >> 63 == 0 {
                    bits ^ (1 << 63)
                } else {
                    !bits
                })
            }
        })
    }
    fn from_column(column: &ColumnVector, row: usize) -> Result<Self> {
        if column.data_type() == DataType::Text {
            return Ok(column
                .text_value(row)?
                .map_or(Self::Null, |text| Self::Text(text.clone())));
        }
        Self::from_value(column.value(row)?)
    }
    fn value(&self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Integer(v) => Value::Integer(*v),
            Self::Boolean(v) => Value::Boolean(*v),
            Self::Text(v) => Value::Text(v.to_string()),
            Self::Blob(v) => Value::Blob(v.clone()),
            Self::Float(v) => Value::Float(f64::from_bits(if v >> 63 != 0 {
                v ^ (1 << 63)
            } else {
                !v
            })),
        }
    }
    fn charge(&self) -> usize {
        64 + match self {
            Self::Text(v) => v.len(),
            Self::Blob(v) => v.len(),
            _ => 0,
        }
    }
}

// The common single-column GROUP BY need not allocate a Vec for every input
// row. All keys in one operator have the same shape, retaining prior ordering.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum GroupKey {
    Global,
    Single(Key),
    Multiple(Vec<Key>),
}
impl GroupKey {
    fn from_row(keys: &[usize], batch: &ColumnBatch, row: usize) -> Result<Self> {
        Ok(match keys {
            [] => Self::Global,
            [column] => Self::Single(Key::from_column(&batch.columns()[*column], row)?),
            _ => Self::Multiple(
                keys.iter()
                    .map(|column| Key::from_column(&batch.columns()[*column], row))
                    .collect::<Result<_>>()?,
            ),
        })
    }
    fn charge(&self) -> usize {
        match self {
            Self::Global => 0,
            Self::Single(key) => key.charge(),
            Self::Multiple(keys) => keys.iter().map(Key::charge).sum(),
        }
    }
    fn values(&self) -> Vec<Value> {
        match self {
            Self::Global => vec![],
            Self::Single(key) => vec![key.value()],
            Self::Multiple(keys) => keys.iter().map(Key::value).collect(),
        }
    }
}
#[derive(Debug)]
enum State {
    Count(i64),
    Distinct(HashSet<Key>),
    DistinctInteger(Box<IntegerSet>),
    Sum { value: i64, seen: bool },
}

// Keep a small signed domain in fixed storage; all other i64 values retain
// exact hashing. Every distinct value has the same charge as the generic path.
#[derive(Debug, Default)]
struct IntegerSet {
    small: [u64; 4],
    other: HashMap<i64, ()>,
    last: Option<i64>,
    progression: Option<ProgressionSet>,
    progression_disabled: bool,
    other_max: Option<i64>,
}
// Exact membership for an observed positive stride, with bounded density and
// span. No missing ordinal is inferred: only explicitly inserted bits are set.
// Unaligned, negative and wide values retain the randomized hash-table path.
#[derive(Debug)]
struct ProgressionSet {
    base: i64,
    step: Option<i64>,
    bits: Vec<u64>,
    len: usize,
    misses: u8,
}
impl ProgressionSet {
    fn new(base: i64) -> Self {
        Self {
            base,
            step: None,
            bits: vec![1],
            len: 1,
            misses: 0,
        }
    }
    fn index(&mut self, value: i64) -> Option<usize> {
        let delta = value.checked_sub(self.base)?;
        if delta == 0 {
            return Some(0);
        }
        if delta < 0 {
            return None;
        }
        let step = *self.step.get_or_insert(delta);
        let index = delta / step;
        if delta % step != 0 {
            return None;
        }
        let index = usize::try_from(index).ok()?;
        // At most 128 KiB, and no sparse single value can force a large bitmap.
        (index < 1 << 20 && index <= (self.len + 64) * 8).then_some(index)
    }
    fn contains(&self, index: usize) -> bool {
        self.bits
            .get(index / 64)
            .is_some_and(|word| word & (1 << (index % 64)) != 0)
    }
    fn insert(&mut self, index: usize) {
        self.bits.resize(self.bits.len().max(index / 64 + 1), 0);
        self.bits[index / 64] |= 1 << (index % 64);
        self.len += 1;
    }
    fn into_hash(self, other: &mut HashMap<i64, ()>) {
        let step = self.step.unwrap_or(1) as i128;
        for (word_index, mut word) in self.bits.into_iter().enumerate() {
            while word != 0 {
                let index = word_index * 64 + word.trailing_zeros() as usize;
                let value = i64::try_from(self.base as i128 + step * index as i128)
                    .expect("previously inserted progression value");
                other.insert(value, ());
                word &= word - 1;
            }
        }
    }
}
impl IntegerSet {
    fn small_index(value: i64) -> Option<usize> {
        let index = value.wrapping_add(128) as u64;
        (index < 256).then_some(index as usize)
    }
    fn insert_charged(&mut self, value: i64, charged: &mut usize, budget: usize) -> Result<()> {
        // Adjacent duplicate values are already charged and present. This is
        // per aggregate/group state and survives NULLs and batch boundaries.
        if self.last == Some(value) {
            return Ok(());
        }
        if let Some(index) = Self::small_index(value) {
            let mask = 1 << (index % 64);
            if self.small[index / 64] & mask == 0 {
                reserve(charged, budget, Key::Integer(value).charge())?;
                self.small[index / 64] |= mask;
            }
        } else {
            if self.progression.is_none() && !self.progression_disabled {
                reserve(charged, budget, Key::Integer(value).charge())?;
                self.progression = Some(ProgressionSet::new(value));
                self.last = Some(value);
                return Ok(());
            }
            if let Some(progression) = &mut self.progression {
                if let Some(index) = progression.index(value) {
                    if !progression.contains(index)
                        && (self.other_max.is_none_or(|max| value > max)
                            || !self.other.contains_key(&value))
                    {
                        reserve(charged, budget, Key::Integer(value).charge())?;
                        progression.insert(index);
                    }
                    self.last = Some(value);
                    return Ok(());
                }
                progression.misses = progression.misses.saturating_add(1);
            }
            if let Entry::Vacant(entry) = self.other.entry(value) {
                reserve(charged, budget, Key::Integer(value).charge())?;
                entry.insert(());
                if self.progression.is_some() {
                    self.other_max = Some(self.other_max.map_or(value, |max| max.max(value)));
                }
            }
            if self
                .progression
                .as_ref()
                .is_some_and(|p| p.len < 64 && p.misses >= 64)
            {
                self.progression
                    .take()
                    .expect("checked progression")
                    .into_hash(&mut self.other);
                self.progression_disabled = true;
            }
        }
        self.last = Some(value);
        Ok(())
    }
    fn len(&self) -> usize {
        self.other.len()
            + self.progression.as_ref().map_or(0, |p| p.len)
            + self
                .small
                .iter()
                .map(|bits| bits.count_ones() as usize)
                .sum::<usize>()
    }
}

fn reserve(charged: &mut usize, budget: usize, bytes: usize) -> Result<()> {
    *charged = charged
        .checked_add(bytes)
        .filter(|n| *n <= budget)
        .ok_or_else(|| {
            Error::Invalid("aggregation memory budget exceeded; spilling not implemented".into())
        })?;
    Ok(())
}
fn states(aggregates: &[Aggregate]) -> Vec<State> {
    aggregates
        .iter()
        .map(|spec| match spec {
            Aggregate::CountStar | Aggregate::Count { .. } => State::Count(0),
            Aggregate::CountDistinct { .. } => State::Distinct(HashSet::new()),
            Aggregate::SumInteger { .. } => State::Sum {
                value: 0,
                seen: false,
            },
        })
        .collect()
}

pub struct HashAggregate {
    keys: Vec<usize>,
    aggregates: Vec<Aggregate>,
    groups: HashMap<GroupKey, Vec<State>>,
    schema: Option<Vec<DataType>>,
    charged_bytes: usize,
    budget: usize,
    failed: bool,
}
impl HashAggregate {
    /// Budget bounds charged group/distinct state, not complete process RSS.
    /// No disk spilling yet: exceeding it fails the operator and forbids partial results.
    pub fn new(keys: Vec<usize>, aggregates: Vec<Aggregate>, budget: usize) -> Result<Self> {
        if aggregates.is_empty() || keys.len() > 256 || aggregates.len() > 256 {
            return Err(Error::Invalid("aggregation dimensions".into()));
        }
        let mut operator = Self {
            keys,
            aggregates,
            groups: HashMap::new(),
            schema: None,
            charged_bytes: 0,
            budget,
            failed: false,
        };
        if operator.keys.is_empty() {
            operator.ensure_group(GroupKey::Global)?;
        }
        Ok(operator)
    }
    pub fn charged_bytes(&self) -> usize {
        self.charged_bytes
    }
    fn reserve(&mut self, bytes: usize) -> Result<()> {
        reserve(&mut self.charged_bytes, self.budget, bytes)
    }
    fn ensure_group(&mut self, key: GroupKey) -> Result<()> {
        if self.groups.contains_key(&key) {
            return Ok(());
        }
        let cost = 128 + self.aggregates.len() * 128 + key.charge();
        self.reserve(cost)?;
        self.groups.insert(key, states(&self.aggregates));
        Ok(())
    }
    pub fn consume(&mut self, batch: &ColumnBatch, predicate: Option<&Predicate>) -> Result<()> {
        if self.failed {
            return Err(Error::Invalid(
                "aggregation operator previously failed".into(),
            ));
        }
        let result = self.consume_inner(batch, predicate, None);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    pub fn consume_with_cancellation(
        &mut self,
        batch: &ColumnBatch,
        predicate: Option<&Predicate>,
        token: &CancellationToken,
    ) -> Result<()> {
        if self.failed {
            return Err(Error::Invalid(
                "aggregation operator previously failed".into(),
            ));
        }
        let result = self.consume_inner(batch, predicate, Some(token));
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn consume_inner(
        &mut self,
        batch: &ColumnBatch,
        predicate: Option<&Predicate>,
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        if let Some(token) = token {
            token.check()?;
        }
        let types: Vec<_> = batch
            .columns()
            .iter()
            .map(|column| column.data_type())
            .collect();
        if self.schema.as_ref().is_some_and(|schema| *schema != types) {
            return Err(Error::Invalid("aggregation batch schema changed".into()));
        }
        for key in &self.keys {
            if *key >= types.len() {
                return Err(Error::Invalid("GROUP BY column out of bounds".into()));
            }
        }
        for spec in &self.aggregates {
            let column = match spec {
                Aggregate::CountStar => continue,
                Aggregate::Count { column }
                | Aggregate::CountDistinct { column }
                | Aggregate::SumInteger { column } => *column,
            };
            let ty = types
                .get(column)
                .ok_or_else(|| Error::Invalid("aggregate column out of bounds".into()))?;
            if matches!(spec, Aggregate::SumInteger { .. }) && *ty != DataType::Integer {
                return Err(Error::Invalid("SUM INTEGER needs an integer column".into()));
            }
        }
        self.schema = Some(types);
        if self.keys.is_empty() && predicate.is_none() && batch.row_count() > 0 {
            return self.consume_group(
                GroupKey::Global,
                batch,
                &ALL_ROWS[..batch.row_count()],
                token,
            );
        }
        let selected = filter(batch, predicate)?;
        if selected.is_empty() {
            if let Some(token) = token {
                token.check()?;
            }
            return Ok(());
        }
        if self.keys.is_empty() {
            return self.consume_group(GroupKey::Global, batch, &selected, token);
        }
        if let [column] = self.keys.as_slice()
            && batch.columns()[*column].data_type() == DataType::Integer
        {
            let vector = &batch.columns()[*column];
            let values = vector.integer_values()?;
            // Reuse immutable-vector bounds across repeated scans. If the full
            // vector is wide, retain the narrower selected-row fallback.
            let mut bounds = vector.integer_bounds()?;
            if bounds
                .is_some_and(|(low, high)| high.checked_sub(low).is_none_or(|width| width > 255))
            {
                bounds = None;
                for row in &selected {
                    if let Some(token) = token {
                        token.check()?;
                    }
                    if !vector.is_null(*row)? {
                        let value = values[*row];
                        bounds = Some(bounds.map_or((value, value), |(low, high): (i64, i64)| {
                            (low.min(value), high.max(value))
                        }));
                    }
                }
            }
            let (low, high) = bounds.unwrap_or((0, 0));
            // A bounded batch-local fast path; high-cardinality/wide ranges
            // retain normal hashing, including i64 boundary values.
            if let Some(width) = high.checked_sub(low).filter(|width| *width <= 255) {
                let null = width as usize + 1;
                if self
                    .aggregates
                    .iter()
                    .all(|spec| matches!(spec, Aggregate::CountStar))
                {
                    let mut counts = [0i64; 257];
                    if vector.null_count() == 0 {
                        for row in &selected {
                            if let Some(token) = token {
                                token.check()?;
                            }
                            counts[(values[*row] - low) as usize] += 1;
                        }
                    } else {
                        for row in &selected {
                            if let Some(token) = token {
                                token.check()?;
                            }
                            let code = if vector.is_null(*row)? {
                                null
                            } else {
                                (values[*row] - low) as usize
                            };
                            counts[code] += 1;
                        }
                    }
                    for (code, count) in counts[..=null]
                        .iter()
                        .copied()
                        .enumerate()
                        .filter(|(_, count)| *count > 0)
                    {
                        let key = if code == null {
                            Key::Null
                        } else {
                            Key::Integer(low + code as i64)
                        };
                        self.consume_count(GroupKey::Single(key), count, token)?;
                    }
                    return Ok(());
                }
                let mut buckets = vec![Vec::new(); null + 1];
                for row in &selected {
                    let code = if vector.is_null(*row)? {
                        null
                    } else {
                        (values[*row] - low) as usize
                    };
                    buckets[code].push(*row);
                }
                for (code, rows) in buckets
                    .iter()
                    .enumerate()
                    .filter(|(_, rows)| !rows.is_empty())
                {
                    let key = if code == null {
                        Key::Null
                    } else {
                        Key::Integer(low + code as i64)
                    };
                    self.consume_group(GroupKey::Single(key), batch, rows, token)?;
                }
                return Ok(());
            }
        }
        if let [column] = self.keys.as_slice()
            && let Some((dictionary, codes)) = batch.columns()[*column].text_dictionary()
        {
            let vector = &batch.columns()[*column];
            if self
                .aggregates
                .iter()
                .all(|spec| matches!(spec, Aggregate::CountStar))
            {
                let mut counts = vec![0i64; dictionary.len() + 1];
                for row in selected {
                    if let Some(token) = token {
                        token.check()?;
                    }
                    let code = if vector.is_null(row)? {
                        dictionary.len()
                    } else {
                        codes[row] as usize
                    };
                    counts[code] += 1;
                }
                for (code, count) in counts
                    .into_iter()
                    .enumerate()
                    .filter(|(_, count)| *count > 0)
                {
                    let key = dictionary
                        .get(code)
                        .map_or(Key::Null, |text| Key::Text(text.clone()));
                    self.consume_count(GroupKey::Single(key), count, token)?;
                }
                return Ok(());
            }
            let mut buckets = vec![Vec::new(); dictionary.len() + 1];
            for row in selected {
                if let Some(token) = token {
                    token.check()?;
                }
                let code = if vector.is_null(row)? {
                    dictionary.len()
                } else {
                    codes[row] as usize
                };
                buckets[code].push(row);
            }
            for (code, rows) in buckets
                .iter()
                .enumerate()
                .filter(|(_, rows)| !rows.is_empty())
            {
                let key = dictionary
                    .get(code)
                    .map_or(Key::Null, |text| Key::Text(text.clone()));
                self.consume_group(GroupKey::Single(key), batch, rows, token)?;
            }
            return Ok(());
        }
        for row in selected {
            if let Some(token) = token {
                token.check()?;
            }
            let key = GroupKey::from_row(&self.keys, batch, row)?;
            self.consume_group(key, batch, std::slice::from_ref(&row), token)?;
        }
        Ok(())
    }
    fn consume_count(
        &mut self,
        key: GroupKey,
        amount: i64,
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        if let Some(token) = token {
            token.check()?;
        }
        let states = match self.groups.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let cost = 128 + self.aggregates.len() * 128 + entry.key().charge();
                reserve(&mut self.charged_bytes, self.budget, cost)?;
                entry.insert(states(&self.aggregates))
            }
        };
        for state in states {
            let State::Count(count) = state else {
                unreachable!("COUNT STAR fast path")
            };
            *count = count
                .checked_add(amount)
                .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
        }
        Ok(())
    }

    /// One global-group lookup or one lookup per segment-local dictionary value.
    /// Selected rows retain input order within each group, including SUM errors.
    fn consume_group(
        &mut self,
        key: GroupKey,
        batch: &ColumnBatch,
        rows: &[usize],
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        if let Some(token) = token {
            token.check()?;
        }
        let states = match self.groups.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let cost = 128 + self.aggregates.len() * 128 + entry.key().charge();
                reserve(&mut self.charged_bytes, self.budget, cost)?;
                entry.insert(states(&self.aggregates))
            }
        };
        for (spec, state) in self.aggregates.iter().zip(states) {
            if matches!(spec, Aggregate::CountStar | Aggregate::Count { .. }) {
                let mut amount = rows.len() as i64;
                if let Aggregate::Count { column } = spec {
                    amount = 0;
                    for row in rows {
                        if let Some(token) = token {
                            token.check()?;
                        }
                        if !batch.columns()[*column].is_null(*row)? {
                            amount += 1;
                        }
                    }
                }
                let State::Count(count) = state else {
                    unreachable!("matching COUNT state")
                };
                *count = count
                    .checked_add(amount)
                    .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
                continue;
            }
            if let Aggregate::CountDistinct { column } = spec {
                let vector = &batch.columns()[*column];
                if vector.data_type() == DataType::Integer {
                    if matches!(state, State::Distinct(seen) if seen.is_empty()) {
                        *state = State::DistinctInteger(Box::default());
                    }
                    let State::DistinctInteger(seen) = state else {
                        unreachable!("typed distinct state")
                    };
                    let values = vector.integer_values()?;
                    let nonnull = vector.null_count() == 0;
                    for row in rows {
                        if let Some(token) = token {
                            token.check()?;
                        }
                        if !nonnull && vector.is_null(*row)? {
                            continue;
                        }
                        let value = values[*row];
                        seen.insert_charged(value, &mut self.charged_bytes, self.budget)?;
                    }
                    continue;
                }
                for row in rows {
                    if let Some(token) = token {
                        token.check()?;
                    }
                    let value = Key::from_column(vector, *row)?;
                    if value == Key::Null {
                        continue;
                    }
                    let State::Distinct(seen) = state else {
                        unreachable!("matching aggregate state")
                    };
                    if !seen.contains(&value) {
                        reserve(&mut self.charged_bytes, self.budget, value.charge())?;
                        seen.insert(value);
                    }
                }
                continue;
            }
            let Aggregate::SumInteger { column } = spec else {
                unreachable!("SUM remains")
            };
            let vector = &batch.columns()[*column];
            let values = vector.integer_values()?;
            let nonnull = vector.null_count() == 0;
            let State::Sum { value: sum, seen } = state else {
                unreachable!("matching SUM state")
            };
            for row in rows {
                if let Some(token) = token {
                    token.check()?;
                }
                if !nonnull && vector.is_null(*row)? {
                    continue;
                }
                let value = values[*row];
                *sum = sum
                    .checked_add(value)
                    .ok_or_else(|| Error::Invalid("SUM INTEGER overflow".into()))?;
                *seen = true;
            }
        }
        Ok(())
    }
    pub fn finish(self) -> Result<Vec<Vec<Value>>> {
        self.finish_inner(None)
    }
    pub fn finish_with_cancellation(self, token: &CancellationToken) -> Result<Vec<Vec<Value>>> {
        self.finish_inner(Some(token))
    }
    fn finish_inner(self, token: Option<&CancellationToken>) -> Result<Vec<Vec<Value>>> {
        if let Some(token) = token {
            token.check()?;
        }
        if self.failed {
            return Err(Error::Invalid(
                "cannot return partial results after aggregation failure".into(),
            ));
        }
        let mut groups = Vec::with_capacity(self.groups.len());
        for group in self.groups {
            if let Some(token) = token {
                token.check()?;
            }
            groups.push(group);
        }
        if let Some(token) = token {
            sort_with_cancellation(&mut groups, |(a, _), (b, _)| a.cmp(b), token)?;
        } else {
            groups.sort_by(|(a, _), (b, _)| a.cmp(b));
        }
        groups
            .into_iter()
            .map(|(keys, states)| {
                if let Some(token) = token {
                    token.check()?;
                }
                let mut row = keys.values();
                for state in states {
                    row.push(match state {
                        State::Count(count) => Value::Integer(count),
                        State::Distinct(seen) => Value::Integer(
                            i64::try_from(seen.len())
                                .map_err(|_| Error::Invalid("COUNT DISTINCT overflow".into()))?,
                        ),
                        State::DistinctInteger(seen) => Value::Integer(
                            i64::try_from(seen.len())
                                .map_err(|_| Error::Invalid("COUNT DISTINCT overflow".into()))?,
                        ),
                        State::Sum { value, seen } => {
                            if seen {
                                Value::Integer(value)
                            } else {
                                Value::Null
                            }
                        }
                    });
                }
                Ok(row)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn segment_local_dictionary_codes_match_value_grouping_across_batches() {
        let specs = vec![
            Aggregate::CountStar,
            Aggregate::Count { column: 1 },
            Aggregate::CountDistinct { column: 1 },
            Aggregate::SumInteger { column: 1 },
        ];
        let mut scalar = HashAggregate::new(vec![0], specs.clone(), 65536).unwrap();
        let mut encoded = HashAggregate::new(vec![0], specs, 65536).unwrap();
        for reversed in [false, true] {
            let mut rows = (0..120)
                .map(|i| {
                    vec![
                        match i % 3 {
                            0 => Value::Null,
                            1 => Value::Text("CN".into()),
                            _ => Value::Text("é中文".into()),
                        },
                        if i % 5 == 0 {
                            Value::Null
                        } else {
                            Value::Integer(i % 7)
                        },
                    ]
                })
                .collect::<Vec<_>>();
            if reversed {
                rows.reverse();
            }
            let plain =
                ColumnBatch::from_rows(&[DataType::Text, DataType::Integer], &rows).unwrap();
            let decoded = ColumnBatch::decode(&plain.encode().unwrap()).unwrap();
            assert!(decoded.columns()[0].text_dictionary().is_some());
            assert_eq!(plain, decoded);
            scalar.consume(&plain, None).unwrap();
            encoded.consume(&decoded, None).unwrap();
        }
        let result = encoded.finish().unwrap();
        assert_eq!(result, scalar.finish().unwrap());
        assert_eq!(result.len(), 3);
        for row in result {
            assert_eq!(
                row[1..4],
                [Value::Integer(80), Value::Integer(64), Value::Integer(7)]
            );
        }
    }
    #[test]
    fn shared_text_groups_and_distinct_keys_outlive_batches_and_compare_by_content() {
        let mut aggregate = HashAggregate::new(
            vec![0],
            vec![Aggregate::CountStar, Aggregate::CountDistinct { column: 1 }],
            65536,
        )
        .unwrap();
        let mut charged = 0;
        for number in 0..2 {
            // Each batch owns different allocations for the same text contents.
            let batch = ColumnBatch::from_rows(
                &[DataType::Text, DataType::Text],
                &[
                    vec![Value::Text("中文".into()), Value::Text("same".into())],
                    vec![Value::Text("other".into()), Value::Text("same".into())],
                ],
            )
            .unwrap();
            aggregate.consume(&batch, None).unwrap();
            if number == 0 {
                charged = aggregate.charged_bytes();
            } else {
                assert_eq!(aggregate.charged_bytes(), charged);
            }
        }
        assert_eq!(
            aggregate.finish().unwrap(),
            vec![
                vec![
                    Value::Text("other".into()),
                    Value::Integer(2),
                    Value::Integer(1)
                ],
                vec![
                    Value::Text("中文".into()),
                    Value::Integer(2),
                    Value::Integer(1)
                ],
            ]
        );
    }
    #[test]
    fn cancelled_aggregate_never_returns_partial_groups() {
        let batch = ColumnBatch::from_rows(
            &[DataType::Integer],
            &[vec![Value::Integer(1)], vec![Value::Integer(2)]],
        )
        .unwrap();
        let token = CancellationToken::new();
        let mut aggregate = HashAggregate::new(vec![0], vec![Aggregate::CountStar], 65536).unwrap();
        aggregate
            .consume_with_cancellation(&batch, None, &token)
            .unwrap();
        token.cancel();
        assert!(matches!(
            aggregate.consume_with_cancellation(&batch, None, &token),
            Err(Error::Cancelled)
        ));
        assert!(aggregate.finish().is_err());
        let token = CancellationToken::new();
        let mut aggregate = HashAggregate::new(vec![0], vec![Aggregate::CountStar], 65536).unwrap();
        aggregate.consume(&batch, None).unwrap();
        token.cancel();
        assert!(matches!(
            aggregate.finish_with_cancellation(&token),
            Err(Error::Cancelled)
        ));
    }
    #[test]
    fn count_null_distinct_sum_and_groups_across_batches() {
        let types = [DataType::Text, DataType::Integer];
        let rows = [
            vec![Value::Text("US".into()), Value::Integer(1)],
            vec![Value::Text("US".into()), Value::Integer(1)],
            vec![Value::Text("US".into()), Value::Null],
            vec![Value::Null, Value::Integer(5)],
        ];
        let specs = vec![
            Aggregate::CountStar,
            Aggregate::Count { column: 1 },
            Aggregate::CountDistinct { column: 1 },
            Aggregate::SumInteger { column: 1 },
        ];
        let mut op = HashAggregate::new(vec![0], specs, 65536).unwrap();
        for chunk in rows.chunks(2) {
            op.consume(&ColumnBatch::from_rows(&types, chunk).unwrap(), None)
                .unwrap();
        }
        assert_eq!(
            op.finish().unwrap(),
            vec![
                vec![
                    Value::Null,
                    Value::Integer(1),
                    Value::Integer(1),
                    Value::Integer(1),
                    Value::Integer(5)
                ],
                vec![
                    Value::Text("US".into()),
                    Value::Integer(3),
                    Value::Integer(2),
                    Value::Integer(1),
                    Value::Integer(2)
                ]
            ]
        );
    }
    #[test]
    fn empty_input_produces_one_global_aggregate_and_no_grouped_rows() {
        let specs = vec![Aggregate::CountStar, Aggregate::SumInteger { column: 0 }];
        let mut op = HashAggregate::new(vec![], specs.clone(), 65536).unwrap();
        op.consume(
            &ColumnBatch::from_rows(&[DataType::Integer], &[]).unwrap(),
            None,
        )
        .unwrap();
        assert_eq!(
            op.finish().unwrap(),
            vec![vec![Value::Integer(0), Value::Null]]
        );
        assert!(
            HashAggregate::new(vec![0], specs, 65536)
                .unwrap()
                .finish()
                .unwrap()
                .is_empty()
        );
    }
    #[test]
    fn budget_overflow_and_schema_failure_never_return_partial_results() {
        let batch = ColumnBatch::from_rows(
            &[DataType::Integer],
            &[vec![Value::Integer(i64::MAX)], vec![Value::Integer(1)]],
        )
        .unwrap();
        let mut op = HashAggregate::new(vec![0], vec![Aggregate::CountStar], 1).unwrap();
        assert!(op.consume(&batch, None).is_err());
        assert!(op.finish().is_err());
        let mut op =
            HashAggregate::new(vec![], vec![Aggregate::SumInteger { column: 0 }], 65536).unwrap();
        assert!(op.consume(&batch, None).is_err());
        assert!(op.finish().is_err());
    }
    #[test]
    fn floating_distinct_normalizes_negative_zero() {
        let batch = ColumnBatch::from_rows(
            &[DataType::Float],
            &[vec![Value::Float(-0.0)], vec![Value::Float(0.0)]],
        )
        .unwrap();
        let mut op =
            HashAggregate::new(vec![], vec![Aggregate::CountDistinct { column: 0 }], 65536)
                .unwrap();
        op.consume(&batch, None).unwrap();
        assert_eq!(op.finish().unwrap(), vec![vec![Value::Integer(1)]]);
    }
}

#[cfg(test)]
mod integer_set_tests {
    use super::*;
    #[test]
    fn consecutive_distinct_values_charge_once_including_batch_boundaries_and_nulls() {
        let mut op = HashAggregate::new(
            vec![],
            vec![Aggregate::CountDistinct { column: 0 }],
            256 + 3 * 64,
        )
        .unwrap();
        for values in [
            vec![
                Value::Integer(i64::MAX),
                Value::Integer(i64::MAX),
                Value::Null,
            ],
            vec![
                Value::Integer(i64::MAX),
                Value::Integer(i64::MIN),
                Value::Integer(i64::MIN),
            ],
            vec![
                Value::Integer(0),
                Value::Integer(0),
                Value::Integer(i64::MAX),
            ],
        ] {
            let batch = ColumnBatch::from_rows(
                &[DataType::Integer],
                &values.into_iter().map(|v| vec![v]).collect::<Vec<_>>(),
            )
            .unwrap();
            op.consume(&batch, None).unwrap();
        }
        assert_eq!(op.charged_bytes(), 256 + 3 * 64);
        assert_eq!(op.finish().unwrap(), vec![vec![Value::Integer(3)]]);
        let mut set = IntegerSet::default();
        let mut charge = 0;
        set.insert_charged(i64::MAX, &mut charge, 64).unwrap();
        set.insert_charged(i64::MAX, &mut charge, 64).unwrap();
        assert!(set.insert_charged(i64::MIN, &mut charge, 64).is_err());
        assert_eq!(set.last, Some(i64::MAX));
        assert_eq!(set.len(), 1);
    }
    #[test]
    fn small_and_wide_integer_distinct_share_exact_budget_across_batches() {
        let values = (-128..128)
            .chain([i64::MIN, -129, 128, i64::MAX])
            .collect::<Vec<_>>();
        let rows = values
            .iter()
            .map(|v| vec![Value::Integer(*v)])
            .chain([vec![Value::Null]])
            .collect::<Vec<_>>();
        let batch = ColumnBatch::from_rows(&[DataType::Integer], &rows).unwrap();
        let charge = 256 + values.len() * 64;
        let mut op =
            HashAggregate::new(vec![], vec![Aggregate::CountDistinct { column: 0 }], charge)
                .unwrap();
        op.consume(&batch, None).unwrap();
        op.consume(
            &ColumnBatch::decode(&batch.encode().unwrap()).unwrap(),
            None,
        )
        .unwrap();
        assert_eq!(op.charged_bytes(), charge);
        assert_eq!(
            op.finish().unwrap(),
            vec![vec![Value::Integer(values.len() as i64)]]
        );
        let mut op = HashAggregate::new(
            vec![],
            vec![Aggregate::CountDistinct { column: 0 }],
            charge - 1,
        )
        .unwrap();
        assert!(op.consume(&batch, None).is_err());
        assert!(op.finish().is_err());
    }
}

#[cfg(test)]
mod dense_count_tests {
    use super::*;
    #[test]
    fn dense_counts_match_nonnull_count_across_nulls_boundaries_and_wide_fallback() {
        let mut fast =
            HashAggregate::new(vec![0], vec![Aggregate::CountStar], 1024 * 1024).unwrap();
        let mut generic =
            HashAggregate::new(vec![0], vec![Aggregate::Count { column: 1 }], 1024 * 1024).unwrap();
        for values in [
            (-128..128).collect::<Vec<_>>(),
            vec![i64::MIN, -1, 0, 255, i64::MAX],
            vec![0, 0, 1, 1],
        ] {
            let rows = values
                .into_iter()
                .map(|v| vec![Value::Integer(v), Value::Boolean(true)])
                .chain([vec![Value::Null, Value::Boolean(true)]])
                .collect::<Vec<_>>();
            let batch =
                ColumnBatch::from_rows(&[DataType::Integer, DataType::Boolean], &rows).unwrap();
            fast.consume(&batch, None).unwrap();
            generic.consume(&batch, None).unwrap();
        }
        assert_eq!(fast.charged_bytes(), generic.charged_bytes());
        assert_eq!(fast.finish().unwrap(), generic.finish().unwrap());
    }
    #[test]
    fn dense_count_overflow_and_budget_failure_forbid_partial_results() {
        let batch =
            ColumnBatch::from_rows(&[DataType::Integer], &[vec![Value::Integer(7)]]).unwrap();
        let key = GroupKey::Single(Key::Integer(7));
        let mut op = HashAggregate::new(vec![0], vec![Aggregate::CountStar], 320).unwrap();
        op.ensure_group(key).unwrap();
        op.groups
            .get_mut(&GroupKey::Single(Key::Integer(7)))
            .unwrap()[0] = State::Count(i64::MAX);
        assert!(op.consume(&batch, None).is_err());
        assert!(op.finish().is_err());
        let mut op = HashAggregate::new(vec![0], vec![Aggregate::CountStar], 319).unwrap();
        assert!(op.consume(&batch, None).is_err());
        assert!(op.finish().is_err());
    }
}

#[cfg(test)]
mod cached_group_bounds_tests {
    use super::*;
    #[test]
    fn wide_cached_bounds_keep_narrow_filter_fallback_and_repeated_scan_results() {
        let rows = vec![
            vec![Value::Integer(i64::MIN), Value::Boolean(false)],
            vec![Value::Integer(i64::MAX), Value::Boolean(false)],
            vec![Value::Integer(100), Value::Boolean(true)],
            vec![Value::Integer(101), Value::Boolean(true)],
        ];
        let batch = ColumnBatch::from_rows(&[DataType::Integer, DataType::Boolean], &rows).unwrap();
        assert_eq!(
            batch.columns()[0].integer_bounds().unwrap(),
            Some((i64::MIN, i64::MAX))
        );
        let mut op = HashAggregate::new(vec![0], vec![Aggregate::CountStar], 65536).unwrap();
        for value in [true, false] {
            op.consume(
                &batch,
                Some(&Predicate::Compare {
                    column: 1,
                    op: Compare::Eq,
                    value: Value::Boolean(value),
                }),
            )
            .unwrap();
        }
        assert_eq!(
            op.finish().unwrap(),
            [i64::MIN, 100, 101, i64::MAX]
                .into_iter()
                .map(|key| vec![Value::Integer(key), Value::Integer(1)])
                .collect::<Vec<_>>()
        );
    }
}

#[cfg(test)]
mod predicate_validation_tests {
    use super::*;
    #[test]
    fn schema_validation_matches_empty_batch_filter() {
        let types = [DataType::Integer, DataType::Text, DataType::Float];
        let empty = ColumnBatch::from_rows(&types, &[]).unwrap();
        let mut predicates = vec![
            Predicate::Compare {
                column: 0,
                op: Compare::Eq,
                value: Value::Integer(1),
            },
            Predicate::Compare {
                column: 1,
                op: Compare::Eq,
                value: Value::Integer(1),
            },
            Predicate::Compare {
                column: 99,
                op: Compare::Eq,
                value: Value::Null,
            },
            Predicate::Compare {
                column: 2,
                op: Compare::Eq,
                value: Value::Float(f64::NAN),
            },
            Predicate::IsNull {
                column: 99,
                negated: false,
            },
        ];
        let mut deep = Predicate::IsNull {
            column: 0,
            negated: false,
        };
        for _ in 0..66 {
            deep = Predicate::Not(Box::new(deep));
            predicates.push(deep.clone());
        }
        for p in predicates {
            for p in [
                p.clone(),
                Predicate::And(
                    Box::new(Predicate::IsNull {
                        column: 0,
                        negated: false,
                    }),
                    Box::new(p),
                ),
            ] {
                assert_eq!(
                    validate_predicate(&types, Some(&p)).map_err(|e| e.to_string()),
                    filter(&empty, Some(&p))
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                );
            }
        }
    }
}

#[cfg(test)]
mod one_probe_tests {
    use super::*;
    #[test]
    fn distinct_budget_is_reserved_before_new_small_and_wide_keys_are_published() {
        let mut set = IntegerSet::default();
        let unit = Key::Integer(0).charge();
        let mut charged = 0;
        for v in [-128, i64::MIN, i64::MAX, -128, i64::MIN, i64::MAX] {
            set.insert_charged(v, &mut charged, unit * 3).unwrap();
        }
        assert_eq!(charged, unit * 3);
        assert_eq!(set.len(), 3);
        for v in [127, 123456789] {
            assert!(set.insert_charged(v, &mut charged, unit * 3).is_err());
            assert_eq!(set.len(), 3);
            assert_eq!(charged, unit * 3);
        }
    }
}

#[cfg(test)]
mod dictionary_count_tests {
    use super::*;
    #[test]
    fn dictionary_counts_merge_by_text_across_different_codes_and_preserve_null_and_budget() {
        let mut agg = HashAggregate::new(
            vec![0],
            vec![Aggregate::CountStar, Aggregate::CountStar],
            65536,
        )
        .unwrap();
        for values in [
            vec![Some("b"), Some("a"), None, Some("b")],
            vec![Some("a"), Some("c"), None],
        ] {
            let rows = values
                .into_iter()
                .map(|v| vec![v.map_or(Value::Null, |v| Value::Text(v.into()))])
                .collect::<Vec<_>>();
            let batch = ColumnBatch::decode(
                &ColumnBatch::from_rows(&[DataType::Text], &rows)
                    .unwrap()
                    .encode()
                    .unwrap(),
            )
            .unwrap();
            agg.consume(&batch, None).unwrap();
        }
        let mut actual = std::collections::BTreeMap::new();
        for row in agg.finish().unwrap() {
            let key = match &row[0] {
                Value::Null => None,
                Value::Text(s) => Some(s.clone()),
                _ => unreachable!(),
            };
            assert_eq!(row[1], row[2]);
            actual.insert(key, row[1].clone());
        }
        let expected = [
            (None, Value::Integer(2)),
            (Some("a".into()), Value::Integer(2)),
            (Some("b".into()), Value::Integer(2)),
            (Some("c".into()), Value::Integer(1)),
        ]
        .into_iter()
        .collect();
        assert_eq!(actual, expected);
        let batch =
            ColumnBatch::from_rows(&[DataType::Text], &[vec![Value::Text("x".into())]]).unwrap();
        let mut rejected = HashAggregate::new(vec![0], vec![Aggregate::CountStar], 1).unwrap();
        assert!(rejected.consume(&batch, None).is_err());
        assert!(rejected.consume(&batch, None).is_err());
    }
}

#[cfg(test)]
mod nonnull_aggregate_tests {
    use super::*;
    #[test]
    fn nonnull_distinct_and_sum_keep_nullable_budget_and_cancellation_semantics() {
        let specs = vec![
            Aggregate::CountDistinct { column: 0 },
            Aggregate::SumInteger { column: 1 },
            Aggregate::Count { column: 1 },
        ];
        let rows = vec![
            vec![Value::Integer(i64::MIN), Value::Integer(-1)],
            vec![Value::Integer(i64::MAX), Value::Integer(1)],
            vec![Value::Integer(0), Value::Integer(0)],
        ];
        let base = ColumnBatch::from_rows(&[DataType::Integer; 2], &rows).unwrap();
        let mut nullable = rows;
        nullable.push(vec![Value::Null, Value::Null]);
        let nullable = ColumnBatch::from_rows(&[DataType::Integer; 2], &nullable).unwrap();
        let mut a = HashAggregate::new(vec![], specs.clone(), 65536).unwrap();
        let mut b = HashAggregate::new(vec![], specs.clone(), 65536).unwrap();
        for _ in 0..2 {
            a.consume(&base, None).unwrap();
            b.consume(&nullable, None).unwrap();
        }
        assert_eq!(a.charged_bytes(), b.charged_bytes());
        let want = vec![vec![
            Value::Integer(3),
            Value::Integer(0),
            Value::Integer(6),
        ]];
        assert_eq!(a.finish().unwrap(), want);
        assert_eq!(b.finish().unwrap(), want);
        for batch in [&base, &nullable] {
            let mut a = HashAggregate::new(vec![], specs.clone(), 65536).unwrap();
            let token = CancellationToken::new();
            token.cancel();
            assert!(matches!(
                a.consume_with_cancellation(batch, None, &token),
                Err(Error::Cancelled)
            ));
            assert!(a.finish().is_err());
        }
    }
}

#[cfg(test)]
mod empty_selection_tests {
    use super::*;
    #[test]
    fn empty_selections_do_not_expand_deferred_aggregates_or_hide_errors_or_cancellation() {
        let rows = (0..128)
            .map(|i| {
                vec![
                    Value::Integer(i % 2),
                    Value::Integer((i * 17) % 19),
                    Value::Integer((i * 31) % 23),
                    Value::Integer((i * 43) % 29),
                    Value::Integer(i * i),
                ]
            })
            .collect::<Vec<_>>();
        let batch = ColumnBatch::from_rows(&[DataType::Integer; 5], &rows)
            .unwrap()
            .cache_compacted()
            .unwrap();
        let charge = batch.retained_bytes();
        let predicate = Predicate::Compare {
            column: 0,
            op: Compare::Eq,
            value: Value::Integer(99),
        };
        let mut agg = HashAggregate::new(
            vec![],
            vec![
                Aggregate::CountStar,
                Aggregate::CountDistinct { column: 3 },
                Aggregate::SumInteger { column: 4 },
            ],
            65536,
        )
        .unwrap();
        let before = agg.charged_bytes();
        agg.consume(&batch, Some(&predicate)).unwrap();
        assert_eq!(batch.retained_bytes(), charge);
        assert_eq!(agg.charged_bytes(), before);
        assert_eq!(
            agg.finish().unwrap(),
            vec![vec![Value::Integer(0), Value::Integer(0), Value::Null]]
        );
        let mut bad =
            HashAggregate::new(vec![], vec![Aggregate::SumInteger { column: 99 }], 65536).unwrap();
        assert!(bad.consume(&batch, Some(&predicate)).is_err());
        assert!(bad.finish().is_err());
        let mut bad = HashAggregate::new(vec![], vec![Aggregate::CountStar], 65536).unwrap();
        let invalid = Predicate::Compare {
            column: 99,
            op: Compare::Eq,
            value: Value::Integer(99),
        };
        assert!(bad.consume(&batch, Some(&invalid)).is_err());
        assert!(bad.finish().is_err());
        let mut canceled = HashAggregate::new(vec![], vec![Aggregate::CountStar], 65536).unwrap();
        let token = CancellationToken::new();
        token.cancel();
        assert!(matches!(
            canceled.consume_with_cancellation(&batch, Some(&predicate), &token),
            Err(Error::Cancelled)
        ));
        assert!(canceled.finish().is_err());
    }
}

#[cfg(test)]
mod progression_tests {
    use super::*;
    #[test]
    fn hashed_high_watermark_preserves_late_dense_duplicates_and_budget_failures() {
        let mut set = IntegerSet::default();
        let mut charged = 0;
        for value in [1000, 1001, -1000, -999] {
            set.insert_charged(value, &mut charged, usize::MAX).unwrap();
        }
        assert_eq!(set.other_max, Some(-999));
        let budget = charged;
        assert!(set.insert_charged(9999, &mut charged, budget).is_err());
        assert_eq!(set.other_max, Some(-999));
        set.insert_charged(2000, &mut charged, usize::MAX).unwrap();
        assert_eq!(set.other_max, Some(2000));
        for value in 1002..1300 {
            set.insert_charged(value, &mut charged, usize::MAX).unwrap();
        }
        let count = set.len();
        let charge = charged;
        set.insert_charged(2000, &mut charged, usize::MAX).unwrap();
        assert_eq!(set.len(), count);
        assert_eq!(charged, charge);
        set.insert_charged(1300, &mut charged, usize::MAX).unwrap();
        assert_eq!(set.len(), count + 1);
    }
    #[test]
    fn exact_progressions_outliers_extremes_fallback_and_budget_match_hash_set() {
        let mut cases = vec![
            (0..20000)
                .map(|i| 10_000_000_000 + i * 104729)
                .collect::<Vec<_>>(),
            (0..20000).map(|i| 1_000_000 - i * 17).collect(),
            vec![
                i64::MIN,
                i64::MAX,
                0,
                -128,
                127,
                -129,
                128,
                i64::MIN + 1,
                i64::MIN + 2,
            ],
            vec![1000, 1002, 3000, 1004, 1006, 1008, 3000, 1001, -1000],
        ];
        let mut seed = 9182345u64;
        cases.push(
            (0..20000)
                .map(|_| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    seed as i64
                })
                .collect(),
        );
        // A previously hashed, too-sparse ordinal becomes admissible later.
        cases.push(
            [
                vec![1000, 1001, 2000],
                (1002..1200).collect(),
                vec![2000, 2000],
            ]
            .concat(),
        );
        for mut values in cases {
            let copy = values.clone();
            values.extend(copy.into_iter().rev());
            let mut expected = HashSet::new();
            let mut set = IntegerSet::default();
            let mut charged = 0;
            for v in values {
                let fresh = expected.insert(v);
                if fresh {
                    let old_len = set.len();
                    let old_charge = charged;
                    assert!(set.insert_charged(v, &mut charged, old_charge).is_err());
                    assert_eq!(set.len(), old_len);
                    assert_eq!(charged, old_charge);
                }
                set.insert_charged(v, &mut charged, usize::MAX).unwrap();
                assert_eq!(set.len(), expected.len());
                assert_eq!(charged, expected.len() * 64);
                if let Some(p) = &set.progression {
                    assert!(p.bits.len() <= (1 << 20) / 64);
                }
            }
        }
    }
    #[test]
    fn dense_progressions_keep_holes_exact_and_do_not_enlarge_count_states() {
        assert!(std::mem::size_of::<State>() <= std::mem::size_of::<HashSet<Key>>() + 16);
        let mut set = IntegerSet::default();
        let mut charged = 0;
        for i in 0..100000i64 {
            if i % 5 != 4 {
                set.insert_charged(10_000_000_000 + i * 104729, &mut charged, usize::MAX)
                    .unwrap();
            }
        }
        assert_eq!(set.len(), 80000);
        assert!(set.other.is_empty());
        assert!(set.progression.as_ref().unwrap().bits.len() * 8 < 20000);
        for i in (0..100000i64).rev() {
            set.insert_charged(10_000_000_000 + i * 104729, &mut charged, usize::MAX)
                .unwrap();
        }
        assert_eq!(set.len(), 100000);
        assert_eq!(charged, 100000 * 64);
    }
}
