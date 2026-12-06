//! Batch filter and incremental hash aggregation foundation, without SQL planning.
mod filter;
pub use filter::{
    Compare, Predicate, Truth, filter, filter_excluding, filter_excluding_into, matches_row,
    residual_predicate_for_segment, validate_predicate, zone_maps_always_true, zone_maps_match,
    zone_maps_match_all,
};
use opendb_column::{
    ColumnBatch, ColumnVector, IntegerSlice, MAX_ANALYTICS_SEGMENT_ROWS, PlainTextView,
    TextDictionaryView,
};
use opendb_common::{CancellationToken, DataType, Error, Result, Value, sort_with_cancellation};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet, hash_map::Entry, hash_map::RandomState};
use std::hash::{BuildHasher, Hasher};
use std::sync::{Arc, OnceLock};

static ALL_ROWS: [usize; MAX_ANALYTICS_SEGMENT_ROWS] = {
    let mut rows = [0; MAX_ANALYTICS_SEGMENT_ROWS];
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
    Min { column: usize },
    Max { column: usize },
    Average { column: usize },
}

/// Compensated numeric AVG state shared by heap/column and spill execution.
/// Nonfinite intermediate sums fail explicitly rather than publishing NaN/Inf.
#[derive(Debug, Default)]
pub struct RunningAverage {
    sum: f64,
    correction: f64,
    int_sum_lo: u64,
    int_sum_hi: i64,
    count: i64,
}
impl RunningAverage {
    #[inline]
    fn int_sum(&self) -> i128 {
        ((self.int_sum_hi as i128) << 64) | i128::from(self.int_sum_lo)
    }
    #[inline]
    fn set_int_sum(&mut self, value: i128) {
        self.int_sum_lo = value as u64;
        self.int_sum_hi = (value >> 64) as i64;
    }
    #[inline]
    fn kahan_add(&mut self, value: f64) -> Result<()> {
        let next = self.sum + value;
        let correction = self.correction
            + if self.sum.abs() >= value.abs() {
                (self.sum - next) + value
            } else {
                (value - next) + self.sum
            };
        if !next.is_finite() || !correction.is_finite() || !(next + correction).is_finite() {
            return Err(Error::Invalid("AVG floating point overflow".into()));
        }
        self.sum = next;
        self.correction = correction;
        Ok(())
    }
    #[inline]
    pub fn consume_i64_agg(&mut self, sum: i128, count: i64) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        let next_count = self
            .count
            .checked_add(count)
            .ok_or_else(|| Error::Invalid("AVG count overflow".into()))?;
        let next_sum = self
            .int_sum()
            .checked_add(sum)
            .ok_or_else(|| Error::Invalid("AVG floating point overflow".into()))?;
        self.count = next_count;
        self.set_int_sum(next_sum);
        Ok(())
    }
    pub fn merge(&mut self, other: &Self) -> Result<()> {
        if other.count == 0 {
            return Ok(());
        }
        let next_count = self
            .count
            .checked_add(other.count)
            .ok_or_else(|| Error::Invalid("AVG count overflow".into()))?;
        let next_int = self
            .int_sum()
            .checked_add(other.int_sum())
            .ok_or_else(|| Error::Invalid("AVG floating point overflow".into()))?;
        if other.sum != 0.0 || other.correction != 0.0 {
            self.kahan_add(other.sum)?;
            self.kahan_add(other.correction)?;
        }
        self.count = next_count;
        self.set_int_sum(next_int);
        Ok(())
    }
    pub fn consume(&mut self, value: &Value) -> Result<()> {
        match value {
            Value::Null => Ok(()),
            Value::Integer(value) => self.consume_i64_agg(i128::from(*value), 1),
            Value::Float(value) if value.is_finite() => {
                let next_count = self
                    .count
                    .checked_add(1)
                    .ok_or_else(|| Error::Invalid("AVG count overflow".into()))?;
                self.kahan_add(*value)?;
                self.count = next_count;
                Ok(())
            }
            _ => Err(Error::Invalid("AVG requires finite numeric input".into())),
        }
    }
    pub fn value(&self) -> Value {
        if self.count == 0 {
            Value::Null
        } else {
            let int_sum = self.int_sum();
            if self.sum == 0.0 && self.correction == 0.0 {
                Value::Float((int_sum as f64) / (self.count as f64))
            } else if int_sum == 0 {
                Value::Float((self.sum + self.correction) / self.count as f64)
            } else {
                let iv = int_sum as f64;
                let next = self.sum + iv;
                let correction = self.correction
                    + if self.sum.abs() >= iv.abs() {
                        (self.sum - next) + iv
                    } else {
                        (iv - next) + self.sum
                    };
                Value::Float((next + correction) / self.count as f64)
            }
        }
    }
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
    MinInt(Option<i64>),
    MaxInt(Option<i64>),
    Extremum(Option<Key>),
    Average(RunningAverage),
}

impl State {
    fn charge(&self) -> usize {
        match self {
            Self::Count(_) | Self::Sum { .. } | Self::Average(_) => 0,
            Self::MinInt(Some(_)) | Self::MaxInt(Some(_)) => Key::Integer(0).charge(),
            Self::MinInt(None) | Self::MaxInt(None) | Self::Extremum(None) => 0,
            Self::Extremum(Some(k)) => k.charge(),
            Self::DistinctInteger(s) => s.len() * Key::Integer(0).charge(),
            Self::Distinct(s) => s.iter().map(Key::charge).sum(),
        }
    }
}

fn process_hash_seeds() -> (u64, u64) {
    static SEEDS: OnceLock<(u64, u64)> = OnceLock::new();
    *SEEDS.get_or_init(|| {
        let state = RandomState::new();
        (state.hash_one(0u64), state.hash_one(1u64))
    })
}

#[inline]
fn fast_str_hash(bytes: &[u8], s0: u64, s1: u64) -> u64 {
    let mut x = s0 ^ (bytes.len() as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let (chunks, rem) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let w = u64::from_le_bytes(*chunk);
        x = (x ^ w).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        x ^= x >> 32;
    }
    if !rem.is_empty() {
        let mut tail = 0u64;
        for (i, &b) in rem.iter().enumerate() {
            tail |= u64::from(b) << (i * 8);
        }
        x = (x ^ tail).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
    x ^= x >> 32;
    x = (x ^ s1).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 31;
    x
}

#[derive(Clone, Debug)]
struct SeededIntBuildHasher {
    k0: u64,
    k1: u64,
}
impl Default for SeededIntBuildHasher {
    fn default() -> Self {
        let state = RandomState::new();
        Self {
            k0: state.hash_one(0u64),
            k1: state.hash_one(1u64),
        }
    }
}
struct SeededIntHasher {
    k1: u64,
    state: u64,
}
impl BuildHasher for SeededIntBuildHasher {
    type Hasher = SeededIntHasher;
    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        SeededIntHasher {
            k1: self.k1,
            state: self.k0,
        }
    }
}
impl Hasher for SeededIntHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.state
    }
    #[inline]
    fn write_i64(&mut self, i: i64) {
        self.write_u64(i as u64);
    }
    #[inline]
    fn write_u64(&mut self, u: u64) {
        let mut x = u ^ self.state;
        x = x.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        x ^= x >> 32;
        x = (x ^ self.k1).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x ^= x >> 31;
        self.state = x;
    }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        self.state = fast_str_hash(bytes, self.state, self.k1);
    }
}

const PROGRESSION_MAX_INDEX: usize = 1 << 23;

#[derive(Clone, Copy, Debug)]
struct StepDiv {
    step: u64,
    tz: u32,
    tz_mask: u64,
    odd_inv: u64,
    max_q: u64,
}
impl StepDiv {
    #[inline]
    fn new(step: u64) -> Self {
        debug_assert!(step > 0);
        let tz = step.trailing_zeros();
        let odd = step >> tz;
        let mut inv = 1u64;
        for _ in 0..6 {
            inv = inv.wrapping_mul(2u64.wrapping_sub(odd.wrapping_mul(inv)));
        }
        let max_q = ((PROGRESSION_MAX_INDEX as u64) - 1).min(u64::MAX / step);
        Self {
            step,
            tz,
            tz_mask: (1u64 << tz) - 1,
            odd_inv: inv,
            max_q,
        }
    }
    #[inline]
    fn div_exact(self, delta: u64) -> Option<usize> {
        if (delta & self.tz_mask) != 0 {
            return None;
        }
        let q = (delta >> self.tz).wrapping_mul(self.odd_inv);
        (q <= self.max_q).then_some(q as usize)
    }
}

const fn gcd_u64(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

// Keep a small signed domain in fixed storage; all other i64 values retain
// exact hashing. Every distinct value has the same charge as the generic path.
#[derive(Debug, Default)]
struct IntegerSet {
    small: [u64; 4],
    other: HashMap<i64, (), SeededIntBuildHasher>,
    last: Option<i64>,
    progression: Option<ProgressionSet>,
    progression_disabled: bool,
    recovery_attempted: bool,
    other_max: Option<i64>,
}
// Exact membership for an observed positive stride, with bounded density and
// span. No missing ordinal is inferred: only explicitly inserted bits are set.
// Unaligned, negative and wide values retain the randomized hash-table path.
#[derive(Debug)]
struct ProgressionSet {
    base: i64,
    step: Option<StepDiv>,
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
    fn from_sample(values: impl Iterator<Item = i64> + Clone) -> Option<Self> {
        let mut min_v = i64::MAX;
        let mut max_v = i64::MIN;
        let mut count = 0usize;
        for v in values.clone() {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
            count += 1;
        }
        if count < 2 {
            return None;
        }
        let mut g = 0u64;
        for v in values.clone() {
            let d = v.abs_diff(min_v);
            g = gcd_u64(g, d);
            if g == 1 {
                break;
            }
        }
        if g == 0 {
            return None;
        }
        let step = g;
        let max_delta = max_v.abs_diff(min_v);
        let max_idx = usize::try_from(max_delta / g).ok()?;
        if max_idx >= PROGRESSION_MAX_INDEX {
            return None;
        }
        let mut set = Self {
            base: min_v,
            step: Some(StepDiv::new(step)),
            bits: vec![0u64; max_idx / 64 + 1],
            len: 0,
            misses: 0,
        };
        for v in values {
            let index = set.index(v)?;
            if !set.contains(index) {
                set.insert(index);
            }
        }
        Some(set)
    }
    #[inline]
    fn index(&mut self, value: i64) -> Option<usize> {
        if value < self.base {
            return None;
        }
        let delta = value.abs_diff(self.base);
        if delta == 0 {
            return Some(0);
        }
        let s = match self.step {
            Some(s) => s,
            None => {
                let s = StepDiv::new(delta);
                self.step = Some(s);
                s
            }
        };
        let index = s.div_exact(delta)?;
        // Bounded to 1 MiB bitmap, and no sparse single value can force a large allocation.
        (index < PROGRESSION_MAX_INDEX
            && (index < self.bits.len() * 64 || index <= (self.len + 64) * 8))
            .then_some(index)
    }
    #[inline]
    fn contains(&self, index: usize) -> bool {
        self.bits
            .get(index / 64)
            .is_some_and(|word| word & (1 << (index % 64)) != 0)
    }
    #[inline]
    fn insert(&mut self, index: usize) {
        let word = index / 64;
        if word >= self.bits.len() {
            self.bits.resize(word + 1, 0);
        }
        self.bits[word] |= 1 << (index % 64);
        self.len += 1;
    }
    fn into_hash(self, other: &mut HashMap<i64, (), SeededIntBuildHasher>) {
        let step = i128::from(self.step.map_or(1, |s| s.step));
        for (word_index, mut word) in self.bits.into_iter().enumerate() {
            while word != 0 {
                let index = word_index * 64 + word.trailing_zeros() as usize;
                let value = i64::try_from(i128::from(self.base) + step * index as i128)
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
                self.other_max = None;
            }
            if self.progression.is_none()
                && self.progression_disabled
                && !self.recovery_attempted
                && self.other.len() >= 512
            {
                self.recovery_attempted = true;
                if let Some(recovered) = ProgressionSet::from_sample(self.other.keys().copied()) {
                    self.other.clear();
                    self.other.shrink_to(0);
                    self.other_max = None;
                    self.progression = Some(recovered);
                    self.progression_disabled = false;
                }
            }
        }
        self.last = Some(value);
        Ok(())
    }
    fn for_each_value(&self, mut f: impl FnMut(i64) -> Result<()>) -> Result<()> {
        for (word_idx, &word) in self.small.iter().enumerate() {
            let mut w = word;
            while w != 0 {
                let bit = w.trailing_zeros() as usize;
                let value = ((word_idx * 64 + bit) as i64) - 128;
                f(value)?;
                w &= w - 1;
            }
        }
        if let Some(p) = &self.progression {
            let step = i128::from(p.step.map_or(1, |s| s.step));
            for (word_idx, &word) in p.bits.iter().enumerate() {
                let mut w = word;
                while w != 0 {
                    let index = word_idx * 64 + w.trailing_zeros() as usize;
                    let value = i64::try_from(i128::from(p.base) + step * index as i128)
                        .expect("previously inserted progression value");
                    f(value)?;
                    w &= w - 1;
                }
            }
        }
        for &v in self.other.keys() {
            f(v)?;
        }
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

#[derive(Clone, Copy)]
enum DictSource<'a> {
    View(TextDictionaryView<'a>),
    ArcsU32 {
        values: &'a [Arc<str>],
        codes: &'a [u32],
    },
}

impl<'a> DictSource<'a> {
    #[inline]
    fn dict_len(&self) -> usize {
        match *self {
            Self::View(view) => view.dict_len(),
            Self::ArcsU32 { values, .. } => values.len(),
        }
    }

    #[inline]
    fn code_at(&self, row: usize) -> usize {
        match *self {
            Self::View(TextDictionaryView::ArenaU8 { codes, .. }) => codes[row] as usize,
            Self::View(
                TextDictionaryView::ArenaU16 { codes, .. }
                | TextDictionaryView::ArcsU16 { codes, .. },
            ) => codes[row] as usize,
            Self::ArcsU32 { codes, .. } => codes[row] as usize,
        }
    }

    #[inline]
    fn dict_str(&self, code: usize) -> &'a str {
        match *self {
            Self::View(view) => view.dict_str(code),
            Self::ArcsU32 { values, .. } => &values[code],
        }
    }
}

fn apply_group_states(
    aggregates: &[Aggregate],
    states: &mut [State],
    batch: &ColumnBatch,
    rows: &[usize],
    contiguous_all: bool,
    charged_bytes: &mut usize,
    budget: usize,
) -> Result<()> {
    for (spec, state) in aggregates.iter().zip(states.iter_mut()) {
        match spec {
            Aggregate::CountStar => {
                let State::Count(count) = state else {
                    unreachable!("count state");
                };
                let add = i64::try_from(rows.len())
                    .map_err(|_| Error::Invalid("COUNT overflow".into()))?;
                *count = count
                    .checked_add(add)
                    .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
            }
            Aggregate::Count { column } => {
                let State::Count(count) = state else {
                    unreachable!("count state");
                };
                let vector = &batch.columns()[*column];
                let non_null = if vector.null_count() == 0 {
                    rows.len()
                } else {
                    let mut n = 0usize;
                    for &row in rows {
                        if !vector.is_null(row)? {
                            n += 1;
                        }
                    }
                    n
                };
                let add =
                    i64::try_from(non_null).map_err(|_| Error::Invalid("COUNT overflow".into()))?;
                *count = count
                    .checked_add(add)
                    .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
            }
            Aggregate::CountDistinct { column } => {
                let vector = &batch.columns()[*column];
                if vector.data_type() == DataType::Integer
                    && matches!(state, State::Distinct(seen) if seen.is_empty())
                {
                    *state = State::DistinctInteger(Box::default());
                }
                match state {
                    State::DistinctInteger(seen) => {
                        consume_distinct_slice(
                            seen,
                            vector,
                            vector.integer_slice()?,
                            vector.null_count() == 0,
                            rows,
                            contiguous_all,
                            charged_bytes,
                            budget,
                        )?;
                    }
                    State::Distinct(seen) => {
                        for &row in rows {
                            let key = Key::from_column(vector, row)?;
                            if matches!(key, Key::Null) {
                                continue;
                            }
                            if !seen.contains(&key) {
                                reserve(charged_bytes, budget, key.charge())?;
                                seen.insert(key);
                            }
                        }
                    }
                    _ => unreachable!("distinct state"),
                }
            }
            Aggregate::SumInteger { column } => {
                let State::Sum { value, seen } = state else {
                    unreachable!("sum state");
                };
                let vector = &batch.columns()[*column];
                consume_sum_slice(
                    value,
                    seen,
                    vector,
                    vector.integer_slice()?,
                    vector.null_count() == 0,
                    rows,
                )?;
            }
            Aggregate::Min { column } | Aggregate::Max { column } => {
                let is_min = matches!(spec, Aggregate::Min { .. });
                let vector = &batch.columns()[*column];
                if vector.data_type() == DataType::Integer {
                    if matches!(state, State::Extremum(None)) {
                        *state = if is_min {
                            State::MinInt(None)
                        } else {
                            State::MaxInt(None)
                        };
                    }
                    let slot = match state {
                        State::MinInt(slot) if is_min => slot,
                        State::MaxInt(slot) if !is_min => slot,
                        _ => unreachable!("integer extremum state"),
                    };
                    if let Some(candidate) = consume_int_extremum_slice(
                        vector,
                        vector.integer_slice()?,
                        vector.null_count() == 0,
                        rows,
                        contiguous_all,
                        is_min,
                    )? {
                        match slot {
                            None => {
                                reserve(charged_bytes, budget, Key::Integer(0).charge())?;
                                *slot = Some(candidate);
                            }
                            Some(existing) => {
                                *existing = if is_min {
                                    (*existing).min(candidate)
                                } else {
                                    (*existing).max(candidate)
                                };
                            }
                        }
                    }
                    continue;
                }
                let State::Extremum(current) = state else {
                    unreachable!("extremum state");
                };
                for &row in rows {
                    let candidate = Key::from_column(vector, row)?;
                    if matches!(candidate, Key::Null) {
                        continue;
                    }
                    let replace = match current.as_ref() {
                        None => true,
                        Some(existing) => {
                            if is_min {
                                candidate < *existing
                            } else {
                                candidate > *existing
                            }
                        }
                    };
                    if replace {
                        let old_charge = current.as_ref().map_or(0, Key::charge);
                        let new_charge = candidate.charge();
                        if new_charge > old_charge {
                            reserve(charged_bytes, budget, new_charge - old_charge)?;
                        } else {
                            *charged_bytes -= old_charge - new_charge;
                        }
                        *current = Some(candidate);
                    }
                }
            }
            Aggregate::Average { column } => {
                let State::Average(average) = state else {
                    unreachable!("average state");
                };
                let vector = &batch.columns()[*column];
                if vector.data_type() == DataType::Integer {
                    let (sum, count) = consume_average_int_slice(
                        vector,
                        vector.integer_slice()?,
                        vector.null_count() == 0,
                        rows,
                        contiguous_all,
                    )?;
                    average.consume_i64_agg(sum, count)?;
                } else {
                    for &row in rows {
                        average.consume(&vector.value(row)?)?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn consume_int_extremum_slice(
    vector: &ColumnVector,
    slice: IntegerSlice<'_>,
    nonnull: bool,
    rows: &[usize],
    contiguous_all: bool,
    is_min: bool,
) -> Result<Option<i64>> {
    if rows.is_empty() {
        return Ok(None);
    }
    if nonnull {
        let best = match (slice, contiguous_all, is_min) {
            (IntegerSlice::I64(values), true, true) => values[..rows.len()].iter().copied().min(),
            (IntegerSlice::I64(values), true, false) => values[..rows.len()].iter().copied().max(),
            (IntegerSlice::I64(values), false, true) => rows.iter().map(|&r| values[r]).min(),
            (IntegerSlice::I64(values), false, false) => rows.iter().map(|&r| values[r]).max(),
            (IntegerSlice::U8 { base, offsets }, true, true) => offsets[..rows.len()]
                .iter()
                .copied()
                .min()
                .map(|off| base + i64::from(off)),
            (IntegerSlice::U8 { base, offsets }, true, false) => offsets[..rows.len()]
                .iter()
                .copied()
                .max()
                .map(|off| base + i64::from(off)),
            (IntegerSlice::U8 { base, offsets }, false, true) => rows
                .iter()
                .map(|&r| offsets[r])
                .min()
                .map(|off| base + i64::from(off)),
            (IntegerSlice::U8 { base, offsets }, false, false) => rows
                .iter()
                .map(|&r| offsets[r])
                .max()
                .map(|off| base + i64::from(off)),
            (IntegerSlice::U16 { base, offsets }, true, true) => offsets[..rows.len()]
                .iter()
                .copied()
                .min()
                .map(|off| base + i64::from(off)),
            (IntegerSlice::U16 { base, offsets }, true, false) => offsets[..rows.len()]
                .iter()
                .copied()
                .max()
                .map(|off| base + i64::from(off)),
            (IntegerSlice::U16 { base, offsets }, false, true) => rows
                .iter()
                .map(|&r| offsets[r])
                .min()
                .map(|off| base + i64::from(off)),
            (IntegerSlice::U16 { base, offsets }, false, false) => rows
                .iter()
                .map(|&r| offsets[r])
                .max()
                .map(|off| base + i64::from(off)),
            (IntegerSlice::U32 { base, offsets }, true, true) => offsets[..rows.len()]
                .iter()
                .copied()
                .min()
                .map(|off| base + i64::from(off)),
            (IntegerSlice::U32 { base, offsets }, true, false) => offsets[..rows.len()]
                .iter()
                .copied()
                .max()
                .map(|off| base + i64::from(off)),
            (IntegerSlice::U32 { base, offsets }, false, true) => rows
                .iter()
                .map(|&r| offsets[r])
                .min()
                .map(|off| base + i64::from(off)),
            (IntegerSlice::U32 { base, offsets }, false, false) => rows
                .iter()
                .map(|&r| offsets[r])
                .max()
                .map(|off| base + i64::from(off)),
            (IntegerSlice::Sequence { start, step, .. }, _, is_min) => {
                let mut best: Option<i64> = None;
                for &r in rows {
                    let v = start.wrapping_add((r as i64).wrapping_mul(step));
                    best = Some(best.map_or(v, |b| if is_min { b.min(v) } else { b.max(v) }));
                }
                best
            }
        };
        return Ok(best);
    }
    let mut best: Option<i64> = None;
    for &row in rows {
        if !vector.is_null(row)? {
            let v = integer_slice_value(slice, row);
            best = Some(best.map_or(v, |b| if is_min { b.min(v) } else { b.max(v) }));
        }
    }
    Ok(best)
}

fn consume_average_int_slice(
    vector: &ColumnVector,
    slice: IntegerSlice<'_>,
    nonnull: bool,
    rows: &[usize],
    contiguous_all: bool,
) -> Result<(i128, i64)> {
    if rows.is_empty() {
        return Ok((0, 0));
    }
    if nonnull {
        let count =
            i64::try_from(rows.len()).map_err(|_| Error::Invalid("AVG count overflow".into()))?;
        let sum: i128 = match (slice, contiguous_all) {
            (IntegerSlice::I64(values), true) => values[..rows.len()]
                .iter()
                .fold(0i128, |acc, &v| acc + i128::from(v)),
            (IntegerSlice::I64(values), false) => rows
                .iter()
                .fold(0i128, |acc, &r| acc + i128::from(values[r])),
            (IntegerSlice::U8 { base, offsets }, true) => {
                let off_sum: u64 = offsets[..rows.len()].iter().map(|&o| u64::from(o)).sum();
                i128::from(base) * i128::from(count) + i128::from(off_sum)
            }
            (IntegerSlice::U8 { base, offsets }, false) => {
                let off_sum: u64 = rows.iter().map(|&r| u64::from(offsets[r])).sum();
                i128::from(base) * i128::from(count) + i128::from(off_sum)
            }
            (IntegerSlice::U16 { base, offsets }, true) => {
                let off_sum: u64 = offsets[..rows.len()].iter().map(|&o| u64::from(o)).sum();
                i128::from(base) * i128::from(count) + i128::from(off_sum)
            }
            (IntegerSlice::U16 { base, offsets }, false) => {
                let off_sum: u64 = rows.iter().map(|&r| u64::from(offsets[r])).sum();
                i128::from(base) * i128::from(count) + i128::from(off_sum)
            }
            (IntegerSlice::U32 { base, offsets }, true) => {
                let off_sum: u64 = offsets[..rows.len()].iter().map(|&o| u64::from(o)).sum();
                i128::from(base) * i128::from(count) + i128::from(off_sum)
            }
            (IntegerSlice::U32 { base, offsets }, false) => {
                let off_sum: u64 = rows.iter().map(|&r| u64::from(offsets[r])).sum();
                i128::from(base) * i128::from(count) + i128::from(off_sum)
            }
            (IntegerSlice::Sequence { start, step, .. }, _) => {
                rows.iter().fold(0i128, |acc, &r| {
                    acc + i128::from(start.wrapping_add((r as i64).wrapping_mul(step)))
                })
            }
        };
        return Ok((sum, count));
    }
    let mut sum = 0i128;
    let mut count = 0i64;
    for &row in rows {
        if !vector.is_null(row)? {
            sum += i128::from(integer_slice_value(slice, row));
            count = count
                .checked_add(1)
                .ok_or_else(|| Error::Invalid("AVG count overflow".into()))?;
        }
    }
    Ok((sum, count))
}

#[inline]
fn integer_slice_value(slice: IntegerSlice<'_>, row: usize) -> i64 {
    match slice {
        IntegerSlice::I64(values) => values[row],
        IntegerSlice::U8 { base, offsets } => base + i64::from(offsets[row]),
        IntegerSlice::U16 { base, offsets } => base + i64::from(offsets[row]),
        IntegerSlice::U32 { base, offsets } => base + i64::from(offsets[row]),
        IntegerSlice::Sequence { start, step, .. } => {
            start.wrapping_add((row as i64).wrapping_mul(step))
        }
    }
}

#[inline(always)]
fn consume_distinct_iter(
    seen: &mut IntegerSet,
    mut values: impl Iterator<Item = i64>,
    charged: &mut usize,
    budget: usize,
) -> Result<()> {
    const CHARGE: usize = 64;
    while seen.progression.as_ref().is_none_or(|p| p.step.is_none()) {
        let Some(value) = values.next() else {
            return Ok(());
        };
        seen.insert_charged(value, charged, budget)?;
    }
    let Some(prog) = seen.progression.as_mut() else {
        unreachable!()
    };
    let step = prog.step.expect("checked progression step");
    let has_other = seen.other_max.is_some();
    let other_max = seen.other_max.unwrap_or(i64::MIN);
    let mut last = seen.last;
    while let Some(value) = values.next() {
        if last == Some(value) {
            continue;
        }
        if (-128..128).contains(&value) || value < prog.base {
            seen.last = last;
            seen.insert_charged(value, charged, budget)?;
            for rem in values {
                seen.insert_charged(rem, charged, budget)?;
            }
            return Ok(());
        }
        let delta = value.abs_diff(prog.base);
        let Some(index) = (if delta == 0 {
            Some(0)
        } else {
            step.div_exact(delta)
        }) else {
            seen.last = last;
            seen.insert_charged(value, charged, budget)?;
            for rem in values {
                seen.insert_charged(rem, charged, budget)?;
            }
            return Ok(());
        };
        let word = index / 64;
        let bit_mask = 1u64 << (index % 64);
        let present = prog.bits.get(word).is_some_and(|w| (w & bit_mask) != 0);
        if !present {
            if (has_other && value <= other_max)
                || (word >= prog.bits.len() && index > (prog.len + 64) * 8)
            {
                seen.last = last;
                seen.insert_charged(value, charged, budget)?;
                for rem in values {
                    seen.insert_charged(rem, charged, budget)?;
                }
                return Ok(());
            }
            reserve(charged, budget, CHARGE)?;
            if word >= prog.bits.len() {
                prog.bits.resize(word + 1, 0);
            }
            prog.bits[word] |= bit_mask;
            prog.len += 1;
        }
        last = Some(value);
    }
    seen.last = last;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn consume_distinct_slice(
    seen: &mut IntegerSet,
    vector: &ColumnVector,
    slice: IntegerSlice<'_>,
    nonnull: bool,
    rows: &[usize],
    contiguous_all: bool,
    charged: &mut usize,
    budget: usize,
) -> Result<()> {
    match (slice, nonnull, contiguous_all) {
        (IntegerSlice::I64(values), true, true) => {
            consume_distinct_iter(seen, values.iter().copied(), charged, budget)?;
        }
        (IntegerSlice::I64(values), true, false) => {
            consume_distinct_iter(seen, rows.iter().map(|&r| values[r]), charged, budget)?;
        }
        (IntegerSlice::U8 { base, offsets }, true, true) => {
            consume_distinct_iter(
                seen,
                offsets.iter().map(|&off| base + i64::from(off)),
                charged,
                budget,
            )?;
        }
        (IntegerSlice::U8 { base, offsets }, true, false) => {
            consume_distinct_iter(
                seen,
                rows.iter().map(|&r| base + i64::from(offsets[r])),
                charged,
                budget,
            )?;
        }
        (IntegerSlice::U16 { base, offsets }, true, true) => {
            consume_distinct_iter(
                seen,
                offsets.iter().map(|&off| base + i64::from(off)),
                charged,
                budget,
            )?;
        }
        (IntegerSlice::U16 { base, offsets }, true, false) => {
            consume_distinct_iter(
                seen,
                rows.iter().map(|&r| base + i64::from(offsets[r])),
                charged,
                budget,
            )?;
        }
        (IntegerSlice::U32 { base, offsets }, true, true) => {
            consume_distinct_iter(
                seen,
                offsets.iter().map(|&off| base + i64::from(off)),
                charged,
                budget,
            )?;
        }
        (IntegerSlice::U32 { base, offsets }, true, false) => {
            consume_distinct_iter(
                seen,
                rows.iter().map(|&r| base + i64::from(offsets[r])),
                charged,
                budget,
            )?;
        }
        (IntegerSlice::Sequence { start, step, len }, true, true) => {
            consume_distinct_iter(
                seen,
                (0..len).map(|row| start.wrapping_add((row as i64).wrapping_mul(step))),
                charged,
                budget,
            )?;
        }
        (IntegerSlice::Sequence { start, step, .. }, true, false) => {
            consume_distinct_iter(
                seen,
                rows.iter()
                    .map(|&row| start.wrapping_add((row as i64).wrapping_mul(step))),
                charged,
                budget,
            )?;
        }
        (_, false, _) => {
            for &row in rows {
                if !vector.is_null(row)? {
                    seen.insert_charged(integer_slice_value(slice, row), charged, budget)?;
                }
            }
        }
    }
    Ok(())
}

fn consume_sum_slice(
    sum: &mut i64,
    seen: &mut bool,
    vector: &ColumnVector,
    slice: IntegerSlice<'_>,
    nonnull: bool,
    rows: &[usize],
) -> Result<()> {
    match (slice, nonnull) {
        (IntegerSlice::I64(values), true) => {
            for &row in rows {
                *sum = sum
                    .checked_add(values[row])
                    .ok_or_else(|| Error::Invalid("SUM INTEGER overflow".into()))?;
            }
            if !rows.is_empty() {
                *seen = true;
            }
        }
        (IntegerSlice::U8 { base, offsets }, true) => {
            for &row in rows {
                *sum = sum
                    .checked_add(base + i64::from(offsets[row]))
                    .ok_or_else(|| Error::Invalid("SUM INTEGER overflow".into()))?;
            }
            if !rows.is_empty() {
                *seen = true;
            }
        }
        (IntegerSlice::U16 { base, offsets }, true) => {
            for &row in rows {
                *sum = sum
                    .checked_add(base + i64::from(offsets[row]))
                    .ok_or_else(|| Error::Invalid("SUM INTEGER overflow".into()))?;
            }
            if !rows.is_empty() {
                *seen = true;
            }
        }
        (IntegerSlice::U32 { base, offsets }, true) => {
            for &row in rows {
                *sum = sum
                    .checked_add(base + i64::from(offsets[row]))
                    .ok_or_else(|| Error::Invalid("SUM INTEGER overflow".into()))?;
            }
            if !rows.is_empty() {
                *seen = true;
            }
        }
        (IntegerSlice::Sequence { start, step, .. }, true) => {
            for &row in rows {
                *sum = sum
                    .checked_add(start.wrapping_add((row as i64).wrapping_mul(step)))
                    .ok_or_else(|| Error::Invalid("SUM INTEGER overflow".into()))?;
            }
            if !rows.is_empty() {
                *seen = true;
            }
        }
        (_, false) => {
            for &row in rows {
                if !vector.is_null(row)? {
                    *sum = sum
                        .checked_add(integer_slice_value(slice, row))
                        .ok_or_else(|| Error::Invalid("SUM INTEGER overflow".into()))?;
                    *seen = true;
                }
            }
        }
    }
    Ok(())
}

#[inline]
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
            Aggregate::Min { .. } | Aggregate::Max { .. } => State::Extremum(None),
            Aggregate::Average { .. } => State::Average(RunningAverage::default()),
        })
        .collect()
}

type IntKeyGroups = HashMap<i64, Vec<State>, SeededIntBuildHasher>;
type TextKeyGroups = HashMap<Arc<str>, Vec<State>, SeededIntBuildHasher>;
type IntTextKeyGroups = HashMap<i64, TextKeyGroups, SeededIntBuildHasher>;

#[derive(Clone, Copy)]
enum FlatCodes<'a> {
    U8(&'a [u8]),
    U16(&'a [u16]),
}

struct FlatDictBucket {
    total_rows: u64,
    active_count: usize,
    cap: usize,
    counts: Vec<u64>,
    sums_i64: Vec<i64>,
    sums_i128: Option<Vec<i128>>,
    extrema: Vec<i64>,
}

impl FlatDictBucket {
    fn new(cap: usize, n_avg: usize, ext_is_min: &[bool]) -> Self {
        let n_ext = ext_is_min.len();
        let mut extrema = Vec::with_capacity(n_ext * cap);
        for &is_min in ext_is_min {
            let init = if is_min { i64::MAX } else { i64::MIN };
            extrema.resize(extrema.len() + cap, init);
        }
        Self {
            total_rows: 0,
            active_count: 0,
            cap,
            counts: vec![0u64; cap],
            sums_i64: vec![0i64; n_avg * cap],
            sums_i128: None,
            extrema,
        }
    }

    fn resize_cap(&mut self, new_cap: usize, n_avg: usize, ext_is_min: &[bool]) {
        if new_cap <= self.cap {
            return;
        }
        if n_avg == 0 && ext_is_min.is_empty() {
            self.counts.resize(new_cap, 0);
            self.cap = new_cap;
            return;
        }
        let old_cap = self.cap;
        self.counts.resize(new_cap, 0);

        if let Some(old128) = &mut self.sums_i128 {
            let mut new128 = vec![0i128; n_avg * new_cap];
            for a in 0..n_avg {
                new128[a * new_cap..a * new_cap + old_cap]
                    .copy_from_slice(&old128[a * old_cap..(a + 1) * old_cap]);
            }
            *old128 = new128;
        } else {
            let mut new64 = vec![0i64; n_avg * new_cap];
            for a in 0..n_avg {
                new64[a * new_cap..a * new_cap + old_cap]
                    .copy_from_slice(&self.sums_i64[a * old_cap..(a + 1) * old_cap]);
            }
            self.sums_i64 = new64;
        }

        let n_ext = ext_is_min.len();
        let mut new_ext = Vec::with_capacity(n_ext * new_cap);
        for (e, &is_min) in ext_is_min.iter().enumerate() {
            let init = if is_min { i64::MAX } else { i64::MIN };
            new_ext.extend_from_slice(&self.extrema[e * old_cap..(e + 1) * old_cap]);
            new_ext.resize(new_ext.len() + (new_cap - old_cap), init);
        }
        self.extrema = new_ext;
        self.cap = new_cap;
    }

    fn promote_to_i128(&mut self) -> &mut [i128] {
        if self.sums_i128.is_none() {
            let v: Vec<i128> = self.sums_i64.iter().map(|&x| i128::from(x)).collect();
            self.sums_i64.clear();
            self.sums_i64.shrink_to_fit();
            self.sums_i128 = Some(v);
        }
        self.sums_i128.as_mut().expect("promoted sums_i128")
    }

    #[inline]
    fn avg_sum(&self, avg_slot: usize, id: usize) -> i128 {
        match &self.sums_i128 {
            Some(v) => v[avg_slot * self.cap + id],
            None => i128::from(self.sums_i64[avg_slot * self.cap + id]),
        }
    }

    fn string_bytes(&self, offsets: &[u32]) -> usize {
        let dict_len = offsets.len().saturating_sub(1);
        if self.active_count == dict_len && self.cap >= dict_len {
            return *offsets.last().unwrap_or(&0) as usize;
        }
        let mut sum = 0usize;
        for (id, &cnt) in self.counts[..self.cap].iter().enumerate() {
            if cnt > 0 {
                sum += (offsets[id + 1] - offsets[id]) as usize;
            }
        }
        sum
    }
}

enum DictArena {
    Borrowed(Arc<str>),
    Owned(String),
}
impl DictArena {
    #[inline]
    fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(a) => a,
            Self::Owned(s) => s,
        }
    }
    #[inline]
    fn ensure_owned(&mut self) -> &mut String {
        if let Self::Borrowed(a) = self {
            *self = Self::Owned(a.as_ref().to_owned());
        }
        let Self::Owned(s) = self else {
            unreachable!("converted Borrowed to Owned");
        };
        s
    }
    #[inline]
    fn to_arc(&self) -> Arc<str> {
        match self {
            Self::Borrowed(a) => Arc::clone(a),
            Self::Owned(s) => Arc::from(s.as_str()),
        }
    }
}

/// Open-addressed string interner backed by a single flat `DictArena` + `offsets`,
/// storing 32-bit cached hash tags alongside 32-bit entry IDs for single-probe
/// comparison and zero-rehash table growth.
struct ArenaStrIndex {
    slots: Vec<u64>,
    len: usize,
    s0: u64,
    s1: u64,
}
impl ArenaStrIndex {
    const EMPTY: u64 = u64::MAX;

    fn with_capacity(min_entries: usize, s0: u64, s1: u64) -> Self {
        let cap = min_entries.saturating_mul(2).next_power_of_two().max(16);
        Self {
            slots: vec![Self::EMPTY; cap],
            len: 0,
            s0,
            s1,
        }
    }

    fn from_existing(arena: &str, offsets: &[u32], hashes: &[u64], s0: u64, s1: u64) -> Self {
        let n = offsets.len().saturating_sub(1);
        let mut idx = Self::with_capacity(n, s0, s1);
        let mask = idx.slots.len() - 1;
        for (id, &h) in hashes.iter().enumerate().take(n) {
            let tag = h & 0xffff_ffff_0000_0000;
            let mut pos = (h as usize) & mask;
            loop {
                let cur = idx.slots[pos];
                if cur == Self::EMPTY {
                    idx.slots[pos] = tag | (id as u64);
                    idx.len += 1;
                    break;
                }
                if (cur & 0xffff_ffff_0000_0000) == tag {
                    let prev_id = cur as u32 as usize;
                    let a = &arena[offsets[prev_id] as usize..offsets[prev_id + 1] as usize];
                    let b = &arena[offsets[id] as usize..offsets[id + 1] as usize];
                    if a == b {
                        break;
                    }
                }
                pos = (pos + 1) & mask;
            }
        }
        idx
    }

    fn grow(&mut self, hashes: &[u64]) {
        let new_cap = (self.slots.len() * 2).max(16);
        let mask = new_cap - 1;
        let mut new_slots = vec![Self::EMPTY; new_cap];
        for &slot in &self.slots {
            if slot == Self::EMPTY {
                continue;
            }
            let id = slot as u32 as usize;
            let tag = slot & 0xffff_ffff_0000_0000;
            let h = hashes[id];
            let mut pos = (h as usize) & mask;
            while new_slots[pos] != Self::EMPTY {
                pos = (pos + 1) & mask;
            }
            new_slots[pos] = tag | (id as u64);
        }
        self.slots = new_slots;
    }

    #[inline]
    fn lookup_or_insert(
        &mut self,
        arena: &mut DictArena,
        offsets: &mut Vec<u32>,
        hashes: &mut Vec<u64>,
        s: &str,
        h: u64,
    ) -> (u32, bool) {
        if (self.len + 1) * 10 >= self.slots.len() * 6 {
            self.grow(hashes);
        }
        let tag = h & 0xffff_ffff_0000_0000;
        let mask = self.slots.len() - 1;
        let mut pos = (h as usize) & mask;
        let arena_str = arena.as_str();
        loop {
            let slot = self.slots[pos];
            if slot == Self::EMPTY {
                let new_id = offsets.len().saturating_sub(1);
                debug_assert!(new_id < u32::MAX as usize);
                let new_id_u32 = new_id as u32;
                let owned = arena.ensure_owned();
                owned.push_str(s);
                if offsets.is_empty() {
                    offsets.push(0);
                }
                offsets.push(owned.len() as u32);
                hashes.push(h);
                self.slots[pos] = tag | (new_id_u32 as u64);
                self.len += 1;
                return (new_id_u32, true);
            }
            if (slot & 0xffff_ffff_0000_0000) == tag {
                let id = slot as u32;
                let idx = id as usize;
                let existing = &arena_str[offsets[idx] as usize..offsets[idx + 1] as usize];
                if existing == s {
                    return (id, false);
                }
            }
            pos = (pos + 1) & mask;
        }
    }
}

struct FlatDictAggTable {
    is_two_key: bool,
    arena: DictArena,
    offsets: Vec<u32>,
    hashes: Vec<u64>,
    is_sorted_dict: bool,
    str_index: Option<ArenaStrIndex>,
    shard_ids: Vec<Vec<u32>>,
    ext_indices: Vec<usize>,
    avg_indices: Vec<usize>,
    ext_is_min: Vec<bool>,
    agg_count: usize,
    buckets: HashMap<i64, FlatDictBucket, SeededIntBuildHasher>,
}

impl FlatDictAggTable {
    fn new(
        is_two_key: bool,
        arena: Arc<str>,
        offsets: Vec<u32>,
        is_sorted_dict: bool,
        aggregates: &[Aggregate],
    ) -> Self {
        let mut ext_indices = Vec::new();
        let mut avg_indices = Vec::new();
        let mut ext_is_min = Vec::new();
        for (idx, spec) in aggregates.iter().enumerate() {
            match spec {
                Aggregate::CountStar | Aggregate::Count { .. } => {}
                Aggregate::Min { .. } => {
                    ext_indices.push(idx);
                    ext_is_min.push(true);
                }
                Aggregate::Max { .. } => {
                    ext_indices.push(idx);
                    ext_is_min.push(false);
                }
                Aggregate::Average { .. } => avg_indices.push(idx),
                Aggregate::CountDistinct { .. } | Aggregate::SumInteger { .. } => {
                    unreachable!("checked flat eligible")
                }
            }
        }
        Self {
            is_two_key,
            arena: DictArena::Borrowed(arena),
            offsets,
            hashes: Vec::new(),
            is_sorted_dict,
            str_index: None,
            shard_ids: Vec::new(),
            ext_indices,
            avg_indices,
            ext_is_min,
            agg_count: aggregates.len(),
            buckets: HashMap::with_hasher(SeededIntBuildHasher::default()),
        }
    }

    fn new_empty(is_two_key: bool, aggregates: &[Aggregate]) -> Self {
        let mut ext_indices = Vec::new();
        let mut avg_indices = Vec::new();
        let mut ext_is_min = Vec::new();
        for (idx, spec) in aggregates.iter().enumerate() {
            match spec {
                Aggregate::CountStar | Aggregate::Count { .. } => {}
                Aggregate::Min { .. } => {
                    ext_indices.push(idx);
                    ext_is_min.push(true);
                }
                Aggregate::Max { .. } => {
                    ext_indices.push(idx);
                    ext_is_min.push(false);
                }
                Aggregate::Average { .. } => avg_indices.push(idx),
                Aggregate::CountDistinct { .. } | Aggregate::SumInteger { .. } => {
                    unreachable!("checked flat eligible")
                }
            }
        }
        Self {
            is_two_key,
            arena: DictArena::Owned(String::new()),
            offsets: vec![0],
            hashes: Vec::new(),
            is_sorted_dict: false,
            str_index: None,
            shard_ids: Vec::new(),
            ext_indices,
            avg_indices,
            ext_is_min,
            agg_count: aggregates.len(),
            buckets: HashMap::with_hasher(SeededIntBuildHasher::default()),
        }
    }

    #[inline]
    fn dict_len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    #[inline]
    fn dict_str(&self, id: usize) -> &str {
        let s = self.arena.as_str();
        &s[self.offsets[id] as usize..self.offsets[id + 1] as usize]
    }

    #[inline]
    fn is_identical_dict(&self, seg_arena: &Arc<str>, seg_offsets: &[u32]) -> bool {
        if let DictArena::Borrowed(arena) = &self.arena
            && Arc::ptr_eq(arena, seg_arena)
            && seg_offsets.len() == self.offsets.len()
        {
            return true;
        }
        self.is_identical_parts(seg_arena.as_ref(), seg_offsets)
    }

    #[inline]
    fn is_identical_parts(&self, other_str: &str, other_offsets: &[u32]) -> bool {
        let a = self.arena.as_str();
        other_str.len() == a.len()
            && other_offsets.len() == self.offsets.len()
            && other_str.as_bytes() == a.as_bytes()
            && other_offsets == self.offsets.as_slice()
    }

    fn ensure_hashes(&mut self, s0: u64, s1: u64) {
        let n = self.dict_len();
        if self.hashes.len() >= n {
            return;
        }
        self.hashes.reserve(n - self.hashes.len());
        let a = self.arena.as_str();
        for id in self.hashes.len()..n {
            let s = &a[self.offsets[id] as usize..self.offsets[id + 1] as usize];
            self.hashes.push(fast_str_hash(s.as_bytes(), s0, s1));
        }
    }

    fn ensure_str_index(&mut self) -> &mut ArenaStrIndex {
        if self.str_index.is_none() {
            let (s0, s1) = process_hash_seeds();
            self.ensure_hashes(s0, s1);
            let idx = ArenaStrIndex::from_existing(
                self.arena.as_str(),
                &self.offsets,
                &self.hashes,
                s0,
                s1,
            );
            self.str_index = Some(idx);
        }
        self.str_index.as_mut().expect("str_index initialized")
    }

    fn prepare_dict_mapping(
        &mut self,
        seg_arena: &Arc<str>,
        seg_offsets: &[u32],
        map_buf: &mut Vec<u32>,
    ) -> bool {
        if self.is_identical_dict(seg_arena, seg_offsets) {
            return true;
        }
        self.prepare_dict_mapping_raw(seg_arena.as_ref(), seg_offsets, None, map_buf)
    }

    fn prepare_dict_mapping_raw(
        &mut self,
        other_arena: &str,
        other_offsets: &[u32],
        other_hashes: Option<&[u64]>,
        map_buf: &mut Vec<u32>,
    ) -> bool {
        if self.is_identical_parts(other_arena, other_offsets) {
            return true;
        }
        let seg_n = other_offsets.len().saturating_sub(1);
        map_buf.clear();
        map_buf.reserve(seg_n);
        let prev_cap = self.dict_len();

        let _ = self.ensure_str_index();
        let mut str_index = self.str_index.take().expect("str_index initialized");
        let (s0, s1) = (str_index.s0, str_index.s1);
        for i in 0..seg_n {
            let s = &other_arena[other_offsets[i] as usize..other_offsets[i + 1] as usize];
            let h = other_hashes
                .and_then(|hs| hs.get(i).copied())
                .unwrap_or_else(|| fast_str_hash(s.as_bytes(), s0, s1));
            let (id, _) = str_index.lookup_or_insert(
                &mut self.arena,
                &mut self.offsets,
                &mut self.hashes,
                s,
                h,
            );
            map_buf.push(id);
        }
        self.str_index = Some(str_index);

        let new_cap = self.dict_len();
        if new_cap > prev_cap {
            self.is_sorted_dict = false;
            let n_avg = self.avg_indices.len();
            for bucket in self.buckets.values_mut() {
                bucket.resize_cap(new_cap, n_avg, &self.ext_is_min);
            }
        }
        false
    }

    #[inline]
    fn base_group_cost(&self) -> usize {
        let k0_charge = if self.is_two_key { 64 } else { 0 };
        128 + self.agg_count * 128 + k0_charge + 64 + self.ext_indices.len() * 64
    }

    #[allow(clippy::too_many_arguments)]
    fn consume_bucket(
        &mut self,
        k0: i64,
        batch: &ColumnBatch,
        aggregates: &[Aggregate],
        codes: FlatCodes<'_>,
        codes_sorted: bool,
        identity: bool,
        code_map: &[u32],
        selected: &[usize],
        contiguous_all: bool,
        charged_bytes: &mut usize,
        budget: usize,
        scratch_counts: &mut Vec<u64>,
    ) -> Result<()> {
        let cap = self.dict_len();
        let n_avg = self.avg_indices.len();
        let base_cost = self.base_group_cost();
        let bucket = self
            .buckets
            .entry(k0)
            .or_insert_with(|| FlatDictBucket::new(cap, n_avg, &self.ext_is_min));
        if bucket.cap < cap {
            bucket.resize_cap(cap, n_avg, &self.ext_is_min);
        }

        let rows_n = selected.len();
        let dense_ready = identity && contiguous_all && bucket.active_count == cap;
        if dense_ready {
            let next_total = bucket
                .total_rows
                .checked_add(rows_n as u64)
                .filter(|&t| t <= i64::MAX as u64)
                .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
            bucket.total_rows = next_total;
            match codes {
                FlatCodes::U8(c) => {
                    for &code in &c[..rows_n] {
                        bucket.counts[code as usize] += 1;
                    }
                }
                FlatCodes::U16(c) => {
                    for &code in &c[..rows_n] {
                        bucket.counts[code as usize] += 1;
                    }
                }
            }
        } else {
            scratch_counts.clear();
            scratch_counts.resize(cap, 0);
            match (codes, identity, contiguous_all) {
                (FlatCodes::U8(c), true, true) => {
                    for &code in &c[..rows_n] {
                        scratch_counts[code as usize] += 1;
                    }
                }
                (FlatCodes::U16(c), true, true) => {
                    for &code in &c[..rows_n] {
                        scratch_counts[code as usize] += 1;
                    }
                }
                (FlatCodes::U8(c), false, true) => {
                    for &code in &c[..rows_n] {
                        scratch_counts[code_map[code as usize] as usize] += 1;
                    }
                }
                (FlatCodes::U16(c), false, true) => {
                    for &code in &c[..rows_n] {
                        scratch_counts[code_map[code as usize] as usize] += 1;
                    }
                }
                (FlatCodes::U8(c), true, false) => {
                    for &r in selected {
                        scratch_counts[c[r] as usize] += 1;
                    }
                }
                (FlatCodes::U16(c), true, false) => {
                    for &r in selected {
                        scratch_counts[c[r] as usize] += 1;
                    }
                }
                (FlatCodes::U8(c), false, false) => {
                    for &r in selected {
                        scratch_counts[code_map[c[r] as usize] as usize] += 1;
                    }
                }
                (FlatCodes::U16(c), false, false) => {
                    for &r in selected {
                        scratch_counts[code_map[c[r] as usize] as usize] += 1;
                    }
                }
            }
            let mut new_groups = 0usize;
            let mut new_str_bytes = 0usize;
            for (id, (&add, &cnt)) in scratch_counts[..cap]
                .iter()
                .zip(&bucket.counts[..cap])
                .enumerate()
            {
                if add == 0 {
                    continue;
                }
                if cnt.checked_add(add).is_none_or(|t| t > i64::MAX as u64) {
                    return Err(Error::Invalid("COUNT overflow".into()));
                }
                if cnt == 0 {
                    new_groups += 1;
                    new_str_bytes += (self.offsets[id + 1] - self.offsets[id]) as usize;
                }
            }
            let cost = new_groups * base_cost + new_str_bytes;
            reserve(charged_bytes, budget, cost)?;
            for (&add, cnt) in scratch_counts[..cap]
                .iter()
                .zip(bucket.counts[..cap].iter_mut())
            {
                if add > 0 {
                    if *cnt == 0 {
                        bucket.active_count += 1;
                    }
                    *cnt += add;
                }
            }
            bucket.total_rows = bucket
                .total_rows
                .checked_add(rows_n as u64)
                .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
        }

        let new_total = bucket.total_rows;
        for (avg_slot, &agg_idx) in self.avg_indices.iter().enumerate() {
            let Aggregate::Average { column } = aggregates[agg_idx] else {
                unreachable!("avg slot");
            };
            let vec = &batch.columns()[column];
            let slice = vec.integer_slice()?;
            let max_abs = match slice {
                IntegerSlice::U8 { base, .. } => base
                    .checked_add(i64::from(u8::MAX))
                    .map(|hi| base.unsigned_abs().max(hi.unsigned_abs())),
                IntegerSlice::U16 { base, .. } => base
                    .checked_add(i64::from(u16::MAX))
                    .map(|hi| base.unsigned_abs().max(hi.unsigned_abs())),
                IntegerSlice::U32 { base, .. } => base
                    .checked_add(i64::from(u32::MAX))
                    .map(|hi| base.unsigned_abs().max(hi.unsigned_abs())),
                IntegerSlice::I64(_) | IntegerSlice::Sequence { .. } => vec
                    .integer_bounds()?
                    .map(|(lo, hi)| lo.unsigned_abs().max(hi.unsigned_abs())),
            };
            let use_i64 = bucket.sums_i128.is_none()
                && max_abs.is_some_and(|m| {
                    m.checked_mul(new_total)
                        .is_some_and(|p| p <= i64::MAX as u64)
                });

            if use_i64 {
                let dst = &mut bucket.sums_i64[avg_slot * cap..(avg_slot + 1) * cap];
                accumulate_flat_avg_i64(
                    slice,
                    codes,
                    codes_sorted,
                    identity,
                    code_map,
                    selected,
                    contiguous_all,
                    dst,
                );
            } else {
                let full = bucket.promote_to_i128();
                let dst = &mut full[avg_slot * cap..(avg_slot + 1) * cap];
                accumulate_flat_avg_i128(
                    slice,
                    codes,
                    identity,
                    code_map,
                    selected,
                    contiguous_all,
                    dst,
                )?;
            }
        }

        for (ext_slot, &agg_idx) in self.ext_indices.iter().enumerate() {
            let (column, is_min) = match aggregates[agg_idx] {
                Aggregate::Min { column } => (column, true),
                Aggregate::Max { column } => (column, false),
                _ => unreachable!("ext slot"),
            };
            let slice = batch.columns()[column].integer_slice()?;
            let dst = &mut bucket.extrema[ext_slot * cap..(ext_slot + 1) * cap];
            accumulate_flat_ext_i64(
                slice,
                codes,
                codes_sorted,
                identity,
                code_map,
                selected,
                contiguous_all,
                is_min,
                dst,
            );
        }

        Ok(())
    }

    fn merge_from(
        &mut self,
        mut other: Self,
        charged_bytes: &mut usize,
        budget: usize,
        code_map: &mut Vec<u32>,
    ) -> Result<()> {
        if other.buckets.is_empty() {
            return Ok(());
        }
        let same = self.is_identical_parts(other.arena.as_str(), &other.offsets);
        let identity = if same {
            true
        } else {
            let other_hashes = (!other.hashes.is_empty()).then_some(other.hashes.as_slice());
            self.prepare_dict_mapping_raw(
                other.arena.as_str(),
                &other.offsets,
                other_hashes,
                code_map,
            )
        };
        let cap = self.dict_len();
        let n_avg = self.avg_indices.len();
        let n_ext = self.ext_indices.len();
        let base_cost = self.base_group_cost();

        if identity {
            for (k0, mut ob) in other.buckets.drain() {
                if !self.buckets.contains_key(&k0) {
                    let cost = ob.active_count * base_cost + ob.string_bytes(&self.offsets);
                    reserve(charged_bytes, budget, cost)?;
                    self.buckets.insert(k0, ob);
                    continue;
                }
                let dst = self.buckets.get_mut(&k0).expect("existing bucket");
                if dst.cap < cap {
                    dst.resize_cap(cap, n_avg, &self.ext_is_min);
                }
                let mut new_groups = 0usize;
                let mut new_str_bytes = 0usize;
                for id in 0..cap {
                    let add = ob.counts[id];
                    if add == 0 {
                        continue;
                    }
                    if dst.counts[id]
                        .checked_add(add)
                        .is_none_or(|t| t > i64::MAX as u64)
                    {
                        return Err(Error::Invalid("COUNT overflow".into()));
                    }
                    if dst.counts[id] == 0 {
                        new_groups += 1;
                        new_str_bytes += (self.offsets[id + 1] - self.offsets[id]) as usize;
                    }
                }
                reserve(
                    charged_bytes,
                    budget,
                    new_groups * base_cost + new_str_bytes,
                )?;

                // Merge sums cleanly (keeping i64 fast path when safe, else promoting).
                let dst_cap = dst.cap;
                let ob_cap = ob.cap;
                let dst_has_128 = dst.sums_i128.is_some();
                let src_has_128 = ob.sums_i128.is_some();
                if dst_has_128 || src_has_128 {
                    dst.promote_to_i128();
                    ob.promote_to_i128();
                    let dst128 = dst.sums_i128.as_mut().expect("promoted dst sums");
                    let src128 = ob.sums_i128.as_ref().expect("promoted src sums");
                    for a in 0..n_avg {
                        let dslice = &mut dst128[a * dst_cap..(a + 1) * dst_cap];
                        let sslice = &src128[a * ob_cap..(a + 1) * ob_cap];
                        for id in 0..cap {
                            if ob.counts[id] > 0 {
                                dslice[id] =
                                    dslice[id].checked_add(sslice[id]).ok_or_else(|| {
                                        Error::Invalid("AVG floating point overflow".into())
                                    })?;
                            }
                        }
                    }
                } else {
                    let mut overflowed = false;
                    'outer_avg: for a in 0..n_avg {
                        let dslice = &dst.sums_i64[a * dst_cap..(a + 1) * dst_cap];
                        let sslice = &ob.sums_i64[a * ob_cap..(a + 1) * ob_cap];
                        for id in 0..cap {
                            if ob.counts[id] > 0 && dslice[id].checked_add(sslice[id]).is_none() {
                                overflowed = true;
                                break 'outer_avg;
                            }
                        }
                    }
                    if overflowed {
                        dst.promote_to_i128();
                        ob.promote_to_i128();
                        let dst128 = dst.sums_i128.as_mut().expect("promoted dst sums");
                        let src128 = ob.sums_i128.as_ref().expect("promoted src sums");
                        for a in 0..n_avg {
                            let dslice = &mut dst128[a * dst_cap..(a + 1) * dst_cap];
                            let sslice = &src128[a * ob_cap..(a + 1) * ob_cap];
                            for id in 0..cap {
                                if ob.counts[id] > 0 {
                                    dslice[id] =
                                        dslice[id].checked_add(sslice[id]).ok_or_else(|| {
                                            Error::Invalid("AVG floating point overflow".into())
                                        })?;
                                }
                            }
                        }
                    } else {
                        for a in 0..n_avg {
                            let dslice = &mut dst.sums_i64[a * dst_cap..(a + 1) * dst_cap];
                            let sslice = &ob.sums_i64[a * ob_cap..(a + 1) * ob_cap];
                            for id in 0..cap {
                                if ob.counts[id] > 0 {
                                    dslice[id] += sslice[id];
                                }
                            }
                        }
                    }
                }

                for (e, &is_min) in self.ext_is_min.iter().enumerate() {
                    let dslice = &mut dst.extrema[e * dst.cap..(e + 1) * dst.cap];
                    let sslice = &ob.extrema[e * ob.cap..(e + 1) * ob.cap];
                    if is_min {
                        for id in 0..cap {
                            if ob.counts[id] > 0 {
                                dslice[id] = dslice[id].min(sslice[id]);
                            }
                        }
                    } else {
                        for id in 0..cap {
                            if ob.counts[id] > 0 {
                                dslice[id] = dslice[id].max(sslice[id]);
                            }
                        }
                    }
                }
                for id in 0..cap {
                    let add = ob.counts[id];
                    if add > 0 {
                        if dst.counts[id] == 0 {
                            dst.active_count += 1;
                        }
                        dst.counts[id] += add;
                    }
                }
                dst.total_rows = dst
                    .total_rows
                    .checked_add(ob.total_rows)
                    .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
            }
            return Ok(());
        }

        let other_cap = other.dict_len();
        for (k0, mut ob) in other.buckets.drain() {
            let dst = self
                .buckets
                .entry(k0)
                .or_insert_with(|| FlatDictBucket::new(cap, n_avg, &self.ext_is_min));
            if dst.cap < cap {
                dst.resize_cap(cap, n_avg, &self.ext_is_min);
            }
            let mut new_groups = 0usize;
            let mut new_str_bytes = 0usize;
            for (&add, &raw_dst_id) in ob.counts[..other_cap].iter().zip(&code_map[..other_cap]) {
                if add == 0 {
                    continue;
                }
                let dst_id = raw_dst_id as usize;
                if dst.counts[dst_id]
                    .checked_add(add)
                    .is_none_or(|t| t > i64::MAX as u64)
                {
                    return Err(Error::Invalid("COUNT overflow".into()));
                }
                if dst.counts[dst_id] == 0 {
                    new_groups += 1;
                    new_str_bytes += (self.offsets[dst_id + 1] - self.offsets[dst_id]) as usize;
                }
            }
            reserve(
                charged_bytes,
                budget,
                new_groups * base_cost + new_str_bytes,
            )?;

            let dst_cap = dst.cap;
            let ob_cap = ob.cap;
            dst.promote_to_i128();
            ob.promote_to_i128();
            let dst128 = dst.sums_i128.as_mut().expect("promoted dst sums");
            let src128 = ob.sums_i128.as_ref().expect("promoted src sums");
            for a in 0..n_avg {
                let dslice = &mut dst128[a * dst_cap..(a + 1) * dst_cap];
                let sslice = &src128[a * ob_cap..(a + 1) * ob_cap];
                for ((&cnt, &raw_dst_id), &src_val) in ob.counts[..other_cap]
                    .iter()
                    .zip(&code_map[..other_cap])
                    .zip(&sslice[..other_cap])
                {
                    if cnt > 0 {
                        let dst_id = raw_dst_id as usize;
                        dslice[dst_id] = dslice[dst_id]
                            .checked_add(src_val)
                            .ok_or_else(|| Error::Invalid("AVG floating point overflow".into()))?;
                    }
                }
            }
            for e in 0..n_ext {
                let is_min = self.ext_is_min[e];
                let dslice = &mut dst.extrema[e * dst.cap..(e + 1) * dst.cap];
                let sslice = &ob.extrema[e * ob.cap..(e + 1) * ob.cap];
                for ((&cnt, &raw_dst_id), &src_val) in ob.counts[..other_cap]
                    .iter()
                    .zip(&code_map[..other_cap])
                    .zip(&sslice[..other_cap])
                {
                    if cnt > 0 {
                        let dst_id = raw_dst_id as usize;
                        dslice[dst_id] = if is_min {
                            dslice[dst_id].min(src_val)
                        } else {
                            dslice[dst_id].max(src_val)
                        };
                    }
                }
            }
            for (&add, &raw_dst_id) in ob.counts[..other_cap].iter().zip(&code_map[..other_cap]) {
                if add > 0 {
                    let dst_id = raw_dst_id as usize;
                    if dst.counts[dst_id] == 0 {
                        dst.active_count += 1;
                    }
                    dst.counts[dst_id] += add;
                }
            }
            dst.total_rows = dst
                .total_rows
                .checked_add(ob.total_rows)
                .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
        }
        Ok(())
    }

    fn drain_to_generic(
        self,
        aggregates: &[Aggregate],
        groups: &mut HashMap<GroupKey, Vec<State>>,
    ) {
        let dict_len = self.dict_len();
        let arcs: Vec<Arc<str>> = (0..dict_len).map(|i| Arc::from(self.dict_str(i))).collect();
        let mut ext_slot_for_agg = vec![usize::MAX; aggregates.len()];
        for (slot, &agg_idx) in self.ext_indices.iter().enumerate() {
            ext_slot_for_agg[agg_idx] = slot;
        }
        let mut avg_slot_for_agg = vec![usize::MAX; aggregates.len()];
        for (slot, &agg_idx) in self.avg_indices.iter().enumerate() {
            avg_slot_for_agg[agg_idx] = slot;
        }
        for (k0, bucket) in self.buckets {
            groups.reserve(bucket.active_count);
            for (id, (&cnt, arc)) in bucket.counts[..dict_len].iter().zip(&arcs).enumerate() {
                if cnt == 0 {
                    continue;
                }
                let mut st = Vec::with_capacity(aggregates.len());
                for (agg_idx, spec) in aggregates.iter().enumerate() {
                    st.push(match spec {
                        Aggregate::CountStar | Aggregate::Count { .. } => State::Count(cnt as i64),
                        Aggregate::Min { .. } => {
                            let es = ext_slot_for_agg[agg_idx];
                            State::MinInt(Some(bucket.extrema[es * bucket.cap + id]))
                        }
                        Aggregate::Max { .. } => {
                            let es = ext_slot_for_agg[agg_idx];
                            State::MaxInt(Some(bucket.extrema[es * bucket.cap + id]))
                        }
                        Aggregate::Average { .. } => {
                            let avg_s = avg_slot_for_agg[agg_idx];
                            let mut avg = RunningAverage {
                                count: cnt as i64,
                                ..RunningAverage::default()
                            };
                            avg.set_int_sum(bucket.avg_sum(avg_s, id));
                            State::Average(avg)
                        }
                        Aggregate::CountDistinct { .. } | Aggregate::SumInteger { .. } => {
                            unreachable!("checked flat eligible")
                        }
                    });
                }
                let gk = if self.is_two_key {
                    GroupKey::Multiple(vec![Key::Integer(k0), Key::Text(arc.clone())])
                } else {
                    GroupKey::Single(Key::Text(arc.clone()))
                };
                groups.insert(gk, st);
            }
        }
    }

    fn finish_rows(
        self,
        aggregates: &[Aggregate],
        sorted: bool,
        token: Option<&CancellationToken>,
    ) -> Result<Vec<Vec<Value>>> {
        let dict_len = self.dict_len();
        let total: usize = self.buckets.values().map(|b| b.active_count).sum();
        if total == 0 {
            return Ok(Vec::new());
        }
        let mut dict_order: Vec<usize> = (0..dict_len).collect();
        if sorted && !self.is_sorted_dict {
            dict_order.sort_by(|&a, &b| self.dict_str(a).cmp(self.dict_str(b)));
        }
        let mut k0s: Vec<i64> = self.buckets.keys().copied().collect();
        if sorted && self.is_two_key {
            k0s.sort_unstable();
        }
        let dict_strings: Vec<String> =
            (0..dict_len).map(|i| self.dict_str(i).to_owned()).collect();
        let mut ext_slot_for_agg = vec![usize::MAX; aggregates.len()];
        for (slot, &agg_idx) in self.ext_indices.iter().enumerate() {
            ext_slot_for_agg[agg_idx] = slot;
        }
        let mut avg_slot_for_agg = vec![usize::MAX; aggregates.len()];
        for (slot, &agg_idx) in self.avg_indices.iter().enumerate() {
            avg_slot_for_agg[agg_idx] = slot;
        }

        let key_cols = if self.is_two_key { 2 } else { 1 };
        let mut out = Vec::with_capacity(total);
        let mut checked = 0usize;
        for k0 in k0s {
            let bucket = &self.buckets[&k0];
            for &id in &dict_order {
                let cnt = bucket.counts[id];
                if cnt == 0 {
                    continue;
                }
                if (checked & 0xff) == 0
                    && let Some(t) = token
                {
                    t.check()?;
                }
                checked += 1;
                let mut row = Vec::with_capacity(key_cols + aggregates.len());
                if self.is_two_key {
                    row.push(Value::Integer(k0));
                }
                row.push(Value::Text(dict_strings[id].clone()));
                for (agg_idx, spec) in aggregates.iter().enumerate() {
                    row.push(match spec {
                        Aggregate::CountStar | Aggregate::Count { .. } => {
                            Value::Integer(cnt as i64)
                        }
                        Aggregate::Min { .. } | Aggregate::Max { .. } => {
                            let es = ext_slot_for_agg[agg_idx];
                            Value::Integer(bucket.extrema[es * bucket.cap + id])
                        }
                        Aggregate::Average { .. } => {
                            let avg_s = avg_slot_for_agg[agg_idx];
                            Value::Float((bucket.avg_sum(avg_s, id) as f64) / (cnt as f64))
                        }
                        Aggregate::CountDistinct { .. } | Aggregate::SumInteger { .. } => {
                            unreachable!("checked flat eligible")
                        }
                    });
                }
                out.push(row);
            }
        }
        Ok(out)
    }

    fn finish_columnar(
        &self,
        aggregates: &[Aggregate],
        order: &[(usize, bool)],
        output: &[usize],
    ) -> Result<Option<ColumnBatch>> {
        let dict_len = self.dict_len();
        let key_cols = if self.is_two_key { 2 } else { 1 };
        let raw_cols = key_cols + aggregates.len();
        if output.is_empty()
            || output.iter().any(|&c| c >= raw_cols)
            || dict_len > u16::MAX as usize
        {
            return Ok(None);
        }
        let total_rows: usize = self.buckets.values().map(|b| b.active_count).sum();
        if total_rows == 0 {
            return Ok(None);
        }
        let (k0_desc, text_desc) = if self.is_two_key {
            match order {
                [] => (false, false),
                &[(0, d0)] => (d0, false),
                &[(0, d0), (1, d1)] => (d0, d1),
                _ => return Ok(None),
            }
        } else {
            match order {
                [] => (false, false),
                &[(0, d0)] => (false, d0),
                _ => return Ok(None),
            }
        };

        let mut need_raw = vec![false; raw_cols];
        for &col in output {
            need_raw[col] = true;
        }
        let mut dict_order: Vec<usize> = (0..dict_len).collect();
        if !self.is_sorted_dict {
            dict_order.sort_by(|&a, &b| self.dict_str(a).cmp(self.dict_str(b)));
        }
        if text_desc {
            dict_order.reverse();
        }
        let mut k0s: Vec<i64> = self.buckets.keys().copied().collect();
        if self.is_two_key {
            k0s.sort_unstable();
            if k0_desc {
                k0s.reverse();
            }
        }

        let text_raw_col = if self.is_two_key { 1 } else { 0 };
        let mut raw_vecs: Vec<Option<ColumnVector>> = vec![None; raw_cols];

        if self.is_two_key && need_raw[0] {
            let mut v = Vec::with_capacity(total_rows);
            for &k0 in &k0s {
                let n = self.buckets[&k0].active_count;
                v.resize(v.len() + n, k0);
            }
            raw_vecs[0] = Some(ColumnVector::from_integers(v));
        }

        if need_raw[text_raw_col] {
            let all_dense = self.buckets.values().all(|b| b.active_count == dict_len);
            if dict_len <= 256 {
                let mut codes = Vec::with_capacity(total_rows);
                if all_dense && self.is_sorted_dict && !text_desc {
                    for _ in 0..k0s.len() {
                        for id in 0..dict_len {
                            codes.push(id as u8);
                        }
                    }
                } else if all_dense {
                    for _ in 0..k0s.len() {
                        for &id in &dict_order {
                            codes.push(id as u8);
                        }
                    }
                } else {
                    for &k0 in &k0s {
                        let b = &self.buckets[&k0];
                        for &id in &dict_order {
                            if b.counts[id] > 0 {
                                codes.push(id as u8);
                            }
                        }
                    }
                }
                let codes_sorted = !self.is_two_key && !text_desc && self.is_sorted_dict;
                raw_vecs[text_raw_col] = Some(ColumnVector::from_arena_dict_u8(
                    self.arena.to_arc(),
                    self.offsets.clone(),
                    codes,
                    self.is_sorted_dict,
                    codes_sorted,
                )?);
            } else {
                let mut codes = Vec::with_capacity(total_rows);
                if all_dense && self.is_sorted_dict && !text_desc {
                    for _ in 0..k0s.len() {
                        for id in 0..dict_len {
                            codes.push(id as u16);
                        }
                    }
                } else if all_dense {
                    for _ in 0..k0s.len() {
                        for &id in &dict_order {
                            codes.push(id as u16);
                        }
                    }
                } else {
                    for &k0 in &k0s {
                        let b = &self.buckets[&k0];
                        for &id in &dict_order {
                            if b.counts[id] > 0 {
                                codes.push(id as u16);
                            }
                        }
                    }
                }
                let codes_sorted = !self.is_two_key && !text_desc && self.is_sorted_dict;
                raw_vecs[text_raw_col] = Some(ColumnVector::from_arena_dict_u16(
                    self.arena.to_arc(),
                    self.offsets.clone(),
                    codes,
                    self.is_sorted_dict,
                    codes_sorted,
                )?);
            }
        }

        let mut ext_slot_for_agg = vec![usize::MAX; aggregates.len()];
        for (slot, &agg_idx) in self.ext_indices.iter().enumerate() {
            ext_slot_for_agg[agg_idx] = slot;
        }
        let mut avg_slot_for_agg = vec![usize::MAX; aggregates.len()];
        for (slot, &agg_idx) in self.avg_indices.iter().enumerate() {
            avg_slot_for_agg[agg_idx] = slot;
        }

        let all_dense = self.buckets.values().all(|b| b.active_count == dict_len);
        for (agg_idx, spec) in aggregates.iter().enumerate() {
            let raw_col = key_cols + agg_idx;
            if !need_raw[raw_col] {
                continue;
            }
            match spec {
                Aggregate::CountStar | Aggregate::Count { .. } => {
                    let mut v = Vec::with_capacity(total_rows);
                    for &k0 in &k0s {
                        let b = &self.buckets[&k0];
                        if all_dense && self.is_sorted_dict && !text_desc {
                            for &c in &b.counts[..dict_len] {
                                v.push(c as i64);
                            }
                        } else {
                            for &id in &dict_order {
                                if b.counts[id] > 0 {
                                    v.push(b.counts[id] as i64);
                                }
                            }
                        }
                    }
                    raw_vecs[raw_col] = Some(ColumnVector::from_integers(v));
                }
                Aggregate::Min { .. } | Aggregate::Max { .. } => {
                    let es = ext_slot_for_agg[agg_idx];
                    let mut v = Vec::with_capacity(total_rows);
                    for &k0 in &k0s {
                        let b = &self.buckets[&k0];
                        let s = &b.extrema[es * b.cap..(es + 1) * b.cap];
                        if all_dense && self.is_sorted_dict && !text_desc {
                            v.extend_from_slice(&s[..dict_len]);
                        } else {
                            for &id in &dict_order {
                                if b.counts[id] > 0 {
                                    v.push(s[id]);
                                }
                            }
                        }
                    }
                    raw_vecs[raw_col] = Some(ColumnVector::from_integers(v));
                }
                Aggregate::Average { .. } => {
                    let avg_s = avg_slot_for_agg[agg_idx];
                    let mut v = Vec::with_capacity(total_rows);
                    for &k0 in &k0s {
                        let b = &self.buckets[&k0];
                        if all_dense && self.is_sorted_dict && !text_desc {
                            let counts = &b.counts[..dict_len];
                            match &b.sums_i128 {
                                Some(sums) => {
                                    let ss = &sums[avg_s * b.cap..avg_s * b.cap + dict_len];
                                    for (&sum, &cnt) in ss.iter().zip(counts.iter()) {
                                        v.push((sum as f64) / (cnt as f64));
                                    }
                                }
                                None => {
                                    let ss = &b.sums_i64[avg_s * b.cap..avg_s * b.cap + dict_len];
                                    for (&sum, &cnt) in ss.iter().zip(counts.iter()) {
                                        v.push((sum as f64) / (cnt as f64));
                                    }
                                }
                            }
                        } else {
                            for &id in &dict_order {
                                let cnt = b.counts[id];
                                if cnt > 0 {
                                    v.push((b.avg_sum(avg_s, id) as f64) / (cnt as f64));
                                }
                            }
                        }
                    }
                    raw_vecs[raw_col] = Some(ColumnVector::from_valid_floats(v));
                }
                Aggregate::CountDistinct { .. } | Aggregate::SumInteger { .. } => {
                    unreachable!("checked flat eligible")
                }
            }
        }

        let mut remaining_uses = vec![0usize; raw_cols];
        for &c in output {
            remaining_uses[c] += 1;
        }
        let mut projected = Vec::with_capacity(output.len());
        for &c in output {
            remaining_uses[c] -= 1;
            let vec = if remaining_uses[c] == 0 {
                raw_vecs[c].take().expect("populated raw column")
            } else {
                raw_vecs[c].as_ref().expect("populated raw column").clone()
            };
            projected.push(vec);
        }
        Ok(Some(ColumnBatch::from_vectors(projected, total_rows)?))
    }
}

#[allow(clippy::too_many_arguments)]
fn accumulate_flat_avg_i64(
    slice: IntegerSlice<'_>,
    codes: FlatCodes<'_>,
    codes_sorted: bool,
    identity: bool,
    code_map: &[u32],
    selected: &[usize],
    contiguous_all: bool,
    dst: &mut [i64],
) {
    let n = selected.len();
    if identity && contiguous_all {
        if codes_sorted {
            match codes {
                FlatCodes::U8(c) => {
                    let c = &c[..n];
                    let mut i = 0usize;
                    while i < n {
                        let code = c[i];
                        let mut j = i + 1;
                        while j < n && c[j] == code {
                            j += 1;
                        }
                        dst[code as usize] += sum_int_slice_range(slice, i, j);
                        i = j;
                    }
                }
                FlatCodes::U16(c) => {
                    let c = &c[..n];
                    let mut i = 0usize;
                    while i < n {
                        let code = c[i];
                        let mut j = i + 1;
                        while j < n && c[j] == code {
                            j += 1;
                        }
                        dst[code as usize] += sum_int_slice_range(slice, i, j);
                        i = j;
                    }
                }
            }
            return;
        }
        match (slice, codes) {
            (IntegerSlice::U8 { base: 0, offsets }, FlatCodes::U8(c)) => {
                for (&code, &off) in c[..n].iter().zip(offsets[..n].iter()) {
                    dst[code as usize] += i64::from(off);
                }
            }
            (IntegerSlice::U8 { base: 0, offsets }, FlatCodes::U16(c)) => {
                for (&code, &off) in c[..n].iter().zip(offsets[..n].iter()) {
                    dst[code as usize] += i64::from(off);
                }
            }
            (IntegerSlice::U8 { base, offsets }, FlatCodes::U8(c)) => {
                for (&code, &off) in c[..n].iter().zip(offsets[..n].iter()) {
                    dst[code as usize] += base + i64::from(off);
                }
            }
            (IntegerSlice::U8 { base, offsets }, FlatCodes::U16(c)) => {
                for (&code, &off) in c[..n].iter().zip(offsets[..n].iter()) {
                    dst[code as usize] += base + i64::from(off);
                }
            }
            (IntegerSlice::U16 { base, offsets }, FlatCodes::U8(c)) => {
                for (&code, &off) in c[..n].iter().zip(offsets[..n].iter()) {
                    dst[code as usize] += base + i64::from(off);
                }
            }
            (IntegerSlice::U16 { base, offsets }, FlatCodes::U16(c)) => {
                for (&code, &off) in c[..n].iter().zip(offsets[..n].iter()) {
                    dst[code as usize] += base + i64::from(off);
                }
            }
            (IntegerSlice::U32 { base, offsets }, FlatCodes::U8(c)) => {
                for (&code, &off) in c[..n].iter().zip(offsets[..n].iter()) {
                    dst[code as usize] += base + i64::from(off);
                }
            }
            (IntegerSlice::U32 { base, offsets }, FlatCodes::U16(c)) => {
                for (&code, &off) in c[..n].iter().zip(offsets[..n].iter()) {
                    dst[code as usize] += base + i64::from(off);
                }
            }
            (IntegerSlice::I64(vals), FlatCodes::U8(c)) => {
                for (&code, &val) in c[..n].iter().zip(vals[..n].iter()) {
                    dst[code as usize] += val;
                }
            }
            (IntegerSlice::I64(vals), FlatCodes::U16(c)) => {
                for (&code, &val) in c[..n].iter().zip(vals[..n].iter()) {
                    dst[code as usize] += val;
                }
            }
            (IntegerSlice::Sequence { start, step, .. }, _) => {
                let mut cur = start;
                match codes {
                    FlatCodes::U8(c) => {
                        for &code in &c[..n] {
                            dst[code as usize] += cur;
                            cur = cur.wrapping_add(step);
                        }
                    }
                    FlatCodes::U16(c) => {
                        for &code in &c[..n] {
                            dst[code as usize] += cur;
                            cur = cur.wrapping_add(step);
                        }
                    }
                }
            }
        }
        return;
    }
    for &r in selected {
        let id = match (codes, identity) {
            (FlatCodes::U8(c), true) => c[r] as usize,
            (FlatCodes::U16(c), true) => c[r] as usize,
            (FlatCodes::U8(c), false) => code_map[c[r] as usize] as usize,
            (FlatCodes::U16(c), false) => code_map[c[r] as usize] as usize,
        };
        dst[id] += integer_slice_value(slice, r);
    }
}

#[inline]
fn sum_int_slice_range(slice: IntegerSlice<'_>, start: usize, end: usize) -> i64 {
    let cnt = (end - start) as i64;
    match slice {
        IntegerSlice::U8 { base, offsets } => {
            let s: i64 = offsets[start..end].iter().map(|&o| i64::from(o)).sum();
            base * cnt + s
        }
        IntegerSlice::U16 { base, offsets } => {
            let s: i64 = offsets[start..end].iter().map(|&o| i64::from(o)).sum();
            base * cnt + s
        }
        IntegerSlice::U32 { base, offsets } => {
            let s: i64 = offsets[start..end].iter().map(|&o| i64::from(o)).sum();
            base * cnt + s
        }
        IntegerSlice::I64(vals) => vals[start..end].iter().sum(),
        IntegerSlice::Sequence {
            start: s0, step, ..
        } => {
            let mut sum = 0i64;
            let mut cur = s0.wrapping_add((start as i64).wrapping_mul(step));
            for _ in start..end {
                sum += cur;
                cur = cur.wrapping_add(step);
            }
            sum
        }
    }
}

fn accumulate_flat_avg_i128(
    slice: IntegerSlice<'_>,
    codes: FlatCodes<'_>,
    identity: bool,
    code_map: &[u32],
    selected: &[usize],
    contiguous_all: bool,
    dst: &mut [i128],
) -> Result<()> {
    let n = selected.len();
    if contiguous_all {
        for r in 0..n {
            let id = match (codes, identity) {
                (FlatCodes::U8(c), true) => c[r] as usize,
                (FlatCodes::U16(c), true) => c[r] as usize,
                (FlatCodes::U8(c), false) => code_map[c[r] as usize] as usize,
                (FlatCodes::U16(c), false) => code_map[c[r] as usize] as usize,
            };
            dst[id] = dst[id]
                .checked_add(i128::from(integer_slice_value(slice, r)))
                .ok_or_else(|| Error::Invalid("AVG floating point overflow".into()))?;
        }
    } else {
        for &r in selected {
            let id = match (codes, identity) {
                (FlatCodes::U8(c), true) => c[r] as usize,
                (FlatCodes::U16(c), true) => c[r] as usize,
                (FlatCodes::U8(c), false) => code_map[c[r] as usize] as usize,
                (FlatCodes::U16(c), false) => code_map[c[r] as usize] as usize,
            };
            dst[id] = dst[id]
                .checked_add(i128::from(integer_slice_value(slice, r)))
                .ok_or_else(|| Error::Invalid("AVG floating point overflow".into()))?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn accumulate_flat_ext_i64(
    slice: IntegerSlice<'_>,
    codes: FlatCodes<'_>,
    codes_sorted: bool,
    identity: bool,
    code_map: &[u32],
    selected: &[usize],
    contiguous_all: bool,
    is_min: bool,
    dst: &mut [i64],
) {
    let n = selected.len();
    if identity && contiguous_all {
        if codes_sorted {
            match codes {
                FlatCodes::U8(c) => {
                    let c = &c[..n];
                    let mut i = 0usize;
                    while i < n {
                        let code = c[i];
                        let mut j = i + 1;
                        while j < n && c[j] == code {
                            j += 1;
                        }
                        let v = ext_int_slice_range(slice, i, j, is_min);
                        let slot = &mut dst[code as usize];
                        *slot = if is_min {
                            (*slot).min(v)
                        } else {
                            (*slot).max(v)
                        };
                        i = j;
                    }
                }
                FlatCodes::U16(c) => {
                    let c = &c[..n];
                    let mut i = 0usize;
                    while i < n {
                        let code = c[i];
                        let mut j = i + 1;
                        while j < n && c[j] == code {
                            j += 1;
                        }
                        let v = ext_int_slice_range(slice, i, j, is_min);
                        let slot = &mut dst[code as usize];
                        *slot = if is_min {
                            (*slot).min(v)
                        } else {
                            (*slot).max(v)
                        };
                        i = j;
                    }
                }
            }
            return;
        }
        match (slice, codes, is_min) {
            (IntegerSlice::U32 { base, offsets }, FlatCodes::U8(c), false) => {
                for (&code, &off) in c[..n].iter().zip(offsets[..n].iter()) {
                    let v = base + i64::from(off);
                    let slot = &mut dst[code as usize];
                    if v > *slot {
                        *slot = v;
                    }
                }
            }
            (IntegerSlice::U32 { base, offsets }, FlatCodes::U16(c), false) => {
                for (&code, &off) in c[..n].iter().zip(offsets[..n].iter()) {
                    let v = base + i64::from(off);
                    let slot = &mut dst[code as usize];
                    if v > *slot {
                        *slot = v;
                    }
                }
            }
            (IntegerSlice::U32 { base, offsets }, FlatCodes::U8(c), true) => {
                for (&code, &off) in c[..n].iter().zip(offsets[..n].iter()) {
                    let v = base + i64::from(off);
                    let slot = &mut dst[code as usize];
                    if v < *slot {
                        *slot = v;
                    }
                }
            }
            (IntegerSlice::U32 { base, offsets }, FlatCodes::U16(c), true) => {
                for (&code, &off) in c[..n].iter().zip(offsets[..n].iter()) {
                    let v = base + i64::from(off);
                    let slot = &mut dst[code as usize];
                    if v < *slot {
                        *slot = v;
                    }
                }
            }
            (IntegerSlice::I64(vals), FlatCodes::U8(c), false) => {
                for (&code, &v) in c[..n].iter().zip(vals[..n].iter()) {
                    let slot = &mut dst[code as usize];
                    if v > *slot {
                        *slot = v;
                    }
                }
            }
            (IntegerSlice::I64(vals), FlatCodes::U16(c), false) => {
                for (&code, &v) in c[..n].iter().zip(vals[..n].iter()) {
                    let slot = &mut dst[code as usize];
                    if v > *slot {
                        *slot = v;
                    }
                }
            }
            (IntegerSlice::Sequence { start, step, .. }, _, _) => {
                let mut cur = start;
                match codes {
                    FlatCodes::U8(c) => {
                        for &code in &c[..n] {
                            let slot = &mut dst[code as usize];
                            *slot = if is_min {
                                (*slot).min(cur)
                            } else {
                                (*slot).max(cur)
                            };
                            cur = cur.wrapping_add(step);
                        }
                    }
                    FlatCodes::U16(c) => {
                        for &code in &c[..n] {
                            let slot = &mut dst[code as usize];
                            *slot = if is_min {
                                (*slot).min(cur)
                            } else {
                                (*slot).max(cur)
                            };
                            cur = cur.wrapping_add(step);
                        }
                    }
                }
            }
            _ => {
                for r in 0..n {
                    let id = match codes {
                        FlatCodes::U8(c) => c[r] as usize,
                        FlatCodes::U16(c) => c[r] as usize,
                    };
                    let v = integer_slice_value(slice, r);
                    let slot = &mut dst[id];
                    *slot = if is_min {
                        (*slot).min(v)
                    } else {
                        (*slot).max(v)
                    };
                }
            }
        }
        return;
    }
    for &r in selected {
        let id = match (codes, identity) {
            (FlatCodes::U8(c), true) => c[r] as usize,
            (FlatCodes::U16(c), true) => c[r] as usize,
            (FlatCodes::U8(c), false) => code_map[c[r] as usize] as usize,
            (FlatCodes::U16(c), false) => code_map[c[r] as usize] as usize,
        };
        let v = integer_slice_value(slice, r);
        let slot = &mut dst[id];
        *slot = if is_min {
            (*slot).min(v)
        } else {
            (*slot).max(v)
        };
    }
}

#[inline]
fn ext_int_slice_range(slice: IntegerSlice<'_>, start: usize, end: usize, is_min: bool) -> i64 {
    match slice {
        IntegerSlice::U8 { base, offsets } => {
            if is_min {
                let m = offsets[start..end].iter().copied().min().unwrap_or(0);
                base + i64::from(m)
            } else {
                let m = offsets[start..end].iter().copied().max().unwrap_or(0);
                base + i64::from(m)
            }
        }
        IntegerSlice::U16 { base, offsets } => {
            if is_min {
                let m = offsets[start..end].iter().copied().min().unwrap_or(0);
                base + i64::from(m)
            } else {
                let m = offsets[start..end].iter().copied().max().unwrap_or(0);
                base + i64::from(m)
            }
        }
        IntegerSlice::U32 { base, offsets } => {
            if is_min {
                let m = offsets[start..end].iter().copied().min().unwrap_or(0);
                base + i64::from(m)
            } else {
                let m = offsets[start..end].iter().copied().max().unwrap_or(0);
                base + i64::from(m)
            }
        }
        IntegerSlice::I64(vals) => {
            if is_min {
                vals[start..end].iter().copied().min().unwrap_or(i64::MAX)
            } else {
                vals[start..end].iter().copied().max().unwrap_or(i64::MIN)
            }
        }
        IntegerSlice::Sequence {
            start: s0, step, ..
        } => {
            let v0 = s0.wrapping_add((start as i64).wrapping_mul(step));
            let v1 = s0.wrapping_add(((end - 1) as i64).wrapping_mul(step));
            if is_min { v0.min(v1) } else { v0.max(v1) }
        }
    }
}

pub struct HashAggregate {
    keys: Vec<usize>,
    aggregates: Vec<Aggregate>,
    groups: HashMap<GroupKey, Vec<State>>,
    int_groups: Option<IntKeyGroups>,
    null_int_group: Option<Vec<State>>,
    text_groups: Option<TextKeyGroups>,
    null_text_group: Option<Vec<State>>,
    text_count_groups: Option<HashMap<Arc<str>, i64, SeededIntBuildHasher>>,
    null_text_count: Option<i64>,
    int_text_groups: Option<IntTextKeyGroups>,
    flat_dict: Option<FlatDictAggTable>,
    flat_dict_code_map: Vec<u32>,
    flat_dict_counts_buf: Vec<u64>,
    selected_buf: Vec<usize>,
    buckets_buf: Vec<Vec<usize>>,
    dict_counts_buf: Vec<i64>,
    int_run_buckets: Vec<(i64, Vec<usize>)>,
    flat_u64_buf: Vec<u64>,
    flat_i128_buf: Vec<i128>,
    flat_ext_buf: Vec<i64>,
    flat_agg_i128_buf: Vec<i128>,
    flat_agg_i64_buf: Vec<i64>,
    schema: Option<Vec<DataType>>,
    charged_bytes: usize,
    budget: usize,
    failed: bool,
}
fn cmp_flat_count_candidate(
    arena: &str,
    offsets: &[u32],
    raw_order: &[(u8, bool)],
    cnt_a: u64,
    id_a: usize,
    cnt_b: u64,
    id_b: usize,
) -> Ordering {
    for &(col, desc) in raw_order {
        let ord = match col {
            0 => {
                let sa = &arena[offsets[id_a] as usize..offsets[id_a + 1] as usize];
                let sb = &arena[offsets[id_b] as usize..offsets[id_b + 1] as usize];
                sa.cmp(sb)
            }
            1 => cnt_a.cmp(&cnt_b),
            _ => Ordering::Equal,
        };
        if ord != Ordering::Equal {
            return if desc { ord.reverse() } else { ord };
        }
    }
    Ordering::Equal
}

fn sift_up_worst(
    heap: &mut [(u64, usize)],
    mut child: usize,
    arena: &str,
    offsets: &[u32],
    raw_order: &[(u8, bool)],
) {
    while child > 0 {
        let parent = (child - 1) / 2;
        if cmp_flat_count_candidate(
            arena,
            offsets,
            raw_order,
            heap[child].0,
            heap[child].1,
            heap[parent].0,
            heap[parent].1,
        ) != Ordering::Greater
        {
            break;
        }
        heap.swap(parent, child);
        child = parent;
    }
}

fn sift_down_worst(
    heap: &mut [(u64, usize)],
    arena: &str,
    offsets: &[u32],
    raw_order: &[(u8, bool)],
) {
    let mut idx = 0usize;
    let len = heap.len();
    loop {
        let left = idx * 2 + 1;
        if left >= len {
            break;
        }
        let right = left + 1;
        let worst = if right < len
            && cmp_flat_count_candidate(
                arena,
                offsets,
                raw_order,
                heap[right].0,
                heap[right].1,
                heap[left].0,
                heap[left].1,
            ) == Ordering::Greater
        {
            right
        } else {
            left
        };
        if cmp_flat_count_candidate(
            arena,
            offsets,
            raw_order,
            heap[worst].0,
            heap[worst].1,
            heap[idx].0,
            heap[idx].1,
        ) != Ordering::Greater
        {
            break;
        }
        heap.swap(idx, worst);
        idx = worst;
    }
}

fn extract_top_k_1key_count(
    arena: &str,
    offsets: &[u32],
    counts: &[u64],
    target: usize,
    raw_order: &[(u8, bool)],
    token: Option<&CancellationToken>,
) -> Result<Vec<Vec<Value>>> {
    if target == 0 {
        return Ok(Vec::new());
    }
    let desc_count_first = raw_order.first() == Some(&(1, true));
    let asc_count_first = raw_order.first() == Some(&(1, false));
    let mut heap: Vec<(u64, usize)> = Vec::with_capacity(target.min(counts.len()));
    for (id, &cnt) in counts.iter().enumerate() {
        if (id & 0xfff) == 0
            && let Some(t) = token
        {
            t.check()?;
        }
        if cnt == 0 {
            continue;
        }
        if heap.len() < target {
            heap.push((cnt, id));
            let last = heap.len() - 1;
            sift_up_worst(&mut heap, last, arena, offsets, raw_order);
        } else {
            if (desc_count_first && cnt < heap[0].0) || (asc_count_first && cnt > heap[0].0) {
                continue;
            }
            if cmp_flat_count_candidate(arena, offsets, raw_order, cnt, id, heap[0].0, heap[0].1)
                == Ordering::Less
            {
                heap[0] = (cnt, id);
                sift_down_worst(&mut heap, arena, offsets, raw_order);
            }
        }
    }
    heap.sort_unstable_by(|&(ca, ia), &(cb, ib)| {
        cmp_flat_count_candidate(arena, offsets, raw_order, ca, ia, cb, ib)
    });
    Ok(heap
        .into_iter()
        .map(|(cnt, id)| {
            let s = &arena[offsets[id] as usize..offsets[id + 1] as usize];
            vec![Value::Text(s.to_owned()), Value::Integer(cnt as i64)]
        })
        .collect())
}

enum RowSelection<'a> {
    Filter {
        predicate: Option<&'a Predicate>,
        deleted_bits: Option<&'a [u8]>,
    },
    Preselected(&'a [usize]),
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
            int_groups: None,
            null_int_group: None,
            text_groups: None,
            null_text_group: None,
            text_count_groups: None,
            null_text_count: None,
            int_text_groups: None,
            flat_dict: None,
            flat_dict_code_map: Vec::new(),
            flat_dict_counts_buf: Vec::new(),
            selected_buf: Vec::new(),
            buckets_buf: Vec::new(),
            dict_counts_buf: Vec::new(),
            int_run_buckets: Vec::new(),
            flat_u64_buf: Vec::new(),
            flat_i128_buf: Vec::new(),
            flat_ext_buf: Vec::new(),
            flat_agg_i128_buf: Vec::new(),
            flat_agg_i64_buf: Vec::new(),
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
    /// Threshold key for single-integer GROUP BY ordered LIMIT pruning: returns
    /// `Some(k)` where at least `limit` distinct non-null integer keys exist and
    /// `k` is the boundary key beyond which new groups cannot enter Top-K.
    pub fn top_int_key_threshold(&self, limit: usize, descending: bool) -> Option<i64> {
        if limit == 0 || self.keys.len() != 1 {
            return None;
        }
        let mut keys: Vec<i64> = if let Some(int_groups) = &self.int_groups
            && self.groups.is_empty()
        {
            if int_groups.len() < limit {
                return None;
            }
            int_groups.keys().copied().collect()
        } else {
            let mut collected: Vec<i64> = self
                .groups
                .keys()
                .filter_map(|k| match k {
                    GroupKey::Single(Key::Integer(v)) => Some(*v),
                    _ => None,
                })
                .collect();
            if let Some(int_groups) = &self.int_groups {
                collected.extend(int_groups.keys().copied());
            }
            if collected.len() < limit {
                return None;
            }
            collected
        };
        if descending {
            let (_, val, _) = keys.select_nth_unstable_by(limit - 1, |a, b| b.cmp(a));
            Some(*val)
        } else {
            let (_, val, _) = keys.select_nth_unstable(limit - 1);
            Some(*val)
        }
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
        self.consume_excluding(batch, predicate, None, None)
    }
    pub fn consume_with_cancellation(
        &mut self,
        batch: &ColumnBatch,
        predicate: Option<&Predicate>,
        token: &CancellationToken,
    ) -> Result<()> {
        self.consume_excluding(batch, predicate, None, Some(token))
    }
    pub fn consume_excluding(
        &mut self,
        batch: &ColumnBatch,
        predicate: Option<&Predicate>,
        deleted_bits: Option<&[u8]>,
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        self.consume_selection(
            batch,
            RowSelection::Filter {
                predicate,
                deleted_bits,
            },
            token,
        )
    }
    pub fn consume_selected(
        &mut self,
        batch: &ColumnBatch,
        selected: &[usize],
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        self.consume_selection(batch, RowSelection::Preselected(selected), token)
    }
    fn consume_selection(
        &mut self,
        batch: &ColumnBatch,
        selection: RowSelection<'_>,
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        if self.failed {
            return Err(Error::Invalid(
                "aggregation operator previously failed".into(),
            ));
        }
        let result = self.consume_inner(batch, selection, token);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn consume_inner(
        &mut self,
        batch: &ColumnBatch,
        selection: RowSelection<'_>,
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
                | Aggregate::SumInteger { column }
                | Aggregate::Min { column }
                | Aggregate::Max { column }
                | Aggregate::Average { column } => *column,
            };
            let ty = types
                .get(column)
                .ok_or_else(|| Error::Invalid("aggregate column out of bounds".into()))?;
            if matches!(spec, Aggregate::SumInteger { .. }) && *ty != DataType::Integer {
                return Err(Error::Invalid("SUM INTEGER needs an integer column".into()));
            }
            if matches!(spec, Aggregate::Average { .. })
                && !matches!(ty, DataType::Integer | DataType::Float)
            {
                return Err(Error::Invalid("AVG requires numeric input".into()));
            }
        }
        self.schema = Some(types);
        let mut owned_selected = std::mem::take(&mut self.selected_buf);
        let preselected = match selection {
            RowSelection::Filter {
                predicate,
                deleted_bits,
            } => {
                if self.keys.is_empty()
                    && predicate.is_none()
                    && deleted_bits.is_none()
                    && batch.row_count() > 0
                {
                    self.selected_buf = owned_selected;
                    return self.consume_group_ex(
                        GroupKey::Global,
                        batch,
                        &ALL_ROWS[..batch.row_count()],
                        true,
                        token,
                    );
                }
                if predicate.is_none() && deleted_bits.is_none() && batch.row_count() > 0 {
                    self.selected_buf = owned_selected;
                    return self.consume_rows_with_selection(
                        batch,
                        &ALL_ROWS[..batch.row_count()],
                        true,
                        token,
                    );
                }
                filter_excluding_into(batch, predicate, deleted_bits, &mut owned_selected)?;
                let res = self.consume_rows_with_selection(
                    batch,
                    owned_selected.as_slice(),
                    owned_selected.len() == batch.row_count(),
                    token,
                );
                self.selected_buf = owned_selected;
                return res;
            }
            RowSelection::Preselected(rows) => {
                for &row in rows {
                    if row >= batch.row_count() {
                        self.selected_buf = owned_selected;
                        return Err(Error::Invalid("selected row index out of bounds".into()));
                    }
                }
                Some(rows)
            }
        };
        let result = self.consume_rows_with_selection(
            batch,
            preselected.expect("preselected rows"),
            false,
            token,
        );
        self.selected_buf = owned_selected;
        result
    }
    fn consume_rows_with_selection(
        &mut self,
        batch: &ColumnBatch,
        selected: &[usize],
        contiguous_all: bool,
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        if selected.is_empty() {
            if let Some(token) = token {
                token.check()?;
            }
            return Ok(());
        }
        if self.keys.is_empty() {
            return self.consume_group(GroupKey::Global, batch, selected, token);
        }
        if let [column] = self.keys.as_slice()
            && batch.columns()[*column].data_type() == DataType::Integer
        {
            let use_int_map = self.groups.is_empty()
                && self.text_groups.is_none()
                && self.text_count_groups.is_none()
                && self.int_text_groups.is_none()
                && self.flat_dict.is_none();
            let vector = &batch.columns()[*column];
            let slice = vector.integer_slice()?;
            let nonnull = vector.null_count() == 0;
            // Constant integer key across the entire batch (common on time buckets).
            let raw_bounds = vector.integer_bounds()?;
            if use_int_map
                && nonnull
                && let Some((low, high)) = raw_bounds
                && low == high
            {
                return self.consume_int_group_ex(low, batch, selected, contiguous_all, token);
            }
            // Reuse immutable-vector bounds across repeated scans. If the full
            // vector is wide, retain the narrower selected-row fallback.
            let mut bounds = raw_bounds;
            if bounds
                .is_some_and(|(low, high)| high.checked_sub(low).is_none_or(|width| width > 255))
            {
                bounds = None;
                for &row in selected {
                    if nonnull || !vector.is_null(row)? {
                        let value = integer_slice_value(slice, row);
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
                    match (slice, nonnull) {
                        (IntegerSlice::U8 { base, offsets }, true) if base == low => {
                            for &row in selected {
                                counts[offsets[row] as usize] += 1;
                            }
                        }
                        (IntegerSlice::U8 { base, offsets }, true) => {
                            for &row in selected {
                                counts[((base + i64::from(offsets[row])) - low) as usize] += 1;
                            }
                        }
                        (IntegerSlice::U8 { base, offsets }, false) => {
                            for &row in selected {
                                let code = if vector.is_null(row)? {
                                    null
                                } else {
                                    ((base + i64::from(offsets[row])) - low) as usize
                                };
                                counts[code] += 1;
                            }
                        }
                        (IntegerSlice::I64(values), true) => {
                            for &row in selected {
                                counts[(values[row] - low) as usize] += 1;
                            }
                        }
                        (_, true) => {
                            for &row in selected {
                                counts[(integer_slice_value(slice, row) - low) as usize] += 1;
                            }
                        }
                        (_, false) => {
                            for &row in selected {
                                let code = if vector.is_null(row)? {
                                    null
                                } else {
                                    (integer_slice_value(slice, row) - low) as usize
                                };
                                counts[code] += 1;
                            }
                        }
                    }
                    for (code, count) in counts[..=null]
                        .iter()
                        .copied()
                        .enumerate()
                        .filter(|(_, count)| *count > 0)
                    {
                        if use_int_map {
                            if code == null {
                                self.consume_null_int_count(count, token)?;
                            } else {
                                self.consume_int_count(low + code as i64, count, token)?;
                            }
                        } else {
                            let key = if code == null {
                                Key::Null
                            } else {
                                Key::Integer(low + code as i64)
                            };
                            self.consume_count(GroupKey::Single(key), count, token)?;
                        }
                    }
                    return Ok(());
                }
                let mut buckets = std::mem::take(&mut self.buckets_buf);
                if buckets.len() <= null {
                    buckets.resize_with(null + 1, Vec::new);
                }
                for bucket in &mut buckets[..=null] {
                    bucket.clear();
                }
                match (slice, nonnull) {
                    (IntegerSlice::U8 { base, offsets }, true) if base == low => {
                        for &row in selected {
                            buckets[offsets[row] as usize].push(row);
                        }
                    }
                    (_, true) => {
                        for &row in selected {
                            buckets[(integer_slice_value(slice, row) - low) as usize].push(row);
                        }
                    }
                    (_, false) => {
                        for &row in selected {
                            let code = if vector.is_null(row)? {
                                null
                            } else {
                                (integer_slice_value(slice, row) - low) as usize
                            };
                            buckets[code].push(row);
                        }
                    }
                }
                for (code, rows) in buckets[..=null]
                    .iter()
                    .enumerate()
                    .filter(|(_, rows)| !rows.is_empty())
                {
                    let res = if use_int_map {
                        if code == null {
                            self.consume_null_int_group(batch, rows, token)
                        } else {
                            self.consume_int_group_ex(low + code as i64, batch, rows, false, token)
                        }
                    } else {
                        let key = if code == null {
                            Key::Null
                        } else {
                            Key::Integer(low + code as i64)
                        };
                        self.consume_group(GroupKey::Single(key), batch, rows, token)
                    };
                    if let Err(err) = res {
                        self.buckets_buf = buckets;
                        return Err(err);
                    }
                }
                self.buckets_buf = buckets;
                return Ok(());
            }
            if use_int_map {
                return self.consume_wide_int_key(batch, vector, slice, nonnull, selected, token);
            }
        }
        if let [column] = self.keys.as_slice() {
            let vector = &batch.columns()[*column];
            if self.try_consume_flat_dict_1key(batch, vector, selected, contiguous_all, token)? {
                return Ok(());
            }
            if let Some(view) = vector.text_dictionary_view() {
                return self.consume_dictionary_view(
                    batch,
                    vector,
                    DictSource::View(view),
                    selected,
                    contiguous_all,
                    token,
                );
            }
            if let Some((dictionary, codes)) = vector.text_dictionary() {
                return self.consume_dictionary_view(
                    batch,
                    vector,
                    DictSource::ArcsU32 {
                        values: dictionary,
                        codes,
                    },
                    selected,
                    contiguous_all,
                    token,
                );
            }
        }
        if let [col0, col1] = self.keys.as_slice()
            && batch.columns()[*col0].data_type() == DataType::Integer
            && self.groups.is_empty()
            && self.int_groups.is_none()
            && self.text_groups.is_none()
            && self.text_count_groups.is_none()
            && self.int_text_groups.is_none()
            && self.is_flat_agg_eligible(batch)
        {
            let v0 = &batch.columns()[*col0];
            let v1 = &batch.columns()[*col1];
            if v0.null_count() == 0 && v1.null_count() == 0 {
                if self.try_consume_flat_dict_2key(
                    batch,
                    v0,
                    v1,
                    selected,
                    contiguous_all,
                    token,
                )? {
                    return Ok(());
                }
                if self.flat_dict.is_none() {
                    if let Some(view) = v1.text_dictionary_view()
                        && view.dict_len() <= 4096
                    {
                        if self.try_consume_int_text_dict(
                            batch,
                            v0,
                            DictSource::View(view),
                            selected,
                            contiguous_all,
                            token,
                        )? {
                            return Ok(());
                        }
                    } else if let Some((dictionary, codes)) = v1.text_dictionary()
                        && dictionary.len() <= 4096
                        && self.try_consume_int_text_dict(
                            batch,
                            v0,
                            DictSource::ArcsU32 {
                                values: dictionary,
                                codes,
                            },
                            selected,
                            contiguous_all,
                            token,
                        )?
                    {
                        return Ok(());
                    }
                }
            }
        }
        self.drain_specialized_groups_to_generic();
        for &row in selected {
            if let Some(token) = token {
                token.check()?;
            }
            let key = GroupKey::from_row(&self.keys, batch, row)?;
            self.consume_group(key, batch, std::slice::from_ref(&row), token)?;
        }
        Ok(())
    }
    fn consume_wide_int_key(
        &mut self,
        batch: &ColumnBatch,
        vector: &ColumnVector,
        slice: IntegerSlice<'_>,
        nonnull: bool,
        selected: &[usize],
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        let mut buckets = std::mem::take(&mut self.int_run_buckets);
        for (_, rows) in &mut buckets {
            rows.clear();
        }
        let mut null_rows = Vec::new();
        let mut last_idx = usize::MAX;
        let mut overflow_pos: Option<usize> = None;
        for (pos, &row) in selected.iter().enumerate() {
            if !nonnull && vector.is_null(row)? {
                null_rows.push(row);
                continue;
            }
            let k = integer_slice_value(slice, row);
            if last_idx < buckets.len() && buckets[last_idx].0 == k {
                buckets[last_idx].1.push(row);
            } else if let Some(idx) = buckets
                .iter()
                .position(|(bk, rows)| !rows.is_empty() && *bk == k)
            {
                last_idx = idx;
                buckets[idx].1.push(row);
            } else if let Some(slot) = buckets.iter().position(|(_, rows)| rows.is_empty()) {
                buckets[slot].0 = k;
                buckets[slot].1.push(row);
                last_idx = slot;
            } else if buckets.len() < 64 {
                buckets.push((k, vec![row]));
                last_idx = buckets.len() - 1;
            } else {
                overflow_pos = Some(pos);
                break;
            }
        }
        let res: Result<()> = (|| {
            if !null_rows.is_empty() {
                self.consume_null_int_group(batch, &null_rows, token)?;
            }
            for (k, rows) in &buckets {
                if !rows.is_empty() {
                    self.consume_int_group_ex(*k, batch, rows, false, token)?;
                }
            }
            if let Some(start) = overflow_pos {
                for &row in &selected[start..] {
                    if !nonnull && vector.is_null(row)? {
                        self.consume_null_int_group(batch, std::slice::from_ref(&row), token)?;
                    } else {
                        let k = integer_slice_value(slice, row);
                        self.consume_int_group_ex(
                            k,
                            batch,
                            std::slice::from_ref(&row),
                            false,
                            token,
                        )?;
                    }
                }
            }
            Ok(())
        })();
        self.int_run_buckets = buckets;
        res
    }
    fn drain_text_groups_to_generic(&mut self) {
        self.drain_specialized_groups_to_generic();
    }
    fn drain_specialized_groups_to_generic(&mut self) {
        if let Some(cnt) = self.null_text_count.take() {
            self.groups
                .insert(GroupKey::Single(Key::Null), vec![State::Count(cnt)]);
        }
        if let Some(text_counts) = self.text_count_groups.take() {
            self.groups.reserve(text_counts.len());
            for (k, cnt) in text_counts {
                self.groups
                    .insert(GroupKey::Single(Key::Text(k)), vec![State::Count(cnt)]);
            }
        }
        if let Some(null_states) = self.null_text_group.take() {
            self.groups.insert(GroupKey::Single(Key::Null), null_states);
        }
        if let Some(text_groups) = self.text_groups.take() {
            self.groups.reserve(text_groups.len());
            for (k, st) in text_groups {
                self.groups.insert(GroupKey::Single(Key::Text(k)), st);
            }
        }
        if let Some(null_states) = self.null_int_group.take() {
            self.groups.insert(GroupKey::Single(Key::Null), null_states);
        }
        if let Some(int_groups) = self.int_groups.take() {
            self.groups.reserve(int_groups.len());
            for (k, st) in int_groups {
                self.groups.insert(GroupKey::Single(Key::Integer(k)), st);
            }
        }
        if let Some(int_text_groups) = self.int_text_groups.take() {
            for (k0, map) in int_text_groups {
                self.groups.reserve(map.len());
                for (k1, st) in map {
                    self.groups.insert(
                        GroupKey::Multiple(vec![Key::Integer(k0), Key::Text(k1)]),
                        st,
                    );
                }
            }
        }
        if let Some(flat_dict) = self.flat_dict.take() {
            flat_dict.drain_to_generic(&self.aggregates, &mut self.groups);
        }
    }
    fn consume_dictionary_view(
        &mut self,
        batch: &ColumnBatch,
        vector: &ColumnVector,
        dict: DictSource<'_>,
        selected: &[usize],
        contiguous_all: bool,
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        if self.flat_dict.is_some() {
            self.drain_specialized_groups_to_generic();
        }
        let nonnull = vector.null_count() == 0;
        let dict_len = dict.dict_len();
        let count_only = self
            .aggregates
            .iter()
            .all(|spec| matches!(spec, Aggregate::CountStar));
        if count_only {
            let mut counts = std::mem::take(&mut self.dict_counts_buf);
            counts.clear();
            counts.resize(dict_len + 1, 0);
            let res: Result<()> = (|| {
                match (dict, nonnull, contiguous_all) {
                    (DictSource::View(TextDictionaryView::ArenaU8 { codes, .. }), true, true) => {
                        for &code in &codes[..batch.row_count()] {
                            counts[code as usize] += 1;
                        }
                    }
                    (DictSource::View(TextDictionaryView::ArenaU8 { codes, .. }), true, false) => {
                        for &row in selected {
                            counts[codes[row] as usize] += 1;
                        }
                    }
                    (DictSource::View(TextDictionaryView::ArenaU16 { codes, .. }), true, true)
                    | (DictSource::View(TextDictionaryView::ArcsU16 { codes, .. }), true, true) => {
                        for &code in &codes[..batch.row_count()] {
                            counts[code as usize] += 1;
                        }
                    }
                    (DictSource::View(TextDictionaryView::ArenaU16 { codes, .. }), true, false)
                    | (DictSource::View(TextDictionaryView::ArcsU16 { codes, .. }), true, false) => {
                        for &row in selected {
                            counts[codes[row] as usize] += 1;
                        }
                    }
                    (DictSource::ArcsU32 { codes, .. }, true, true) => {
                        for &code in &codes[..batch.row_count()] {
                            counts[code as usize] += 1;
                        }
                    }
                    (DictSource::ArcsU32 { codes, .. }, true, false) => {
                        for &row in selected {
                            counts[codes[row] as usize] += 1;
                        }
                    }
                    (d, false, _) => {
                        for &row in selected {
                            let code = if vector.is_null(row)? {
                                dict_len
                            } else {
                                d.code_at(row)
                            };
                            counts[code] += 1;
                        }
                    }
                }
                let single_count_star = self.aggregates.len() == 1
                    && matches!(self.aggregates[0], Aggregate::CountStar);
                if single_count_star && self.text_groups.is_none() && self.groups.is_empty() {
                    if self.text_count_groups.is_none() {
                        self.text_count_groups = Some(HashMap::with_capacity_and_hasher(
                            dict_len.min(4096),
                            SeededIntBuildHasher::default(),
                        ));
                    }
                    let text_counts = self.text_count_groups.as_mut().expect("text_count_groups");
                    let agg_cost = 128 + self.aggregates.len() * 128;
                    let mut checked = 0usize;
                    for (code, &amount) in counts[..=dict_len].iter().enumerate() {
                        if amount <= 0 {
                            continue;
                        }
                        if checked & 0xff == 0
                            && let Some(token) = token
                        {
                            token.check()?;
                        }
                        checked += 1;
                        if code == dict_len {
                            if let Some(cur) = self.null_text_count.as_mut() {
                                *cur = cur
                                    .checked_add(amount)
                                    .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
                            } else {
                                reserve(
                                    &mut self.charged_bytes,
                                    self.budget,
                                    agg_cost + Key::Null.charge(),
                                )?;
                                self.null_text_count = Some(amount);
                            }
                        } else {
                            let s = dict.dict_str(code);
                            if let Some(cur) = text_counts.get_mut(s) {
                                *cur = cur
                                    .checked_add(amount)
                                    .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
                            } else {
                                let cost = agg_cost + 64 + s.len();
                                reserve(&mut self.charged_bytes, self.budget, cost)?;
                                text_counts.insert(Arc::from(s), amount);
                            }
                        }
                    }
                    return Ok(());
                }
                if self.text_groups.is_none() && self.groups.is_empty() {
                    self.text_groups = Some(HashMap::with_capacity_and_hasher(
                        dict_len.min(4096),
                        SeededIntBuildHasher::default(),
                    ));
                }
                let mut checked = 0usize;
                for (code, &amount) in counts[..=dict_len].iter().enumerate() {
                    if amount <= 0 {
                        continue;
                    }
                    if checked & 0xff == 0
                        && let Some(token) = token
                    {
                        token.check()?;
                    }
                    checked += 1;
                    if code == dict_len {
                        if self.text_groups.is_some() {
                            let states = self.ensure_null_text_group()?;
                            for state in states {
                                let State::Count(count) = state else {
                                    unreachable!("COUNT STAR fast path")
                                };
                                *count = count
                                    .checked_add(amount)
                                    .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
                            }
                        } else {
                            self.consume_count(GroupKey::Single(Key::Null), amount, token)?;
                        }
                    } else if let Some(text_groups) = &mut self.text_groups {
                        let s = dict.dict_str(code);
                        let states = if let Some(states) = text_groups.get_mut(s) {
                            states
                        } else {
                            let cost = 128 + self.aggregates.len() * 128 + 64 + s.len();
                            reserve(&mut self.charged_bytes, self.budget, cost)?;
                            let arc: Arc<str> = Arc::from(s);
                            let states = states(&self.aggregates);
                            text_groups.entry(arc).or_insert(states)
                        };
                        for state in states {
                            let State::Count(count) = state else {
                                unreachable!("COUNT STAR fast path")
                            };
                            *count = count
                                .checked_add(amount)
                                .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
                        }
                    } else {
                        let arc: Arc<str> = match dict {
                            DictSource::View(TextDictionaryView::ArcsU16 { values, .. })
                            | DictSource::ArcsU32 { values, .. } => values[code].clone(),
                            _ => Arc::from(dict.dict_str(code)),
                        };
                        self.consume_count(GroupKey::Single(Key::Text(arc)), amount, token)?;
                    }
                }
                Ok(())
            })();
            self.dict_counts_buf = counts;
            return res;
        }
        if dict_len <= 4096
            && selected.len() >= 128
            && self.groups.is_empty()
            && self.int_groups.is_none()
            && self.int_text_groups.is_none()
            && self.text_count_groups.is_none()
            && self.flat_dict.is_none()
            && self.is_flat_agg_eligible(batch)
        {
            if self.text_groups.is_none() {
                self.text_groups = Some(HashMap::with_capacity_and_hasher(
                    dict_len.min(4096),
                    SeededIntBuildHasher::default(),
                ));
            }
            return self.consume_dict_flat(
                batch,
                vector,
                dict,
                nonnull,
                selected,
                contiguous_all,
                token,
                None,
            );
        }
        let mut buckets = std::mem::take(&mut self.buckets_buf);
        if buckets.len() <= dict_len {
            buckets.resize_with(dict_len + 1, Vec::new);
        }
        for bucket in &mut buckets[..=dict_len] {
            bucket.clear();
        }
        let res: Result<()> = (|| {
            match (dict, nonnull) {
                (DictSource::View(TextDictionaryView::ArenaU8 { codes, .. }), true) => {
                    for &row in selected {
                        buckets[codes[row] as usize].push(row);
                    }
                }
                (DictSource::View(TextDictionaryView::ArenaU16 { codes, .. }), true)
                | (DictSource::View(TextDictionaryView::ArcsU16 { codes, .. }), true) => {
                    for &row in selected {
                        buckets[codes[row] as usize].push(row);
                    }
                }
                (DictSource::ArcsU32 { codes, .. }, true) => {
                    for &row in selected {
                        buckets[codes[row] as usize].push(row);
                    }
                }
                (d, false) => {
                    for &row in selected {
                        let code = if vector.is_null(row)? {
                            dict_len
                        } else {
                            d.code_at(row)
                        };
                        buckets[code].push(row);
                    }
                }
            }
            if self.text_groups.is_none() && self.groups.is_empty() {
                self.drain_text_groups_to_generic();
                if self.groups.is_empty() {
                    self.text_groups = Some(HashMap::with_capacity_and_hasher(
                        dict_len.min(4096),
                        SeededIntBuildHasher::default(),
                    ));
                }
            }
            for (code, rows) in buckets[..=dict_len].iter().enumerate() {
                if rows.is_empty() {
                    continue;
                }
                if let Some(token) = token {
                    token.check()?;
                }
                if code == dict_len {
                    if self.text_groups.is_some() {
                        let _ = self.ensure_null_text_group()?;
                        let mut st = self.null_text_group.take().expect("initialized null group");
                        let agg_res = apply_group_states(
                            &self.aggregates,
                            &mut st,
                            batch,
                            rows,
                            false,
                            &mut self.charged_bytes,
                            self.budget,
                        );
                        self.null_text_group = Some(st);
                        agg_res?;
                    } else {
                        self.consume_group(GroupKey::Single(Key::Null), batch, rows, token)?;
                    }
                } else if self.text_groups.is_some() {
                    let s = dict.dict_str(code);
                    let text_groups = self.text_groups.as_mut().expect("text_groups");
                    if let Some(st) = text_groups.get_mut(s) {
                        apply_group_states(
                            &self.aggregates,
                            st,
                            batch,
                            rows,
                            false,
                            &mut self.charged_bytes,
                            self.budget,
                        )?;
                    } else {
                        let cost = 128 + self.aggregates.len() * 128 + 64 + s.len();
                        reserve(&mut self.charged_bytes, self.budget, cost)?;
                        let arc: Arc<str> = Arc::from(s);
                        let st_ref = text_groups
                            .entry(arc)
                            .or_insert_with(|| states(&self.aggregates));
                        apply_group_states(
                            &self.aggregates,
                            st_ref,
                            batch,
                            rows,
                            false,
                            &mut self.charged_bytes,
                            self.budget,
                        )?;
                    }
                } else {
                    let arc: Arc<str> = match dict {
                        DictSource::View(TextDictionaryView::ArcsU16 { values, .. })
                        | DictSource::ArcsU32 { values, .. } => values[code].clone(),
                        _ => Arc::from(dict.dict_str(code)),
                    };
                    self.consume_group(GroupKey::Single(Key::Text(arc)), batch, rows, token)?;
                }
            }
            Ok(())
        })();
        self.buckets_buf = buckets;
        res
    }
    fn is_flat_agg_eligible(&self, batch: &ColumnBatch) -> bool {
        self.aggregates.iter().all(|spec| match spec {
            Aggregate::CountStar => true,
            Aggregate::Count { column } => batch.columns()[*column].null_count() == 0,
            Aggregate::Min { column }
            | Aggregate::Max { column }
            | Aggregate::Average { column } => {
                let v = &batch.columns()[*column];
                v.data_type() == DataType::Integer && v.null_count() == 0
            }
            Aggregate::CountDistinct { .. } | Aggregate::SumInteger { .. } => false,
        })
    }
    fn try_consume_flat_dict_1key(
        &mut self,
        batch: &ColumnBatch,
        vector: &ColumnVector,
        selected: &[usize],
        contiguous_all: bool,
        token: Option<&CancellationToken>,
    ) -> Result<bool> {
        let can_use = self.groups.is_empty()
            && self.int_groups.is_none()
            && self.null_int_group.is_none()
            && self.text_groups.is_none()
            && self.null_text_group.is_none()
            && self.text_count_groups.is_none()
            && self.null_text_count.is_none()
            && self.int_text_groups.is_none()
            && vector.null_count() == 0
            && self.is_flat_agg_eligible(batch);
        if !can_use {
            return Ok(false);
        }
        let is_count_star_only =
            self.aggregates.len() == 1 && matches!(self.aggregates[0], Aggregate::CountStar);
        if !is_count_star_only && selected.len() < 32 && self.flat_dict.is_none() {
            return Ok(false);
        }
        if let Some((seg_arena, seg_offsets)) = vector.dict_arena() {
            let seg_dict_len = seg_offsets.len().saturating_sub(1);
            let max_dict_len = if is_count_star_only { 65_536 } else { 4096 };
            if seg_dict_len == 0 || seg_dict_len > max_dict_len {
                return Ok(false);
            }
            let codes = match vector.text_dictionary_view() {
                Some(TextDictionaryView::ArenaU8 { codes, .. }) => FlatCodes::U8(codes),
                Some(TextDictionaryView::ArenaU16 { codes, .. }) => FlatCodes::U16(codes),
                _ => return Ok(false),
            };
            if let Some(token) = token {
                token.check()?;
            }
            if is_count_star_only {
                let use_identity =
                    (self.flat_dict.is_none() && contiguous_all && seg_dict_len <= 4096)
                        || self
                            .flat_dict
                            .as_ref()
                            .is_some_and(|t| t.is_identical_dict(seg_arena, seg_offsets));
                if !use_identity {
                    self.consume_flat_count_local_dict(
                        seg_arena,
                        seg_offsets,
                        codes,
                        batch.row_count(),
                        selected,
                        contiguous_all,
                    )?;
                    return Ok(true);
                }
            }
            let seg_sorted = vector.dict_is_sorted();
            let codes_sorted = vector.dict_codes_sorted();
            let table = self.flat_dict.get_or_insert_with(|| {
                FlatDictAggTable::new(
                    false,
                    Arc::clone(seg_arena),
                    seg_offsets.to_vec(),
                    seg_sorted,
                    &self.aggregates,
                )
            });
            debug_assert!(!table.is_two_key);
            let mut code_map = std::mem::take(&mut self.flat_dict_code_map);
            let mut scratch_counts = std::mem::take(&mut self.flat_dict_counts_buf);
            let identity = table.prepare_dict_mapping(seg_arena, seg_offsets, &mut code_map);
            let res = table.consume_bucket(
                0,
                batch,
                &self.aggregates,
                codes,
                codes_sorted,
                identity,
                &code_map,
                selected,
                contiguous_all,
                &mut self.charged_bytes,
                self.budget,
                &mut scratch_counts,
            );
            self.flat_dict_code_map = code_map;
            self.flat_dict_counts_buf = scratch_counts;
            res?;
            return Ok(true);
        }
        if is_count_star_only && let Some(plain) = vector.plain_text_view() {
            if let Some(token) = token {
                token.check()?;
            }
            self.consume_flat_count_plain_text(
                plain,
                batch.row_count(),
                selected,
                contiguous_all,
                token,
            )?;
            return Ok(true);
        }
        Ok(false)
    }
    #[allow(clippy::too_many_arguments)]
    fn intern_and_count_one_str(
        table: &mut FlatDictAggTable,
        str_index: &mut ArenaStrIndex,
        bucket: &mut FlatDictBucket,
        s0: u64,
        s1: u64,
        base_cost: usize,
        charged_bytes: &mut usize,
        budget: usize,
        s: &str,
        add: u64,
    ) -> Result<()> {
        let h = fast_str_hash(s.as_bytes(), s0, s1);
        let (dst_u32, _) = str_index.lookup_or_insert(
            &mut table.arena,
            &mut table.offsets,
            &mut table.hashes,
            s,
            h,
        );
        let dst_id = dst_u32 as usize;
        if dst_id >= bucket.counts.len() {
            bucket.counts.resize(dst_id + 1, 0);
            bucket.cap = bucket.counts.len();
        }
        let next = bucket.counts[dst_id]
            .checked_add(add)
            .filter(|&v| v <= i64::MAX as u64)
            .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
        if bucket.counts[dst_id] == 0 {
            reserve(charged_bytes, budget, base_cost + s.len())?;
            bucket.active_count += 1;
        }
        bucket.counts[dst_id] = next;
        Ok(())
    }
    fn consume_flat_count_local_dict(
        &mut self,
        seg_arena: &Arc<str>,
        seg_offsets: &[u32],
        codes: FlatCodes<'_>,
        batch_rows: usize,
        selected: &[usize],
        contiguous_all: bool,
    ) -> Result<()> {
        let seg_dict_len = seg_offsets.len().saturating_sub(1);
        let mut scratch_counts = std::mem::take(&mut self.flat_dict_counts_buf);
        scratch_counts.clear();
        scratch_counts.resize(seg_dict_len, 0);
        match (codes, contiguous_all) {
            (FlatCodes::U8(c), true) => {
                for &code in &c[..batch_rows] {
                    scratch_counts[code as usize] += 1;
                }
            }
            (FlatCodes::U16(c), true) => {
                for &code in &c[..batch_rows] {
                    scratch_counts[code as usize] += 1;
                }
            }
            (FlatCodes::U8(c), false) => {
                for &row in selected {
                    scratch_counts[c[row] as usize] += 1;
                }
            }
            (FlatCodes::U16(c), false) => {
                for &row in selected {
                    scratch_counts[c[row] as usize] += 1;
                }
            }
        }
        let table = self
            .flat_dict
            .get_or_insert_with(|| FlatDictAggTable::new_empty(false, &self.aggregates));
        let prev_dict_len = table.dict_len();
        let base_cost = table.base_group_cost();
        let _ = table.ensure_str_index();
        let mut str_index = table.str_index.take().expect("str_index initialized");
        let (s0, s1) = (str_index.s0, str_index.s1);
        let mut bucket = table
            .buckets
            .remove(&0)
            .unwrap_or_else(|| FlatDictBucket::new(prev_dict_len, 0, &[]));
        let res = (|| -> Result<()> {
            for (local_code, &add) in scratch_counts[..seg_dict_len].iter().enumerate() {
                if add == 0 {
                    continue;
                }
                let s = &seg_arena
                    [seg_offsets[local_code] as usize..seg_offsets[local_code + 1] as usize];
                Self::intern_and_count_one_str(
                    table,
                    &mut str_index,
                    &mut bucket,
                    s0,
                    s1,
                    base_cost,
                    &mut self.charged_bytes,
                    self.budget,
                    s,
                    add,
                )?;
            }
            let cur_len = table.dict_len();
            if cur_len > prev_dict_len {
                table.is_sorted_dict = false;
            }
            if bucket.cap < cur_len {
                bucket.resize_cap(cur_len, 0, &[]);
            }
            bucket.total_rows = bucket
                .total_rows
                .checked_add(selected.len() as u64)
                .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
            Ok(())
        })();
        table.str_index = Some(str_index);
        table.buckets.insert(0, bucket);
        self.flat_dict_counts_buf = scratch_counts;
        res
    }
    fn consume_flat_count_plain_text(
        &mut self,
        plain: PlainTextView<'_>,
        batch_rows: usize,
        selected: &[usize],
        contiguous_all: bool,
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        let table = self
            .flat_dict
            .get_or_insert_with(|| FlatDictAggTable::new_empty(false, &self.aggregates));
        let prev_dict_len = table.dict_len();
        let base_cost = table.base_group_cost();
        let _ = table.ensure_str_index();
        let mut str_index = table.str_index.take().expect("str_index initialized");
        let (s0, s1) = (str_index.s0, str_index.s1);
        let mut bucket = table
            .buckets
            .remove(&0)
            .unwrap_or_else(|| FlatDictBucket::new(prev_dict_len, 0, &[]));
        let rows_n = if contiguous_all {
            batch_rows
        } else {
            selected.len()
        };
        let res = (|| -> Result<()> {
            if contiguous_all {
                for row in 0..batch_rows {
                    if (row & 0xfff) == 0
                        && let Some(t) = token
                    {
                        t.check()?;
                    }
                    let s = plain.row_str(row);
                    Self::intern_and_count_one_str(
                        table,
                        &mut str_index,
                        &mut bucket,
                        s0,
                        s1,
                        base_cost,
                        &mut self.charged_bytes,
                        self.budget,
                        s,
                        1,
                    )?;
                }
            } else {
                for (i, &row) in selected.iter().enumerate() {
                    if (i & 0xfff) == 0
                        && let Some(t) = token
                    {
                        t.check()?;
                    }
                    let s = plain.row_str(row);
                    Self::intern_and_count_one_str(
                        table,
                        &mut str_index,
                        &mut bucket,
                        s0,
                        s1,
                        base_cost,
                        &mut self.charged_bytes,
                        self.budget,
                        s,
                        1,
                    )?;
                }
            }
            let cur_len = table.dict_len();
            if cur_len > prev_dict_len {
                table.is_sorted_dict = false;
            }
            if bucket.cap < cur_len {
                bucket.resize_cap(cur_len, 0, &[]);
            }
            bucket.total_rows = bucket
                .total_rows
                .checked_add(rows_n as u64)
                .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
            Ok(())
        })();
        table.str_index = Some(str_index);
        table.buckets.insert(0, bucket);
        res
    }
    fn try_consume_flat_dict_2key(
        &mut self,
        batch: &ColumnBatch,
        v0: &ColumnVector,
        v1: &ColumnVector,
        selected: &[usize],
        contiguous_all: bool,
        token: Option<&CancellationToken>,
    ) -> Result<bool> {
        let Some((seg_arena, seg_offsets)) = v1.dict_arena() else {
            return Ok(false);
        };
        let seg_dict_len = seg_offsets.len().saturating_sub(1);
        if seg_dict_len == 0 || seg_dict_len > 4096 {
            return Ok(false);
        }
        let codes = match v1.text_dictionary_view() {
            Some(TextDictionaryView::ArenaU8 { codes, .. }) => FlatCodes::U8(codes),
            Some(TextDictionaryView::ArenaU16 { codes, .. }) => FlatCodes::U16(codes),
            _ => return Ok(false),
        };
        let s0 = v0.integer_slice()?;
        let bounds = v0.integer_bounds()?;
        if let Some((low, high)) = bounds
            && low == high
        {
            if let Some(token) = token {
                token.check()?;
            }
            let seg_sorted = v1.dict_is_sorted();
            let codes_sorted = v1.dict_codes_sorted();
            let table = self.flat_dict.get_or_insert_with(|| {
                FlatDictAggTable::new(
                    true,
                    Arc::clone(seg_arena),
                    seg_offsets.to_vec(),
                    seg_sorted,
                    &self.aggregates,
                )
            });
            let mut code_map = std::mem::take(&mut self.flat_dict_code_map);
            let mut scratch_counts = std::mem::take(&mut self.flat_dict_counts_buf);
            let identity = table.prepare_dict_mapping(seg_arena, seg_offsets, &mut code_map);
            let res = table.consume_bucket(
                low,
                batch,
                &self.aggregates,
                codes,
                codes_sorted,
                identity,
                &code_map,
                selected,
                contiguous_all,
                &mut self.charged_bytes,
                self.budget,
                &mut scratch_counts,
            );
            self.flat_dict_code_map = code_map;
            self.flat_dict_counts_buf = scratch_counts;
            res?;
            return Ok(true);
        }

        let mut buckets = std::mem::take(&mut self.int_run_buckets);
        for (_, rows) in &mut buckets {
            rows.clear();
        }
        let mut last_idx = usize::MAX;
        let mut too_many = false;
        for &row in selected {
            let k = integer_slice_value(s0, row);
            if last_idx < buckets.len() && buckets[last_idx].0 == k {
                buckets[last_idx].1.push(row);
            } else if let Some(idx) = buckets
                .iter()
                .position(|(bk, rows)| !rows.is_empty() && *bk == k)
            {
                last_idx = idx;
                buckets[idx].1.push(row);
            } else if let Some(slot) = buckets.iter().position(|(_, rows)| rows.is_empty()) {
                buckets[slot].0 = k;
                buckets[slot].1.push(row);
                last_idx = slot;
            } else if buckets.len() < 8 {
                buckets.push((k, vec![row]));
                last_idx = buckets.len() - 1;
            } else {
                too_many = true;
                break;
            }
        }
        if too_many {
            self.int_run_buckets = buckets;
            return Ok(false);
        }
        if let Some(token) = token {
            token.check()?;
        }
        let seg_sorted = v1.dict_is_sorted();
        let table = self.flat_dict.get_or_insert_with(|| {
            FlatDictAggTable::new(
                true,
                Arc::clone(seg_arena),
                seg_offsets.to_vec(),
                seg_sorted,
                &self.aggregates,
            )
        });
        let mut code_map = std::mem::take(&mut self.flat_dict_code_map);
        let mut scratch_counts = std::mem::take(&mut self.flat_dict_counts_buf);
        let identity = table.prepare_dict_mapping(seg_arena, seg_offsets, &mut code_map);
        let res: Result<()> = (|| {
            for (k0, rows) in &buckets {
                if !rows.is_empty() {
                    table.consume_bucket(
                        *k0,
                        batch,
                        &self.aggregates,
                        codes,
                        false,
                        identity,
                        &code_map,
                        rows,
                        false,
                        &mut self.charged_bytes,
                        self.budget,
                        &mut scratch_counts,
                    )?;
                }
            }
            Ok(())
        })();
        self.int_run_buckets = buckets;
        self.flat_dict_code_map = code_map;
        self.flat_dict_counts_buf = scratch_counts;
        res?;
        Ok(true)
    }
    #[allow(clippy::too_many_arguments)]
    fn try_consume_int_text_dict(
        &mut self,
        batch: &ColumnBatch,
        v0: &ColumnVector,
        dict: DictSource<'_>,
        selected: &[usize],
        contiguous_all: bool,
        token: Option<&CancellationToken>,
    ) -> Result<bool> {
        let s0 = v0.integer_slice()?;
        let bounds = v0.integer_bounds()?;
        if let Some((low, high)) = bounds
            && low == high
        {
            if self.int_text_groups.is_none() {
                self.int_text_groups = Some(HashMap::with_hasher(SeededIntBuildHasher::default()));
            }
            self.consume_dict_flat(
                batch,
                v0,
                dict,
                true,
                selected,
                contiguous_all,
                token,
                Some(low),
            )?;
            return Ok(true);
        }
        let mut buckets = std::mem::take(&mut self.int_run_buckets);
        for (_, rows) in &mut buckets {
            rows.clear();
        }
        let mut last_idx = usize::MAX;
        let mut too_many = false;
        for &row in selected {
            let k = integer_slice_value(s0, row);
            if last_idx < buckets.len() && buckets[last_idx].0 == k {
                buckets[last_idx].1.push(row);
            } else if let Some(idx) = buckets
                .iter()
                .position(|(bk, rows)| !rows.is_empty() && *bk == k)
            {
                last_idx = idx;
                buckets[idx].1.push(row);
            } else if let Some(slot) = buckets.iter().position(|(_, rows)| rows.is_empty()) {
                buckets[slot].0 = k;
                buckets[slot].1.push(row);
                last_idx = slot;
            } else if buckets.len() < 8 {
                buckets.push((k, vec![row]));
                last_idx = buckets.len() - 1;
            } else {
                too_many = true;
                break;
            }
        }
        if too_many {
            self.int_run_buckets = buckets;
            return Ok(false);
        }
        if self.int_text_groups.is_none() {
            self.int_text_groups = Some(HashMap::with_hasher(SeededIntBuildHasher::default()));
        }
        let res: Result<()> = (|| {
            for (k0, rows) in &buckets {
                if !rows.is_empty() {
                    self.consume_dict_flat(batch, v0, dict, true, rows, false, token, Some(*k0))?;
                }
            }
            Ok(())
        })();
        self.int_run_buckets = buckets;
        res?;
        Ok(true)
    }
    #[allow(clippy::too_many_arguments)]
    fn consume_dict_flat(
        &mut self,
        batch: &ColumnBatch,
        dict_vector: &ColumnVector,
        dict: DictSource<'_>,
        dict_nonnull: bool,
        selected: &[usize],
        contiguous_all: bool,
        token: Option<&CancellationToken>,
        int_prefix_key: Option<i64>,
    ) -> Result<()> {
        let dict_len = dict.dict_len();
        let slots = dict_len + 1;
        let naggs = self.aggregates.len();

        let mut counts = std::mem::take(&mut self.dict_counts_buf);
        counts.clear();
        counts.resize(slots, 0);
        let mut agg_vals = std::mem::take(&mut self.flat_agg_i128_buf);
        agg_vals.clear();
        agg_vals.resize(naggs * slots, 0);
        let mut ext_vals = std::mem::take(&mut self.flat_agg_i64_buf);
        ext_vals.clear();
        ext_vals.resize(naggs * slots, 0);
        let mut scratch_u64 = std::mem::take(&mut self.flat_u64_buf);
        let mut scratch_i128 = std::mem::take(&mut self.flat_i128_buf);
        let mut scratch_ext = std::mem::take(&mut self.flat_ext_buf);

        let res: Result<()> = (|| {
            if dict_nonnull {
                match (dict, contiguous_all) {
                    (DictSource::View(TextDictionaryView::ArenaU8 { codes, .. }), true) => {
                        for &c in &codes[..batch.row_count()] {
                            counts[c as usize] += 1;
                        }
                    }
                    (DictSource::View(TextDictionaryView::ArenaU8 { codes, .. }), false) => {
                        for &r in selected {
                            counts[codes[r] as usize] += 1;
                        }
                    }
                    (DictSource::View(TextDictionaryView::ArenaU16 { codes, .. }), true)
                    | (DictSource::View(TextDictionaryView::ArcsU16 { codes, .. }), true) => {
                        for &c in &codes[..batch.row_count()] {
                            counts[c as usize] += 1;
                        }
                    }
                    (DictSource::View(TextDictionaryView::ArenaU16 { codes, .. }), false)
                    | (DictSource::View(TextDictionaryView::ArcsU16 { codes, .. }), false) => {
                        for &r in selected {
                            counts[codes[r] as usize] += 1;
                        }
                    }
                    (DictSource::ArcsU32 { codes, .. }, true) => {
                        for &c in &codes[..batch.row_count()] {
                            counts[c as usize] += 1;
                        }
                    }
                    (DictSource::ArcsU32 { codes, .. }, false) => {
                        for &r in selected {
                            counts[codes[r] as usize] += 1;
                        }
                    }
                }
            } else {
                for &r in selected {
                    let code = if dict_vector.is_null(r)? {
                        dict_len
                    } else {
                        dict.code_at(r)
                    };
                    counts[code] += 1;
                }
            }

            for (a_idx, spec) in self.aggregates.iter().enumerate() {
                match spec {
                    Aggregate::CountStar | Aggregate::Count { .. } => {}
                    Aggregate::Average { column } => {
                        let vector = &batch.columns()[*column];
                        let slice = vector.integer_slice()?;
                        let dst = &mut agg_vals[a_idx * slots..(a_idx + 1) * slots];
                        accumulate_dict_sums(
                            dict,
                            dict_vector,
                            dict_len,
                            dict_nonnull,
                            slice,
                            selected,
                            contiguous_all,
                            &counts,
                            dst,
                            &mut scratch_u64,
                            &mut scratch_i128,
                        )?;
                    }
                    Aggregate::Min { column } | Aggregate::Max { column } => {
                        let is_min = matches!(spec, Aggregate::Min { .. });
                        let vector = &batch.columns()[*column];
                        let slice = vector.integer_slice()?;
                        let dst = &mut ext_vals[a_idx * slots..(a_idx + 1) * slots];
                        accumulate_dict_extrema(
                            dict,
                            dict_vector,
                            dict_len,
                            dict_nonnull,
                            slice,
                            selected,
                            contiguous_all,
                            is_min,
                            dst,
                            &mut scratch_ext,
                        )?;
                    }
                    Aggregate::CountDistinct { .. } | Aggregate::SumInteger { .. } => {
                        unreachable!("checked flat eligible")
                    }
                }
            }

            let mut checked = 0usize;
            for (code, &cnt) in counts[..slots].iter().enumerate() {
                if cnt == 0 {
                    continue;
                }
                if checked & 0xff == 0
                    && let Some(token) = token
                {
                    token.check()?;
                }
                checked += 1;
                let states = if let Some(k0) = int_prefix_key {
                    debug_assert!(code < dict_len);
                    let s = dict.dict_str(code);
                    let root = self.int_text_groups.as_mut().expect("int_text_groups");
                    let inner = root
                        .entry(k0)
                        .or_insert_with(|| HashMap::with_hasher(SeededIntBuildHasher::default()));
                    if let Some(st) = inner.get_mut(s) {
                        st
                    } else {
                        let cost = 128 + self.aggregates.len() * 128 + 64 + (64 + s.len());
                        reserve(&mut self.charged_bytes, self.budget, cost)?;
                        let arc: Arc<str> = Arc::from(s);
                        inner.entry(arc).or_insert_with(|| states(&self.aggregates))
                    }
                } else if code == dict_len {
                    if self.null_text_group.is_none() {
                        let cost = 128 + self.aggregates.len() * 128 + Key::Null.charge();
                        reserve(&mut self.charged_bytes, self.budget, cost)?;
                        self.null_text_group = Some(states(&self.aggregates));
                    }
                    self.null_text_group.as_mut().expect("null text group")
                } else {
                    let s = dict.dict_str(code);
                    let text_groups = self.text_groups.as_mut().expect("text_groups");
                    if let Some(st) = text_groups.get_mut(s) {
                        st
                    } else {
                        let cost = 128 + self.aggregates.len() * 128 + 64 + s.len();
                        reserve(&mut self.charged_bytes, self.budget, cost)?;
                        let arc: Arc<str> = Arc::from(s);
                        text_groups
                            .entry(arc)
                            .or_insert_with(|| states(&self.aggregates))
                    }
                };
                for (a_idx, (spec, st)) in self.aggregates.iter().zip(states.iter_mut()).enumerate()
                {
                    match spec {
                        Aggregate::CountStar | Aggregate::Count { .. } => {
                            let State::Count(c) = st else {
                                unreachable!("count state");
                            };
                            *c = c
                                .checked_add(cnt)
                                .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
                        }
                        Aggregate::Average { .. } => {
                            let State::Average(avg) = st else {
                                unreachable!("avg state");
                            };
                            let sum = agg_vals[a_idx * slots + code];
                            avg.consume_i64_agg(sum, cnt)?;
                        }
                        Aggregate::Min { .. } | Aggregate::Max { .. } => {
                            let is_min = matches!(spec, Aggregate::Min { .. });
                            let cand = ext_vals[a_idx * slots + code];
                            if matches!(st, State::Extremum(None)) {
                                *st = if is_min {
                                    State::MinInt(None)
                                } else {
                                    State::MaxInt(None)
                                };
                            }
                            let slot = match st {
                                State::MinInt(slot) if is_min => slot,
                                State::MaxInt(slot) if !is_min => slot,
                                _ => unreachable!("int extremum state"),
                            };
                            match slot {
                                None => {
                                    reserve(
                                        &mut self.charged_bytes,
                                        self.budget,
                                        Key::Integer(0).charge(),
                                    )?;
                                    *slot = Some(cand);
                                }
                                Some(existing) => {
                                    *existing = if is_min {
                                        (*existing).min(cand)
                                    } else {
                                        (*existing).max(cand)
                                    };
                                }
                            }
                        }
                        Aggregate::CountDistinct { .. } | Aggregate::SumInteger { .. } => {
                            unreachable!("checked flat eligible")
                        }
                    }
                }
            }
            Ok(())
        })();

        self.dict_counts_buf = counts;
        self.flat_agg_i128_buf = agg_vals;
        self.flat_agg_i64_buf = ext_vals;
        self.flat_u64_buf = scratch_u64;
        self.flat_i128_buf = scratch_i128;
        self.flat_ext_buf = scratch_ext;
        res
    }
    fn ensure_null_text_group(&mut self) -> Result<&mut Vec<State>> {
        if self.null_text_group.is_none() {
            let cost = 128 + self.aggregates.len() * 128 + Key::Null.charge();
            reserve(&mut self.charged_bytes, self.budget, cost)?;
            self.null_text_group = Some(states(&self.aggregates));
        }
        Ok(self.null_text_group.as_mut().expect("null text group"))
    }
    fn ensure_null_int_group(&mut self) -> Result<&mut Vec<State>> {
        if self.null_int_group.is_none() {
            let cost = 128 + self.aggregates.len() * 128 + Key::Null.charge();
            reserve(&mut self.charged_bytes, self.budget, cost)?;
            self.null_int_group = Some(states(&self.aggregates));
        }
        Ok(self.null_int_group.as_mut().expect("null int group"))
    }
    fn consume_null_int_count(
        &mut self,
        amount: i64,
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        if let Some(token) = token {
            token.check()?;
        }
        let states = self.ensure_null_int_group()?;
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
    fn consume_int_count(
        &mut self,
        key: i64,
        amount: i64,
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        if let Some(token) = token {
            token.check()?;
        }
        if self.int_groups.is_none() {
            self.int_groups = Some(HashMap::with_hasher(SeededIntBuildHasher::default()));
        }
        let int_groups = self.int_groups.as_mut().expect("int_groups");
        let states = match int_groups.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let cost = 128 + self.aggregates.len() * 128 + Key::Integer(key).charge();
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
    fn consume_null_int_group(
        &mut self,
        batch: &ColumnBatch,
        rows: &[usize],
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        if let Some(token) = token {
            token.check()?;
        }
        let _ = self.ensure_null_int_group()?;
        let mut st = self.null_int_group.take().expect("initialized null int");
        let res = apply_group_states(
            &self.aggregates,
            &mut st,
            batch,
            rows,
            false,
            &mut self.charged_bytes,
            self.budget,
        );
        self.null_int_group = Some(st);
        res
    }
    fn consume_int_group_ex(
        &mut self,
        key: i64,
        batch: &ColumnBatch,
        rows: &[usize],
        contiguous_all: bool,
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        if let Some(token) = token {
            token.check()?;
        }
        if self.int_groups.is_none() {
            self.int_groups = Some(HashMap::with_hasher(SeededIntBuildHasher::default()));
        }
        let int_groups = self.int_groups.as_mut().expect("int_groups");
        let states = match int_groups.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let cost = 128 + self.aggregates.len() * 128 + Key::Integer(key).charge();
                reserve(&mut self.charged_bytes, self.budget, cost)?;
                entry.insert(states(&self.aggregates))
            }
        };
        apply_group_states(
            &self.aggregates,
            states,
            batch,
            rows,
            contiguous_all,
            &mut self.charged_bytes,
            self.budget,
        )
    }
    pub fn merge(&mut self, mut other: Self) -> Result<()> {
        if self.failed || other.failed {
            self.failed = true;
            return Err(Error::Invalid(
                "cannot merge failed aggregation operator".into(),
            ));
        }
        let result = (|| -> Result<()> {
            if self.keys != other.keys || self.aggregates.len() != other.aggregates.len() {
                return Err(Error::Invalid("aggregation merge plan mismatch".into()));
            }
            if let (Some(a), Some(b)) = (&self.schema, &other.schema)
                && a != b
            {
                return Err(Error::Invalid("aggregation batch schema changed".into()));
            }
            if self.schema.is_none() {
                self.schema = other.schema.take();
            }

            let fast_flat_dict = self.groups.is_empty()
                && self.int_groups.is_none()
                && self.null_int_group.is_none()
                && self.text_groups.is_none()
                && self.null_text_group.is_none()
                && self.text_count_groups.is_none()
                && self.null_text_count.is_none()
                && self.int_text_groups.is_none()
                && other.groups.is_empty()
                && other.int_groups.is_none()
                && other.null_int_group.is_none()
                && other.text_groups.is_none()
                && other.null_text_group.is_none()
                && other.text_count_groups.is_none()
                && other.null_text_count.is_none()
                && other.int_text_groups.is_none()
                && (self.flat_dict.is_some() || other.flat_dict.is_some());
            if fast_flat_dict {
                match (self.flat_dict.as_mut(), other.flat_dict.take()) {
                    (_, None) => return Ok(()),
                    (None, Some(src)) => {
                        reserve(&mut self.charged_bytes, self.budget, other.charged_bytes)?;
                        self.flat_dict = Some(src);
                        return Ok(());
                    }
                    (Some(dst), Some(src)) => {
                        let mut code_map = std::mem::take(&mut self.flat_dict_code_map);
                        let r = dst.merge_from(
                            src,
                            &mut self.charged_bytes,
                            self.budget,
                            &mut code_map,
                        );
                        self.flat_dict_code_map = code_map;
                        return r;
                    }
                }
            }

            let fast_text_count = self.groups.is_empty()
                && self.int_groups.is_none()
                && self.null_int_group.is_none()
                && self.text_groups.is_none()
                && self.null_text_group.is_none()
                && self.int_text_groups.is_none()
                && self.flat_dict.is_none()
                && other.groups.is_empty()
                && other.int_groups.is_none()
                && other.null_int_group.is_none()
                && other.text_groups.is_none()
                && other.null_text_group.is_none()
                && other.int_text_groups.is_none()
                && other.flat_dict.is_none()
                && (other.text_count_groups.is_some() || other.null_text_count.is_some());
            if fast_text_count {
                let agg_cost = 128 + self.aggregates.len() * 128;
                if let Some(cnt) = other.null_text_count.take() {
                    if let Some(cur) = self.null_text_count.as_mut() {
                        *cur = cur
                            .checked_add(cnt)
                            .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
                    } else {
                        reserve(
                            &mut self.charged_bytes,
                            self.budget,
                            agg_cost + Key::Null.charge(),
                        )?;
                        self.null_text_count = Some(cnt);
                    }
                }
                if let Some(map) = other.text_count_groups.take() {
                    let dst_map = self.text_count_groups.get_or_insert_with(|| {
                        HashMap::with_capacity_and_hasher(
                            map.len(),
                            SeededIntBuildHasher::default(),
                        )
                    });
                    for (k, cnt) in map {
                        if let Some(cur) = dst_map.get_mut(k.as_ref()) {
                            *cur = cur
                                .checked_add(cnt)
                                .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
                        } else {
                            reserve(
                                &mut self.charged_bytes,
                                self.budget,
                                agg_cost + 64 + k.len(),
                            )?;
                            dst_map.insert(k, cnt);
                        }
                    }
                }
                return Ok(());
            }

            let fast_int = self.groups.is_empty()
                && self.text_groups.is_none()
                && self.null_text_group.is_none()
                && self.text_count_groups.is_none()
                && self.null_text_count.is_none()
                && self.int_text_groups.is_none()
                && self.flat_dict.is_none()
                && other.groups.is_empty()
                && other.text_groups.is_none()
                && other.null_text_group.is_none()
                && other.text_count_groups.is_none()
                && other.null_text_count.is_none()
                && other.int_text_groups.is_none()
                && other.flat_dict.is_none()
                && (other.int_groups.is_some() || other.null_int_group.is_some());
            if fast_int {
                let aggs = &self.aggregates;
                if let Some(src_null) = other.null_int_group.take() {
                    if let Some(mut dst_null) = self.null_int_group.take() {
                        let r = merge_state_vecs(
                            aggs,
                            &mut dst_null,
                            src_null,
                            &mut self.charged_bytes,
                            self.budget,
                        );
                        self.null_int_group = Some(dst_null);
                        r?;
                    } else {
                        let cost = 128
                            + aggs.len() * 128
                            + Key::Null.charge()
                            + src_null.iter().map(State::charge).sum::<usize>();
                        reserve(&mut self.charged_bytes, self.budget, cost)?;
                        self.null_int_group = Some(src_null);
                    }
                }
                if let Some(src_map) = other.int_groups.take() {
                    let dst_map = self.int_groups.get_or_insert_with(|| {
                        HashMap::with_capacity_and_hasher(
                            src_map.len(),
                            SeededIntBuildHasher::default(),
                        )
                    });
                    for (k, st) in src_map {
                        match dst_map.entry(k) {
                            Entry::Occupied(mut e) => {
                                merge_state_vecs(
                                    aggs,
                                    e.get_mut(),
                                    st,
                                    &mut self.charged_bytes,
                                    self.budget,
                                )?;
                            }
                            Entry::Vacant(e) => {
                                let cost = 128
                                    + aggs.len() * 128
                                    + Key::Integer(k).charge()
                                    + st.iter().map(State::charge).sum::<usize>();
                                reserve(&mut self.charged_bytes, self.budget, cost)?;
                                e.insert(st);
                            }
                        }
                    }
                }
                return Ok(());
            }

            let fast_text = self.groups.is_empty()
                && self.int_groups.is_none()
                && self.null_int_group.is_none()
                && self.text_count_groups.is_none()
                && self.null_text_count.is_none()
                && self.int_text_groups.is_none()
                && self.flat_dict.is_none()
                && other.groups.is_empty()
                && other.int_groups.is_none()
                && other.null_int_group.is_none()
                && other.text_count_groups.is_none()
                && other.null_text_count.is_none()
                && other.int_text_groups.is_none()
                && other.flat_dict.is_none()
                && (other.text_groups.is_some() || other.null_text_group.is_some());
            if fast_text {
                let aggs = &self.aggregates;
                if let Some(src_null) = other.null_text_group.take() {
                    if let Some(mut dst_null) = self.null_text_group.take() {
                        let r = merge_state_vecs(
                            aggs,
                            &mut dst_null,
                            src_null,
                            &mut self.charged_bytes,
                            self.budget,
                        );
                        self.null_text_group = Some(dst_null);
                        r?;
                    } else {
                        let cost = 128
                            + aggs.len() * 128
                            + Key::Null.charge()
                            + src_null.iter().map(State::charge).sum::<usize>();
                        reserve(&mut self.charged_bytes, self.budget, cost)?;
                        self.null_text_group = Some(src_null);
                    }
                }
                if let Some(src_map) = other.text_groups.take() {
                    let dst_map = self.text_groups.get_or_insert_with(|| {
                        HashMap::with_capacity_and_hasher(
                            src_map.len(),
                            SeededIntBuildHasher::default(),
                        )
                    });
                    for (k, st) in src_map {
                        match dst_map.entry(k) {
                            Entry::Occupied(mut e) => {
                                merge_state_vecs(
                                    aggs,
                                    e.get_mut(),
                                    st,
                                    &mut self.charged_bytes,
                                    self.budget,
                                )?;
                            }
                            Entry::Vacant(e) => {
                                let cost = 128
                                    + aggs.len() * 128
                                    + (64 + e.key().len())
                                    + st.iter().map(State::charge).sum::<usize>();
                                reserve(&mut self.charged_bytes, self.budget, cost)?;
                                e.insert(st);
                            }
                        }
                    }
                }
                return Ok(());
            }

            let fast_int_text = self.groups.is_empty()
                && self.int_groups.is_none()
                && self.null_int_group.is_none()
                && self.text_groups.is_none()
                && self.null_text_group.is_none()
                && self.text_count_groups.is_none()
                && self.null_text_count.is_none()
                && self.flat_dict.is_none()
                && other.groups.is_empty()
                && other.int_groups.is_none()
                && other.null_int_group.is_none()
                && other.text_groups.is_none()
                && other.null_text_group.is_none()
                && other.text_count_groups.is_none()
                && other.null_text_count.is_none()
                && other.flat_dict.is_none()
                && other.int_text_groups.is_some();
            if fast_int_text {
                let aggs = &self.aggregates;
                let src_root = other.int_text_groups.take().expect("int_text_groups");
                let dst_root = self
                    .int_text_groups
                    .get_or_insert_with(|| HashMap::with_hasher(SeededIntBuildHasher::default()));
                for (k0, src_inner) in src_root {
                    let dst_inner = dst_root.entry(k0).or_insert_with(|| {
                        HashMap::with_capacity_and_hasher(
                            src_inner.len(),
                            SeededIntBuildHasher::default(),
                        )
                    });
                    for (k1, st) in src_inner {
                        match dst_inner.entry(k1) {
                            Entry::Occupied(mut e) => {
                                merge_state_vecs(
                                    aggs,
                                    e.get_mut(),
                                    st,
                                    &mut self.charged_bytes,
                                    self.budget,
                                )?;
                            }
                            Entry::Vacant(e) => {
                                let cost = 128
                                    + aggs.len() * 128
                                    + Key::Integer(k0).charge()
                                    + (64 + e.key().len())
                                    + st.iter().map(State::charge).sum::<usize>();
                                reserve(&mut self.charged_bytes, self.budget, cost)?;
                                e.insert(st);
                            }
                        }
                    }
                }
                return Ok(());
            }

            self.drain_specialized_groups_to_generic();
            other.drain_specialized_groups_to_generic();
            let aggs = &self.aggregates;
            for (k, st) in other.groups.drain() {
                match self.groups.entry(k) {
                    Entry::Occupied(mut e) => {
                        merge_state_vecs(
                            aggs,
                            e.get_mut(),
                            st,
                            &mut self.charged_bytes,
                            self.budget,
                        )?;
                    }
                    Entry::Vacant(e) => {
                        let cost = 128
                            + aggs.len() * 128
                            + e.key().charge()
                            + st.iter().map(State::charge).sum::<usize>();
                        reserve(&mut self.charged_bytes, self.budget, cost)?;
                        e.insert(st);
                    }
                }
            }
            Ok(())
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }
}

fn merge_state_vecs(
    aggregates: &[Aggregate],
    dst: &mut [State],
    src: Vec<State>,
    charged: &mut usize,
    budget: usize,
) -> Result<()> {
    for (spec, (d_slot, s)) in aggregates.iter().zip(dst.iter_mut().zip(src)) {
        match (d_slot, s) {
            (State::Count(a), State::Count(b)) => {
                *a = a
                    .checked_add(b)
                    .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
            }
            (State::Sum { value: a, seen: sa }, State::Sum { value: b, seen: sb }) => {
                if sb {
                    if *sa {
                        *a = a
                            .checked_add(b)
                            .ok_or_else(|| Error::Invalid("SUM INTEGER overflow".into()))?;
                    } else {
                        *a = b;
                        *sa = true;
                    }
                }
            }
            (State::MinInt(a), State::MinInt(b)) => {
                if let Some(bv) = b {
                    match a {
                        None => {
                            reserve(charged, budget, Key::Integer(0).charge())?;
                            *a = Some(bv);
                        }
                        Some(av) => *av = (*av).min(bv),
                    }
                }
            }
            (State::MaxInt(a), State::MaxInt(b)) => {
                if let Some(bv) = b {
                    match a {
                        None => {
                            reserve(charged, budget, Key::Integer(0).charge())?;
                            *a = Some(bv);
                        }
                        Some(av) => *av = (*av).max(bv),
                    }
                }
            }
            (d_ref @ State::Extremum(None), State::MinInt(b)) => {
                *d_ref = State::MinInt(None);
                if let Some(bv) = b {
                    reserve(charged, budget, Key::Integer(0).charge())?;
                    *d_ref = State::MinInt(Some(bv));
                }
            }
            (d_ref @ State::Extremum(None), State::MaxInt(b)) => {
                *d_ref = State::MaxInt(None);
                if let Some(bv) = b {
                    reserve(charged, budget, Key::Integer(0).charge())?;
                    *d_ref = State::MaxInt(Some(bv));
                }
            }
            (State::MinInt(_) | State::MaxInt(_), State::Extremum(None)) => {}
            (State::Extremum(a), State::Extremum(b)) => {
                let is_min = matches!(spec, Aggregate::Min { .. });
                if let Some(cand) = b {
                    let replace = match a.as_ref() {
                        None => true,
                        Some(existing) => {
                            if is_min {
                                cand < *existing
                            } else {
                                cand > *existing
                            }
                        }
                    };
                    if replace {
                        let old_charge = a.as_ref().map_or(0, Key::charge);
                        let new_charge = cand.charge();
                        if new_charge > old_charge {
                            reserve(charged, budget, new_charge - old_charge)?;
                        } else {
                            *charged -= old_charge - new_charge;
                        }
                        *a = Some(cand);
                    }
                }
            }
            (State::Average(a), State::Average(b)) => {
                a.merge(&b)?;
            }
            (State::DistinctInteger(a), State::DistinctInteger(b)) => {
                b.for_each_value(|v| a.insert_charged(v, charged, budget))?;
            }
            (d_ref @ State::Distinct(_), State::DistinctInteger(b)) => {
                let mut int_set = Box::<IntegerSet>::default();
                if let State::Distinct(existing) = d_ref {
                    for k in existing.drain() {
                        match k {
                            Key::Integer(v) => {
                                // Already accounted for in `charged`.
                                let mut dummy = 0usize;
                                int_set.insert_charged(v, &mut dummy, usize::MAX)?;
                            }
                            _ => {
                                return Err(Error::Invalid("distinct state merge mismatch".into()));
                            }
                        }
                    }
                }
                b.for_each_value(|v| int_set.insert_charged(v, charged, budget))?;
                *d_ref = State::DistinctInteger(int_set);
            }
            (State::DistinctInteger(a), State::Distinct(b)) => {
                for k in b {
                    match k {
                        Key::Integer(v) => {
                            a.insert_charged(v, charged, budget)?;
                        }
                        _ => return Err(Error::Invalid("distinct state merge mismatch".into())),
                    }
                }
            }
            (State::Distinct(a), State::Distinct(b)) => {
                for k in b {
                    if !a.contains(&k) {
                        reserve(charged, budget, k.charge())?;
                        a.insert(k);
                    }
                }
            }
            _ => {
                return Err(Error::Invalid("aggregation state merge mismatch".into()));
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn accumulate_dict_sums(
    dict: DictSource<'_>,
    dict_vector: &ColumnVector,
    dict_len: usize,
    dict_nonnull: bool,
    slice: IntegerSlice<'_>,
    selected: &[usize],
    contiguous_all: bool,
    counts: &[i64],
    dst: &mut [i128],
    scratch_u64: &mut Vec<u64>,
    scratch_i128: &mut Vec<i128>,
) -> Result<()> {
    let slots = dict_len + 1;
    match slice {
        IntegerSlice::U8 { base, offsets } => {
            scratch_u64.clear();
            scratch_u64.resize(slots, 0);
            match (dict, dict_nonnull, contiguous_all) {
                (DictSource::View(TextDictionaryView::ArenaU8 { codes, .. }), true, true) => {
                    for (&c, &o) in codes[..selected.len()]
                        .iter()
                        .zip(offsets[..selected.len()].iter())
                    {
                        scratch_u64[c as usize] += u64::from(o);
                    }
                }
                (DictSource::View(TextDictionaryView::ArenaU16 { codes, .. }), true, true)
                | (DictSource::View(TextDictionaryView::ArcsU16 { codes, .. }), true, true) => {
                    for (&c, &o) in codes[..selected.len()]
                        .iter()
                        .zip(offsets[..selected.len()].iter())
                    {
                        scratch_u64[c as usize] += u64::from(o);
                    }
                }
                (DictSource::ArcsU32 { codes, .. }, true, true) => {
                    for (&c, &o) in codes[..selected.len()]
                        .iter()
                        .zip(offsets[..selected.len()].iter())
                    {
                        scratch_u64[c as usize] += u64::from(o);
                    }
                }
                _ => {
                    for &r in selected {
                        let code = if dict_nonnull || !dict_vector.is_null(r)? {
                            dict.code_at(r)
                        } else {
                            dict_len
                        };
                        scratch_u64[code] += u64::from(offsets[r]);
                    }
                }
            }
            for c in 0..slots {
                if counts[c] > 0 {
                    dst[c] = i128::from(base) * i128::from(counts[c]) + i128::from(scratch_u64[c]);
                }
            }
        }
        IntegerSlice::U16 { base, offsets } => {
            scratch_u64.clear();
            scratch_u64.resize(slots, 0);
            match (dict, dict_nonnull, contiguous_all) {
                (DictSource::View(TextDictionaryView::ArenaU8 { codes, .. }), true, true) => {
                    for (&c, &o) in codes[..selected.len()]
                        .iter()
                        .zip(offsets[..selected.len()].iter())
                    {
                        scratch_u64[c as usize] += u64::from(o);
                    }
                }
                (DictSource::View(TextDictionaryView::ArenaU16 { codes, .. }), true, true)
                | (DictSource::View(TextDictionaryView::ArcsU16 { codes, .. }), true, true) => {
                    for (&c, &o) in codes[..selected.len()]
                        .iter()
                        .zip(offsets[..selected.len()].iter())
                    {
                        scratch_u64[c as usize] += u64::from(o);
                    }
                }
                (DictSource::ArcsU32 { codes, .. }, true, true) => {
                    for (&c, &o) in codes[..selected.len()]
                        .iter()
                        .zip(offsets[..selected.len()].iter())
                    {
                        scratch_u64[c as usize] += u64::from(o);
                    }
                }
                _ => {
                    for &r in selected {
                        let code = if dict_nonnull || !dict_vector.is_null(r)? {
                            dict.code_at(r)
                        } else {
                            dict_len
                        };
                        scratch_u64[code] += u64::from(offsets[r]);
                    }
                }
            }
            for c in 0..slots {
                if counts[c] > 0 {
                    dst[c] = i128::from(base) * i128::from(counts[c]) + i128::from(scratch_u64[c]);
                }
            }
        }
        IntegerSlice::U32 { base, offsets } => {
            scratch_u64.clear();
            scratch_u64.resize(slots, 0);
            match (dict, dict_nonnull, contiguous_all) {
                (DictSource::View(TextDictionaryView::ArenaU8 { codes, .. }), true, true) => {
                    for (&c, &o) in codes[..selected.len()]
                        .iter()
                        .zip(offsets[..selected.len()].iter())
                    {
                        scratch_u64[c as usize] += u64::from(o);
                    }
                }
                (DictSource::View(TextDictionaryView::ArenaU16 { codes, .. }), true, true)
                | (DictSource::View(TextDictionaryView::ArcsU16 { codes, .. }), true, true) => {
                    for (&c, &o) in codes[..selected.len()]
                        .iter()
                        .zip(offsets[..selected.len()].iter())
                    {
                        scratch_u64[c as usize] += u64::from(o);
                    }
                }
                (DictSource::ArcsU32 { codes, .. }, true, true) => {
                    for (&c, &o) in codes[..selected.len()]
                        .iter()
                        .zip(offsets[..selected.len()].iter())
                    {
                        scratch_u64[c as usize] += u64::from(o);
                    }
                }
                _ => {
                    for &r in selected {
                        let code = if dict_nonnull || !dict_vector.is_null(r)? {
                            dict.code_at(r)
                        } else {
                            dict_len
                        };
                        scratch_u64[code] += u64::from(offsets[r]);
                    }
                }
            }
            for c in 0..slots {
                if counts[c] > 0 {
                    dst[c] = i128::from(base) * i128::from(counts[c]) + i128::from(scratch_u64[c]);
                }
            }
        }
        IntegerSlice::I64(values) => {
            scratch_i128.clear();
            scratch_i128.resize(slots, 0);
            match (dict, dict_nonnull, contiguous_all) {
                (DictSource::View(TextDictionaryView::ArenaU8 { codes, .. }), true, true) => {
                    for (&c, &v) in codes[..selected.len()]
                        .iter()
                        .zip(values[..selected.len()].iter())
                    {
                        scratch_i128[c as usize] += i128::from(v);
                    }
                }
                (DictSource::View(TextDictionaryView::ArenaU16 { codes, .. }), true, true)
                | (DictSource::View(TextDictionaryView::ArcsU16 { codes, .. }), true, true) => {
                    for (&c, &v) in codes[..selected.len()]
                        .iter()
                        .zip(values[..selected.len()].iter())
                    {
                        scratch_i128[c as usize] += i128::from(v);
                    }
                }
                (DictSource::ArcsU32 { codes, .. }, true, true) => {
                    for (&c, &v) in codes[..selected.len()]
                        .iter()
                        .zip(values[..selected.len()].iter())
                    {
                        scratch_i128[c as usize] += i128::from(v);
                    }
                }
                _ => {
                    for &r in selected {
                        let code = if dict_nonnull || !dict_vector.is_null(r)? {
                            dict.code_at(r)
                        } else {
                            dict_len
                        };
                        scratch_i128[code] += i128::from(values[r]);
                    }
                }
            }
            dst[..slots].copy_from_slice(&scratch_i128[..slots]);
        }
        IntegerSlice::Sequence { start, step, .. } => {
            scratch_i128.clear();
            scratch_i128.resize(slots, 0);
            for &r in selected {
                let code = if dict_nonnull || !dict_vector.is_null(r)? {
                    dict.code_at(r)
                } else {
                    dict_len
                };
                scratch_i128[code] += i128::from(start.wrapping_add((r as i64).wrapping_mul(step)));
            }
            dst[..slots].copy_from_slice(&scratch_i128[..slots]);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn accumulate_dict_extrema(
    dict: DictSource<'_>,
    dict_vector: &ColumnVector,
    dict_len: usize,
    dict_nonnull: bool,
    slice: IntegerSlice<'_>,
    selected: &[usize],
    contiguous_all: bool,
    is_min: bool,
    dst: &mut [i64],
    scratch_ext: &mut Vec<i64>,
) -> Result<()> {
    let slots = dict_len + 1;
    let init = if is_min { i64::MAX } else { i64::MIN };
    scratch_ext.clear();
    scratch_ext.resize(slots, init);
    match slice {
        IntegerSlice::U32 { base, offsets } => match (dict, dict_nonnull, contiguous_all, is_min) {
            (DictSource::View(TextDictionaryView::ArenaU8 { codes, .. }), true, true, false) => {
                for (&c, &o) in codes[..selected.len()]
                    .iter()
                    .zip(offsets[..selected.len()].iter())
                {
                    let v = base + i64::from(o);
                    let slot = &mut scratch_ext[c as usize];
                    if v > *slot {
                        *slot = v;
                    }
                }
            }
            (DictSource::View(TextDictionaryView::ArenaU16 { codes, .. }), true, true, false)
            | (DictSource::View(TextDictionaryView::ArcsU16 { codes, .. }), true, true, false) => {
                for (&c, &o) in codes[..selected.len()]
                    .iter()
                    .zip(offsets[..selected.len()].iter())
                {
                    let v = base + i64::from(o);
                    let slot = &mut scratch_ext[c as usize];
                    if v > *slot {
                        *slot = v;
                    }
                }
            }
            (DictSource::View(TextDictionaryView::ArenaU8 { codes, .. }), true, true, true) => {
                for (&c, &o) in codes[..selected.len()]
                    .iter()
                    .zip(offsets[..selected.len()].iter())
                {
                    let v = base + i64::from(o);
                    let slot = &mut scratch_ext[c as usize];
                    if v < *slot {
                        *slot = v;
                    }
                }
            }
            (DictSource::View(TextDictionaryView::ArenaU16 { codes, .. }), true, true, true)
            | (DictSource::View(TextDictionaryView::ArcsU16 { codes, .. }), true, true, true) => {
                for (&c, &o) in codes[..selected.len()]
                    .iter()
                    .zip(offsets[..selected.len()].iter())
                {
                    let v = base + i64::from(o);
                    let slot = &mut scratch_ext[c as usize];
                    if v < *slot {
                        *slot = v;
                    }
                }
            }
            _ => {
                for &r in selected {
                    let code = if dict_nonnull || !dict_vector.is_null(r)? {
                        dict.code_at(r)
                    } else {
                        dict_len
                    };
                    let v = base + i64::from(offsets[r]);
                    let slot = &mut scratch_ext[code];
                    *slot = if is_min {
                        (*slot).min(v)
                    } else {
                        (*slot).max(v)
                    };
                }
            }
        },
        _ => {
            for &r in selected {
                let code = if dict_nonnull || !dict_vector.is_null(r)? {
                    dict.code_at(r)
                } else {
                    dict_len
                };
                let v = integer_slice_value(slice, r);
                let slot = &mut scratch_ext[code];
                *slot = if is_min {
                    (*slot).min(v)
                } else {
                    (*slot).max(v)
                };
            }
        }
    }
    dst[..slots].copy_from_slice(&scratch_ext[..slots]);
    Ok(())
}

impl HashAggregate {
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
        self.consume_group_ex(key, batch, rows, false, token)
    }
    fn consume_group_ex(
        &mut self,
        key: GroupKey,
        batch: &ColumnBatch,
        rows: &[usize],
        contiguous_all: bool,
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
        apply_group_states(
            &self.aggregates,
            states,
            batch,
            rows,
            contiguous_all,
            &mut self.charged_bytes,
            self.budget,
        )
    }
    pub fn finish_flat_dict_columnar(
        &mut self,
        order: &[(usize, bool)],
        output: &[usize],
    ) -> Result<Option<ColumnBatch>> {
        if self.failed {
            return Err(Error::Invalid(
                "cannot return partial results after aggregation failure".into(),
            ));
        }
        if !self.groups.is_empty()
            || self.int_groups.is_some()
            || self.null_int_group.is_some()
            || self.text_groups.is_some()
            || self.null_text_group.is_some()
            || self.text_count_groups.is_some()
            || self.null_text_count.is_some()
            || self.int_text_groups.is_some()
        {
            return Ok(None);
        }
        let Some(table) = self.flat_dict.take() else {
            return Ok(None);
        };
        match table.finish_columnar(&self.aggregates, order, output) {
            Ok(Some(batch)) => Ok(Some(batch)),
            Ok(None) => {
                self.flat_dict = Some(table);
                Ok(None)
            }
            Err(err) => {
                self.failed = true;
                Err(err)
            }
        }
    }
    pub fn is_flat_count_1key_only(&self) -> bool {
        !self.failed
            && self.keys.len() == 1
            && self.aggregates.len() == 1
            && matches!(self.aggregates[0], Aggregate::CountStar)
            && self.groups.is_empty()
            && self.int_groups.is_none()
            && self.null_int_group.is_none()
            && self.text_groups.is_none()
            && self.null_text_group.is_none()
            && self.text_count_groups.is_none()
            && self.null_text_count.is_none()
            && self.int_text_groups.is_none()
            && self.flat_dict.as_ref().is_none_or(|t| {
                !t.is_two_key && t.avg_indices.is_empty() && t.ext_indices.is_empty()
            })
    }
    pub fn flat_count_active_groups(&self) -> usize {
        self.flat_dict
            .as_ref()
            .and_then(|t| t.buckets.get(&0))
            .map_or(0, |b| b.active_count)
    }
    pub fn prepare_flat_count_shards(&mut self, num_shards: usize) {
        if !self.is_flat_count_1key_only() || num_shards == 0 || !num_shards.is_power_of_two() {
            return;
        }
        let Some(table) = self.flat_dict.as_mut() else {
            return;
        };
        let active_count = table.buckets.get(&0).map_or(0, |b| b.active_count);
        if active_count == 0 {
            return;
        }
        let (s0, s1) = process_hash_seeds();
        table.ensure_hashes(s0, s1);
        let dict_len = table.dict_len();
        let Some(bucket) = table.buckets.get(&0) else {
            return;
        };
        let mask = num_shards - 1;
        let est_per_shard = (active_count / num_shards).saturating_add(4);
        let mut shards: Vec<Vec<u32>> = (0..num_shards)
            .map(|_| Vec::with_capacity(est_per_shard))
            .collect();
        for (id, (&cnt, &h)) in bucket.counts[..dict_len]
            .iter()
            .zip(&table.hashes[..dict_len])
            .enumerate()
        {
            if cnt > 0 {
                let shard = ((h >> 56) as usize) & mask;
                shards[shard].push(id as u32);
            }
        }
        table.shard_ids = shards;
    }
    pub fn finish_top_k_1key_count(
        &mut self,
        target: usize,
        raw_order: &[(u8, bool)],
        token: Option<&CancellationToken>,
    ) -> Result<Option<Vec<Vec<Value>>>> {
        if !self.is_flat_count_1key_only() || raw_order.is_empty() {
            return Ok(None);
        }
        if let Some(t) = token {
            t.check()?;
        }
        let Some(table) = self.flat_dict.take() else {
            return Ok(Some(Vec::new()));
        };
        let Some(bucket) = table.buckets.get(&0) else {
            return Ok(Some(Vec::new()));
        };
        let dict_len = table.dict_len();
        let rows = extract_top_k_1key_count(
            table.arena.as_str(),
            &table.offsets,
            &bucket.counts[..dict_len],
            target,
            raw_order,
            token,
        )?;
        Ok(Some(rows))
    }
    pub fn reduce_flat_count_shard(
        locals: &[Self],
        shard_idx: usize,
        budget: usize,
        topk: Option<(usize, &[(u8, bool)])>,
        token: Option<&CancellationToken>,
    ) -> Result<(usize, Vec<Vec<Value>>)> {
        if let Some(t) = token {
            t.check()?;
        }
        let mut total_hint = 0usize;
        for local in locals {
            if let Some(table) = &local.flat_dict
                && let Some(ids) = table.shard_ids.get(shard_idx)
            {
                total_hint += ids.len();
            }
        }
        if total_hint == 0 {
            return Ok((0, Vec::new()));
        }
        let unique_hint = total_hint.clamp(16, 65_536);
        let (s0, s1) = process_hash_seeds();
        let mut index = ArenaStrIndex::with_capacity(unique_hint, s0, s1);
        let mut arena = DictArena::Owned(String::with_capacity(unique_hint.saturating_mul(16)));
        let mut offsets = Vec::with_capacity(unique_hint + 1);
        offsets.push(0);
        let mut hashes = Vec::with_capacity(unique_hint);
        let mut counts: Vec<u64> = Vec::with_capacity(unique_hint);
        let mut charged_bytes = 0usize;
        const BASE_COST: usize = 128 + 128 + 64;

        let mut checked = 0usize;
        for local in locals {
            let Some(table) = &local.flat_dict else {
                continue;
            };
            let Some(bucket) = table.buckets.get(&0) else {
                continue;
            };
            let Some(ids) = table.shard_ids.get(shard_idx) else {
                continue;
            };
            let src_arena = table.arena.as_str();
            for &raw_id in ids {
                if (checked & 0xff) == 0
                    && let Some(t) = token
                {
                    t.check()?;
                }
                checked += 1;
                let id = raw_id as usize;
                let add = bucket.counts[id];
                if add == 0 {
                    continue;
                }
                let s = &src_arena[table.offsets[id] as usize..table.offsets[id + 1] as usize];
                let h = table.hashes[id];
                let (dst_u32, is_new) =
                    index.lookup_or_insert(&mut arena, &mut offsets, &mut hashes, s, h);
                let dst_id = dst_u32 as usize;
                if is_new {
                    reserve(&mut charged_bytes, budget, BASE_COST + s.len())?;
                    if dst_id >= counts.len() {
                        counts.resize(dst_id + 1, 0);
                    }
                }
                let next = counts[dst_id]
                    .checked_add(add)
                    .filter(|&v| v <= i64::MAX as u64)
                    .ok_or_else(|| Error::Invalid("COUNT overflow".into()))?;
                counts[dst_id] = next;
            }
        }

        let rows = if let Some((target, raw_order)) = topk {
            extract_top_k_1key_count(arena.as_str(), &offsets, &counts, target, raw_order, token)?
        } else {
            let arena_str = arena.as_str();
            let n = offsets.len().saturating_sub(1);
            let mut rows = Vec::with_capacity(n);
            for (id, &cnt) in counts[..n].iter().enumerate() {
                if (id & 0xff) == 0
                    && let Some(t) = token
                {
                    t.check()?;
                }
                if cnt > 0 {
                    let s = &arena_str[offsets[id] as usize..offsets[id + 1] as usize];
                    rows.push(vec![Value::Text(s.to_owned()), Value::Integer(cnt as i64)]);
                }
            }
            rows
        };
        Ok((charged_bytes, rows))
    }
    pub fn finish(self) -> Result<Vec<Vec<Value>>> {
        self.finish_inner(None, true)
    }
    pub fn finish_with_cancellation(self, token: &CancellationToken) -> Result<Vec<Vec<Value>>> {
        self.finish_inner(Some(token), true)
    }
    pub fn finish_unsorted(self) -> Result<Vec<Vec<Value>>> {
        self.finish_inner(None, false)
    }
    pub fn finish_unsorted_with_cancellation(
        self,
        token: &CancellationToken,
    ) -> Result<Vec<Vec<Value>>> {
        self.finish_inner(Some(token), false)
    }
    fn finish_inner(
        mut self,
        token: Option<&CancellationToken>,
        sorted: bool,
    ) -> Result<Vec<Vec<Value>>> {
        if let Some(token) = token {
            token.check()?;
        }
        if self.failed {
            return Err(Error::Invalid(
                "cannot return partial results after aggregation failure".into(),
            ));
        }
        if self.groups.is_empty()
            && self.int_groups.is_none()
            && self.null_int_group.is_none()
            && self.text_groups.is_none()
            && self.null_text_group.is_none()
            && self.text_count_groups.is_none()
            && self.null_text_count.is_none()
            && self.int_text_groups.is_none()
            && let Some(flat_dict) = self.flat_dict.take()
        {
            return flat_dict.finish_rows(&self.aggregates, sorted, token);
        }
        if self.groups.is_empty()
            && self.int_groups.is_none()
            && self.null_int_group.is_none()
            && self.text_groups.is_none()
            && self.null_text_group.is_none()
            && self.int_text_groups.is_none()
            && self.flat_dict.is_none()
            && (self.text_count_groups.is_some() || self.null_text_count.is_some())
        {
            let map = self.text_count_groups.take().unwrap_or_default();
            let mut items: Vec<(Option<Arc<str>>, i64)> =
                Vec::with_capacity(map.len() + usize::from(self.null_text_count.is_some()));
            if let Some(cnt) = self.null_text_count.take() {
                items.push((None, cnt));
            }
            for (k, cnt) in map {
                items.push((Some(k), cnt));
            }
            if sorted {
                if let Some(token) = token {
                    sort_with_cancellation(&mut items, |(a, _), (b, _)| a.cmp(b), token)?;
                } else {
                    items.sort_by(|(a, _), (b, _)| a.cmp(b));
                }
            }
            return Ok(items
                .into_iter()
                .map(|(k, cnt)| {
                    vec![
                        k.map_or(Value::Null, |s| Value::Text(s.to_string())),
                        Value::Integer(cnt),
                    ]
                })
                .collect());
        }
        if self.groups.is_empty()
            && self.text_groups.is_none()
            && self.null_text_group.is_none()
            && self.text_count_groups.is_none()
            && self.null_text_count.is_none()
            && self.int_text_groups.is_none()
            && self.flat_dict.is_none()
            && (self.int_groups.is_some() || self.null_int_group.is_some())
        {
            let map = self.int_groups.take().unwrap_or_default();
            let mut items: Vec<(Option<i64>, Vec<State>)> =
                Vec::with_capacity(map.len() + usize::from(self.null_int_group.is_some()));
            if let Some(st) = self.null_int_group.take() {
                items.push((None, st));
            }
            for (k, st) in map {
                items.push((Some(k), st));
            }
            if sorted {
                if let Some(token) = token {
                    sort_with_cancellation(&mut items, |(a, _), (b, _)| a.cmp(b), token)?;
                } else {
                    items.sort_by_key(|(k, _)| *k);
                }
            }
            return items
                .into_iter()
                .map(|(k, st)| {
                    if let Some(token) = token {
                        token.check()?;
                    }
                    let mut row = Vec::with_capacity(1 + st.len());
                    row.push(k.map_or(Value::Null, Value::Integer));
                    push_state_values(st, &mut row)?;
                    Ok(row)
                })
                .collect();
        }
        if self.groups.is_empty()
            && self.int_groups.is_none()
            && self.null_int_group.is_none()
            && self.text_groups.is_none()
            && self.null_text_group.is_none()
            && self.text_count_groups.is_none()
            && self.null_text_count.is_none()
            && self.flat_dict.is_none()
            && let Some(root) = self.int_text_groups.take()
        {
            type IntTextGroupItem = ((i64, Arc<str>), Vec<State>);
            let total: usize = root.values().map(HashMap::len).sum();
            let mut items: Vec<IntTextGroupItem> = Vec::with_capacity(total);
            for (k0, inner) in root {
                for (k1, st) in inner {
                    items.push(((k0, k1), st));
                }
            }
            if sorted {
                if let Some(token) = token {
                    sort_with_cancellation(&mut items, |(a, _), (b, _)| a.cmp(b), token)?;
                } else {
                    items.sort_by(|(a, _), (b, _)| a.cmp(b));
                }
            }
            return items
                .into_iter()
                .map(|((k0, k1), st)| {
                    if let Some(token) = token {
                        token.check()?;
                    }
                    let mut row = Vec::with_capacity(2 + st.len());
                    row.push(Value::Integer(k0));
                    row.push(Value::Text(k1.to_string()));
                    push_state_values(st, &mut row)?;
                    Ok(row)
                })
                .collect();
        }
        self.drain_specialized_groups_to_generic();
        let mut groups = Vec::with_capacity(self.groups.len());
        for group in self.groups {
            if let Some(token) = token {
                token.check()?;
            }
            groups.push(group);
        }
        if sorted {
            if let Some(token) = token {
                sort_with_cancellation(&mut groups, |(a, _), (b, _)| a.cmp(b), token)?;
            } else {
                groups.sort_by(|(a, _), (b, _)| a.cmp(b));
            }
        }
        groups
            .into_iter()
            .map(|(keys, states)| {
                if let Some(token) = token {
                    token.check()?;
                }
                let mut row = keys.values();
                push_state_values(states, &mut row)?;
                Ok(row)
            })
            .collect()
    }
}

fn push_state_values(states: Vec<State>, row: &mut Vec<Value>) -> Result<()> {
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
            State::MinInt(value) | State::MaxInt(value) => {
                value.map_or(Value::Null, Value::Integer)
            }
            State::Extremum(value) => value.map_or(Value::Null, |value| value.value()),
            State::Average(value) => value.value(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod statistics_tests {
    use super::*;
    #[test]
    fn extrema_charge_retained_values_and_poison_after_budget_failure() {
        let mut min = HashAggregate::new(vec![], vec![Aggregate::Min { column: 0 }], 4096).unwrap();
        min.consume(
            &ColumnBatch::from_rows(&[DataType::Text], &[vec![Value::Text("z".repeat(1000))]])
                .unwrap(),
            None,
        )
        .unwrap();
        let charged = min.charged_bytes();
        min.consume(
            &ColumnBatch::from_rows(&[DataType::Text], &[vec![Value::Text("a".into())]]).unwrap(),
            None,
        )
        .unwrap();
        assert_eq!(charged - min.charged_bytes(), 999);
        assert_eq!(min.finish().unwrap(), vec![vec![Value::Text("a".into())]]);
        let mut max = HashAggregate::new(vec![], vec![Aggregate::Max { column: 0 }], 512).unwrap();
        assert!(
            max.consume(
                &ColumnBatch::from_rows(&[DataType::Text], &[vec![Value::Text("z".repeat(1000))]])
                    .unwrap(),
                None
            )
            .is_err()
        );
        assert!(max.finish().is_err());
    }
    #[test]
    fn average_compensates_cancellation_and_rejects_nonfinite_accumulation() {
        let mut average = RunningAverage::default();
        for x in [1e16, 1.0, -1e16] {
            average.consume(&Value::Float(x)).unwrap();
        }
        assert_eq!(average.value(), Value::Float(1.0 / 3.0));
        assert!(average.consume(&Value::Float(f64::NAN)).is_err());
        let mut overflow = RunningAverage::default();
        overflow.consume(&Value::Float(f64::MAX)).unwrap();
        assert!(overflow.consume(&Value::Float(f64::MAX)).is_err());
        assert_eq!(RunningAverage::default().value(), Value::Null);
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
                    assert!(p.bits.len() <= PROGRESSION_MAX_INDEX / 64);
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

#[cfg(test)]
mod packed_executor_tests {
    use super::*;
    #[test]
    fn analytics_packed_integers_and_u16_dictionary_match_reference_execution() {
        let rows = (0..1024i64)
            .map(|i| {
                let visitor = 10_000_000_000i64
                    + (((i / 2).wrapping_mul(0x9e37_79b9) ^ (i * 17)) & 0x7fff_ffff);
                vec![
                    Value::Integer(i % 5), // col 0: PackedU8 nonnull (site)
                    if i % 13 == 0 {
                        Value::Null
                    } else {
                        Value::Integer(-2 + (i % 7)) // col 1: PackedU8 nullable (day)
                    },
                    Value::Integer(1000 + (i * 131) % 50000), // col 2: PackedU16 (duration)
                    Value::Integer(visitor),                  // col 3: wide I64 sparse
                    Value::Text(format!("/item/{}", i % 19)), // col 4: Dictionary nonnull
                    if i % 9 == 0 {
                        Value::Null
                    } else {
                        Value::Text(format!("ref-{}", i % 4)) // col 5: Dictionary nullable
                    },
                ]
            })
            .collect::<Vec<_>>();
        let types = [
            DataType::Integer,
            DataType::Integer,
            DataType::Integer,
            DataType::Integer,
            DataType::Text,
            DataType::Text,
        ];
        let encoded = ColumnBatch::from_rows(&types, &rows)
            .unwrap()
            .encode()
            .unwrap();
        let reference = ColumnBatch::decode(&encoded).unwrap();
        let analytics = reference
            .clone()
            .cache_compacted_analytics()
            .unwrap()
            .clone();

        let preds = [
            None,
            Some(Predicate::Compare {
                column: 0,
                op: Compare::Eq,
                value: Value::Integer(2),
            }),
            Some(Predicate::And(
                Box::new(Predicate::Compare {
                    column: 0,
                    op: Compare::Eq,
                    value: Value::Integer(1),
                }),
                Box::new(Predicate::And(
                    Box::new(Predicate::Compare {
                        column: 3,
                        op: Compare::GtEq,
                        value: Value::Integer(10_500_000_000),
                    }),
                    Box::new(Predicate::Compare {
                        column: 2,
                        op: Compare::Lt,
                        value: Value::Integer(40_000),
                    }),
                )),
            )),
            Some(Predicate::And(
                Box::new(Predicate::Compare {
                    column: 0,
                    op: Compare::NotEq,
                    value: Value::Integer(0),
                }),
                Box::new(Predicate::Compare {
                    column: 1,
                    op: Compare::GtEq,
                    value: Value::Integer(0),
                }),
            )),
        ];
        let deleted = vec![0x55u8; 1024usize.div_ceil(8)];

        for pred in &preds {
            assert_eq!(
                filter_excluding(&analytics, pred.as_ref(), None).unwrap(),
                filter_excluding(&reference, pred.as_ref(), None).unwrap()
            );
            assert_eq!(
                filter_excluding(&analytics, pred.as_ref(), Some(&deleted)).unwrap(),
                filter_excluding(&reference, pred.as_ref(), Some(&deleted)).unwrap()
            );
        }

        let agg_configs = vec![
            (
                vec![],
                vec![
                    Aggregate::CountStar,
                    Aggregate::CountDistinct { column: 3 },
                    Aggregate::SumInteger { column: 2 },
                    Aggregate::Count { column: 1 },
                ],
            ),
            (
                vec![1],
                vec![
                    Aggregate::CountStar,
                    Aggregate::CountDistinct { column: 3 },
                    Aggregate::SumInteger { column: 2 },
                ],
            ),
            (vec![4], vec![Aggregate::CountStar]),
            (
                vec![5],
                vec![
                    Aggregate::CountStar,
                    Aggregate::CountDistinct { column: 3 },
                    Aggregate::Count { column: 2 },
                ],
            ),
        ];

        for (keys, specs) in agg_configs {
            for pred in &preds {
                let mut ref_op =
                    HashAggregate::new(keys.clone(), specs.clone(), 8 * 1024 * 1024).unwrap();
                let mut opt_op =
                    HashAggregate::new(keys.clone(), specs.clone(), 8 * 1024 * 1024).unwrap();
                let mut pre_op =
                    HashAggregate::new(keys.clone(), specs.clone(), 8 * 1024 * 1024).unwrap();
                ref_op
                    .consume_excluding(&reference, pred.as_ref(), Some(&deleted), None)
                    .unwrap();
                opt_op
                    .consume_excluding(&analytics, pred.as_ref(), Some(&deleted), None)
                    .unwrap();
                let sel = filter_excluding(&analytics, pred.as_ref(), Some(&deleted)).unwrap();
                pre_op.consume_selected(&analytics, &sel, None).unwrap();
                let expected = ref_op.finish().unwrap();
                assert_eq!(opt_op.finish().unwrap(), expected);
                assert_eq!(pre_op.finish().unwrap(), expected);
            }
        }
        let mut oob_op =
            HashAggregate::new(vec![], vec![Aggregate::CountStar], 8 * 1024 * 1024).unwrap();
        assert!(oob_op.consume_selected(&analytics, &[1024], None).is_err());
    }

    #[test]
    fn seeded_int_build_hasher_distinguishes_strings_and_accumulates_chunks() {
        let bh = SeededIntBuildHasher::default();
        let samples = [
            "",
            "a",
            "b",
            "ab",
            "ba",
            "US",
            "GB",
            "DE",
            "JP",
            "/docs/getting-started",
            "/docs/getting-started/",
            "/docs/getting-starte",
        ];
        let mut hashes = HashSet::new();
        for s in samples {
            assert!(hashes.insert(bh.hash_one(s)), "hash collision on {s:?}");
        }
        let mut split = bh.build_hasher();
        split.write(b"abc");
        split.write(b"def");
        assert_ne!(split.finish(), bh.hash_one("def"));
    }

    #[test]
    fn progression_stage2_recovery_handles_out_of_order_holes_below_base_and_outliers() {
        let base = 10_000_000_000i64;
        let step = 104_729i64;
        // Out-of-order stream using coprime multiplier so Stage 1 sees misses
        // early and Stage 2 recovers a single aligned ProgressionSet at 512 items.
        let mut ordered = (0..750i64)
            .filter(|i| i % 4 != 3)
            .map(|i| base + i * step)
            .collect::<Vec<_>>();
        let n = ordered.len();
        let mut set = IntegerSet::default();
        let mut expected = HashSet::new();
        let mut charged = 0usize;
        let mut shuffled = Vec::with_capacity(n);
        let mut idx = 0usize;
        for _ in 0..n {
            idx = (idx + 37) % n;
            let mut probes = 0usize;
            while !expected.insert(ordered[idx]) {
                idx = (idx + 1) % n;
                probes += 1;
                assert!(probes < n);
            }
            shuffled.push(ordered[idx]);
        }
        // Put the minimum element inside the first 512 samples (after Stage 1
        // already disabled) so every post-recovery value lies >= base.
        shuffled.swap(250, n - 1);
        for v in shuffled {
            set.insert_charged(v, &mut charged, usize::MAX).unwrap();
        }
        assert!(set.recovery_attempted);
        assert!(set.progression.is_some());
        assert!(set.other.is_empty());
        assert_eq!(set.len(), expected.len());
        assert_eq!(charged, expected.len() * 64);

        // Edge cases after recovery: < base, unaligned outlier, out-of-range aligned, and duplicates.
        let edge_values = [
            base - step,
            base + 1,
            base + (PROGRESSION_MAX_INDEX as i64) * step,
            ordered[0],
            base + 3 * step, // fills a hole in-range
        ];
        ordered.clear();
        for v in edge_values {
            expected.insert(v);
            set.insert_charged(v, &mut charged, usize::MAX).unwrap();
            assert_eq!(set.len(), expected.len());
            assert_eq!(charged, expected.len() * 64);
        }

        // Pseudo-random wide values exceed the max span check and stay on HashMap cleanly.
        let mut rand_set = IntegerSet::default();
        let mut rand_expected = HashSet::new();
        let mut rand_charged = 0usize;
        let mut seed = 0x517c_c1b7_2722_0a95u64;
        for _ in 0..700 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let v = seed as i64;
            rand_expected.insert(v);
            rand_set
                .insert_charged(v, &mut rand_charged, usize::MAX)
                .unwrap();
        }
        assert!(rand_set.recovery_attempted);
        assert!(rand_set.progression.is_none());
        assert_eq!(rand_set.len(), rand_expected.len());
        assert_eq!(rand_charged, rand_expected.len() * 64);
    }

    #[test]
    fn mixed_text_dictionary_views_and_plain_batches_match_scalar_execution() {
        let types = [DataType::Text, DataType::Integer];
        // Batch 1: ArenaU8 dictionary after encode -> decode_projected_analytics
        let rows1: Vec<Vec<Value>> = (0..180i64)
            .map(|i| {
                vec![
                    if i % 17 == 0 {
                        Value::Null
                    } else {
                        Value::Text(format!("g-{}", i % 9))
                    },
                    if i % 11 == 0 {
                        Value::Null
                    } else {
                        Value::Integer(100 + (i % 23))
                    },
                ]
            })
            .collect();
        let plain1 = ColumnBatch::from_rows(&types, &rows1).unwrap();
        let enc1 = plain1.encode().unwrap();
        let analytics1 = ColumnBatch::decode_projected_analytics(&enc1, &[true, true]).unwrap();

        // Batch 2: > 256 distinct keys -> u16 dictionary view + UTF-8
        let rows2: Vec<Vec<Value>> = (0..400i64)
            .map(|i| {
                vec![
                    if i % 29 == 0 {
                        Value::Null
                    } else if i % 5 == 0 {
                        Value::Text(format!("g-{}", i % 9))
                    } else {
                        Value::Text(format!("café-{:03}", i % 270))
                    },
                    Value::Integer(200 - (i % 19)),
                ]
            })
            .collect();
        let plain2 = ColumnBatch::from_rows(&types, &rows2).unwrap();
        let enc2 = plain2.encode().unwrap();
        let analytics2 = ColumnBatch::decode_projected_analytics(&enc2, &[true, true]).unwrap();

        // Batch 3: Unencoded plain batch (no dictionary), triggers drain_text_groups_to_generic
        let rows3: Vec<Vec<Value>> = (0..90i64)
            .map(|i| {
                vec![
                    if i % 10 == 0 {
                        Value::Null
                    } else if i % 3 == 0 {
                        Value::Text(format!("g-{}", i % 9))
                    } else {
                        Value::Text(format!("plain-{i}"))
                    },
                    Value::Integer(i * 7),
                ]
            })
            .collect();
        let plain3 = ColumnBatch::from_rows(&types, &rows3).unwrap();

        for specs in [
            vec![Aggregate::CountStar],
            vec![
                Aggregate::CountStar,
                Aggregate::Count { column: 1 },
                Aggregate::CountDistinct { column: 1 },
                Aggregate::SumInteger { column: 1 },
                Aggregate::Min { column: 1 },
                Aggregate::Max { column: 1 },
                Aggregate::Average { column: 1 },
            ],
        ] {
            let mut expected = HashAggregate::new(vec![0], specs.clone(), 8 * 1024 * 1024).unwrap();
            expected.consume(&plain1, None).unwrap();
            expected.consume(&plain2, None).unwrap();
            expected.consume(&plain3, None).unwrap();
            expected.consume(&plain1, None).unwrap();

            let mut actual = HashAggregate::new(vec![0], specs, 8 * 1024 * 1024).unwrap();
            actual.consume(&analytics1, None).unwrap();
            actual.consume(&analytics2, None).unwrap();
            actual.consume(&plain3, None).unwrap();
            actual.consume(&analytics1, None).unwrap();

            assert_eq!(actual.charged_bytes(), expected.charged_bytes());
            assert_eq!(actual.finish().unwrap(), expected.finish().unwrap());
        }

        let mut tight = HashAggregate::new(vec![0], vec![Aggregate::CountStar], 256).unwrap();
        assert!(tight.consume(&analytics2, None).is_err());
        assert!(tight.finish().is_err());
    }

    #[test]
    fn step_div_and_u32_distinct_match_exact_semantics() {
        for step in [1u64, 2, 3, 6, 7, 1000, 1 << 62, 1 << 63, u64::MAX / 3] {
            let div = StepDiv::new(step);
            for q in [0u64, 1, 2, 17, 4095, PROGRESSION_MAX_INDEX as u64 - 1] {
                if let Some(delta) = step.checked_mul(q) {
                    let expected = (q < PROGRESSION_MAX_INDEX as u64).then_some(q as usize);
                    assert_eq!(div.div_exact(delta), expected, "step={step} q={q}");
                }
            }
            if step > 1 {
                assert_eq!(div.div_exact(1), None, "step={step}");
                assert_eq!(div.div_exact(step - 1), None, "step={step}");
                assert_eq!(div.div_exact(step + 1), None, "step={step}");
            }
            if let Some(too_big) = step.checked_mul(PROGRESSION_MAX_INDEX as u64) {
                assert_eq!(div.div_exact(too_big), None, "step={step}");
            }
        }

        // Batch distinct count through ProgressionSet + StepDiv fast path & small-range fallback.
        let base = 1_000_000_000i64;
        let rows: Vec<Vec<Value>> = (0..500i64)
            .map(|i| {
                let v = if i == 250 {
                    42
                } else {
                    base + ((i * 7) % 100) * 1000
                };
                vec![Value::Integer(v)]
            })
            .collect();
        let plain = ColumnBatch::from_rows(&[DataType::Integer], &rows).unwrap();
        let mut agg = HashAggregate::new(
            vec![],
            vec![Aggregate::CountDistinct { column: 0 }],
            1 << 20,
        )
        .unwrap();
        agg.consume(&plain, None).unwrap();
        assert_eq!(agg.finish().unwrap(), vec![vec![Value::Integer(101)]]);
    }

    #[test]
    fn vectorized_int_dict_two_key_and_merge_match_scalar_reference() {
        // 1) Wide-stride single integer GROUP BY (minute_bucket style) + MIN/MAX/AVG.
        let base_t = 1_451_606_400_000_000i64;
        let rows_wide: Vec<Vec<Value>> = (0..1200i64)
            .map(|i| {
                let bucket = base_t + (i / 17) * 60_000_000;
                vec![
                    Value::Integer(bucket),
                    Value::Integer((i * 13) % 101),
                    Value::Integer(-50 + (i % 97)),
                ]
            })
            .collect();
        let wide_plain = ColumnBatch::from_rows(&[DataType::Integer; 3], &rows_wide).unwrap();
        let wide_analytics = ColumnBatch::decode_projected_analytics(
            &wide_plain.encode().unwrap(),
            &[true, true, true],
        )
        .unwrap();
        let wide_specs = vec![
            Aggregate::CountStar,
            Aggregate::Min { column: 1 },
            Aggregate::Max { column: 1 },
            Aggregate::Average { column: 2 },
        ];
        let mut scalar_wide =
            HashAggregate::new(vec![0], wide_specs.clone(), 8 * 1024 * 1024).unwrap();
        let mut fast_wide =
            HashAggregate::new(vec![0], wide_specs.clone(), 8 * 1024 * 1024).unwrap();
        let mut merged_wide_a =
            HashAggregate::new(vec![0], wide_specs.clone(), 8 * 1024 * 1024).unwrap();
        let mut merged_wide_b = HashAggregate::new(vec![0], wide_specs, 8 * 1024 * 1024).unwrap();
        for row in &rows_wide {
            let b =
                ColumnBatch::from_rows(&[DataType::Integer; 3], std::slice::from_ref(row)).unwrap();
            scalar_wide.consume(&b, None).unwrap();
        }
        fast_wide.consume(&wide_analytics, None).unwrap();
        fast_wide.consume(&wide_analytics, None).unwrap();
        assert_eq!(
            fast_wide.top_int_key_threshold(5, true),
            Some(base_t + (1199 / 17 - 4) * 60_000_000)
        );
        assert_eq!(
            fast_wide.top_int_key_threshold(5, false),
            Some(base_t + 4 * 60_000_000)
        );
        merged_wide_a.consume(&wide_analytics, None).unwrap();
        merged_wide_b.consume(&wide_analytics, None).unwrap();
        merged_wide_a.merge(merged_wide_b).unwrap();
        assert_eq!(fast_wide.finish().unwrap(), merged_wide_a.finish().unwrap());
        assert_eq!(scalar_wide.charged_bytes(), {
            let mut single = HashAggregate::new(
                vec![0],
                vec![
                    Aggregate::CountStar,
                    Aggregate::Min { column: 1 },
                    Aggregate::Max { column: 1 },
                    Aggregate::Average { column: 2 },
                ],
                8 * 1024 * 1024,
            )
            .unwrap();
            single.consume(&wide_analytics, None).unwrap();
            single.charged_bytes()
        });

        // 2) Two-key (Integer, TextDictionary) GROUP BY AVG/MAX/MIN across boundary & merge.
        let types_dbl = [
            DataType::Integer,
            DataType::Text,
            DataType::Integer,
            DataType::Integer,
        ];
        let rows_dbl: Vec<Vec<Value>> = (0..600i64)
            .map(|i| {
                vec![
                    Value::Integer(base_t + (i / 200) * 3_600_000_000),
                    Value::Text(format!("host_{}", i % 40)),
                    Value::Integer(i % 100),
                    Value::Integer(1_000_000 + (i * 37) % 10_000),
                ]
            })
            .collect();
        let dbl_p1 = ColumnBatch::from_rows(&types_dbl, &rows_dbl[..200]).unwrap();
        let dbl_p2 = ColumnBatch::from_rows(&types_dbl, &rows_dbl[200..]).unwrap();
        let dbl_a1 =
            ColumnBatch::decode_projected_analytics(&dbl_p1.encode().unwrap(), &[]).unwrap();
        let dbl_a2 =
            ColumnBatch::decode_projected_analytics(&dbl_p2.encode().unwrap(), &[]).unwrap();

        let dbl_specs = vec![
            Aggregate::CountStar,
            Aggregate::Average { column: 2 },
            Aggregate::Max { column: 3 },
            Aggregate::Min { column: 2 },
        ];
        let mut dbl_ref =
            HashAggregate::new(vec![0, 1], dbl_specs.clone(), 8 * 1024 * 1024).unwrap();
        dbl_ref.consume(&dbl_p1, None).unwrap();
        dbl_ref.consume(&dbl_p2, None).unwrap();

        let mut dbl_fast =
            HashAggregate::new(vec![0, 1], dbl_specs.clone(), 8 * 1024 * 1024).unwrap();
        dbl_fast.consume(&dbl_a1, None).unwrap();
        dbl_fast.consume(&dbl_a2, None).unwrap();

        let mut dbl_m1 =
            HashAggregate::new(vec![0, 1], dbl_specs.clone(), 8 * 1024 * 1024).unwrap();
        let mut dbl_m2 =
            HashAggregate::new(vec![0, 1], dbl_specs.clone(), 8 * 1024 * 1024).unwrap();
        dbl_m1.consume(&dbl_a1, None).unwrap();
        dbl_m2.consume(&dbl_a2, None).unwrap();
        dbl_m1.merge(dbl_m2).unwrap();

        assert_eq!(dbl_fast.charged_bytes(), dbl_ref.charged_bytes());
        assert_eq!(dbl_m1.charged_bytes(), dbl_ref.charged_bytes());
        let expected_dbl = dbl_ref.finish().unwrap();
        assert_eq!(dbl_fast.finish().unwrap(), expected_dbl);
        assert_eq!(dbl_m1.finish().unwrap(), expected_dbl);

        // 3) Flat TextDictionary MAX (lastpoint Step 1 shape) & merge.
        let lp_specs = vec![Aggregate::Max { column: 3 }];
        let mut lp_ref = HashAggregate::new(vec![1], lp_specs.clone(), 8 * 1024 * 1024).unwrap();
        lp_ref.consume(&dbl_p1, None).unwrap();
        lp_ref.consume(&dbl_p2, None).unwrap();
        let mut lp_fast = HashAggregate::new(vec![1], lp_specs.clone(), 8 * 1024 * 1024).unwrap();
        lp_fast.consume(&dbl_a1, None).unwrap();
        lp_fast.consume(&dbl_a2, None).unwrap();
        let mut lp_m1 = HashAggregate::new(vec![1], lp_specs.clone(), 8 * 1024 * 1024).unwrap();
        let mut lp_m2 = HashAggregate::new(vec![1], lp_specs, 8 * 1024 * 1024).unwrap();
        lp_m1.consume(&dbl_a1, None).unwrap();
        lp_m2.consume(&dbl_a2, None).unwrap();
        lp_m1.merge(lp_m2).unwrap();
        assert_eq!(lp_fast.charged_bytes(), lp_ref.charged_bytes());
        assert_eq!(lp_m1.charged_bytes(), lp_ref.charged_bytes());
        let expected_lp = lp_ref.finish().unwrap();
        assert_eq!(lp_fast.finish().unwrap(), expected_lp);
        assert_eq!(lp_m1.finish().unwrap(), expected_lp);
    }

    #[test]
    fn opt14_flat_dict_agg_heterogeneous_overflow_and_columnar_orders() {
        fn build_arena_text_vec(strs: &[&str], codes: Vec<u8>, codes_sorted: bool) -> ColumnVector {
            let mut arena = String::new();
            let mut offsets = vec![0u32];
            for s in strs {
                arena.push_str(s);
                offsets.push(arena.len() as u32);
            }
            ColumnVector::from_arena_dict_u8(Arc::from(arena), offsets, codes, true, codes_sorted)
                .unwrap()
        }

        // Heterogeneous dictionaries + sorted codes + AVG i64->i128 overflow + columnar ASC/DESC output
        let types = [
            DataType::Integer,
            DataType::Text,
            DataType::Integer,
            DataType::Integer,
        ];
        let b1_dict = ["b_00", "b_02", "b_04", "b_06"];
        let b2_dict = ["a_00", "a_01", "a_02", "a_03", "a_04"];
        let b1_rows: Vec<Vec<Value>> = (0..120i64)
            .map(|i| {
                vec![
                    Value::Integer(100 + (i / 60) * 10),
                    Value::Text(b1_dict[(i % 4) as usize].to_owned()),
                    Value::Integer(i64::MAX / 4 + i),
                    Value::Integer(500 + i),
                ]
            })
            .collect();
        let b2_rows: Vec<Vec<Value>> = (0..120i64)
            .map(|i| {
                vec![
                    Value::Integer(100 + (i / 40) * 10),
                    Value::Text(b2_dict[(i % 5) as usize].to_owned()),
                    Value::Integer(i64::MAX / 4 + i * 2),
                    Value::Integer(1000 + i * 3),
                ]
            })
            .collect();
        let p1 = ColumnBatch::from_rows(&types, &b1_rows).unwrap();
        let p2 = ColumnBatch::from_rows(&types, &b2_rows).unwrap();
        let a1 = ColumnBatch::from_vectors(
            vec![
                ColumnVector::from_integers((0..120i64).map(|i| 100 + (i / 60) * 10).collect()),
                build_arena_text_vec(
                    &b1_dict,
                    (0..120usize).map(|i| (i % 4) as u8).collect(),
                    false,
                ),
                ColumnVector::from_integers((0..120i64).map(|i| i64::MAX / 4 + i).collect()),
                ColumnVector::from_integers((0..120i64).map(|i| 500 + i).collect()),
            ],
            120,
        )
        .unwrap();
        let a2 = ColumnBatch::from_vectors(
            vec![
                ColumnVector::from_integers((0..120i64).map(|i| 100 + (i / 40) * 10).collect()),
                build_arena_text_vec(
                    &b2_dict,
                    (0..120usize).map(|i| (i % 5) as u8).collect(),
                    false,
                ),
                ColumnVector::from_integers((0..120i64).map(|i| i64::MAX / 4 + i * 2).collect()),
                ColumnVector::from_integers((0..120i64).map(|i| 1000 + i * 3).collect()),
            ],
            120,
        )
        .unwrap();

        let specs = vec![
            Aggregate::CountStar,
            Aggregate::Average { column: 2 },
            Aggregate::Max { column: 3 },
            Aggregate::Min { column: 3 },
        ];
        let mut ref_agg = HashAggregate::new(vec![0, 1], specs.clone(), 8 * 1024 * 1024).unwrap();
        ref_agg.consume(&p1, None).unwrap();
        ref_agg.consume(&p2, None).unwrap();
        let expected_asc = ref_agg.finish().unwrap();

        let mut flat = HashAggregate::new(vec![0, 1], specs.clone(), 8 * 1024 * 1024).unwrap();
        flat.consume(&a1, None).unwrap();
        flat.consume(&a2, None).unwrap();
        assert!(flat.flat_dict.is_some());

        let col_batch = flat
            .finish_flat_dict_columnar(&[(0, false), (1, false)], &[0, 1, 2, 3, 4, 5])
            .unwrap()
            .expect("columnar flat dict batch");
        assert_eq!(col_batch.row_count(), expected_asc.len());
        for (idx, exp_row) in expected_asc.iter().enumerate() {
            assert_eq!(col_batch.row(idx).unwrap(), *exp_row);
        }

        // Also test 1-key FlatDictAggTable with sorted codes!
        let mut one_key =
            HashAggregate::new(vec![1], vec![Aggregate::Max { column: 3 }], 8 * 1024 * 1024)
                .unwrap();
        let mut ref_1k =
            HashAggregate::new(vec![1], vec![Aggregate::Max { column: 3 }], 8 * 1024 * 1024)
                .unwrap();
        one_key.consume(&a1, None).unwrap();
        ref_1k.consume(&p1, None).unwrap();
        assert!(one_key.flat_dict.is_some());
        let expected_1k = ref_1k.finish().unwrap();
        let col_1k = one_key
            .finish_flat_dict_columnar(&[(0, false)], &[0, 1])
            .unwrap()
            .expect("1-key columnar batch");
        assert_eq!(col_1k.row_count(), expected_1k.len());
        for (idx, exp_row) in expected_1k.iter().enumerate() {
            assert_eq!(col_1k.row(idx).unwrap(), *exp_row);
        }

        // Test merge with heterogeneous dicts & DESC ordering + projected subset [4, 1, 0]
        let mut m1 = HashAggregate::new(vec![0, 1], specs.clone(), 8 * 1024 * 1024).unwrap();
        let mut m2 = HashAggregate::new(vec![0, 1], specs.clone(), 8 * 1024 * 1024).unwrap();
        m1.consume(&a1, None).unwrap();
        m2.consume(&a2, None).unwrap();
        m1.merge(m2).unwrap();
        assert!(m1.flat_dict.is_some());
        let mut desc_rows = expected_asc.clone();
        desc_rows.sort_by(|a, b| {
            let ord0 = match (&b[0], &a[0]) {
                (Value::Integer(x), Value::Integer(y)) => x.cmp(y),
                _ => unreachable!(),
            };
            ord0.then_with(|| match (&b[1], &a[1]) {
                (Value::Text(x), Value::Text(y)) => x.cmp(y),
                _ => unreachable!(),
            })
        });
        let col_desc = m1
            .finish_flat_dict_columnar(&[(0, true), (1, true)], &[4, 1, 0])
            .unwrap()
            .expect("columnar desc batch");
        assert_eq!(col_desc.row_count(), desc_rows.len());
        for (idx, exp_row) in desc_rows.iter().enumerate() {
            assert_eq!(
                col_desc.row(idx).unwrap(),
                vec![exp_row[4].clone(), exp_row[1].clone(), exp_row[0].clone()]
            );
        }

        // Budget enforcement on flat_dict
        let mut tiny = HashAggregate::new(vec![0, 1], specs, 200).unwrap();
        assert!(tiny.consume(&a1, None).is_err());
    }

    #[test]
    fn opt14b_distinct_integer_and_empty_distinct_merge_both_orders() {
        let schema = [DataType::Integer, DataType::Integer];
        let nonempty = ColumnBatch::from_rows(
            &schema,
            &[
                vec![Value::Integer(1), Value::Integer(10)],
                vec![Value::Integer(1), Value::Integer(20)],
                vec![Value::Integer(1), Value::Integer(10)],
            ],
        )
        .unwrap();
        let empty = ColumnBatch::from_rows(&schema, &[]).unwrap();

        let aggs = vec![
            Aggregate::CountStar,
            Aggregate::CountDistinct { column: 1 },
            Aggregate::Min { column: 1 },
            Aggregate::Max { column: 1 },
        ];

        // Global aggregate (empty keys): empty merged into non-empty (DistinctInteger <- Distinct)
        // AND non-empty merged into empty (Distinct <- DistinctInteger).
        let mut w_nonempty = HashAggregate::new(vec![], aggs.clone(), 4 * 1024 * 1024).unwrap();
        w_nonempty.consume(&nonempty, None).unwrap();
        let mut w_empty = HashAggregate::new(vec![], aggs.clone(), 4 * 1024 * 1024).unwrap();
        w_empty.consume(&empty, None).unwrap();
        w_nonempty.merge(w_empty).unwrap();
        assert_eq!(
            w_nonempty.finish().unwrap(),
            vec![vec![
                Value::Integer(3),
                Value::Integer(2),
                Value::Integer(10),
                Value::Integer(20),
            ]]
        );

        let mut w_empty2 = HashAggregate::new(vec![], aggs.clone(), 4 * 1024 * 1024).unwrap();
        w_empty2.consume(&empty, None).unwrap();
        let mut w_nonempty2 = HashAggregate::new(vec![], aggs, 4 * 1024 * 1024).unwrap();
        w_nonempty2.consume(&nonempty, None).unwrap();
        w_empty2.merge(w_nonempty2).unwrap();
        assert_eq!(
            w_empty2.finish().unwrap(),
            vec![vec![
                Value::Integer(3),
                Value::Integer(2),
                Value::Integer(10),
                Value::Integer(20),
            ]]
        );
    }

    #[test]
    fn opt15_arena_index_local_dict_plain_text_topk_and_sharded_reduction() {
        // 1. Direct ArenaStrIndex insert, deduplication, and multi-resize growth.
        let (s0, s1) = process_hash_seeds();
        let mut idx = ArenaStrIndex::with_capacity(4, s0, s1);
        let mut arena = DictArena::Owned(String::new());
        let mut offsets = vec![0u32];
        let mut hashes = Vec::new();
        for i in 0..500usize {
            let s = format!("/url/item/{}/详情?v={}", i, i % 17);
            let h = fast_str_hash(s.as_bytes(), s0, s1);
            let (id1, new1) = idx.lookup_or_insert(&mut arena, &mut offsets, &mut hashes, &s, h);
            assert!(new1);
            assert_eq!(id1 as usize, i);
            let (id2, new2) = idx.lookup_or_insert(&mut arena, &mut offsets, &mut hashes, &s, h);
            assert!(!new2);
            assert_eq!(id2, id1);
        }
        assert_eq!(offsets.len(), 501);
        assert_eq!(hashes.len(), 500);

        // 2. Build >4096 distinct encoded dictionary batch (forces ArenaU16 local-count-first),
        //    a shifting second encoded dict batch, and a plain decoded hot-tail batch (PlainTextView).
        let make_rows = |urls: Vec<String>| -> Vec<Vec<Value>> {
            urls.into_iter().map(|u| vec![Value::Text(u)]).collect()
        };
        let build_u16_dict_batch = |dict: &[String], codes: Vec<u16>| -> ColumnBatch {
            let n = codes.len();
            let mut d_arena = String::new();
            let mut d_offsets = Vec::with_capacity(dict.len() + 1);
            d_offsets.push(0);
            for s in dict {
                d_arena.push_str(s);
                d_offsets.push(d_arena.len() as u32);
            }
            let vec = ColumnVector::from_arena_dict_u16(
                Arc::from(d_arena),
                d_offsets,
                codes,
                false,
                false,
            )
            .unwrap();
            ColumnBatch::from_vectors(vec![vec], n).unwrap()
        };
        let mut ref_counts: std::collections::BTreeMap<String, i64> =
            std::collections::BTreeMap::new();

        // Batch 1: 4,525 distinct dictionary strings (> 4096) across 6,000 rows.
        let mut d1 = Vec::with_capacity(4525);
        for i in 0..25usize {
            d1.push(format!("/hot/{i}"));
        }
        for i in 0..4500usize {
            d1.push(format!("/p1/{i:05}"));
        }
        let mut c1 = Vec::with_capacity(6000);
        for i in 0..6000usize {
            let code = if i % 4 == 0 {
                (i % 25) as u16
            } else {
                (25 + (i % 4500)) as u16
            };
            *ref_counts.entry(d1[code as usize].clone()).or_insert(0) += 1;
            c1.push(code);
        }
        let b1 = build_u16_dict_batch(&d1, c1);

        // Batch 2: shifting dictionary (shared /hot/* + 1,800 distinct /p2/*) across 3,000 rows.
        let mut d2 = Vec::with_capacity(1825);
        for i in 0..25usize {
            d2.push(format!("/hot/{i}"));
        }
        for i in 0..1800usize {
            d2.push(format!("/p2/{i:05}"));
        }
        let mut c2 = Vec::with_capacity(3000);
        for i in 0..3000usize {
            let code = if i % 5 == 0 {
                ((i / 5) % 25) as u16
            } else {
                (25 + ((i * 13) % 1800)) as u16
            };
            *ref_counts.entry(d2[code as usize].clone()).or_insert(0) += 1;
            c2.push(code);
        }
        let b2 = build_u16_dict_batch(&d2, c2);

        let mut u3 = Vec::with_capacity(300);
        for i in 0..300usize {
            let u = if i % 3 == 0 {
                format!("/hot/{}", (i / 3) % 25)
            } else {
                format!("/tail/{:04}", i % 120)
            };
            *ref_counts.entry(u.clone()).or_insert(0) += 1;
            u3.push(u);
        }
        let b3 = ColumnBatch::from_rows(&[DataType::Text], &make_rows(u3)).unwrap();
        assert!(b3.columns()[0].plain_text_view().is_some());

        // Single-aggregator consume across all three batches + direct Top-K.
        let mut agg =
            HashAggregate::new(vec![0], vec![Aggregate::CountStar], 16 * 1024 * 1024).unwrap();
        agg.consume(&b1, None).unwrap();
        agg.consume(&b2, None).unwrap();
        agg.consume(&b3, None).unwrap();
        assert!(agg.is_flat_count_1key_only());

        let mut expected_desc: Vec<(String, i64)> =
            ref_counts.iter().map(|(k, v)| (k.clone(), *v)).collect();
        expected_desc.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let exp_top15: Vec<Vec<Value>> = expected_desc
            .iter()
            .take(15)
            .map(|(u, c)| vec![Value::Text(u.clone()), Value::Integer(*c)])
            .collect();
        let got_top15 = agg
            .finish_top_k_1key_count(15, &[(1, true), (0, false)], None)
            .unwrap()
            .expect("flat count topk");
        assert_eq!(got_top15, exp_top15);

        // Two-worker sharded reduction across locals -> exact shard parity + tight budget error.
        let mut w1 =
            HashAggregate::new(vec![0], vec![Aggregate::CountStar], 16 * 1024 * 1024).unwrap();
        w1.consume(&b1, None).unwrap();
        w1.prepare_flat_count_shards(4);

        let mut w2 =
            HashAggregate::new(vec![0], vec![Aggregate::CountStar], 16 * 1024 * 1024).unwrap();
        w2.consume(&b2, None).unwrap();
        w2.consume(&b3, None).unwrap();
        w2.prepare_flat_count_shards(4);

        let locals = [w1, w2];
        let mut combined_full = Vec::new();
        let mut combined_topk = Vec::new();
        for shard in 0..4usize {
            let (_, mut rows_full) = HashAggregate::reduce_flat_count_shard(
                &locals,
                shard,
                16 * 1024 * 1024,
                None,
                None,
            )
            .unwrap();
            combined_full.append(&mut rows_full);

            let (_, mut rows_topk) = HashAggregate::reduce_flat_count_shard(
                &locals,
                shard,
                16 * 1024 * 1024,
                Some((15, &[(1, true), (0, false)])),
                None,
            )
            .unwrap();
            combined_topk.append(&mut rows_topk);
        }
        assert_eq!(combined_full.len(), ref_counts.len());
        combined_full.sort_by(|a, b| match (&a[0], &b[0]) {
            (Value::Text(sa), Value::Text(sb)) => sa.cmp(sb),
            _ => unreachable!(),
        });
        let exp_sorted: Vec<Vec<Value>> = ref_counts
            .iter()
            .map(|(u, c)| vec![Value::Text(u.clone()), Value::Integer(*c)])
            .collect();
        assert_eq!(combined_full, exp_sorted);

        combined_topk.sort_by(|a, b| match (&b[1], &a[1], &a[0], &b[0]) {
            (Value::Integer(cb), Value::Integer(ca), Value::Text(ua), Value::Text(ub)) => {
                cb.cmp(ca).then_with(|| ua.cmp(ub))
            }
            _ => unreachable!(),
        });
        combined_topk.truncate(15);
        assert_eq!(combined_topk, exp_top15);

        let tight =
            HashAggregate::reduce_flat_count_shard(&locals, 0, 500, None, None).unwrap_err();
        assert!(tight.to_string().contains("memory budget exceeded"));
    }
}
