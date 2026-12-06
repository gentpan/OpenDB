use opendb_column::{
    ColumnBatch, ColumnVector, IntZoneMap, IntegerSlice, TextDictionaryView, TextZoneMap,
};
use opendb_common::{Error, Result, Value};
use std::cmp::Ordering;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Truth {
    True,
    False,
    Unknown,
}
impl Truth {
    pub fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::False, _) | (_, Self::False) => Self::False,
            (Self::True, Self::True) => Self::True,
            _ => Self::Unknown,
        }
    }
    pub fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::True, _) | (_, Self::True) => Self::True,
            (Self::False, Self::False) => Self::False,
            _ => Self::Unknown,
        }
    }
    pub fn negate(self) -> Self {
        match self {
            Self::True => Self::False,
            Self::False => Self::True,
            Self::Unknown => Self::Unknown,
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub enum Compare {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}
#[derive(Clone, Debug)]
pub enum Predicate {
    Compare {
        column: usize,
        op: Compare,
        value: Value,
    },
    IsNull {
        column: usize,
        negated: bool,
    },
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
    Not(Box<Predicate>),
}

impl Predicate {
    pub fn mark_columns(&self, out: &mut [bool]) {
        match self {
            Self::Compare { column, .. } | Self::IsNull { column, .. } => {
                if let Some(flag) = out.get_mut(*column) {
                    *flag = true;
                }
            }
            Self::And(a, b) | Self::Or(a, b) => {
                a.mark_columns(out);
                b.mark_columns(out);
            }
            Self::Not(inner) => inner.mark_columns(out),
        }
    }
}

pub fn zone_maps_match(maps: &[IntZoneMap], predicate: &Predicate) -> bool {
    zone_maps_match_all(maps, &[], predicate)
}

pub fn zone_maps_match_all(
    maps: &[IntZoneMap],
    text_maps: &[TextZoneMap],
    predicate: &Predicate,
) -> bool {
    match predicate {
        Predicate::And(a, b) => {
            zone_maps_match_all(maps, text_maps, a) && zone_maps_match_all(maps, text_maps, b)
        }
        Predicate::Or(a, b) => {
            zone_maps_match_all(maps, text_maps, a) || zone_maps_match_all(maps, text_maps, b)
        }
        Predicate::Not(_) => true,
        Predicate::IsNull { column, negated } => {
            if let Some(zm) = maps.iter().find(|m| m.column as usize == *column) {
                return if *negated {
                    zm.min <= zm.max
                } else {
                    zm.has_null
                };
            }
            if let Some(tzm) = text_maps.iter().find(|m| m.column as usize == *column) {
                return if *negated {
                    tzm.has_non_null
                } else {
                    tzm.has_null
                };
            }
            true
        }
        Predicate::Compare { column, op, value } => match value {
            Value::Null => false,
            Value::Integer(v) => {
                let Some(zm) = maps.iter().find(|m| m.column as usize == *column) else {
                    return true;
                };
                if zm.min > zm.max {
                    return false;
                }
                match op {
                    Compare::Eq => *v >= zm.min && *v <= zm.max,
                    Compare::NotEq => !(zm.min == *v && zm.max == *v && !zm.has_null),
                    Compare::Lt => zm.min < *v,
                    Compare::LtEq => zm.min <= *v,
                    Compare::Gt => zm.max > *v,
                    Compare::GtEq => zm.max >= *v,
                }
            }
            Value::Text(s) => {
                let Some(tzm) = text_maps.iter().find(|m| m.column as usize == *column) else {
                    return true;
                };
                if !tzm.has_non_null {
                    return false;
                }
                let v = s.as_bytes();
                let min = tzm.min.as_slice();
                let max = tzm.max.as_slice();
                match op {
                    Compare::Eq => {
                        v >= min
                            && if tzm.max_is_exclusive {
                                v < max
                            } else {
                                v <= max
                            }
                    }
                    Compare::NotEq => {
                        !(!tzm.has_null
                            && !tzm.min_truncated
                            && !tzm.max_is_exclusive
                            && min == max
                            && min == v)
                    }
                    Compare::Lt => min < v,
                    Compare::LtEq => {
                        if tzm.min_truncated {
                            min < v
                        } else {
                            min <= v
                        }
                    }
                    Compare::Gt => max > v,
                    Compare::GtEq => {
                        if tzm.max_is_exclusive {
                            max > v
                        } else {
                            max >= v
                        }
                    }
                }
            }
            _ => true,
        },
    }
}

/// Conservative check: returns `true` only when validated segment zone maps
/// guarantee every row in the segment evaluates `predicate` to `Truth::True`.
pub fn zone_maps_always_true(
    maps: &[IntZoneMap],
    text_maps: &[TextZoneMap],
    predicate: &Predicate,
) -> bool {
    match predicate {
        Predicate::And(a, b) => {
            zone_maps_always_true(maps, text_maps, a) && zone_maps_always_true(maps, text_maps, b)
        }
        Predicate::Or(a, b) => {
            zone_maps_always_true(maps, text_maps, a) || zone_maps_always_true(maps, text_maps, b)
        }
        Predicate::Not(_) => false,
        Predicate::IsNull { column, negated } => {
            if let Some(zm) = maps.iter().find(|m| m.column as usize == *column) {
                return if *negated {
                    !zm.has_null && zm.min <= zm.max
                } else {
                    zm.has_null && zm.min > zm.max
                };
            }
            if let Some(tzm) = text_maps.iter().find(|m| m.column as usize == *column) {
                return if *negated {
                    !tzm.has_null && tzm.has_non_null
                } else {
                    tzm.has_null && !tzm.has_non_null
                };
            }
            false
        }
        Predicate::Compare {
            column,
            op,
            value: Value::Integer(v),
        } => {
            let Some(zm) = maps.iter().find(|m| m.column as usize == *column) else {
                return false;
            };
            if zm.has_null || zm.min > zm.max {
                return false;
            }
            match op {
                Compare::Eq => zm.min == *v && zm.max == *v,
                Compare::NotEq => zm.max < *v || zm.min > *v,
                Compare::Lt => zm.max < *v,
                Compare::LtEq => zm.max <= *v,
                Compare::Gt => zm.min > *v,
                Compare::GtEq => zm.min >= *v,
            }
        }
        _ => false,
    }
}

/// Strips top-level conjunctive terms already guaranteed `Truth::True` by
/// segment zone maps, returning `None` when the whole predicate holds per row.
pub fn residual_predicate_for_segment(
    maps: &[IntZoneMap],
    text_maps: &[TextZoneMap],
    predicate: &Predicate,
) -> Option<Predicate> {
    if zone_maps_always_true(maps, text_maps, predicate) {
        return None;
    }
    match predicate {
        Predicate::And(a, b) => {
            match (
                residual_predicate_for_segment(maps, text_maps, a),
                residual_predicate_for_segment(maps, text_maps, b),
            ) {
                (None, right) => right,
                (left, None) => left,
                (Some(left), Some(right)) => Some(Predicate::And(Box::new(left), Box::new(right))),
            }
        }
        _ => Some(predicate.clone()),
    }
}

fn validate_batch_predicate(batch: &ColumnBatch, predicate: Option<&Predicate>) -> Result<()> {
    let cols = batch.columns();
    let mut stack = [opendb_common::DataType::Integer; 64];
    let heap;
    let types: &[opendb_common::DataType] = if cols.len() <= stack.len() {
        for (slot, vector) in stack[..cols.len()].iter_mut().zip(cols.iter()) {
            *slot = vector.data_type();
        }
        &stack[..cols.len()]
    } else {
        heap = cols.iter().map(|v| v.data_type()).collect::<Vec<_>>();
        &heap
    };
    validate_predicate(types, predicate)
}

/// Eager predicate validation without allocating empty column vectors.
pub fn validate_predicate(
    types: &[opendb_common::DataType],
    predicate: Option<&Predicate>,
) -> Result<()> {
    fn visit(types: &[opendb_common::DataType], p: &Predicate, depth: usize) -> Result<()> {
        if depth > 64 {
            return Err(Error::Invalid("predicate exceeds 64 levels".into()));
        }
        match p {
            Predicate::Compare { column, value, .. } => {
                if matches!(value, Value::Float(v) if !v.is_finite()) {
                    return Err(Error::Unsupported("nonfinite float query semantics".into()));
                }
                let ty = types
                    .get(*column)
                    .ok_or_else(|| Error::Invalid("filter column out of bounds".into()))?;
                if value.data_type().is_some_and(|t| t != *ty) {
                    return Err(Error::Invalid("filter comparison type mismatch".into()));
                }
            }
            Predicate::IsNull { column, .. } => {
                types
                    .get(*column)
                    .ok_or_else(|| Error::Invalid("filter column out of bounds".into()))?;
            }
            Predicate::Not(p) => visit(types, p, depth + 1)?,
            Predicate::And(a, b) | Predicate::Or(a, b) => {
                visit(types, a, depth + 1)?;
                visit(types, b, depth + 1)?;
            }
        }
        Ok(())
    }
    if let Some(p) = predicate {
        visit(types, p, 0)?;
    }
    Ok(())
}

pub fn filter_excluding(
    batch: &ColumnBatch,
    predicate: Option<&Predicate>,
    deleted_bits: Option<&[u8]>,
) -> Result<Vec<usize>> {
    let mut selected = Vec::new();
    filter_excluding_into(batch, predicate, deleted_bits, &mut selected)?;
    Ok(selected)
}

pub fn filter_excluding_into(
    batch: &ColumnBatch,
    predicate: Option<&Predicate>,
    deleted_bits: Option<&[u8]>,
    selected: &mut Vec<usize>,
) -> Result<()> {
    selected.clear();
    let Some(bits) = deleted_bits else {
        return filter_into(batch, predicate, selected);
    };
    if predicate.is_none() {
        selected.reserve(batch.row_count());
        for row in 0..batch.row_count() {
            if bits.get(row / 8).copied().unwrap_or(0) & (1 << (row % 8)) == 0 {
                selected.push(row);
            }
        }
        return Ok(());
    }
    filter_into(batch, predicate, selected)?;
    selected.retain(|&row| bits.get(row / 8).copied().unwrap_or(0) & (1 << (row % 8)) == 0);
    Ok(())
}

pub fn filter(batch: &ColumnBatch, predicate: Option<&Predicate>) -> Result<Vec<usize>> {
    let mut selected = Vec::new();
    filter_into(batch, predicate, &mut selected)?;
    Ok(selected)
}

fn filter_into(
    batch: &ColumnBatch,
    predicate: Option<&Predicate>,
    selected: &mut Vec<usize>,
) -> Result<()> {
    selected.clear();
    // A WHERE comparison needs only the selected rows, not a materialized
    // three-valued intermediate. Nested predicates retain eager validation.
    if let Some(Predicate::Compare {
        column,
        op,
        value: Value::Integer(expected),
    }) = predicate
    {
        let vector = batch
            .columns()
            .get(*column)
            .ok_or_else(|| Error::Invalid("filter column out of bounds".into()))?;
        if matches!(op, Compare::Eq) {
            let bounds = vector
                .integer_bounds()
                .map_err(|_| Error::Invalid("filter comparison type mismatch".into()))?;
            if bounds.is_none_or(|(low, high)| *expected < low || *expected > high) {
                return Ok(());
            }
        }
        let slice = vector
            .integer_slice()
            .map_err(|_| Error::Invalid("filter comparison type mismatch".into()))?;
        let nonnull = vector.null_count() == 0;
        selected.reserve(batch.row_count().min(512));
        match slice {
            IntegerSlice::I64(values) => {
                if nonnull {
                    for (row, actual) in values.iter().enumerate() {
                        if ordered_truth(actual.cmp(expected), *op) == Truth::True {
                            selected.push(row);
                        }
                    }
                } else {
                    for (row, actual) in values.iter().enumerate() {
                        if !vector.is_null(row)?
                            && ordered_truth(actual.cmp(expected), *op) == Truth::True
                        {
                            selected.push(row);
                        }
                    }
                }
            }
            IntegerSlice::U8 { base, offsets } => {
                if matches!(op, Compare::Eq) {
                    if let Some(target) = expected
                        .checked_sub(base)
                        .and_then(|d| u8::try_from(d).ok())
                    {
                        if nonnull {
                            for (row, &off) in offsets.iter().enumerate() {
                                if off == target {
                                    selected.push(row);
                                }
                            }
                        } else {
                            for (row, &off) in offsets.iter().enumerate() {
                                if off == target && !vector.is_null(row)? {
                                    selected.push(row);
                                }
                            }
                        }
                    }
                } else if nonnull {
                    for (row, &off) in offsets.iter().enumerate() {
                        if ordered_truth((base + i64::from(off)).cmp(expected), *op) == Truth::True
                        {
                            selected.push(row);
                        }
                    }
                } else {
                    for (row, &off) in offsets.iter().enumerate() {
                        if !vector.is_null(row)?
                            && ordered_truth((base + i64::from(off)).cmp(expected), *op)
                                == Truth::True
                        {
                            selected.push(row);
                        }
                    }
                }
            }
            IntegerSlice::U16 { base, offsets } => {
                if matches!(op, Compare::Eq) {
                    if let Some(target) = expected
                        .checked_sub(base)
                        .and_then(|d| u16::try_from(d).ok())
                    {
                        if nonnull {
                            for (row, &off) in offsets.iter().enumerate() {
                                if off == target {
                                    selected.push(row);
                                }
                            }
                        } else {
                            for (row, &off) in offsets.iter().enumerate() {
                                if off == target && !vector.is_null(row)? {
                                    selected.push(row);
                                }
                            }
                        }
                    }
                } else if nonnull {
                    for (row, &off) in offsets.iter().enumerate() {
                        if ordered_truth((base + i64::from(off)).cmp(expected), *op) == Truth::True
                        {
                            selected.push(row);
                        }
                    }
                } else {
                    for (row, &off) in offsets.iter().enumerate() {
                        if !vector.is_null(row)?
                            && ordered_truth((base + i64::from(off)).cmp(expected), *op)
                                == Truth::True
                        {
                            selected.push(row);
                        }
                    }
                }
            }
            IntegerSlice::U32 { base, offsets } => {
                if matches!(op, Compare::Eq) {
                    if let Some(target) = expected
                        .checked_sub(base)
                        .and_then(|d| u32::try_from(d).ok())
                    {
                        if nonnull {
                            for (row, &off) in offsets.iter().enumerate() {
                                if off == target {
                                    selected.push(row);
                                }
                            }
                        } else {
                            for (row, &off) in offsets.iter().enumerate() {
                                if off == target && !vector.is_null(row)? {
                                    selected.push(row);
                                }
                            }
                        }
                    }
                } else if nonnull {
                    for (row, &off) in offsets.iter().enumerate() {
                        if ordered_truth((base + i64::from(off)).cmp(expected), *op) == Truth::True
                        {
                            selected.push(row);
                        }
                    }
                } else {
                    for (row, &off) in offsets.iter().enumerate() {
                        if !vector.is_null(row)?
                            && ordered_truth((base + i64::from(off)).cmp(expected), *op)
                                == Truth::True
                        {
                            selected.push(row);
                        }
                    }
                }
            }
            IntegerSlice::Sequence { start, step, len } => {
                if nonnull {
                    for row in 0..len {
                        let actual = start.wrapping_add((row as i64).wrapping_mul(step));
                        if ordered_truth(actual.cmp(expected), *op) == Truth::True {
                            selected.push(row);
                        }
                    }
                } else {
                    for row in 0..len {
                        let actual = start.wrapping_add((row as i64).wrapping_mul(step));
                        if !vector.is_null(row)?
                            && ordered_truth(actual.cmp(expected), *op) == Truth::True
                        {
                            selected.push(row);
                        }
                    }
                }
            }
        }
        return Ok(());
    }
    // Integer conjunctions can select directly without one Truth vector per
    // predicate node. Validate every operand before any row can be excluded.
    fn terms(p: &Predicate, out: &mut Vec<(usize, Compare, i64)>, depth: usize) -> bool {
        if depth > 64 {
            return false;
        }
        match p {
            Predicate::Compare {
                column,
                op,
                value: Value::Integer(value),
            } => {
                out.push((*column, *op, *value));
                true
            }
            Predicate::And(a, b) => terms(a, out, depth + 1) && terms(b, out, depth + 1),
            _ => false,
        }
    }
    if let Some(p @ Predicate::And(..)) = predicate {
        let mut comparisons = Vec::new();
        if terms(p, &mut comparisons, 0) {
            validate_batch_predicate(batch, Some(p))?;
            if comparisons
                .iter()
                .all(|(_, op, _)| !matches!(op, Compare::NotEq))
            {
                return filter_integer_ranges_into(batch, &comparisons, selected);
            }
            // Every operand is validated above. Bounds come only from fully
            // validated immutable vectors, never from unchecked disk metadata.
            for (column, op, expected) in &comparisons {
                let possible = batch.columns()[*column].integer_bounds()?.is_some_and(
                    |(low, high)| match op {
                        Compare::Eq => low <= *expected && *expected <= high,
                        Compare::NotEq => low != *expected || high != *expected,
                        Compare::Lt => low < *expected,
                        Compare::LtEq => low <= *expected,
                        Compare::Gt => high > *expected,
                        Compare::GtEq => high >= *expected,
                    },
                );
                if !possible {
                    return Ok(());
                }
            }
            let columns = comparisons
                .iter()
                .map(|(column, op, value)| {
                    let vector = &batch.columns()[*column];
                    Ok((
                        vector,
                        vector.integer_slice()?,
                        vector.null_count() == 0,
                        *op,
                        *value,
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            selected.reserve(batch.row_count().min(512));
            'rows: for row in 0..batch.row_count() {
                for (vector, slice, nonnull, op, expected) in &columns {
                    if (!nonnull && vector.is_null(row)?)
                        || ordered_truth(integer_slice_value(*slice, row).cmp(expected), *op)
                            != Truth::True
                    {
                        continue 'rows;
                    }
                }
                selected.push(row);
            }
            return Ok(());
        }
    }
    match predicate {
        None => selected.extend(0..batch.row_count()),
        Some(predicate) => {
            if try_filter_conjunctive_with_text(batch, predicate, selected)? {
                return Ok(());
            }
            selected.extend(
                evaluate(batch, predicate, 0)?
                    .into_iter()
                    .enumerate()
                    .filter_map(|(index, truth)| (truth == Truth::True).then_some(index)),
            );
        }
    }
    Ok(())
}

enum DictCodes<'a> {
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
}

#[allow(clippy::large_enum_variant)]
enum DictMask {
    Inline([u64; 64]),
    Heap(Vec<u64>),
}

impl DictMask {
    fn new(dict_len: usize) -> Self {
        let words = dict_len.div_ceil(64);
        if words <= 64 {
            Self::Inline([0u64; 64])
        } else {
            Self::Heap(vec![0u64; words])
        }
    }
    #[inline]
    fn set(&mut self, code: usize) {
        let word = code >> 6;
        let bit = 1u64 << (code & 63);
        match self {
            Self::Inline(arr) => arr[word] |= bit,
            Self::Heap(vec) => vec[word] |= bit,
        }
    }
    #[inline]
    fn contains(&self, code: usize) -> bool {
        let word = code >> 6;
        let bit = 1u64 << (code & 63);
        match self {
            Self::Inline(arr) => (arr[word] & bit) != 0,
            Self::Heap(vec) => (vec[word] & bit) != 0,
        }
    }
}

#[allow(clippy::large_enum_variant)]
enum CompiledDictFilter<'a> {
    Single {
        codes: DictCodes<'a>,
        target: u32,
        vector: &'a ColumnVector,
        nonnull: bool,
        codes_sorted: bool,
    },
    Bitset {
        codes: DictCodes<'a>,
        mask: DictMask,
        matched_codes: Vec<u32>,
        vector: &'a ColumnVector,
        nonnull: bool,
        codes_sorted: bool,
    },
}

impl CompiledDictFilter<'_> {
    #[inline]
    fn matches_nonnull(&self, row: usize) -> bool {
        match self {
            Self::Single { codes, target, .. } => {
                let code = match codes {
                    DictCodes::U8(c) => u32::from(c[row]),
                    DictCodes::U16(c) => u32::from(c[row]),
                    DictCodes::U32(c) => c[row],
                };
                code == *target
            }
            Self::Bitset { codes, mask, .. } => {
                let code = match codes {
                    DictCodes::U8(c) => c[row] as usize,
                    DictCodes::U16(c) => c[row] as usize,
                    DictCodes::U32(c) => c[row] as usize,
                };
                mask.contains(code)
            }
        }
    }
    #[inline]
    fn matches(&self, row: usize) -> Result<bool> {
        let nonnull = match self {
            Self::Single { nonnull, .. } | Self::Bitset { nonnull, .. } => *nonnull,
        };
        if !nonnull {
            let vector = match self {
                Self::Single { vector, .. } | Self::Bitset { vector, .. } => *vector,
            };
            if vector.is_null(row)? {
                return Ok(false);
            }
        }
        Ok(self.matches_nonnull(row))
    }
}

struct RawTextSetFilter<'a> {
    vector: &'a ColumnVector,
    targets: Vec<&'a str>,
}

impl RawTextSetFilter<'_> {
    #[inline]
    fn matches(&self, row: usize) -> Result<bool> {
        let Some(actual) = self.vector.text_str(row)? else {
            return Ok(false);
        };
        if self.targets.len() <= 6 {
            Ok(self.targets.contains(&actual))
        } else {
            Ok(self.targets.binary_search(&actual).is_ok())
        }
    }
}

fn collect_same_col_text_eqs<'a>(
    p: &'a Predicate,
    target_col: &mut Option<usize>,
    targets: &mut Vec<&'a str>,
    depth: usize,
) -> bool {
    if depth > 64 {
        return false;
    }
    match p {
        Predicate::Compare {
            column,
            op: Compare::Eq,
            value: Value::Text(s),
        } => {
            if target_col.is_some_and(|c| c != *column) {
                return false;
            }
            *target_col = Some(*column);
            targets.push(s.as_str());
            true
        }
        Predicate::Compare {
            column,
            op: Compare::Eq,
            value: Value::Null,
        } => {
            if target_col.is_some_and(|c| c != *column) {
                return false;
            }
            *target_col = Some(*column);
            true
        }
        Predicate::Or(a, b) => {
            collect_same_col_text_eqs(a, target_col, targets, depth + 1)
                && collect_same_col_text_eqs(b, target_col, targets, depth + 1)
        }
        _ => false,
    }
}

fn collect_text_and_int_terms<'a>(
    p: &'a Predicate,
    int_terms: &mut Vec<(usize, Compare, i64)>,
    text_sets: &mut Vec<(usize, Vec<&'a str>)>,
    depth: usize,
) -> bool {
    if depth > 64 {
        return false;
    }
    match p {
        Predicate::And(a, b) => {
            collect_text_and_int_terms(a, int_terms, text_sets, depth + 1)
                && collect_text_and_int_terms(b, int_terms, text_sets, depth + 1)
        }
        Predicate::Compare {
            column,
            op,
            value: Value::Integer(v),
        } if !matches!(op, Compare::NotEq) => {
            int_terms.push((*column, *op, *v));
            true
        }
        other => {
            let mut col = None;
            let mut targets = Vec::new();
            if collect_same_col_text_eqs(other, &mut col, &mut targets, depth)
                && let Some(c) = col
            {
                text_sets.push((c, targets));
                return true;
            }
            false
        }
    }
}

#[allow(clippy::large_enum_variant)]
enum DictCompileOutcome<'a> {
    Empty,
    AlwaysTrue,
    Filter(CompiledDictFilter<'a>),
}

fn compile_dict_filter<'a>(
    vector: &'a ColumnVector,
    dict_len: usize,
    codes: DictCodes<'a>,
    dict_str: impl Fn(usize) -> &'a str,
    targets: &[&str],
) -> DictCompileOutcome<'a> {
    let nonnull = vector.null_count() == 0;
    let dict_sorted = vector.dict_is_sorted();
    let codes_sorted = nonnull && vector.dict_codes_sorted();
    if targets.len() == 1 {
        let target = targets[0];
        let mut matched_code: Option<u32> = None;
        let mut count = 0usize;
        let mut mask: Option<DictMask> = None;
        let mut matched_codes = Vec::new();
        if dict_sorted {
            let mut lo = 0usize;
            let mut hi = dict_len;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if dict_str(mid) < target {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let mut code = lo;
            while code < dict_len && dict_str(code) == target {
                count += 1;
                matched_codes.push(code as u32);
                if let Some(m) = mask.as_mut() {
                    m.set(code);
                } else if let Some(prev) = matched_code {
                    let mut m = DictMask::new(dict_len);
                    m.set(prev as usize);
                    m.set(code);
                    mask = Some(m);
                } else {
                    matched_code = Some(code as u32);
                }
                code += 1;
            }
        } else {
            for code in 0..dict_len {
                if dict_str(code) == target {
                    count += 1;
                    matched_codes.push(code as u32);
                    if let Some(m) = mask.as_mut() {
                        m.set(code);
                    } else if let Some(prev) = matched_code {
                        let mut m = DictMask::new(dict_len);
                        m.set(prev as usize);
                        m.set(code);
                        mask = Some(m);
                    } else {
                        matched_code = Some(code as u32);
                    }
                }
            }
        }
        if count == 0 {
            return DictCompileOutcome::Empty;
        }
        if count == dict_len && nonnull {
            return DictCompileOutcome::AlwaysTrue;
        }
        if let Some(m) = mask {
            return DictCompileOutcome::Filter(CompiledDictFilter::Bitset {
                codes,
                mask: m,
                matched_codes,
                vector,
                nonnull,
                codes_sorted,
            });
        }
        return DictCompileOutcome::Filter(CompiledDictFilter::Single {
            codes,
            target: matched_code.expect("single dict code"),
            vector,
            nonnull,
            codes_sorted,
        });
    }

    let mut matched_count = 0usize;
    let mut single_code = 0u32;
    let mut mask = DictMask::new(dict_len);
    let mut matched_codes = Vec::with_capacity(targets.len().min(64));
    if dict_sorted && targets.len() * 8 < dict_len {
        let mut search_lo = 0usize;
        for &target in targets {
            let mut lo = search_lo;
            let mut hi = dict_len;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if dict_str(mid) < target {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let mut code = lo;
            while code < dict_len && dict_str(code) == target {
                if !mask.contains(code) {
                    mask.set(code);
                    matched_codes.push(code as u32);
                    single_code = code as u32;
                    matched_count += 1;
                }
                code += 1;
            }
            search_lo = code;
        }
    } else {
        let linear = targets.len() <= 6;
        for code in 0..dict_len {
            let s = dict_str(code);
            let hit = if linear {
                targets.contains(&s)
            } else {
                targets.binary_search(&s).is_ok()
            };
            if hit {
                mask.set(code);
                matched_codes.push(code as u32);
                single_code = code as u32;
                matched_count += 1;
            }
        }
    }
    if matched_count == 0 {
        return DictCompileOutcome::Empty;
    }
    if matched_count == dict_len && nonnull {
        return DictCompileOutcome::AlwaysTrue;
    }
    if matched_count == 1 {
        DictCompileOutcome::Filter(CompiledDictFilter::Single {
            codes,
            target: single_code,
            vector,
            nonnull,
            codes_sorted,
        })
    } else {
        DictCompileOutcome::Filter(CompiledDictFilter::Bitset {
            codes,
            mask,
            matched_codes,
            vector,
            nonnull,
            codes_sorted,
        })
    }
}

fn try_filter_conjunctive_with_text(
    batch: &ColumnBatch,
    predicate: &Predicate,
    selected: &mut Vec<usize>,
) -> Result<bool> {
    let mut int_terms = Vec::new();
    let mut text_sets = Vec::new();
    if !collect_text_and_int_terms(predicate, &mut int_terms, &mut text_sets, 0)
        || text_sets.is_empty()
    {
        return Ok(false);
    }
    validate_batch_predicate(batch, Some(predicate))?;

    let mut int_filters = Vec::new();
    if !int_terms.is_empty() {
        let Some(ranges) = build_integer_ranges(batch, &int_terms)? else {
            return Ok(true);
        };
        int_filters = ranges;
    }

    let mut dict_filters = Vec::new();
    let mut raw_text_filters = Vec::new();
    for (col, mut targets) in text_sets {
        if targets.is_empty() {
            return Ok(true);
        }
        if targets.len() > 1 {
            targets.sort_unstable();
            targets.dedup();
        }
        let vector = &batch.columns()[col];
        if let Some(view) = vector.text_dictionary_view() {
            let outcome = match view {
                TextDictionaryView::ArenaU8 { codes, .. } => compile_dict_filter(
                    vector,
                    view.dict_len(),
                    DictCodes::U8(codes),
                    |c| view.dict_str(c),
                    &targets,
                ),
                TextDictionaryView::ArenaU16 { codes, .. }
                | TextDictionaryView::ArcsU16 { codes, .. } => compile_dict_filter(
                    vector,
                    view.dict_len(),
                    DictCodes::U16(codes),
                    |c| view.dict_str(c),
                    &targets,
                ),
            };
            match outcome {
                DictCompileOutcome::Empty => return Ok(true),
                DictCompileOutcome::AlwaysTrue => {}
                DictCompileOutcome::Filter(f) => dict_filters.push(f),
            }
        } else if let Some((dict, codes)) = vector.text_dictionary() {
            match compile_dict_filter(
                vector,
                dict.len(),
                DictCodes::U32(codes),
                |c| dict[c].as_ref(),
                &targets,
            ) {
                DictCompileOutcome::Empty => return Ok(true),
                DictCompileOutcome::AlwaysTrue => {}
                DictCompileOutcome::Filter(f) => dict_filters.push(f),
            }
        } else {
            raw_text_filters.push(RawTextSetFilter { vector, targets });
        }
    }

    let row_count = batch.row_count();
    if row_count == 0 {
        return Ok(true);
    }
    selected.reserve(row_count.min(512));

    if dict_filters.is_empty() && raw_text_filters.is_empty() && int_filters.is_empty() {
        selected.extend(0..row_count);
        return Ok(true);
    }

    if raw_text_filters.is_empty()
        && let [
            CompiledDictFilter::Single {
                codes,
                target,
                nonnull: true,
                codes_sorted,
                ..
            },
        ] = dict_filters.as_slice()
    {
        let extra = int_filters.as_slice();
        if *codes_sorted {
            let (lo, hi) = match codes {
                DictCodes::U8(codes) => {
                    let t = *target as u8;
                    let s = &codes[..row_count];
                    let lo = s.partition_point(|&c| c < t);
                    let hi = lo + s[lo..].partition_point(|&c| c <= t);
                    (lo, hi)
                }
                DictCodes::U16(codes) => {
                    let t = *target as u16;
                    let s = &codes[..row_count];
                    let lo = s.partition_point(|&c| c < t);
                    let hi = lo + s[lo..].partition_point(|&c| c <= t);
                    (lo, hi)
                }
                DictCodes::U32(codes) => {
                    let t = *target;
                    let s = &codes[..row_count];
                    let lo = s.partition_point(|&c| c < t);
                    let hi = lo + s[lo..].partition_point(|&c| c <= t);
                    (lo, hi)
                }
            };
            if extra.is_empty() {
                selected.extend(lo..hi);
            } else {
                for row in lo..hi {
                    if int_filters_match(extra, row)? {
                        selected.push(row);
                    }
                }
            }
            return Ok(true);
        }
        match (codes, extra) {
            (DictCodes::U8(codes), []) => {
                let target = *target as u8;
                for (row, &c) in codes[..row_count].iter().enumerate() {
                    if c == target {
                        selected.push(row);
                    }
                }
            }
            (DictCodes::U16(codes), []) => {
                let target = *target as u16;
                for (row, &c) in codes[..row_count].iter().enumerate() {
                    if c == target {
                        selected.push(row);
                    }
                }
            }
            (DictCodes::U32(codes), []) => {
                let target = *target;
                for (row, &c) in codes[..row_count].iter().enumerate() {
                    if c == target {
                        selected.push(row);
                    }
                }
            }
            (DictCodes::U8(codes), _) => {
                let target = *target as u8;
                for (row, &c) in codes[..row_count].iter().enumerate() {
                    if c == target && int_filters_match(extra, row)? {
                        selected.push(row);
                    }
                }
            }
            (DictCodes::U16(codes), _) => {
                let target = *target as u16;
                for (row, &c) in codes[..row_count].iter().enumerate() {
                    if c == target && int_filters_match(extra, row)? {
                        selected.push(row);
                    }
                }
            }
            (DictCodes::U32(codes), _) => {
                let target = *target;
                for (row, &c) in codes[..row_count].iter().enumerate() {
                    if c == target && int_filters_match(extra, row)? {
                        selected.push(row);
                    }
                }
            }
        }
        return Ok(true);
    }

    if raw_text_filters.is_empty()
        && let [
            CompiledDictFilter::Bitset {
                codes,
                mask,
                matched_codes,
                nonnull: true,
                codes_sorted,
                ..
            },
        ] = dict_filters.as_slice()
    {
        let extra = int_filters.as_slice();
        if *codes_sorted && matched_codes.len() <= 64 {
            let mut cur = 0usize;
            match codes {
                DictCodes::U8(codes) => {
                    let s = &codes[..row_count];
                    for &mc in matched_codes {
                        let t = mc as u8;
                        let lo = cur + s[cur..].partition_point(|&c| c < t);
                        let hi = lo + s[lo..].partition_point(|&c| c <= t);
                        if extra.is_empty() {
                            selected.extend(lo..hi);
                        } else {
                            for row in lo..hi {
                                if int_filters_match(extra, row)? {
                                    selected.push(row);
                                }
                            }
                        }
                        cur = hi;
                        if cur == row_count {
                            break;
                        }
                    }
                }
                DictCodes::U16(codes) => {
                    let s = &codes[..row_count];
                    for &mc in matched_codes {
                        let t = mc as u16;
                        let lo = cur + s[cur..].partition_point(|&c| c < t);
                        let hi = lo + s[lo..].partition_point(|&c| c <= t);
                        if extra.is_empty() {
                            selected.extend(lo..hi);
                        } else {
                            for row in lo..hi {
                                if int_filters_match(extra, row)? {
                                    selected.push(row);
                                }
                            }
                        }
                        cur = hi;
                        if cur == row_count {
                            break;
                        }
                    }
                }
                DictCodes::U32(codes) => {
                    let s = &codes[..row_count];
                    for &mc in matched_codes {
                        let lo = cur + s[cur..].partition_point(|&c| c < mc);
                        let hi = lo + s[lo..].partition_point(|&c| c <= mc);
                        if extra.is_empty() {
                            selected.extend(lo..hi);
                        } else {
                            for row in lo..hi {
                                if int_filters_match(extra, row)? {
                                    selected.push(row);
                                }
                            }
                        }
                        cur = hi;
                        if cur == row_count {
                            break;
                        }
                    }
                }
            }
            return Ok(true);
        }
        match (codes, extra) {
            (DictCodes::U8(codes), []) => {
                for (row, &c) in codes[..row_count].iter().enumerate() {
                    if mask.contains(c as usize) {
                        selected.push(row);
                    }
                }
            }
            (DictCodes::U16(codes), []) => {
                for (row, &c) in codes[..row_count].iter().enumerate() {
                    if mask.contains(c as usize) {
                        selected.push(row);
                    }
                }
            }
            (DictCodes::U32(codes), []) => {
                for (row, &c) in codes[..row_count].iter().enumerate() {
                    if mask.contains(c as usize) {
                        selected.push(row);
                    }
                }
            }
            (DictCodes::U8(codes), _) => {
                for (row, &c) in codes[..row_count].iter().enumerate() {
                    if mask.contains(c as usize) && int_filters_match(extra, row)? {
                        selected.push(row);
                    }
                }
            }
            (DictCodes::U16(codes), _) => {
                for (row, &c) in codes[..row_count].iter().enumerate() {
                    if mask.contains(c as usize) && int_filters_match(extra, row)? {
                        selected.push(row);
                    }
                }
            }
            (DictCodes::U32(codes), _) => {
                for (row, &c) in codes[..row_count].iter().enumerate() {
                    if mask.contains(c as usize) && int_filters_match(extra, row)? {
                        selected.push(row);
                    }
                }
            }
        }
        return Ok(true);
    }

    'rows: for row in 0..row_count {
        for f in &dict_filters {
            if !f.matches(row)? {
                continue 'rows;
            }
        }
        if !int_filters_match(&int_filters, row)? {
            continue 'rows;
        }
        for f in &raw_text_filters {
            if !f.matches(row)? {
                continue 'rows;
            }
        }
        selected.push(row);
    }
    Ok(true)
}

#[inline]
fn int_filters_match(filters: &[IntegerRange<'_>], row: usize) -> Result<bool> {
    for f in filters {
        if !f.matches(row)? {
            return Ok(false);
        }
    }
    Ok(true)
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

#[inline]
fn u8_offset_bounds(lower: i64, width: u64, base: i64) -> Option<(u8, u8)> {
    let lo = (i128::from(lower) - i128::from(base)).clamp(0, 256);
    let hi = (i128::from(lower) + i128::from(width) - i128::from(base)).clamp(-1, 255);
    (lo <= hi).then_some((lo as u8, hi as u8))
}

#[inline]
fn u16_offset_bounds(lower: i64, width: u64, base: i64) -> Option<(u16, u16)> {
    let lo = (i128::from(lower) - i128::from(base)).clamp(0, 65536);
    let hi = (i128::from(lower) + i128::from(width) - i128::from(base)).clamp(-1, 65535);
    (lo <= hi).then_some((lo as u16, hi as u16))
}

#[inline]
fn u32_offset_bounds(lower: i64, width: u64, base: i64) -> Option<(u32, u32)> {
    let lo = (i128::from(lower) - i128::from(base)).clamp(0, i128::from(u32::MAX) + 1);
    let hi =
        (i128::from(lower) + i128::from(width) - i128::from(base)).clamp(-1, i128::from(u32::MAX));
    (lo <= hi).then_some((lo as u32, hi as u32))
}

struct IntegerRange<'a> {
    values: Option<IntegerSlice<'a>>,
    nullable: Option<&'a ColumnVector>,
    lower: i64,
    width: u64,
}

impl IntegerRange<'_> {
    #[inline]
    fn contains(&self, value: i64) -> bool {
        // Unsigned distance expresses an inclusive interval even when it
        // crosses zero or spans the complete signed integer domain.
        value.wrapping_sub(self.lower) as u64 <= self.width
    }

    fn matches(&self, row: usize) -> Result<bool> {
        if let Some(vector) = self.nullable
            && vector.is_null(row)?
        {
            return Ok(false);
        }
        Ok(self
            .values
            .is_none_or(|slice| self.contains(integer_slice_value(slice, row))))
    }
}

fn build_integer_ranges<'a>(
    batch: &'a ColumnBatch,
    comparisons: &[(usize, Compare, i64)],
) -> Result<Option<Vec<IntegerRange<'a>>>> {
    // The caller validates every comparison before this function can return
    // an empty selection. Keep bounds local to this batch and read view.
    let mut ranges = Vec::<(usize, i64, i64)>::with_capacity(comparisons.len());
    for &(column, op, value) in comparisons {
        let (lower, upper) = match op {
            Compare::Eq => (Some(value), Some(value)),
            Compare::Lt => (Some(i64::MIN), value.checked_sub(1)),
            Compare::LtEq => (Some(i64::MIN), Some(value)),
            Compare::Gt => (value.checked_add(1), Some(i64::MAX)),
            Compare::GtEq => (Some(value), Some(i64::MAX)),
            Compare::NotEq => unreachable!("NOT EQUAL is not a contiguous range"),
        };
        let (Some(lower), Some(upper)) = (lower, upper) else {
            return Ok(None);
        };
        if let Some((_, from, to)) = ranges.iter_mut().find(|(index, ..)| *index == column) {
            *from = (*from).max(lower);
            *to = (*to).min(upper);
        } else {
            ranges.push((column, lower, upper));
        }
    }
    // Reject a disjoint batch before any filter vector is materialized.
    for (column, lower, upper) in &mut ranges {
        let vector = &batch.columns()[*column];
        let Some((minimum, maximum)) = vector.integer_bounds()? else {
            return Ok(None);
        };
        if *lower > *upper || *upper < minimum || *lower > maximum {
            return Ok(None);
        }
        if *lower <= minimum && maximum <= *upper {
            *lower = i64::MIN;
            *upper = i64::MAX;
        }
    }
    let mut filters = Vec::with_capacity(ranges.len());
    for (column, lower, upper) in ranges {
        let vector = &batch.columns()[column];
        let covered = lower == i64::MIN && upper == i64::MAX;
        let nullable = (vector.null_count() != 0).then_some(vector);
        if !covered || nullable.is_some() {
            filters.push(IntegerRange {
                values: if covered {
                    None
                } else {
                    Some(vector.integer_slice()?)
                },
                nullable,
                lower,
                width: upper.wrapping_sub(lower) as u64,
            });
        }
    }
    Ok(Some(filters))
}

fn filter_integer_ranges_into(
    batch: &ColumnBatch,
    comparisons: &[(usize, Compare, i64)],
    selected: &mut Vec<usize>,
) -> Result<()> {
    let Some(filters) = build_integer_ranges(batch, comparisons)? else {
        return Ok(());
    };
    selected.reserve(batch.row_count().min(512));
    match filters.as_slice() {
        [] => selected.extend(0..batch.row_count()),
        [
            range @ IntegerRange {
                values: Some(IntegerSlice::I64(values)),
                nullable: None,
                ..
            },
        ] => {
            for (row, &value) in values.iter().enumerate() {
                if range.contains(value) {
                    selected.push(row);
                }
            }
        }
        [
            IntegerRange {
                values: Some(IntegerSlice::U8 { base, offsets }),
                nullable: None,
                lower,
                width,
            },
        ] => {
            if let Some((lo, hi)) = u8_offset_bounds(*lower, *width, *base) {
                for (row, &off) in offsets.iter().enumerate() {
                    if off >= lo && off <= hi {
                        selected.push(row);
                    }
                }
            }
        }
        [
            IntegerRange {
                values: Some(IntegerSlice::U16 { base, offsets }),
                nullable: None,
                lower,
                width,
            },
        ] => {
            if let Some((lo, hi)) = u16_offset_bounds(*lower, *width, *base) {
                for (row, &off) in offsets.iter().enumerate() {
                    if off >= lo && off <= hi {
                        selected.push(row);
                    }
                }
            }
        }
        [
            IntegerRange {
                values: Some(IntegerSlice::U32 { base, offsets }),
                nullable: None,
                lower,
                width,
            },
        ] => {
            if let Some((lo, hi)) = u32_offset_bounds(*lower, *width, *base) {
                for (row, &off) in offsets.iter().enumerate() {
                    if off >= lo && off <= hi {
                        selected.push(row);
                    }
                }
            }
        }
        [
            IntegerRange {
                values:
                    Some(IntegerSlice::U32 {
                        base: b0,
                        offsets: o0,
                    }),
                nullable: None,
                lower: l0,
                width: w0,
            },
            IntegerRange {
                values:
                    Some(IntegerSlice::U32 {
                        base: b1,
                        offsets: o1,
                    }),
                nullable: None,
                lower: l1,
                width: w1,
            },
        ] => {
            if let (Some((lo0, hi0)), Some((lo1, hi1))) = (
                u32_offset_bounds(*l0, *w0, *b0),
                u32_offset_bounds(*l1, *w1, *b1),
            ) {
                for (row, (&x0, &x1)) in o0.iter().zip(o1.iter()).enumerate() {
                    if x0 >= lo0 && x0 <= hi0 && x1 >= lo1 && x1 <= hi1 {
                        selected.push(row);
                    }
                }
            }
        }
        [
            IntegerRange {
                values:
                    Some(IntegerSlice::U8 {
                        base: b0,
                        offsets: o0,
                    }),
                nullable: None,
                lower: l0,
                width: w0,
            },
            IntegerRange {
                values:
                    Some(IntegerSlice::U32 {
                        base: b1,
                        offsets: o1,
                    }),
                nullable: None,
                lower: l1,
                width: w1,
            },
        ] => {
            if let (Some((lo0, hi0)), Some((lo1, hi1))) = (
                u8_offset_bounds(*l0, *w0, *b0),
                u32_offset_bounds(*l1, *w1, *b1),
            ) {
                for (row, (&x0, &x1)) in o0.iter().zip(o1.iter()).enumerate() {
                    if x0 >= lo0 && x0 <= hi0 && x1 >= lo1 && x1 <= hi1 {
                        selected.push(row);
                    }
                }
            }
        }
        [
            IntegerRange {
                values:
                    Some(IntegerSlice::U32 {
                        base: b0,
                        offsets: o0,
                    }),
                nullable: None,
                lower: l0,
                width: w0,
            },
            IntegerRange {
                values:
                    Some(IntegerSlice::U8 {
                        base: b1,
                        offsets: o1,
                    }),
                nullable: None,
                lower: l1,
                width: w1,
            },
        ] => {
            if let (Some((lo0, hi0)), Some((lo1, hi1))) = (
                u32_offset_bounds(*l0, *w0, *b0),
                u8_offset_bounds(*l1, *w1, *b1),
            ) {
                for (row, (&x0, &x1)) in o0.iter().zip(o1.iter()).enumerate() {
                    if x0 >= lo0 && x0 <= hi0 && x1 >= lo1 && x1 <= hi1 {
                        selected.push(row);
                    }
                }
            }
        }
        [
            IntegerRange {
                values:
                    Some(IntegerSlice::U16 {
                        base: b0,
                        offsets: o0,
                    }),
                nullable: None,
                lower: l0,
                width: w0,
            },
            IntegerRange {
                values:
                    Some(IntegerSlice::U32 {
                        base: b1,
                        offsets: o1,
                    }),
                nullable: None,
                lower: l1,
                width: w1,
            },
        ] => {
            if let (Some((lo0, hi0)), Some((lo1, hi1))) = (
                u16_offset_bounds(*l0, *w0, *b0),
                u32_offset_bounds(*l1, *w1, *b1),
            ) {
                for (row, (&x0, &x1)) in o0.iter().zip(o1.iter()).enumerate() {
                    if x0 >= lo0 && x0 <= hi0 && x1 >= lo1 && x1 <= hi1 {
                        selected.push(row);
                    }
                }
            }
        }
        [
            IntegerRange {
                values:
                    Some(IntegerSlice::U32 {
                        base: b0,
                        offsets: o0,
                    }),
                nullable: None,
                lower: l0,
                width: w0,
            },
            IntegerRange {
                values:
                    Some(IntegerSlice::U16 {
                        base: b1,
                        offsets: o1,
                    }),
                nullable: None,
                lower: l1,
                width: w1,
            },
        ] => {
            if let (Some((lo0, hi0)), Some((lo1, hi1))) = (
                u32_offset_bounds(*l0, *w0, *b0),
                u16_offset_bounds(*l1, *w1, *b1),
            ) {
                for (row, (&x0, &x1)) in o0.iter().zip(o1.iter()).enumerate() {
                    if x0 >= lo0 && x0 <= hi0 && x1 >= lo1 && x1 <= hi1 {
                        selected.push(row);
                    }
                }
            }
        }
        [
            left @ IntegerRange {
                values: Some(IntegerSlice::I64(a)),
                nullable: None,
                ..
            },
            IntegerRange {
                values: Some(IntegerSlice::U32 { base, offsets }),
                nullable: None,
                lower,
                width,
            },
        ] => {
            if let Some((lo, hi)) = u32_offset_bounds(*lower, *width, *base) {
                for (row, (&va, &off)) in a.iter().zip(offsets.iter()).enumerate() {
                    if left.contains(va) && off >= lo && off <= hi {
                        selected.push(row);
                    }
                }
            }
        }
        [
            IntegerRange {
                values: Some(IntegerSlice::U32 { base, offsets }),
                nullable: None,
                lower,
                width,
            },
            right @ IntegerRange {
                values: Some(IntegerSlice::I64(b)),
                nullable: None,
                ..
            },
        ] => {
            if let Some((lo, hi)) = u32_offset_bounds(*lower, *width, *base) {
                for (row, (&off, &vb)) in offsets.iter().zip(b.iter()).enumerate() {
                    if off >= lo && off <= hi && right.contains(vb) {
                        selected.push(row);
                    }
                }
            }
        }
        [
            left @ IntegerRange {
                values: Some(IntegerSlice::I64(a)),
                nullable: None,
                ..
            },
            right @ IntegerRange {
                values: Some(IntegerSlice::I64(b)),
                nullable: None,
                ..
            },
        ] => {
            for (row, (&va, &vb)) in a.iter().zip(b.iter()).enumerate() {
                if left.contains(va) && right.contains(vb) {
                    selected.push(row);
                }
            }
        }
        [
            IntegerRange {
                values: Some(IntegerSlice::U8 { base, offsets }),
                nullable: None,
                lower,
                width,
            },
            right @ IntegerRange {
                values: Some(IntegerSlice::I64(b)),
                nullable: None,
                ..
            },
        ] => {
            if let Some((lo, hi)) = u8_offset_bounds(*lower, *width, *base) {
                for (row, (&off, &vb)) in offsets.iter().zip(b.iter()).enumerate() {
                    if off >= lo && off <= hi && right.contains(vb) {
                        selected.push(row);
                    }
                }
            }
        }
        [
            left @ IntegerRange {
                values: Some(IntegerSlice::I64(a)),
                nullable: None,
                ..
            },
            IntegerRange {
                values: Some(IntegerSlice::U8 { base, offsets }),
                nullable: None,
                lower,
                width,
            },
        ] => {
            if let Some((lo, hi)) = u8_offset_bounds(*lower, *width, *base) {
                for (row, (&va, &off)) in a.iter().zip(offsets.iter()).enumerate() {
                    if left.contains(va) && off >= lo && off <= hi {
                        selected.push(row);
                    }
                }
            }
        }
        _ => {
            'rows: for row in 0..batch.row_count() {
                for range in &filters {
                    if !range.matches(row)? {
                        continue 'rows;
                    }
                }
                selected.push(row);
            }
        }
    }
    Ok(())
}

/// Evaluate a bound physical row without building a one-row column batch.
/// The caller validates predicate types against the schema before this call.
pub fn matches_row(row: &[Value], predicate: Option<&Predicate>) -> Result<bool> {
    fn evaluate_row(row: &[Value], predicate: &Predicate, depth: usize) -> Result<Truth> {
        if depth > 64 {
            return Err(Error::Invalid("predicate exceeds 64 levels".into()));
        }
        Ok(match predicate {
            Predicate::Compare { column, op, value } => {
                if matches!(value, Value::Float(v) if !v.is_finite()) {
                    return Err(Error::Unsupported("nonfinite float query semantics".into()));
                }
                let actual = row
                    .get(*column)
                    .ok_or_else(|| Error::Invalid("filter column out of bounds".into()))?;
                compare(actual, *op, value)?
            }
            Predicate::IsNull { column, negated } => {
                let value = row
                    .get(*column)
                    .ok_or_else(|| Error::Invalid("filter column out of bounds".into()))?;
                if matches!(value, Value::Null) != *negated {
                    Truth::True
                } else {
                    Truth::False
                }
            }
            Predicate::Not(inner) => evaluate_row(row, inner, depth + 1)?.negate(),
            Predicate::And(left, right) => {
                let a = evaluate_row(row, left, depth + 1)?;
                let b = evaluate_row(row, right, depth + 1)?;
                a.and(b)
            }
            Predicate::Or(left, right) => {
                let a = evaluate_row(row, left, depth + 1)?;
                let b = evaluate_row(row, right, depth + 1)?;
                a.or(b)
            }
        })
    }
    Ok(match predicate {
        None => true,
        Some(p) => evaluate_row(row, p, 0)? == Truth::True,
    })
}

fn evaluate(batch: &ColumnBatch, predicate: &Predicate, depth: usize) -> Result<Vec<Truth>> {
    if depth > 64 {
        return Err(Error::Invalid("predicate exceeds 64 levels".into()));
    }
    match predicate {
        Predicate::Compare { column, op, value } => {
            if matches!(value, Value::Float(v) if !v.is_finite()) {
                return Err(Error::Unsupported("nonfinite float query semantics".into()));
            }
            let vector = batch
                .columns()
                .get(*column)
                .ok_or_else(|| Error::Invalid("filter column out of bounds".into()))?;
            if value.data_type().is_some_and(|t| t != vector.data_type()) {
                return Err(Error::Invalid("filter comparison type mismatch".into()));
            }
            if matches!(value, Value::Null) {
                return Ok(vec![Truth::Unknown; batch.row_count()]);
            }
            if let Value::Integer(expected) = value {
                return vector
                    .integer_values()?
                    .iter()
                    .enumerate()
                    .map(|(row, actual)| {
                        Ok(if vector.is_null(row)? {
                            Truth::Unknown
                        } else {
                            ordered_truth(actual.cmp(expected), *op)
                        })
                    })
                    .collect();
            }
            if let Value::Text(expected) = value {
                return (0..batch.row_count())
                    .map(|row| {
                        Ok(vector.text_str(row)?.map_or(Truth::Unknown, |actual| {
                            ordered_truth(actual.cmp(expected.as_str()), *op)
                        }))
                    })
                    .collect();
            }
            (0..batch.row_count())
                .map(|i| compare(&vector.value(i)?, *op, value))
                .collect()
        }
        Predicate::IsNull { column, negated } => {
            let vector = batch
                .columns()
                .get(*column)
                .ok_or_else(|| Error::Invalid("filter column out of bounds".into()))?;
            (0..batch.row_count())
                .map(|i| {
                    Ok(if vector.is_null(i)? != *negated {
                        Truth::True
                    } else {
                        Truth::False
                    })
                })
                .collect()
        }
        Predicate::Not(value) => Ok(evaluate(batch, value, depth + 1)?
            .into_iter()
            .map(Truth::negate)
            .collect()),
        Predicate::And(a, b) | Predicate::Or(a, b) => {
            let left = evaluate(batch, a, depth + 1)?;
            let right = evaluate(batch, b, depth + 1)?;
            Ok(left
                .into_iter()
                .zip(right)
                .map(|(a, b)| {
                    if matches!(predicate, Predicate::And(..)) {
                        a.and(b)
                    } else {
                        a.or(b)
                    }
                })
                .collect())
        }
    }
}

fn compare(left: &Value, op: Compare, right: &Value) -> Result<Truth> {
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(Truth::Unknown);
    }
    let order = match (left, right) {
        (Value::Integer(a), Value::Integer(b)) => a.cmp(b),
        (Value::Boolean(a), Value::Boolean(b)) => a.cmp(b),
        (Value::Text(a), Value::Text(b)) => a.cmp(b),
        (Value::Blob(a), Value::Blob(b)) => a.cmp(b),
        (Value::Float(a), Value::Float(b)) if a.is_finite() && b.is_finite() => {
            a.partial_cmp(b).expect("finite floats")
        }
        (Value::Float(_), Value::Float(_)) => {
            return Err(Error::Unsupported("nonfinite float query semantics".into()));
        }
        _ => return Err(Error::Invalid("comparison type mismatch".into())),
    };
    Ok(ordered_truth(order, op))
}
pub(crate) fn ordered_truth(order: Ordering, op: Compare) -> Truth {
    let value = match op {
        Compare::Eq => order == Ordering::Equal,
        Compare::NotEq => order != Ordering::Equal,
        Compare::Lt => order == Ordering::Less,
        Compare::LtEq => order != Ordering::Greater,
        Compare::Gt => order == Ordering::Greater,
        Compare::GtEq => order != Ordering::Less,
    };
    if value { Truth::True } else { Truth::False }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendb_common::DataType;
    #[test]
    fn borrowed_text_filter_matches_scalar_null_and_unicode_comparisons() {
        let rows = [
            Value::Null,
            Value::Text("a".into()),
            Value::Text("b".into()),
            Value::Text("é".into()),
            Value::Text("e\u{301}".into()),
            Value::Text("😀".into()),
        ]
        .into_iter()
        .map(|value| vec![value])
        .collect::<Vec<_>>();
        let batch = ColumnBatch::from_rows(&[DataType::Text], &rows).unwrap();
        for op in [
            Compare::Eq,
            Compare::NotEq,
            Compare::Lt,
            Compare::LtEq,
            Compare::Gt,
            Compare::GtEq,
        ] {
            for value in [
                Value::Null,
                Value::Text("b".into()),
                Value::Text("é".into()),
            ] {
                let wanted = rows
                    .iter()
                    .enumerate()
                    .filter_map(|(index, row)| {
                        (compare(&row[0], op, &value).unwrap() == Truth::True).then_some(index)
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    filter(
                        &batch,
                        Some(&Predicate::Compare {
                            column: 0,
                            op,
                            value
                        })
                    )
                    .unwrap(),
                    wanted
                );
            }
        }
    }
    #[test]
    fn sql_three_valued_truth_tables() {
        use Truth::*;
        let values = [True, False, Unknown];
        let and = [
            [True, False, Unknown],
            [False, False, False],
            [Unknown, False, Unknown],
        ];
        let or = [
            [True, True, True],
            [True, False, Unknown],
            [True, Unknown, Unknown],
        ];
        for (i, a) in values.iter().enumerate() {
            for (j, b) in values.iter().enumerate() {
                assert_eq!(a.and(*b), and[i][j]);
                assert_eq!(a.or(*b), or[i][j]);
            }
        }
        assert_eq!(Unknown.negate(), Unknown);
    }
    #[test]
    fn where_keeps_only_true_and_combines_null_predicates() {
        let rows = vec![
            vec![Value::Integer(1)],
            vec![Value::Null],
            vec![Value::Integer(3)],
        ];
        let batch = ColumnBatch::from_rows(&[DataType::Integer], &rows).unwrap();
        let predicate = Predicate::Compare {
            column: 0,
            op: Compare::Gt,
            value: Value::Integer(1),
        };
        assert_eq!(filter(&batch, Some(&predicate)).unwrap(), vec![2]);
        let predicate = Predicate::Or(
            Box::new(predicate),
            Box::new(Predicate::IsNull {
                column: 0,
                negated: false,
            }),
        );
        assert_eq!(filter(&batch, Some(&predicate)).unwrap(), vec![1, 2]);
        assert!(
            filter(
                &batch,
                Some(&Predicate::Compare {
                    column: 0,
                    op: Compare::Eq,
                    value: Value::Null
                })
            )
            .unwrap()
            .is_empty()
        );
    }
}

#[cfg(test)]
mod selected_integer_tests {
    use super::*;
    use opendb_common::DataType;
    #[test]
    fn direct_integer_selection_preserves_nulls_extremes_and_eager_errors() {
        for nullable in [false, true] {
            let mut rows = [i64::MIN, -129, -128, -1, 0, 127, 128, i64::MAX]
                .into_iter()
                .map(|v| vec![Value::Integer(v)])
                .collect::<Vec<_>>();
            if nullable {
                rows.insert(3, vec![Value::Null]);
            }
            let batch = ColumnBatch::from_rows(&[DataType::Integer], &rows).unwrap();
            for expected in [i64::MIN, -1, 0, i64::MAX] {
                for op in [
                    Compare::Eq,
                    Compare::NotEq,
                    Compare::Lt,
                    Compare::LtEq,
                    Compare::Gt,
                    Compare::GtEq,
                ] {
                    let value = Value::Integer(expected);
                    let wanted = rows
                        .iter()
                        .enumerate()
                        .filter_map(|(row, values)| {
                            (compare(&values[0], op, &value).unwrap() == Truth::True).then_some(row)
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(
                        filter(
                            &batch,
                            Some(&Predicate::Compare {
                                column: 0,
                                op,
                                value
                            })
                        )
                        .unwrap(),
                        wanted
                    );
                }
            }
            let false_left = Predicate::Compare {
                column: 0,
                op: Compare::Lt,
                value: Value::Integer(i64::MIN),
            };
            let bad_right = Predicate::IsNull {
                column: 99,
                negated: false,
            };
            assert!(
                filter(
                    &batch,
                    Some(&Predicate::And(Box::new(false_left), Box::new(bad_right)))
                )
                .is_err()
            );
        }
        let batch = ColumnBatch::from_rows(&[DataType::Text], &[]).unwrap();
        assert!(
            filter(
                &batch,
                Some(&Predicate::Compare {
                    column: 0,
                    op: Compare::Eq,
                    value: Value::Integer(0)
                })
            )
            .is_err()
        );
    }
}

#[cfg(test)]
mod row_filter_tests {
    use super::*;
    use opendb_common::DataType;
    #[test]
    fn row_filter_matches_batch_three_valued_logic_and_eager_errors() {
        let rows = vec![
            vec![Value::Null, Value::Text("é".into())],
            vec![Value::Integer(1), Value::Null],
            vec![Value::Integer(3), Value::Text("😀".into())],
        ];
        let batch = ColumnBatch::from_rows(&[DataType::Integer, DataType::Text], &rows).unwrap();
        let a = Predicate::Compare {
            column: 0,
            op: Compare::Gt,
            value: Value::Integer(1),
        };
        let b = Predicate::IsNull {
            column: 1,
            negated: false,
        };
        for p in [
            a.clone(),
            Predicate::And(Box::new(a.clone()), Box::new(b.clone())),
            Predicate::Or(Box::new(a.clone()), Box::new(b)),
            Predicate::Not(Box::new(a)),
        ] {
            let want = filter(&batch, Some(&p)).unwrap();
            let actual = rows
                .iter()
                .enumerate()
                .filter_map(|(i, row)| matches_row(row, Some(&p)).unwrap().then_some(i))
                .collect::<Vec<_>>();
            assert_eq!(actual, want);
        }
        let p = Predicate::And(
            Box::new(Predicate::Compare {
                column: 0,
                op: Compare::Lt,
                value: Value::Integer(0),
            }),
            Box::new(Predicate::IsNull {
                column: 99,
                negated: false,
            }),
        );
        assert!(matches_row(&rows[1], Some(&p)).is_err());
    }
}

#[cfg(test)]
mod bounds_tests {
    use super::*;
    use opendb_common::DataType;
    #[test]
    fn combined_window_respects_nulls_and_cached_bounds() {
        let rows = [
            (Value::Integer(7), Value::Integer(i64::MIN)),
            (Value::Integer(7), Value::Integer(-2)),
            (Value::Integer(5), Value::Integer(0)),
            (Value::Integer(7), Value::Integer(1)),
            (Value::Integer(7), Value::Integer(2)),
            (Value::Integer(7), Value::Null),
            (Value::Null, Value::Integer(1)),
            (Value::Integer(7), Value::Integer(i64::MAX)),
        ]
        .map(|(site, time)| vec![site, time]);
        let batch = ColumnBatch::from_rows(&[DataType::Integer; 2], &rows).unwrap();
        let p = |column, op, value| Predicate::Compare {
            column,
            op,
            value: Value::Integer(value),
        };
        let site = p(0, Compare::Eq, 7);
        let early = p(1, Compare::GtEq, -2);
        let late = p(1, Compare::Lt, 2);
        let predicate = Predicate::And(
            Box::new(late),
            Box::new(Predicate::And(Box::new(site), Box::new(early))),
        );
        let cached = batch.cache_compacted().unwrap();
        for batch in [&batch, &cached] {
            assert_eq!(filter(batch, Some(&predicate)).unwrap(), [1, 3]);
        }
    }

    #[test]
    fn conjunction_bounds_match_eager_for_disjoint_ranges_nulls_and_extremes() {
        for rows in [
            vec![],
            vec![vec![Value::Null]],
            vec![vec![Value::Integer(0)]],
            vec![
                vec![Value::Integer(i64::MIN)],
                vec![Value::Integer(-1)],
                vec![Value::Null],
                vec![Value::Integer(i64::MAX)],
            ],
        ] {
            let batch = ColumnBatch::from_rows(&[DataType::Integer], &rows).unwrap();
            for expected in [i64::MIN, -2, -1, 0, 1, i64::MAX] {
                for op in [
                    Compare::Eq,
                    Compare::NotEq,
                    Compare::Lt,
                    Compare::LtEq,
                    Compare::Gt,
                    Compare::GtEq,
                ] {
                    let predicate = Predicate::And(
                        Box::new(Predicate::Compare {
                            column: 0,
                            op,
                            value: Value::Integer(expected),
                        }),
                        Box::new(Predicate::Compare {
                            column: 0,
                            op: Compare::GtEq,
                            value: Value::Integer(i64::MIN),
                        }),
                    );
                    let wanted = evaluate(&batch, &predicate, 0)
                        .unwrap()
                        .into_iter()
                        .enumerate()
                        .filter_map(|(i, t)| (t == Truth::True).then_some(i))
                        .collect::<Vec<_>>();
                    assert_eq!(filter(&batch, Some(&predicate)).unwrap(), wanted);
                }
            }
        }
    }
    #[test]
    fn integer_conjunction_matches_eager_truths_and_validates_excluded_operands() {
        let rows = [i64::MIN, -1, 0, 1, i64::MAX]
            .into_iter()
            .flat_map(|a| {
                [Value::Null, Value::Integer(a)]
                    .into_iter()
                    .map(move |b| vec![Value::Integer(a), b])
            })
            .collect::<Vec<_>>();
        let batch = ColumnBatch::from_rows(&[DataType::Integer; 2], &rows).unwrap();
        for op in [
            Compare::Eq,
            Compare::NotEq,
            Compare::Lt,
            Compare::LtEq,
            Compare::Gt,
            Compare::GtEq,
        ] {
            let p = Predicate::And(
                Box::new(Predicate::Compare {
                    column: 0,
                    op,
                    value: Value::Integer(0),
                }),
                Box::new(Predicate::And(
                    Box::new(Predicate::Compare {
                        column: 1,
                        op: Compare::GtEq,
                        value: Value::Integer(i64::MIN),
                    }),
                    Box::new(Predicate::Compare {
                        column: 1,
                        op: Compare::Lt,
                        value: Value::Integer(i64::MAX),
                    }),
                )),
            );
            let eager = evaluate(&batch, &p, 0)
                .unwrap()
                .into_iter()
                .enumerate()
                .filter_map(|(i, t)| (t == Truth::True).then_some(i))
                .collect::<Vec<_>>();
            assert_eq!(filter(&batch, Some(&p)).unwrap(), eager);
        }
        for rows in [
            vec![],
            vec![vec![Value::Integer(0), Value::Text("x".into())]],
        ] {
            let batch =
                ColumnBatch::from_rows(&[DataType::Integer, DataType::Text], &rows).unwrap();
            for column in [1, 99] {
                let p = Predicate::And(
                    Box::new(Predicate::Compare {
                        column: 0,
                        op: Compare::Lt,
                        value: Value::Integer(i64::MIN),
                    }),
                    Box::new(Predicate::Compare {
                        column,
                        op: Compare::Eq,
                        value: Value::Integer(7),
                    }),
                );
                assert!(filter(&batch, Some(&p)).is_err());
            }
        }
    }
    #[test]
    fn equality_bounds_match_row_reference_for_nulls_extremes_and_do_not_hide_type_errors() {
        for rows in [
            vec![],
            vec![vec![Value::Null]],
            vec![
                vec![Value::Integer(i64::MIN)],
                vec![Value::Null],
                vec![Value::Integer(-9)],
                vec![Value::Integer(i64::MAX)],
            ],
        ] {
            let batch = ColumnBatch::from_rows(&[DataType::Integer], &rows).unwrap();
            for expected in [i64::MIN, -10, -9, 0, i64::MAX] {
                let predicate = Predicate::Compare {
                    column: 0,
                    op: Compare::Eq,
                    value: Value::Integer(expected),
                };
                let wanted = rows
                    .iter()
                    .enumerate()
                    .filter_map(|(i, row)| matches_row(row, Some(&predicate)).unwrap().then_some(i))
                    .collect::<Vec<_>>();
                assert_eq!(filter(&batch, Some(&predicate)).unwrap(), wanted);
            }
        }
        let batch = ColumnBatch::from_rows(&[DataType::Text], &[]).unwrap();
        assert!(
            filter(
                &batch,
                Some(&Predicate::Compare {
                    column: 0,
                    op: Compare::Eq,
                    value: Value::Integer(999)
                })
            )
            .is_err()
        );
    }

    #[test]
    fn text_zone_maps_never_false_negative_across_all_ops() {
        use opendb_column::compute_text_zone_maps;
        let long_a = "a".repeat(24) + "b";
        let long_z = "a".repeat(24) + "y";
        let long_other = "b".repeat(30);
        let batches = vec![
            vec![vec![Value::Null], vec![Value::Null]],
            vec![vec![Value::Text("".into())], vec![Value::Text("".into())]],
            vec![
                vec![Value::Text("exact".into())],
                vec![Value::Text("exact".into())],
            ],
            vec![
                vec![Value::Text("alpha".into())],
                vec![Value::Null],
                vec![Value::Text("gamma".into())],
            ],
            vec![
                vec![Value::Text(long_a.clone())],
                vec![Value::Text(long_z.clone())],
                vec![Value::Text(long_other.clone())],
            ],
            vec![
                vec![Value::Text(long_a.clone())],
                vec![Value::Null],
                vec![Value::Text(long_z.clone())],
            ],
        ];
        let probes: Vec<String> = vec![
            "".into(),
            "0".into(),
            "a".into(),
            "alpha".into(),
            "beta".into(),
            "exact".into(),
            "gamma".into(),
            "z".into(),
            "a".repeat(24),
            "a".repeat(24) + "a",
            long_a.clone(),
            "a".repeat(24) + "m",
            long_z.clone(),
            "a".repeat(24) + "z",
            "a".repeat(23) + "b",
            long_other.clone(),
            "b".repeat(23) + "c",
        ];
        let ops = [
            Compare::Eq,
            Compare::NotEq,
            Compare::Lt,
            Compare::LtEq,
            Compare::Gt,
            Compare::GtEq,
        ];
        for rows in &batches {
            let batch = ColumnBatch::from_rows(&[DataType::Text], rows).unwrap();
            let tzms = compute_text_zone_maps(&batch).unwrap();
            for probe in &probes {
                for op in ops {
                    let pred = Predicate::Compare {
                        column: 0,
                        op,
                        value: Value::Text(probe.clone()),
                    };
                    let matched = filter(&batch, Some(&pred)).unwrap();
                    let kept = zone_maps_match_all(&[], &tzms, &pred);
                    if !matched.is_empty() {
                        assert!(
                            kept,
                            "false negative for op={op:?} probe={probe:?} rows={rows:?} tzm={tzms:?}"
                        );
                    }
                }
            }
            for negated in [false, true] {
                let pred = Predicate::IsNull { column: 0, negated };
                let matched = filter(&batch, Some(&pred)).unwrap();
                let kept = zone_maps_match_all(&[], &tzms, &pred);
                if !matched.is_empty() {
                    assert!(kept, "false negative on IsNull({negated})");
                }
            }
        }

        // Strict pruning spot checks.
        let single_batch = ColumnBatch::from_rows(
            &[DataType::Text],
            &[
                vec![Value::Text("exact".into())],
                vec![Value::Text("exact".into())],
            ],
        )
        .unwrap();
        let single_tzm = compute_text_zone_maps(&single_batch).unwrap();
        assert!(!zone_maps_match_all(
            &[],
            &single_tzm,
            &Predicate::Compare {
                column: 0,
                op: Compare::NotEq,
                value: Value::Text("exact".into()),
            }
        ));
        assert!(!zone_maps_match_all(
            &[],
            &single_tzm,
            &Predicate::IsNull {
                column: 0,
                negated: false,
            }
        ));
        assert!(!zone_maps_match_all(
            &[],
            &single_tzm,
            &Predicate::Compare {
                column: 0,
                op: Compare::Eq,
                value: Value::Text("other".into()),
            }
        ));
        let null_batch = ColumnBatch::from_rows(&[DataType::Text], &[vec![Value::Null]]).unwrap();
        let null_tzm = compute_text_zone_maps(&null_batch).unwrap();
        assert!(!zone_maps_match_all(
            &[],
            &null_tzm,
            &Predicate::IsNull {
                column: 0,
                negated: true,
            }
        ));
    }
}

#[cfg(test)]
mod dict_and_residual_tests {
    use super::*;
    use opendb_common::DataType;

    #[test]
    fn text_dict_eq_and_in_conjunctions_match_eager_evaluate() {
        let make_rows = |nullable: bool| -> Vec<Vec<Value>> {
            (0..200)
                .map(|i| {
                    let host = if nullable && i % 19 == 0 {
                        Value::Null
                    } else {
                        Value::Text(format!("host_{}", i % 40))
                    };
                    let time = if nullable && i % 23 == 0 {
                        Value::Null
                    } else {
                        Value::Integer(1000 + (i as i64) * 10)
                    };
                    vec![host, time]
                })
                .collect()
        };
        let build_or_eq = |hosts: &[&str], include_null: bool| -> Predicate {
            let mut terms: Vec<Predicate> = hosts
                .iter()
                .map(|h| Predicate::Compare {
                    column: 0,
                    op: Compare::Eq,
                    value: Value::Text((*h).into()),
                })
                .collect();
            if include_null {
                terms.push(Predicate::Compare {
                    column: 0,
                    op: Compare::Eq,
                    value: Value::Null,
                });
            }
            while terms.len() > 1 {
                let mut next = Vec::new();
                let mut it = terms.into_iter();
                while let Some(a) = it.next() {
                    if let Some(b) = it.next() {
                        next.push(Predicate::Or(Box::new(a), Box::new(b)));
                    } else {
                        next.push(a);
                    }
                }
                terms = next;
            }
            terms.pop().unwrap()
        };

        for nullable in [false, true] {
            let rows = make_rows(nullable);
            let plain =
                ColumnBatch::from_rows(&[DataType::Text, DataType::Integer], &rows).unwrap();
            let decoded =
                ColumnBatch::decode_projected_analytics(&plain.encode().unwrap(), &[]).unwrap();
            let arena_compacted = plain.cache_compacted_analytics().unwrap();

            let many_hosts: Vec<String> = (0..32).map(|k| format!("host_{k}")).collect();
            let many_refs: Vec<&str> = many_hosts.iter().map(String::as_str).collect();
            let all_hosts: Vec<String> = (0..40).map(|k| format!("host_{k}")).collect();
            let all_refs: Vec<&str> = all_hosts.iter().map(String::as_str).collect();

            let preds = vec![
                build_or_eq(&["host_7"], false),
                build_or_eq(&["host_7"], true),
                build_or_eq(&["missing_host"], false),
                build_or_eq(&many_refs, false),
                build_or_eq(&all_refs, false),
                Predicate::And(
                    Box::new(build_or_eq(&many_refs, true)),
                    Box::new(Predicate::And(
                        Box::new(Predicate::Compare {
                            column: 1,
                            op: Compare::GtEq,
                            value: Value::Integer(1200),
                        }),
                        Box::new(Predicate::Compare {
                            column: 1,
                            op: Compare::Lt,
                            value: Value::Integer(2400),
                        }),
                    )),
                ),
                Predicate::And(
                    Box::new(build_or_eq(&["host_3"], false)),
                    Box::new(Predicate::And(
                        Box::new(Predicate::Compare {
                            column: 1,
                            op: Compare::GtEq,
                            value: Value::Integer(i64::MIN),
                        }),
                        Box::new(Predicate::Compare {
                            column: 1,
                            op: Compare::LtEq,
                            value: Value::Integer(i64::MAX),
                        }),
                    )),
                ),
            ];
            for batch in [&plain, &decoded, &arena_compacted] {
                for p in &preds {
                    let expected: Vec<usize> = evaluate(batch, p, 0)
                        .unwrap()
                        .into_iter()
                        .enumerate()
                        .filter_map(|(i, t)| (t == Truth::True).then_some(i))
                        .collect();
                    assert_eq!(filter(batch, Some(p)).unwrap(), expected);
                }
            }

            // Eager error checks: type mismatch and out-of-bounds must still fail on disjoint batch.
            let bad_type = Predicate::And(
                Box::new(build_or_eq(&["missing_host"], false)),
                Box::new(Predicate::Compare {
                    column: 0,
                    op: Compare::Gt,
                    value: Value::Integer(5),
                }),
            );
            assert!(filter(&decoded, Some(&bad_type)).is_err());
            let oob_col = Predicate::And(
                Box::new(build_or_eq(&["missing_host"], false)),
                Box::new(Predicate::Compare {
                    column: 99,
                    op: Compare::Eq,
                    value: Value::Integer(5),
                }),
            );
            assert!(filter(&decoded, Some(&oob_col)).is_err());
        }
    }

    #[test]
    fn residual_predicate_for_segment_preserves_exact_semantics() {
        use opendb_column::{compute_text_zone_maps, compute_zone_maps};
        let rows = (0..100)
            .map(|i| {
                vec![
                    Value::Integer(1000 + i * 10),
                    Value::Text(format!("h{}", i % 5)),
                ]
            })
            .collect::<Vec<_>>();
        let batch = ColumnBatch::from_rows(&[DataType::Integer, DataType::Text], &rows).unwrap();
        let zms = compute_zone_maps(&batch).unwrap();
        let tzms = compute_text_zone_maps(&batch).unwrap();

        let p_in = Predicate::And(
            Box::new(Predicate::Compare {
                column: 0,
                op: Compare::GtEq,
                value: Value::Integer(1000),
            }),
            Box::new(Predicate::Compare {
                column: 0,
                op: Compare::Lt,
                value: Value::Integer(5000),
            }),
        );
        assert!(residual_predicate_for_segment(&zms, &tzms, &p_in).is_none());

        let p_mixed = Predicate::And(
            Box::new(Predicate::Compare {
                column: 1,
                op: Compare::Eq,
                value: Value::Text("h2".into()),
            }),
            Box::new(p_in.clone()),
        );
        let res = residual_predicate_for_segment(&zms, &tzms, &p_mixed).unwrap();
        assert_eq!(
            filter(&batch, Some(&res)).unwrap(),
            filter(&batch, Some(&p_mixed)).unwrap()
        );

        let p_boundary = Predicate::And(
            Box::new(Predicate::Compare {
                column: 0,
                op: Compare::GtEq,
                value: Value::Integer(1200),
            }),
            Box::new(Predicate::Compare {
                column: 0,
                op: Compare::Lt,
                value: Value::Integer(1800),
            }),
        );
        let res_b = residual_predicate_for_segment(&zms, &tzms, &p_boundary).unwrap();
        assert_eq!(
            filter(&batch, Some(&res_b)).unwrap(),
            filter(&batch, Some(&p_boundary)).unwrap()
        );

        let null_batch = ColumnBatch::from_rows(
            &[DataType::Integer, DataType::Text],
            &[vec![Value::Null, Value::Null]],
        )
        .unwrap();
        let nzms = compute_zone_maps(&null_batch).unwrap();
        let ntzms = compute_text_zone_maps(&null_batch).unwrap();
        let p_notnull = Predicate::IsNull {
            column: 0,
            negated: true,
        };
        assert!(!zone_maps_always_true(&nzms, &ntzms, &p_notnull));
        let p_isnull = Predicate::IsNull {
            column: 0,
            negated: false,
        };
        assert!(zone_maps_always_true(&nzms, &ntzms, &p_isnull));
    }

    #[test]
    fn opt14_sorted_dict_and_sorted_codes_filter_matches_scalar() {
        let mut rows = Vec::with_capacity(1200);
        let mut codes = Vec::with_capacity(1200);
        let mut ints = Vec::with_capacity(1200);
        let mut arena = String::new();
        let mut offsets = vec![0u32];
        for h in 0..300usize {
            let s = format!("host_{h:04}");
            arena.push_str(&s);
            offsets.push(arena.len() as u32);
            for r in 0..4usize {
                let v = (r as i64) * 100 + (h as i64);
                rows.push(vec![Value::Text(s.clone()), Value::Integer(v)]);
                codes.push(h as u16);
                ints.push(v);
            }
        }
        let batch = ColumnBatch::from_rows(&[DataType::Text, DataType::Integer], &rows).unwrap();
        let analytics = ColumnBatch::from_vectors(
            vec![
                ColumnVector::from_arena_dict_u16(
                    std::sync::Arc::from(arena),
                    offsets,
                    codes,
                    true,
                    true,
                )
                .unwrap(),
                ColumnVector::from_integers(ints),
            ],
            1200,
        )
        .unwrap();
        assert!(analytics.columns()[0].dict_is_sorted());
        assert!(analytics.columns()[0].dict_codes_sorted());

        let pred_single = Predicate::And(
            Box::new(Predicate::Compare {
                column: 0,
                op: Compare::Eq,
                value: Value::Text("host_0173".into()),
            }),
            Box::new(Predicate::Compare {
                column: 1,
                op: Compare::GtEq,
                value: Value::Integer(200),
            }),
        );
        assert_eq!(
            filter(&analytics, Some(&pred_single)).unwrap(),
            filter(&batch, Some(&pred_single)).unwrap()
        );

        let pred_multi = Predicate::And(
            Box::new(Predicate::Or(
                Box::new(Predicate::Compare {
                    column: 0,
                    op: Compare::Eq,
                    value: Value::Text("host_0005".into()),
                }),
                Box::new(Predicate::Compare {
                    column: 0,
                    op: Compare::Eq,
                    value: Value::Text("host_0250".into()),
                }),
            )),
            Box::new(Predicate::Compare {
                column: 1,
                op: Compare::Lt,
                value: Value::Integer(500),
            }),
        );
        assert_eq!(
            filter(&analytics, Some(&pred_multi)).unwrap(),
            filter(&batch, Some(&pred_multi)).unwrap()
        );
    }
}
