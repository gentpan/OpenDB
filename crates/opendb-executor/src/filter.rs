use opendb_column::{ColumnBatch, ColumnVector};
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

pub fn filter(batch: &ColumnBatch, predicate: Option<&Predicate>) -> Result<Vec<usize>> {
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
                return Ok(Vec::new());
            }
        }
        let values = vector
            .integer_values()
            .map_err(|_| Error::Invalid("filter comparison type mismatch".into()))?;
        let mut selected = Vec::new();
        if vector.null_count() == 0 {
            for (row, actual) in values.iter().enumerate() {
                if ordered_truth(actual.cmp(expected), *op) == Truth::True {
                    selected.push(row);
                }
            }
        } else {
            for (row, actual) in values.iter().enumerate() {
                if !vector.is_null(row)? && ordered_truth(actual.cmp(expected), *op) == Truth::True
                {
                    selected.push(row);
                }
            }
        }
        return Ok(selected);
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
            let types = batch
                .columns()
                .iter()
                .map(|v| v.data_type())
                .collect::<Vec<_>>();
            validate_predicate(&types, Some(p))?;
            if comparisons
                .iter()
                .all(|(_, op, _)| !matches!(op, Compare::NotEq))
            {
                return filter_integer_ranges(batch, &comparisons);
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
                    return Ok(Vec::new());
                }
            }
            let columns = comparisons
                .iter()
                .map(|(column, op, value)| {
                    let vector = &batch.columns()[*column];
                    Ok((
                        vector,
                        vector.integer_values()?,
                        vector.null_count() == 0,
                        *op,
                        *value,
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            let mut selected = Vec::new();
            'rows: for row in 0..batch.row_count() {
                for (vector, values, nonnull, op, expected) in &columns {
                    if (!nonnull && vector.is_null(row)?)
                        || ordered_truth(values[row].cmp(expected), *op) != Truth::True
                    {
                        continue 'rows;
                    }
                }
                selected.push(row);
            }
            return Ok(selected);
        }
    }
    match predicate {
        None => Ok((0..batch.row_count()).collect()),
        Some(predicate) => Ok(evaluate(batch, predicate, 0)?
            .into_iter()
            .enumerate()
            .filter_map(|(index, truth)| (truth == Truth::True).then_some(index))
            .collect()),
    }
}

struct IntegerRange<'a> {
    values: Option<&'a [i64]>,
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
        Ok(self.values.is_none_or(|values| self.contains(values[row])))
    }
}

fn filter_integer_ranges(
    batch: &ColumnBatch,
    comparisons: &[(usize, Compare, i64)],
) -> Result<Vec<usize>> {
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
            return Ok(Vec::new());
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
            return Ok(Vec::new());
        };
        if *lower > *upper || *upper < minimum || *lower > maximum {
            return Ok(Vec::new());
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
                    Some(vector.integer_values()?)
                },
                nullable,
                lower,
                width: upper.wrapping_sub(lower) as u64,
            });
        }
    }
    let mut selected = Vec::new();
    match filters.as_slice() {
        [] => return Ok((0..batch.row_count()).collect()),
        [
            range @ IntegerRange {
                values: Some(values),
                nullable: None,
                ..
            },
        ] => {
            selected.extend(
                values
                    .iter()
                    .enumerate()
                    .filter_map(|(row, &value)| range.contains(value).then_some(row)),
            );
        }
        [
            left @ IntegerRange {
                values: Some(a),
                nullable: None,
                ..
            },
            right @ IntegerRange {
                values: Some(b),
                nullable: None,
                ..
            },
        ] => {
            selected.extend(
                a.iter()
                    .zip(b.iter())
                    .enumerate()
                    .filter_map(|(row, (&a, &b))| {
                        (left.contains(a) && right.contains(b)).then_some(row)
                    }),
            );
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
    Ok(selected)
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
                        Ok(vector.text_value(row)?.map_or(Truth::Unknown, |actual| {
                            ordered_truth(actual.as_ref().cmp(expected.as_str()), *op)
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
}
