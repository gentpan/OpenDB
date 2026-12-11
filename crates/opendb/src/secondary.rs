//! Bounded secondary range cursors used by native SQL scans and aggregates.
use crate::{transaction::View, *};
use opendb_executor::Predicate;
use opendb_index::{ByteBTree, ByteRangeCursor};
use opendb_planner::{SecondaryAccess, SecondaryPlanStorage};
use std::ops::Bound;

struct LegacyCursorState {
    entries: Table,
    range: crate::relational::index::IndexRange,
    buffered: std::vec::IntoIter<(i64, RecordId)>,
    head: Option<opendb_row::RecordId>,
    last: i64,
    checkpoint: Option<opendb_row::RecordId>,
    power: u64,
    length: u64,
    done: bool,
}

struct CompactCursorState {
    range: ByteRangeCursor,
    buffered: std::vec::IntoIter<(Vec<u8>, RecordId)>,
    done: bool,
}

enum CursorKind {
    Legacy(Box<LegacyCursorState>),
    Compact(Box<CompactCursorState>),
}

pub(crate) struct SecondaryCursor {
    plan: SecondaryAccess,
    kind: CursorKind,
}

impl SecondaryCursor {
    pub(crate) fn new(plan: SecondaryAccess) -> Self {
        let kind = match &plan.storage {
            SecondaryPlanStorage::Legacy {
                entries,
                tree,
                single_key,
                ..
            } => CursorKind::Legacy(Box::new(LegacyCursorState {
                entries: (**entries).clone(),
                range: crate::relational::index::IndexRange::new(
                    *tree as i64,
                    *single_key,
                    plan.lower,
                    plan.upper,
                ),
                buffered: Vec::new().into_iter(),
                head: None,
                last: 0,
                checkpoint: None,
                power: 1,
                length: 0,
                done: false,
            })),
            SecondaryPlanStorage::Compact {
                anchor,
                lower_key,
                upper_key,
            } => CursorKind::Compact(Box::new(CompactCursorState {
                range: ByteBTree { anchor: *anchor }
                    .range_cursor(lower_key.clone(), upper_key.clone()),
                buffered: Vec::new().into_iter(),
                done: false,
            })),
        };
        Self { plan, kind }
    }

    fn decode_target_projected(
        plan: &SecondaryAccess,
        view: &mut impl PageStore,
        target: RecordId,
        table: &Table,
        retained: Option<&[bool]>,
    ) -> Result<(Vec<Value>, usize)> {
        let bytes = table
            .heap()
            .get(view, target)?
            .ok_or_else(|| Error::Corrupt("secondary index target deleted".into()))?;
        let size = bytes.len();
        let full_validate = plan.partial.is_some();
        let values = if !full_validate && let Some(retained) = retained {
            let mut need = retained.to_vec();
            for &c in &plan.columns {
                if let Some(flag) = need.get_mut(c) {
                    *flag = true;
                }
            }
            crate::decode_projected_table_row(table, &bytes, &need)?
        } else {
            decode_table_row(table, &bytes)?
        };
        Ok((values, size))
    }

    fn read_legacy_entry_projected(
        plan: &SecondaryAccess,
        view: &mut impl PageStore,
        entries: &Table,
        expected_key: i64,
        id: RecordId,
        table: &Table,
        retained: Option<&[bool]>,
    ) -> Result<(RecordId, Vec<Value>, Option<RecordId>, usize)> {
        let bytes = entries
            .heap()
            .get(view, id)?
            .ok_or_else(|| Error::Corrupt("secondary index entry deleted".into()))?;
        let entry = decode_table_row(entries, &bytes)?;
        let next = relational::index::unptr(&entry[2])?;
        let target = relational::index::unptr(&entry[1])?
            .ok_or_else(|| Error::Corrupt("secondary index target missing".into()))?;
        let (values, size) = Self::decode_target_projected(plan, view, target, table, retained)?;
        let selected = relational::index::selected_values(&plan.columns, &values);
        let full = relational::index::canonical_key(&selected)?;
        let (prefix, last) = if plan.ordered {
            let Some(Value::Integer(last)) = selected.last() else {
                return Err(Error::Corrupt("secondary index ordered key type".into()));
            };
            (
                relational::index::canonical_key(&selected[..selected.len() - 1])?,
                *last,
            )
        } else {
            (full.clone(), 0)
        };
        if prefix != plan.prefix
            || last != expected_key
            || !matches!(&entry[0], Value::Blob(k) if k == &full)
            || !opendb_executor::matches_row(&values, plan.partial.as_ref())?
        {
            return Err(Error::Corrupt(
                "secondary index differs from heap/predicate".into(),
            ));
        }
        Ok((target, values, next, size))
    }

    fn read_compact_entry_projected(
        plan: &SecondaryAccess,
        view: &mut impl PageStore,
        expected_key: &[u8],
        target: RecordId,
        table: &Table,
        retained: Option<&[bool]>,
    ) -> Result<Option<(RecordId, Vec<Value>, usize)>> {
        let (values, size) = Self::decode_target_projected(plan, view, target, table, retained)?;
        let selected = relational::index::selected_values(&plan.columns, &values);
        let (actual_key, is_long) = relational::index::encode_compact_key(plan.ordered, &selected)?;
        if actual_key != expected_key {
            return Err(Error::Corrupt(
                "secondary index differs from heap/predicate".into(),
            ));
        }
        let prefix_slice = if plan.ordered {
            &selected[..selected.len() - 1]
        } else {
            &selected[..]
        };
        if relational::index::canonical_key(prefix_slice)? != plan.prefix {
            if is_long {
                return Ok(None);
            }
            return Err(Error::Corrupt(
                "secondary index differs from heap/predicate".into(),
            ));
        }
        if !opendb_executor::matches_row(&values, plan.partial.as_ref())? {
            return Err(Error::Corrupt(
                "secondary index differs from heap/predicate".into(),
            ));
        }
        Ok(Some((target, values, size)))
    }

    #[cfg(unix)]
    pub(crate) fn mutation_batch_projected(
        &mut self,
        view: &mut View<'_>,
        table: &Table,
        retained: Option<&[bool]>,
    ) -> Result<Vec<(RecordId, Vec<Value>)>> {
        if view.changes.features & 128 != 0 {
            return self.next_batch_projected(view, table, retained, |id, row| (id, row));
        }
        let plan = &self.plan;
        match &mut self.kind {
            CursorKind::Legacy(state) => {
                if !state.done && state.head.is_none() && state.buffered.len() == 0 {
                    let heads = state.range.next_batch(view, 128)?;
                    if heads.len() >= 4 {
                        let entries_tbl = &state.entries;
                        let rows = view.lookup_batch(&heads, |pages, &(key, head)| {
                            Self::read_legacy_entry_projected(
                                plan,
                                pages,
                                entries_tbl,
                                key,
                                head,
                                table,
                                retained,
                            )
                        })?;
                        if rows.iter().all(|(_, _, next, _)| next.is_none()) {
                            return Ok(rows.into_iter().map(|(id, row, _, _)| (id, row)).collect());
                        }
                    }
                    state.buffered = heads.into_iter();
                }
            }
            CursorKind::Compact(state) => {
                if !state.done && state.buffered.len() == 0 {
                    let entries = state.range.next_batch(view, 128)?;
                    if entries.is_empty() {
                        state.done = true;
                        return Ok(Vec::new());
                    }
                    if entries.len() >= 4 {
                        let rows = view.lookup_batch(&entries, |pages, (k, target)| {
                            Self::read_compact_entry_projected(
                                plan, pages, k, *target, table, retained,
                            )
                        })?;
                        return Ok(rows
                            .into_iter()
                            .flatten()
                            .map(|(id, row, _)| (id, row))
                            .collect());
                    }
                    state.buffered = entries.into_iter();
                }
            }
        }
        self.next_batch_projected(view, table, retained, |id, row| (id, row))
    }

    pub(crate) fn next_batch<T>(
        &mut self,
        view: &mut View<'_>,
        table: &Table,
        record: impl Fn(RecordId, Vec<Value>) -> T,
    ) -> Result<Vec<T>> {
        self.next_batch_projected(view, table, None, record)
    }

    pub(crate) fn next_batch_projected<T>(
        &mut self,
        view: &mut View<'_>,
        table: &Table,
        retained: Option<&[bool]>,
        record: impl Fn(RecordId, Vec<Value>) -> T,
    ) -> Result<Vec<T>> {
        let mut out = vec![];
        let mut bytes_used = 0usize;
        let plan = &self.plan;
        while out.len() < 1024 {
            match &mut self.kind {
                CursorKind::Compact(state) => {
                    let next = if let Some(pair) = state.buffered.next() {
                        Some(pair)
                    } else if state.done {
                        None
                    } else {
                        let batch = state.range.next_batch(view, 128)?;
                        if batch.is_empty() {
                            state.done = true;
                            None
                        } else {
                            state.buffered = batch.into_iter();
                            state.buffered.next()
                        }
                    };
                    let Some((expected_key, target)) = next else {
                        break;
                    };
                    if let Some((rid, values, size)) = Self::read_compact_entry_projected(
                        plan,
                        view,
                        &expected_key,
                        target,
                        table,
                        retained,
                    )? {
                        bytes_used = bytes_used.saturating_add(size);
                        out.push(record(rid, values));
                        if bytes_used >= 1024 * 1024 {
                            break;
                        }
                    }
                }
                CursorKind::Legacy(state) => {
                    if state.head.is_none() {
                        if state.done {
                            break;
                        }
                        let next = if let Some(pair) = state.buffered.next() {
                            Some(pair)
                        } else {
                            state.range.next_batch(view, 1)?.pop()
                        };
                        let Some((last, head)) = next else {
                            state.done = true;
                            break;
                        };
                        state.last = last;
                        state.head = Some(head);
                        state.checkpoint = state.head;
                        state.power = 1;
                        state.length = 0;
                    }
                    let id = state.head.take().expect("index head");
                    let (target, values, next, size) = Self::read_legacy_entry_projected(
                        plan,
                        view,
                        &state.entries,
                        state.last,
                        id,
                        table,
                        retained,
                    )?;
                    bytes_used = bytes_used.saturating_add(size);
                    state.head = next;
                    state.length += 1;
                    if state.head.is_some() && state.head == state.checkpoint {
                        return Err(Error::Corrupt("secondary index entry cycle".into()));
                    }
                    if state.length == state.power {
                        state.checkpoint = state.head;
                        state.power = state.power.saturating_mul(2);
                        state.length = 0;
                    }
                    out.push(record(target, values));
                    if bytes_used >= 1024 * 1024 {
                        break;
                    }
                }
            }
        }
        Ok(out)
    }
}

#[derive(Default)]
pub(crate) struct Bounds {
    pub equal: std::collections::HashMap<usize, Value>,
    pub lower: std::collections::HashMap<usize, Bound<i64>>,
    pub upper: std::collections::HashMap<usize, Bound<i64>>,
    pub conjuncts: Vec<String>,
}

impl Bounds {
    pub(crate) fn from(predicate: Option<&Predicate>) -> Self {
        let mut out = Self::default();
        if let Some(p) = predicate {
            out.add(p);
        }
        out
    }

    fn add(&mut self, p: &Predicate) {
        if let Predicate::And(a, b) = p {
            self.add(a);
            self.add(b);
            return;
        }
        self.conjuncts.push(format!("{p:?}"));
        let Predicate::Compare { column, op, value } = p else {
            return;
        };
        if matches!(op, Compare::Eq) {
            self.equal.insert(*column, value.clone());
        }
        if let Value::Integer(n) = value {
            match op {
                Compare::Eq => {
                    self.lower.insert(*column, Bound::Included(*n));
                    self.upper.insert(*column, Bound::Included(*n));
                }
                Compare::Gt => {
                    self.lower.insert(*column, Bound::Excluded(*n));
                }
                Compare::GtEq => {
                    self.lower.insert(*column, Bound::Included(*n));
                }
                Compare::Lt => {
                    self.upper.insert(*column, Bound::Excluded(*n));
                }
                Compare::LtEq => {
                    self.upper.insert(*column, Bound::Included(*n));
                }
                _ => {}
            }
        }
    }

    pub(crate) fn implies(&self, p: &Predicate) -> bool {
        match p {
            Predicate::And(a, b) => self.implies(a) && self.implies(b),
            Predicate::Compare {
                column,
                op: Compare::NotEq,
                value,
            } => {
                self.conjuncts.contains(&format!("{p:?}"))
                    || self
                        .equal
                        .get(column)
                        .is_some_and(|v| *v != Value::Null && v != value)
            }
            Predicate::IsNull {
                column,
                negated: true,
            } => {
                self.conjuncts.contains(&format!("{p:?}"))
                    || self.equal.get(column).is_some_and(|v| *v != Value::Null)
            }
            _ => self.conjuncts.contains(&format!("{p:?}")),
        }
    }
}
