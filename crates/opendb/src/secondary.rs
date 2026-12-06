//! Bounded secondary range cursors used by native SQL scans and aggregates.
use crate::{transaction::View, *};
use opendb_executor::Predicate;
use opendb_planner::SecondaryAccess;
use std::ops::Bound;
pub(crate) struct SecondaryCursor {
    plan: SecondaryAccess,
    range: crate::relational::index::IndexRange,
    buffered: std::vec::IntoIter<(i64, RecordId)>,
    head: Option<opendb_row::RecordId>,
    last: i64,
    checkpoint: Option<opendb_row::RecordId>,
    power: u64,
    length: u64,
    done: bool,
}
impl SecondaryCursor {
    pub(crate) fn new(plan: SecondaryAccess) -> Self {
        Self {
            range: crate::relational::index::IndexRange::new(
                plan.tree as i64,
                plan.single_key,
                plan.lower,
                plan.upper,
            ),
            plan,
            buffered: Vec::new().into_iter(),
            head: None,
            last: 0,
            checkpoint: None,
            power: 1,
            length: 0,
            done: false,
        }
    }
    fn read_entry_projected(
        &self,
        view: &mut impl PageStore,
        expected_key: i64,
        id: RecordId,
        table: &Table,
        retained: Option<&[bool]>,
    ) -> Result<(RecordId, Vec<Value>, Option<RecordId>, usize)> {
        let bytes = self
            .plan
            .entries
            .heap()
            .get(view, id)?
            .ok_or_else(|| Error::Corrupt("secondary index entry deleted".into()))?;
        let entry = decode_table_row(&self.plan.entries, &bytes)?;
        let next = relational::index::unptr(&entry[2])?;
        let target = relational::index::unptr(&entry[1])?
            .ok_or_else(|| Error::Corrupt("secondary index target missing".into()))?;
        let bytes = table
            .heap()
            .get(view, target)?
            .ok_or_else(|| Error::Corrupt("secondary index target deleted".into()))?;
        let size = bytes.len();
        let full_validate = self.plan.partial.is_some();
        let values = if !full_validate && let Some(retained) = retained {
            let mut need = retained.to_vec();
            for &c in &self.plan.columns {
                if let Some(flag) = need.get_mut(c) {
                    *flag = true;
                }
            }
            crate::decode_projected_table_row(table, &bytes, &need)?
        } else {
            decode_table_row(table, &bytes)?
        };
        let selected = self
            .plan
            .columns
            .iter()
            .map(|i| values[*i].clone())
            .collect::<Vec<_>>();
        let full = relational::index::canonical_key(&selected)?;
        let (prefix, last) = if self.plan.ordered {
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
        if prefix != self.plan.prefix
            || last != expected_key
            || !matches!(&entry[0],Value::Blob(k) if k==&full)
            || !opendb_executor::matches_row(&values, self.plan.partial.as_ref())?
        {
            return Err(Error::Corrupt(
                "secondary index differs from heap/predicate".into(),
            ));
        }
        Ok((target, values, next, size))
    }

    #[cfg(unix)]
    pub(crate) fn mutation_batch_projected(
        &mut self,
        view: &mut View<'_>,
        table: &Table,
        retained: Option<&[bool]>,
    ) -> Result<Vec<(RecordId, Vec<Value>)>> {
        if view.changes.features & 128 != 0
            || self.done
            || self.head.is_some()
            || self.buffered.len() != 0
        {
            return self.next_batch_projected(view, table, retained, |id, row| (id, row));
        }
        // Without overflow each head names at most one page-sized row. Keep
        // duplicate chains on the streaming cursor with its cycle/byte limits.
        let heads = self.range.next_batch(view, 128)?;
        if heads.len() >= 4 {
            let rows = view.lookup_batch(&heads, |pages, &(key, head)| {
                self.read_entry_projected(pages, key, head, table, retained)
            })?;
            if rows.iter().all(|(_, _, next, _)| next.is_none()) {
                return Ok(rows.into_iter().map(|(id, row, _, _)| (id, row)).collect());
            }
        }
        self.buffered = heads.into_iter();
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
        while out.len() < 1024 {
            if self.head.is_none() {
                if self.done {
                    break;
                }
                let next = if let Some(pair) = self.buffered.next() {
                    Some(pair)
                } else {
                    self.range.next_batch(view, 1)?.pop()
                };
                let Some((last, head)) = next else {
                    self.done = true;
                    break;
                };
                self.last = last;
                self.head = Some(head);
                self.checkpoint = self.head;
                self.power = 1;
                self.length = 0;
            }
            let id = self.head.take().expect("index head");
            let (target, values, next, size) =
                self.read_entry_projected(view, self.last, id, table, retained)?;
            bytes_used = bytes_used.saturating_add(size);
            self.head = next;
            self.length += 1;
            if self.head.is_some() && self.head == self.checkpoint {
                return Err(Error::Corrupt("secondary index entry cycle".into()));
            }
            if self.length == self.power {
                self.checkpoint = self.head;
                self.power = self.power.saturating_mul(2);
                self.length = 0;
            }
            out.push(record(target, values));
            if bytes_used >= 1024 * 1024 {
                break;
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
