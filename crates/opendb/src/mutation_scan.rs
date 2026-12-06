//! Row discovery for mutations. Index cursors always use the active transaction's
//! heap records, including when a column snapshot is available for SELECT.
use crate::{
    AccessPath, BTree, Compare, Database, Error, Predicate, Query, QueryOptions, RecordId, Result,
    Table, Value, decode_projected_table_row, decode_table_row, indexed_row_projected,
    secondary::SecondaryCursor, transaction::View,
};
use opendb_index::RangeCursor;
use opendb_row::HeapCursor;

type HeapRecord = (RecordId, Vec<Value>);

pub(crate) enum MutationScan {
    Heap(HeapCursor),
    Keys(std::vec::IntoIter<i64>),
    Range(RangeCursor),
    Secondary(Box<SecondaryCursor>),
}

// IN is bound as a disjunction of equalities. Every arm must constrain the same
// integer primary key. A NULL arm cannot contribute a TRUE row to a positive IN.
fn primary_key_list(predicate: &Predicate, pk: usize) -> Option<Vec<i64>> {
    fn collect(p: &Predicate, pk: usize, keys: &mut Vec<i64>) -> bool {
        match p {
            Predicate::Or(a, b) => collect(a, pk, keys) && collect(b, pk, keys),
            Predicate::Compare {
                column,
                op: Compare::Eq,
                value,
            } if *column == pk => match value {
                Value::Integer(n) => {
                    keys.push(*n);
                    true
                }
                Value::Null => true,
                _ => false,
            },
            _ => false,
        }
    }
    match predicate {
        Predicate::And(a, b) => primary_key_list(a, pk).or_else(|| primary_key_list(b, pk)),
        Predicate::Or(_, _) => {
            let mut keys = Vec::new();
            if !collect(predicate, pk, &mut keys) {
                return None;
            }
            keys.sort_unstable();
            keys.dedup();
            Some(keys)
        }
        _ => None,
    }
}

impl MutationScan {
    pub(crate) fn plan(db: &mut Database, query: &Query) -> Result<(Self, Option<Predicate>)> {
        let mut table = db.active_catalog().table(&query.table)?.clone();
        // A projected column snapshot has no physical row IDs.
        let orig_analytics = table.analytics;
        table.column_snapshot = None;
        table.analytics = None;
        let mut plan = opendb_planner::bind(&table, query, &[])?;
        if !matches!(
            plan.access_path,
            AccessPath::Empty | AccessPath::PrimaryKeyLookup(_)
        ) && let (Some(p), Some(pk)) = (&plan.predicate, &table.primary_key)
            && let Some(keys) = primary_key_list(p, pk.column)
        {
            return Ok((Self::Keys(keys.into_iter()), plan.predicate));
        }
        if orig_analytics.is_none() && plan.predicate.is_some() {
            // Range mutations often affect a small time slice that happens to
            // fill the first heap pages. Seek it without sampling unrelated rows.
            db.secondary_plan(&mut plan, false)?;
        }
        let scan = match plan.access_path {
            AccessPath::Empty => Self::Keys(Vec::new().into_iter()),
            AccessPath::PrimaryKeyLookup(key) => Self::Keys(vec![key].into_iter()),
            AccessPath::PrimaryKeyRange { lower, upper } => {
                let pk = table.primary_key.as_ref().expect("planned primary key");
                Self::Range(BTree { anchor: pk.anchor }.range_cursor(lower, upper))
            }
            AccessPath::SecondaryIndex(_) => Self::Secondary(Box::new(SecondaryCursor::new(
                plan.secondary.expect("planned secondary index"),
            ))),
            AccessPath::HeapScan => Self::Heap(table.heap().cursor()),
            _ => unreachable!("row mutation cannot use a projected source"),
        };
        Ok((scan, plan.predicate))
    }

    /// Native constant assignments can fall back to the streaming heap path
    /// before writing anything if a broad index result would exceed the budget.
    pub(crate) fn native_targets(
        &mut self,
        db: &mut Database,
        table: &Table,
        predicate: Option<&Predicate>,
        options: QueryOptions,
    ) -> Result<Option<Vec<HeapRecord>>> {
        if matches!(self, Self::Heap(_)) {
            return Ok(None);
        }
        let mut matched = Vec::new();
        let mut bytes = 0usize;
        loop {
            let batch = db.read(|view| self.next_batch(view, table))?;
            if batch.is_empty() {
                order_targets(&mut matched)?;
                return Ok(Some(matched));
            }
            for (id, row) in batch {
                if opendb_executor::matches_row(&row, predicate)? {
                    bytes = bytes
                        .saturating_add(crate::query::row_bytes(&row))
                        .saturating_add(std::mem::size_of::<RecordId>());
                    if bytes > options.memory_budget || matched.len() >= options.max_buffered_rows {
                        return Ok(None);
                    }
                    matched.push((id, row));
                }
            }
        }
    }

    pub(crate) fn next_batch(
        &mut self,
        view: &mut View<'_>,
        table: &Table,
    ) -> Result<Vec<HeapRecord>> {
        self.next_batch_projected(view, table, None)
    }

    pub(crate) fn next_batch_projected(
        &mut self,
        view: &mut View<'_>,
        table: &Table,
        retained: Option<&[bool]>,
    ) -> Result<Vec<HeapRecord>> {
        // As in the SELECT range cursor, bound decoded batches when a logical
        // row can span overflow pages.
        let primary_limit = if view.changes.features & 128 != 0 {
            1
        } else {
            128
        };
        let entries = match self {
            Self::Heap(cursor) => {
                let mut rows = Vec::new();
                cursor.visit_batch(view, 128, |id, bytes| {
                    let row = if let Some(retained) = retained {
                        decode_projected_table_row(table, bytes, retained)?
                    } else {
                        decode_table_row(table, bytes)?
                    };
                    rows.push((id, row));
                    Ok(())
                })?;
                return Ok(rows);
            }
            Self::Secondary(cursor) => {
                #[cfg(unix)]
                return cursor.mutation_batch_projected(view, table, retained);
                #[cfg(not(unix))]
                return cursor
                    .next_batch_projected(view, table, retained, |id, values| (id, values));
            }
            Self::Range(cursor) => cursor.next_batch(view, primary_limit)?,
            Self::Keys(keys) => {
                if keys.len() == 0 {
                    return Ok(Vec::new());
                }
                let pk = table.primary_key.as_ref().expect("planned primary key");
                let tree = BTree { anchor: pk.anchor };
                let batch_keys: Vec<_> = keys.by_ref().take(primary_limit).collect();
                let found = tree.get_many(view, &batch_keys)?;
                let mut hits = Vec::new();
                for (key, id) in batch_keys.into_iter().zip(found) {
                    if let Some(id) = id
                        && !crate::analytics::is_cold_record(id)
                    {
                        hits.push((key, id));
                    }
                }
                hits
            }
        };
        let entries: Vec<_> = entries
            .into_iter()
            .filter(|(_, id)| !crate::analytics::is_cold_record(*id))
            .collect();
        let pk = table.primary_key.as_ref().expect("planned primary key");
        #[cfg(unix)]
        if entries.len() >= 4 && view.changes.features & 128 == 0 {
            return view.lookup_batch(&entries, |pages, &(key, id)| {
                Ok((
                    id,
                    indexed_row_projected(pages, table, pk, key, id, retained)?,
                ))
            });
        }
        entries
            .into_iter()
            .map(|(key, id)| {
                Ok((
                    id,
                    indexed_row_projected(view, table, pk, key, id, retained)?,
                ))
            })
            .collect()
    }
}

// Use physical order for immediate constraints and RETURNING. An index must not
// schedule the same live record twice, even if its entries form an acyclic chain.
pub(crate) fn order_targets<T>(rows: &mut [(RecordId, T)]) -> Result<()> {
    rows.sort_unstable_by_key(|(id, _)| (id.page, id.slot));
    if rows.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(Error::Corrupt("duplicate index mutation target".into()));
    }
    Ok(())
}
