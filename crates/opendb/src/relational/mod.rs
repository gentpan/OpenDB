//! Native relational SQL execution over OpenDB rows. No external database is
//! involved. Intermediate relations are explicitly charged to a query budget.
mod catalog;
mod explain;
pub(crate) mod expr;
mod fts;
pub(crate) mod functions;
pub(crate) mod index;
mod join;
mod mutation;
mod pushdown;
mod query;
mod regex_engine;
pub(crate) mod schema;
mod spill;
mod window;

use crate::{
    CancellationToken, DataType, Database, Error, OutputColumn, QueryOptions, Result,
    StatementResult, Value,
};
use opendb_sql::ast;
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

#[derive(Clone, Debug)]
pub(crate) struct Field {
    pub qualifier: Option<String>,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}
#[derive(Clone)]
struct Budget {
    live: Arc<AtomicUsize>,
    steps: Arc<AtomicU64>,
    options: QueryOptions,
    spill_enabled: bool,
    spill_max_bytes: usize,
    cancellation: CancellationToken,
}
struct Charge {
    live: Arc<AtomicUsize>,
    bytes: usize,
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.live.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}
impl Budget {
    fn step(&self) -> Result<()> {
        self.cancellation.check()?;
        let eff_rows = if self.spill_enabled {
            (self.options.max_buffered_rows as u64).max(10_000)
        } else {
            self.options.max_buffered_rows as u64
        };
        let max = eff_rows.saturating_mul(1000).max(1000);
        if self.steps.fetch_add(1, Ordering::Relaxed) >= max {
            return Err(Error::Invalid(
                "relational query work budget exceeded".into(),
            ));
        }
        Ok(())
    }
    fn exceeds_memory_budget(&self, extra: usize) -> bool {
        self.live.load(Ordering::Relaxed).saturating_add(extra) > self.options.memory_budget
    }
    fn charge(&self, bytes: usize) -> Result<Charge> {
        let limit = if self.spill_enabled {
            let ram_cap = self
                .options
                .memory_budget
                .saturating_mul(4)
                .clamp(16 * 1024 * 1024, 256 * 1024 * 1024);
            self.spill_max_bytes
                .min(ram_cap)
                .max(self.options.memory_budget)
        } else {
            self.options.memory_budget
        };
        let mut old = self.live.load(Ordering::Relaxed);
        loop {
            let next = old
                .checked_add(bytes)
                .filter(|v| *v <= limit)
                .ok_or_else(|| Error::Invalid("relational query memory budget exceeded".into()))?;
            match self
                .live
                .compare_exchange_weak(old, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => {
                    return Ok(Charge {
                        live: self.live.clone(),
                        bytes,
                    });
                }
                Err(actual) => old = actual,
            }
        }
    }
    fn row(&self, values: Vec<Value>) -> Result<Row> {
        self.step()?;
        let mut bytes = 64usize
            .checked_add(values.len().saturating_mul(std::mem::size_of::<Value>()))
            .ok_or_else(|| Error::Invalid("row size overflow".into()))?;
        for value in &values {
            bytes = bytes
                .checked_add(match value {
                    Value::Text(s) => s.len(),
                    Value::Blob(b) => b.len(),
                    _ => 0,
                })
                .ok_or_else(|| Error::Invalid("row size overflow".into()))?;
        }
        Ok(Arc::new(RowData {
            values,
            _charge: self.charge(bytes)?,
        }))
    }
}
struct RowData {
    values: Vec<Value>,
    _charge: Charge,
}
type Row = Arc<RowData>;
#[derive(Clone)]
pub(super) struct Relation {
    fields: Arc<Vec<Field>>,
    rows: Vec<Row>,
}
impl Relation {
    fn aliased(mut self, alias: &str, columns: &[ast::TableAliasColumnDef]) -> Result<Self> {
        if !columns.is_empty() && columns.len() != self.fields.len() {
            return Err(Error::Invalid("table alias column count mismatch".into()));
        }
        let mut fields = self.fields.as_ref().clone();
        for (i, field) in fields.iter_mut().enumerate() {
            field.qualifier = Some(alias.into());
            if !columns.is_empty() {
                field.name = ident(&columns[i].name);
            }
        }
        self.fields = Arc::new(fields);
        Ok(self)
    }
}
#[derive(Clone)]
struct Eval {
    fields: Arc<Vec<Field>>,
    row: Row,
    group: Option<Arc<Vec<Row>>>,
    window: Option<Arc<Vec<Row>>>,
    window_groups: Option<Arc<Vec<Arc<Vec<Row>>>>>,
    position: usize,
    aliases: HashMap<String, Value>,
}
impl Eval {
    fn new(fields: Arc<Vec<Field>>, row: Row) -> Self {
        Self {
            fields,
            row,
            group: None,
            window: None,
            window_groups: None,
            position: 0,
            aliases: HashMap::new(),
        }
    }
}
pub(crate) struct Engine<'a> {
    pub(crate) db: &'a mut Database,
    describing: bool,
    budget: Budget,
    parameters: &'a [Value],
    ctes: HashMap<String, Relation>,
    tables: HashMap<String, Relation>,
    windows: HashMap<(usize, String), window::WindowCache>,
    named_windows: HashMap<String, ast::WindowSpec>,
    source_projection: Option<std::collections::HashSet<String>>,
    index_cache: Option<Vec<index::IndexDef>>,
    source_filter: Option<(String, crate::Filter)>,
    constraint_charges: Vec<Charge>,
    outer: Vec<Eval>,
    view_stack: Vec<String>,
    depth: usize,
    spill: Option<crate::SpillOptions>,
}
impl<'a> Engine<'a> {
    pub(crate) fn new(
        db: &'a mut Database,
        parameters: &'a [Value],
        options: QueryOptions,
        cancellation: CancellationToken,
    ) -> Self {
        Self {
            db,
            describing: false,
            budget: Budget {
                live: Arc::new(AtomicUsize::new(0)),
                steps: Arc::new(AtomicU64::new(0)),
                options,
                spill_enabled: false,
                spill_max_bytes: 0,
                cancellation,
            },
            parameters,
            ctes: HashMap::new(),
            tables: HashMap::new(),
            windows: HashMap::new(),
            named_windows: HashMap::new(),
            source_filter: None,
            index_cache: None,
            source_projection: None,
            constraint_charges: vec![],
            outer: vec![],
            view_stack: vec![],
            depth: 0,
            spill: None,
        }
    }

    pub(crate) fn with_spill(
        db: &'a mut Database,
        parameters: &'a [Value],
        options: QueryOptions,
        spill: crate::SpillOptions,
        cancellation: CancellationToken,
    ) -> Result<Self> {
        spill.validate()?;
        let spill_max_bytes = usize::try_from(spill.max_bytes).unwrap_or(usize::MAX);
        Ok(Self {
            db,
            describing: false,
            budget: Budget {
                live: Arc::new(AtomicUsize::new(0)),
                steps: Arc::new(AtomicU64::new(0)),
                options,
                spill_enabled: true,
                spill_max_bytes,
                cancellation,
            },
            parameters,
            ctes: HashMap::new(),
            tables: HashMap::new(),
            windows: HashMap::new(),
            named_windows: HashMap::new(),
            source_filter: None,
            index_cache: None,
            source_projection: None,
            constraint_charges: vec![],
            outer: vec![],
            view_stack: vec![],
            depth: 0,
            spill: Some(spill),
        })
    }
}
pub(super) fn ident(id: &ast::Ident) -> String {
    if id.quote_style.is_some() {
        id.value.clone()
    } else {
        id.value.to_lowercase()
    }
}
pub(super) fn object(name: &ast::ObjectName) -> Result<String> {
    match name.0.as_slice() {
        [ast::ObjectNamePart::Identifier(id)] => Ok(ident(id)),
        _ => Err(Error::Unsupported("qualified object name".into())),
    }
}
fn unsupported<T>(s: &str) -> Result<T> {
    Err(Error::Unsupported(format!("relational SQL {s}")))
}

impl Database {
    /// Explicit relational entry point while the extended SQL acceptance gates
    /// are exercised. Uses the same OpenDB handle, catalog and transactions.
    pub fn execute_relational(
        &mut self,
        sql: &str,
        parameters: &[Value],
        options: QueryOptions,
    ) -> Result<StatementResult> {
        self.execute_relational_with_cancellation(
            sql,
            parameters,
            options,
            CancellationToken::new(),
        )
    }
    pub fn execute_relational_with_cancellation(
        &mut self,
        sql: &str,
        parameters: &[Value],
        options: QueryOptions,
        cancellation: CancellationToken,
    ) -> Result<StatementResult> {
        self.execute_relational_inner(sql, parameters, options, None, cancellation)
    }

    pub fn execute_relational_with_spill(
        &mut self,
        sql: &str,
        parameters: &[Value],
        options: QueryOptions,
        spill: crate::SpillOptions,
        cancellation: CancellationToken,
    ) -> Result<StatementResult> {
        spill.validate()?;
        self.execute_relational_inner(sql, parameters, options, Some(spill), cancellation)
    }

    fn execute_relational_inner(
        &mut self,
        sql: &str,
        parameters: &[Value],
        options: QueryOptions,
        spill: Option<crate::SpillOptions>,
        cancellation: CancellationToken,
    ) -> Result<StatementResult> {
        self.storage.healthy()?;
        self.materialize_tx_staging()?;
        if options.memory_budget == 0 || options.max_buffered_rows == 0 {
            return Err(Error::Invalid("query budgets must be nonzero".into()));
        }
        if parameters
            .iter()
            .any(|v| matches!(v,Value::Float(f) if !f.is_finite()))
        {
            return Err(Error::Invalid("nonfinite SQL parameter".into()));
        }
        if expr::value_bytes(parameters) > options.memory_budget {
            return Err(Error::Invalid(
                "SQL parameters exceed query memory budget".into(),
            ));
        }
        let (statement, count) = opendb_sql::relational_syntax(sql)?;
        if count != parameters.len() {
            return Err(Error::Invalid("SQL parameter count mismatch".into()));
        }
        let direct = matches!(
            statement.as_ref(),
            ast::Statement::Query(_)
                | ast::Statement::ShowTables { .. }
                | ast::Statement::ShowViews { .. }
                | ast::Statement::ExplainTable { .. }
        ) || matches!(
            statement.as_ref(),
            ast::Statement::Explain { analyze: false, .. }
        ) || matches!(
            statement.as_ref(),
            ast::Statement::Explain {
                analyze: true,
                statement: inner,
                ..
            } if matches!(inner.as_ref(), ast::Statement::Query(_))
        ) || matches!(
            statement.as_ref(),
            ast::Statement::Call(f)
                if object(&f.name).ok().as_deref() == Some("opendb_compact_analytics")
        );
        let run = |db: &mut Database| {
            let mut engine = match spill {
                Some(sp) => Engine::with_spill(db, parameters, options, sp, cancellation)?,
                None => Engine::new(db, parameters, options, cancellation),
            };
            match statement.as_ref() {
                ast::Statement::Query(query) => {
                    let relation = engine.query(query)?;
                    Ok(StatementResult {
                        columns: relation
                            .fields
                            .iter()
                            .map(|f| OutputColumn {
                                name: f.name.clone(),
                                data_type: f.data_type,
                                nullable: f.nullable,
                            })
                            .collect(),
                        rows: relation.rows.iter().map(|r| r.values.clone()).collect(),
                        affected_rows: 0,
                        access_path: Some(crate::AccessPath::Relational),
                    })
                }
                ast::Statement::ShowTables { .. } => engine.show_tables(false),
                ast::Statement::ShowViews { .. } => engine.show_tables(true),
                ast::Statement::ExplainTable { table_name, .. } => {
                    engine.describe_table(table_name)
                }
                ast::Statement::Explain {
                    analyze, statement, ..
                } => engine.explain_statement(*analyze, statement),
                _ => engine.mutation(&statement),
            }
        };
        if direct {
            run(self)
        } else {
            self.sql_atomic(run)
        }
    }
    pub(crate) fn can_fast_insert(&mut self, table_name: &str) -> Result<bool> {
        if table_name.starts_with("__opendb_") {
            return Ok(false);
        }
        if self.has_fts_index_fast(table_name) {
            return Ok(false);
        }
        if !self.has_sql_schema() {
            return Ok(true);
        }
        let Ok((table_id, has_analytics)) = self
            .active_catalog()
            .table(table_name)
            .map(|t| (t.id, t.analytics.is_some()))
        else {
            return Ok(false);
        };
        let schema_rev = self
            .active_catalog()
            .table(schema::META)
            .map(|t| t.revision)
            .unwrap_or(0);
        let index_rev = self
            .active_catalog()
            .table(index::INDEX_META)
            .map(|t| t.revision)
            .unwrap_or(0)
            ^ self.fts_meta_revision().rotate_left(17);
        if self.has_fts_index_fast(table_name) {
            return Ok(false);
        }
        let key = (table_id, schema_rev, index_rev, has_analytics);
        if let Some(&eligible) = self.fast_insert_cache.get(&key) {
            return Ok(eligible);
        }
        let table = self.active_catalog().table(table_name)?.clone();
        let eligible = {
            let mut engine =
                Engine::new(self, &[], QueryOptions::default(), CancellationToken::new());
            let rules = engine.rules(table_name)?;
            let pk_col = table.primary_key.as_ref().map(|pk| pk.column);
            let rules_ok = rules.checks.is_empty()
                && rules.foreign.is_empty()
                && !rules.auto
                && rules.unique.iter().all(|u| {
                    u.predicate.is_none() && u.columns.len() == 1 && pk_col == Some(u.columns[0])
                });
            let indexes = engine.indexes(Some(table_name))?;
            let indexes_ok = if table.analytics.is_some() {
                indexes.iter().all(|ix| !ix.unique)
            } else {
                indexes.is_empty()
            };
            rules_ok && indexes_ok
        };
        if self.fast_insert_cache.len() >= 128 {
            self.fast_insert_cache.clear();
        }
        self.fast_insert_cache.insert(key, eligible);
        Ok(eligible)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spill_budget_decouples_in_memory_charge_limit_from_disk_spill_limit() {
        let budget = Budget {
            live: Arc::new(AtomicUsize::new(0)),
            steps: Arc::new(AtomicU64::new(0)),
            options: QueryOptions {
                memory_budget: 16 * 1024 * 1024,
                max_buffered_rows: 100_000,
            },
            spill_enabled: true,
            spill_max_bytes: 2 * 1024 * 1024 * 1024,
            cancellation: CancellationToken::new(),
        };
        let first = budget.charge(64 * 1024 * 1024).unwrap();
        assert!(
            budget.charge(1).is_err(),
            "in-memory charge must be capped at ram_cap (64 MiB), not spill_max_bytes (2 GiB)"
        );
        drop(first);
    }
}
