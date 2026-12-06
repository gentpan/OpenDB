use crate::{
    AccessPath, ColumnBatch, Database, Error, Filter, OutputColumn, Query, QueryOptions,
    QueryStream, Result, StreamOptions, Value, decode_table_row,
};
use opendb_sql::Command;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_PREPARED_STATEMENT_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Default)]
pub struct StatementResult {
    pub columns: Vec<OutputColumn>,
    pub rows: Vec<Vec<Value>>,
    /// Matched rows for UPDATE; inserted/deleted rows for INSERT/DELETE.
    pub affected_rows: u64,
    pub access_path: Option<AccessPath>,
}
/// Parsed syntax and logical SELECT template independent of a connection. Does
/// not retain parameter values or physical plans; each execution binds the current
/// catalog and transaction.
#[derive(Debug)]
pub struct PreparedStatement {
    id: u64,
    sql: String,
    syntax: Option<opendb_sql::PreparedSql>,
    relational: Option<(String, usize)>,
}
impl PreparedStatement {
    #[inline]
    pub(crate) fn id(&self) -> u64 {
        self.id
    }
    #[inline]
    pub(crate) fn native_syntax(&self) -> Option<&opendb_sql::PreparedSql> {
        self.syntax.as_ref()
    }
    #[inline]
    pub(crate) fn is_relational(&self) -> bool {
        self.relational.is_some()
    }
    #[inline]
    pub fn is_parameter_insert(&self) -> bool {
        self.syntax
            .as_ref()
            .is_some_and(|s| s.parameter_insert_meta().is_some())
    }
    pub fn parameter_count(&self) -> usize {
        self.syntax.as_ref().map_or_else(
            || self.relational.as_ref().expect("prepared syntax").1,
            |s| s.parameter_count(),
        )
    }
}
impl Database {
    /// Streams SELECT only; rejecting other commands never executes their mutations.
    pub fn stream_sql<'db>(
        &'db mut self,
        sql: &str,
        parameters: &[Value],
        options: StreamOptions,
    ) -> Result<QueryStream<'db>> {
        match opendb_sql::parse(sql, parameters) {
            Ok(Command::Query(query)) if self.normalization_fallback(&query, parameters) => {
                self.stream_relational(sql, parameters, options)
            }
            Ok(command) => self.stream_command(command, options),
            Err(Error::Unsupported(_)) => self.stream_relational(sql, parameters, options),
            Err(e) => Err(e),
        }
    }
    pub fn stream_prepared<'db>(
        &'db mut self,
        statement: &PreparedStatement,
        parameters: &[Value],
        options: StreamOptions,
    ) -> Result<QueryStream<'db>> {
        if let Some((sql, _)) = &statement.relational {
            return self.stream_relational(sql, parameters, options);
        }
        let syntax = statement.syntax.as_ref().expect("native prepared syntax");
        if let Some(query) = syntax.query_template(parameters)? {
            if query.table.starts_with("__opendb_") {
                return Err(Error::Invalid("reserved SQL schema name".into()));
            }
            if self.normalization_fallback(query, parameters) {
                return self.stream_relational(&statement.sql, parameters, options);
            }
            return self.query_stream(query, parameters, options);
        }
        self.stream_command(syntax.bind(parameters)?, options)
    }
    fn stream_command(
        &mut self,
        command: Command,
        options: StreamOptions,
    ) -> Result<QueryStream<'_>> {
        let Command::Query(query) = command else {
            return Err(Error::Unsupported("streaming requires SELECT".into()));
        };
        if query.table.starts_with("__opendb_") {
            return Err(Error::Invalid("reserved SQL schema name".into()));
        }
        self.query_stream(&query, &[], options)
    }
    /// Prepare syntax without retaining a database borrow or physical plan.
    /// Table existence, columns and value types are checked when executed.
    pub fn prepare(&self, sql: &str) -> Result<PreparedStatement> {
        self.storage.healthy()?;
        let id = NEXT_PREPARED_STATEMENT_ID.fetch_add(1, Ordering::Relaxed);
        match opendb_sql::prepare(sql) {
            Ok(syntax) => Ok(PreparedStatement {
                id,
                sql: sql.into(),
                syntax: Some(syntax),
                relational: None,
            }),
            Err(Error::Unsupported(_)) => {
                let (statement, count) = opendb_sql::relational_syntax(sql)?;
                if !matches!(
                    statement.as_ref(),
                    opendb_sql::ast::Statement::Query(_)
                        | opendb_sql::ast::Statement::Update(_)
                        | opendb_sql::ast::Statement::Delete(_)
                        | opendb_sql::ast::Statement::Insert(_)
                        | opendb_sql::ast::Statement::CreateTable(_)
                        | opendb_sql::ast::Statement::CreateIndex(_)
                        | opendb_sql::ast::Statement::CreateView(_)
                        | opendb_sql::ast::Statement::Drop { .. }
                        | opendb_sql::ast::Statement::Copy { .. }
                        | opendb_sql::ast::Statement::Explain { .. }
                        | opendb_sql::ast::Statement::ExplainTable { .. }
                        | opendb_sql::ast::Statement::ShowTables { .. }
                        | opendb_sql::ast::Statement::ShowViews { .. }
                        | opendb_sql::ast::Statement::Call(_)
                        | opendb_sql::ast::Statement::AlterTable(_)
                ) {
                    return Err(Error::Unsupported("relational statement".into()));
                }
                Ok(PreparedStatement {
                    id,
                    sql: sql.into(),
                    syntax: None,
                    relational: Some((sql.into(), count)),
                })
            }
            Err(e) => Err(e),
        }
    }
    pub fn execute_prepared(
        &mut self,
        statement: &PreparedStatement,
        parameters: &[Value],
    ) -> Result<StatementResult> {
        self.execute_prepared_with_options(statement, parameters, QueryOptions::default())
    }
    pub fn execute_prepared_insert_borrowed(
        &mut self,
        statement: &PreparedStatement,
        values: &[opendb_common::RecordValue<'_>],
    ) -> Result<Option<StatementResult>> {
        if statement.is_relational() {
            return Ok(None);
        }
        let Some(syntax) = statement.native_syntax() else {
            return Ok(None);
        };
        let Some((table_name, row_width, param_count)) = syntax.parameter_insert_meta() else {
            return Ok(None);
        };
        if values.len() != param_count {
            return Err(Error::Invalid("SQL parameter count mismatch".into()));
        }
        if values
            .iter()
            .any(|v| matches!(v, opendb_common::RecordValue::Float(f) if !f.is_finite()))
        {
            return Ok(None);
        }
        if !self.can_fast_insert(table_name)? {
            return Ok(None);
        }
        let (width, pk_col) = {
            let table = self.active_catalog().table(table_name)?;
            (
                table.schema.columns.len(),
                table.primary_key.as_ref().map(|pk| pk.column),
            )
        };
        if row_width != width {
            return Err(Error::Invalid("INSERT value count".into()));
        }
        let pk_has_null = pk_col.is_some_and(|col| {
            values
                .chunks(row_width)
                .any(|row| matches!(row[col], opendb_common::RecordValue::Null))
        });
        if pk_has_null {
            return Ok(None);
        }
        let count = values.len() / row_width;
        self.insert_record_values_batch(table_name, values, row_width)?;
        Ok(Some(StatementResult {
            affected_rows: count as u64,
            ..StatementResult::default()
        }))
    }
    pub fn execute_prepared_with_options(
        &mut self,
        statement: &PreparedStatement,
        parameters: &[Value],
        options: QueryOptions,
    ) -> Result<StatementResult> {
        if let Some((sql, _)) = &statement.relational {
            return self.execute_relational(sql, parameters, options);
        }
        let syntax = statement.syntax.as_ref().expect("native prepared syntax");
        if let Some(query) = syntax.query_template(parameters)? {
            if query.table.starts_with("__opendb_") {
                return Err(Error::Invalid("reserved SQL schema name".into()));
            }
            if self.normalization_fallback(query, parameters) {
                return self.execute_relational(&statement.sql, parameters, options);
            }
            let result =
                if let Some(result) = self.query_point_template(query, parameters, options)? {
                    result
                } else {
                    self.query(query, parameters, options)?
                };
            return Ok(StatementResult {
                columns: result.columns,
                rows: result.rows,
                affected_rows: 0,
                access_path: Some(result.access_path),
            });
        }
        if let Some(insert) = syntax.parameter_insert(parameters)?
            && self.can_fast_insert(insert.table)?
        {
            let (width, pk_col) = {
                let table = self.active_catalog().table(insert.table)?;
                (
                    table.schema.columns.len(),
                    table.primary_key.as_ref().map(|pk| pk.column),
                )
            };
            if insert.row_width != width {
                return Err(Error::Invalid("INSERT value count".into()));
            }
            let pk_has_null = pk_col.is_some_and(|col| {
                insert
                    .values
                    .chunks(insert.row_width)
                    .any(|row| row[col] == Value::Null)
            });
            if !pk_has_null {
                let count = insert.values.len() / insert.row_width;
                self.insert_parameter_batch(insert.table, insert.values, insert.row_width)?;
                return Ok(StatementResult {
                    affected_rows: count as u64,
                    ..StatementResult::default()
                });
            }
        }
        if let Some(insert) = syntax.borrowed_insert(parameters)?
            && self.can_fast_insert(insert.table)?
        {
            let (width, pk_col) = {
                let table = self.active_catalog().table(insert.table)?;
                (
                    table.schema.columns.len(),
                    table.primary_key.as_ref().map(|pk| pk.column),
                )
            };
            if insert.rows.iter().any(|row| row.len() != width) {
                return Err(Error::Invalid("INSERT value count".into()));
            }
            let pk_has_null =
                pk_col.is_some_and(|col| insert.rows.iter().any(|row| *row[col] == Value::Null));
            if !pk_has_null {
                let count = insert.rows.len() as u64;
                self.insert_borrowed_batch(insert.table, &insert.rows)?;
                return Ok(StatementResult {
                    affected_rows: count,
                    ..StatementResult::default()
                });
            }
        }
        if self.schema_sql_mutation(&statement.sql)? {
            return self.execute_relational(&statement.sql, parameters, options);
        }
        self.execute_command(syntax.bind(parameters)?, options, parameters.is_empty())
    }
    /// Execute exactly one supported SQL statement. Mutations are statement-atomic,
    /// including multi-row INSERT and errors inside an explicit transaction.
    pub fn execute(&mut self, sql: &str, parameters: &[Value]) -> Result<StatementResult> {
        self.execute_with_options(sql, parameters, QueryOptions::default())
    }
    pub fn execute_with_options(
        &mut self,
        sql: &str,
        parameters: &[Value],
        options: QueryOptions,
    ) -> Result<StatementResult> {
        if let Some((dir, fmt)) =
            crate::io_formats::export::try_parse_export_database_sql(sql, parameters)?
        {
            let rep = self.export_database_dir(&dir, fmt)?;
            return Ok(crate::io_formats::export::export_statement_result(&rep));
        }
        if let Some(res) = crate::lifecycle::try_execute_pragma_sql(self, sql, parameters)? {
            return Ok(res);
        }
        if let Some(res) =
            crate::lifecycle::try_execute_lifecycle_sql(self, sql, parameters, options)?
        {
            return Ok(res);
        }
        if self.schema_sql_mutation(sql)? {
            return self.execute_relational(sql, parameters, options);
        }
        match opendb_sql::parse(sql, parameters) {
            Ok(Command::Query(query)) if self.normalization_fallback(&query, parameters) => {
                self.execute_relational(sql, parameters, options)
            }
            Ok(command) => self.execute_command(command, options, parameters.is_empty()),
            Err(Error::Unsupported(_)) => self.execute_relational(sql, parameters, options),
            Err(e) => Err(e),
        }
    }
    fn schema_sql_mutation(&self, sql: &str) -> Result<bool> {
        let has_schema = self.has_sql_schema();
        let has_fts = self.has_fts_meta();
        if !has_schema && !has_fts {
            return Ok(false);
        }
        let (s, _) = opendb_sql::relational_syntax(sql)?;
        Ok(match s.as_ref() {
            opendb_sql::ast::Statement::Insert(_)
            | opendb_sql::ast::Statement::Update(_)
            | opendb_sql::ast::Statement::Delete(_)
            | opendb_sql::ast::Statement::Drop { .. }
            | opendb_sql::ast::Statement::Copy { .. }
            | opendb_sql::ast::Statement::Call(_)
            | opendb_sql::ast::Statement::AlterTable(_) => true,
            opendb_sql::ast::Statement::CreateTable(_)
            | opendb_sql::ast::Statement::CreateIndex(_)
            | opendb_sql::ast::Statement::CreateView(_) => has_schema,
            _ => false,
        })
    }
    fn execute_command(
        &mut self,
        command: Command,
        options: QueryOptions,
        allow_int_to_float: bool,
    ) -> Result<StatementResult> {
        match command {
            Command::Begin => {
                self.begin()?;
                Ok(StatementResult::default())
            }
            Command::Commit => {
                self.commit()?;
                Ok(StatementResult::default())
            }
            Command::Rollback => {
                self.rollback()?;
                Ok(StatementResult::default())
            }
            Command::Savepoint(name) => {
                self.savepoint(&name)?;
                Ok(StatementResult::default())
            }
            Command::ReleaseSavepoint(name) => {
                self.release_savepoint(&name)?;
                Ok(StatementResult::default())
            }
            Command::RollbackToSavepoint(name) => {
                self.rollback_to_savepoint(&name)?;
                Ok(StatementResult::default())
            }
            Command::Query(query) => {
                if query.table.starts_with("__opendb_") {
                    return Err(Error::Invalid("reserved SQL schema name".into()));
                }
                let result =
                    if let Some(result) = self.query_point_template(&query, &[], options)? {
                        result
                    } else {
                        self.query(&query, &[], options)?
                    };
                Ok(StatementResult {
                    columns: result.columns,
                    rows: result.rows,
                    affected_rows: 0,
                    access_path: Some(result.access_path),
                })
            }
            // Both insert and insert_batch own one complete statement savepoint.
            command @ Command::Insert { .. } => {
                self.sql_mutation(command, options, allow_int_to_float)
            }
            command => self.sql_atomic(|db| db.sql_mutation(command, options, allow_int_to_float)),
        }
    }
    pub(crate) fn sql_atomic<T>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        self.materialize_tx_staging()?;
        let previous = self.pending.clone();
        let explicit = previous.is_some();
        if !explicit {
            self.begin()?;
        }
        let enclosing = self.sql_atomic_scope;
        self.sql_atomic_scope = true;
        let result = operation(self);
        self.sql_atomic_scope = enclosing;
        match result {
            Ok(value) => {
                if !explicit {
                    self.commit()?;
                }
                Ok(value)
            }
            Err(error) => {
                self.pending = previous;
                self.column_cache.clear();
                self.invalidate_metadata_caches();
                Err(error)
            }
        }
    }
    fn sql_mutation(
        &mut self,
        command: Command,
        options: QueryOptions,
        allow_int_to_float: bool,
    ) -> Result<StatementResult> {
        let affected_rows = match command {
            Command::Create {
                schema,
                primary_key,
                if_not_exists,
            } => {
                if !if_not_exists || !self.tables().any(|t| t.schema.name == schema.name) {
                    match primary_key {
                        Some(column) => self.create_table_with_primary_key(schema, &column)?,
                        None => self.create_table(schema)?,
                    };
                }
                0
            }
            Command::Insert {
                table,
                columns,
                rows,
            } => {
                // Unmapped INSERT already has schema-order rows. Preserve the
                // owned vectors rather than allocating and filling every row again.
                if columns.is_empty() {
                    let cols = self.active_catalog().table(&table)?.schema.columns.clone();
                    let width = cols.len();
                    if rows.is_empty() {
                        return Err(Error::Invalid("INSERT requires rows".into()));
                    }
                    if rows.iter().any(|row| row.len() != width) {
                        return Err(Error::Invalid("INSERT value count".into()));
                    }
                    let mut rows = rows;
                    for row in &mut rows {
                        for (c, val) in cols.iter().zip(row.iter_mut()) {
                            if allow_int_to_float
                                && c.data_type == crate::DataType::Float
                                && let Value::Integer(i) = *val
                            {
                                *val = Value::Float(i as f64);
                            }
                        }
                    }
                    let count = rows.len() as u64;
                    if rows.len() == 1 {
                        self.insert(&table, &rows[0])?;
                    } else {
                        self.insert_batch(&table, &rows)?;
                    }
                    return Ok(StatementResult {
                        affected_rows: count,
                        ..StatementResult::default()
                    });
                }
                let schema = self.active_catalog().table(&table)?.schema.clone();
                let mut seen = HashSet::new();
                let indices = columns
                    .iter()
                    .map(|name| {
                        if !seen.insert(name) {
                            return Err(Error::Invalid("duplicate INSERT column".into()));
                        }
                        schema
                            .columns
                            .iter()
                            .position(|c| c.name == *name)
                            .ok_or_else(|| Error::Invalid("unknown INSERT column".into()))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let count = rows.len() as u64;
                if count == 0 {
                    return Err(Error::Invalid("INSERT requires rows".into()));
                }
                let mut batch = Vec::with_capacity(rows.len());
                for row in rows {
                    if row.len() != indices.len() {
                        return Err(Error::Invalid("INSERT value count".into()));
                    }
                    let mut values = vec![Value::Null; schema.columns.len()];
                    for (&index, mut value) in indices.iter().zip(row) {
                        if allow_int_to_float
                            && schema.columns[index].data_type == crate::DataType::Float
                            && let Value::Integer(i) = value
                        {
                            value = Value::Float(i as f64);
                        }
                        values[index] = value;
                    }
                    batch.push(values);
                }
                if batch.len() == 1 {
                    self.insert(&table, &batch[0])?;
                } else {
                    self.insert_batch(&table, &batch)?;
                }
                count
            }
            Command::Update {
                table,
                assignments,
                filter,
            } => self.sql_change_rows(
                &table,
                Some(assignments),
                filter,
                options,
                allow_int_to_float,
            )?,
            Command::Delete { table, filter } => {
                self.sql_change_rows(&table, None, filter, options, allow_int_to_float)?
            }
            _ => return Err(Error::Invalid("expected SQL mutation".into())),
        };
        Ok(StatementResult {
            affected_rows,
            ..StatementResult::default()
        })
    }
    fn sql_change_rows(
        &mut self,
        name: &str,
        assignments: Option<Vec<(String, Value)>>,
        filter: Option<Filter>,
        options: QueryOptions,
        allow_int_to_float: bool,
    ) -> Result<u64> {
        let table = self.active_catalog().table(name)?.clone();
        let mut query = Query::new(name);
        query.filter = filter;
        let (mut scan, predicate) = crate::mutation_scan::MutationScan::plan(self, &query)?;
        let mut updates = Vec::new();
        let mut seen = HashSet::new();
        if let Some(assignments) = &assignments {
            if assignments.is_empty() {
                return Err(Error::Invalid("UPDATE requires assignments".into()));
            }
            for (name, value) in assignments {
                let index = table
                    .schema
                    .columns
                    .iter()
                    .position(|c| c.name == *name)
                    .ok_or_else(|| Error::Invalid("unknown UPDATE column".into()))?;
                if !seen.insert(index) {
                    return Err(Error::Invalid("duplicate UPDATE column".into()));
                }
                let column = &table.schema.columns[index];
                let promoted = if allow_int_to_float
                    && column.data_type == crate::DataType::Float
                    && let Value::Integer(i) = value
                {
                    Value::Float(*i as f64)
                } else {
                    value.clone()
                };
                if promoted
                    .data_type()
                    .map_or(!column.nullable, |ty| ty != column.data_type)
                {
                    return Err(Error::Invalid(
                        "UPDATE value type or NOT NULL constraint".into(),
                    ));
                }
                updates.push((index, promoted));
            }
        }
        let change = |db: &mut Self, id, mut row: Vec<Value>| {
            if assignments.is_some() {
                for (column, value) in &updates {
                    row[*column] = value.clone();
                }
                db.update(name, id, &row)
            } else {
                db.delete(name, id).map(|_| ())
            }
        };
        let mut count = 0u64;
        if let Some(rows) = scan.native_targets(self, &table, predicate.as_ref(), options)? {
            count = rows.len() as u64;
            for (id, row) in rows {
                change(self, id, row)?;
            }
        } else {
            let types = table
                .schema
                .columns
                .iter()
                .map(|c| c.data_type)
                .collect::<Vec<_>>();
            let mut cursor = table.heap().cursor();
            loop {
                // UPDATE is in-place and assignments are constants: no heap relocation,
                // no inserted rows, and no later predicate can observe a modified row.
                let records = self.read(|view| cursor.next_batch(view, 1024))?;
                if records.is_empty() {
                    break;
                }
                let mut rows = records
                    .iter()
                    .map(|(_, bytes)| decode_table_row(&table, bytes))
                    .collect::<Result<Vec<_>>>()?;
                let batch = ColumnBatch::from_rows(&types, &rows)?;
                for index in opendb_executor::filter(&batch, predicate.as_ref())? {
                    change(self, records[index].0, std::mem::take(&mut rows[index]))?;
                    count += 1;
                }
            }
        }
        if table.analytics.is_some() {
            count += self.sql_change_cold_rows(
                name,
                &table,
                predicate.as_ref(),
                assignments.is_some(),
                &updates,
            )?;
        }
        Ok(count)
    }
    fn sql_change_cold_rows(
        &mut self,
        name: &str,
        table: &crate::Table,
        predicate: Option<&crate::Predicate>,
        is_update: bool,
        updates: &[(usize, Value)],
    ) -> Result<u64> {
        let mut per_seg: std::collections::BTreeMap<u64, Vec<(usize, i64)>> =
            std::collections::BTreeMap::new();
        let mut update_rows: Vec<Vec<Value>> = Vec::new();
        if let Some(pk) = &table.primary_key
            && let Some(p) = predicate
            && let Some(keys) = crate::analytics::primary_key_list_from_predicate(p, pk.column)
        {
            let pk_only = crate::analytics::predicate_only_pk_eq_or(p, pk.column);
            let candidates = self.read(|view| {
                let ids = (crate::BTree { anchor: pk.anchor }).get_many(view, &keys)?;
                let mut out = Vec::new();
                for (key, id_opt) in keys.iter().zip(ids) {
                    if let Some(id) = id_opt
                        && crate::analytics::is_cold_record(id)
                    {
                        out.push((id, *key));
                    }
                }
                Ok(out)
            })?;
            for (rid, pk_key) in candidates {
                if !is_update && pk_only {
                    let (seg_id, row_idx) = crate::analytics::decode_cold_record(rid);
                    per_seg.entry(seg_id).or_default().push((row_idx, pk_key));
                    continue;
                }
                let Some(mut row) = self.get(name, rid)? else {
                    continue;
                };
                if pk_only || opendb_executor::matches_row(&row, Some(p))? {
                    let (seg_id, row_idx) = crate::analytics::decode_cold_record(rid);
                    per_seg.entry(seg_id).or_default().push((row_idx, pk_key));
                    if is_update {
                        for (col, val) in updates {
                            row[*col] = val.clone();
                        }
                        update_rows.push(row);
                    }
                }
            }
        } else {
            let mut need = if is_update {
                vec![true; table.schema.columns.len()]
            } else {
                vec![false; table.schema.columns.len()]
            };
            if !is_update {
                if let Some(pk) = &table.primary_key
                    && let Some(flag) = need.get_mut(pk.column)
                {
                    *flag = true;
                }
                if let Some(p) = predicate {
                    p.mark_columns(&mut need);
                }
            }
            let (segs, rows) = crate::analytics::scan_cold_delete_targets(
                self, name, !is_update, predicate, &need,
            )?;
            if !is_update {
                per_seg = segs;
            } else {
                let pk_col = table
                    .primary_key
                    .as_ref()
                    .ok_or_else(|| Error::Invalid("analytics update requires primary key".into()))?
                    .column;
                for (rid, mut row) in rows {
                    let pk_key = crate::integer_key(&row, pk_col)?;
                    let (seg_id, row_idx) = crate::analytics::decode_cold_record(rid);
                    per_seg.entry(seg_id).or_default().push((row_idx, pk_key));
                    for (col, val) in updates {
                        row[*col] = val.clone();
                    }
                    update_rows.push(row);
                }
            }
        }
        if per_seg.is_empty() {
            return Ok(0);
        }
        let deleted = crate::analytics::delete_cold_matches(self, name, per_seg, &[])?;
        for row in update_rows {
            self.raw_insert(name, &row)?;
        }
        Ok(deleted)
    }
}

impl Database {
    pub(crate) fn normalization_fallback(
        &mut self,
        q: &crate::Query,
        parameters: &[Value],
    ) -> bool {
        let Ok(table) = self.active_catalog().table(&q.table) else {
            return self.has_views_meta();
        };
        if q.select.iter().any(|s| {
            matches!(
                s,
                crate::SelectItem::Aggregate {
                    expression: crate::AggregateExpr::SumInteger(col),
                    ..
                } if table
                    .schema
                    .columns
                    .iter()
                    .any(|c| c.name == *col && c.data_type == crate::DataType::Float)
            )
        }) {
            return true;
        }
        if !q.select.iter().any(|s| {
            matches!(
                s,
                crate::SelectItem::Aggregate {
                    expression: crate::AggregateExpr::CountDistinctNonemptyText { .. },
                    ..
                }
            )
        }) {
            return false;
        }
        matches!(self.plan_query(q, parameters), Err(Error::Unsupported(_)))
    }
}
