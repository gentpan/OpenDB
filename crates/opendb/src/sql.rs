use crate::{
    AccessPath, ColumnBatch, Database, Error, Filter, OutputColumn, Query, QueryOptions,
    QueryStream, Result, StreamOptions, Value, decode_table_row,
};
use opendb_sql::Command;
use std::collections::HashSet;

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
    syntax: opendb_sql::PreparedSql,
}
impl PreparedStatement {
    pub fn parameter_count(&self) -> usize {
        self.syntax.parameter_count()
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
        self.stream_command(opendb_sql::parse(sql, parameters)?, options)
    }
    pub fn stream_prepared<'db>(
        &'db mut self,
        statement: &PreparedStatement,
        parameters: &[Value],
        options: StreamOptions,
    ) -> Result<QueryStream<'db>> {
        if let Some(query) = statement.syntax.query_template(parameters)? {
            return self.query_stream(query, parameters, options);
        }
        self.stream_command(statement.syntax.bind(parameters)?, options)
    }
    fn stream_command(
        &mut self,
        command: Command,
        options: StreamOptions,
    ) -> Result<QueryStream<'_>> {
        let Command::Query(query) = command else {
            return Err(Error::Unsupported("streaming requires SELECT".into()));
        };
        self.query_stream(&query, &[], options)
    }
    /// Prepare syntax without retaining a database borrow or physical plan.
    /// Table existence, columns and value types are checked when executed.
    pub fn prepare(&self, sql: &str) -> Result<PreparedStatement> {
        self.storage.healthy()?;
        Ok(PreparedStatement {
            syntax: opendb_sql::prepare(sql)?,
        })
    }
    pub fn execute_prepared(
        &mut self,
        statement: &PreparedStatement,
        parameters: &[Value],
    ) -> Result<StatementResult> {
        self.execute_prepared_with_options(statement, parameters, QueryOptions::default())
    }
    pub fn execute_prepared_with_options(
        &mut self,
        statement: &PreparedStatement,
        parameters: &[Value],
        options: QueryOptions,
    ) -> Result<StatementResult> {
        if let Some(query) = statement.syntax.query_template(parameters)? {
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
        if let Some(insert) = statement.syntax.parameter_insert(parameters)? {
            if insert.row_width
                != self
                    .active_catalog()
                    .table(insert.table)?
                    .schema
                    .columns
                    .len()
            {
                return Err(Error::Invalid("INSERT value count".into()));
            }
            let count = insert.values.len() / insert.row_width;
            self.insert_parameter_batch(insert.table, insert.values, insert.row_width)?;
            return Ok(StatementResult {
                affected_rows: count as u64,
                ..StatementResult::default()
            });
        }
        if let Some(insert) = statement.syntax.borrowed_insert(parameters)? {
            let width = self
                .active_catalog()
                .table(insert.table)?
                .schema
                .columns
                .len();
            if insert.rows.iter().any(|row| row.len() != width) {
                return Err(Error::Invalid("INSERT value count".into()));
            }
            let count = insert.rows.len() as u64;
            self.insert_borrowed_batch(insert.table, &insert.rows)?;
            return Ok(StatementResult {
                affected_rows: count,
                ..StatementResult::default()
            });
        }
        self.execute_command(statement.syntax.bind(parameters)?, options)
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
        let command = opendb_sql::parse(sql, parameters)?;
        self.execute_command(command, options)
    }
    fn execute_command(
        &mut self,
        command: Command,
        options: QueryOptions,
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
            Command::Query(query) => {
                let result = self.query(&query, &[], options)?;
                Ok(StatementResult {
                    columns: result.columns,
                    rows: result.rows,
                    affected_rows: 0,
                    access_path: Some(result.access_path),
                })
            }
            // Both insert and insert_batch own one complete statement savepoint.
            command @ Command::Insert { .. } => self.sql_mutation(command),
            command => self.sql_atomic(|db| db.sql_mutation(command)),
        }
    }
    fn sql_atomic<T>(&mut self, operation: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        let previous = self.pending.clone();
        let explicit = previous.is_some();
        if !explicit {
            self.begin()?;
        }
        match operation(self) {
            Ok(value) => {
                if !explicit {
                    self.commit()?;
                }
                Ok(value)
            }
            Err(error) => {
                self.pending = previous;
                self.column_cache.clear();
                Err(error)
            }
        }
    }
    fn sql_mutation(&mut self, command: Command) -> Result<StatementResult> {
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
                    let width = self.active_catalog().table(&table)?.schema.columns.len();
                    if rows.is_empty() {
                        return Err(Error::Invalid("INSERT requires rows".into()));
                    }
                    if rows.iter().any(|row| row.len() != width) {
                        return Err(Error::Invalid("INSERT value count".into()));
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
                let indices = if columns.is_empty() {
                    (0..schema.columns.len()).collect::<Vec<_>>()
                } else {
                    columns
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
                        .collect::<Result<Vec<_>>>()?
                };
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
                    for (index, value) in indices.iter().zip(row) {
                        values[*index] = value;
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
            } => self.sql_change_rows(&table, Some(assignments), filter)?,
            Command::Delete { table, filter } => self.sql_change_rows(&table, None, filter)?,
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
    ) -> Result<u64> {
        let table = self.active_catalog().table(name)?.clone();
        let mut query = Query::new(name);
        query.filter = filter;
        let plan = self.plan_query(&query, &[])?;
        let predicate = plan.predicate;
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
                if value
                    .data_type()
                    .map_or(!column.nullable, |ty| ty != column.data_type)
                {
                    return Err(Error::Invalid(
                        "UPDATE value type or NOT NULL constraint".into(),
                    ));
                }
                updates.push((index, value.clone()));
            }
        }
        match plan.access_path {
            AccessPath::Empty => return Ok(0),
            AccessPath::PrimaryKeyLookup(key) => {
                let pk = table
                    .primary_key
                    .as_ref()
                    .ok_or_else(|| Error::Corrupt("planned mutation index is absent".into()))?;
                let current = self.read(|view| {
                    let Some(id) = (crate::BTree { anchor: pk.anchor }).get(view, key)? else {
                        return Ok(None);
                    };
                    Ok(Some((id, crate::indexed_row(view, &table, pk, key, id)?)))
                })?;
                let Some((id, mut row)) = current else {
                    return Ok(0);
                };
                if !opendb_executor::matches_row(&row, predicate.as_ref())? {
                    return Ok(0);
                }
                if assignments.is_some() {
                    for (column, value) in updates {
                        row[column] = value;
                    }
                    self.update(name, id, &row)?;
                } else {
                    self.delete(name, id)?;
                }
                return Ok(1);
            }
            _ => {}
        }
        let types = table
            .schema
            .columns
            .iter()
            .map(|c| c.data_type)
            .collect::<Vec<_>>();
        let mut cursor = table.heap().cursor();
        let mut count = 0;
        loop {
            // UPDATE is in-place and assignments are constants: no heap relocation,
            // no inserted rows, and no later predicate can observe a modified row.
            let records = self.read(|view| cursor.next_batch(view, 1024))?;
            if records.is_empty() {
                break;
            }
            let rows = records
                .iter()
                .map(|(_, bytes)| decode_table_row(&table, bytes))
                .collect::<Result<Vec<_>>>()?;
            let batch = ColumnBatch::from_rows(&types, &rows)?;
            for index in opendb_executor::filter(&batch, predicate.as_ref())? {
                if assignments.is_some() {
                    let mut row = rows[index].clone();
                    for (column, value) in &updates {
                        row[*column] = value.clone();
                    }
                    self.update(name, records[index].0, &row)?;
                } else {
                    self.delete(name, records[index].0)?;
                }
                count += 1;
            }
        }
        Ok(count)
    }
}
