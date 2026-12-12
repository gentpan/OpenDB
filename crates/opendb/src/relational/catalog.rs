//! Read-only native catalog table functions. These expose actual OpenDB state,
//! not SQLite emulation or an external execution backend.
use super::*;
use crate::Value;
impl Engine<'_> {
    pub(super) fn catalog_function(
        &mut self,
        name: &str,
        args: &[ast::FunctionArg],
        ctx: &Eval,
    ) -> Result<Option<Relation>> {
        if !matches!(
            name,
            "opendb_tables"
                | "opendb_columns"
                | "opendb_indexes"
                | "opendb_sequences"
                | "opendb_databases"
                | "opendb_info"
                | "opendb_storage_stats"
                | "opendb_table_stats"
        ) {
            return Ok(None);
        }
        let mut rows = vec![];
        let definitions: Vec<(&str, DataType)> = match name {
            "opendb_tables" => {
                if !args.is_empty() {
                    return Err(Error::Invalid("opendb_tables takes no arguments".into()));
                }
                let names = self
                    .db
                    .tables()
                    .filter(|t| !t.schema.name.starts_with("__opendb_"))
                    .map(|t| t.schema.name.clone())
                    .collect::<Vec<_>>();
                for n in names {
                    let r = self.rules(&n)?;
                    rows.push(self.budget.row(vec![
                        Value::Text(n),
                        Value::Text("table".into()),
                        r.ddl
                            .map(|t| Value::Text(ast::Statement::CreateTable(t).to_string()))
                            .unwrap_or(Value::Null),
                    ])?);
                }
                for (n, _, view_sql) in self.list_views()? {
                    rows.push(self.budget.row(vec![
                        Value::Text(n.clone()),
                        Value::Text("view".into()),
                        Value::Text(format!("CREATE VIEW \"{n}\" AS {view_sql}")),
                    ])?);
                }
                vec![
                    ("name", DataType::Text),
                    ("type", DataType::Text),
                    ("sql", DataType::Text),
                ]
            }
            "opendb_columns" => {
                let [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))] = args else {
                    return Err(Error::Invalid(
                        "opendb_columns requires a table name".into(),
                    ));
                };
                let Value::Text(table) = self.eval(e, ctx)? else {
                    return Err(Error::Invalid("catalog table name must be text".into()));
                };
                if table.starts_with("__opendb_") {
                    return Err(Error::Invalid("reserved catalog table".into()));
                }
                let r = self.rules(&table)?;
                for (i, c) in r.schema.columns.iter().enumerate() {
                    rows.push(self.budget.row(vec![
                            Value::Integer(i as i64),
                            Value::Text(c.name.clone()),
                            Value::Text(
                                match c.data_type {
                                    DataType::Integer => "INTEGER",
                                    DataType::Float => "DOUBLE",
                                    DataType::Text => "TEXT",
                                    DataType::Boolean => "BOOLEAN",
                                    DataType::Blob => "BLOB",
                                }
                                .into(),
                            ),
                            Value::Integer(i64::from(!c.nullable)),
                            r.defaults[i]
                                .as_ref()
                                .map_or(Value::Null, |e| Value::Text(e.to_string())),
                            Value::Integer(
                                r.primary
                                    .iter()
                                    .position(|p| *p == i)
                                    .map_or(0, |p| p as i64 + 1),
                            ),
                        ])?);
                }
                vec![
                    ("cid", DataType::Integer),
                    ("name", DataType::Text),
                    ("type", DataType::Text),
                    ("notnull", DataType::Integer),
                    ("dflt_value", DataType::Text),
                    ("pk", DataType::Integer),
                ]
            }
            "opendb_sequences" => {
                if !args.is_empty() {
                    return Err(Error::Invalid("opendb_sequences takes no arguments".into()));
                }
                let names = self
                    .db
                    .tables()
                    .filter(|t| !t.schema.name.starts_with("__opendb_"))
                    .map(|t| t.schema.name.clone())
                    .collect::<Vec<_>>();
                for n in names {
                    let r = self.rules(&n)?;
                    if r.auto {
                        rows.push(
                            self.budget
                                .row(vec![Value::Text(n), Value::Integer(r.sequence)])?,
                        );
                    }
                }
                vec![("name", DataType::Text), ("seq", DataType::Integer)]
            }
            "opendb_indexes" => {
                if !args.is_empty() {
                    return Err(Error::Invalid("opendb_indexes takes no arguments".into()));
                }
                if self.db.has_sql_indexes() {
                    for (_, row) in self.mutation_records(super::index::INDEX_META)? {
                        if let [
                            Value::Integer(_),
                            Value::Text(idx_name),
                            Value::Text(definition),
                            Value::Text(table_name),
                            ..,
                        ] = row.values.as_slice()
                            && !idx_name.starts_with("__opendb_")
                            && !table_name.starts_with("__opendb_")
                        {
                            rows.push(self.budget.row(vec![
                                Value::Text(idx_name.clone()),
                                Value::Text(table_name.clone()),
                                Value::Text(definition.clone()),
                            ])?);
                        }
                    }
                }
                vec![
                    ("name", DataType::Text),
                    ("table_name", DataType::Text),
                    ("definition", DataType::Text),
                ]
            }
            "opendb_databases" => {
                if !args.is_empty() {
                    return Err(Error::Invalid("opendb_databases takes no arguments".into()));
                }
                let main_path = self
                    .db
                    .path()
                    .map(|p| p.display().to_string())
                    .unwrap_or_else(|| ":memory:".to_string());
                rows.push(self.budget.row(vec![
                    Value::Text("main".into()),
                    Value::Text("opendb".into()),
                    Value::Text(main_path),
                ])?);
                for (alias, kind, path) in self.db.attached_databases() {
                    rows.push(self.budget.row(vec![
                        Value::Text(alias),
                        Value::Text(kind),
                        Value::Text(path),
                    ])?);
                }
                vec![
                    ("name", DataType::Text),
                    ("type", DataType::Text),
                    ("path", DataType::Text),
                ]
            }
            "opendb_storage_stats" => {
                if !args.is_empty() {
                    return Err(Error::Invalid(
                        "opendb_storage_stats takes no arguments".into(),
                    ));
                }
                let s = self.db.storage_summary()?;
                let page_size = s.page_size as u64;
                rows.push(self.budget.row(vec![
                    Value::Integer(page_size as i64),
                    Value::Integer(s.page_count as i64),
                    Value::Integer(s.page_count.saturating_mul(page_size) as i64),
                    Value::Integer(s.wal_bytes as i64),
                    Value::Integer(s.freelist_pages as i64),
                    Value::Integer(s.freelist_pages.saturating_mul(page_size) as i64),
                ])?);
                vec![
                    ("page_size", DataType::Integer),
                    ("page_count", DataType::Integer),
                    ("total_bytes", DataType::Integer),
                    ("wal_bytes", DataType::Integer),
                    ("freelist_pages", DataType::Integer),
                    ("freelist_bytes", DataType::Integer),
                ]
            }
            "opendb_table_stats" => {
                if !args.is_empty() {
                    return Err(Error::Invalid(
                        "opendb_table_stats takes no arguments".into(),
                    ));
                }
                let s = self.db.storage_stats()?;
                let page_size = s.page_size as u64;
                for t in s.tables {
                    let total_pages = t.heap_pages
                        + t.overflow_pages
                        + t.pk_pages
                        + t.analytics_pages
                        + t.secondary_index_pages;
                    rows.push(self.budget.row(vec![
                        Value::Text(t.name),
                        Value::Integer(total_pages as i64),
                        Value::Integer(total_pages.saturating_mul(page_size) as i64),
                        Value::Integer(t.heap_pages as i64),
                        Value::Integer(t.overflow_pages as i64),
                        Value::Integer(t.pk_pages as i64),
                        Value::Integer(t.analytics_pages as i64),
                        Value::Integer(t.secondary_index_pages as i64),
                    ])?);
                }
                vec![
                    ("name", DataType::Text),
                    ("total_pages", DataType::Integer),
                    ("total_bytes", DataType::Integer),
                    ("heap_pages", DataType::Integer),
                    ("overflow_pages", DataType::Integer),
                    ("pk_pages", DataType::Integer),
                    ("analytics_pages", DataType::Integer),
                    ("secondary_index_pages", DataType::Integer),
                ]
            }
            _ => {
                if !args.is_empty() {
                    return Err(Error::Invalid("opendb_info takes no arguments".into()));
                }
                let i = self.db.info();
                rows.push(self.budget.row(vec![
                    Value::Integer(i.page_count as i64),
                    Value::Integer(crate::PAGE_SIZE as i64),
                    Value::Integer(i.generation as i64),
                    Value::Integer(i.feature_flags as i64),
                ])?);
                vec![
                    ("page_count", DataType::Integer),
                    ("page_size", DataType::Integer),
                    ("generation", DataType::Integer),
                    ("features", DataType::Integer),
                ]
            }
        };
        Ok(Some(Relation {
            fields: Arc::new(
                definitions
                    .into_iter()
                    .map(|(n, t)| Field {
                        qualifier: Some(name.into()),
                        name: n.into(),
                        data_type: t,
                        nullable: true,
                    })
                    .collect(),
            ),
            rows,
        }))
    }
}
impl Database {
    /// Restore an AUTOINCREMENT watermark in the same transaction as imported rows.
    /// Reject lower-than-live keys; it never commits a caller's active transaction.
    pub fn set_sql_sequence(&mut self, table: &str, sequence: i64) -> Result<()> {
        if sequence < 0 || table.starts_with("__opendb_") {
            return Err(Error::Invalid("invalid sequence watermark".into()));
        }
        self.sql_atomic(|db| {
            let mut e = Engine::new(db, &[], QueryOptions::default(), CancellationToken::new());
            let mut rules = e.rules(table)?;
            if !rules.auto {
                return Err(Error::Invalid("table has no AUTOINCREMENT sequence".into()));
            }
            if let Some(max) = e.db.maximum_integer_key(table)?
                && max > sequence
            {
                return Err(Error::Invalid("sequence watermark below live IDs".into()));
            }
            rules.sequence = sequence;
            e.persist_sequence(&rules)
        })
    }
}

impl Database {
    pub fn describe_sql(
        &mut self,
        sql: &str,
        parameters: &[Value],
    ) -> Result<crate::StatementResult> {
        self.storage.healthy()?;
        self.materialize_tx_staging()?;
        if let Ok(opendb_sql::Command::Query(mut query)) = opendb_sql::parse(sql, parameters)
            && !self.normalization_fallback(&query, parameters)
        {
            query.limit = Some(0);
            let stream = self.query_stream(&query, &[], Default::default())?;
            return Ok(crate::StatementResult {
                columns: stream.columns().to_vec(),
                ..Default::default()
            });
        }
        let (statement, count) = opendb_sql::relational_syntax(sql)?;
        if count != parameters.len() {
            return Err(Error::Invalid("SQL parameter count mismatch".into()));
        }
        let ast::Statement::Query(mut query) = *statement else {
            return Err(Error::Unsupported("describe requires SELECT".into()));
        };
        query.limit_clause = Some(ast::LimitClause::LimitOffset {
            limit: Some(ast::Expr::Value(
                ast::Value::Number("0".into(), false).into(),
            )),
            offset: None,
            limit_by: vec![],
        });
        let mut engine = Engine::new(
            self,
            parameters,
            QueryOptions::default(),
            CancellationToken::new(),
        );
        engine.describing = true;
        let relation = engine.query(&query)?;
        Ok(crate::StatementResult {
            columns: relation
                .fields
                .iter()
                .map(|f| crate::OutputColumn {
                    name: f.name.clone(),
                    data_type: f.data_type,
                    nullable: f.nullable,
                })
                .collect(),
            ..Default::default()
        })
    }
}
