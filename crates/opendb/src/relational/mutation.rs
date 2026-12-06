//! Statement-atomic expression mutations over the native heap and integer index.
use super::expr::{has_aggregate, truth};
use super::index::IndexDef;
use super::*;
use crate::{Query, RecordId, decode_table_row, mutation_scan::MutationScan};
use std::collections::HashSet;
impl Engine<'_> {
    pub(super) fn mutation(&mut self, s: &ast::Statement) -> Result<StatementResult> {
        match s {
            ast::Statement::Call(f) => {
                let fn_name = object(&f.name)?;
                if f.over.is_some() || f.filter.is_some() {
                    return unsupported("CALL");
                }
                if fn_name == "create_fts_index" {
                    let (args, distinct) = super::expr::function_args(f)?;
                    if distinct {
                        return Err(Error::Invalid("create_fts_index arguments".into()));
                    }
                    self.call_create_fts_index(args)?;
                    return Ok(StatementResult::default());
                }
                if fn_name == "drop_fts_index" {
                    let (args, distinct) = super::expr::function_args(f)?;
                    if distinct {
                        return Err(Error::Invalid("drop_fts_index arguments".into()));
                    }
                    self.call_drop_fts_index(args)?;
                    return Ok(StatementResult::default());
                }
                if fn_name == "opendb_compact_analytics" {
                    let (args, distinct) = super::expr::function_args(f)?;
                    if distinct || args.len() != 1 {
                        return Err(Error::Invalid("opendb_compact_analytics arguments".into()));
                    }
                    let ctx = Eval::new(Arc::new(vec![]), self.budget.row(vec![])?);
                    let Value::Text(table) = self.eval(super::expr::arg_expr(&args[0])?, &ctx)?
                    else {
                        return Err(Error::Invalid("table argument type".into()));
                    };
                    if self.db.in_transaction() {
                        return Err(Error::Invalid(
                            "analytics compaction requires committed state".into(),
                        ));
                    }
                    self.db.compact_analytics(&table)?;
                    return Ok(StatementResult::default());
                }
                if fn_name != "opendb_set_sequence" {
                    return unsupported("CALL");
                }
                let (args, distinct) = super::expr::function_args(f)?;
                if distinct || args.len() != 2 {
                    return Err(Error::Invalid("opendb_set_sequence arguments".into()));
                }
                let ctx = Eval::new(Arc::new(vec![]), self.budget.row(vec![])?);
                let table = self.eval(super::expr::arg_expr(&args[0])?, &ctx)?;
                let sequence = self.eval(super::expr::arg_expr(&args[1])?, &ctx)?;
                let (Value::Text(table), Value::Integer(sequence)) = (table, sequence) else {
                    return Err(Error::Invalid("sequence argument types".into()));
                };
                self.db.set_sql_sequence(&table, sequence)?;
                Ok(StatementResult::default())
            }
            ast::Statement::CreateTable(t) => self.create_sql_table(t),
            ast::Statement::CreateIndex(i) => self.create_index(i, false),
            ast::Statement::CreateView(v) => self.create_view(v),
            ast::Statement::AlterTable(t) => self.alter_sql_table(t),
            ast::Statement::Drop {
                object_type,
                if_exists,
                names,
                cascade,
                restrict: _,
                purge: false,
                temporary: false,
                table: None,
            } => self.drop_statement(*object_type, *if_exists, names, *cascade),
            ast::Statement::Copy {
                source,
                to,
                target,
                options,
                legacy_options,
                payload,
            } => self.copy_statement(
                source,
                *to,
                target,
                options,
                legacy_options,
                payload.as_ref(),
            ),
            ast::Statement::Insert(i) => self.insert_statement(i),
            ast::Statement::Update(u) => {
                if !u.optimizer_hints.is_empty()
                    || u.from.is_some()
                    || u.output.is_some()
                    || u.or.is_some()
                    || !u.order_by.is_empty()
                    || u.limit.is_some()
                    || u.settings.is_some()
                    || u.on_cluster.is_some()
                {
                    return unsupported("UPDATE modifier");
                }
                let (name, fields) = self.mutation_target(&u.table)?;
                let rules = self.rules(&name)?;
                let assignments = self.bind_assignments(&u.assignments, &fields)?;
                let returning = self.returning(u.returning.as_deref(), &fields)?;
                if let Some(e) = &u.selection {
                    self.validate_expr(e, &fields, &[])?;
                }
                let has_analytics = self.db.active_catalog().table(&name)?.analytics.is_some();
                let mut records =
                    self.filtered_mutation_records(&name, fields.clone(), u.selection.as_ref())?;
                if has_analytics {
                    let table = self.db.active_catalog().table(&name)?.clone();
                    let (_exact, predicate) = self.bind_analytics_predicate(
                        &name,
                        &table,
                        &fields,
                        u.selection.as_ref(),
                    )?;
                    let all_cols = vec![true; table.schema.columns.len()];
                    let (_seg_map, cold_rows) = crate::analytics::scan_cold_delete_targets(
                        self.db,
                        &name,
                        false,
                        predicate.as_ref(),
                        &all_cols,
                    )?;
                    for (id, values) in cold_rows {
                        let row = self.budget.row(values)?;
                        if let Some(e) = &u.selection
                            && truth(&self.eval(e, &Eval::new(fields.clone(), row.clone()))?)?
                                != Some(true)
                        {
                            continue;
                        }
                        records.push((id, row));
                    }
                }
                let mut changes = vec![];
                for (id, row) in records {
                    let ctx = Eval::new(fields.clone(), row.clone());
                    let mut values = row.values.clone();
                    for (index, e) in &assignments {
                        let mut val = self.eval(e, &ctx)?;
                        if self.parameters.is_empty()
                            && rules.schema.columns[*index].data_type == DataType::Float
                            && let Value::Integer(i) = val
                        {
                            val = Value::Float(i as f64);
                        }
                        values[*index] = val;
                    }
                    self.db
                        .active_catalog()
                        .table(&name)?
                        .schema
                        .validate_row(&values)?;
                    changes.push((id, self.budget.row(values)?));
                }
                let unique_indexes: Vec<IndexDef> = if has_analytics {
                    self.indexes(Some(&name))?
                        .into_iter()
                        .filter(|ix| ix.unique)
                        .collect()
                } else {
                    Vec::new()
                };
                let mut result = self.return_result(&returning, &fields);
                for (id, row) in changes {
                    self.budget.step()?;
                    self.check_row(&rules, &row.values)?;
                    if !self.conflicts(&rules, &row.values, Some(id))?.is_empty() {
                        return Err(Error::Invalid("unique constraint failed".into()));
                    }
                    let old = self
                        .db
                        .get(&name, id)?
                        .ok_or_else(|| Error::Invalid("missing UPDATE row".into()))?;
                    self.check_parent_update(&rules, id, &old, &row.values)?;
                    if crate::analytics::is_cold_record(id) {
                        let pk_col = self
                            .db
                            .active_catalog()
                            .table(&name)?
                            .primary_key
                            .as_ref()
                            .ok_or_else(|| {
                                Error::Invalid("analytics update requires primary key".into())
                            })?
                            .column;
                        let pk_key = crate::integer_key(&old, pk_col)?;
                        let (seg_id, row_idx) = crate::analytics::decode_cold_record(id);
                        let mut per_seg = std::collections::BTreeMap::new();
                        per_seg.insert(seg_id, vec![(row_idx, pk_key)]);
                        crate::analytics::delete_cold_matches(
                            self.db,
                            &name,
                            per_seg,
                            &unique_indexes,
                        )?;
                        let new_id = self.db.raw_insert(&name, &row.values)?;
                        self.indexes_insert(&name, new_id, &row.values)?;
                    } else {
                        self.indexes_remove(&name, id, &old)?;
                        let new_id = self.db.sql_update_row(&name, id, &row.values)?;
                        self.indexes_insert(&name, new_id, &row.values)?;
                    }
                    self.return_row(&mut result, &returning, fields.clone(), row)?;
                    result.affected_rows += 1;
                }
                if result.affected_rows > 0 {
                    self.refresh_fts_if_indexed(&name)?;
                }
                self.tables.clear();
                Ok(result)
            }
            ast::Statement::Delete(d) => {
                if !d.optimizer_hints.is_empty()
                    || !d.tables.is_empty()
                    || d.using.is_some()
                    || d.output.is_some()
                    || !d.order_by.is_empty()
                    || d.limit.is_some()
                    || d.settings.is_some()
                    || d.on_cluster.is_some()
                {
                    return unsupported("DELETE modifier");
                }
                let ast::FromTable::WithFromKeyword(from) = &d.from else {
                    return unsupported("DELETE FROM");
                };
                if from.len() != 1 {
                    return unsupported("multi-table DELETE");
                }
                let (name, fields) = self.mutation_target(&from[0])?;
                let returning = self.returning(d.returning.as_deref(), &fields)?;
                if let Some(e) = &d.selection {
                    self.validate_expr(e, &fields, &[])?;
                }
                let child_rules = self.child_rules(&name)?;
                let independent = returning.is_empty() && child_rules.is_empty();
                let batch_cascade = returning.is_empty()
                    && !child_rules.is_empty()
                    && self.can_batch_cascade(&name, &child_rules)?;
                let has_analytics = self.db.active_catalog().table(&name)?.analytics.is_some();
                if independent && has_analytics {
                    let affected =
                        self.delete_analytics_independent(&name, &fields, d.selection.as_ref())?;
                    let mut result = self.return_result(&returning, &fields);
                    result.affected_rows = affected;
                    if affected > 0 {
                        self.refresh_fts_if_indexed(&name)?;
                    }
                    self.tables.clear();
                    return Ok(result);
                }
                let retained = if independent {
                    Some(self.delete_retained_columns(&name, &fields, d.selection.as_ref())?)
                } else {
                    None
                };
                let mut records = self.filtered_mutation_records_projected(
                    &name,
                    fields.clone(),
                    d.selection.as_ref(),
                    retained.as_deref(),
                )?;
                if has_analytics && !independent {
                    let table = self.db.active_catalog().table(&name)?.clone();
                    let (_exact, pred) = self.bind_analytics_predicate(
                        &name,
                        &table,
                        &fields,
                        d.selection.as_ref(),
                    )?;
                    let all_cols = vec![true; table.schema.columns.len()];
                    let (_seg_map, cold_rows) = crate::analytics::scan_cold_delete_targets(
                        self.db,
                        &name,
                        false,
                        pred.as_ref(),
                        &all_cols,
                    )?;
                    for (id, values) in cold_rows {
                        let row = self.budget.row(values)?;
                        if let Some(e) = &d.selection
                            && truth(&self.eval(e, &Eval::new(fields.clone(), row.clone()))?)?
                                != Some(true)
                        {
                            continue;
                        }
                        records.push((id, row));
                    }
                }
                let mut result = self.return_result(&returning, &fields);
                if (independent || batch_cascade) && !records.is_empty() {
                    self.rules(&name)?;
                    if batch_cascade {
                        self.delete_cascade_batch(&name, &records, &child_rules)?;
                    } else {
                        self.delete_independent_rows(&name, &records)?;
                    }
                    result.affected_rows = records.len() as u64;
                    self.refresh_fts_if_indexed(&name)?;
                    self.tables.clear();
                    return Ok(result);
                }
                let mut deleting = HashSet::new();
                for (id, row) in records {
                    self.budget.step()?;
                    if !self.delete_checked(&name, id, &mut deleting, 0)? {
                        continue;
                    }
                    self.return_row(&mut result, &returning, fields.clone(), row)?;
                    result.affected_rows += 1;
                }
                if result.affected_rows > 0 {
                    self.refresh_fts_if_indexed(&name)?;
                }
                self.tables.clear();
                Ok(result)
            }
            _ => unsupported("statement"),
        }
    }

    fn copy_statement(
        &mut self,
        source: &ast::CopySource,
        to: bool,
        target: &ast::CopyTarget,
        options: &[ast::CopyOption],
        legacy_options: &[ast::CopyLegacyOption],
        payload: Option<&ast::CopyPayload>,
    ) -> Result<StatementResult> {
        use crate::io_formats::{FileFormat, FormatOptions, ParquetCodec, TableData, coerce_value};
        if payload.is_some() {
            return unsupported("COPY inline payload");
        }
        let ast::CopyTarget::File { filename } = target else {
            return unsupported("COPY target (only file paths are supported)");
        };
        let mut opts = FormatOptions::default();
        for opt in options {
            match opt {
                ast::CopyOption::Format(id) => {
                    let f = ident(id);
                    opts.format = Some(match f.as_str() {
                        "csv" | "tsv" => FileFormat::Csv,
                        "json" => FileFormat::Json,
                        "ndjson" | "jsonl" => FileFormat::Ndjson,
                        "parquet" | "pq" => FileFormat::Parquet,
                        _ => return unsupported(&format!("COPY FORMAT '{f}'")),
                    });
                }
                ast::CopyOption::Header(h) => opts.header = Some(*h),
                ast::CopyOption::Delimiter(c) => opts.delimiter = Some(*c),
                ast::CopyOption::Quote(c) => opts.quote = Some(*c),
                ast::CopyOption::Null(s) => opts.null_str = Some(s.clone()),
                ast::CopyOption::Encoding(s) => {
                    let lc = s.to_ascii_lowercase();
                    opts.compression = Some(match lc.as_str() {
                        "snappy" => ParquetCodec::Snappy,
                        "lz4" | "lz4_raw" => ParquetCodec::Lz4Raw,
                        "uncompressed" | "none" => ParquetCodec::Uncompressed,
                        _ => return unsupported(&format!("COPY COMPRESSION/ENCODING '{s}'")),
                    });
                }
                _ => return unsupported("COPY option"),
            }
        }
        for lopt in legacy_options {
            match lopt {
                ast::CopyLegacyOption::Header => opts.header = Some(true),
                ast::CopyLegacyOption::Delimiter(c) => opts.delimiter = Some(*c),
                ast::CopyLegacyOption::Null(s) => opts.null_str = Some(s.clone()),
                ast::CopyLegacyOption::Parquet => opts.format = Some(FileFormat::Parquet),
                ast::CopyLegacyOption::Json(_) => opts.format = Some(FileFormat::Json),
                ast::CopyLegacyOption::Csv(csv_opts) => {
                    opts.format = Some(FileFormat::Csv);
                    for co in csv_opts {
                        match co {
                            ast::CopyLegacyCsvOption::Header => opts.header = Some(true),
                            ast::CopyLegacyCsvOption::Quote(c) => opts.quote = Some(*c),
                            _ => return unsupported("COPY CSV legacy option"),
                        }
                    }
                }
                _ => return unsupported("COPY legacy option"),
            }
        }

        if to {
            let td = match source {
                ast::CopySource::Query(q) => {
                    let rel = self.query(q)?;
                    TableData {
                        columns: rel
                            .fields
                            .iter()
                            .map(|f| (f.name.clone(), f.data_type))
                            .collect(),
                        rows: rel.rows.into_iter().map(|r| r.values.clone()).collect(),
                    }
                }
                ast::CopySource::Table {
                    table_name,
                    columns,
                } => {
                    let name = object(table_name)?;
                    let rel = self.native_table(&name)?;
                    if columns.is_empty() {
                        TableData {
                            columns: rel
                                .fields
                                .iter()
                                .map(|f| (f.name.clone(), f.data_type))
                                .collect(),
                            rows: rel.rows.into_iter().map(|r| r.values.clone()).collect(),
                        }
                    } else {
                        let col_indices: Vec<usize> = columns
                            .iter()
                            .map(|c| {
                                let cname = ident(c);
                                rel.fields
                                    .iter()
                                    .position(|f| f.name == cname)
                                    .ok_or_else(|| Error::Invalid("unknown COPY TO column".into()))
                            })
                            .collect::<Result<Vec<_>>>()?;
                        let out_cols = col_indices
                            .iter()
                            .map(|&i| (rel.fields[i].name.clone(), rel.fields[i].data_type))
                            .collect();
                        let out_rows = rel
                            .rows
                            .into_iter()
                            .map(|r| col_indices.iter().map(|&i| r.values[i].clone()).collect())
                            .collect();
                        TableData {
                            columns: out_cols,
                            rows: out_rows,
                        }
                    }
                }
            };
            let written =
                crate::io_formats::write_file(std::path::Path::new(filename), &td, &opts)?;
            return Ok(StatementResult {
                affected_rows: written,
                ..Default::default()
            });
        }

        // COPY FROM
        let ast::CopySource::Table {
            table_name,
            columns,
        } = source
        else {
            return Err(Error::Invalid("COPY FROM requires a target table".into()));
        };
        let name = object(table_name)?;
        if name.starts_with("__opendb_") {
            return Err(Error::Invalid("reserved SQL schema name".into()));
        }
        let mut rules = self.rules(&name)?;
        let fields = super::schema::fields(&rules.schema);
        let col_indices: Vec<usize> = if columns.is_empty() {
            (0..fields.len()).collect()
        } else {
            let mut seen = HashSet::new();
            columns
                .iter()
                .map(|c| {
                    let cname = ident(c);
                    let idx = fields
                        .iter()
                        .position(|f| f.name == cname)
                        .ok_or_else(|| Error::Invalid("unknown COPY FROM column".into()))?;
                    if !seen.insert(idx) {
                        return Err(Error::Invalid("duplicate COPY FROM column".into()));
                    }
                    Ok(idx)
                })
                .collect::<Result<Vec<_>>>()?
        };

        let td = crate::io_formats::read_file_or_glob(filename, &opts)?;
        if td.columns.len() != col_indices.len() {
            return Err(Error::Invalid(format!(
                "COPY FROM column count mismatch: file has {}, table target expects {}",
                td.columns.len(),
                col_indices.len()
            )));
        }

        let no_extra_rules = rules.checks.is_empty()
            && rules.foreign.is_empty()
            && rules.unique.len() <= usize::from(!rules.primary.is_empty())
            && rules.defaults.iter().all(Option::is_none)
            && self.indexes(Some(&name))?.is_empty()
            && col_indices == (0..fields.len()).collect::<Vec<_>>();

        let mut affected = 0u64;
        if no_extra_rules {
            let mut batch = Vec::with_capacity(4096);
            for raw_row in td.rows {
                self.budget.step()?;
                let mut vals = Vec::with_capacity(fields.len());
                for (src_idx, &dst_idx) in col_indices.iter().enumerate() {
                    let target_ty = fields[dst_idx].data_type;
                    vals.push(coerce_value(raw_row[src_idx].clone(), target_ty));
                }
                batch.push(vals);
                if batch.len() >= 4096 {
                    let count = batch.len() as u64;
                    self.db.raw_insert_batch(&name, &batch)?;
                    affected += count;
                    batch.clear();
                }
            }
            if !batch.is_empty() {
                let count = batch.len() as u64;
                self.db.raw_insert_batch(&name, &batch)?;
                affected += count;
            }
        } else {
            for raw_row in td.rows {
                self.budget.step()?;
                let mut coerced = Vec::with_capacity(col_indices.len());
                for (src_idx, &dst_idx) in col_indices.iter().enumerate() {
                    let target_ty = fields[dst_idx].data_type;
                    coerced.push(coerce_value(raw_row[src_idx].clone(), target_ty));
                }
                let values = self.insert_defaults(&mut rules, &col_indices, &coerced)?;
                self.check_local_row(&rules, &values)?;
                if !self.conflicts(&rules, &values, None)?.is_empty() {
                    return Err(Error::Invalid(
                        "unique constraint failed during COPY FROM".into(),
                    ));
                }
                self.check_foreign_row(&rules, &values)?;
                let id = self.db.raw_insert(&name, &values)?;
                self.indexes_insert(&name, id, &values)?;
                affected += 1;
            }
            self.persist_sequence(&rules)?;
        }
        if affected > 0 {
            self.refresh_fts_if_indexed(&name)?;
        }
        self.tables.clear();
        Ok(StatementResult {
            affected_rows: affected,
            ..Default::default()
        })
    }
    fn insert_statement(&mut self, i: &ast::Insert) -> Result<StatementResult> {
        let ast::TableObject::TableName(name) = &i.table else {
            return unsupported("INSERT target");
        };
        let name = object(name)?;
        if name.starts_with("__opendb_") {
            return Err(Error::Invalid("reserved SQL schema name".into()));
        }
        let (baseline, _) = opendb_sql::relational_syntax(&format!(
            "INSERT INTO \"{}\" VALUES(NULL)",
            name.replace('"', "\"\"")
        ))?;
        if !matches!(
            i.or,
            None | Some(ast::SqliteOnConflict::Ignore | ast::SqliteOnConflict::Replace)
        ) {
            return unsupported("INSERT OR conflict action");
        }
        let is_ignore = i.ignore || matches!(i.or, Some(ast::SqliteOnConflict::Ignore));
        let is_replace = i.replace_into || matches!(i.or, Some(ast::SqliteOnConflict::Replace));
        if (is_ignore && is_replace) || ((is_ignore || is_replace) && i.on.is_some()) {
            return unsupported("conflicting INSERT conflict modifiers");
        }
        let ast::Statement::Insert(mut allowed) = *baseline else {
            unreachable!()
        };
        allowed.table = i.table.clone();
        allowed.columns = i.columns.clone();
        allowed.source = i.source.clone();
        allowed.on = i.on.clone();
        allowed.returning = i.returning.clone();
        allowed.into = i.into;
        allowed.ignore = i.ignore;
        allowed.or = i.or;
        allowed.replace_into = i.replace_into;
        if *i != allowed {
            return unsupported("INSERT modifier");
        }
        let mut rules = self.rules(&name)?;
        let fields = super::schema::fields(&rules.schema);
        let mut seen = HashSet::new();
        let columns = if i.columns.is_empty() {
            if i.source.is_some() {
                (0..fields.len()).collect::<Vec<_>>()
            } else {
                vec![]
            }
        } else {
            i.columns
                .iter()
                .map(|c| {
                    let name = object(c)?;
                    let index = fields
                        .iter()
                        .position(|f| f.name == name)
                        .ok_or_else(|| Error::Invalid("unknown INSERT column".into()))?;
                    if !seen.insert(index) {
                        return Err(Error::Invalid("duplicate INSERT column".into()));
                    }
                    Ok(index)
                })
                .collect::<Result<Vec<_>>>()?
        };
        let returning = self.returning(i.returning.as_deref(), &fields)?;
        let conflict: Option<ast::OnConflict> = match &i.on {
            None => None,
            Some(ast::OnInsert::OnConflict(c)) => Some(c.clone()),
            Some(ast::OnInsert::DuplicateKeyUpdate(assignments)) => {
                let mut rewritten = Vec::with_capacity(assignments.len());
                for a in assignments {
                    rewritten.push(ast::Assignment {
                        target: a.target.clone(),
                        value: rewrite_mysql_values_expr(&a.value)?,
                    });
                }
                Some(ast::OnConflict {
                    conflict_target: None,
                    action: ast::OnConflictAction::DoUpdate(ast::DoUpdate {
                        assignments: rewritten,
                        selection: None,
                    }),
                })
            }
            _ => return unsupported("INSERT conflict action"),
        };
        let target = if let Some(c) = &conflict {
            match &c.conflict_target {
                None => None,
                Some(ast::ConflictTarget::Columns { columns, predicate }) => {
                    let names = columns.iter().map(ident).collect::<Vec<_>>();
                    Some(
                        rules
                            .unique
                            .iter()
                            .position(|u| {
                                u.predicate == *predicate
                                    && u.columns
                                        .iter()
                                        .map(|i| fields[*i].name.clone())
                                        .collect::<Vec<_>>()
                                        == names
                            })
                            .ok_or_else(|| {
                                Error::Invalid(
                                    "ON CONFLICT target does not match a unique key".into(),
                                )
                            })?,
                    )
                }
                _ => return unsupported("ON CONFLICT target"),
            }
        } else {
            None
        };
        let excluded_fields = Arc::new(
            fields
                .iter()
                .cloned()
                .map(|mut f| {
                    f.qualifier = Some("excluded".into());
                    f
                })
                .collect::<Vec<_>>(),
        );
        if let Some(ast::OnConflict {
            action: ast::OnConflictAction::DoUpdate(u),
            ..
        }) = &conflict
        {
            self.outer.push(Eval::new(
                excluded_fields.clone(),
                self.budget.row(vec![Value::Null; fields.len()])?,
            ));
            let binding: Result<()> = (|| {
                self.bind_assignments(&u.assignments, &fields)?;
                if let Some(e) = &u.selection {
                    self.validate_expr(e, &fields, &[])?;
                }
                Ok(())
            })();
            self.outer.pop();
            binding?;
        }
        let input = if let Some(source) = &i.source {
            let relation = self.query(source)?;
            if relation.fields.len() != columns.len() {
                return Err(Error::Invalid("INSERT value count".into()));
            }
            relation.rows
        } else {
            if !i.columns.is_empty() {
                return Err(Error::Invalid("DEFAULT VALUES has no column list".into()));
            }
            vec![self.budget.row(vec![])?]
        };
        let mut result = self.return_result(&returning, &fields);
        for input in input {
            self.budget.step()?;
            let values = self.insert_defaults(&mut rules, &columns, &input.values)?;
            self.check_local_row(&rules, &values)?;
            let conflicts = self.conflicts(&rules, &values, None)?;
            if is_ignore && !conflicts.is_empty() {
                continue;
            }
            if is_replace && !conflicts.is_empty() {
                let mut seen_ids = HashSet::new();
                for (_, id, _) in &conflicts {
                    if seen_ids.insert(*id) {
                        let mut deleting = HashSet::new();
                        self.delete_checked(&name, *id, &mut deleting, 0)?;
                    }
                }
                self.check_foreign_row(&rules, &values)?;
                let id = self.db.raw_insert(&name, &values)?;
                self.indexes_insert(&name, id, &values)?;
                let row = self.budget.row(values)?;
                self.return_row(&mut result, &returning, fields.clone(), row)?;
                result.affected_rows += 1;
                continue;
            }
            let old = conflicts
                .iter()
                .find(|(i, _, _)| target.is_none_or(|t| t == *i));
            let row = if let Some((_, id, old)) = old {
                let c = conflict
                    .as_ref()
                    .ok_or_else(|| Error::Invalid("unique constraint failed".into()))?;
                match &c.action {
                    ast::OnConflictAction::DoNothing => continue,
                    ast::OnConflictAction::DoUpdate(u) => {
                        self.outer
                            .push(Eval::new(excluded_fields.clone(), self.budget.row(values)?));
                        let updated: Result<Option<Row>> = (|| {
                            let assignments = self.bind_assignments(&u.assignments, &fields)?;
                            let ctx = Eval::new(fields.clone(), old.clone());
                            if let Some(e) = &u.selection
                                && truth(&self.eval(e, &ctx)?)? != Some(true)
                            {
                                return Ok(None);
                            }
                            let mut values = old.values.clone();
                            for (index, e) in assignments {
                                let mut val = self.eval(&e, &ctx)?;
                                if self.parameters.is_empty()
                                    && rules.schema.columns[index].data_type == DataType::Float
                                    && let Value::Integer(i) = val
                                {
                                    val = Value::Float(i as f64);
                                }
                                values[index] = val;
                            }
                            self.check_row(&rules, &values)?;
                            if !self.conflicts(&rules, &values, Some(*id))?.is_empty() {
                                return Err(Error::Invalid("unique constraint failed".into()));
                            }
                            self.check_parent_update(&rules, *id, &old.values, &values)?;
                            Ok(Some(self.budget.row(values)?))
                        })();
                        self.outer.pop();
                        let Some(row) = updated? else {
                            continue;
                        };
                        self.indexes_remove(&name, *id, &old.values)?;
                        let new_id = self.db.sql_update_row(&name, *id, &row.values)?;
                        self.indexes_insert(&name, new_id, &row.values)?;
                        row
                    }
                }
            } else {
                if !conflicts.is_empty() {
                    return Err(Error::Invalid(
                        "unique constraint failed outside ON CONFLICT target".into(),
                    ));
                }
                self.check_foreign_row(&rules, &values)?;
                let id = self.db.raw_insert(&name, &values)?;
                self.indexes_insert(&name, id, &values)?;
                self.budget.row(values)?
            };
            self.return_row(&mut result, &returning, fields.clone(), row)?;
            result.affected_rows += 1;
        }
        if result.affected_rows > 0 {
            self.refresh_fts_if_indexed(&name)?;
        }
        self.persist_sequence(&rules)?;
        self.tables.clear();
        Ok(result)
    }
    fn return_result(
        &self,
        projection: &[(ast::Expr, String)],
        fields: &[Field],
    ) -> StatementResult {
        StatementResult {
            columns: projection
                .iter()
                .map(|(e, name)| OutputColumn {
                    name: name.clone(),
                    data_type: super::query::infer_type(e, fields),
                    nullable: true,
                })
                .collect(),
            ..Default::default()
        }
    }
    fn mutation_target(&self, t: &ast::TableWithJoins) -> Result<(String, Arc<Vec<Field>>)> {
        if !t.joins.is_empty() {
            return unsupported("mutation JOIN");
        }
        let ast::TableFactor::Table {
            name,
            alias,
            args: None,
            with_hints,
            version: None,
            with_ordinality: false,
            partitions,
            json_path: None,
            sample: None,
            index_directives,
            inheritance: None,
        } = &t.relation
        else {
            return unsupported("mutation target");
        };
        if !with_hints.is_empty() || !partitions.is_empty() || !index_directives.is_empty() {
            return unsupported("mutation target modifier");
        }
        let name = object(name)?;
        if name.starts_with("__opendb_") {
            return Err(Error::Invalid("reserved SQL schema name".into()));
        }
        let qualifier = if let Some(alias) = alias {
            if !alias.columns.is_empty() || alias.at.is_some() {
                return unsupported("mutation alias columns");
            }
            ident(&alias.name)
        } else {
            name.clone()
        };
        let fields = self
            .db
            .active_catalog()
            .table(&name)?
            .schema
            .columns
            .iter()
            .map(|c| Field {
                qualifier: Some(qualifier.clone()),
                name: c.name.clone(),
                data_type: c.data_type,
                nullable: c.nullable,
            })
            .collect();
        Ok((name, Arc::new(fields)))
    }
    fn bind_assignments(
        &self,
        assignments: &[ast::Assignment],
        fields: &[Field],
    ) -> Result<Vec<(usize, ast::Expr)>> {
        if assignments.is_empty() {
            return Err(Error::Invalid("UPDATE requires assignments".into()));
        }
        let mut seen = HashSet::new();
        let mut bound = vec![];
        for assignment in assignments {
            let ast::AssignmentTarget::ColumnName(column) = &assignment.target else {
                return unsupported("tuple assignment");
            };
            let name = object(column)?;
            let index = fields
                .iter()
                .position(|c| c.name == name)
                .ok_or_else(|| Error::Invalid("unknown UPDATE column".into()))?;
            if !seen.insert(index) {
                return Err(Error::Invalid("duplicate UPDATE column".into()));
            }
            if has_aggregate(&assignment.value) {
                return Err(Error::Invalid("aggregate in UPDATE".into()));
            }
            self.validate_expr(&assignment.value, fields, &[])?;
            bound.push((index, assignment.value.clone()));
        }
        Ok(bound)
    }
    fn can_batch_cascade(
        &mut self,
        parent_name: &str,
        children: &[super::schema::Rules],
    ) -> Result<bool> {
        for child in children {
            if child.schema.name == parent_name {
                return Ok(false);
            }
            if !self.child_rules(&child.schema.name)?.is_empty() {
                return Ok(false);
            }
        }
        Ok(true)
    }
    fn delete_cascade_batch(
        &mut self,
        parent_name: &str,
        records: &[(RecordId, Row)],
        children: &[super::schema::Rules],
    ) -> Result<()> {
        let parent = self.rules(parent_name)?;
        for child in children {
            for fk in child
                .foreign
                .iter()
                .filter(|f| f.table == parent_name && !f.cascade)
            {
                let referred_indices =
                    super::schema::column_indices(&parent.schema, fk.referred.clone())?;
                for (_, parent_row) in records {
                    let key = referred_indices
                        .iter()
                        .map(|i| parent_row.values[*i].clone())
                        .collect::<Vec<_>>();
                    if self
                        .find_key(&child.schema.name, &fk.columns, &key, None, None)?
                        .is_some()
                    {
                        return Err(Error::Invalid(
                            "foreign key restricts parent deletion".into(),
                        ));
                    }
                }
            }
        }
        for child in children {
            for fk in child
                .foreign
                .iter()
                .filter(|f| f.table == parent_name && f.cascade)
            {
                let referred_indices =
                    super::schema::column_indices(&parent.schema, fk.referred.clone())?;
                for (_, parent_row) in records {
                    let key = referred_indices
                        .iter()
                        .map(|i| parent_row.values[*i].clone())
                        .collect::<Vec<_>>();
                    let mut filter: Option<crate::Filter> = None;
                    for (&col_idx, val) in fk.columns.iter().zip(&key) {
                        if *val == Value::Null {
                            filter = None;
                            break;
                        }
                        let col_name = child.schema.columns[col_idx].name.clone();
                        let cond = crate::Filter::Compare {
                            column: col_name,
                            op: crate::Compare::Eq,
                            value: crate::Operand::Literal(val.clone()),
                        };
                        filter = Some(match filter {
                            None => cond,
                            Some(prev) => crate::Filter::And(Box::new(prev), Box::new(cond)),
                        });
                    }
                    let Some(filter) = filter else {
                        continue;
                    };
                    let mut query = Query::new(&child.schema.name);
                    query.filter = Some(filter);
                    let child_table = self.db.active_catalog().table(&child.schema.name)?.clone();
                    if child_table.analytics.is_some() {
                        let bound = opendb_planner::bind(&child_table, &query, &[])?;
                        let mut cold_ret = vec![false; child_table.schema.columns.len()];
                        if let Some(pk) = &child_table.primary_key
                            && let Some(flag) = cold_ret.get_mut(pk.column)
                        {
                            *flag = true;
                        }
                        for &col_idx in &fk.columns {
                            if let Some(flag) = cold_ret.get_mut(col_idx) {
                                *flag = true;
                            }
                        }
                        let (per_seg, _) = crate::analytics::scan_cold_delete_targets(
                            self.db,
                            &child.schema.name,
                            true,
                            bound.predicate.as_ref(),
                            &cold_ret,
                        )?;
                        if !per_seg.is_empty() {
                            let child_unique: Vec<IndexDef> = self
                                .indexes(Some(&child.schema.name))?
                                .into_iter()
                                .filter(|ix| ix.unique)
                                .collect();
                            crate::analytics::delete_cold_matches(
                                self.db,
                                &child.schema.name,
                                per_seg,
                                &child_unique,
                            )?;
                        }
                    }
                    let child_fields = super::schema::fields(&child_table.schema);
                    let mut retained =
                        self.delete_retained_columns(&child.schema.name, &child_fields, None)?;
                    for &col_idx in &fk.columns {
                        if let Some(flag) = retained.get_mut(col_idx) {
                            *flag = true;
                        }
                    }
                    let (mut scan, pred) = MutationScan::plan(self.db, &query)?;
                    let mut child_records = Vec::new();
                    loop {
                        self.budget.step()?;
                        let batch = self.db.read(|v| {
                            scan.next_batch_projected(v, &child_table, Some(&retained))
                        })?;
                        if batch.is_empty() {
                            break;
                        }
                        for (id, values) in batch {
                            let row = self.budget.row(values)?;
                            if opendb_executor::matches_row(&row.values, pred.as_ref())? {
                                child_records.push((id, row));
                            }
                        }
                    }
                    if !child_records.is_empty() {
                        crate::mutation_scan::order_targets(&mut child_records)?;
                        self.delete_independent_rows(&child.schema.name, &child_records)?;
                    }
                }
            }
        }
        let parent_table = self.db.active_catalog().table(parent_name)?.clone();
        if parent_table.analytics.is_some()
            && let Some(pk) = &parent_table.primary_key
        {
            let mut per_seg: std::collections::BTreeMap<u64, Vec<(usize, i64)>> =
                std::collections::BTreeMap::new();
            let mut hot_parents = Vec::new();
            for (id, row) in records {
                if crate::analytics::is_cold_record(*id) {
                    let (seg_id, row_idx) = crate::analytics::decode_cold_record(*id);
                    let pk_key = crate::integer_key(&row.values, pk.column)?;
                    per_seg.entry(seg_id).or_default().push((row_idx, pk_key));
                } else {
                    hot_parents.push((*id, row.clone()));
                }
            }
            if !per_seg.is_empty() {
                let unique_indexes: Vec<IndexDef> = self
                    .indexes(Some(parent_name))?
                    .into_iter()
                    .filter(|ix| ix.unique)
                    .collect();
                crate::analytics::delete_cold_matches(
                    self.db,
                    parent_name,
                    per_seg,
                    &unique_indexes,
                )?;
            }
            if hot_parents.is_empty() {
                return Ok(());
            }
            return self.delete_independent_rows(parent_name, &hot_parents);
        }
        self.delete_independent_rows(parent_name, records)
    }
    fn bind_analytics_predicate(
        &self,
        name: &str,
        table: &crate::Table,
        fields: &[Field],
        selection: Option<&ast::Expr>,
    ) -> Result<(bool, Option<crate::Predicate>)> {
        let Some(expr) = selection else {
            return Ok((true, None));
        };
        let qualifier = fields[0].qualifier.as_deref().unwrap_or(name);
        let filter = self.predicate_filter(expr, &table.schema, qualifier, &|_| None);
        let pred = if let Some(filter) = filter {
            let mut query = Query::new(name);
            query.filter = Some(filter);
            opendb_planner::bind(table, &query, &[])?.predicate
        } else {
            None
        };
        let exact = pred.is_some() && self.is_exact_pushdown(expr, &table.schema, qualifier);
        Ok((exact, pred))
    }
    fn is_exact_pushdown(&self, expr: &ast::Expr, schema: &crate::Schema, qualifier: &str) -> bool {
        fn exact_literal(e: &ast::Expr, parameters: &[Value], expected: DataType) -> bool {
            let val = match e {
                ast::Expr::Nested(inner) => return exact_literal(inner, parameters, expected),
                ast::Expr::Value(v) => match &v.value {
                    ast::Value::Boolean(b) => Some(Value::Boolean(*b)),
                    ast::Value::SingleQuotedString(s) => Some(Value::Text(s.clone())),
                    ast::Value::Number(n, false) => {
                        if n.contains(['.', 'e', 'E']) {
                            n.parse::<f64>()
                                .ok()
                                .filter(|f| f.is_finite())
                                .map(Value::Float)
                        } else {
                            n.parse().ok().map(Value::Integer)
                        }
                    }
                    ast::Value::Placeholder(p) => p
                        .strip_prefix(":opendb_parameter_")
                        .and_then(|n| n.parse::<usize>().ok())
                        .and_then(|n| parameters.get(n))
                        .cloned(),
                    _ => None,
                },
                ast::Expr::UnaryOp {
                    op: ast::UnaryOperator::Minus,
                    expr: inner,
                } => match inner.as_ref() {
                    ast::Expr::Value(v) => match &v.value {
                        ast::Value::Number(n, false) => {
                            if n.contains(['.', 'e', 'E']) {
                                n.parse::<f64>()
                                    .ok()
                                    .map(|f| -f)
                                    .filter(|f| f.is_finite())
                                    .map(Value::Float)
                            } else {
                                n.parse::<i64>()
                                    .ok()
                                    .and_then(|i| i.checked_neg())
                                    .map(Value::Integer)
                            }
                        }
                        ast::Value::Placeholder(p) => p
                            .strip_prefix(":opendb_parameter_")
                            .and_then(|n| n.parse::<usize>().ok())
                            .and_then(|n| parameters.get(n))
                            .and_then(|v| match v {
                                Value::Integer(i) => i.checked_neg().map(Value::Integer),
                                Value::Float(f) if f.is_finite() => Some(Value::Float(-f)),
                                _ => None,
                            }),
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            };
            val.is_some_and(|v| v != Value::Null && v.data_type() == Some(expected))
        }
        fn column<'a>(
            e: &ast::Expr,
            schema: &'a crate::Schema,
            qualifier: &str,
        ) -> Option<&'a crate::Column> {
            let name = match e {
                ast::Expr::Identifier(i) => ident(i),
                ast::Expr::CompoundIdentifier(ids)
                    if ids.len() == 2 && ident(&ids[0]) == qualifier =>
                {
                    ident(&ids[1])
                }
                _ => return None,
            };
            schema.columns.iter().find(|c| c.name == name)
        }
        fn walk(
            e: &ast::Expr,
            schema: &crate::Schema,
            qualifier: &str,
            parameters: &[Value],
            depth: usize,
        ) -> bool {
            use ast::{BinaryOperator as B, Expr as E};
            if depth >= 54 {
                return false;
            }
            match e {
                E::Nested(inner) => walk(inner, schema, qualifier, parameters, depth + 1),
                E::BinaryOp {
                    left,
                    op: B::And,
                    right,
                } => {
                    walk(left, schema, qualifier, parameters, depth + 1)
                        && walk(right, schema, qualifier, parameters, depth + 1)
                }
                E::Between {
                    expr,
                    negated: false,
                    low,
                    high,
                } => column(expr, schema, qualifier).is_some_and(|c| {
                    exact_literal(low, parameters, c.data_type)
                        && exact_literal(high, parameters, c.data_type)
                }),
                E::In {
                    expr,
                    target: ast::InTarget::List(list),
                    negated: false,
                    global: false,
                } => {
                    !list.is_empty()
                        && list.len() <= 256
                        && column(expr, schema, qualifier).is_some_and(|c| {
                            list.iter()
                                .all(|item| exact_literal(item, parameters, c.data_type))
                        })
                }
                E::BinaryOp {
                    left,
                    op: B::Eq | B::Lt | B::LtEq | B::Gt | B::GtEq,
                    right,
                } => {
                    if let Some(c) = column(left, schema, qualifier) {
                        exact_literal(right, parameters, c.data_type)
                    } else if let Some(c) = column(right, schema, qualifier) {
                        exact_literal(left, parameters, c.data_type)
                    } else {
                        false
                    }
                }
                _ => false,
            }
        }
        walk(expr, schema, qualifier, self.parameters, 0)
    }
    fn delete_analytics_independent(
        &mut self,
        name: &str,
        fields: &Arc<Vec<Field>>,
        selection: Option<&ast::Expr>,
    ) -> Result<u64> {
        let table = self.db.active_catalog().table(name)?.clone();
        let (exact, pred) = self.bind_analytics_predicate(name, &table, fields, selection)?;
        let retained = self.delete_retained_columns(name, fields, selection)?;
        let unique_indexes: Vec<IndexDef> = self
            .indexes(Some(name))?
            .into_iter()
            .filter(|ix| ix.unique)
            .collect();

        // PK fast path: O(K log N) BTree lookup for WHERE pk = ? or WHERE pk IN (...)
        if exact
            && let Some(pk) = &table.primary_key
            && let Some(p) = &pred
            && let Some(keys) = crate::analytics::primary_key_list_from_predicate(p, pk.column)
        {
            let pk_only = crate::analytics::predicate_only_pk_eq_or(p, pk.column);
            let mut per_seg: std::collections::BTreeMap<u64, Vec<(usize, i64)>> =
                std::collections::BTreeMap::new();
            let mut cold_check: Vec<(RecordId, i64)> = Vec::new();
            let mut hot_ids: Vec<(RecordId, i64)> = Vec::new();
            self.db.read(|view| {
                let ids = (crate::BTree { anchor: pk.anchor }).get_many(view, &keys)?;
                for (key, rid_opt) in keys.iter().zip(ids) {
                    let Some(rid) = rid_opt else {
                        continue;
                    };
                    if crate::analytics::is_cold_record(rid) {
                        if pk_only {
                            let (seg_id, row_idx) = crate::analytics::decode_cold_record(rid);
                            per_seg.entry(seg_id).or_default().push((row_idx, *key));
                        } else {
                            cold_check.push((rid, *key));
                        }
                    } else {
                        hot_ids.push((rid, *key));
                    }
                }
                Ok(())
            })?;
            for (rid, pk_key) in cold_check {
                self.budget.step()?;
                let Some(values) = self.db.get(name, rid)? else {
                    continue;
                };
                if opendb_executor::matches_row(&values, Some(p))? {
                    let (seg_id, row_idx) = crate::analytics::decode_cold_record(rid);
                    per_seg.entry(seg_id).or_default().push((row_idx, pk_key));
                }
            }
            let mut hot_records = Vec::new();
            if !hot_ids.is_empty() {
                let mut need = retained.clone();
                if let Some(flag) = need.get_mut(pk.column) {
                    *flag = true;
                }
                if !pk_only
                    && let Some(expr) = selection
                    && !mark_expr_columns(expr, fields, &mut need)
                {
                    need.fill(true);
                }
                let raw_hot = self.db.read(|view| {
                    let mut out = Vec::with_capacity(hot_ids.len());
                    for &(rid, _) in &hot_ids {
                        let Some(bytes) = table.heap().get(view, rid)? else {
                            continue;
                        };
                        let values = crate::decode_projected_table_row(&table, &bytes, &need)?;
                        out.push((rid, values));
                    }
                    Ok(out)
                })?;
                for (rid, values) in raw_hot {
                    self.budget.step()?;
                    let row = self.budget.row(values)?;
                    if pk_only || opendb_executor::matches_row(&row.values, Some(p))? {
                        hot_records.push((rid, row));
                    }
                }
                crate::mutation_scan::order_targets(&mut hot_records)?;
            }
            self.rules(name)?;
            let cold_deleted =
                crate::analytics::delete_cold_matches(self.db, name, per_seg, &unique_indexes)?;
            let hot_deleted = if !hot_records.is_empty() {
                self.delete_independent_rows(name, &hot_records)?;
                hot_records.len() as u64
            } else {
                0
            };
            return Ok(cold_deleted + hot_deleted);
        }

        // General AnalyticsTier path: pruned Cold column scan + Hot MutationScan
        let mut cold_need = vec![false; table.schema.columns.len()];
        if let Some(pk) = &table.primary_key
            && let Some(flag) = cold_need.get_mut(pk.column)
        {
            *flag = true;
        }
        if let Some(expr) = selection
            && !mark_expr_columns(expr, fields, &mut cold_need)
        {
            cold_need.fill(true);
        }
        let (mut per_seg, fallback_rows) = crate::analytics::scan_cold_delete_targets(
            self.db,
            name,
            exact,
            pred.as_ref(),
            &cold_need,
        )?;
        if !exact {
            let pk_col = table
                .primary_key
                .as_ref()
                .ok_or_else(|| Error::Invalid("analytics delete requires primary key".into()))?
                .column;
            for (rid, values) in fallback_rows {
                self.budget.step()?;
                let row = self.budget.row(values)?;
                if let Some(e) = selection
                    && truth(&self.eval(e, &Eval::new(fields.clone(), row.clone()))?)? != Some(true)
                {
                    continue;
                }
                let pk_key = crate::integer_key(&row.values, pk_col)?;
                let (seg_id, row_idx) = crate::analytics::decode_cold_record(rid);
                per_seg.entry(seg_id).or_default().push((row_idx, pk_key));
            }
        }
        let hot_records = self.filtered_mutation_records_projected(
            name,
            fields.clone(),
            selection,
            Some(&retained),
        )?;
        if per_seg.is_empty() && hot_records.is_empty() {
            return Ok(0);
        }
        self.rules(name)?;
        let cold_deleted =
            crate::analytics::delete_cold_matches(self.db, name, per_seg, &unique_indexes)?;
        let hot_deleted = if !hot_records.is_empty() {
            self.delete_independent_rows(name, &hot_records)?;
            hot_records.len() as u64
        } else {
            0
        };
        Ok(cold_deleted + hot_deleted)
    }
    fn delete_retained_columns(
        &mut self,
        name: &str,
        fields: &[Field],
        selection: Option<&ast::Expr>,
    ) -> Result<Vec<bool>> {
        let mut retained = vec![false; fields.len()];
        if let Some(pk) = &self.db.active_catalog().table(name)?.primary_key
            && let Some(flag) = retained.get_mut(pk.column)
        {
            *flag = true;
        }
        for index in self.indexes(Some(name))? {
            if index.predicate.is_some() {
                retained.fill(true);
                return Ok(retained);
            }
            for &col in &index.columns {
                if let Some(flag) = retained.get_mut(col) {
                    *flag = true;
                }
            }
        }
        if let Some(expr) = selection
            && !mark_expr_columns(expr, fields, &mut retained)
        {
            retained.fill(true);
        }
        Ok(retained)
    }
    fn filtered_mutation_records(
        &mut self,
        name: &str,
        fields: Arc<Vec<Field>>,
        selection: Option<&ast::Expr>,
    ) -> Result<Vec<(RecordId, Row)>> {
        self.filtered_mutation_records_projected(name, fields, selection, None)
    }
    fn filtered_mutation_records_projected(
        &mut self,
        name: &str,
        fields: Arc<Vec<Field>>,
        selection: Option<&ast::Expr>,
        retained: Option<&[bool]>,
    ) -> Result<Vec<(RecordId, Row)>> {
        let table = self.db.active_catalog().table(name)?.clone();
        let filter = selection.and_then(|e| {
            self.predicate_filter(
                e,
                &table.schema,
                fields[0].qualifier.as_deref().unwrap_or(name),
                &|_| None,
            )
        });
        let mut scan = if filter.is_some() {
            let mut query = Query::new(name);
            query.filter = filter;
            MutationScan::plan(self.db, &query)?.0
        } else {
            MutationScan::Heap(table.heap().cursor())
        };
        let mut rows = vec![];
        loop {
            self.budget.step()?;
            let batch = self
                .db
                .read(|v| scan.next_batch_projected(v, &table, retained))?;
            if batch.is_empty() {
                break;
            }
            for (id, values) in batch {
                let row = self.budget.row(values)?;
                if let Some(e) = selection
                    && truth(&self.eval(e, &Eval::new(fields.clone(), row.clone()))?)? != Some(true)
                {
                    continue;
                }
                rows.push((id, row));
            }
        }
        // Preserve heap order for immediate uniqueness checks and RETURNING.
        if !matches!(scan, MutationScan::Heap(_)) {
            crate::mutation_scan::order_targets(&mut rows)?;
        }
        Ok(rows)
    }
    pub(super) fn mutation_records(&mut self, name: &str) -> Result<Vec<(RecordId, Row)>> {
        let table = self.db.active_catalog().table(name)?.clone();
        let mut cursor = table.heap().cursor();
        let mut rows = vec![];
        loop {
            self.budget.step()?;
            let batch = self.db.read(|view| cursor.next_batch(view, 128))?;
            if batch.is_empty() {
                break;
            }
            for (id, bytes) in batch {
                rows.push((id, self.budget.row(decode_table_row(&table, &bytes)?)?));
            }
        }
        Ok(rows)
    }
    fn returning(
        &self,
        items: Option<&[ast::SelectItem]>,
        fields: &[Field],
    ) -> Result<Vec<(ast::Expr, String)>> {
        let Some(items) = items else {
            return Ok(vec![]);
        };
        let projection = super::query::expand_projection(items, fields)?;
        for (e, _) in &projection {
            self.validate_expr(e, fields, &[])?;
            if has_aggregate(e) {
                return Err(Error::Invalid("aggregate in RETURNING".into()));
            }
        }
        Ok(projection)
    }
    fn return_row(
        &mut self,
        result: &mut StatementResult,
        projection: &[(ast::Expr, String)],
        fields: Arc<Vec<Field>>,
        row: Row,
    ) -> Result<()> {
        if projection.is_empty() {
            return Ok(());
        }
        if result.rows.len() >= self.budget.options.max_buffered_rows {
            return Err(Error::Invalid("RETURNING row limit exceeded".into()));
        }
        let ctx = Eval::new(fields, row);
        let mut values = vec![];
        for (e, _) in projection {
            values.push(self.eval(e, &ctx)?);
        }
        if result.columns.is_empty() {
            result.columns = projection
                .iter()
                .zip(&values)
                .map(|((_, name), v)| OutputColumn {
                    name: name.clone(),
                    data_type: v.data_type().unwrap_or(DataType::Integer),
                    nullable: true,
                })
                .collect();
        }
        result.rows.push(values);
        Ok(())
    }
}

fn mark_expr_columns(expr: &ast::Expr, fields: &[Field], retained: &mut [bool]) -> bool {
    match expr {
        ast::Expr::Value(_) => true,
        ast::Expr::Identifier(id) => {
            let name = ident(id);
            if let Some(idx) = fields.iter().position(|f| f.name == name) {
                retained[idx] = true;
                true
            } else {
                false
            }
        }
        ast::Expr::CompoundIdentifier(parts) => {
            if parts.len() == 2 {
                let q = ident(&parts[0]);
                let name = ident(&parts[1]);
                if let Some(idx) = fields
                    .iter()
                    .position(|f| f.qualifier.as_deref() == Some(q.as_str()) && f.name == name)
                {
                    retained[idx] = true;
                    return true;
                }
            }
            false
        }
        ast::Expr::Nested(inner)
        | ast::Expr::IsNull(inner)
        | ast::Expr::IsNotNull(inner)
        | ast::Expr::UnaryOp { expr: inner, .. } => mark_expr_columns(inner, fields, retained),
        ast::Expr::BinaryOp { left, right, .. } => {
            mark_expr_columns(left, fields, retained) && mark_expr_columns(right, fields, retained)
        }
        ast::Expr::Between {
            expr, low, high, ..
        } => {
            mark_expr_columns(expr, fields, retained)
                && mark_expr_columns(low, fields, retained)
                && mark_expr_columns(high, fields, retained)
        }
        ast::Expr::In {
            expr,
            target: ast::InTarget::List(list),
            ..
        } => {
            mark_expr_columns(expr, fields, retained)
                && list
                    .iter()
                    .all(|item| mark_expr_columns(item, fields, retained))
        }
        ast::Expr::Cast { expr, .. } => mark_expr_columns(expr, fields, retained),
        ast::Expr::Function(f) => {
            let Ok((args, _)) = super::expr::function_args(f) else {
                return false;
            };
            args.iter().all(|arg| {
                super::expr::arg_expr(arg)
                    .map(|e| mark_expr_columns(e, fields, retained))
                    .unwrap_or(false)
            })
        }
        _ => false,
    }
}

fn rewrite_mysql_values_expr(expr: &ast::Expr) -> Result<ast::Expr> {
    match expr {
        ast::Expr::Function(f) => {
            let fn_name = object(&f.name).ok().unwrap_or_default();
            if fn_name == "values" && f.over.is_none() && f.filter.is_none() {
                let (args, _) = super::expr::function_args(f)?;
                let [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(arg_e))] = args else {
                    return Err(Error::Invalid(
                        "MySQL VALUES(col) requires a single column argument".into(),
                    ));
                };
                let col_name = match arg_e {
                    ast::Expr::Identifier(id) => ident(id),
                    ast::Expr::CompoundIdentifier(ids) if ids.len() == 2 => ident(&ids[1]),
                    _ => {
                        return Err(Error::Invalid(
                            "MySQL VALUES(col) requires a column identifier".into(),
                        ));
                    }
                };
                return Ok(ast::Expr::CompoundIdentifier(vec![
                    ast::Ident::new("excluded"),
                    ast::Ident::with_quote('"', col_name),
                ]));
            }
            let mut cloned = f.clone();
            if let ast::FunctionArguments::List(ref mut list) = cloned.args {
                for arg in &mut list.args {
                    match arg {
                        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                        | ast::FunctionArg::Named {
                            arg: ast::FunctionArgExpr::Expr(e),
                            ..
                        } => {
                            *e = rewrite_mysql_values_expr(e)?;
                        }
                        _ => {}
                    }
                }
            }
            Ok(ast::Expr::Function(cloned))
        }
        ast::Expr::Nested(inner) => Ok(ast::Expr::Nested(Box::new(rewrite_mysql_values_expr(
            inner,
        )?))),
        ast::Expr::IsNull(inner) => Ok(ast::Expr::IsNull(Box::new(rewrite_mysql_values_expr(
            inner,
        )?))),
        ast::Expr::IsNotNull(inner) => Ok(ast::Expr::IsNotNull(Box::new(
            rewrite_mysql_values_expr(inner)?,
        ))),
        ast::Expr::UnaryOp { op, expr } => Ok(ast::Expr::UnaryOp {
            op: *op,
            expr: Box::new(rewrite_mysql_values_expr(expr)?),
        }),
        ast::Expr::BinaryOp { left, op, right } => Ok(ast::Expr::BinaryOp {
            left: Box::new(rewrite_mysql_values_expr(left)?),
            op: op.clone(),
            right: Box::new(rewrite_mysql_values_expr(right)?),
        }),
        ast::Expr::Between {
            expr,
            negated,
            low,
            high,
        } => Ok(ast::Expr::Between {
            expr: Box::new(rewrite_mysql_values_expr(expr)?),
            negated: *negated,
            low: Box::new(rewrite_mysql_values_expr(low)?),
            high: Box::new(rewrite_mysql_values_expr(high)?),
        }),
        ast::Expr::In {
            expr,
            target: ast::InTarget::List(list),
            negated,
            global,
        } => {
            let mut new_list = Vec::with_capacity(list.len());
            for item in list {
                new_list.push(rewrite_mysql_values_expr(item)?);
            }
            Ok(ast::Expr::In {
                expr: Box::new(rewrite_mysql_values_expr(expr)?),
                target: ast::InTarget::List(new_list),
                negated: *negated,
                global: *global,
            })
        }
        ast::Expr::Cast {
            expr,
            kind,
            data_type,
            format,
        } => Ok(ast::Expr::Cast {
            expr: Box::new(rewrite_mysql_values_expr(expr)?),
            kind: kind.clone(),
            data_type: data_type.clone(),
            format: format.clone(),
        }),
        ast::Expr::Case {
            case_token,
            end_token,
            operand,
            conditions,
            else_result,
        } => {
            let new_op = operand
                .as_ref()
                .map(|e| rewrite_mysql_values_expr(e).map(Box::new))
                .transpose()?;
            let mut new_conds = Vec::with_capacity(conditions.len());
            for c in conditions {
                new_conds.push(ast::CaseWhen {
                    condition: rewrite_mysql_values_expr(&c.condition)?,
                    result: rewrite_mysql_values_expr(&c.result)?,
                });
            }
            let new_else = else_result
                .as_ref()
                .map(|e| rewrite_mysql_values_expr(e).map(Box::new))
                .transpose()?;
            Ok(ast::Expr::Case {
                case_token: case_token.clone(),
                end_token: end_token.clone(),
                operand: new_op,
                conditions: new_conds,
                else_result: new_else,
            })
        }
        other => Ok(other.clone()),
    }
}
