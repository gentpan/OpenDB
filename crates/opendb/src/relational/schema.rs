//! SQL-only schema rules, persisted in an ordinary WAL-protected native table.
//! Feature 0x20 makes older readers reject these files rather than bypass rules.
use super::expr::{compare, has_aggregate, truth};
use super::*;
use crate::{Column, PageStore, RecordId, Schema};
use std::collections::HashSet;
pub(crate) const META: &str = "__opendb_sql_schema";
pub(crate) const VIEWS_META: &str = "__opendb_sql_views";
pub(super) const FEATURE: u64 = 32;
#[derive(Clone)]
pub(crate) struct UniqueRule {
    pub columns: Vec<usize>,
    pub predicate: Option<ast::Expr>,
    pub index_id: Option<i64>,
}
#[derive(Clone)]
pub(crate) struct ForeignRule {
    pub columns: Vec<usize>,
    pub table: String,
    pub referred: Vec<String>,
    pub cascade: bool,
}
#[derive(Clone)]
pub(crate) struct Rules {
    pub schema: Schema,
    pub defaults: Vec<Option<ast::Expr>>,
    pub checks: Vec<ast::Expr>,
    pub unique: Vec<UniqueRule>,
    pub foreign: Vec<ForeignRule>,
    pub primary: Vec<usize>,
    pub auto: bool,
    pub sequence: i64,
    pub metadata: Option<RecordId>,
    pub ddl: Option<ast::CreateTable>,
}
pub(super) fn fields(schema: &Schema) -> Arc<Vec<Field>> {
    Arc::new(
        schema
            .columns
            .iter()
            .map(|c| Field {
                qualifier: Some(schema.name.clone()),
                name: c.name.clone(),
                data_type: c.data_type,
                nullable: c.nullable,
            })
            .collect(),
    )
}
fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
fn invalid(s: &str) -> Error {
    Error::Invalid(s.into())
}
pub(super) fn column_indices(
    schema: &Schema,
    names: impl IntoIterator<Item = String>,
) -> Result<Vec<usize>> {
    let mut seen = HashSet::new();
    names
        .into_iter()
        .map(|name| {
            let i = schema
                .columns
                .iter()
                .position(|c| c.name == name)
                .ok_or_else(|| invalid("unknown constraint column"))?;
            if !seen.insert(i) {
                return Err(invalid("duplicate constraint column"));
            }
            Ok(i)
        })
        .collect()
}
fn index_names(columns: &[ast::IndexColumn]) -> Result<Vec<String>> {
    columns
        .iter()
        .map(|c| {
            if c.operator_class.is_some()
                || c.column.with_fill.is_some()
                || c.column.options.nulls_first.is_some()
                || matches!(c.column.options.sort, Some(ast::OrderBySort::Using(_)))
            {
                return unsupported("constraint index modifier");
            }
            let ast::Expr::Identifier(i) = &c.column.expr else {
                return unsupported("constraint index expression");
            };
            Ok(ident(i))
        })
        .collect()
}
fn constant(e: &ast::Expr) -> bool {
    match e {
        ast::Expr::Value(v) => matches!(
            v.value,
            ast::Value::Null
                | ast::Value::Boolean(_)
                | ast::Value::SingleQuotedString(_)
                | ast::Value::Number(_, false)
                | ast::Value::HexStringLiteral(_)
        ),
        ast::Expr::Nested(e) => constant(e),
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Plus | ast::UnaryOperator::Minus,
            expr,
        } => constant(expr),
        _ => false,
    }
}
pub(super) fn deterministic(e: &ast::Expr) -> bool {
    use ast::Expr as E;
    match e {
        E::Value(v) => !matches!(v.value, ast::Value::Placeholder(_)),
        E::Identifier(_) | E::CompoundIdentifier(_) => true,
        E::Nested(e)
        | E::UnaryOp { expr: e, .. }
        | E::IsNull(e)
        | E::IsNotNull(e)
        | E::Cast { expr: e, .. } => deterministic(e),
        E::BinaryOp { left, right, .. } => deterministic(left) && deterministic(right),
        E::Between {
            expr, low, high, ..
        } => deterministic(expr) && deterministic(low) && deterministic(high),
        E::In {
            expr,
            target: ast::InTarget::List(list),
            global: false,
            ..
        } => deterministic(expr) && list.iter().all(deterministic),
        E::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand.as_ref().is_none_or(|e| deterministic(e))
                && conditions
                    .iter()
                    .all(|c| deterministic(&c.condition) && deterministic(&c.result))
                && else_result.as_ref().is_none_or(|e| deterministic(e))
        }
        E::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            deterministic(expr)
                && substring_from.as_ref().is_none_or(|e| deterministic(e))
                && substring_for.as_ref().is_none_or(|e| deterministic(e))
        }
        E::Like {
            expr,
            pattern,
            escape_char,
            ..
        }
        | E::ILike {
            expr,
            pattern,
            escape_char,
            ..
        } => {
            deterministic(expr)
                && deterministic(pattern)
                && escape_char.as_ref().is_none_or(|e| deterministic(e))
        }
        E::Function(f) if f.over.is_none() && f.filter.is_none() && !has_aggregate(e) => {
            let ast::FunctionArguments::List(args) = &f.args else {
                return false;
            };
            args.args.iter().all(|a|matches!(a,ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) if deterministic(e)))
        }
        _ => false,
    }
}
impl Rules {
    fn native(table: &crate::Table) -> Self {
        let primary = table
            .primary_key
            .as_ref()
            .map(|p| vec![p.column])
            .unwrap_or_default();
        Self {
            schema: table.schema.clone(),
            defaults: vec![None; table.schema.columns.len()],
            checks: vec![],
            unique: if primary.is_empty() {
                vec![]
            } else {
                vec![UniqueRule {
                    columns: primary.clone(),
                    predicate: None,
                    index_id: None,
                }]
            },
            foreign: vec![],
            primary,
            auto: false,
            sequence: 0,
            metadata: None,
            ddl: None,
        }
    }
    fn parse(t: &ast::CreateTable) -> Result<Self> {
        let name = object(&t.name)?;
        if name.starts_with("__opendb_") {
            return Err(invalid("reserved SQL schema name"));
        }
        let (plain, _) = opendb_sql::relational_syntax(&format!(
            "CREATE TABLE {}(placeholder INTEGER)",
            quote(&name)
        ))?;
        let ast::Statement::CreateTable(mut allowed) = *plain else {
            unreachable!()
        };
        allowed.name = t.name.clone();
        allowed.columns = t.columns.clone();
        allowed.constraints = t.constraints.clone();
        allowed.if_not_exists = t.if_not_exists;
        if *t != allowed {
            return unsupported("CREATE TABLE modifier");
        }
        let mut schema = Schema {
            name,
            columns: vec![],
        };
        for c in &t.columns {
            let ty = parse_column_data_type(&c.data_type)?;
            schema.columns.push(Column {
                name: ident(&c.name),
                data_type: ty,
                nullable: true,
            });
        }
        schema.validate()?;
        let mut r = Self {
            defaults: vec![None; schema.columns.len()],
            schema,
            checks: vec![],
            unique: vec![],
            foreign: vec![],
            primary: vec![],
            auto: false,
            sequence: 0,
            metadata: None,
            ddl: Some(t.clone()),
        };
        for (i, c) in t.columns.iter().enumerate() {
            let mut nullability = None;
            for opt in &c.options {
                match &opt.option {
                    ast::ColumnOption::Null | ast::ColumnOption::NotNull => {
                        if nullability.is_some() {
                            return Err(invalid("duplicate column nullability"));
                        }
                        nullability = Some(matches!(opt.option, ast::ColumnOption::Null));
                        r.schema.columns[i].nullable = nullability.unwrap();
                    }
                    ast::ColumnOption::Default(e) => {
                        if r.defaults[i].is_some() || !constant(e) {
                            return unsupported("DEFAULT requires one constant expression");
                        }
                        r.defaults[i] = Some(e.clone());
                    }
                    ast::ColumnOption::PrimaryKey(p) => {
                        Self::check_primary(p)?;
                        r.set_primary(vec![i])?;
                    }
                    ast::ColumnOption::Unique(u) => {
                        Self::check_unique(u)?;
                        r.unique.push(UniqueRule {
                            columns: vec![i],
                            predicate: None,
                            index_id: None,
                        });
                    }
                    ast::ColumnOption::Check(c) => {
                        r.add_check(c)?;
                    }
                    ast::ColumnOption::ForeignKey(f) => {
                        r.add_foreign(f, Some(i))?;
                    }
                    ast::ColumnOption::DialectSpecific(tokens)
                        if tokens.len() == 1
                            && tokens[0].to_string().eq_ignore_ascii_case("AUTOINCREMENT") =>
                    {
                        if r.auto {
                            return Err(invalid("duplicate AUTOINCREMENT"));
                        }
                        r.auto = true;
                    }
                    _ => return unsupported("column option"),
                }
            }
        }
        for c in &t.constraints {
            match c {
                ast::TableConstraint::PrimaryKey(p) => {
                    Self::check_primary(p)?;
                    let cols = column_indices(&r.schema, index_names(&p.columns)?)?;
                    r.set_primary(cols)?;
                }
                ast::TableConstraint::Unique(u) => {
                    Self::check_unique(u)?;
                    let cols = column_indices(&r.schema, index_names(&u.columns)?)?;
                    if cols.is_empty() {
                        return Err(invalid("empty UNIQUE constraint"));
                    }
                    r.unique.push(UniqueRule {
                        columns: cols,
                        predicate: None,
                        index_id: None,
                    });
                }
                ast::TableConstraint::Check(c) => r.add_check(c)?,
                ast::TableConstraint::ForeignKey(f) => r.add_foreign(f, None)?,
                _ => return unsupported("table constraint"),
            }
        }
        for i in &r.primary {
            r.schema.columns[*i].nullable = false;
        }
        if r.auto
            && (r.primary.len() != 1
                || r.schema.columns[r.primary[0]].data_type != DataType::Integer)
        {
            return Err(invalid(
                "AUTOINCREMENT requires a single integer primary key",
            ));
        }
        Ok(r)
    }
    fn set_primary(&mut self, cols: Vec<usize>) -> Result<()> {
        if !self.primary.is_empty() || cols.is_empty() {
            return Err(invalid("duplicate or empty primary key"));
        }
        self.unique.insert(
            0,
            UniqueRule {
                columns: cols.clone(),
                predicate: None,
                index_id: None,
            },
        );
        self.primary = cols;
        Ok(())
    }
    fn check_primary(p: &ast::PrimaryKeyConstraint) -> Result<()> {
        if p.index_name.is_some()
            || p.index_type.is_some()
            || !p.include.is_empty()
            || !p.index_options.is_empty()
            || p.characteristics.is_some()
        {
            return unsupported("PRIMARY KEY modifier");
        }
        Ok(())
    }
    fn check_unique(u: &ast::UniqueConstraint) -> Result<()> {
        if u.index_name.is_some()
            || u.index_type.is_some()
            || !u.include.is_empty()
            || !u.index_options.is_empty()
            || u.characteristics.is_some()
            || u.nulls_distinct != ast::NullsDistinctOption::None
        {
            return unsupported("UNIQUE modifier");
        }
        Ok(())
    }
    fn add_check(&mut self, c: &ast::CheckConstraint) -> Result<()> {
        if c.no_inherit || c.enforced == Some(false) {
            return unsupported("CHECK modifier");
        }
        if has_aggregate(&c.expr) || !deterministic(&c.expr) {
            return Err(invalid("CHECK requires a deterministic row expression"));
        }
        self.checks.push(*c.expr.clone());
        Ok(())
    }
    fn add_foreign(&mut self, f: &ast::ForeignKeyConstraint, column: Option<usize>) -> Result<()> {
        if f.index_name.is_some()
            || f.characteristics.is_some()
            || f.match_kind.is_some()
            || !matches!(
                f.on_update,
                None | Some(ast::ReferentialAction::Restrict | ast::ReferentialAction::NoAction)
            )
            || !matches!(
                f.on_delete,
                None | Some(
                    ast::ReferentialAction::Restrict
                        | ast::ReferentialAction::NoAction
                        | ast::ReferentialAction::Cascade
                )
            )
        {
            return unsupported("foreign key action/modifier");
        }
        let columns = if let Some(i) = column {
            if !f.columns.is_empty() {
                return unsupported("inline foreign key columns");
            }
            vec![i]
        } else {
            column_indices(&self.schema, f.columns.iter().map(ident))?
        };
        if columns.is_empty() || columns.len() != f.referred_columns.len() {
            return Err(invalid("foreign key column count"));
        }
        self.foreign.push(ForeignRule {
            columns,
            table: object(&f.foreign_table)?,
            referred: f.referred_columns.iter().map(ident).collect(),
            cascade: f.on_delete == Some(ast::ReferentialAction::Cascade),
        });
        Ok(())
    }
}
impl Engine<'_> {
    pub(super) fn metadata_rows(&mut self) -> Result<Vec<(RecordId, Row)>> {
        if !self.db.has_sql_schema() {
            return Ok(vec![]);
        }
        let schema = &self.db.active_catalog().table(META)?.schema;
        if schema.columns.len() != 3
            || schema
                .columns
                .iter()
                .zip([
                    ("name", DataType::Text),
                    ("definition", DataType::Text),
                    ("sequence", DataType::Integer),
                ])
                .any(|(c, (name, ty))| c.name != name || c.data_type != ty || c.nullable)
        {
            return Err(Error::Corrupt("SQL metadata catalog shape".into()));
        }
        self.mutation_records(META)
    }
    pub(crate) fn rules(&mut self, name: &str) -> Result<Rules> {
        let table = self.db.active_catalog().table(name)?.clone();
        let mut found = None;
        for (id, row) in self.metadata_rows()? {
            let [Value::Text(n), Value::Text(sql), Value::Integer(seq)] = row.values.as_slice()
            else {
                return Err(Error::Corrupt("SQL metadata row".into()));
            };
            if n != name {
                continue;
            }
            if found.is_some() {
                return Err(Error::Corrupt("duplicate SQL metadata".into()));
            }
            let mut rules = if let Some(cached) = self.db.sql_definitions.get(sql) {
                cached.clone()
            } else {
                let (s, count) = opendb_sql::relational_syntax(sql)
                    .map_err(|_| Error::Corrupt("SQL schema syntax".into()))?;
                let ast::Statement::CreateTable(t) = *s else {
                    return Err(Error::Corrupt("SQL schema definition".into()));
                };
                if count != 0 {
                    return Err(Error::Corrupt("SQL schema parameters".into()));
                }
                let rules =
                    Rules::parse(&t).map_err(|_| Error::Corrupt("SQL schema rules".into()))?;
                if self.db.sql_definitions.len() >= 32 {
                    self.db.sql_definitions.clear();
                }
                self.db.sql_definitions.insert(sql.clone(), rules.clone());
                rules
            };
            let expected_primary = if rules.primary.len() == 1
                && rules.schema.columns[rules.primary[0]].data_type == DataType::Integer
            {
                Some(rules.primary[0])
            } else {
                None
            };
            if rules.schema != table.schema
                || *seq < 0
                || table.primary_key.as_ref().map(|p| p.column) != expected_primary
            {
                return Err(Error::Corrupt("SQL schema/catalog mismatch".into()));
            }
            rules.metadata = Some(id);
            rules.sequence = *seq;
            found = Some(rules);
        }
        let mut rules = found.unwrap_or_else(|| Rules::native(&table));
        self.index_rules(name, &mut rules.unique)?;
        Ok(rules)
    }
    pub(super) fn create_sql_table(&mut self, t: &ast::CreateTable) -> Result<StatementResult> {
        if !self.parameters.is_empty() {
            return Err(invalid("DDL parameters are not supported"));
        }
        if t.temporary
            || t.unlogged
            || t.external
            || t.dynamic
            || t.global.is_some()
            || t.transient
            || t.volatile
            || t.iceberg
            || t.snapshot
            || t.like.is_some()
            || t.clone.is_some()
        {
            return unsupported("CREATE TABLE modifier");
        }
        let target_name = object(&t.name)?;
        if target_name.starts_with("__opendb_") {
            return Err(invalid("reserved SQL schema name"));
        }
        if let Some(q) = &t.query {
            if !t.constraints.is_empty() || t.file_format.is_some() || t.location.is_some() {
                return unsupported("CREATE TABLE AS SELECT modifier");
            }
            if self.find_view(&target_name)?.is_some() {
                return Err(invalid("a view with that name already exists"));
            }
            if self.db.active_catalog().table(&target_name).is_ok() {
                if t.or_replace {
                    self.drop_table_one(&target_name, true)?;
                } else if t.if_not_exists {
                    return Ok(StatementResult::default());
                } else {
                    return Err(invalid("table already exists"));
                }
            }
            let relation = self.query(q)?;
            if !t.columns.is_empty() && t.columns.len() != relation.fields.len() {
                return Err(invalid("CTAS column count mismatch"));
            }
            let columns: Vec<Column> = relation
                .fields
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    let col_name = t
                        .columns
                        .get(i)
                        .map(|c| ident(&c.name))
                        .unwrap_or_else(|| f.name.clone());
                    let data_type = relation
                        .rows
                        .iter()
                        .find_map(|r| r.values[i].data_type())
                        .unwrap_or(f.data_type);
                    Column {
                        name: col_name,
                        data_type,
                        nullable: true,
                    }
                })
                .collect();
            let schema = Schema {
                name: target_name.clone(),
                columns,
            };
            schema.validate()?;
            self.db.raw_create_table(schema.clone())?;
            self.ensure_metadata()?;
            let col_defs = schema
                .columns
                .iter()
                .map(|c| format!("{} {}", quote(&c.name), sql_type_name(c.data_type)))
                .collect::<Vec<_>>()
                .join(",");
            self.db.raw_insert(
                META,
                &[
                    Value::Text(target_name.clone()),
                    Value::Text(format!("CREATE TABLE {}({col_defs})", quote(&target_name))),
                    Value::Integer(0),
                ],
            )?;
            let rows: Vec<Vec<Value>> = relation.rows.iter().map(|r| r.values.clone()).collect();
            for row in rows {
                self.budget.step()?;
                self.db.raw_insert(&target_name, &row)?;
            }
            self.tables.clear();
            return Ok(StatementResult {
                affected_rows: relation.rows.len() as u64,
                ..StatementResult::default()
            });
        }
        let mut clean_create = t.clone();
        if t.or_replace {
            clean_create.or_replace = false;
        }
        let rules = Rules::parse(&clean_create)?;
        if self.find_view(&rules.schema.name)?.is_some() {
            return Err(invalid("a view with that name already exists"));
        }
        if self.db.active_catalog().table(&rules.schema.name).is_ok() {
            if t.or_replace {
                self.drop_table_one(&rules.schema.name, true)?;
            } else if t.if_not_exists {
                return Ok(StatementResult::default());
            } else {
                return Err(invalid("table already exists"));
            }
        }
        let f = fields(&rules.schema);
        for check in &rules.checks {
            self.validate_expr(check, &f, &[])?;
        }
        let ctx = Eval::new(Arc::new(vec![]), self.budget.row(vec![])?);
        for (i, e) in rules.defaults.iter().enumerate() {
            if let Some(e) = e {
                let v = self.eval(e, &ctx)?;
                let c = &rules.schema.columns[i];
                if v != Value::Null && v.data_type() != Some(c.data_type) {
                    return Err(invalid("DEFAULT type mismatch"));
                }
            }
        }
        self.bind_foreign(&rules)?;
        if rules.primary.len() == 1
            && rules.schema.columns[rules.primary[0]].data_type == DataType::Integer
        {
            self.db.raw_create_table_with_primary_key(
                rules.schema.clone(),
                &rules.schema.columns[rules.primary[0]].name,
            )?;
        } else {
            self.db.raw_create_table(rules.schema.clone())?;
        }
        self.ensure_metadata()?;
        self.db.raw_insert(
            META,
            &[
                Value::Text(rules.schema.name.clone()),
                Value::Text(ast::Statement::CreateTable(clean_create).to_string()),
                Value::Integer(0),
            ],
        )?;
        self.auto_indexes(&rules)?;
        self.tables.clear();
        Ok(StatementResult::default())
    }
    pub(super) fn alter_sql_table(&mut self, t: &ast::AlterTable) -> Result<StatementResult> {
        if !self.parameters.is_empty()
            || t.only
            || t.location.is_some()
            || t.on_cluster.is_some()
            || t.table_type.is_some()
            || t.operations.is_empty()
        {
            return unsupported("ALTER TABLE modifier");
        }
        let mut name = object(&t.name)?;
        if name.starts_with("__opendb_") {
            return Err(invalid("reserved SQL schema name"));
        }
        if self.db.active_catalog().table(&name).is_err() && t.if_exists {
            return Ok(StatementResult::default());
        }
        for op in &t.operations {
            match op {
                ast::AlterTableOperation::AddColumn {
                    if_not_exists,
                    column_def,
                    column_position: None,
                    ..
                } => {
                    self.alter_add_column(&name, *if_not_exists, column_def)?;
                }
                ast::AlterTableOperation::RenameTable { table_name } => {
                    let new_obj = match table_name {
                        ast::RenameTableNameKind::To(n) | ast::RenameTableNameKind::As(n) => n,
                    };
                    let new_name = object(new_obj)?;
                    self.alter_rename_table(&name, new_name.clone())?;
                    name = new_name;
                }
                ast::AlterTableOperation::RenameColumn {
                    old_column_name,
                    new_column_name,
                } => {
                    self.alter_rename_column(
                        &name,
                        &ident(old_column_name),
                        ident(new_column_name),
                    )?;
                }
                ast::AlterTableOperation::DropColumn {
                    column_names,
                    if_exists,
                    drop_behavior,
                    ..
                } => {
                    let cascade = matches!(drop_behavior, Some(ast::DropBehavior::Cascade));
                    for col in column_names {
                        self.alter_drop_column(&name, &ident(col), *if_exists, cascade)?;
                    }
                }
                _ => return unsupported("ALTER TABLE operation"),
            }
        }
        Ok(StatementResult::default())
    }
    fn alter_add_column(
        &mut self,
        name: &str,
        if_not_exists: bool,
        column_def: &ast::ColumnDef,
    ) -> Result<()> {
        let old = self.rules(name)?;
        if old
            .schema
            .columns
            .iter()
            .any(|c| c.name == ident(&column_def.name))
        {
            if if_not_exists {
                return Ok(());
            }
            return Err(invalid("column already exists"));
        }
        if column_def.options.iter().any(|o| {
            !matches!(
                o.option,
                ast::ColumnOption::Null
                    | ast::ColumnOption::NotNull
                    | ast::ColumnOption::Default(_)
            )
        }) {
            return unsupported("ADD COLUMN constraint");
        }
        let mut ddl = self.synthetic_ddl(&old, name)?;
        ddl.columns.push(column_def.clone());
        let mut new = Rules::parse(&ddl)?;
        new.sequence = old.sequence;
        new.metadata = old.metadata;
        let context = Eval::new(Arc::new(vec![]), self.budget.row(vec![])?);
        let value = if let Some(e) = new.defaults.last().and_then(Option::as_ref) {
            self.eval(e, &context)?
        } else {
            Value::Null
        };
        if value != Value::Null
            && value.data_type() != Some(new.schema.columns.last().expect("new column").data_type)
        {
            return Err(invalid("DEFAULT type mismatch"));
        }
        let table = self.db.active_catalog().table(name)?.clone();
        if table.column_snapshot.is_some() {
            return unsupported("ALTER on a table with column snapshots");
        }
        if table.analytics.is_some() {
            let live_rows = self.db.scan(name)?;
            let pk_col = table.primary_key.as_ref().map(|p| p.column);
            self.db
                .reset_table_storage_for_alter(name, new.schema.clone(), pk_col)?;
            for (_, mut values) in live_rows {
                self.budget.step()?;
                values.push(value.clone());
                new.schema.validate_row(&values)?;
                self.db.raw_insert(name, &values)?;
            }
        } else {
            // Legacy standalone column segments (no analytics tier) retain their old shape.
            self.db.read(|view| {
                for page in 2..view.changes.page_count {
                    self.budget.step()?;
                    let page = view.read_page(page)?;
                    if page.kind == opendb_column::COLUMN_MANIFEST_KIND {
                        let mut d = opendb_common::Decoder::new(&page.payload);
                        d.take(4)?;
                        if d.u64()? == table.id {
                            return unsupported("ALTER on a table with column segments");
                        }
                    }
                }
                Ok(())
            })?;
            let records = self.mutation_records(name)?;
            let mut rewritten = vec![];
            for (id, row) in records {
                let mut values = row.values.clone();
                values.push(value.clone());
                new.schema.validate_row(&values)?;
                rewritten.push((id, self.budget.row(values)?));
            }
            let budget = self.budget.clone();
            let schema = new.schema.clone();
            self.db.column_cache.clear();
            self.db.invalidate_metadata_caches();
            self.db.mutate(|view, catalog| {
                for (id, row) in rewritten {
                    budget.step()?;
                    let encoded = crate::encode_record(&row.values)?;
                    match table.heap().update_returning_freed(view, id, &encoded) {
                        Ok(freed) => {
                            if !freed.is_empty() {
                                view.free_pages(&freed)?;
                            }
                        }
                        Err(Error::Invalid(message))
                            if message == "record growth exceeds page capacity" =>
                        {
                            let (deleted, freed) = table.heap().delete_returning_freed(view, id)?;
                            if !deleted {
                                return Err(Error::Corrupt("missing migration row".into()));
                            }
                            if !freed.is_empty() {
                                view.free_pages(&freed)?;
                            }
                            let replacement = table.heap().insert(view, &encoded)?;
                            if let Some(pk) = &table.primary_key {
                                let Value::Integer(key) = row.values[pk.column] else {
                                    return Err(Error::Corrupt("migration primary key".into()));
                                };
                                let tree = crate::BTree { anchor: pk.anchor };
                                if tree.get(view, key)? != Some(id) {
                                    return Err(Error::Corrupt("migration index mismatch".into()));
                                }
                                tree.delete(view, key)?;
                                tree.insert(view, key, replacement)?;
                            }
                        }
                        Err(e) => return Err(e),
                    }
                }
                view.changes.heap_hints.remove(&table.id);
                view.changes.reclaim_hints.remove(&table.id);
                catalog.append_columns(view, table.id, schema)
            })?;
        }
        self.ensure_metadata()?;
        let record = [
            Value::Text(name.to_string()),
            Value::Text(ast::Statement::CreateTable(ddl).to_string()),
            Value::Integer(new.sequence),
        ];
        if let Some(id) = new.metadata {
            self.db.sql_update_row(META, id, &record)?;
        } else {
            self.db.raw_insert(META, &record)?;
        }
        self.rebuild_indexes(name)?;
        self.tables.clear();
        Ok(())
    }
    fn synthetic_ddl(&self, old: &Rules, name: &str) -> Result<ast::CreateTable> {
        if let Some(ddl) = &old.ddl {
            return Ok(ddl.clone());
        }
        let columns = old
            .schema
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| {
                format!(
                    "{} {}{}{}",
                    quote(&c.name),
                    sql_type_name(c.data_type),
                    if c.nullable { "" } else { " NOT NULL" },
                    if old.primary == [i] {
                        " PRIMARY KEY"
                    } else {
                        ""
                    }
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let (s, _) =
            opendb_sql::relational_syntax(&format!("CREATE TABLE {}({columns})", quote(name)))?;
        let ast::Statement::CreateTable(ddl) = *s else {
            unreachable!()
        };
        Ok(ddl)
    }
    fn alter_rename_table(&mut self, old_name: &str, new_name: String) -> Result<()> {
        if new_name.starts_with("__opendb_") {
            return Err(invalid("reserved SQL schema name"));
        }
        if self.db.active_catalog().table(&new_name).is_ok() || self.find_view(&new_name)?.is_some()
        {
            return Err(invalid("table or view already exists"));
        }
        if old_name == new_name {
            let _ = self.db.active_catalog().table(old_name)?;
            return Ok(());
        }
        self.manage_native_table(old_name)?;
        let old_rules = self.rules(old_name)?;
        let table_id = self.db.active_catalog().table(old_name)?.id;
        let mut ddl = self.synthetic_ddl(&old_rules, old_name)?;
        ddl.name = ast::ObjectName::from(vec![ast::Ident::with_quote('"', &new_name)]);
        for col in &mut ddl.columns {
            for opt in &mut col.options {
                if let ast::ColumnOption::ForeignKey(fk) = &mut opt.option
                    && object(&fk.foreign_table).ok().as_deref() == Some(old_name)
                {
                    fk.foreign_table =
                        ast::ObjectName::from(vec![ast::Ident::with_quote('"', &new_name)]);
                }
            }
        }
        for c in &mut ddl.constraints {
            if let ast::TableConstraint::ForeignKey(fk) = c
                && object(&fk.foreign_table).ok().as_deref() == Some(old_name)
            {
                fk.foreign_table =
                    ast::ObjectName::from(vec![ast::Ident::with_quote('"', &new_name)]);
            }
        }
        let child_list = self.child_rules(old_name)?;
        self.db.invalidate_metadata_caches();
        self.db.fast_insert_cache.clear();
        self.db.cluster_cols_cache.clear();
        self.db
            .mutate(|view, catalog| catalog.rename_table(view, table_id, new_name.clone()))?;
        let record = [
            Value::Text(new_name.clone()),
            Value::Text(ast::Statement::CreateTable(ddl).to_string()),
            Value::Integer(old_rules.sequence),
        ];
        if let Some(meta_id) = old_rules.metadata {
            self.db.sql_update_row(META, meta_id, &record)?;
        }
        for child in child_list {
            if child.schema.name == old_name {
                continue;
            }
            if let Some(meta_id) = child.metadata {
                let mut child_ddl = self.synthetic_ddl(&child, &child.schema.name)?;
                for col in &mut child_ddl.columns {
                    for opt in &mut col.options {
                        if let ast::ColumnOption::ForeignKey(fk) = &mut opt.option
                            && object(&fk.foreign_table).ok().as_deref() == Some(old_name)
                        {
                            fk.foreign_table =
                                ast::ObjectName::from(vec![ast::Ident::with_quote('"', &new_name)]);
                        }
                    }
                }
                for c in &mut child_ddl.constraints {
                    if let ast::TableConstraint::ForeignKey(fk) = c
                        && object(&fk.foreign_table).ok().as_deref() == Some(old_name)
                    {
                        fk.foreign_table =
                            ast::ObjectName::from(vec![ast::Ident::with_quote('"', &new_name)]);
                    }
                }
                self.db.sql_update_row(
                    META,
                    meta_id,
                    &[
                        Value::Text(child.schema.name.clone()),
                        Value::Text(ast::Statement::CreateTable(child_ddl).to_string()),
                        Value::Integer(child.sequence),
                    ],
                )?;
            }
        }
        self.rename_table_in_indexes(old_name, &new_name)?;
        self.tables.clear();
        Ok(())
    }
    fn alter_rename_column(&mut self, name: &str, old_col: &str, new_col: String) -> Result<()> {
        let table = self.db.active_catalog().table(name)?.clone();
        if table.column_snapshot.is_some() {
            return unsupported("ALTER on a table with column snapshots");
        }
        if !table.schema.columns.iter().any(|c| c.name == old_col) {
            return Err(invalid("unknown column"));
        }
        if old_col == new_col {
            return Ok(());
        }
        if table.schema.columns.iter().any(|c| c.name == new_col) {
            return Err(invalid("column already exists"));
        }
        self.manage_native_table(name)?;
        let old_rules = self.rules(name)?;
        let mut ddl = self.synthetic_ddl(&old_rules, name)?;
        for col in &mut ddl.columns {
            if ident(&col.name) == old_col {
                col.name = ast::Ident::with_quote('"', &new_col);
            }
            for opt in &mut col.options {
                match &mut opt.option {
                    ast::ColumnOption::Check(c) => {
                        rename_ident_in_expr(&mut c.expr, old_col, &new_col)
                    }
                    ast::ColumnOption::ForeignKey(fk) => {
                        for c_id in &mut fk.columns {
                            if ident(c_id) == old_col {
                                *c_id = ast::Ident::with_quote('"', &new_col);
                            }
                        }
                        if object(&fk.foreign_table).ok().as_deref() == Some(name) {
                            for r_id in &mut fk.referred_columns {
                                if ident(r_id) == old_col {
                                    *r_id = ast::Ident::with_quote('"', &new_col);
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        for c in &mut ddl.constraints {
            match c {
                ast::TableConstraint::PrimaryKey(p) => {
                    for ic in &mut p.columns {
                        if let ast::Expr::Identifier(id) = &mut ic.column.expr
                            && ident(id) == old_col
                        {
                            *id = ast::Ident::with_quote('"', &new_col);
                        }
                    }
                }
                ast::TableConstraint::Unique(u) => {
                    for ic in &mut u.columns {
                        if let ast::Expr::Identifier(id) = &mut ic.column.expr
                            && ident(id) == old_col
                        {
                            *id = ast::Ident::with_quote('"', &new_col);
                        }
                    }
                }
                ast::TableConstraint::Check(chk) => {
                    rename_ident_in_expr(&mut chk.expr, old_col, &new_col);
                }
                ast::TableConstraint::ForeignKey(fk) => {
                    for c_id in &mut fk.columns {
                        if ident(c_id) == old_col {
                            *c_id = ast::Ident::with_quote('"', &new_col);
                        }
                    }
                    if object(&fk.foreign_table).ok().as_deref() == Some(name) {
                        for r_id in &mut fk.referred_columns {
                            if ident(r_id) == old_col {
                                *r_id = ast::Ident::with_quote('"', &new_col);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        let child_list = self.child_rules(name)?;
        self.db.invalidate_metadata_caches();
        self.db.fast_insert_cache.clear();
        self.db.cluster_cols_cache.clear();
        self.db.mutate(|view, catalog| {
            catalog.rename_column(view, table.id, old_col, new_col.clone())
        })?;
        if let Some(meta_id) = old_rules.metadata {
            self.db.sql_update_row(
                META,
                meta_id,
                &[
                    Value::Text(name.to_string()),
                    Value::Text(ast::Statement::CreateTable(ddl).to_string()),
                    Value::Integer(old_rules.sequence),
                ],
            )?;
        }
        for child in child_list {
            if child.schema.name == name {
                continue;
            }
            if let Some(meta_id) = child.metadata {
                let mut child_ddl = self.synthetic_ddl(&child, &child.schema.name)?;
                for col in &mut child_ddl.columns {
                    for opt in &mut col.options {
                        if let ast::ColumnOption::ForeignKey(fk) = &mut opt.option
                            && object(&fk.foreign_table).ok().as_deref() == Some(name)
                        {
                            for r_id in &mut fk.referred_columns {
                                if ident(r_id) == old_col {
                                    *r_id = ast::Ident::with_quote('"', &new_col);
                                }
                            }
                        }
                    }
                }
                for c in &mut child_ddl.constraints {
                    if let ast::TableConstraint::ForeignKey(fk) = c
                        && object(&fk.foreign_table).ok().as_deref() == Some(name)
                    {
                        for r_id in &mut fk.referred_columns {
                            if ident(r_id) == old_col {
                                *r_id = ast::Ident::with_quote('"', &new_col);
                            }
                        }
                    }
                }
                self.db.sql_update_row(
                    META,
                    meta_id,
                    &[
                        Value::Text(child.schema.name.clone()),
                        Value::Text(ast::Statement::CreateTable(child_ddl).to_string()),
                        Value::Integer(child.sequence),
                    ],
                )?;
            }
        }
        self.rename_column_in_indexes(name, old_col, &new_col)?;
        self.tables.clear();
        Ok(())
    }
    fn alter_drop_column(
        &mut self,
        name: &str,
        col_name: &str,
        if_exists: bool,
        cascade: bool,
    ) -> Result<()> {
        let table = self.db.active_catalog().table(name)?.clone();
        if table.column_snapshot.is_some() {
            return unsupported("ALTER on a table with column snapshots");
        }
        let Some(col_idx) = table.schema.columns.iter().position(|c| c.name == col_name) else {
            if if_exists {
                return Ok(());
            }
            return Err(invalid("unknown column"));
        };
        if table.schema.columns.len() <= 1 {
            return Err(invalid("cannot drop the only column of a table"));
        }
        self.manage_native_table(name)?;
        let old_rules = self.rules(name)?;
        if old_rules.primary.contains(&col_idx) {
            return Err(invalid("cannot drop primary key column"));
        }
        if !cascade {
            if old_rules
                .foreign
                .iter()
                .any(|fk| fk.columns.contains(&col_idx))
            {
                return Err(invalid("cannot drop column referenced by foreign key"));
            }
            if old_rules
                .checks
                .iter()
                .any(|e| expr_references_column(e, col_name))
            {
                return Err(invalid("cannot drop column referenced by CHECK constraint"));
            }
            if old_rules
                .unique
                .iter()
                .any(|u| u.columns.contains(&col_idx))
            {
                return Err(invalid(
                    "cannot drop column with UNIQUE constraint or index",
                ));
            }
            if self.indexes(Some(name))?.iter().any(|ix| {
                ix.columns.contains(&col_idx)
                    || ix
                        .predicate
                        .as_ref()
                        .is_some_and(|p| expr_references_column(p, col_name))
            }) {
                return Err(invalid("cannot drop indexed column"));
            }
        }
        let children = self.child_rules(name)?;
        let parent_referenced = children.iter().any(|ch| {
            ch.foreign
                .iter()
                .any(|fk| fk.table == name && fk.referred.iter().any(|r| r == col_name))
        });
        if parent_referenced && !cascade {
            return Err(invalid(
                "cannot drop column referenced by child foreign key",
            ));
        }

        // Collect indexes referencing the dropped column so we can remove them under CASCADE.
        let drop_ix_names: Vec<String> = self
            .indexes(Some(name))?
            .into_iter()
            .filter(|ix| {
                ix.columns.contains(&col_idx)
                    || ix
                        .predicate
                        .as_ref()
                        .is_some_and(|p| expr_references_column(p, col_name))
            })
            .map(|ix| ix.name)
            .collect();
        for ix_name in drop_ix_names {
            self.drop_index_internal(&ix_name, true)?;
        }

        let mut ddl = self.synthetic_ddl(&old_rules, name)?;
        ddl.columns.retain(|c| ident(&c.name) != col_name);
        ddl.constraints.retain(|c| match c {
            ast::TableConstraint::Unique(u) => !u.columns.iter().any(
                |ic| matches!(&ic.column.expr, ast::Expr::Identifier(id) if ident(id) == col_name),
            ),
            ast::TableConstraint::Check(chk) => !expr_references_column(&chk.expr, col_name),
            ast::TableConstraint::ForeignKey(fk) => {
                !fk.columns.iter().any(|id| ident(id) == col_name)
                    && !(object(&fk.foreign_table).ok().as_deref() == Some(name)
                        && fk.referred_columns.iter().any(|id| ident(id) == col_name))
            }
            _ => true,
        });
        let new = Rules::parse(&ddl)?;
        let live_rows = self.db.scan(name)?;
        let new_pk_col = table.primary_key.as_ref().map(|pk| {
            if pk.column > col_idx {
                pk.column - 1
            } else {
                pk.column
            }
        });
        self.db
            .reset_table_storage_for_alter(name, new.schema.clone(), new_pk_col)?;
        for (_, mut values) in live_rows {
            self.budget.step()?;
            values.remove(col_idx);
            new.schema.validate_row(&values)?;
            self.db.raw_insert(name, &values)?;
        }
        if let Some(meta_id) = old_rules.metadata {
            self.db.sql_update_row(
                META,
                meta_id,
                &[
                    Value::Text(name.to_string()),
                    Value::Text(ast::Statement::CreateTable(ddl).to_string()),
                    Value::Integer(old_rules.sequence),
                ],
            )?;
        }
        if cascade {
            for child in children {
                if let Some(meta_id) = child.metadata {
                    let mut cddl = self.synthetic_ddl(&child, &child.schema.name)?;
                    for col in &mut cddl.columns {
                        col.options.retain(|o| {
                            !matches!(
                                &o.option,
                                ast::ColumnOption::ForeignKey(fk)
                                    if object(&fk.foreign_table).ok().as_deref() == Some(name)
                                        && fk.referred_columns.iter().any(|r| ident(r) == col_name)
                            )
                        });
                    }
                    cddl.constraints.retain(|c| {
                        !matches!(
                            c,
                            ast::TableConstraint::ForeignKey(fk)
                                if object(&fk.foreign_table).ok().as_deref() == Some(name)
                                    && fk.referred_columns.iter().any(|r| ident(r) == col_name)
                        )
                    });
                    self.db.sql_update_row(
                        META,
                        meta_id,
                        &[
                            Value::Text(child.schema.name.clone()),
                            Value::Text(ast::Statement::CreateTable(cddl).to_string()),
                            Value::Integer(child.sequence),
                        ],
                    )?;
                }
            }
        }
        self.rebuild_indexes(name)?;
        self.tables.clear();
        Ok(())
    }
    pub(super) fn drop_statement(
        &mut self,
        object_type: ast::ObjectType,
        if_exists: bool,
        names: &[ast::ObjectName],
        cascade: bool,
    ) -> Result<StatementResult> {
        if !self.parameters.is_empty() {
            return Err(invalid("DROP parameters are not supported"));
        }
        for target in names {
            let name = object(target)?;
            match object_type {
                ast::ObjectType::Table => {
                    if name.starts_with("__opendb_") {
                        return Err(invalid("reserved SQL schema name"));
                    }
                    if self.db.active_catalog().table(&name).is_err() {
                        if if_exists {
                            continue;
                        }
                        return Err(invalid(&format!("unknown table {name}")));
                    }
                    self.drop_table_one(&name, cascade)?;
                }
                ast::ObjectType::View => {
                    if name.starts_with("__opendb_") {
                        return Err(invalid("reserved view name"));
                    }
                    self.drop_view_one(&name, if_exists)?;
                }
                ast::ObjectType::Index => {
                    if name.starts_with("__opendb_") {
                        return Err(invalid("cannot drop reserved or constraint index"));
                    }
                    self.drop_index(&name, if_exists)?;
                }
                _ => return unsupported("DROP object type"),
            }
        }
        Ok(StatementResult::default())
    }
    pub(super) fn drop_table_one(&mut self, name: &str, cascade: bool) -> Result<()> {
        let children = self.child_rules(name)?;
        let non_self: Vec<Rules> = children
            .into_iter()
            .filter(|c| c.schema.name != name)
            .collect();
        if !non_self.is_empty() && !cascade {
            return Err(invalid(&format!(
                "cannot drop table {name}: referenced by foreign key"
            )));
        }
        if cascade {
            for child in non_self {
                if let Some(meta_id) = child.metadata {
                    let mut ddl = self.synthetic_ddl(&child, &child.schema.name)?;
                    for col in &mut ddl.columns {
                        col.options.retain(|o| {
                            !matches!(
                                &o.option,
                                ast::ColumnOption::ForeignKey(fk)
                                    if object(&fk.foreign_table).ok().as_deref() == Some(name)
                            )
                        });
                    }
                    ddl.constraints.retain(|c| {
                        !matches!(
                            c,
                            ast::TableConstraint::ForeignKey(fk)
                                if object(&fk.foreign_table).ok().as_deref() == Some(name)
                        )
                    });
                    self.db.sql_update_row(
                        META,
                        meta_id,
                        &[
                            Value::Text(child.schema.name.clone()),
                            Value::Text(ast::Statement::CreateTable(ddl).to_string()),
                            Value::Integer(child.sequence),
                        ],
                    )?;
                }
            }
        }
        let idxs = self.indexes(Some(name))?;
        for ix in idxs {
            self.drop_index_internal(&ix.name, true)?;
        }
        self.drop_fts_index_if_exists(name)?;
        if self.db.has_sql_schema() {
            for (meta_id, row) in self.metadata_rows()? {
                if let Some(Value::Text(tname)) = row.values.first()
                    && tname == name
                {
                    self.db.raw_delete(META, meta_id)?;
                }
            }
        }
        self.db.sql_definitions.clear();
        self.db.drop_table_storage(name)?;
        if self.db.has_sql_schema() && self.metadata_rows()?.is_empty() {
            let remaining: Vec<String> = self
                .db
                .active_catalog()
                .tables()
                .filter(|t| !t.schema.name.starts_with("__opendb_"))
                .map(|t| t.schema.name.clone())
                .collect();
            for other in remaining {
                self.manage_native_table(&other)?;
            }
        }
        self.tables.clear();
        Ok(())
    }
    pub(super) fn ensure_views_metadata(&mut self) -> Result<()> {
        if !self.db.has_views_meta() {
            self.db.raw_create_table(Schema {
                name: VIEWS_META.into(),
                columns: vec![
                    Column {
                        name: "name".into(),
                        data_type: DataType::Text,
                        nullable: false,
                    },
                    Column {
                        name: "columns".into(),
                        data_type: DataType::Text,
                        nullable: false,
                    },
                    Column {
                        name: "sql".into(),
                        data_type: DataType::Text,
                        nullable: false,
                    },
                ],
            })?;
        }
        Ok(())
    }
    pub(super) fn list_views(&mut self) -> Result<Vec<(String, Vec<String>, String)>> {
        if !self.db.has_views_meta() {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for (_, row) in self.mutation_records(VIEWS_META)? {
            let [Value::Text(n), Value::Text(cols_json), Value::Text(sql)] = row.values.as_slice()
            else {
                return Err(Error::Corrupt("SQL view metadata shape".into()));
            };
            let cols: Vec<String> = serde_json::from_str(cols_json)
                .map_err(|_| Error::Corrupt("SQL view columns JSON".into()))?;
            out.push((n.clone(), cols, sql.clone()));
        }
        Ok(out)
    }
    pub(super) fn find_view(
        &mut self,
        name: &str,
    ) -> Result<Option<(RecordId, Vec<String>, String)>> {
        if !self.db.has_views_meta() {
            return Ok(None);
        }
        for (id, row) in self.mutation_records(VIEWS_META)? {
            let [Value::Text(n), Value::Text(cols_json), Value::Text(sql)] = row.values.as_slice()
            else {
                return Err(Error::Corrupt("SQL view metadata shape".into()));
            };
            if n == name {
                let cols: Vec<String> = serde_json::from_str(cols_json)
                    .map_err(|_| Error::Corrupt("SQL view columns JSON".into()))?;
                return Ok(Some((id, cols, sql.clone())));
            }
        }
        Ok(None)
    }
    pub(super) fn create_view(&mut self, cv: &ast::CreateView) -> Result<StatementResult> {
        if !self.parameters.is_empty() {
            return Err(invalid("view parameters are not supported"));
        }
        if cv.materialized
            || cv.secure
            || cv.temporary
            || cv.copy_grants
            || cv.to.is_some()
            || !cv.cluster_by.is_empty()
        {
            return unsupported("CREATE VIEW modifier");
        }
        let name = object(&cv.name)?;
        if name.starts_with("__opendb_") {
            return Err(invalid("reserved SQL view name"));
        }
        if self.db.active_catalog().table(&name).is_ok() {
            return Err(invalid("a table with that name already exists"));
        }
        let existing = self.find_view(&name)?;
        if existing.is_some() {
            if cv.if_not_exists {
                return Ok(StatementResult::default());
            }
            if !cv.or_replace {
                return Err(invalid("view already exists"));
            }
        }
        self.describing = true;
        let rel = self.query(&cv.query);
        self.describing = false;
        let rel = rel?;
        let cols: Vec<String> = cv.columns.iter().map(|c| ident(&c.name)).collect();
        if !cols.is_empty() && cols.len() != rel.fields.len() {
            return Err(invalid("CREATE VIEW column count mismatch"));
        }
        let cols_json = serde_json::to_string(&cols).map_err(|e| Error::Invalid(e.to_string()))?;
        let query_sql = cv.query.to_string();
        self.ensure_views_metadata()?;
        let row = [
            Value::Text(name.clone()),
            Value::Text(cols_json),
            Value::Text(query_sql),
        ];
        if let Some((id, _, _)) = existing {
            self.db.sql_update_row(VIEWS_META, id, &row)?;
        } else {
            self.db.raw_insert(VIEWS_META, &row)?;
        }
        Ok(StatementResult::default())
    }
    fn drop_view_one(&mut self, name: &str, if_exists: bool) -> Result<()> {
        if let Some((id, _, _)) = self.find_view(name)? {
            self.db.raw_delete(VIEWS_META, id)?;
            Ok(())
        } else if if_exists {
            Ok(())
        } else {
            Err(invalid(&format!("unknown view {name}")))
        }
    }
    pub(super) fn manage_native_table(&mut self, name: &str) -> Result<()> {
        let rules = self.rules(name)?;
        if rules.metadata.is_some() {
            return Ok(());
        }
        let columns = rules
            .schema
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| {
                format!(
                    "{} {}{}{}",
                    quote(&c.name),
                    match c.data_type {
                        DataType::Integer => "INTEGER",
                        DataType::Float => "DOUBLE",
                        DataType::Boolean => "BOOLEAN",
                        DataType::Text => "TEXT",
                        DataType::Blob => "BLOB",
                    },
                    if c.nullable { "" } else { " NOT NULL" },
                    if rules.primary == [i] {
                        " PRIMARY KEY"
                    } else {
                        ""
                    }
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        self.ensure_metadata()?;
        self.db.raw_insert(
            META,
            &[
                Value::Text(name.into()),
                Value::Text(format!("CREATE TABLE {}({columns})", quote(name))),
                Value::Integer(0),
            ],
        )?;
        Ok(())
    }
    fn ensure_metadata(&mut self) -> Result<()> {
        if !self.db.has_sql_schema() {
            self.db.raw_create_table(Schema {
                name: META.into(),
                columns: vec![
                    Column {
                        name: "name".into(),
                        data_type: DataType::Text,
                        nullable: false,
                    },
                    Column {
                        name: "definition".into(),
                        data_type: DataType::Text,
                        nullable: false,
                    },
                    Column {
                        name: "sequence".into(),
                        data_type: DataType::Integer,
                        nullable: false,
                    },
                ],
            })?;
            self.db.mutate(|view, _| {
                view.changes.features |= FEATURE;
                Ok(())
            })?;
        }
        Ok(())
    }
    fn bind_foreign(&mut self, r: &Rules) -> Result<()> {
        for fk in &r.foreign {
            let parent = if fk.table == r.schema.name {
                r.clone()
            } else {
                self.rules(&fk.table)?
            };
            let indices = column_indices(&parent.schema, fk.referred.clone())?;
            if !parent
                .unique
                .iter()
                .any(|u| u.predicate.is_none() && u.columns == indices)
            {
                return Err(invalid("foreign key target must be unique"));
            }
            for (i, j) in fk.columns.iter().zip(indices) {
                if r.schema.columns[*i].data_type != parent.schema.columns[j].data_type {
                    return Err(invalid("foreign key type mismatch"));
                }
            }
        }
        Ok(())
    }
    pub(super) fn insert_defaults(
        &mut self,
        r: &mut Rules,
        columns: &[usize],
        input: &[Value],
    ) -> Result<Vec<Value>> {
        let ctx = Eval::new(Arc::new(vec![]), self.budget.row(vec![])?);
        let mut values = vec![Value::Null; r.schema.columns.len()];
        for (i, e) in r.defaults.iter().enumerate() {
            if !columns.contains(&i)
                && let Some(e) = e
            {
                values[i] = self.eval(e, &ctx)?;
            }
        }
        for (i, v) in columns.iter().zip(input) {
            values[*i] = if self.parameters.is_empty()
                && r.schema.columns[*i].data_type == DataType::Float
                && let Value::Integer(n) = v
            {
                Value::Float(*n as f64)
            } else {
                v.clone()
            };
        }
        if r.primary.len() == 1
            && r.schema.columns[r.primary[0]].data_type == DataType::Integer
            && r.ddl.is_some()
        {
            let i = r.primary[0];
            if values[i] == Value::Null {
                let max = match self.db.maximum_integer_key(&r.schema.name)? {
                    Some(n) => {
                        if r.auto {
                            n.max(r.sequence).max(0)
                        } else {
                            n
                        }
                    }
                    None => {
                        if r.auto {
                            r.sequence
                        } else {
                            0
                        }
                    }
                };
                values[i] = Value::Integer(
                    max.checked_add(1)
                        .ok_or_else(|| invalid("automatic integer key exhausted"))?,
                );
            }
            if r.auto
                && let Value::Integer(id) = values[i]
            {
                r.sequence = r.sequence.max(id);
            }
        }
        Ok(values)
    }
    pub(super) fn persist_sequence(&mut self, r: &Rules) -> Result<()> {
        if r.auto
            && let Some(id) = r.metadata
        {
            let sql =
                ast::Statement::CreateTable(r.ddl.clone().expect("managed schema")).to_string();
            self.db.raw_update(
                META,
                id,
                &[
                    Value::Text(r.schema.name.clone()),
                    Value::Text(sql),
                    Value::Integer(r.sequence),
                ],
            )?;
        }
        Ok(())
    }
    pub(super) fn check_row(&mut self, r: &Rules, values: &[Value]) -> Result<()> {
        self.check_local_row(r, values)?;
        self.check_foreign_row(r, values)
    }
    pub(super) fn check_local_row(&mut self, r: &Rules, values: &[Value]) -> Result<()> {
        r.schema.validate_row(values)?;
        let ctx = Eval::new(fields(&r.schema), self.budget.row(values.to_vec())?);
        for e in &r.checks {
            if truth(&self.eval(e, &ctx)?)? == Some(false) {
                return Err(invalid("CHECK constraint failed"));
            }
        }
        Ok(())
    }
    pub(super) fn check_foreign_row(&mut self, r: &Rules, values: &[Value]) -> Result<()> {
        for fk in &r.foreign {
            let child = fk
                .columns
                .iter()
                .map(|i| values[*i].clone())
                .collect::<Vec<_>>();
            if child.contains(&Value::Null) {
                continue;
            }
            let parent = self.rules(&fk.table)?;
            let indices = column_indices(&parent.schema, fk.referred.clone())?;
            // A newly inserted/updated self-reference can refer to this same row.
            if fk.table == r.schema.name
                && equal_key(
                    &child,
                    &indices
                        .iter()
                        .map(|i| values[*i].clone())
                        .collect::<Vec<_>>(),
                )?
            {
                continue;
            }
            if self
                .find_key(&parent.schema.name, &indices, &child, None, None)?
                .is_none()
            {
                return Err(invalid("foreign key constraint failed"));
            }
        }
        Ok(())
    }
    pub(super) fn child_rules(&mut self, parent: &str) -> Result<Vec<Rules>> {
        let names = self
            .metadata_rows()?
            .iter()
            .map(|(_, row)| match &row.values[0] {
                Value::Text(s) => Ok(s.clone()),
                _ => Err(Error::Corrupt("SQL schema name".into())),
            })
            .collect::<Result<Vec<_>>>()?;
        let mut rules = vec![];
        for name in names {
            let r = self.rules(&name)?;
            if r.foreign.iter().any(|f| f.table == parent) {
                rules.push(r);
            }
        }
        Ok(rules)
    }
    pub(super) fn check_parent_update(
        &mut self,
        parent: &Rules,
        id: RecordId,
        old: &[Value],
        new: &[Value],
    ) -> Result<()> {
        for child in self.child_rules(&parent.schema.name)? {
            for fk in child
                .foreign
                .iter()
                .filter(|f| f.table == parent.schema.name)
            {
                let indices = column_indices(&parent.schema, fk.referred.clone())?;
                let oldkey = indices.iter().map(|i| old[*i].clone()).collect::<Vec<_>>();
                let newkey = indices.iter().map(|i| new[*i].clone()).collect::<Vec<_>>();
                if equal_key(&oldkey, &newkey)? {
                    continue;
                }
                if let Some((found, row)) =
                    self.find_key(&child.schema.name, &fk.columns, &oldkey, None, None)?
                {
                    if child.schema.name == parent.schema.name && found == id {
                        let own = fk
                            .columns
                            .iter()
                            .map(|i| new[*i].clone())
                            .collect::<Vec<_>>();
                        if equal_key(&own, &newkey)?
                            && self
                                .find_key(&child.schema.name, &fk.columns, &oldkey, Some(id), None)?
                                .is_none()
                        {
                            continue;
                        }
                    }
                    let _ = row;
                    return Err(invalid("foreign key restricts parent key update"));
                }
            }
        }
        Ok(())
    }
    pub(super) fn delete_checked(
        &mut self,
        name: &str,
        id: RecordId,
        deleting: &mut HashSet<(String, RecordId)>,
        depth: usize,
    ) -> Result<bool> {
        self.budget.step()?;
        if depth > 32 {
            return Err(invalid("foreign key cascade depth limit"));
        }
        if deleting.contains(&(name.into(), id)) {
            return Ok(false);
        }
        self.constraint_charges
            .push(self.budget.charge(name.len().saturating_add(128))?);
        deleting.insert((name.into(), id));
        let Some(values) = self.db.get(name, id)? else {
            return Ok(false);
        };
        let parent = self.rules(name)?;
        for child in self.child_rules(name)? {
            for fk in child.foreign.iter().filter(|f| f.table == name) {
                let indices = column_indices(&parent.schema, fk.referred.clone())?;
                let key = indices
                    .iter()
                    .map(|i| values[*i].clone())
                    .collect::<Vec<_>>();
                loop {
                    let found = self.find_key(&child.schema.name, &fk.columns, &key, None, None)?;
                    let Some((child_id, _)) = found else {
                        break;
                    };
                    if deleting.contains(&(child.schema.name.clone(), child_id)) {
                        // Cyclic CASCADE: the ancestor is already scheduled. Other
                        // matching children must still be checked.
                        let records = self.mutation_records(&child.schema.name)?;
                        let mut next = None;
                        for (next_id, row) in records {
                            if !deleting.contains(&(child.schema.name.clone(), next_id))
                                && equal_key(
                                    &key,
                                    &fk.columns
                                        .iter()
                                        .map(|i| row.values[*i].clone())
                                        .collect::<Vec<_>>(),
                                )?
                            {
                                next = Some(next_id);
                                break;
                            }
                        }
                        let Some(next_id) = next else {
                            break;
                        };
                        if !fk.cascade {
                            return Err(invalid("foreign key restricts parent deletion"));
                        }
                        self.delete_checked(&child.schema.name, next_id, deleting, depth + 1)?;
                        continue;
                    }
                    if !fk.cascade {
                        return Err(invalid("foreign key restricts parent deletion"));
                    }
                    self.delete_checked(&child.schema.name, child_id, deleting, depth + 1)?;
                }
            }
        }
        self.indexes_remove(name, id, &values)?;
        self.db.raw_delete(name, id)
    }
    pub(super) fn find_key(
        &mut self,
        name: &str,
        indices: &[usize],
        values: &[Value],
        exclude: Option<RecordId>,
        predicate: Option<&ast::Expr>,
    ) -> Result<Option<(RecordId, Row)>> {
        let has_analytics = self.db.active_catalog().table(name)?.analytics.is_some();
        for index in self.indexes(Some(name))? {
            if has_analytics && !index.unique {
                continue;
            }
            if predicate.is_none()
                && index.predicate.is_none()
                && index.ordered
                && !self.db.active_catalog().table(name)?.schema.columns
                    [*index.columns.last().unwrap()]
                .nullable
                && index.columns.len() == indices.len() + 1
                && index.columns.starts_with(indices)
            {
                return self.prefix_key(&index, values, exclude);
            }
            if index.columns == indices && index.predicate.as_ref() == predicate {
                let schema = self.db.active_catalog().table(name)?.schema.clone();
                let mut candidate = vec![Value::Null; schema.columns.len()];
                for (i, v) in indices.iter().zip(values) {
                    candidate[*i] = v.clone();
                }
                // A partial predicate may reference other columns; use its index
                // only if the complete indexed row is available to the caller.
                if predicate.is_none() {
                    for id in self.index_lookup(&index, &candidate)? {
                        if Some(id) != exclude {
                            return Ok(Some((
                                id,
                                self.budget.row(
                                    self.db.get(name, id)?.ok_or_else(|| {
                                        Error::Corrupt("index row missing".into())
                                    })?,
                                )?,
                            )));
                        }
                    }
                    return Ok(None);
                }
            }
        }
        let table = self.db.active_catalog().table(name)?.clone();
        let f = fields(&table.schema);
        if let Some(pk) = &table.primary_key
            && indices == [pk.column]
            && predicate.is_none()
            && let [Value::Integer(key)] = values
        {
            let value = self.db.read(|view| {
                let Some(id) = (crate::BTree { anchor: pk.anchor }).get(view, *key)? else {
                    return Ok(None);
                };
                if Some(id) == exclude {
                    return Ok(None);
                }
                Ok(Some((id, crate::indexed_row(view, &table, pk, *key, id)?)))
            })?;
            return value
                .map(|(id, row)| self.budget.row(row).map(|row| (id, row)))
                .transpose();
        }
        let mut cursor = table.heap().cursor();
        loop {
            self.budget.step()?;
            let batch = self.db.read(|v| cursor.next_batch(v, 64))?;
            if batch.is_empty() {
                break;
            }
            for (id, bytes) in batch {
                if Some(id) == exclude {
                    continue;
                }
                let row = self.budget.row(crate::decode_table_row(&table, &bytes)?)?;
                let selected = indices
                    .iter()
                    .map(|i| row.values[*i].clone())
                    .collect::<Vec<_>>();
                if !equal_key(values, &selected)? {
                    continue;
                }
                if let Some(e) = predicate
                    && truth(&self.eval(e, &Eval::new(f.clone(), row.clone()))?)? != Some(true)
                {
                    continue;
                }
                return Ok(Some((id, row)));
            }
        }
        if table.analytics.is_some() {
            let manifest = self.db.load_analytics_manifest(&table)?;
            let mut needed = vec![false; table.schema.columns.len()];
            if predicate.is_some() {
                needed.fill(true);
            } else {
                for &i in indices {
                    if let Some(flag) = needed.get_mut(i) {
                        *flag = true;
                    }
                }
            }
            for leaf in &manifest.leaves {
                for seg in &leaf.segments {
                    self.budget.step()?;
                    let (batch, bitmap) = self.db.read(|view| {
                        let batch = seg.segment.load_projected(view, &needed)?;
                        let bitmap = if seg.del_page != 0 {
                            Some(opendb_column::DeletionBitmap::decode(
                                &view.read_page(seg.del_page)?,
                                table.id,
                                seg.segment_id,
                            )?)
                        } else {
                            None
                        };
                        Ok((batch, bitmap))
                    })?;
                    for row_idx in 0..batch.row_count() {
                        if bitmap.as_ref().is_some_and(|b| b.is_deleted(row_idx)) {
                            continue;
                        }
                        let id = crate::analytics::cold_record_id(seg.segment_id, row_idx);
                        if Some(id) == exclude {
                            continue;
                        }
                        let raw = batch.row(row_idx)?;
                        let selected = indices.iter().map(|i| raw[*i].clone()).collect::<Vec<_>>();
                        if !equal_key(values, &selected)? {
                            continue;
                        }
                        let row = self.budget.row(raw)?;
                        if let Some(e) = predicate
                            && truth(&self.eval(e, &Eval::new(f.clone(), row.clone()))?)?
                                != Some(true)
                        {
                            continue;
                        }
                        return Ok(Some((id, row)));
                    }
                }
            }
        }
        Ok(None)
    }
    pub(super) fn conflicts(
        &mut self,
        r: &Rules,
        values: &[Value],
        exclude: Option<RecordId>,
    ) -> Result<Vec<(usize, RecordId, Row)>> {
        let mut conflicts = vec![];
        for (i, u) in r.unique.iter().enumerate() {
            let selected = u
                .columns
                .iter()
                .map(|i| values[*i].clone())
                .collect::<Vec<_>>();
            if selected.contains(&Value::Null) {
                continue;
            }
            if let Some(e) = &u.predicate
                && truth(&self.eval(
                    e,
                    &Eval::new(fields(&r.schema), self.budget.row(values.to_vec())?),
                )?)? != Some(true)
            {
                continue;
            }
            if let Some(index_id) = u.index_id {
                let index = self
                    .indexes(Some(&r.schema.name))?
                    .into_iter()
                    .find(|d| d.id == index_id)
                    .ok_or_else(|| Error::Corrupt("unique index missing".into()))?;
                for id in self.index_lookup(&index, values)? {
                    if Some(id) != exclude {
                        let row = self
                            .db
                            .get(&r.schema.name, id)?
                            .ok_or_else(|| Error::Corrupt("unique index row missing".into()))?;
                        conflicts.push((i, id, self.budget.row(row)?));
                    }
                }
                continue;
            }
            if let Some((id, row)) = self.find_key(
                &r.schema.name,
                &u.columns,
                &selected,
                exclude,
                u.predicate.as_ref(),
            )? {
                conflicts.push((i, id, row));
            }
        }
        Ok(conflicts)
    }
}
fn equal_key(a: &[Value], b: &[Value]) -> Result<bool> {
    if a.len() != b.len() || a.contains(&Value::Null) || b.contains(&Value::Null) {
        return Ok(false);
    }
    for (a, b) in a.iter().zip(b) {
        if !compare(a, b)?.is_eq() {
            return Ok(false);
        }
    }
    Ok(true)
}
impl Database {
    pub(crate) fn sql_update_row(
        &mut self,
        name: &str,
        id: RecordId,
        values: &[Value],
    ) -> Result<RecordId> {
        match self.sql_atomic(|db| db.raw_update(name, id, values)) {
            Ok(()) => return Ok(id),
            Err(Error::Invalid(m)) if m == "record growth exceeds page capacity" => {}
            Err(e) => return Err(e),
        }
        self.column_cache.clear();
        self.mutate(|view, catalog| {
            let table = catalog.table(name)?.clone();
            table.schema.validate_row(values)?;
            let old = table
                .heap()
                .get(view, id)?
                .ok_or_else(|| invalid("missing SQL update row"))?;
            let old = crate::decode_table_row(&table, &old)?;
            let keys = if let Some(pk) = &table.primary_key {
                let (Value::Integer(old_key), Value::Integer(new_key)) =
                    (&old[pk.column], &values[pk.column])
                else {
                    return Err(Error::Corrupt("SQL update primary key".into()));
                };
                let tree = crate::BTree { anchor: pk.anchor };
                if tree.get(view, *old_key)? != Some(id) {
                    return Err(Error::Corrupt("SQL update index mismatch".into()));
                }
                if old_key != new_key && tree.get(view, *new_key)?.is_some() {
                    return Err(invalid("duplicate primary key"));
                }
                Some((tree, *old_key, *new_key))
            } else {
                None
            };
            let encoded = crate::encode_record(values)?;
            let (deleted, freed) = table.heap().delete_returning_freed(view, id)?;
            if !deleted {
                return Err(Error::Corrupt("SQL update missing record".into()));
            }
            if !freed.is_empty() {
                view.free_pages(&freed)?;
            }
            let replacement = table.heap().insert(view, &encoded)?;
            if let Some((tree, old_key, new_key)) = keys {
                tree.delete(view, old_key)?;
                tree.insert(view, new_key, replacement)?;
            }
            view.changes.heap_hints.remove(&table.id);
            view.changes.reclaim_hints.remove(&table.id);
            catalog.record_mutation(view, table.id)?;
            Ok(replacement)
        })
    }
    pub(crate) fn validate_sql_schema(&mut self, cancellation: &CancellationToken) -> Result<()> {
        if !self.has_sql_schema() && !self.has_views_meta() {
            return Ok(());
        }
        let mut engine = Engine::new(self, &[], QueryOptions::default(), cancellation.clone());
        if engine.db.has_sql_schema() {
            let mut names = HashSet::new();
            for (_, row) in engine.metadata_rows()? {
                let [Value::Text(name), Value::Text(_), Value::Integer(_)] = row.values.as_slice()
                else {
                    return Err(Error::Corrupt("SQL metadata shape".into()));
                };
                if !names.insert(name.clone()) {
                    return Err(Error::Corrupt("duplicate SQL metadata name".into()));
                }
                let rules = engine.rules(name).map_err(|e| match e {
                    Error::Cancelled | Error::Io(_) | Error::Locked => e,
                    Error::Invalid(ref m) if m.contains("budget") || m.contains("limit") => e,
                    _ => Error::Corrupt("invalid SQL schema definition/catalog".into()),
                })?;
                let context = Eval::new(Arc::new(vec![]), engine.budget.row(vec![])?);
                for (i, e) in rules.defaults.iter().enumerate() {
                    if let Some(e) = e {
                        let v = engine.eval(e, &context).map_err(|e| match e {
                            Error::Cancelled | Error::Io(_) => e,
                            _ => Error::Corrupt("invalid SQL DEFAULT".into()),
                        })?;
                        if v != Value::Null
                            && v.data_type() != Some(rules.schema.columns[i].data_type)
                        {
                            return Err(Error::Corrupt("SQL DEFAULT type mismatch".into()));
                        }
                    }
                }
                let f = fields(&rules.schema);
                for e in &rules.checks {
                    engine
                        .validate_expr(e, &f, &[])
                        .map_err(|_| Error::Corrupt("invalid SQL CHECK binding".into()))?;
                }
                engine.bind_foreign(&rules).map_err(|e| match e {
                    Error::Cancelled | Error::Io(_) => e,
                    _ => Error::Corrupt("invalid SQL foreign key binding".into()),
                })?;
            }
            if names.is_empty()
                && engine
                    .db
                    .active_catalog()
                    .tables()
                    .any(|t| !t.schema.name.starts_with("__opendb_"))
            {
                return Err(Error::Corrupt("missing SQL metadata".into()));
            }
        }
        if engine.db.has_views_meta() {
            let _ = engine.list_views().map_err(|e| match e {
                Error::Cancelled | Error::Io(_) | Error::Locked => e,
                _ => Error::Corrupt("invalid SQL view metadata".into()),
            })?;
        }
        Ok(())
    }
    pub(crate) fn has_sql_schema(&self) -> bool {
        self.active_catalog()
            .tables()
            .any(|t| t.schema.name == META)
    }
    pub(crate) fn has_views_meta(&self) -> bool {
        self.active_catalog()
            .tables()
            .any(|t| t.schema.name == VIEWS_META)
    }
    pub(crate) fn sql_write_only(&self) -> Result<()> {
        if self.has_sql_schema() {
            return Err(Error::Unsupported(
                "SQL-managed database requires SQL writes to enforce constraints".into(),
            ));
        }
        Ok(())
    }
}

fn sql_type_name(ty: DataType) -> &'static str {
    match ty {
        DataType::Integer => "INTEGER",
        DataType::Float => "DOUBLE",
        DataType::Boolean => "BOOLEAN",
        DataType::Text => "TEXT",
        DataType::Blob => "BLOB",
    }
}

fn parse_column_data_type(ty: &ast::DataType) -> Result<DataType> {
    match ty {
        ast::DataType::TinyInt(None)
        | ast::DataType::SmallInt(None)
        | ast::DataType::Int2(None)
        | ast::DataType::Int(None)
        | ast::DataType::Int4(None)
        | ast::DataType::Integer(None)
        | ast::DataType::Int8(None)
        | ast::DataType::BigInt(None) => Ok(DataType::Integer),
        ast::DataType::Bool | ast::DataType::Boolean => Ok(DataType::Boolean),
        ast::DataType::Real
        | ast::DataType::DoublePrecision
        | ast::DataType::Double(ast::ExactNumberInfo::None)
        | ast::DataType::Float(ast::ExactNumberInfo::None)
        | ast::DataType::Float4
        | ast::DataType::Float8
        | ast::DataType::Numeric(ast::ExactNumberInfo::None)
        | ast::DataType::Decimal(ast::ExactNumberInfo::None) => Ok(DataType::Float),
        ast::DataType::Text
        | ast::DataType::String(None)
        | ast::DataType::Varchar(None)
        | ast::DataType::CharVarying(None)
        | ast::DataType::CharacterVarying(None)
        | ast::DataType::Char(None)
        | ast::DataType::Character(None)
        | ast::DataType::Date
        | ast::DataType::Datetime(None)
        | ast::DataType::Timestamp(None, _) => Ok(DataType::Text),
        ast::DataType::Blob(None) | ast::DataType::Bytea | ast::DataType::Varbinary(None) => {
            Ok(DataType::Blob)
        }
        _ => unsupported("column type"),
    }
}

pub(super) fn rename_ident_in_expr(e: &mut ast::Expr, old_col: &str, new_col: &str) {
    use ast::Expr as E;
    match e {
        E::Identifier(id) => {
            if ident(id) == old_col {
                *id = ast::Ident::with_quote('"', new_col);
            }
        }
        E::CompoundIdentifier(ids) => {
            if let Some(last) = ids.last_mut()
                && ident(last) == old_col
            {
                *last = ast::Ident::with_quote('"', new_col);
            }
        }
        E::Nested(inner)
        | E::UnaryOp { expr: inner, .. }
        | E::IsNull(inner)
        | E::IsNotNull(inner)
        | E::Cast { expr: inner, .. } => rename_ident_in_expr(inner, old_col, new_col),
        E::BinaryOp { left, right, .. } => {
            rename_ident_in_expr(left, old_col, new_col);
            rename_ident_in_expr(right, old_col, new_col);
        }
        E::Between {
            expr, low, high, ..
        } => {
            rename_ident_in_expr(expr, old_col, new_col);
            rename_ident_in_expr(low, old_col, new_col);
            rename_ident_in_expr(high, old_col, new_col);
        }
        E::In { expr, target, .. } => {
            rename_ident_in_expr(expr, old_col, new_col);
            if let ast::InTarget::List(list) = target {
                for item in list {
                    rename_ident_in_expr(item, old_col, new_col);
                }
            }
        }
        E::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                rename_ident_in_expr(op, old_col, new_col);
            }
            for c in conditions {
                rename_ident_in_expr(&mut c.condition, old_col, new_col);
                rename_ident_in_expr(&mut c.result, old_col, new_col);
            }
            if let Some(el) = else_result {
                rename_ident_in_expr(el, old_col, new_col);
            }
        }
        E::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            rename_ident_in_expr(expr, old_col, new_col);
            if let Some(a) = substring_from {
                rename_ident_in_expr(a, old_col, new_col);
            }
            if let Some(b) = substring_for {
                rename_ident_in_expr(b, old_col, new_col);
            }
        }
        E::Like {
            expr,
            pattern,
            escape_char,
            ..
        }
        | E::ILike {
            expr,
            pattern,
            escape_char,
            ..
        } => {
            rename_ident_in_expr(expr, old_col, new_col);
            rename_ident_in_expr(pattern, old_col, new_col);
            if let Some(esc) = escape_char {
                rename_ident_in_expr(esc, old_col, new_col);
            }
        }
        E::Function(f) => {
            if let ast::FunctionArguments::List(list) = &mut f.args {
                for arg in &mut list.args {
                    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) = arg {
                        rename_ident_in_expr(expr, old_col, new_col);
                    }
                }
            }
            if let Some(filter) = &mut f.filter {
                rename_ident_in_expr(filter, old_col, new_col);
            }
        }
        _ => {}
    }
}

pub(super) fn expr_references_column(e: &ast::Expr, col_name: &str) -> bool {
    use ast::Expr as E;
    match e {
        E::Identifier(id) => ident(id) == col_name,
        E::CompoundIdentifier(ids) => ids.last().is_some_and(|id| ident(id) == col_name),
        E::Nested(inner)
        | E::UnaryOp { expr: inner, .. }
        | E::IsNull(inner)
        | E::IsNotNull(inner)
        | E::Cast { expr: inner, .. } => expr_references_column(inner, col_name),
        E::BinaryOp { left, right, .. } => {
            expr_references_column(left, col_name) || expr_references_column(right, col_name)
        }
        E::Between {
            expr, low, high, ..
        } => {
            expr_references_column(expr, col_name)
                || expr_references_column(low, col_name)
                || expr_references_column(high, col_name)
        }
        E::In { expr, target, .. } => {
            expr_references_column(expr, col_name)
                || matches!(target, ast::InTarget::List(list) if list.iter().any(|x| expr_references_column(x, col_name)))
        }
        E::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand
                .as_ref()
                .is_some_and(|o| expr_references_column(o, col_name))
                || conditions.iter().any(|c| {
                    expr_references_column(&c.condition, col_name)
                        || expr_references_column(&c.result, col_name)
                })
                || else_result
                    .as_ref()
                    .is_some_and(|el| expr_references_column(el, col_name))
        }
        E::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            expr_references_column(expr, col_name)
                || substring_from
                    .as_ref()
                    .is_some_and(|a| expr_references_column(a, col_name))
                || substring_for
                    .as_ref()
                    .is_some_and(|b| expr_references_column(b, col_name))
        }
        E::Like {
            expr,
            pattern,
            escape_char,
            ..
        }
        | E::ILike {
            expr,
            pattern,
            escape_char,
            ..
        } => {
            expr_references_column(expr, col_name)
                || expr_references_column(pattern, col_name)
                || escape_char
                    .as_ref()
                    .is_some_and(|esc| expr_references_column(esc, col_name))
        }
        E::Function(f) => {
            let args_ref = if let ast::FunctionArguments::List(list) = &f.args {
                list.args.iter().any(|arg| match arg {
                    ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) => {
                        expr_references_column(expr, col_name)
                    }
                    _ => false,
                })
            } else {
                false
            };
            args_ref
                || f.filter
                    .as_ref()
                    .is_some_and(|flt| expr_references_column(flt, col_name))
        }
        _ => false,
    }
}
