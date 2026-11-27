//! Strict, bounded SQL subset translated from sqlparser-rs AST into kernel commands.
use opendb_catalog::{Column, Schema};
use opendb_common::{DataType, Error, Result, Value};
use opendb_executor::Compare;
use opendb_planner::{AggregateExpr, Filter, Operand, OrderItem, OutputRef, Query, SelectItem};
use sqlparser::{
    ast::{self as ast, helpers::stmt_create_table::CreateTableBuilder},
    dialect::GenericDialect,
    keywords::Keyword,
    parser::Parser,
    tokenizer::{Token, Tokenizer},
};

#[derive(Debug)]
pub enum Command {
    Create {
        schema: Schema,
        primary_key: Option<String>,
        if_not_exists: bool,
    },
    Insert {
        table: String,
        columns: Vec<String>,
        rows: Vec<Vec<Value>>,
    },
    Query(Query),
    Update {
        table: String,
        assignments: Vec<(String, Value)>,
        filter: Option<Filter>,
    },
    Delete {
        table: String,
        filter: Option<Filter>,
    },
    Begin,
    Commit,
    Rollback,
}
fn unsupported<T>(what: &str) -> Result<T> {
    Err(Error::Unsupported(format!("SQL {what}")))
}
fn ident(id: &ast::Ident) -> String {
    if id.quote_style.is_some() {
        id.value.clone()
    } else {
        id.value.to_lowercase()
    }
}
fn name(object: &ast::ObjectName) -> Result<String> {
    match object.0.as_slice() {
        [ast::ObjectNamePart::Identifier(id)] => Ok(ident(id)),
        _ => unsupported("qualified/computed identifier"),
    }
}
fn column(expr: &ast::Expr) -> Result<String> {
    match expr {
        ast::Expr::Identifier(id) => Ok(ident(id)),
        ast::Expr::Nested(expr) => column(expr),
        _ => unsupported("column expression (expected a simple column name)"),
    }
}
fn table(t: &ast::TableWithJoins) -> Result<String> {
    if !t.joins.is_empty() {
        return unsupported("JOIN");
    }
    match &t.relation {
        ast::TableFactor::Table {
            name: object,
            alias: None,
            args: None,
            with_hints,
            version: None,
            with_ordinality: false,
            partitions,
            json_path: None,
            sample: None,
            index_directives,
            inheritance: None,
        } if with_hints.is_empty() && partitions.is_empty() && index_directives.is_empty() => {
            name(object)
        }
        _ => unsupported("table source or table alias"),
    }
}
fn query_options(q: &ast::Query) -> Result<()> {
    if q.with.is_some()
        || q.fetch.is_some()
        || !q.locks.is_empty()
        || q.for_clause.is_some()
        || q.settings.is_some()
        || q.format_clause.is_some()
        || !q.pipe_operators.is_empty()
    {
        return unsupported("query clause");
    }
    Ok(())
}

/// Exactly one statement, up to 64 KiB / 1024 significant tokens / 128 operators
/// and keywords / 24 delimiter levels. The parser itself also has a recursion limit.
/// Parameters are positional `?` only, with an exact argument count.
pub fn parse(sql: &str, parameters: &[Value]) -> Result<Command> {
    parse_ast(sql)?.bind(parameters)
}

#[derive(Debug)]
struct InsertTemplate {
    table: String,
    columns: Vec<String>,
    rows: Vec<Vec<Operand>>,
    parameter_width: Option<usize>,
}
impl InsertTemplate {
    fn bind(&self, parameters: &[Value]) -> Result<Command> {
        let rows = self
            .rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|operand| {
                        let value = match operand {
                            Operand::Literal(value) => value,
                            Operand::Parameter(index) => &parameters[*index],
                        };
                        if matches!(value,Value::Float(value) if !value.is_finite()) {
                            return unsupported("nonfinite parameter");
                        }
                        Ok(value.clone())
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Command::Insert {
            table: self.table.clone(),
            columns: self.columns.clone(),
            rows,
        })
    }
}
/// Schema-order multi-row INSERT fields borrowed for one execution only.
#[derive(Debug)]
pub struct BorrowedInsert<'a> {
    pub table: &'a str,
    pub rows: Vec<Vec<&'a Value>>,
}
/// A schema-order VALUES list of consecutive positional parameters. The
/// caller's flat buffer already has the row layout, so no row arrays are needed.
#[derive(Debug)]
pub struct ParameterInsert<'a> {
    pub table: &'a str,
    pub values: &'a [Value],
    pub row_width: usize,
}
/// Retained syntax and logical SELECT IR. Catalog binding and access-path
/// selection are repeated on every execution.
#[derive(Debug)]
pub struct PreparedSql {
    statement: Box<ast::Statement>,
    parameters: usize,
    query_template: Option<Query>,
    insert_template: Option<InsertTemplate>,
}
impl PreparedSql {
    pub fn parameter_insert<'a>(
        &'a self,
        parameters: &'a [Value],
    ) -> Result<Option<ParameterInsert<'a>>> {
        if parameters.len() != self.parameters {
            return Err(Error::Invalid("SQL parameter count mismatch".into()));
        }
        let Some(insert) = &self.insert_template else {
            return Ok(None);
        };
        let Some(row_width) = insert.parameter_width else {
            return Ok(None);
        };
        if parameters
            .iter()
            .any(|v| matches!(v, Value::Float(v) if !v.is_finite()))
        {
            return unsupported("nonfinite parameter");
        }
        Ok(Some(ParameterInsert {
            table: &insert.table,
            values: parameters,
            row_width,
        }))
    }
    /// Syntax-only SELECT template. Physical planning and catalog binding must
    /// still occur against the executing connection and transaction.
    pub fn query_template(&self, parameters: &[Value]) -> Result<Option<&Query>> {
        if parameters.len() != self.parameters {
            return Err(Error::Invalid("SQL parameter count mismatch".into()));
        }
        if self.query_template.is_some()
            && parameters
                .iter()
                .any(|value| matches!(value,Value::Float(value) if !value.is_finite()))
        {
            return unsupported("nonfinite parameter");
        }
        Ok(self.query_template.as_ref())
    }

    pub fn borrowed_insert<'a>(
        &'a self,
        parameters: &'a [Value],
    ) -> Result<Option<BorrowedInsert<'a>>> {
        if parameters.len() != self.parameters {
            return Err(Error::Invalid("SQL parameter count mismatch".into()));
        }
        let Some(insert) = &self.insert_template else {
            return Ok(None);
        };
        if !insert.columns.is_empty() || insert.rows.len() < 2 {
            return Ok(None);
        }
        let rows = insert
            .rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|operand| {
                        let value = match operand {
                            Operand::Literal(value) => value,
                            Operand::Parameter(index) => &parameters[*index],
                        };
                        if matches!(value,Value::Float(v) if !v.is_finite()) {
                            return unsupported("nonfinite parameter");
                        }
                        Ok(value)
                    })
                    .collect()
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(BorrowedInsert {
            table: &insert.table,
            rows,
        }))
    }
    pub fn parameter_count(&self) -> usize {
        self.parameters
    }
    pub fn bind(&self, parameters: &[Value]) -> Result<Command> {
        if parameters.len() != self.parameters {
            return Err(Error::Invalid("SQL parameter count mismatch".into()));
        }
        if let Some(insert) = &self.insert_template {
            return insert.bind(parameters);
        }
        let mut binder = Translator {
            parameters,
            next: 0,
            retain_query_parameters: false,
        };
        let command = binder.command(&self.statement)?;
        if binder.next != parameters.len() {
            return Err(Error::Invalid("unused SQL parameter".into()));
        }
        Ok(command)
    }
}
/// Parse and reject unsupported syntax once, without requiring tables to exist yet.
pub fn prepare(sql: &str) -> Result<PreparedSql> {
    let mut prepared = parse_ast(sql)?;
    let validated = prepared.bind(&vec![Value::Null; prepared.parameters])?;
    if let (ast::Statement::Insert(insert), Command::Insert { table, columns, .. }) =
        (prepared.statement.as_ref(), validated)
    {
        let source = insert.source.as_ref().expect("validated insert source");
        let ast::SetExpr::Values(values) = source.body.as_ref() else {
            unreachable!("validated VALUES")
        };
        let mut translator = Translator {
            parameters: &[],
            next: 0,
            retain_query_parameters: true,
        };
        let rows: Vec<Vec<Operand>> = values
            .rows
            .iter()
            .map(|row| row.iter().map(|value| translator.operand(value)).collect())
            .collect::<Result<Vec<_>>>()?;
        if translator.next != prepared.parameters {
            return Err(Error::Invalid("unused SQL parameter".into()));
        }
        let parameter_width =
            rows.first().map(Vec::len).filter(|width| {
                *width > 0
                    && columns.is_empty()
                    && rows.len() >= 2
                    && rows.iter().all(|row| row.len() == *width)
                    && rows.iter().flatten().enumerate().all(
                        |(i, operand)| matches!(operand, Operand::Parameter(index) if *index == i),
                    )
            });
        prepared.insert_template = Some(InsertTemplate {
            table,
            columns,
            rows,
            parameter_width,
        });
    }
    if let ast::Statement::Query(query) = prepared.statement.as_ref() {
        let mut translator = Translator {
            parameters: &[],
            next: 0,
            retain_query_parameters: true,
        };
        let template = translator.query(query)?;
        if translator.next != prepared.parameters {
            return Err(Error::Invalid("unused SQL parameter".into()));
        }
        prepared.query_template = Some(template);
    }
    Ok(prepared)
}
fn parse_ast(sql: &str) -> Result<PreparedSql> {
    if sql.len() > 65_536 {
        return Err(Error::Invalid("SQL input limit".into()));
    }
    let dialect = GenericDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize()
        .map_err(|e| Error::Invalid(format!("SQL tokenization: {e}")))?;
    let mut count = 0;
    let mut complexity = 0;
    let mut depth = 0usize;
    let mut parameters = 0;
    for token in &tokens {
        if matches!(token, Token::Whitespace(_)) {
            continue;
        }
        count += 1;
        if let Token::Placeholder(v) = token {
            if v != "?" {
                return unsupported("placeholder (only ? supported)");
            }
            parameters += 1;
            if parameters > 256 {
                return Err(Error::Invalid("SQL parameter limit".into()));
            }
        }
        match token {
            Token::LParen | Token::LBracket | Token::LBrace => {
                depth += 1;
                if depth > 24 {
                    return Err(Error::Invalid("SQL nesting limit".into()));
                }
            }
            Token::RParen | Token::RBracket | Token::RBrace => depth = depth.saturating_sub(1),
            Token::Comma
            | Token::Number(..)
            | Token::SingleQuotedString(_)
            | Token::HexStringLiteral(_)
            | Token::Placeholder(_) => {}
            Token::Word(w) if w.keyword == Keyword::NoKeyword => {}
            _ => complexity += 1,
        }
        if count > 1024 || complexity > 128 {
            return Err(Error::Invalid("SQL token/complexity limit".into()));
        }
    }
    let mut statements = Parser::new(&dialect)
        .with_recursion_limit(32)
        .with_tokens(tokens)
        .parse_statements()
        .map_err(|e| Error::Invalid(format!("SQL parse: {e}")))?;
    if statements.len() != 1 {
        return Err(Error::Invalid(
            "execute requires exactly one SQL statement".into(),
        ));
    }
    Ok(PreparedSql {
        statement: Box::new(statements.pop().expect("one statement")),
        parameters,
        query_template: None,
        insert_template: None,
    })
}

struct Translator<'a> {
    parameters: &'a [Value],
    next: usize,
    retain_query_parameters: bool,
}
impl Translator<'_> {
    fn value(&mut self, e: &ast::Expr) -> Result<Value> {
        match e {
            ast::Expr::Nested(e) => self.value(e),
            ast::Expr::Value(v) => match &v.value {
                ast::Value::Null => Ok(Value::Null),
                ast::Value::Boolean(v) => Ok(Value::Boolean(*v)),
                ast::Value::SingleQuotedString(v) => Ok(Value::Text(v.clone())),
                ast::Value::Number(v, false) => number(v),
                ast::Value::HexStringLiteral(v) => {
                    if v.len() % 2 != 0 || !v.is_ascii() {
                        return Err(Error::Invalid("invalid hex blob".into()));
                    }
                    let bytes = (0..v.len())
                        .step_by(2)
                        .map(|i| {
                            u8::from_str_radix(&v[i..i + 2], 16)
                                .map_err(|_| Error::Invalid("invalid hex blob".into()))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    Ok(Value::Blob(bytes))
                }
                ast::Value::Placeholder(v) if v == "?" => {
                    let v = self
                        .parameters
                        .get(self.next)
                        .ok_or_else(|| Error::Invalid("missing SQL parameter".into()))?
                        .clone();
                    self.next += 1;
                    if matches!(v, Value::Float(v) if !v.is_finite()) {
                        return unsupported("nonfinite parameter");
                    }
                    Ok(v)
                }
                _ => unsupported("literal or placeholder"),
            },
            ast::Expr::UnaryOp {
                op: ast::UnaryOperator::Minus,
                expr,
            } => {
                // Parse the sign together with the token so i64::MIN remains representable.
                if let ast::Expr::Value(v) = expr.as_ref()
                    && let ast::Value::Number(v, false) = &v.value
                {
                    return number(&format!("-{v}"));
                }
                unsupported("unary minus except numeric literals")
            }
            ast::Expr::UnaryOp {
                op: ast::UnaryOperator::Plus,
                expr,
            } => {
                if matches!(expr.as_ref(), ast::Expr::Value(v) if matches!(v.value, ast::Value::Number(_, false)))
                {
                    self.value(expr)
                } else {
                    unsupported("unary plus except numeric literals")
                }
            }
            _ => unsupported("value expression (only literals and ? supported)"),
        }
    }
    fn operand(&mut self, e: &ast::Expr) -> Result<Operand> {
        if self.retain_query_parameters {
            match e {
                ast::Expr::Nested(e) => return self.operand(e),
                ast::Expr::Value(v) if matches!(&v.value,ast::Value::Placeholder(p) if p=="?") => {
                    let index = self.next;
                    self.next += 1;
                    return Ok(Operand::Parameter(index));
                }
                _ => {}
            }
        }
        self.value(e).map(Operand::Literal)
    }
    fn filter(&mut self, e: &ast::Expr) -> Result<Filter> {
        use ast::{BinaryOperator as B, Expr as E, UnaryOperator as U};
        Ok(match e {
            E::Nested(e) => self.filter(e)?,
            E::UnaryOp { op: U::Not, expr } => Filter::Not(Box::new(self.filter(expr)?)),
            E::IsNull(e) => Filter::IsNull {
                column: column(e)?,
                negated: false,
            },
            E::IsNotNull(e) => Filter::IsNull {
                column: column(e)?,
                negated: true,
            },
            E::BinaryOp {
                left,
                op: B::And,
                right,
            } => Filter::And(Box::new(self.filter(left)?), Box::new(self.filter(right)?)),
            E::BinaryOp {
                left,
                op: B::Or,
                right,
            } => Filter::Or(Box::new(self.filter(left)?), Box::new(self.filter(right)?)),
            E::BinaryOp { left, op, right } => {
                let mut op = match op {
                    B::Eq => Compare::Eq,
                    B::NotEq => Compare::NotEq,
                    B::Lt => Compare::Lt,
                    B::LtEq => Compare::LtEq,
                    B::Gt => Compare::Gt,
                    B::GtEq => Compare::GtEq,
                    _ => return unsupported("comparison operator"),
                };
                let (name, value) = if let Ok(name) = column(left) {
                    (name, self.operand(right)?)
                } else {
                    op = match op {
                        Compare::Lt => Compare::Gt,
                        Compare::LtEq => Compare::GtEq,
                        Compare::Gt => Compare::Lt,
                        Compare::GtEq => Compare::LtEq,
                        op => op,
                    };
                    (column(right)?, self.operand(left)?)
                };
                Filter::Compare {
                    column: name,
                    op,
                    value,
                }
            }
            _ => return unsupported("WHERE expression"),
        })
    }
    fn command(&mut self, statement: &ast::Statement) -> Result<Command> {
        match statement {
            ast::Statement::CreateTable(c) => create(c),
            ast::Statement::Query(q) => Ok(Command::Query(self.query(q)?)),
            ast::Statement::Insert(i) => {
                if !i.optimizer_hints.is_empty()
                    || i.or.is_some()
                    || i.ignore
                    || i.table_alias.is_some()
                    || i.by_name
                    || i.overwrite
                    || !i.assignments.is_empty()
                    || i.partitioned.is_some()
                    || !i.after_columns.is_empty()
                    || i.overriding.is_some()
                    || i.has_table_keyword
                    || i.on.is_some()
                    || i.returning.is_some()
                    || i.output.is_some()
                    || i.replace_into
                    || i.priority.is_some()
                    || i.insert_alias.is_some()
                    || i.settings.is_some()
                    || i.format_clause.is_some()
                    || i.multi_table_insert_type.is_some()
                    || !i.multi_table_into_clauses.is_empty()
                    || !i.multi_table_when_clauses.is_empty()
                    || i.multi_table_else_clause.is_some()
                {
                    return unsupported("INSERT clause");
                }
                let ast::TableObject::TableName(t) = &i.table else {
                    return unsupported("INSERT table");
                };
                let q = i
                    .source
                    .as_ref()
                    .ok_or_else(|| Error::Unsupported("SQL INSERT DEFAULT VALUES".into()))?;
                query_options(q)?;
                if q.order_by.is_some() || q.limit_clause.is_some() {
                    return unsupported("INSERT query clause");
                }
                let ast::SetExpr::Values(v) = q.body.as_ref() else {
                    return unsupported("INSERT SELECT");
                };
                let rows = v
                    .rows
                    .iter()
                    .map(|row| row.iter().map(|v| self.value(v)).collect())
                    .collect::<Result<Vec<_>>>()?;
                Ok(Command::Insert {
                    table: name(t)?,
                    columns: i.columns.iter().map(name).collect::<Result<_>>()?,
                    rows,
                })
            }
            ast::Statement::Update(u) => {
                if !u.optimizer_hints.is_empty()
                    || u.on_cluster.is_some()
                    || u.from.is_some()
                    || u.returning.is_some()
                    || u.output.is_some()
                    || u.or.is_some()
                    || !u.order_by.is_empty()
                    || u.limit.is_some()
                    || u.settings.is_some()
                {
                    return unsupported("UPDATE clause");
                }
                let assignments = u
                    .assignments
                    .iter()
                    .map(|a| {
                        let ast::AssignmentTarget::ColumnName(n) = &a.target else {
                            return unsupported("tuple assignment");
                        };
                        Ok((name(n)?, self.value(&a.value)?))
                    })
                    .collect::<Result<_>>()?;
                Ok(Command::Update {
                    table: table(&u.table)?,
                    assignments,
                    filter: u.selection.as_ref().map(|e| self.filter(e)).transpose()?,
                })
            }
            ast::Statement::Delete(d) => {
                if !d.optimizer_hints.is_empty()
                    || !d.tables.is_empty()
                    || d.on_cluster.is_some()
                    || d.using.is_some()
                    || d.returning.is_some()
                    || d.output.is_some()
                    || !d.order_by.is_empty()
                    || d.limit.is_some()
                    || d.settings.is_some()
                {
                    return unsupported("DELETE clause");
                }
                let ast::FromTable::WithFromKeyword(tables) = &d.from else {
                    return unsupported("DELETE without FROM");
                };
                if tables.len() != 1 {
                    return unsupported("DELETE sources");
                }
                Ok(Command::Delete {
                    table: table(&tables[0])?,
                    filter: d.selection.as_ref().map(|e| self.filter(e)).transpose()?,
                })
            }
            ast::Statement::StartTransaction {
                modes,
                modifier: None,
                statements,
                exception: None,
                has_end_keyword: false,
                ..
            } if modes.is_empty() && statements.is_empty() => Ok(Command::Begin),
            ast::Statement::Commit {
                chain: false,
                end: false,
                modifier: None,
            } => Ok(Command::Commit),
            ast::Statement::Rollback {
                chain: false,
                savepoint: None,
            } => Ok(Command::Rollback),
            _ => unsupported("statement"),
        }
    }
    fn query(&mut self, q: &ast::Query) -> Result<Query> {
        query_options(q)?;
        let ast::SetExpr::Select(s) = q.body.as_ref() else {
            return unsupported("set/subquery expression");
        };
        if !s.optimizer_hints.is_empty()
            || s.distinct.is_some()
            || s.select_modifiers.is_some()
            || s.top.is_some()
            || s.exclude.is_some()
            || s.into.is_some()
            || s.from.len() != 1
            || !s.lateral_views.is_empty()
            || s.prewhere.is_some()
            || !s.connect_by.is_empty()
            || !s.cluster_by.is_empty()
            || !s.distribute_by.is_empty()
            || !s.sort_by.is_empty()
            || s.having.is_some()
            || !s.named_window.is_empty()
            || s.qualify.is_some()
            || s.value_table_mode.is_some()
            || s.flavor != ast::SelectFlavor::Standard
        {
            return unsupported("SELECT clause");
        }
        let mut query = Query::new(table(&s.from[0])?);
        query.select = s
            .projection
            .iter()
            .map(|item| match item {
                ast::SelectItem::Wildcard(options)
                    if *options == ast::WildcardAdditionalOptions::default() =>
                {
                    Ok(SelectItem::All)
                }
                ast::SelectItem::UnnamedExpr(expr) => projection(expr, None),
                ast::SelectItem::ExprWithAlias { expr, alias } => {
                    projection(expr, Some(ident(alias)))
                }
                _ => unsupported("SELECT projection"),
            })
            .collect::<Result<_>>()?;
        query.filter = s.selection.as_ref().map(|e| self.filter(e)).transpose()?;
        let ast::GroupByExpr::Expressions(keys, modifiers) = &s.group_by else {
            return unsupported("GROUP BY ALL");
        };
        if !modifiers.is_empty() {
            return unsupported("GROUP BY modifier");
        }
        query.group_by = keys.iter().map(column).collect::<Result<_>>()?;
        if let Some(order) = &q.order_by {
            if order.interpolate.is_some() {
                return unsupported("ORDER BY INTERPOLATE");
            }
            let ast::OrderByKind::Expressions(items) = &order.kind else {
                return unsupported("ORDER BY ALL");
            };
            for item in items {
                if item.with_fill.is_some()
                    || matches!(item.options.sort, Some(ast::OrderBySort::Using(_)))
                {
                    return unsupported("ORDER BY option");
                }
                let descending = matches!(item.options.sort, Some(ast::OrderBySort::Desc));
                let output = if let ast::Expr::Value(v) = &item.expr
                    && let ast::Value::Number(n, false) = &v.value
                {
                    OutputRef::Index(
                        n.parse::<usize>()
                            .ok()
                            .and_then(|n| n.checked_sub(1))
                            .ok_or_else(|| Error::Invalid("ORDER BY position".into()))?,
                    )
                } else {
                    OutputRef::Name(column(&item.expr)?)
                };
                query.order_by.push(OrderItem {
                    output,
                    descending,
                    nulls_first: item.options.nulls_first.unwrap_or(!descending),
                });
            }
        }
        if let Some(limit) = &q.limit_clause {
            match limit {
                ast::LimitClause::LimitOffset {
                    limit,
                    offset,
                    limit_by,
                } if limit_by.is_empty() => {
                    query.limit = limit.as_ref().map(unsigned).transpose()?;
                    query.offset = offset
                        .as_ref()
                        .map(|o| unsigned(&o.value))
                        .transpose()?
                        .unwrap_or(0);
                }
                _ => return unsupported("LIMIT clause"),
            }
        }
        Ok(query)
    }
}
fn number(n: &str) -> Result<Value> {
    if n.contains(['.', 'e', 'E']) {
        let n = n
            .parse::<f64>()
            .map_err(|_| Error::Invalid("float literal".into()))?;
        if !n.is_finite() {
            return Err(Error::Invalid("nonfinite float literal".into()));
        }
        Ok(Value::Float(n))
    } else {
        n.parse::<i64>()
            .map(Value::Integer)
            .map_err(|_| Error::Invalid("integer literal out of i64 range".into()))
    }
}
fn unsigned(e: &ast::Expr) -> Result<usize> {
    if let ast::Expr::Value(v) = e
        && let ast::Value::Number(v, false) = &v.value
    {
        return v
            .parse()
            .map_err(|_| Error::Invalid("expected nonnegative pagination integer".into()));
    }
    unsupported("pagination expression")
}
fn projection(e: &ast::Expr, alias: Option<String>) -> Result<SelectItem> {
    if let Ok(name) = column(e) {
        return Ok(SelectItem::Column { name, alias });
    }
    let ast::Expr::Function(f) = e else {
        return unsupported("SELECT expression");
    };
    if f.uses_odbc_syntax
        || !matches!(f.parameters, ast::FunctionArguments::None)
        || !f.within_group.is_empty()
        || f.filter.is_some()
        || f.null_treatment.is_some()
        || f.over.is_some()
    {
        return unsupported("aggregate modifier");
    }
    let ast::FunctionArguments::List(args) = &f.args else {
        return unsupported("aggregate arguments");
    };
    if args.args.len() != 1 || !args.clauses.is_empty() {
        return unsupported("aggregate arguments");
    }
    let distinct = args.duplicate_treatment == Some(ast::DuplicateTreatment::Distinct);
    let ast::FunctionArg::Unnamed(arg) = &args.args[0] else {
        return unsupported("named aggregate argument");
    };
    let expression = match (name(&f.name)?.as_str(), arg, distinct) {
        ("count", ast::FunctionArgExpr::Wildcard, false) => AggregateExpr::CountStar,
        ("count", ast::FunctionArgExpr::Expr(e), false) => AggregateExpr::Count(column(e)?),
        ("count", ast::FunctionArgExpr::Expr(e), true) => AggregateExpr::CountDistinct(column(e)?),
        ("sum", ast::FunctionArgExpr::Expr(e), false) => AggregateExpr::SumInteger(column(e)?),
        _ => return unsupported("aggregate (COUNT, COUNT DISTINCT, integer SUM only)"),
    };
    Ok(SelectItem::Aggregate { expression, alias })
}
fn primary_key(pk: &ast::PrimaryKeyConstraint) -> Result<()> {
    if pk.index_name.is_some()
        || pk.index_type.is_some()
        || !pk.include.is_empty()
        || !pk.index_options.is_empty()
        || pk.characteristics.is_some()
    {
        return unsupported("primary key options");
    }
    Ok(())
}
fn create(c: &ast::CreateTable) -> Result<Command> {
    let allowed = CreateTableBuilder::new(c.name.clone())
        .columns(c.columns.clone())
        .constraints(c.constraints.clone())
        .if_not_exists(c.if_not_exists)
        .build();
    if *c != allowed {
        return unsupported("CREATE TABLE options");
    }
    let mut columns = Vec::new();
    let mut pk = None;
    for c in &c.columns {
        let data_type = match c.data_type {
            ast::DataType::Int(None)
            | ast::DataType::Integer(None)
            | ast::DataType::BigInt(None) => DataType::Integer,
            ast::DataType::Bool | ast::DataType::Boolean => DataType::Boolean,
            ast::DataType::Real
            | ast::DataType::DoublePrecision
            | ast::DataType::Double(ast::ExactNumberInfo::None)
            | ast::DataType::Float(ast::ExactNumberInfo::None) => DataType::Float,
            ast::DataType::Text | ast::DataType::Varchar(None) => DataType::Text,
            ast::DataType::Blob(None) => DataType::Blob,
            _ => return unsupported("column type or size/precision constraint"),
        };
        let mut nullable = true;
        let mut explicit_null = None;
        for option in &c.options {
            match &option.option {
                ast::ColumnOption::Null | ast::ColumnOption::NotNull => {
                    let is_null = matches!(option.option, ast::ColumnOption::Null);
                    if explicit_null.replace(is_null).is_some() {
                        return Err(Error::Invalid("duplicate NULL constraint".into()));
                    }
                    nullable = is_null;
                }
                ast::ColumnOption::PrimaryKey(key) => {
                    primary_key(key)?;
                    if !key.columns.is_empty() || pk.replace(ident(&c.name)).is_some() {
                        return unsupported("multiple primary keys");
                    }
                }
                _ => return unsupported("column constraint"),
            }
        }
        columns.push(Column {
            name: ident(&c.name),
            data_type,
            nullable,
        });
    }
    for constraint in &c.constraints {
        let ast::TableConstraint::PrimaryKey(key) = constraint else {
            return unsupported("table constraint");
        };
        primary_key(key)?;
        if key.columns.len() != 1 || pk.is_some() {
            return unsupported("composite/multiple primary key");
        }
        let key = &key.columns[0];
        if key.operator_class.is_some()
            || key.column.options != ast::OrderByOptions::default()
            || key.column.with_fill.is_some()
        {
            return unsupported("primary key ordering");
        }
        pk = Some(column(&key.column.expr)?);
    }
    if let Some(name) = &pk {
        let c = columns
            .iter_mut()
            .find(|c| &c.name == name)
            .ok_or_else(|| Error::Invalid("unknown primary key column".into()))?;
        if c.data_type != DataType::Integer {
            return unsupported("noninteger primary key");
        }
        c.nullable = false;
    }
    let schema = Schema {
        name: name(&c.name)?,
        columns,
    };
    schema.validate()?;
    Ok(Command::Create {
        schema,
        primary_key: pk,
        if_not_exists: c.if_not_exists,
    })
}

#[cfg(test)]
mod query_template_tests {
    use super::*;
    #[test]
    fn logical_templates_retain_parameters_while_public_binding_still_materializes_literals() {
        let prepared = prepare("SELECT id FROM events WHERE ((?)) = id").unwrap();
        let first = prepared
            .query_template(&[Value::Integer(1)])
            .unwrap()
            .unwrap();
        let second = prepared
            .query_template(&[Value::Integer(2)])
            .unwrap()
            .unwrap();
        assert!(std::ptr::eq(first, second));
        assert!(matches!(
            &first.filter,
            Some(Filter::Compare {
                value: Operand::Parameter(0),
                ..
            })
        ));
        let Command::Query(bound) = prepared.bind(&[Value::Integer(2)]).unwrap() else {
            unreachable!()
        };
        assert!(matches!(
            bound.filter,
            Some(Filter::Compare {
                value: Operand::Literal(Value::Integer(2)),
                ..
            })
        ));
        assert!(prepared.query_template(&[]).is_err());
        assert!(matches!(
            prepared.query_template(&[Value::Float(f64::NAN)]),
            Err(Error::Unsupported(_))
        ));
        assert!(matches!(
            prepared.bind(&[Value::Float(f64::NAN)]),
            Err(Error::Unsupported(_))
        ));
        assert!(
            prepare("UPDATE events SET id=?")
                .unwrap()
                .query_template(&[Value::Integer(1)])
                .unwrap()
                .is_none()
        );
    }
}

#[cfg(test)]
mod insert_template_tests {
    use super::*;
    #[test]
    fn insert_templates_match_ast_binding_for_literals_nested_parameters_and_owned_values() {
        let sql = "INSERT INTO t(a,b,c) VALUES (?,NULL,'文本'),(-9223372036854775808,?,?),((?),TRUE,1.25)";
        let prepared = prepare(sql).unwrap();
        assert!(prepared.insert_template.is_some());
        for params in [
            vec![
                Value::Integer(7),
                Value::Text("other".into()),
                Value::Blob(vec![0, 255]),
                Value::Float(0.0),
            ],
            vec![
                Value::Null,
                Value::Integer(9),
                Value::Text("last".into()),
                Value::Integer(15),
            ],
        ] {
            let Command::Insert {
                table: a,
                columns: b,
                rows: c,
            } = parse(sql, &params).unwrap()
            else {
                unreachable!()
            };
            let Command::Insert {
                table: d,
                columns: e,
                rows: f,
            } = prepared.bind(&params).unwrap()
            else {
                unreachable!()
            };
            assert_eq!((a, b, c), (d, e, f));
        }
        assert!(prepared.bind(&[]).is_err());
        assert!(matches!(
            prepared.bind(&vec![Value::Float(f64::NAN); 4]),
            Err(Error::Unsupported(_))
        ));
        assert!(prepare("INSERT INTO t VALUES(?) RETURNING a").is_err());
    }
}

#[cfg(test)]
mod borrowed_insert_tests {
    use super::*;
    #[test]
    fn borrowed_templates_match_owned_bind_and_preserve_parameter_lifetimes() {
        let sql = "INSERT INTO x VALUES(?, '网站', ?),(?, 'abc', ?)";
        let prepared = prepare(sql).unwrap();
        let values = vec![
            Value::Integer(1),
            Value::Blob(vec![0, 255]),
            Value::Integer(2),
            Value::Null,
        ];
        let Command::Insert { rows, .. } = prepared.bind(&values).unwrap() else {
            panic!("insert")
        };
        let borrowed = prepared.borrowed_insert(&values).unwrap().unwrap();
        assert!(std::ptr::eq(borrowed.rows[0][0], &values[0]));
        assert_eq!(
            borrowed
                .rows
                .iter()
                .map(|r| r.iter().map(|v| (*v).clone()).collect::<Vec<_>>())
                .collect::<Vec<_>>(),
            rows
        );
        assert!(prepared.borrowed_insert(&values[..3]).is_err());
        let mut invalid = values.clone();
        invalid[0] = Value::Float(f64::NAN);
        assert!(prepared.borrowed_insert(&invalid).is_err());
        assert!(
            prepare("INSERT INTO x(a) VALUES(?),(?)")
                .unwrap()
                .borrowed_insert(&[Value::Null, Value::Null])
                .unwrap()
                .is_none()
        );
        assert!(
            prepare("INSERT INTO x VALUES(?)")
                .unwrap()
                .borrowed_insert(&[Value::Null])
                .unwrap()
                .is_none()
        );
    }
}

#[cfg(test)]
mod parameter_insert_tests {
    use super::*;
    #[test]
    fn flat_parameters_borrow_original_buffer_and_preserve_fallbacks() {
        let prepared = prepare("INSERT INTO x VALUES(?,?),(?,?)").unwrap();
        let values = [
            Value::Integer(1),
            Value::Text("中文\0😀".into()),
            Value::Integer(2),
            Value::Null,
        ];
        let insert = prepared.parameter_insert(&values).unwrap().unwrap();
        assert_eq!(insert.row_width, 2);
        assert!(std::ptr::eq(insert.values.as_ptr(), values.as_ptr()));
        let Command::Insert { rows, .. } = prepared.bind(&values).unwrap() else {
            panic!("insert")
        };
        assert_eq!(
            insert
                .values
                .chunks(2)
                .map(<[Value]>::to_vec)
                .collect::<Vec<_>>(),
            rows
        );
        assert!(prepared.parameter_insert(&values[..3]).is_err());
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(
                prepared
                    .parameter_insert(&[Value::Float(value), Value::Null, Value::Null, Value::Null])
                    .is_err()
            );
        }
        for sql in [
            "INSERT INTO x(a,b) VALUES(?,?),(?,?)",
            "INSERT INTO x VALUES(?,1),(?,2)",
            "INSERT INTO x VALUES(?,?)",
        ] {
            let fallback = prepare(sql).unwrap();
            let args = vec![Value::Null; fallback.parameter_count()];
            assert!(fallback.parameter_insert(&args).unwrap().is_none());
            assert!(fallback.bind(&args).is_ok());
        }
    }
}
