//! EXPLAIN, EXPLAIN ANALYZE, DESCRIBE, SHOW TABLES and SHOW VIEWS support.
use super::*;
use crate::{AccessPath, OutputColumn};
use opendb_sql::ast;
use std::time::Instant;

struct PlanLine {
    id: i64,
    operator: String,
    details: String,
}

struct PlanBuilder {
    next_id: i64,
    lines: Vec<PlanLine>,
}

impl PlanBuilder {
    fn new() -> Self {
        Self {
            next_id: 1,
            lines: Vec::new(),
        }
    }

    fn push(&mut self, operator: impl Into<String>, details: impl Into<String>) {
        let id = self.next_id;
        self.next_id += 1;
        self.lines.push(PlanLine {
            id,
            operator: operator.into(),
            details: details.into(),
        });
    }
}

fn access_path_description(path: &AccessPath) -> String {
    match path {
        AccessPath::PrimaryKeyLookup(k) => format!("PrimaryKeyLookup(key={k})"),
        AccessPath::PrimaryKeyRange { .. } => "PrimaryKeyRangeScan".into(),
        AccessPath::HeapScan => "HeapScan".into(),
        AccessPath::SecondaryIndex(name) => format!("SecondaryIndex({name})"),
        AccessPath::ColumnSnapshot { revision, .. } => format!("ColumnSnapshot(rev={revision})"),
        AccessPath::Analytics { revision, .. } => format!("AnalyticsTier(rev={revision})"),
        AccessPath::Empty => "Empty".into(),
        AccessPath::Relational => "RelationalPlan".into(),
    }
}

fn format_data_type(ty: DataType) -> &'static str {
    match ty {
        DataType::Integer => "INTEGER",
        DataType::Float => "DOUBLE",
        DataType::Text => "TEXT",
        DataType::Boolean => "BOOLEAN",
        DataType::Blob => "BLOB",
    }
}

impl Engine<'_> {
    pub(super) fn show_tables(&mut self, views_only: bool) -> Result<StatementResult> {
        let mut rows = Vec::new();
        if !views_only {
            let names: Vec<String> = self
                .db
                .tables()
                .filter(|t| !t.schema.name.starts_with("__opendb_"))
                .map(|t| t.schema.name.clone())
                .collect();
            for n in names {
                rows.push(vec![Value::Text(n), Value::Text("table".into())]);
            }
        }
        for (name, _, _) in self.list_views()? {
            rows.push(vec![Value::Text(name), Value::Text("view".into())]);
        }
        rows.sort_by(|a, b| match (&a[0], &b[0]) {
            (Value::Text(x), Value::Text(y)) => x.cmp(y),
            _ => std::cmp::Ordering::Equal,
        });
        Ok(StatementResult {
            columns: vec![
                OutputColumn {
                    name: "name".into(),
                    data_type: DataType::Text,
                    nullable: false,
                },
                OutputColumn {
                    name: "type".into(),
                    data_type: DataType::Text,
                    nullable: false,
                },
            ],
            rows,
            affected_rows: 0,
            access_path: Some(AccessPath::Relational),
        })
    }

    pub(super) fn describe_table(&mut self, target: &ast::ObjectName) -> Result<StatementResult> {
        let name = object(target)?;
        if name.starts_with("__opendb_") {
            return Err(Error::Invalid("reserved SQL schema name".into()));
        }
        let columns = vec![
            OutputColumn {
                name: "column_name".into(),
                data_type: DataType::Text,
                nullable: false,
            },
            OutputColumn {
                name: "column_type".into(),
                data_type: DataType::Text,
                nullable: false,
            },
            OutputColumn {
                name: "null".into(),
                data_type: DataType::Text,
                nullable: false,
            },
            OutputColumn {
                name: "key".into(),
                data_type: DataType::Text,
                nullable: true,
            },
            OutputColumn {
                name: "default".into(),
                data_type: DataType::Text,
                nullable: true,
            },
        ];
        if let Some((_, explicit_cols, view_sql)) = self.find_view(&name)? {
            let (s, _) = opendb_sql::relational_syntax(&view_sql)?;
            let ast::Statement::Query(q) = *s else {
                return Err(Error::Corrupt("view SQL must be a query".into()));
            };
            self.describing = true;
            let rel = self.query(&q);
            self.describing = false;
            let rel = rel?;
            let mut rows = Vec::with_capacity(rel.fields.len());
            for (i, f) in rel.fields.iter().enumerate() {
                let col_name = explicit_cols
                    .get(i)
                    .cloned()
                    .unwrap_or_else(|| f.name.clone());
                rows.push(vec![
                    Value::Text(col_name),
                    Value::Text(format_data_type(f.data_type).into()),
                    Value::Text(if f.nullable { "YES" } else { "NO" }.into()),
                    Value::Null,
                    Value::Null,
                ]);
            }
            return Ok(StatementResult {
                columns,
                rows,
                affected_rows: 0,
                access_path: Some(AccessPath::Relational),
            });
        }
        let r = self.rules(&name)?;
        let mut rows = Vec::with_capacity(r.schema.columns.len());
        for (i, c) in r.schema.columns.iter().enumerate() {
            let key = if r.primary.contains(&i) {
                Value::Text("PRI".into())
            } else if r
                .unique
                .iter()
                .any(|u| u.columns == [i] && u.predicate.is_none())
            {
                Value::Text("UNI".into())
            } else {
                Value::Null
            };
            let dflt = r.defaults[i]
                .as_ref()
                .map_or(Value::Null, |e| Value::Text(e.to_string()));
            rows.push(vec![
                Value::Text(c.name.clone()),
                Value::Text(format_data_type(c.data_type).into()),
                Value::Text(if c.nullable { "YES" } else { "NO" }.into()),
                key,
                dflt,
            ]);
        }
        Ok(StatementResult {
            columns,
            rows,
            affected_rows: 0,
            access_path: Some(AccessPath::Relational),
        })
    }

    pub(super) fn explain_statement(
        &mut self,
        analyze: bool,
        inner: &ast::Statement,
    ) -> Result<StatementResult> {
        let mut builder = PlanBuilder::new();
        self.plan_statement(&mut builder, inner);

        let mut rows: Vec<Vec<Value>> = builder
            .lines
            .into_iter()
            .map(|l| {
                vec![
                    Value::Integer(l.id),
                    Value::Text(l.operator),
                    Value::Text(l.details),
                ]
            })
            .collect();

        if analyze {
            let inner_sql = inner.to_string();
            let started = Instant::now();
            let result =
                self.db
                    .execute_with_options(&inner_sql, self.parameters, self.budget.options)?;
            let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
            let ap = result
                .access_path
                .as_ref()
                .map_or_else(|| "Mutation".into(), access_path_description);
            rows.push(vec![
                Value::Integer(builder.next_id),
                Value::Text("AnalyzeStats".into()),
                Value::Text(format!(
                    "rows={}, affected_rows={}, elapsed_ms={elapsed_ms:.3}, access_path={ap}",
                    result.rows.len(),
                    result.affected_rows
                )),
            ]);
        }

        Ok(StatementResult {
            columns: vec![
                OutputColumn {
                    name: "id".into(),
                    data_type: DataType::Integer,
                    nullable: false,
                },
                OutputColumn {
                    name: "operator".into(),
                    data_type: DataType::Text,
                    nullable: false,
                },
                OutputColumn {
                    name: "details".into(),
                    data_type: DataType::Text,
                    nullable: false,
                },
            ],
            rows,
            affected_rows: 0,
            access_path: Some(AccessPath::Relational),
        })
    }

    fn plan_statement(&mut self, builder: &mut PlanBuilder, s: &ast::Statement) {
        let sql = s.to_string();
        if let Ok(opendb_sql::Command::Query(query)) = opendb_sql::parse(&sql, self.parameters)
            && !self.db.normalization_fallback(&query, self.parameters)
            && let Ok(bound) = self.db.plan_query(&query, self.parameters)
        {
            let mut extras = Vec::new();
            if query.filter.is_some() {
                extras.push("filter".to_string());
            }
            if !query.group_by.is_empty() {
                extras.push(format!("group_by={}", query.group_by.len()));
            }
            if !query.order_by.is_empty() {
                extras.push(format!("order_by={}", query.order_by.len()));
            }
            if let Some(lim) = query.limit {
                extras.push(format!("limit={lim}"));
            }
            if query.offset > 0 {
                extras.push(format!("offset={}", query.offset));
            }
            builder.push(
                "NativeFastPath",
                format!(
                    "table={}, path={}, {}",
                    query.table,
                    access_path_description(&bound.access_path),
                    if extras.is_empty() {
                        "full".to_string()
                    } else {
                        extras.join(", ")
                    }
                ),
            );
            return;
        }
        match s {
            ast::Statement::Query(q) => self.plan_query_ast(builder, q),
            ast::Statement::Insert(i) => builder.push("Insert", format!("target={}", i.table)),
            ast::Statement::Update(u) => builder.push("Update", format!("target={}", u.table)),
            ast::Statement::Delete(d) => builder.push("Delete", format!("from={}", d.from)),
            ast::Statement::Copy {
                source, to, target, ..
            } => builder.push(
                if *to { "CopyTo" } else { "CopyFrom" },
                format!("{source:?} -> {target}"),
            ),
            other => builder.push("Statement", format!("{other}")),
        }
    }

    fn plan_query_ast(&mut self, builder: &mut PlanBuilder, q: &ast::Query) {
        if let Some(with) = &q.with {
            let kind = if with.recursive {
                "RecursiveCTE"
            } else {
                "CTE"
            };
            let names: Vec<String> = with
                .cte_tables
                .iter()
                .map(|c| c.alias.name.value.clone())
                .collect();
            builder.push(kind, format!("names=[{}]", names.join(", ")));
        }
        match q.body.as_ref() {
            ast::SetExpr::Select(s) => {
                for from in &s.from {
                    self.plan_table_factor(builder, &from.relation);
                    for j in &from.joins {
                        self.plan_table_factor(builder, &j.relation);
                        let label = match &j.join_operator {
                            ast::JoinOperator::Left(_) | ast::JoinOperator::LeftOuter(_) => {
                                "LeftJoin"
                            }
                            ast::JoinOperator::Right(_) | ast::JoinOperator::RightOuter(_) => {
                                "RightJoin"
                            }
                            ast::JoinOperator::FullOuter(_) => "FullJoin",
                            ast::JoinOperator::Semi(_) | ast::JoinOperator::LeftSemi(_) => {
                                "SemiJoin"
                            }
                            ast::JoinOperator::Anti(_) | ast::JoinOperator::LeftAnti(_) => {
                                "AntiJoin"
                            }
                            ast::JoinOperator::CrossJoin(_) => "CrossJoin",
                            _ => "InnerJoin",
                        };
                        let strategy = match &j.join_operator {
                            ast::JoinOperator::Inner(c)
                            | ast::JoinOperator::Join(c)
                            | ast::JoinOperator::Left(c)
                            | ast::JoinOperator::LeftOuter(c)
                            | ast::JoinOperator::Right(c)
                            | ast::JoinOperator::RightOuter(c)
                            | ast::JoinOperator::FullOuter(c)
                            | ast::JoinOperator::Semi(c)
                            | ast::JoinOperator::LeftSemi(c)
                            | ast::JoinOperator::Anti(c)
                            | ast::JoinOperator::LeftAnti(c)
                                if matches!(
                                    c,
                                    ast::JoinConstraint::On(_)
                                        | ast::JoinConstraint::Using(_)
                                        | ast::JoinConstraint::Natural
                                ) =>
                            {
                                "HashJoin / Residual"
                            }
                            _ => "NestedLoop",
                        };
                        builder.push(label, format!("strategy={strategy}"));
                    }
                }
                if let Some(sel) = &s.selection {
                    builder.push("Filter", format!("{sel}"));
                }
                let has_group = match &s.group_by {
                    ast::GroupByExpr::All(_) => true,
                    ast::GroupByExpr::Expressions(e, _) => !e.is_empty(),
                };
                if has_group || s.projection.iter().any(|p| p.to_string().contains('(')) {
                    builder.push("Aggregate", format!("group_by={}", s.group_by));
                }
                if let Some(having) = &s.having {
                    builder.push("Having", format!("{having}"));
                }
                if s.projection
                    .iter()
                    .any(|p| p.to_string().to_ascii_uppercase().contains("OVER"))
                {
                    builder.push("Window", "OVER evaluation".to_string());
                }
                if let Some(qualify) = &s.qualify {
                    builder.push("Qualify", format!("{qualify}"));
                }
                if s.distinct.is_some() {
                    builder.push("Distinct", "deduplicate".to_string());
                }
            }
            ast::SetExpr::SetOperation { op, .. } => {
                builder.push("SetOperation", format!("{op}"));
            }
            ast::SetExpr::Values(v) => {
                builder.push("Values", format!("rows={}", v.rows.len()));
            }
            ast::SetExpr::Query(sub) => self.plan_query_ast(builder, sub),
            _ => builder.push("RelationalBody", "plan".to_string()),
        }
        if let Some(order) = &q.order_by {
            builder.push("Sort", format!("{:?}", order.kind));
        }
        if let Some(lim) = &q.limit_clause {
            builder.push("Limit", format!("{lim}"));
        }
    }

    fn plan_table_factor(&mut self, builder: &mut PlanBuilder, f: &ast::TableFactor) {
        match f {
            ast::TableFactor::Table { name, args, .. } => {
                if let [
                    ast::ObjectNamePart::Identifier(schema_id),
                    ast::ObjectNamePart::Identifier(tbl_id),
                ] = name.0.as_slice()
                    && args.is_none()
                    && self.db.attached.contains_key(&ident(schema_id))
                {
                    builder.push(
                        "AttachedScan",
                        format!("source={}.{}", ident(schema_id), ident(tbl_id)),
                    );
                } else if let Ok(n) = object(name) {
                    if args.is_some()
                        || matches!(
                            name.0.as_slice(),
                            [ast::ObjectNamePart::Identifier(id)] if id.quote_style == Some('\'')
                        )
                    {
                        builder.push("FileScan", format!("source={name}"));
                    } else if self.ctes.contains_key(&n) {
                        builder.push("CTEScan", format!("cte={n}"));
                    } else if self.find_view(&n).ok().flatten().is_some() {
                        builder.push("ViewScan", format!("view={n}"));
                    } else {
                        let path_info = self
                            .db
                            .active_catalog()
                            .table(&n)
                            .ok()
                            .map(|t| {
                                if let Some(m) = &t.analytics {
                                    format!(
                                        "table={n} (AnalyticsTier cold={}, hot={})",
                                        m.cold_live_rows, m.hot_rows
                                    )
                                } else {
                                    format!("table={n} (Heap/Index)")
                                }
                            })
                            .unwrap_or_else(|| format!("table={n}"));
                        builder.push("TableScan", path_info);
                    }
                }
            }
            ast::TableFactor::Derived { subquery, .. } => {
                builder.push("Subquery", "derived".to_string());
                self.plan_query_ast(builder, subquery);
            }
            ast::TableFactor::Function { name, .. } => {
                builder.push("TableFunction", format!("{name}"));
            }
            _ => builder.push("TableSource", "other".to_string()),
        }
    }
}
