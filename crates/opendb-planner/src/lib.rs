//! Parser-independent query IR, name binding and initial rule-based access selection.
//! This crate intentionally does not parse SQL text or define another query language.
use opendb_catalog::Table;
use opendb_common::{DataType, Error, Result, Value};
use opendb_executor::{Aggregate, Compare, Predicate};
use std::{collections::HashSet, ops::Bound};

#[derive(Clone, Debug)]
pub enum Operand {
    Literal(Value),
    Parameter(usize),
}
#[derive(Clone, Debug)]
pub enum Filter {
    Compare {
        column: String,
        op: Compare,
        value: Operand,
    },
    IsNull {
        column: String,
        negated: bool,
    },
    And(Box<Filter>, Box<Filter>),
    Or(Box<Filter>, Box<Filter>),
    Not(Box<Filter>),
}
#[derive(Clone, Debug)]
pub enum AggregateExpr {
    CountStar,
    Count(String),
    CountDistinct(String),
    CountDistinctNonemptyText { primary: String, fallback: String },
    SumInteger(String),
    Min(String),
    Max(String),
    Average(String),
}
#[derive(Clone, Debug)]
pub enum SelectItem {
    All,
    Column {
        name: String,
        alias: Option<String>,
    },
    Aggregate {
        expression: AggregateExpr,
        alias: Option<String>,
    },
}
impl SelectItem {
    pub fn column(name: impl Into<String>) -> Self {
        Self::Column {
            name: name.into(),
            alias: None,
        }
    }
    pub fn aggregate(expression: AggregateExpr, alias: impl Into<String>) -> Self {
        Self::Aggregate {
            expression,
            alias: Some(alias.into()),
        }
    }
}
#[derive(Clone, Debug)]
pub enum OutputRef {
    Name(String),
    Index(usize),
}
#[derive(Clone, Debug)]
pub struct OrderItem {
    pub output: OutputRef,
    pub descending: bool,
    pub nulls_first: bool,
}
#[derive(Clone, Debug)]
pub struct Query {
    pub table: String,
    pub select: Vec<SelectItem>,
    pub filter: Option<Filter>,
    pub group_by: Vec<String>,
    pub order_by: Vec<OrderItem>,
    pub limit: Option<usize>,
    pub offset: usize,
}
impl Query {
    pub fn new(table: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            select: vec![SelectItem::All],
            filter: None,
            group_by: Vec::new(),
            order_by: Vec::new(),
            limit: None,
            offset: 0,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputColumn {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccessPath {
    /// Materialized native relational execution; each source chooses its own access path.
    Relational,
    SecondaryIndex(String),
    HeapScan,
    PrimaryKeyLookup(i64),
    PrimaryKeyRange {
        lower: Bound<i64>,
        upper: Bound<i64>,
    },
    ColumnSnapshot {
        root: u64,
        revision: u64,
    },
    Analytics {
        root: u64,
        revision: u64,
    },
    Empty,
}
#[derive(Clone, Debug)]
pub enum Projection {
    Rows(Vec<usize>),
    Aggregate {
        keys: Vec<usize>,
        aggregates: Vec<Aggregate>,
        output: Vec<usize>,
    },
}
#[derive(Clone, Debug)]
pub struct BoundOrder {
    pub column: usize,
    pub descending: bool,
    pub nulls_first: bool,
}
#[derive(Clone, Debug)]
pub enum SecondaryPlanStorage {
    Legacy {
        prefixes: Box<Table>,
        entries: Box<Table>,
        tree: u64,
        single_key: Option<i64>,
    },
    Compact {
        anchor: u64,
        lower_key: Bound<Vec<u8>>,
        upper_key: Bound<Vec<u8>>,
    },
}
#[derive(Clone, Debug)]
pub struct SecondaryAccess {
    pub name: String,
    pub storage: SecondaryPlanStorage,
    pub prefix: Vec<u8>,
    pub columns: Vec<usize>,
    pub ordered: bool,
    pub lower: Bound<i64>,
    pub upper: Bound<i64>,
    pub partial: Option<Predicate>,
}
#[derive(Clone, Debug)]
pub struct BoundQuery {
    pub nonempty_text: Vec<(usize, usize)>,
    pub secondary: Option<SecondaryAccess>,
    pub table: Table,
    pub columns: Vec<OutputColumn>,
    pub projection: Projection,
    pub predicate: Option<Predicate>,
    pub order: Vec<BoundOrder>,
    pub access_path: AccessPath,
    pub limit: Option<usize>,
    pub offset: usize,
}

fn column(table: &Table, name: &str) -> Result<usize> {
    let name = if let Some(qualified) = name.strip_prefix('\0') {
        let Some((qualifier, column)) = qualified.split_once('\0') else {
            return Err(Error::Invalid("qualified column encoding".into()));
        };
        if qualifier != table.schema.name {
            return Err(Error::Invalid("unknown column qualifier".into()));
        };
        column
    } else {
        name
    };
    table
        .schema
        .columns
        .iter()
        .position(|c| c.name == name)
        .ok_or_else(|| Error::Invalid(format!("unknown column {name}")))
}
fn display_column(name: &str) -> String {
    name.rsplit('\0').next().unwrap_or(name).into()
}
fn visible_reference(name: &str) -> String {
    if let Some(q) = name.strip_prefix('\0') {
        q.replace('\0', ".")
    } else {
        name.into()
    }
}

fn bind_filter(
    table: &Table,
    expression: &Filter,
    parameters: &[Value],
    used: &mut HashSet<usize>,
    depth: usize,
) -> Result<Predicate> {
    if depth > 64 {
        return Err(Error::Invalid("predicate exceeds 64 levels".into()));
    }
    Ok(match expression {
        Filter::Compare {
            column: name,
            op,
            value,
        } => {
            let index = column(table, name)?;
            let value = match value {
                Operand::Literal(value) => value.clone(),
                Operand::Parameter(index) => {
                    let value = parameters
                        .get(*index)
                        .ok_or_else(|| Error::Invalid(format!("missing parameter {index}")))?;
                    used.insert(*index);
                    value.clone()
                }
            };
            if value
                .data_type()
                .is_some_and(|ty| ty != table.schema.columns[index].data_type)
            {
                return Err(Error::Invalid(format!(
                    "parameter/literal type mismatch for {name}"
                )));
            }
            if matches!(value, Value::Float(v) if !v.is_finite()) {
                return Err(Error::Unsupported("nonfinite query literal".into()));
            }
            Predicate::Compare {
                column: index,
                op: *op,
                value,
            }
        }
        Filter::IsNull {
            column: name,
            negated,
        } => Predicate::IsNull {
            column: column(table, name)?,
            negated: *negated,
        },
        Filter::And(a, b) => Predicate::And(
            Box::new(bind_filter(table, a, parameters, used, depth + 1)?),
            Box::new(bind_filter(table, b, parameters, used, depth + 1)?),
        ),
        Filter::Or(a, b) => Predicate::Or(
            Box::new(bind_filter(table, a, parameters, used, depth + 1)?),
            Box::new(bind_filter(table, b, parameters, used, depth + 1)?),
        ),
        Filter::Not(a) => Predicate::Not(Box::new(bind_filter(
            table,
            a,
            parameters,
            used,
            depth + 1,
        )?)),
    })
}

/// Bind every identifier and type before selecting a physical access path.
pub fn bind(table: &Table, query: &Query, parameters: &[Value]) -> Result<BoundQuery> {
    if table.schema.name != query.table {
        return Err(Error::Invalid("query/table binding mismatch".into()));
    }
    if query.select.is_empty()
        || query.select.len() > 256
        || query.group_by.len() > 256
        || query.order_by.len() > 256
        || parameters.len() > 256
    {
        return Err(Error::Invalid("query exceeds supported dimensions".into()));
    }
    let mut used = HashSet::new();
    let predicate = query
        .filter
        .as_ref()
        .map(|f| bind_filter(table, f, parameters, &mut used, 0))
        .transpose()?;
    if used.len() != parameters.len() {
        return Err(Error::Invalid("unused query parameter".into()));
    }
    let mut select = Vec::new();
    for item in &query.select {
        match item {
            SelectItem::All => select.extend(
                table
                    .schema
                    .columns
                    .iter()
                    .map(|c| SelectItem::column(&c.name)),
            ),
            item => select.push(item.clone()),
        }
    }
    if select.len() > 256 {
        return Err(Error::Invalid(
            "expanded projection exceeds 256 columns".into(),
        ));
    }
    let grouped = !query.group_by.is_empty()
        || select
            .iter()
            .any(|item| matches!(item, SelectItem::Aggregate { .. }));
    let mut keys = Vec::new();
    for name in &query.group_by {
        let index = column(table, name)?;
        if !keys.contains(&index) {
            keys.push(index);
        }
    }
    let mut columns = Vec::new();
    let mut row_projection = Vec::new();
    let mut aggregates = Vec::new();
    let mut nonempty_text = Vec::new();
    let mut output = Vec::new();
    for item in select {
        match item {
            SelectItem::Column { name, alias } => {
                let index = column(table, &name)?;
                let schema = &table.schema.columns[index];
                columns.push(OutputColumn {
                    name: alias.unwrap_or_else(|| display_column(&name)),
                    data_type: schema.data_type,
                    nullable: schema.nullable,
                });
                if grouped {
                    output.push(keys.iter().position(|key| *key == index).ok_or_else(|| {
                        Error::Invalid("nonaggregate projection must appear in GROUP BY".into())
                    })?);
                } else {
                    row_projection.push(index);
                }
            }
            SelectItem::Aggregate { expression, alias } => {
                let minimum = matches!(&expression, AggregateExpr::Min(_));
                let (spec, default_name, nullable) = match expression {
                    AggregateExpr::CountStar => (Aggregate::CountStar, "COUNT(*)".into(), false),
                    AggregateExpr::Count(name) => (
                        Aggregate::Count {
                            column: column(table, &name)?,
                        },
                        format!("COUNT({})", visible_reference(&name)),
                        false,
                    ),
                    AggregateExpr::CountDistinct(name) => (
                        Aggregate::CountDistinct {
                            column: column(table, &name)?,
                        },
                        format!("COUNT(DISTINCT {})", visible_reference(&name)),
                        false,
                    ),
                    AggregateExpr::CountDistinctNonemptyText { primary, fallback } => {
                        let a = column(table, &primary)?;
                        let b = column(table, &fallback)?;
                        if table.schema.columns[a].data_type != DataType::Text
                            || table.schema.columns[b].data_type != DataType::Text
                        {
                            return Err(Error::Unsupported(
                                "nonempty text normalization requires text columns".into(),
                            ));
                        }
                        let index = table.schema.columns.len() + nonempty_text.len();
                        if index >= 256 {
                            return Err(Error::Unsupported("computed column width".into()));
                        }
                        nonempty_text.push((a, b));
                        (
                            Aggregate::CountDistinct { column: index },
                            format!(
                                "COUNT(DISTINCT COALESCE(NULLIF({}, ''), {}))",
                                visible_reference(&primary),
                                visible_reference(&fallback)
                            ),
                            false,
                        )
                    }
                    AggregateExpr::SumInteger(name) => {
                        let index = column(table, &name)?;
                        if table.schema.columns[index].data_type != DataType::Integer {
                            return Err(Error::Invalid(
                                "SUM INTEGER requires integer input".into(),
                            ));
                        }
                        (
                            Aggregate::SumInteger { column: index },
                            format!("SUM({})", visible_reference(&name)),
                            true,
                        )
                    }
                    AggregateExpr::Min(name) | AggregateExpr::Max(name) => {
                        let index = column(table, &name)?;
                        (
                            if minimum {
                                Aggregate::Min { column: index }
                            } else {
                                Aggregate::Max { column: index }
                            },
                            format!(
                                "{}({})",
                                if minimum { "MIN" } else { "MAX" },
                                visible_reference(&name)
                            ),
                            true,
                        )
                    }
                    AggregateExpr::Average(name) => {
                        let index = column(table, &name)?;
                        if !matches!(
                            table.schema.columns[index].data_type,
                            DataType::Integer | DataType::Float
                        ) {
                            return Err(Error::Invalid("AVG requires numeric input".into()));
                        }
                        (
                            Aggregate::Average { column: index },
                            format!("AVG({})", visible_reference(&name)),
                            true,
                        )
                    }
                };
                let data_type = match &spec {
                    Aggregate::Min { column } | Aggregate::Max { column } => {
                        table.schema.columns[*column].data_type
                    }
                    Aggregate::Average { .. } => DataType::Float,
                    _ => DataType::Integer,
                };
                columns.push(OutputColumn {
                    name: alias.unwrap_or(default_name),
                    data_type,
                    nullable,
                });
                output.push(keys.len() + aggregates.len());
                aggregates.push(spec);
            }
            SelectItem::All => unreachable!("wildcard expanded"),
        }
    }
    // GROUP BY without explicit aggregates uses a private count to reuse the grouping
    // operator. It is never projected, so SELECT DISTINCT-style grouping is correct.
    if grouped && aggregates.is_empty() {
        aggregates.push(Aggregate::CountStar);
    }
    let projection = if grouped {
        Projection::Aggregate {
            keys,
            aggregates,
            output,
        }
    } else {
        Projection::Rows(row_projection)
    };
    let mut order = Vec::new();
    for item in &query.order_by {
        let index = match &item.output {
            OutputRef::Index(index) if *index < columns.len() => *index,
            OutputRef::Index(_) => {
                return Err(Error::Invalid("ORDER BY output index out of range".into()));
            }
            OutputRef::Name(encoded) => {
                let name = if encoded.starts_with('\0') {
                    column(table, encoded)?;
                    display_column(encoded)
                } else {
                    encoded.clone()
                };
                let indices: Vec<_> = columns
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| c.name == name)
                    .map(|(i, _)| i)
                    .collect();
                if indices.len() != 1 {
                    return Err(Error::Invalid(
                        "unknown or ambiguous ORDER BY output name".into(),
                    ));
                }
                indices[0]
            }
        };
        order.push(BoundOrder {
            column: index,
            descending: item.descending,
            nulls_first: item.nulls_first,
        });
    }
    let mut access_path = access_path(
        predicate.as_ref(),
        table.primary_key.as_ref().map(|pk| pk.column),
    );
    // Unique integer keys bound a small bilateral range without statistics.
    // Wider and one-sided scans retain the current column snapshot until a cost
    // model is available; exact lookups and empty plans always win.
    if matches!(
        access_path,
        AccessPath::HeapScan | AccessPath::PrimaryKeyRange { .. }
    ) && !narrow_primary_key_range(&access_path)
    {
        if let Some(analytics) = &table.analytics {
            access_path = AccessPath::Analytics {
                root: analytics.manifest_root,
                revision: table.revision,
            };
        } else if let Some(snapshot) = &table.column_snapshot
            && snapshot.usable_at(table.revision)
        {
            access_path = AccessPath::ColumnSnapshot {
                root: snapshot.root,
                revision: snapshot.revision,
            };
        }
    }
    Ok(BoundQuery {
        nonempty_text,
        secondary: None,
        table: table.clone(),
        columns,
        projection,
        predicate,
        order,
        access_path,
        limit: query.limit,
        offset: query.offset,
    })
}

pub fn narrow_primary_key_range(path: &AccessPath) -> bool {
    let AccessPath::PrimaryKeyRange { lower, upper } = path else {
        return false;
    };
    let lower = match lower {
        Bound::Included(value) => i128::from(*value),
        Bound::Excluded(value) => i128::from(*value) + 1,
        Bound::Unbounded => return false,
    };
    let upper = match upper {
        Bound::Included(value) => i128::from(*value),
        Bound::Excluded(value) => i128::from(*value) - 1,
        Bound::Unbounded => return false,
    };
    // Even the complete i64 domain has a width representable in i128.
    (1..=1024).contains(&(upper - lower + 1))
}

fn access_path(predicate: Option<&Predicate>, primary_key: Option<usize>) -> AccessPath {
    fn lower(old: Bound<i64>, new: Bound<i64>) -> Bound<i64> {
        match (old, new) {
            (Bound::Unbounded, b) | (b, Bound::Unbounded) => b,
            (Bound::Included(a), Bound::Included(b)) => Bound::Included(a.max(b)),
            (Bound::Excluded(a), Bound::Excluded(b)) => Bound::Excluded(a.max(b)),
            (Bound::Included(a), Bound::Excluded(b)) | (Bound::Excluded(b), Bound::Included(a)) => {
                if a > b {
                    Bound::Included(a)
                } else {
                    Bound::Excluded(b)
                }
            }
        }
    }
    fn upper(old: Bound<i64>, new: Bound<i64>) -> Bound<i64> {
        match (old, new) {
            (Bound::Unbounded, b) | (b, Bound::Unbounded) => b,
            (Bound::Included(a), Bound::Included(b)) => Bound::Included(a.min(b)),
            (Bound::Excluded(a), Bound::Excluded(b)) => Bound::Excluded(a.min(b)),
            (Bound::Included(a), Bound::Excluded(b)) | (Bound::Excluded(b), Bound::Included(a)) => {
                if a < b {
                    Bound::Included(a)
                } else {
                    Bound::Excluded(b)
                }
            }
        }
    }
    fn collect(
        predicate: &Predicate,
        primary_key: Option<usize>,
        found: &mut Option<i64>,
        empty: &mut bool,
        bounds: &mut (Bound<i64>, Bound<i64>),
    ) {
        match predicate {
            Predicate::And(a, b) => {
                collect(a, primary_key, found, empty, bounds);
                collect(b, primary_key, found, empty, bounds);
            }
            Predicate::Compare {
                value: Value::Null, ..
            } => *empty = true,
            Predicate::Compare {
                column,
                op: Compare::Eq,
                value: Value::Integer(value),
            } if Some(*column) == primary_key => {
                if found.is_some_and(|key| key != *value) {
                    *empty = true;
                } else {
                    *found = Some(*value);
                }
            }
            Predicate::Compare {
                column,
                op,
                value: Value::Integer(value),
            } if Some(*column) == primary_key => match op {
                Compare::Gt => bounds.0 = lower(bounds.0, Bound::Excluded(*value)),
                Compare::GtEq => bounds.0 = lower(bounds.0, Bound::Included(*value)),
                Compare::Lt => bounds.1 = upper(bounds.1, Bound::Excluded(*value)),
                Compare::LtEq => bounds.1 = upper(bounds.1, Bound::Included(*value)),
                _ => {}
            },
            Predicate::IsNull {
                column,
                negated: false,
            } if Some(*column) == primary_key => *empty = true,
            _ => {} // Never derive a restrictive scan from OR or NOT branches.
        }
    }
    let mut key = None;
    let mut empty = false;
    let mut bounds = (Bound::Unbounded, Bound::Unbounded);
    if let Some(predicate) = predicate {
        collect(predicate, primary_key, &mut key, &mut empty, &mut bounds);
    }
    let low = match bounds.0 {
        Bound::Unbounded => Some(i64::MIN),
        Bound::Included(v) => Some(v),
        Bound::Excluded(v) => v.checked_add(1),
    };
    let high = match bounds.1 {
        Bound::Unbounded => Some(i64::MAX),
        Bound::Included(v) => Some(v),
        Bound::Excluded(v) => v.checked_sub(1),
    };
    if !matches!((low,high),(Some(a),Some(b)) if a<=b) {
        empty = true;
    }
    if key.is_some_and(|key| low.is_none_or(|v| key < v) || high.is_none_or(|v| key > v)) {
        empty = true;
    }
    let singleton = key.or(match (low, high) {
        (Some(a), Some(b)) if a == b => Some(a),
        _ => None,
    });
    fn excludes(predicate: &Predicate, pk: Option<usize>, key: i64) -> bool {
        match predicate {
            Predicate::And(a, b) => excludes(a, pk, key) || excludes(b, pk, key),
            Predicate::Compare {
                column,
                op: Compare::NotEq,
                value: Value::Integer(v),
            } => Some(*column) == pk && *v == key,
            _ => false,
        }
    }
    if singleton.is_some_and(|key| predicate.is_some_and(|p| excludes(p, primary_key, key))) {
        empty = true;
    }
    if empty {
        AccessPath::Empty
    } else if let Some(key) = singleton {
        AccessPath::PrimaryKeyLookup(key)
    } else if bounds != (Bound::Unbounded, Bound::Unbounded)
        && (low, high) != (Some(i64::MIN), Some(i64::MAX))
    {
        AccessPath::PrimaryKeyRange {
            lower: bounds.0,
            upper: bounds.1,
        }
    } else {
        AccessPath::HeapScan
    }
}

impl BoundQuery {
    pub fn input_types(&self) -> Vec<DataType> {
        self.table
            .schema
            .columns
            .iter()
            .map(|c| c.data_type)
            .chain(self.nonempty_text.iter().map(|_| DataType::Text))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendb_catalog::{Column, PrimaryKey, Schema};
    fn table() -> Table {
        Table {
            id: 1,
            heap_root: 2,
            schema: Schema {
                name: "events".into(),
                columns: vec![
                    Column {
                        name: "id".into(),
                        data_type: DataType::Integer,
                        nullable: false,
                    },
                    Column {
                        name: "country".into(),
                        data_type: DataType::Text,
                        nullable: true,
                    },
                ],
            },
            primary_key: Some(PrimaryKey {
                column: 0,
                anchor: 4,
            }),
            revision: 0,
            column_snapshot: None,
            append_hint: None,
            analytics: None,
        }
    }
    #[test]
    fn binds_parameters_and_selects_primary_key() {
        let mut query = Query::new("events");
        query.filter = Some(Filter::Compare {
            column: "id".into(),
            op: Compare::Eq,
            value: Operand::Parameter(0),
        });
        assert_eq!(
            bind(&table(), &query, &[Value::Integer(42)])
                .unwrap()
                .access_path,
            AccessPath::PrimaryKeyLookup(42)
        );
        assert!(bind(&table(), &query, &[]).is_err());
        assert!(bind(&table(), &query, &[Value::Text("42".into())]).is_err());
        assert!(bind(&table(), &query, &[Value::Integer(42), Value::Integer(1)]).is_err());
    }
    #[test]
    fn null_and_contradictions_are_empty_but_or_is_not_restricted() {
        let eq = |v| Filter::Compare {
            column: "id".into(),
            op: Compare::Eq,
            value: Operand::Literal(Value::Integer(v)),
        };
        let mut query = Query::new("events");
        query.filter = Some(Filter::And(Box::new(eq(1)), Box::new(eq(2))));
        assert_eq!(
            bind(&table(), &query, &[]).unwrap().access_path,
            AccessPath::Empty
        );
        query.filter = Some(Filter::Or(Box::new(eq(1)), Box::new(eq(2))));
        assert_eq!(
            bind(&table(), &query, &[]).unwrap().access_path,
            AccessPath::HeapScan
        );
        query.filter = Some(Filter::Compare {
            column: "country".into(),
            op: Compare::NotEq,
            value: Operand::Literal(Value::Null),
        });
        assert_eq!(
            bind(&table(), &query, &[]).unwrap().access_path,
            AccessPath::Empty
        );
    }
    #[test]
    fn grouping_and_output_names_are_validated_before_execution() {
        let mut query = Query::new("events");
        query.select = vec![
            SelectItem::column("country"),
            SelectItem::aggregate(AggregateExpr::CountStar, "visits"),
        ];
        assert!(bind(&table(), &query, &[]).is_err());
        query.group_by = vec!["country".into()];
        query.order_by = vec![OrderItem {
            output: OutputRef::Name("visits".into()),
            descending: true,
            nulls_first: false,
        }];
        assert_eq!(bind(&table(), &query, &[]).unwrap().order[0].column, 1);
        query.order_by[0].output = OutputRef::Name("missing".into());
        assert!(bind(&table(), &query, &[]).is_err());
    }

    #[test]
    fn range_bounds_intersect_and_integer_extremes_become_empty_or_singletons() {
        let compare = |op, value| Predicate::Compare {
            column: 0,
            op,
            value: Value::Integer(value),
        };
        let and = |a, b| Predicate::And(Box::new(a), Box::new(b));
        assert_eq!(
            access_path(
                Some(&and(compare(Compare::Gt, 5), compare(Compare::LtEq, 20))),
                Some(0)
            ),
            AccessPath::PrimaryKeyRange {
                lower: Bound::Excluded(5),
                upper: Bound::Included(20)
            }
        );
        assert_eq!(
            access_path(
                Some(&and(compare(Compare::GtEq, 5), compare(Compare::Lt, 6))),
                Some(0)
            ),
            AccessPath::PrimaryKeyLookup(5)
        );
        for predicate in [
            compare(Compare::Gt, i64::MAX),
            compare(Compare::Lt, i64::MIN),
            and(compare(Compare::GtEq, 5), compare(Compare::Lt, 5)),
            and(compare(Compare::Eq, 3), compare(Compare::Gt, 3)),
            and(compare(Compare::Eq, 3), compare(Compare::NotEq, 3)),
        ] {
            assert_eq!(access_path(Some(&predicate), Some(0)), AccessPath::Empty);
        }
        assert_eq!(
            access_path(Some(&compare(Compare::GtEq, i64::MAX)), Some(0)),
            AccessPath::PrimaryKeyLookup(i64::MAX)
        );
        assert_eq!(
            access_path(Some(&compare(Compare::LtEq, i64::MIN)), Some(0)),
            AccessPath::PrimaryKeyLookup(i64::MIN)
        );
        assert_eq!(
            access_path(
                Some(&and(
                    compare(Compare::GtEq, i64::MIN),
                    compare(Compare::LtEq, i64::MAX)
                )),
                Some(0)
            ),
            AccessPath::HeapScan
        );
    }
    #[test]
    fn only_bounded_ranges_with_at_most_1024_candidates_precede_snapshot() {
        use opendb_catalog::PublishedSnapshot;
        let mut table = table();
        table.column_snapshot = Some(PublishedSnapshot {
            root: 99,
            revision: table.revision,
            boundary: None,
            overlay: None,
        });
        let compare = |op, value| Filter::Compare {
            column: "id".into(),
            op,
            value: Operand::Literal(Value::Integer(value)),
        };
        let mut query = Query::new("events");
        for (a, low, b, high, narrow) in [
            (Compare::GtEq, 0, Compare::Lt, 1024, true),
            (Compare::GtEq, 0, Compare::LtEq, 1024, false),
            (Compare::Gt, 0, Compare::LtEq, 1024, true),
            (Compare::Gt, -1, Compare::Lt, 1024, true),
            (
                Compare::GtEq,
                i64::MIN,
                Compare::LtEq,
                i64::MIN + 1023,
                true,
            ),
            (
                Compare::GtEq,
                i64::MIN,
                Compare::LtEq,
                i64::MIN + 1024,
                false,
            ),
            (
                Compare::GtEq,
                i64::MAX - 1023,
                Compare::LtEq,
                i64::MAX,
                true,
            ),
            (
                Compare::GtEq,
                i64::MAX - 1024,
                Compare::LtEq,
                i64::MAX,
                false,
            ),
            (Compare::GtEq, i64::MIN, Compare::LtEq, i64::MAX, false),
        ] {
            query.filter = Some(Filter::And(
                Box::new(compare(a, low)),
                Box::new(compare(b, high)),
            ));
            let path = bind(&table, &query, &[]).unwrap().access_path;
            if narrow {
                assert!(
                    matches!(path, AccessPath::PrimaryKeyRange { .. }),
                    "{query:?}: {path:?}"
                );
            } else {
                assert!(
                    matches!(path, AccessPath::ColumnSnapshot { .. }),
                    "{query:?}: {path:?}"
                );
            }
        }
        for filter in [
            compare(Compare::Lt, i64::MIN + 2),
            compare(Compare::GtEq, i64::MAX - 1),
            Filter::Or(
                Box::new(compare(Compare::Eq, 1)),
                Box::new(compare(Compare::Eq, 2)),
            ),
        ] {
            query.filter = Some(filter);
            assert!(matches!(
                bind(&table, &query, &[]).unwrap().access_path,
                AccessPath::ColumnSnapshot { .. }
            ));
        }
        for (filter, expected) in [
            (compare(Compare::Gt, i64::MAX), AccessPath::Empty),
            (compare(Compare::Lt, i64::MIN), AccessPath::Empty),
            (
                compare(Compare::GtEq, i64::MAX),
                AccessPath::PrimaryKeyLookup(i64::MAX),
            ),
            (
                compare(Compare::LtEq, i64::MIN),
                AccessPath::PrimaryKeyLookup(i64::MIN),
            ),
        ] {
            query.filter = Some(filter);
            assert_eq!(bind(&table, &query, &[]).unwrap().access_path, expected);
        }
        assert!(!narrow_primary_key_range(&AccessPath::PrimaryKeyRange {
            lower: Bound::Excluded(i64::MAX),
            upper: Bound::Included(i64::MAX)
        }));
        assert!(!narrow_primary_key_range(&AccessPath::PrimaryKeyRange {
            lower: Bound::Included(i64::MIN),
            upper: Bound::Excluded(i64::MIN)
        }));
    }
    #[test]
    fn derived_access_paths_never_exclude_true_conjunction_rows() {
        let values = [i64::MIN, -2, -1, 0, 1, 2, i64::MAX];
        let operators = [
            Compare::Eq,
            Compare::NotEq,
            Compare::Lt,
            Compare::LtEq,
            Compare::Gt,
            Compare::GtEq,
        ];
        let evaluate = |key: i64, op: Compare, value: i64| match op {
            Compare::Eq => key == value,
            Compare::NotEq => key != value,
            Compare::Lt => key < value,
            Compare::LtEq => key <= value,
            Compare::Gt => key > value,
            Compare::GtEq => key >= value,
        };
        for op_a in operators {
            for op_b in operators {
                for a in values {
                    for b in values {
                        let pred = Predicate::And(
                            Box::new(Predicate::Compare {
                                column: 0,
                                op: op_a,
                                value: Value::Integer(a),
                            }),
                            Box::new(Predicate::Compare {
                                column: 0,
                                op: op_b,
                                value: Value::Integer(b),
                            }),
                        );
                        let plan = access_path(Some(&pred), Some(0));
                        for key in values {
                            if evaluate(key, op_a, a) && evaluate(key, op_b, b) {
                                let allowed = match plan {
                                    AccessPath::Empty => false,
                                    AccessPath::PrimaryKeyLookup(value) => key == value,
                                    AccessPath::PrimaryKeyRange { lower, upper } => {
                                        let above = match lower {
                                            Bound::Unbounded => true,
                                            Bound::Included(v) => key >= v,
                                            Bound::Excluded(v) => key > v,
                                        };
                                        let below = match upper {
                                            Bound::Unbounded => true,
                                            Bound::Included(v) => key <= v,
                                            Bound::Excluded(v) => key < v,
                                        };
                                        above && below
                                    }
                                    _ => true,
                                };
                                assert!(allowed, "{key} was excluded by {plan:?} for {pred:?}");
                            }
                        }
                    }
                }
            }
        }
    }
}
