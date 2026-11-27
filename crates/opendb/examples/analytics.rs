//! Reproducible correctness fixture, not a performance benchmark.
use opendb::{
    AccessPath, AggregateExpr, Filter, Operand, OrderItem, OutputRef, Query, QueryOptions,
    SelectItem,
};
use opendb::{
    Aggregate, Column, Compare, DataType, Database, HashAggregate, Predicate, Result, Schema, Value,
};

fn json(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Integer(v) => v.to_string(),
        Value::Boolean(v) => v.to_string(),
        Value::Text(text) => {
            let mut output = String::from("\"");
            for c in text.chars() {
                match c {
                    '"' => output.push_str("\\\""),
                    '\\' => output.push_str("\\\\"),
                    c if c < ' ' => output.push_str(&format!("\\u{:04x}", c as u32)),
                    c => output.push(c),
                }
            }
            output.push('"');
            output
        }
        _ => panic!("fixture output uses only JSON scalar text/integer/null/bool"),
    }
}
fn rows_json(rows: &[Vec<Value>]) -> String {
    format!(
        "[{}]",
        rows.iter()
            .map(|row| format!("[{}]", row.iter().map(json).collect::<Vec<_>>().join(",")))
            .collect::<Vec<_>>()
            .join(",")
    )
}
fn main() -> Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .expect("usage: analytics <new-file.odb>");
    let mut db = Database::create(&path)?;
    db.begin()?;
    db.create_table_with_primary_key(
        Schema {
            name: "events".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    data_type: DataType::Integer,
                    nullable: false,
                },
                Column {
                    name: "website".into(),
                    data_type: DataType::Integer,
                    nullable: false,
                },
                Column {
                    name: "country".into(),
                    data_type: DataType::Text,
                    nullable: true,
                },
                Column {
                    name: "metric".into(),
                    data_type: DataType::Integer,
                    nullable: true,
                },
            ],
        },
        "id",
    )?;
    let rows: Vec<_> = (0..5000)
        .map(|i| {
            vec![
                Value::Integer(i),
                Value::Integer(i % 5),
                if i % 11 == 0 {
                    Value::Null
                } else {
                    Value::Text(["US", "CN", "UZ", "DE"][i as usize % 4].into())
                },
                if i % 7 == 0 {
                    Value::Null
                } else {
                    Value::Integer(i % 97)
                },
            ]
        })
        .collect();
    for row in &rows {
        db.insert("events", row)?;
    }
    let segment = db.write_column_segment("events", &rows[..2048])?;
    db.commit()?;
    db.close()?;
    let mut db = Database::open(&path)?;
    let filter = Predicate::And(
        Box::new(Predicate::Compare {
            column: 1,
            op: Compare::Eq,
            value: Value::Integer(2),
        }),
        Box::new(Predicate::Or(
            Box::new(Predicate::Compare {
                column: 3,
                op: Compare::Gt,
                value: Value::Integer(10),
            }),
            Box::new(Predicate::IsNull {
                column: 3,
                negated: false,
            }),
        )),
    );
    let specs = vec![
        Aggregate::CountStar,
        Aggregate::Count { column: 3 },
        Aggregate::CountDistinct { column: 3 },
        Aggregate::SumInteger { column: 3 },
    ];
    let grouped = db.aggregate_table("events", vec![2], specs.clone(), Some(&filter), 1 << 20)?;
    let mut column_op = HashAggregate::new(vec![2], specs.clone(), 1 << 20)?;
    column_op.consume(&db.read_column_segment("events", segment)?, Some(&filter))?;
    let column = column_op.finish()?;
    let empty_filter = Predicate::Compare {
        column: 0,
        op: Compare::Lt,
        value: Value::Integer(0),
    };
    let empty = db.aggregate_table("events", vec![], specs, Some(&empty_filter), 1 << 20)?;
    let mut planned = Query::new("events");
    planned.select = vec![
        SelectItem::Column {
            name: "country".into(),
            alias: Some("nation".into()),
        },
        SelectItem::aggregate(AggregateExpr::CountStar, "visits"),
        SelectItem::aggregate(
            AggregateExpr::CountDistinct("metric".into()),
            "unique_metric",
        ),
        SelectItem::aggregate(AggregateExpr::SumInteger("metric".into()), "total"),
    ];
    planned.group_by = vec!["country".into()];
    planned.filter = Some(Filter::And(
        Box::new(Filter::Compare {
            column: "website".into(),
            op: Compare::Eq,
            value: Operand::Parameter(0),
        }),
        Box::new(Filter::Or(
            Box::new(Filter::Compare {
                column: "metric".into(),
                op: Compare::Gt,
                value: Operand::Literal(Value::Integer(10)),
            }),
            Box::new(Filter::IsNull {
                column: "metric".into(),
                negated: false,
            }),
        )),
    ));
    planned.order_by = vec![
        OrderItem {
            output: OutputRef::Name("visits".into()),
            descending: true,
            nulls_first: false,
        },
        OrderItem {
            output: OutputRef::Name("nation".into()),
            descending: false,
            nulls_first: true,
        },
    ];
    planned.offset = 1;
    planned.limit = Some(3);
    let planned_group = db
        .query(&planned, &[Value::Integer(2)], QueryOptions::default())?
        .rows;
    let mut lookup = Query::new("events");
    lookup.select = vec![
        SelectItem::column("country"),
        SelectItem::column("id"),
        SelectItem::column("metric"),
    ];
    lookup.filter = Some(Filter::Compare {
        column: "id".into(),
        op: Compare::Eq,
        value: Operand::Parameter(0),
    });
    let planned_lookup = db.query(&lookup, &[Value::Integer(142)], QueryOptions::default())?;
    assert_eq!(
        planned_lookup.access_path,
        AccessPath::PrimaryKeyLookup(142)
    );
    let mut ordered = Query::new("events");
    ordered.select = vec![
        SelectItem::column("id"),
        SelectItem::column("metric"),
        SelectItem::column("country"),
    ];
    ordered.filter = Some(Filter::Compare {
        column: "website".into(),
        op: Compare::Eq,
        value: Operand::Parameter(0),
    });
    ordered.order_by = vec![
        OrderItem {
            output: OutputRef::Name("metric".into()),
            descending: true,
            nulls_first: true,
        },
        OrderItem {
            output: OutputRef::Name("id".into()),
            descending: false,
            nulls_first: false,
        },
    ];
    ordered.offset = 140;
    ordered.limit = Some(10);
    let planned_order = db
        .query(&ordered, &[Value::Integer(2)], QueryOptions::default())?
        .rows;
    db.refresh_column_snapshot("events")?;
    db.close()?;
    let mut db = Database::open(&path)?;
    let snapshot_group = db.query(&planned, &[Value::Integer(2)], QueryOptions::default())?;
    assert!(matches!(
        snapshot_group.access_path,
        AccessPath::ColumnSnapshot { .. }
    ));
    let snapshot_order = db
        .query(&ordered, &[Value::Integer(2)], QueryOptions::default())?
        .rows;
    db.insert(
        "events",
        &[
            Value::Integer(5000),
            Value::Integer(2),
            Value::Text("JP".into()),
            Value::Integer(99),
        ],
    )?;
    let mut changed = Query::new("events");
    changed.select = vec![
        SelectItem::column("country"),
        SelectItem::aggregate(AggregateExpr::CountStar, "n"),
        SelectItem::aggregate(AggregateExpr::SumInteger("metric".into()), "total"),
    ];
    changed.group_by = vec!["country".into()];
    changed.filter = Some(Filter::Compare {
        column: "metric".into(),
        op: Compare::Gt,
        value: Operand::Literal(Value::Integer(97)),
    });
    let after_write = db.query(&changed, &[], QueryOptions::default())?;
    assert_eq!(after_write.access_path, snapshot_group.access_path);
    println!(
        "{{\"grouped\":{},\"column\":{},\"empty\":{},\"planned_group\":{},\"planned_lookup\":{},\"planned_order\":{},\"snapshot_group\":{},\"snapshot_order\":{},\"after_write\":{}}}",
        rows_json(&grouped),
        rows_json(&column),
        rows_json(&empty),
        rows_json(&planned_group),
        rows_json(&planned_lookup.rows),
        rows_json(&planned_order),
        rows_json(&snapshot_group.rows),
        rows_json(&snapshot_order),
        rows_json(&after_write.rows)
    );
    db.check()?;
    db.close()?;
    Ok(())
}
