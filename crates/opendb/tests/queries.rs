use opendb::{
    AccessPath, AggregateExpr, Column, Compare, DataType, Database, Filter, Operand, OrderItem,
    OutputRef, Query, QueryOptions, Schema, SelectItem, Value,
};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "opendb-query-{}-{}.odb",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )))
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
        let _ = fs::remove_file(format!("{}-wal", self.0.display()));
    }
}
fn schema() -> Schema {
    Schema {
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
            Column {
                name: "metric".into(),
                data_type: DataType::Integer,
                nullable: true,
            },
        ],
    }
}
fn initialize(f: &Fixture) -> Database {
    let mut db = Database::create(&f.0).unwrap();
    db.begin().unwrap();
    db.create_table_with_primary_key(schema(), "id").unwrap();
    let rows = [
        (None, None),
        (Some("US"), Some(10)),
        (Some("US"), Some(20)),
        (Some("CN"), Some(5)),
        (Some("CN"), None),
        (Some("US"), Some(10)),
        (Some("UZ"), Some(5)),
        (None, Some(3)),
    ];
    for (id, (country, metric)) in rows.iter().enumerate() {
        db.insert(
            "events",
            &[
                Value::Integer(id as i64),
                country.map_or(Value::Null, |v| Value::Text(v.into())),
                metric.map_or(Value::Null, Value::Integer),
            ],
        )
        .unwrap();
    }
    db.commit().unwrap();
    db
}
fn eq(name: &str, value: Operand) -> Filter {
    Filter::Compare {
        column: name.into(),
        op: Compare::Eq,
        value,
    }
}

#[test]
fn indexed_parameter_query_applies_remaining_predicates() {
    let f = Fixture::new();
    let mut db = initialize(&f);
    let mut query = Query::new("events");
    query.select = vec![SelectItem::column("country"), SelectItem::column("id")];
    query.filter = Some(Filter::And(
        Box::new(eq("id", Operand::Parameter(0))),
        Box::new(eq("country", Operand::Literal(Value::Text("US".into())))),
    ));
    let result = db
        .query(&query, &[Value::Integer(2)], QueryOptions::default())
        .unwrap();
    assert_eq!(result.access_path, AccessPath::PrimaryKeyLookup(2));
    assert_eq!(
        result.rows,
        vec![vec![Value::Text("US".into()), Value::Integer(2)]]
    );
    assert!(
        db.query(&query, &[Value::Integer(3)], QueryOptions::default())
            .unwrap()
            .rows
            .is_empty()
    );
    assert!(db.query(&query, &[], QueryOptions::default()).is_err());
}

#[test]
fn grouping_aliases_projection_order_and_pagination() {
    let f = Fixture::new();
    let mut db = initialize(&f);
    let mut query = Query::new("events");
    query.select = vec![
        SelectItem::aggregate(AggregateExpr::CountStar, "visits"),
        SelectItem::Column {
            name: "country".into(),
            alias: Some("nation".into()),
        },
        SelectItem::aggregate(AggregateExpr::SumInteger("metric".into()), "total"),
        SelectItem::aggregate(AggregateExpr::CountDistinct("metric".into()), "unique"),
    ];
    query.group_by = vec!["country".into()];
    query.order_by = vec![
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
    query.offset = 1;
    query.limit = Some(2);
    let result = db.query(&query, &[], QueryOptions::default()).unwrap();
    assert_eq!(
        result
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["visits", "nation", "total", "unique"]
    );
    assert_eq!(
        result.rows,
        vec![
            vec![
                Value::Integer(2),
                Value::Null,
                Value::Integer(3),
                Value::Integer(1)
            ],
            vec![
                Value::Integer(2),
                Value::Text("CN".into()),
                Value::Integer(5),
                Value::Integer(1)
            ]
        ]
    );
}

#[test]
fn null_order_is_independent_of_sort_direction() {
    let f = Fixture::new();
    let mut db = initialize(&f);
    let mut query = Query::new("events");
    query.select = vec![SelectItem::column("id"), SelectItem::column("metric")];
    query.order_by = vec![
        OrderItem {
            output: OutputRef::Name("metric".into()),
            descending: true,
            nulls_first: true,
        },
        OrderItem {
            output: OutputRef::Index(0),
            descending: false,
            nulls_first: false,
        },
    ];
    query.offset = 2;
    query.limit = Some(2);
    assert_eq!(
        db.query(&query, &[], QueryOptions::default()).unwrap().rows,
        vec![
            vec![Value::Integer(2), Value::Integer(20)],
            vec![Value::Integer(1), Value::Integer(10)]
        ]
    );
}

#[test]
fn empty_access_path_preserves_global_aggregate_semantics() {
    let f = Fixture::new();
    let mut db = initialize(&f);
    let mut query = Query::new("events");
    query.select = vec![
        SelectItem::aggregate(AggregateExpr::CountStar, "n"),
        SelectItem::aggregate(AggregateExpr::SumInteger("metric".into()), "sum"),
    ];
    query.filter = Some(eq("id", Operand::Literal(Value::Null)));
    let result = db.query(&query, &[], QueryOptions::default()).unwrap();
    assert_eq!(result.access_path, AccessPath::Empty);
    assert_eq!(result.rows, vec![vec![Value::Integer(0), Value::Null]]);
    query.limit = Some(0);
    assert!(
        db.query(&query, &[], QueryOptions::default())
            .unwrap()
            .rows
            .is_empty()
    );
}

#[test]
fn streaming_pagination_crosses_batch_boundaries_with_small_result_budget() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.begin().unwrap();
    db.create_table(schema()).unwrap();
    for id in 0..2100 {
        db.insert("events", &[Value::Integer(id), Value::Null, Value::Null])
            .unwrap();
    }
    let mut query = Query::new("events");
    query.select = vec![SelectItem::column("id")];
    query.offset = 1023;
    query.limit = Some(3);
    let options = QueryOptions {
        memory_budget: 1024,
        max_buffered_rows: 3,
    };
    assert_eq!(
        db.query(&query, &[], options).unwrap().rows,
        (1023..1026)
            .map(|v| vec![Value::Integer(v)])
            .collect::<Vec<_>>()
    );
    query.order_by = vec![OrderItem {
        output: OutputRef::Index(0),
        descending: true,
        nulls_first: false,
    }];
    assert!(db.query(&query, &[], options).is_err()); // ORDER BY must buffer; never return partial output.
    query.offset = 0;
    assert_eq!(
        db.query(&query, &[], options).unwrap().rows,
        vec![
            vec![Value::Integer(2099)],
            vec![Value::Integer(2098)],
            vec![Value::Integer(2097)]
        ]
    );
    db.rollback().unwrap();
}

#[test]
fn group_by_without_aggregates_and_ambiguous_aliases() {
    let f = Fixture::new();
    let mut db = initialize(&f);
    let mut query = Query::new("events");
    query.select = vec![SelectItem::column("country")];
    query.group_by = vec!["country".into()];
    assert_eq!(
        db.query(&query, &[], QueryOptions::default())
            .unwrap()
            .rows
            .len(),
        4
    );
    query.group_by.clear();
    query.select.push(SelectItem::column("country"));
    query.order_by = vec![OrderItem {
        output: OutputRef::Name("country".into()),
        descending: false,
        nulls_first: true,
    }];
    assert!(db.plan_query(&query, &[]).is_err());
}

#[test]
fn indexed_plan_reports_wrong_record_pointer_instead_of_silently_filtering_it() {
    let f = Fixture::new();
    let mut db = initialize(&f);
    let table = db.tables().next().unwrap().clone();
    let anchor = db.read_page(table.primary_key.unwrap().anchor).unwrap();
    let root = u64::from_le_bytes(anchor.payload[4..12].try_into().unwrap());
    let mut leaf = db.read_page(root).unwrap();
    // For this one-leaf fixture, make key 1 point to key 2's valid row.
    // Envelope checksum is recomputed by write_page, so semantic checking is required.
    let wrong_id = leaf.payload[32 + 2 * 24 + 8..32 + 3 * 24].to_vec();
    leaf.payload[32 + 24 + 8..32 + 2 * 24].copy_from_slice(&wrong_id);
    db.write_page(&leaf).unwrap();
    let mut query = Query::new("events");
    query.filter = Some(eq("id", Operand::Literal(Value::Integer(1))));
    assert!(matches!(
        db.query(&query, &[], QueryOptions::default()),
        Err(opendb::Error::Corrupt(_))
    ));
}

#[test]
fn point_row_path_matches_stream_for_residual_nulls_pagination_and_budgets() {
    let f = Fixture::new();
    let mut db = initialize(&f);
    for key in [0, 1, 7, 99] {
        for suffix in [
            "",
            " AND country IS NULL",
            " AND (metric>3 OR country IS NULL)",
        ] {
            for pagination in [
                "",
                " LIMIT 1 OFFSET 1",
                " ORDER BY metric DESC NULLS LAST LIMIT 1",
                " ORDER BY metric LIMIT 1 OFFSET 1",
            ] {
                let sql = format!(
                    "SELECT country,id,metric FROM events WHERE id={key}{suffix}{pagination}"
                );
                let direct = db.execute(&sql, &[]).unwrap().rows;
                let mut stream = db
                    .stream_sql(&sql, &[], opendb::StreamOptions::default())
                    .unwrap();
                let mut expected = Vec::new();
                while let Some(batch) = stream.next_batch().unwrap() {
                    expected.extend(batch);
                }
                drop(stream);
                assert_eq!(direct, expected, "{sql}");
            }
        }
    }
    let mut query = Query::new("events");
    query.filter = Some(eq("id", Operand::Literal(Value::Integer(1))));
    assert!(
        db.query(
            &query,
            &[],
            QueryOptions {
                memory_budget: 1,
                max_buffered_rows: 1
            }
        )
        .is_err()
    );
    query.offset = 1;
    assert!(
        db.query(
            &query,
            &[],
            QueryOptions {
                memory_budget: 1,
                max_buffered_rows: 1
            }
        )
        .unwrap()
        .rows
        .is_empty()
    );
    db.check().unwrap();
}

#[test]
fn sparse_wide_heap_filters_groups_normalized_visitors_and_order_match_full_columns() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    let mut columns = vec![
        Column {
            name: "id".into(),
            data_type: DataType::Integer,
            nullable: false,
        },
        Column {
            name: "g".into(),
            data_type: DataType::Text,
            nullable: true,
        },
        Column {
            name: "hash".into(),
            data_type: DataType::Text,
            nullable: false,
        },
        Column {
            name: "user_id".into(),
            data_type: DataType::Text,
            nullable: false,
        },
        Column {
            name: "n".into(),
            data_type: DataType::Integer,
            nullable: true,
        },
    ];
    for i in 0..24 {
        columns.push(Column {
            name: format!("pad{i}"),
            data_type: DataType::Text,
            nullable: false,
        });
    }
    db.create_table_with_primary_key(
        Schema {
            name: "wide".into(),
            columns,
        },
        "id",
    )
    .unwrap();
    let rows = (0..400)
        .map(|i| {
            let mut row = vec![
                Value::Integer(i),
                if i % 11 == 0 {
                    Value::Null
                } else {
                    Value::Text(["one", "skip", "中文"][i as usize % 3].into())
                },
                Value::Text(if i % 3 == 0 {
                    String::new()
                } else {
                    format!("hash-{}", i % 19)
                }),
                Value::Text(format!("user-{}", i % 23)),
                if i % 7 == 0 {
                    Value::Null
                } else {
                    Value::Integer(i % 31)
                },
            ];
            for j in 0..24 {
                row.push(Value::Text(format!("{i}-{j}-{}", "é".repeat(30))));
            }
            row
        })
        .collect::<Vec<_>>();
    db.insert_batch("wide", &rows).unwrap();
    let queries = [
        "SELECT g,count(*),count(n),sum(n),min(n),max(n),avg(n) FROM wide WHERE NOT (g='skip' OR n IS NULL) GROUP BY g ORDER BY g",
        "SELECT g,count(DISTINCT COALESCE(NULLIF(hash,''),user_id)) FROM wide GROUP BY g ORDER BY g",
        "SELECT id,user_id FROM wide WHERE (g='one' AND n>3) OR (NOT (n IS NULL) AND id<50) ORDER BY user_id,id",
        "SELECT count(*) FROM wide",
        "SELECT count(*),min(id),max(id) FROM wide GROUP BY g ORDER BY 2",
        "SELECT DISTINCT g FROM wide ORDER BY g",
        "SELECT pad17 FROM wide WHERE g IS NULL ORDER BY pad17 LIMIT 3",
    ];
    let expected = queries
        .iter()
        .map(|q| db.execute(q, &[]).unwrap().rows)
        .collect::<Vec<_>>();
    assert_eq!(expected[3], vec![vec![Value::Integer(400)]]);
    assert_eq!(
        db.execute(queries[0], &[]).unwrap().access_path,
        Some(AccessPath::HeapScan)
    );
    // Published full-width columns are an independent source for the same bound
    // queries; sparse heap placeholders must never enter a filter or aggregate.
    db.refresh_column_snapshot("wide").unwrap();
    for (q, rows) in queries.iter().zip(expected) {
        assert_eq!(db.execute(q, &[]).unwrap().rows, rows, "{q}");
    }
    db.check().unwrap();
}
