use opendb::{AccessPath, Database, QueryOptions, Value};
use std::{
    fs,
    ops::Bound,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "opendb-sql-{}-{}.odb",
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
fn setup(f: &Fixture) -> Database {
    let mut db = Database::create(&f.0).unwrap();
    db.execute(
        "CREATE TABLE events(id BIGINT PRIMARY KEY, country TEXT, metric INTEGER)",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO events VALUES (1,'US',10),(2,'CN',NULL),(3,'US',20),(4,NULL,10)",
        &[],
    )
    .unwrap();
    db
}
#[test]
fn real_sql_grouping_nulls_parameters_and_reopen() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let result=db.execute("SELECT country AS nation, COUNT(*) AS visits, COUNT(metric), COUNT(DISTINCT metric), SUM(metric) FROM events WHERE id >= ? AND NOT (metric < 0) GROUP BY country ORDER BY visits DESC, nation ASC NULLS FIRST LIMIT 2", &[Value::Integer(1)]).unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![
                Value::Text("US".into()),
                Value::Integer(2),
                Value::Integer(2),
                Value::Integer(2),
                Value::Integer(30)
            ],
            vec![
                Value::Null,
                Value::Integer(1),
                Value::Integer(1),
                Value::Integer(1),
                Value::Integer(10)
            ]
        ]
    );
    assert_eq!(result.columns[0].name, "nation");
    assert_eq!(
        db.execute(
            "SELECT id FROM events WHERE ? <= id ORDER BY 1 LIMIT 1",
            &[Value::Integer(3)]
        )
        .unwrap()
        .rows,
        vec![vec![Value::Integer(3)]]
    );
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    let lookup = db
        .execute("SELECT * FROM events WHERE id = ?", &[Value::Integer(2)])
        .unwrap();
    assert_eq!(lookup.access_path, Some(AccessPath::PrimaryKeyLookup(2)));
    assert_eq!(lookup.rows[0][2], Value::Null);
    assert_eq!(db.execute("SELECT COUNT(*), COUNT(metric), COUNT(DISTINCT metric), SUM(metric) FROM events WHERE metric = NULL", &[]).unwrap().rows,vec![vec![Value::Integer(0),Value::Integer(0),Value::Integer(0),Value::Null]]);
    db.check().unwrap();
}

#[test]
fn point_mutations_validate_predicates_and_do_not_scan_unrelated_rows() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let rows = (10..3000)
        .map(|id| {
            vec![
                Value::Integer(id),
                Value::Text("CN".into()),
                Value::Integer(id),
            ]
        })
        .collect::<Vec<_>>();
    db.insert_batch("events", &rows).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE events SET metric=99 WHERE id=1 AND country='CN'",
            &[]
        )
        .unwrap()
        .affected_rows,
        0
    );
    assert_eq!(
        db.execute(
            "UPDATE events SET metric=99 WHERE id=1 AND country='US'",
            &[]
        )
        .unwrap()
        .affected_rows,
        1
    );
    assert!(
        db.execute("UPDATE events SET metric='bad' WHERE id=99999", &[])
            .is_err()
    );
    let table_id = db.tables().next().unwrap().id;
    let id = db.scan("events").unwrap().last().unwrap().0;
    let page = db.read_page(id.page).unwrap();
    let mut heap = opendb_row::SlottedPage::decode(&page, table_id).unwrap();
    heap.update(id.slot, id.generation, b"invalid-ROW1")
        .unwrap();
    db.write_page(&heap.encode(id.page).unwrap()).unwrap();
    assert_eq!(
        db.execute("UPDATE events SET metric=100 WHERE id=1", &[])
            .unwrap()
            .affected_rows,
        1
    );
    assert_eq!(
        db.get_by_key("events", 1).unwrap().unwrap()[2],
        Value::Integer(100)
    );
    assert_eq!(
        db.execute("DELETE FROM events WHERE id=2", &[])
            .unwrap()
            .affected_rows,
        1
    );
    assert_eq!(
        db.execute("DELETE FROM events WHERE id=99999", &[])
            .unwrap()
            .affected_rows,
        0
    );
    assert!(db.check().is_err()); // The unrelated corrupt row remains detectable.
}
#[test]
fn insert_columns_types_and_whole_statement_rollback() {
    let f = Fixture::new();
    let mut db = setup(&f);
    assert!(
        db.execute("INSERT INTO events VALUES(5,'UZ',1),(1,'DE',2)", &[])
            .is_err()
    );
    assert!(db.get_by_key("events", 5).unwrap().is_none());
    assert!(!db.in_transaction());
    db.execute("BEGIN", &[]).unwrap();
    db.execute(
        "INSERT INTO events (country,id) VALUES (?,?)",
        &[Value::Text("JP".into()), Value::Integer(6)],
    )
    .unwrap();
    assert!(
        db.execute("INSERT INTO events VALUES(7,'UZ',1),(6,'DE',2)", &[])
            .is_err()
    );
    assert!(db.get_by_key("events", 7).unwrap().is_none());
    assert!(db.get_by_key("events", 6).unwrap().is_some());
    db.execute("COMMIT", &[]).unwrap();
    assert_eq!(
        db.execute("SELECT metric FROM events WHERE id=6", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Null]]
    );
    for sql in [
        "INSERT INTO events(id,id) VALUES(8,9)",
        "INSERT INTO events(id) VALUES(NULL)",
        "INSERT INTO events VALUES(8,'US','oops')",
        "INSERT INTO events VALUES(8,'US')",
    ] {
        assert!(db.execute(sql, &[]).is_err(), "{sql}");
    }
    db.check().unwrap();
}
#[test]
fn update_delete_and_late_error_preserve_transaction_savepoint() {
    let f = Fixture::new();
    let mut db = setup(&f);
    db.execute("BEGIN TRANSACTION", &[]).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE events SET metric=? WHERE country=?",
            &[Value::Integer(40), Value::Text("US".into())]
        )
        .unwrap()
        .affected_rows,
        2
    );
    assert!(
        db.execute("UPDATE events SET id=99 WHERE id>0", &[])
            .is_err()
    );
    assert!(db.get_by_key("events", 99).unwrap().is_none());
    assert_eq!(
        db.execute("SELECT SUM(metric) FROM events", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(90)]]
    );
    assert_eq!(
        db.execute(
            "DELETE FROM events WHERE country IS NULL OR metric IS NULL",
            &[]
        )
        .unwrap()
        .affected_rows,
        2
    );
    db.execute("ROLLBACK", &[]).unwrap();
    assert_eq!(
        db.execute("SELECT COUNT(*),SUM(metric) FROM events", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(4), Value::Integer(40)]]
    );
    assert!(
        db.execute("UPDATE events SET metric='invalid' WHERE id<0", &[])
            .is_err()
    );
    assert!(
        db.execute("UPDATE events SET metric=1,metric=2", &[])
            .is_err()
    );
    db.check().unwrap();
}
#[test]
fn sql_automatically_selects_snapshot_with_covered_updates() {
    let f = Fixture::new();
    let mut db = setup(&f);
    db.refresh_column_snapshot("events").unwrap();
    assert!(matches!(
        db.execute("SELECT country,COUNT(*) FROM events GROUP BY country", &[])
            .unwrap()
            .access_path,
        Some(AccessPath::ColumnSnapshot { .. })
    ));
    db.execute("UPDATE events SET metric=99 WHERE id=1", &[])
        .unwrap();
    let updated = db.execute("SELECT SUM(metric) FROM events", &[]).unwrap();
    assert!(matches!(
        updated.access_path,
        Some(AccessPath::ColumnSnapshot { .. })
    ));
    assert_eq!(updated.rows, vec![vec![Value::Integer(129)]]);
    db.refresh_column_snapshot("events").unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(
        db.execute("SELECT SUM(metric) FROM events", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(129)]]
    );
    assert!(matches!(
        db.execute("SELECT * FROM events", &[]).unwrap().access_path,
        Some(AccessPath::ColumnSnapshot { .. })
    ));
    db.check().unwrap();
}
#[test]
fn identifiers_literals_and_table_primary_key() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.execute("CREATE TABLE \"Mixed\" (\"Id\" BIGINT, note TEXT, flag BOOLEAN, data BLOB, ratio DOUBLE PRECISION, PRIMARY KEY(\"Id\"))", &[]).unwrap();
    db.execute(
        "INSERT INTO \"Mixed\" VALUES (-9223372036854775808,'it''s 中文',true,X'00ff',-1.25e2)",
        &[],
    )
    .unwrap();
    let result = db
        .execute(
            "SELECT * FROM \"Mixed\" WHERE \"Id\"=-9223372036854775808",
            &[],
        )
        .unwrap();
    assert_eq!(
        result.rows[0],
        vec![
            Value::Integer(i64::MIN),
            Value::Text("it's 中文".into()),
            Value::Boolean(true),
            Value::Blob(vec![0, 255]),
            Value::Float(-125.0)
        ]
    );
    assert!(db.execute("SELECT * FROM Mixed", &[]).is_err());
    assert!(
        db.execute(
            "INSERT INTO \"Mixed\" (\"Id\") VALUES(9223372036854775808)",
            &[]
        )
        .is_err()
    );
    db.execute("CREATE TABLE FOO(id INT)", &[]).unwrap();
    db.execute("INSERT INTO foo VALUES(1)", &[]).unwrap();
    db.execute("CREATE TABLE IF NOT EXISTS foo(other TEXT)", &[])
        .unwrap();
    assert_eq!(db.tables().count(), 2);
    db.check().unwrap();
}
#[test]
fn unsupported_syntax_is_rejected_without_silent_semantic_loss() {
    let f = Fixture::new();
    let mut db = setup(&f);
    for sql in [
        "CREATE TEMP TABLE temp(id INT)",
        "CREATE TABLE v(id VARCHAR(2))",
        "SELECT * FROM events TABLESAMPLE BERNOULLI(10)",
        "SELECT * FROM events ORDER BY id WITH FILL",
        "SELECT * FROM events FOR UPDATE",
        "BEGIN ISOLATION LEVEL SERIALIZABLE",
        "COMMIT AND CHAIN",
        "ROLLBACK TO SAVEPOINT a",
        "SELECT * FROM events; DELETE FROM events",
        "SELECT * FROM events WHERE id=$1",
        "SELECT * FROM events LIMIT -1",
    ] {
        assert!(db.execute(sql, &[]).is_err(), "unexpectedly accepted {sql}");
    }
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM events", &[]).unwrap().rows,
        vec![vec![Value::Integer(4)]]
    );
    assert_eq!(db.tables().count(), 1);
}
#[test]
fn sql_input_parameters_depth_and_budget_are_bounded() {
    let f = Fixture::new();
    let mut db = setup(&f);
    assert!(db.execute("SELECT * FROM events WHERE id=?", &[]).is_err());
    assert!(db.execute("SELECT * FROM events", &[Value::Null]).is_err());
    assert!(
        db.execute(
            "SELECT * FROM events WHERE id=?",
            &[Value::Text("1".into())]
        )
        .is_err()
    );
    assert!(
        db.execute(
            "SELECT * FROM events WHERE metric=?",
            &[Value::Float(f64::NAN)]
        )
        .is_err()
    );
    assert!(db.execute(&" ".repeat(65_537), &[]).is_err());
    assert!(
        db.execute(
            &format!(
                "SELECT * FROM events WHERE {}id=1{}",
                "(".repeat(1000),
                ")".repeat(1000)
            ),
            &[]
        )
        .is_err()
    );
    assert!(
        db.execute(
            &format!(
                "SELECT * FROM events WHERE {}",
                vec!["id=1"; 500].join(" OR ")
            ),
            &[]
        )
        .is_err()
    );
    let small = QueryOptions {
        memory_budget: 4096,
        max_buffered_rows: 2,
    };
    assert_eq!(
        db.execute_with_options("SELECT id FROM events ORDER BY id DESC LIMIT 2", &[], small)
            .unwrap()
            .rows,
        vec![vec![Value::Integer(4)], vec![Value::Integer(3)]]
    );
    assert!(
        db.execute_with_options("SELECT * FROM events ORDER BY id", &[], small)
            .is_err()
    );
}
#[test]
fn update_and_delete_stream_across_heap_batches() {
    let f = Fixture::new();
    let mut db = setup(&f);
    db.begin().unwrap();
    for id in 5..2500 {
        db.insert(
            "events",
            &[
                Value::Integer(id),
                Value::Text("US".into()),
                Value::Integer(id),
            ],
        )
        .unwrap();
    }
    db.commit().unwrap();
    assert_eq!(
        db.execute("UPDATE events SET country='UZ',metric=7 WHERE id>=5", &[])
            .unwrap()
            .affected_rows,
        2495
    );
    assert_eq!(
        db.execute("DELETE FROM events WHERE metric=7 AND id>=1000", &[])
            .unwrap()
            .affected_rows,
        1500
    );
    assert_eq!(
        db.execute("SELECT COUNT(*),SUM(metric) FROM events", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(999), Value::Integer(7005)]]
    );
    db.check().unwrap();
}

#[test]
fn prepared_insert_reuses_syntax_with_owned_parameter_values() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let insert = db
        .prepare("INSERT INTO events(id,country) VALUES(?,?)")
        .unwrap();
    assert_eq!(insert.parameter_count(), 2);
    db.begin().unwrap();
    let mut nation = String::from("UZ");
    for id in 10..210 {
        assert_eq!(
            db.execute_prepared(&insert, &[Value::Integer(id), Value::Text(nation.clone())])
                .unwrap()
                .affected_rows,
            1
        );
    }
    nation.clear();
    assert!(
        db.execute_prepared(&insert, &[Value::Integer(999)])
            .is_err()
    );
    assert!(
        db.execute_prepared(&insert, &[Value::Integer(10), Value::Null])
            .is_err()
    );
    db.commit().unwrap();
    assert_eq!(
        db.execute("SELECT COUNT(*) FROM events", &[]).unwrap().rows,
        vec![vec![Value::Integer(204)]]
    );
    assert_eq!(
        db.get_by_key("events", 10).unwrap().unwrap()[1],
        Value::Text("UZ".into())
    );
    db.check().unwrap();
}

#[test]
fn prepared_queries_replan_for_snapshot_changes_and_rollback() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let query = db
        .prepare("SELECT COUNT(*),SUM(metric) FROM events WHERE id>=?")
        .unwrap();
    assert_eq!(
        db.execute_prepared(&query, &[Value::Integer(1)])
            .unwrap()
            .access_path,
        Some(AccessPath::PrimaryKeyRange {
            lower: Bound::Included(1),
            upper: Bound::Unbounded,
        })
    );
    db.refresh_column_snapshot("events").unwrap();
    assert!(matches!(
        db.execute_prepared(&query, &[Value::Integer(1)])
            .unwrap()
            .access_path,
        Some(AccessPath::ColumnSnapshot { .. })
    ));
    db.begin().unwrap();
    db.execute("INSERT INTO events VALUES (5,'UZ',5)", &[])
        .unwrap();
    let changed = db.execute_prepared(&query, &[Value::Integer(1)]).unwrap();
    assert!(matches!(
        changed.access_path,
        Some(AccessPath::ColumnSnapshot { .. })
    ));
    assert_eq!(
        changed.rows,
        vec![vec![Value::Integer(5), Value::Integer(45)]]
    );
    db.rollback().unwrap();
    assert!(matches!(
        db.execute_prepared(&query, &[Value::Integer(1)])
            .unwrap()
            .access_path,
        Some(AccessPath::ColumnSnapshot { .. })
    ));
    let tiny = QueryOptions {
        memory_budget: 1,
        max_buffered_rows: 1,
    };
    assert!(
        db.execute_prepared_with_options(&query, &[Value::Integer(1)], tiny)
            .is_err()
    );
    db.check().unwrap();
}

#[test]
fn prepared_syntax_is_connection_independent_and_errors_are_rebound() {
    let f = Fixture::new();
    let db = setup(&f);
    let statement = db.prepare("SELECT country FROM events WHERE id=?").unwrap();
    let literal = db
        .prepare("INSERT INTO events(id,country) VALUES(?, '?literal') -- ? comment")
        .unwrap();
    assert_eq!(literal.parameter_count(), 1);
    assert!(db.prepare("SELECT DISTINCT country FROM events").is_ok());
    assert!(
        db.prepare("SELECT * FROM events; DELETE FROM events")
            .is_err()
    );
    assert!(db.prepare("SELECT * FROM events WHERE id=$1").is_err());
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(
        db.execute_prepared(&statement, &[Value::Integer(1)])
            .unwrap()
            .rows,
        vec![vec![Value::Text("US".into())]]
    );
    let other = Fixture::new();
    let mut db2 = Database::create(&other.0).unwrap();
    assert!(
        db2.execute_prepared(&statement, &[Value::Integer(1)])
            .is_err()
    );
    db2.execute("CREATE TABLE events(id TEXT,country TEXT)", &[])
        .unwrap();
    assert!(
        db2.execute_prepared(&statement, &[Value::Integer(1)])
            .is_err()
    );
    db2.execute("INSERT INTO events VALUES('one','UZ')", &[])
        .unwrap();
    assert_eq!(
        db2.execute_prepared(&statement, &[Value::Text("one".into())])
            .unwrap()
            .rows,
        vec![vec![Value::Text("UZ".into())]]
    );
}

#[test]
fn prepared_logical_templates_bind_live_values_transactions_snapshots_and_other_databases() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let statement=db.prepare("SELECT metric,country FROM events WHERE (? = id) AND country <> ? AND metric >= ? ORDER BY metric DESC LIMIT 1").unwrap();
    let params = [
        Value::Integer(1),
        Value::Text("CN".into()),
        Value::Integer(0),
    ];
    assert_eq!(
        db.execute_prepared(&statement, &params).unwrap().rows,
        vec![vec![Value::Integer(10), Value::Text("US".into())]]
    );
    db.begin().unwrap();
    db.execute("UPDATE events SET metric=99 WHERE id=1", &[])
        .unwrap();
    assert_eq!(
        db.execute_prepared(&statement, &params).unwrap().rows[0][0],
        Value::Integer(99)
    );
    assert!(db.execute_prepared(&statement, &[]).is_err());
    assert!(db.in_transaction());
    db.rollback().unwrap();
    assert_eq!(
        db.execute_prepared(&statement, &params).unwrap().rows[0][0],
        Value::Integer(10)
    );
    db.refresh_column_snapshot("events").unwrap();
    db.execute("UPDATE events SET metric=88 WHERE id=1", &[])
        .unwrap();
    let expected = db.execute_prepared(&statement, &params).unwrap().rows;
    assert_eq!(expected[0][0], Value::Integer(88));
    let mut stream = db
        .stream_prepared(&statement, &params, opendb::StreamOptions::default())
        .unwrap();
    assert_eq!(stream.next_batch().unwrap().unwrap(), expected);
    assert!(stream.next_batch().unwrap().is_none());
    drop(stream);
    let other = Fixture::new();
    let mut second = Database::create(&other.0).unwrap();
    second
        .execute(
            "CREATE TABLE events(metric INTEGER,country TEXT,id BIGINT PRIMARY KEY)",
            &[],
        )
        .unwrap();
    second
        .execute("INSERT INTO events VALUES(123,'ZZ',1)", &[])
        .unwrap();
    assert_eq!(
        second.execute_prepared(&statement, &params).unwrap().rows,
        vec![vec![Value::Integer(123), Value::Text("ZZ".into())]]
    );
    second.close().unwrap();
    db.close().unwrap();
}

#[test]
fn prepared_template_null_nonfinite_wrong_types_and_parameter_counts_match_direct_sql() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let sql = "SELECT id FROM events WHERE metric >= ? AND country = ? ORDER BY id";
    let statement = db.prepare(sql).unwrap();
    for parameters in [
        vec![Value::Integer(0), Value::Null],
        vec![Value::Integer(11), Value::Text("US".into())],
        vec![Value::Float(f64::NAN), Value::Text("US".into())],
        vec![Value::Text("wrong".into()), Value::Text("US".into())],
        vec![],
        vec![Value::Integer(0), Value::Null, Value::Null],
    ] {
        let direct = db.execute(sql, &parameters);
        let prepared = db.execute_prepared(&statement, &parameters);
        match (direct, prepared) {
            (Ok(a), Ok(b)) => assert_eq!(a.rows, b.rows),
            (Err(_), Err(_)) => {}
            _ => panic!("prepared/direct mismatch"),
        }
    }
    db.close().unwrap();
}

#[test]
fn borrowed_prepared_point_matches_general_planner_shapes_budgets_and_live_transactions() {
    let f = Fixture::new();
    let mut db = setup(&f);
    for sql in [
        "SELECT metric,country FROM events WHERE id=?",
        "SELECT country,metric,country FROM events WHERE ?=id",
        "SELECT metric AS value FROM events WHERE id=?",
        "SELECT metric,country FROM events WHERE id=1",
    ] {
        let statement = db.prepare(sql).unwrap();
        for key in [
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(999),
            Value::Null,
            Value::Text("wrong".into()),
        ] {
            let parameters = if statement.parameter_count() == 0 {
                vec![]
            } else {
                vec![key]
            };
            for options in [
                QueryOptions::default(),
                QueryOptions {
                    memory_budget: 1,
                    max_buffered_rows: 100,
                },
                QueryOptions {
                    memory_budget: 0,
                    max_buffered_rows: 1,
                },
                QueryOptions {
                    memory_budget: 10000,
                    max_buffered_rows: 0,
                },
            ] {
                let direct = db.execute_with_options(sql, &parameters, options);
                let fast = db.execute_prepared_with_options(&statement, &parameters, options);
                match (direct, fast) {
                    (Ok(a), Ok(b)) => {
                        assert_eq!(a.rows, b.rows);
                        assert_eq!(a.columns, b.columns);
                        assert_eq!(a.access_path, b.access_path);
                    }
                    (Err(_), Err(_)) => {}
                    _ => panic!("point fast/general mismatch"),
                }
            }
        }
    }
    let statement = db
        .prepare("SELECT metric,country FROM events WHERE id=?")
        .unwrap();
    let args = [Value::Integer(1)];
    db.refresh_column_snapshot("events").unwrap();
    db.begin().unwrap();
    db.execute("UPDATE events SET metric=91 WHERE id=1", &[])
        .unwrap();
    assert_eq!(
        db.execute_prepared(&statement, &args).unwrap().rows[0][0],
        Value::Integer(91)
    );
    db.rollback().unwrap();
    assert_eq!(
        db.execute_prepared(&statement, &args).unwrap().rows[0][0],
        Value::Integer(10)
    );
    db.execute("UPDATE events SET metric=92 WHERE id=1", &[])
        .unwrap();
    assert_eq!(
        db.execute_prepared(&statement, &args).unwrap().rows[0][0],
        Value::Integer(92)
    );
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(
        db.execute_prepared(&statement, &args).unwrap().rows[0][0],
        Value::Integer(92)
    );
    db.close().unwrap();
    let g = Fixture::new();
    let mut other = Database::create(&g.0).unwrap();
    other
        .execute(
            "CREATE TABLE events(metric INTEGER,country TEXT,id BIGINT PRIMARY KEY)",
            &[],
        )
        .unwrap();
    other
        .execute("INSERT INTO events VALUES(123,'other',1)", &[])
        .unwrap();
    assert_eq!(
        other.execute_prepared(&statement, &args).unwrap().rows,
        vec![vec![Value::Integer(123), Value::Text("other".into())]]
    );
    other.close().unwrap();
}

#[test]
fn borrowed_prepared_point_rejects_valid_crc_wrong_records_and_off_path_index_damage() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let statement = db.prepare("SELECT metric FROM events WHERE id=?").unwrap();
    let anchor = db
        .tables()
        .find(|table| table.schema.name == "events")
        .unwrap()
        .primary_key
        .as_ref()
        .unwrap()
        .anchor;
    let root = db.read_page(anchor).unwrap();
    let page_id = u64::from_le_bytes(root.payload[4..12].try_into().unwrap());
    let original = db.read_page(page_id).unwrap();
    assert_eq!(original.kind, 3);
    let mut wrong = original.clone();
    let second = wrong.payload[32 + 24 + 8..32 + 24 + 24].to_vec();
    wrong.payload[32 + 8..32 + 24].copy_from_slice(&second);
    // Public page writes persist fresh CRCs; these are logical index corruptions.
    db.write_page(&wrong).unwrap();
    assert!(
        db.execute_prepared(&statement, &[Value::Integer(1)])
            .is_err()
    );
    db.write_page(&original).unwrap();
    let mut off_path = original.clone();
    off_path.payload[32 + 24 + 22] = 1;
    db.write_page(&off_path).unwrap();
    assert!(
        db.execute_prepared(&statement, &[Value::Integer(1)])
            .is_err()
    );
    db.write_page(&original).unwrap();
    assert_eq!(
        db.execute_prepared(&statement, &[Value::Integer(1)])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(10)]]
    );
    db.close().unwrap();
}

#[test]
fn prepared_insert_templates_preserve_statement_atomicity_rollback_and_current_column_mapping() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let statement = db
        .prepare("INSERT INTO events(id,country,metric) VALUES(?,?,?),(?,?,?)")
        .unwrap();
    let args = |a, b| {
        vec![
            Value::Integer(a),
            Value::Text("US".into()),
            Value::Integer(7),
            Value::Integer(b),
            Value::Null,
            Value::Integer(8),
        ]
    };
    assert!(db.execute_prepared(&statement, &args(10, 1)).is_err());
    assert!(
        db.execute("SELECT id FROM events WHERE id=10", &[])
            .unwrap()
            .rows
            .is_empty()
    );
    db.execute_prepared(&statement, &args(10, 11)).unwrap();
    db.begin().unwrap();
    db.execute_prepared(&statement, &args(12, 13)).unwrap();
    assert!(db.execute_prepared(&statement, &args(14, 1)).is_err());
    assert!(db.in_transaction());
    assert!(
        db.execute("SELECT id FROM events WHERE id=14", &[])
            .unwrap()
            .rows
            .is_empty()
    );
    assert_eq!(
        db.execute("SELECT id FROM events WHERE id=12", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(12)]]
    );
    db.rollback().unwrap();
    assert!(
        db.execute("SELECT id FROM events WHERE id=12", &[])
            .unwrap()
            .rows
            .is_empty()
    );
    db.close().unwrap();
    let other = Fixture::new();
    let mut second = Database::create(&other.0).unwrap();
    second
        .execute(
            "CREATE TABLE events(metric INTEGER,id BIGINT PRIMARY KEY,country TEXT)",
            &[],
        )
        .unwrap();
    second.execute_prepared(&statement, &args(10, 11)).unwrap();
    assert_eq!(
        second
            .execute("SELECT country,metric FROM events WHERE id=10", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Text("US".into()), Value::Integer(7)]]
    );
    second.close().unwrap();
}

#[test]
fn borrowed_prepared_values_preserve_statement_savepoints_rollback_and_owned_storage() {
    let f = Fixture::new();
    let mut db = setup(&f);
    db.refresh_column_snapshot("events").unwrap();
    let stmt = db
        .prepare("INSERT INTO events VALUES(?,?,?),(?,?,?)")
        .unwrap();
    let args = |a, b| {
        vec![
            Value::Integer(a),
            Value::Text("网站".repeat(100)),
            Value::Integer(7),
            Value::Integer(b),
            Value::Null,
            Value::Null,
        ]
    };
    db.begin().unwrap();
    db.execute("INSERT INTO events VALUES(5,'prior',1)", &[])
        .unwrap();
    assert!(db.execute_prepared(&stmt, &args(10, 1)).is_err());
    assert!(
        db.execute("SELECT id FROM events WHERE id=10", &[])
            .unwrap()
            .rows
            .is_empty()
    );
    assert_eq!(
        db.execute("SELECT id FROM events WHERE id=5", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(5)]]
    );
    let mut values = args(10, 11);
    db.execute_prepared(&stmt, &values).unwrap();
    values[1] = Value::Text("changed".into());
    assert_eq!(
        db.execute("SELECT country FROM events WHERE id=10", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Text("网站".repeat(100))]]
    );
    db.rollback().unwrap();
    assert!(
        db.execute("SELECT id FROM events WHERE id=10", &[])
            .unwrap()
            .rows
            .is_empty()
    );
    db.execute_prepared(&stmt, &args(10, 11)).unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(
        db.execute("SELECT id FROM events WHERE id>=10 ORDER BY id", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(10)], vec![Value::Integer(11)]]
    );
    db.close().unwrap();
}

#[test]
fn native_mutations_freeze_index_targets_and_stream_broad_ranges() {
    let f = Fixture::new();
    let mut db = setup(&f);
    let update = db
        .prepare("UPDATE events SET id=42 WHERE id IN (?,?,?,NULL)")
        .unwrap();
    assert_eq!(
        db.execute_prepared(
            &update,
            &[Value::Integer(1), Value::Integer(42), Value::Integer(1)]
        )
        .unwrap()
        .affected_rows,
        1
    );
    assert_eq!(
        db.execute("DELETE FROM events WHERE id>=40 AND id<45", &[])
            .unwrap()
            .affected_rows,
        1
    );
    let tiny = opendb::QueryOptions {
        memory_budget: 1,
        max_buffered_rows: 1,
    };
    assert_eq!(
        db.execute_with_options(
            "UPDATE events SET metric=0 WHERE id BETWEEN 2 AND 4",
            &[],
            tiny
        )
        .unwrap()
        .affected_rows,
        3
    );
    assert_eq!(
        db.execute("SELECT count(*) FROM events WHERE metric=0", &[])
            .unwrap()
            .rows,
        vec![vec![Value::Integer(3)]]
    );
    db.check().unwrap();
}
