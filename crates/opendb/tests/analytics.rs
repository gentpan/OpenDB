use opendb::{Aggregate, Column, Compare, DataType, Database, Predicate, Schema, Value};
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
            "opendb-analytics-{}-{}.odb",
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

#[test]
fn streaming_batches_match_reference_and_see_transaction_changes() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.begin().unwrap();
    db.create_table(Schema {
        name: "events".into(),
        columns: vec![
            Column {
                name: "group".into(),
                data_type: DataType::Text,
                nullable: true,
            },
            Column {
                name: "metric".into(),
                data_type: DataType::Integer,
                nullable: true,
            },
        ],
    })
    .unwrap();
    let mut count = [0i64; 3];
    let mut nonnull = [0i64; 3];
    let mut sum = [0i64; 3];
    for i in 0..3000 {
        let group = i % 3;
        let metric = if i % 7 == 0 {
            Value::Null
        } else {
            Value::Integer(i % 10)
        };
        db.insert(
            "events",
            &[Value::Text(format!("g{group}")), metric.clone()],
        )
        .unwrap();
        if let Value::Integer(value) = metric
            && value >= 4
        {
            count[group as usize] += 1;
            nonnull[group as usize] += 1;
            sum[group as usize] += value;
        }
    }
    let filter = Predicate::Compare {
        column: 1,
        op: Compare::GtEq,
        value: Value::Integer(4),
    };
    let specs = vec![
        Aggregate::CountStar,
        Aggregate::Count { column: 1 },
        Aggregate::SumInteger { column: 1 },
    ];
    let expected: Vec<_> = (0..3)
        .map(|i| {
            vec![
                Value::Text(format!("g{i}")),
                Value::Integer(count[i]),
                Value::Integer(nonnull[i]),
                Value::Integer(sum[i]),
            ]
        })
        .collect();
    assert_eq!(
        db.aggregate_table("events", vec![0], specs.clone(), Some(&filter), 65536)
            .unwrap(),
        expected
    );
    db.commit().unwrap();
    db.close().unwrap();
    let mut db = Database::open(&f.0).unwrap();
    assert_eq!(
        db.aggregate_table("events", vec![0], specs, Some(&filter), 65536)
            .unwrap(),
        expected
    );
}

#[test]
fn empty_table_still_validates_aggregate_and_filter_columns() {
    let f = Fixture::new();
    let mut db = Database::create(&f.0).unwrap();
    db.create_table(Schema {
        name: "empty".into(),
        columns: vec![Column {
            name: "id".into(),
            data_type: DataType::Integer,
            nullable: true,
        }],
    })
    .unwrap();
    assert_eq!(
        db.aggregate_table(
            "empty",
            vec![],
            vec![Aggregate::CountStar, Aggregate::SumInteger { column: 0 }],
            None,
            4096
        )
        .unwrap(),
        vec![vec![Value::Integer(0), Value::Null]]
    );
    assert!(
        db.aggregate_table("empty", vec![9], vec![Aggregate::CountStar], None, 4096)
            .is_err()
    );
    let filter = Predicate::IsNull {
        column: 9,
        negated: false,
    };
    assert!(
        db.aggregate_table(
            "empty",
            vec![],
            vec![Aggregate::CountStar],
            Some(&filter),
            4096
        )
        .is_err()
    );
}
