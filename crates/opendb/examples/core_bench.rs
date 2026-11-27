//! Reproducible local OpenDB-only workload. Not a cross-engine performance ranking.
use opendb::{Aggregate, Column, DataType, Database, Error, Result, Schema, Value};
use std::{path::Path, time::Instant};

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 2 {
        return Err(Error::Invalid(
            "usage: core_bench <new-file.odb> <rows>".into(),
        ));
    }
    let rows: i64 = args[1]
        .to_str()
        .and_then(|value| value.parse().ok())
        .filter(|rows| *rows > 0)
        .ok_or_else(|| Error::Invalid("positive row count required".into()))?;
    let path = Path::new(&args[0]);
    let mut db = Database::create(path)?;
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
                    nullable: false,
                },
            ],
        },
        "id",
    )?;
    let countries = ["US", "CN", "DE", "UZ"];
    let start = Instant::now();
    for base in (0..rows).step_by(1000) {
        db.begin()?;
        for id in base..(base + 1000).min(rows) {
            db.insert(
                "events",
                &[
                    Value::Integer(id),
                    Value::Integer(id % 5),
                    Value::Text(countries[id as usize % 4].into()),
                ],
            )?;
        }
        db.commit()?;
    }
    let insert_seconds = start.elapsed().as_secs_f64();
    let start = Instant::now();
    for probe in 0..1000 {
        let key = (probe * 17) % rows;
        let row = db
            .get_by_key("events", key)?
            .ok_or_else(|| Error::Corrupt("benchmark lookup is missing".into()))?;
        if row
            != vec![
                Value::Integer(key),
                Value::Integer(key % 5),
                Value::Text(countries[key as usize % 4].into()),
            ]
        {
            return Err(Error::Corrupt("benchmark lookup result mismatch".into()));
        }
    }
    let lookup_seconds = start.elapsed().as_secs_f64();
    let start = Instant::now();
    for _ in 0..3 {
        let grouped =
            db.aggregate_table("events", vec![2], vec![Aggregate::CountStar], None, 1 << 20)?;
        let total: i64 = grouped
            .iter()
            .map(|row| {
                if let Value::Integer(count) = row[1] {
                    count
                } else {
                    0
                }
            })
            .sum();
        if total != rows {
            return Err(Error::Corrupt(
                "benchmark aggregation result mismatch".into(),
            ));
        }
    }
    let aggregate_seconds = start.elapsed().as_secs_f64();
    let pages = db.info().page_count;
    db.close()?;
    let bytes = std::fs::metadata(path)?.len();
    println!(
        "{{\"engine\":\"OpenDB\",\"rows\":{rows},\"batch_rows\":1000,\"lookups\":1000,\"aggregate_repeats\":3,\"insert_seconds\":{insert_seconds},\"lookup_seconds\":{lookup_seconds},\"aggregate_seconds\":{aggregate_seconds},\"pages\":{pages},\"file_bytes\":{bytes}}}"
    );
    Ok(())
}
