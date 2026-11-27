//! Real-process crash workload. The driver SIGKILLs this executable during commits.
use opendb::{
    AccessPath, Aggregate, Column, ColumnSegment, DataType, Database, Error, Query, RecordId,
    Result, Schema, Value,
};
use std::{
    collections::BTreeMap,
    io::{self, Write},
    path::Path,
};

fn schema(name: &str, columns: &[(&str, DataType)]) -> Schema {
    Schema {
        name: name.into(),
        columns: columns
            .iter()
            .map(|(name, ty)| Column {
                name: (*name).into(),
                data_type: *ty,
                nullable: false,
            })
            .collect(),
    }
}
fn event(txn: i64, index: i64, batch: i64) -> Vec<Value> {
    vec![
        Value::Integer((txn - 1) * batch + index),
        Value::Integer(txn),
        Value::Text(format!("txn={txn};event={index};{}", "x".repeat(128))),
    ]
}
fn integer(values: &[Value], column: usize) -> Result<i64> {
    match values.get(column) {
        Some(Value::Integer(value)) => Ok(*value),
        _ => Err(Error::Corrupt(
            "crash workload integer type mismatch".into(),
        )),
    }
}
fn require(condition: bool, message: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(Error::Corrupt(message.into()))
    }
}

fn produce(path: &Path, batch: i64) -> Result<()> {
    let mut db = Database::create(path)?;
    db.begin()?;
    db.create_table_with_primary_key(
        schema(
            "commits",
            &[
                ("id", DataType::Integer),
                ("expected", DataType::Integer),
                ("anchor", DataType::Integer),
            ],
        ),
        "id",
    )?;
    db.create_table_with_primary_key(
        schema(
            "events",
            &[
                ("id", DataType::Integer),
                ("txn", DataType::Integer),
                ("payload", DataType::Text),
            ],
        ),
        "id",
    )?;
    db.create_table_with_primary_key(
        schema(
            "summary",
            &[("id", DataType::Integer), ("total", DataType::Integer)],
        ),
        "id",
    )?;
    db.execute("INSERT INTO summary VALUES (0,0)", &[])?;
    db.commit()?;
    println!("READY");
    io::stdout().flush()?;
    let insert = db.prepare("INSERT INTO events VALUES (?,?,?)")?;
    for txn in 1..=100 {
        db.execute("BEGIN", &[])?;
        let rows: Vec<_> = (0..batch).map(|index| event(txn, index, batch)).collect();
        for row in &rows {
            db.execute_prepared(&insert, row)?;
        }
        let segment = db.write_column_segment("events", &rows)?;
        let anchor = i64::try_from(segment.anchor)
            .map_err(|_| Error::Invalid("anchor exceeds workload integer range".into()))?;
        db.insert(
            "commits",
            &[
                Value::Integer(txn),
                Value::Integer(batch),
                Value::Integer(anchor),
            ],
        )?;
        db.execute(
            "UPDATE summary SET total=? WHERE id=0",
            &[Value::Integer(txn * batch)],
        )?;
        // Publish a complete analytical snapshot in the SAME commit as its rows,
        // primary keys, marker and summary update.
        db.refresh_column_snapshot("events")?;
        db.execute("COMMIT", &[])?;
        // The acknowledgment is emitted only AFTER commit returns success.
        println!("ACK {txn}");
        io::stdout().flush()?;
    }
    db.close()
}

fn verify(path: &Path, batch: i64) -> Result<()> {
    // Recovery must be stable on repeated opens, not merely on the first replay.
    for _ in 0..2 {
        let mut db = Database::open(path)?;
        db.check()?;
        db.close()?;
    }
    let mut db = Database::open(path)?;
    let commits: BTreeMap<_, _> = db
        .scan("commits")?
        .into_iter()
        .map(|(_, row)| Ok((integer(&row, 0)?, row)))
        .collect::<Result<_>>()?;
    let count = commits.len() as i64;
    let plan = db.plan_query(&Query::new("events"), &[])?;
    if count > 0 {
        require(
            matches!(plan.access_path, AccessPath::ColumnSnapshot { .. }),
            "latest committed snapshot was not published atomically",
        )?;
    }
    require(
        db.aggregate_table("events", vec![], vec![Aggregate::CountStar], None, 65536)?
            == vec![vec![Value::Integer(count * batch)]],
        "automatic analytical snapshot does not cover the committed event prefix",
    )?;
    let sql_count = db.execute("SELECT COUNT(*) FROM events", &[])?;
    require(
        sql_count.rows == vec![vec![Value::Integer(count * batch)]],
        "SQL recovered snapshot count differs",
    )?;
    if count > 0 {
        require(
            matches!(
                sql_count.access_path,
                Some(AccessPath::ColumnSnapshot { .. })
            ),
            "SQL did not select recovered snapshot",
        )?;
    }
    let table_id = db
        .tables()
        .find(|table| table.schema.name == "events")
        .expect("fixture table exists")
        .id;
    for txn in 1..=count {
        let row = commits
            .get(&txn)
            .ok_or_else(|| Error::Corrupt("committed transaction IDs have a gap".into()))?;
        require(integer(row, 1)? == batch, "marker row batch size changed")?;
        let anchor = u64::try_from(integer(row, 2)?)
            .map_err(|_| Error::Corrupt("negative column anchor".into()))?;
        let segment = db.read_column_segment("events", ColumnSegment { anchor, table_id })?;
        require(
            segment.row_count() as i64 == batch,
            "partial column segment commit",
        )?;
        for index in 0..batch {
            require(
                segment.row(index as usize)? == event(txn, index, batch),
                "column snapshot differs from expected transaction",
            )?;
        }
    }
    let events: Vec<(RecordId, Vec<Value>)> = db.scan("events")?;
    require(
        events.len() as i64 == count * batch,
        "partial event or marker commit",
    )?;
    for (_, row) in events {
        let key = integer(&row, 0)?;
        let txn = key / batch + 1;
        require(
            key >= 0 && key < count * batch && row == event(txn, key % batch, batch),
            "event payload or transaction mismatch",
        )?;
        require(
            db.get_by_key("events", key)? == Some(row),
            "primary key and heap disagree",
        )?;
    }
    require(
        db.get_by_key("summary", 0)?
            == Some(vec![Value::Integer(0), Value::Integer(count * batch)]),
        "summary update was not atomic with event inserts",
    )?;
    db.check()?;
    db.close()?;
    println!("STATE {count} {}", count * batch);
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 3 {
        return Err(Error::Invalid(
            "usage: crash_workload <produce|verify> <path> <batch>".into(),
        ));
    }
    let batch: i64 = args[2]
        .to_str()
        .and_then(|text| text.parse().ok())
        .filter(|n| (1..=256).contains(n))
        .ok_or_else(|| Error::Invalid("batch must be 1..256".into()))?;
    match args[0].to_str() {
        Some("produce") => produce(Path::new(&args[1]), batch),
        Some("verify") => verify(Path::new(&args[1]), batch),
        _ => Err(Error::Invalid("unknown workload command".into())),
    }
}
