//! SIGKILL driver companion: no crash controls in the production storage path.
use opendb::{AccessPath, Database, Error, Result, Value};
use std::{
    io::{self, Write},
    path::Path,
};
fn require(ok: bool, message: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::Corrupt(message.into()))
    }
}
fn gate(phase: &str, txn: i64) -> Result<()> {
    println!("PHASE {phase} {txn}");
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    require(line.trim() == "go", "driver gate closed")
}
fn initialize(path: &Path) -> Result<()> {
    let mut db = Database::create(path)?;
    db.execute(
        "CREATE TABLE events(id BIGINT PRIMARY KEY, metric BIGINT)",
        &[],
    )?;
    db.execute("CREATE TABLE state(id BIGINT PRIMARY KEY, txn BIGINT)", &[])?;
    db.insert_batch(
        "events",
        &(0..1024)
            .map(|id| vec![Value::Integer(id), Value::Integer(0)])
            .collect::<Vec<_>>(),
    )?;
    db.insert("state", &[Value::Integer(0), Value::Integer(0)])?;
    db.refresh_column_snapshot("events")?;
    db.close()
}
fn produce(path: &Path) -> Result<()> {
    let mut db = Database::open(path)?;
    for txn in 1..=8 {
        gate("mutate", txn)?;
        db.begin()?;
        for key in 0..64 {
            db.execute(
                "UPDATE events SET metric=? WHERE id=?",
                &[Value::Integer(txn), Value::Integer(key)],
            )?;
        }
        // Key edits, tombstones and append-tail changes share the marker commit.
        db.execute(
            "UPDATE events SET id=? WHERE id=?",
            &[
                Value::Integer(20000 + txn),
                Value::Integer(if txn == 1 { 64 } else { 20000 + txn - 1 }),
            ],
        )?;
        db.execute(
            "DELETE FROM events WHERE id=?",
            &[Value::Integer(128 + txn - 1)],
        )?;
        db.insert(
            "events",
            &[Value::Integer(10000 + txn), Value::Integer(txn)],
        )?;
        db.execute("UPDATE state SET txn=? WHERE id=0", &[Value::Integer(txn)])?;
        if txn % 3 == 0 {
            gate("refresh", txn)?;
            db.refresh_column_snapshot("events")?;
        }
        gate("commit", txn)?;
        db.commit()?;
        println!("ACK {txn}");
        io::stdout().flush()?;
        gate("after_ack", txn)?;
        if txn % 4 == 0 {
            gate("checkpoint", txn)?;
            db.checkpoint()?;
        }
    }
    db.close()
}
fn verify(path: &Path) -> Result<()> {
    let mut observed = None;
    for _ in 0..2 {
        let mut db = Database::open(path)?;
        let marker = db
            .get_by_key("state", 0)?
            .ok_or_else(|| Error::Corrupt("missing marker".into()))?;
        let Value::Integer(txn) = marker[1] else {
            return Err(Error::Corrupt("marker type".into()));
        };
        require((0..=8).contains(&txn), "marker outside range")?;
        if let Some(before) = observed {
            require(before == txn, "recovery is not idempotent")?;
        }
        observed = Some(txn);
        let expected: Vec<_> = (0..1024)
            .filter(|id| !(128..128 + txn).contains(id))
            .map(|id| {
                let key = if id == 64 && txn > 0 { 20000 + txn } else { id };
                vec![
                    Value::Integer(key),
                    Value::Integer(if id < 64 { txn } else { 0 }),
                ]
            })
            .chain((1..=txn).map(|t| vec![Value::Integer(10000 + t), Value::Integer(t)]))
            .collect();
        let heap: Vec<_> = db.scan("events")?.into_iter().map(|(_, row)| row).collect();
        require(
            heap == expected,
            "partial update/delete/key edit/append transaction",
        )?;
        let merged = db.execute("SELECT * FROM events", &[])?;
        require(
            matches!(merged.access_path, Some(AccessPath::ColumnSnapshot { .. })),
            "lost covered snapshot",
        )?;
        require(
            merged.rows == expected,
            "merged snapshot differs from oracle",
        )?;
        for row in &expected {
            let Value::Integer(key) = row[0] else {
                unreachable!()
            };
            require(
                db.get_by_key("events", key)?.as_ref() == Some(row),
                "primary index differs",
            )?;
        }
        db.check()?;
        db.close()?;
    }
    println!("STATE {}", observed.unwrap());
    Ok(())
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    require(
        args.len() == 2,
        "usage: overlay_crash <init|produce|verify> <file>",
    )?;
    let path = Path::new(&args[1]);
    match args[0].to_str() {
        Some("init") => initialize(path),
        Some("produce") => produce(path),
        Some("verify") => verify(path),
        _ => Err(Error::Invalid("unknown command".into())),
    }
}
