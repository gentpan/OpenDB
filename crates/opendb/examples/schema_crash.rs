//! Process-interruption acceptance for SQL metadata, migration and row commits.
use opendb::{Database, Error, Result, Value};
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
fn scalar(db: &mut Database, sql: &str) -> Result<i64> {
    match db.execute(sql, &[])?.rows.first().and_then(|r| r.first()) {
        Some(Value::Integer(n)) => Ok(*n),
        _ => Err(Error::Corrupt("integer crash oracle".into())),
    }
}
fn produce(path: &Path) -> Result<()> {
    let mut db = Database::create(path)?;
    db.execute(
        "CREATE TABLE sites(id INTEGER PRIMARY KEY CHECK(id=1))",
        &[],
    )?;
    db.execute("CREATE TABLE records(id INTEGER PRIMARY KEY AUTOINCREMENT,site_id INTEGER NOT NULL REFERENCES sites(id) ON DELETE CASCADE,label TEXT NOT NULL UNIQUE)",&[])?;
    db.execute(
        "CREATE TABLE settings(key TEXT PRIMARY KEY,value INTEGER NOT NULL DEFAULT 0)",
        &[],
    )?;
    db.execute("CREATE INDEX records_site_id ON records(site_id,id)", &[])?;
    db.execute(
        "CREATE UNIQUE INDEX records_partial ON records(site_id,label) WHERE label<>''",
        &[],
    )?;
    db.execute("INSERT INTO sites VALUES(1)", &[])?;
    db.execute("INSERT INTO settings(key) VALUES('last')", &[])?;
    println!("READY");
    io::stdout().flush()?;
    let mut readers = Vec::new();
    for i in 1..=100000i64 {
        if i % 3 == 0 {
            readers.push((i - 1, db.read_snapshot()?));
            if readers.len() > 3 {
                readers.remove(0);
            }
        }
        db.begin()?;
        if i == 4 {
            db.execute(
                "ALTER TABLE records ADD COLUMN extra INTEGER NOT NULL DEFAULT 7",
                &[],
            )?;
        }
        let row = db.execute(
            "INSERT INTO records(site_id,label) VALUES(1,?) RETURNING id",
            &[Value::Text(format!("record-{i}-{}", "x".repeat(9000)))],
        )?;
        require(
            row.rows == vec![vec![Value::Integer(i)]],
            "sequence before interruption",
        )?;
        db.execute("INSERT INTO settings VALUES('last',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",&[Value::Integer(i)])?;
        db.commit()?;
        for (count, reader) in &mut readers {
            require(
                scalar(reader, "SELECT count(*) FROM records")? == *count,
                "read view changed during writer commit",
            )?;
        }
        println!("COMMIT {i}");
        io::stdout().flush()?;
    }
    Ok(())
}
fn verify(path: &Path, ack: i64) -> Result<()> {
    let mut db = Database::open(path)?;
    db.check()?;
    let count = scalar(&mut db, "SELECT count(*) FROM records")?;
    require(count >= ack, "acknowledged commit was lost")?;
    require(
        scalar(&mut db, "SELECT COALESCE(max(id),0) FROM records")? == count,
        "partial records commit",
    )?;
    require(
        scalar(&mut db, "SELECT value FROM settings WHERE key='last'")? == count,
        "partial settings/row commit",
    )?;
    if count >= 4 {
        require(
            scalar(&mut db, "SELECT count(*) FROM records WHERE extra=7")? == count,
            "migration and rows were not atomic",
        )?;
    } else {
        require(
            db.execute("SELECT extra FROM records", &[]).is_err(),
            "uncommitted migration survived",
        )?;
    }
    let next = db.execute(
        "INSERT INTO records(site_id,label) VALUES(1,'after-recovery') RETURNING id",
        &[],
    )?;
    require(
        next.rows == vec![vec![Value::Integer(count + 1)]],
        "sequence watermark recovery",
    )?;
    db.execute("DELETE FROM sites WHERE id=1", &[])?;
    require(
        scalar(&mut db, "SELECT count(*) FROM records")? == 0,
        "recovered cascade constraint",
    )?;
    db.check()?;
    db.close()?;
    println!("PASS {count}");
    Ok(())
}
fn main() -> Result<()> {
    let args = std::env::args().collect::<Vec<_>>();
    require(
        args.len() >= 3,
        "schema_crash <produce|verify> <path> [ack]",
    )?;
    match args[1].as_str() {
        "produce" => produce(Path::new(&args[2])),
        "verify" => verify(
            Path::new(&args[2]),
            args.get(3).and_then(|s| s.parse().ok()).unwrap_or(0),
        ),
        _ => Err(Error::Invalid("unknown action".into())),
    }
}
