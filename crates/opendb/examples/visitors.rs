use opendb::{Column, DataType, Database, Result, Schema, Value};

fn main() -> Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .unwrap_or_else(|| "visitors.odb".into());
    let mut db = Database::create(&path)?;
    db.create_table(Schema {
        name: "visitors".into(),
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
    })?;
    for (id, country) in ["US", "CN", "UZ"].iter().enumerate() {
        db.insert(
            "visitors",
            &[Value::Integer(id as i64), Value::Text((*country).into())],
        )?;
    }
    db.sync()?;
    drop(db);
    let mut db = Database::open(path)?;
    for (id, values) in db.scan("visitors")? {
        println!("{id:?}: {values:?}");
    }
    println!("Integrity check: {} pages", db.check()?);
    Ok(())
}
