use opendb::{Database, Error, Result, StatementResult, StreamOptions, Value};
use std::io::{Read, Write};

const USAGE: &str = "usage: opendb <create|info|check|checkpoint> <file.odb> | opendb backup <source.odb> <target.odb> | opendb <sql|stream> <file.odb> <SQL|-> [--spill (stream only)]";
const VERSION: &str = env!("CARGO_PKG_VERSION");
const HELP: &str = "\
An embedded SQL database

Commands:
  create <file.odb>                      Create a database file
  sql <file.odb> <SQL|->                  Run one statement and print JSON
  stream <file.odb> <SQL|-> [--spill]      Stream a SELECT as newline-delimited JSON
  info <file.odb>                        Show database metadata
  check <file.odb>                       Verify database integrity
  checkpoint <file.odb>                  Checkpoint committed writes
  backup <source.odb> <target.odb>        Create a consistent backup

Use - as the SQL argument to read a statement from standard input.
Use --version to print the OpenDB version.";

fn json_string(value: &str) -> String {
    let mut out = String::from("\"");
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c < '\u{20}' => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
fn json_value(value: &Value) -> Result<String> {
    Ok(match value {
        Value::Null => "null".into(),
        Value::Integer(v) => v.to_string(),
        Value::Boolean(v) => v.to_string(),
        Value::Float(v) if v.is_finite() => format!("{v:?}"),
        Value::Float(_) => return Err(Error::Unsupported("nonfinite JSON result".into())),
        Value::Text(v) => json_string(v),
        Value::Blob(v) => format!(
            "{{\"blob\":\"{}\"}}",
            v.iter().map(|b| format!("{b:02x}")).collect::<String>()
        ),
    })
}
fn json_result(result: &StatementResult) -> Result<String> {
    let columns = result
        .columns
        .iter()
        .map(|c| json_string(&c.name))
        .collect::<Vec<_>>()
        .join(",");
    let rows = json_rows(&result.rows)?;
    Ok(format!(
        "{{\"columns\":[{columns}],\"rows\":[{rows}],\"affected_rows\":{}}}",
        result.affected_rows
    ))
}
fn json_rows(rows: &[Vec<Value>]) -> Result<String> {
    Ok(rows
        .iter()
        .map(|row| {
            Ok(format!(
                "[{}]",
                row.iter()
                    .map(json_value)
                    .collect::<Result<Vec<_>>>()?
                    .join(",")
            ))
        })
        .collect::<Result<Vec<_>>>()?
        .join(","))
}

fn run() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let command = args.next();
    let path = args.next();
    if path.is_none() {
        match command.as_deref().and_then(|arg| arg.to_str()) {
            Some("-h" | "--help") => {
                println!("OpenDB {VERSION}\n{HELP}");
                return Ok(());
            }
            Some("-V" | "--version") => {
                println!("opendb {VERSION}");
                return Ok(());
            }
            _ => {}
        }
    }
    let argument = if command
        .as_ref()
        .and_then(|c| c.to_str())
        .is_some_and(|c| matches!(c, "sql" | "stream" | "backup"))
    {
        args.next()
    } else {
        None
    };
    let extra = args.next();
    let spilling = command.as_deref() == Some(std::ffi::OsStr::new("stream"))
        && extra.as_deref() == Some(std::ffi::OsStr::new("--spill"));
    if extra.is_some() && !spilling || args.next().is_some() {
        return Err(Error::Invalid(USAGE.into()));
    }
    let (Some(command), Some(path)) = (command, path) else {
        return Err(Error::Invalid(USAGE.into()));
    };
    let mut db = match command.to_str() {
        Some("create") => Database::create(path)?,
        Some("info" | "check" | "checkpoint" | "sql" | "stream" | "backup") => {
            Database::open(path)?
        }
        _ => return Err(Error::Invalid("unknown command".into())),
    };
    if command == "backup" {
        db.backup(argument.ok_or_else(|| Error::Invalid(USAGE.into()))?)?;
        db.close()?;
        println!("OK: backup completed");
        return Ok(());
    }
    if command == "sql" || command == "stream" {
        let mut sql = argument
            .ok_or_else(|| Error::Invalid(USAGE.into()))?
            .into_string()
            .map_err(|_| Error::Invalid("SQL must be UTF-8".into()))?;
        if sql == "-" {
            sql.clear();
            std::io::stdin().take(65_537).read_to_string(&mut sql)?;
        }
        if command == "stream" {
            let mut output = std::io::stdout().lock();
            let mut count = 0u64;
            {
                let options = StreamOptions {
                    spill: spilling.then(opendb::SpillOptions::default),
                    ..Default::default()
                };
                let mut stream = db.stream_sql(&sql, &[], options)?;
                let columns = stream
                    .columns()
                    .iter()
                    .map(|c| json_string(&c.name))
                    .collect::<Vec<_>>()
                    .join(",");
                writeln!(output, "{{\"columns\":[{columns}]}}")?;
                output.flush()?;
                while let Some(batch) = stream.next_batch()? {
                    writeln!(output, "{{\"rows\":[{}]}}", json_rows(&batch)?)?;
                    output.flush()?;
                    count = count
                        .checked_add(batch.len() as u64)
                        .ok_or_else(|| Error::Invalid("row count overflow".into()))?;
                }
            }
            db.close()?;
            writeln!(output, "{{\"done\":true,\"row_count\":{count}}}")?;
            output.flush()?;
            return Ok(());
        }
        let result = db.execute(&sql, &[])?;
        let output = json_result(&result)?;
        db.close()?;
        println!("{output}");
        return Ok(());
    }
    let info = db.info();
    if command == "check" {
        let count = db.check()?;
        println!("OK: {count} data pages checked");
    } else if command == "checkpoint" {
        db.checkpoint()?;
        println!("OK: checkpoint completed");
    } else {
        let uuid: String = info.uuid.iter().map(|b| format!("{b:02x}")).collect();
        println!(
            "OpenDB {VERSION}\nUUID: {uuid}\nFormat: {}\nPage size: {}\nPages: {}\nGeneration: {}\nCatalog root: {}\nTables: {}",
            info.format_version,
            info.page_size,
            info.page_count,
            info.generation,
            info.catalog_root,
            db.tables().count()
        );
    }
    db.close()
}

fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1);
    }
}
