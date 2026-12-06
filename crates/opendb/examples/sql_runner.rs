//! Line-oriented SQL differential-test driver, not an interactive SQL dialect.
//! @snapshot and @reopen are test-driver directives, never accepted as SQL.
use opendb::{
    Database, PreparedStatement, QueryStream, Result, StatementResult, StreamOptions, Value,
};
use std::collections::HashMap;
use std::io::{self, BufRead};
fn json(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Integer(v) => v.to_string(),
        Value::Float(v) if v.is_finite() => format!("{v:?}"),
        Value::Boolean(v) => v.to_string(),
        Value::Blob(v) => format!(
            "{{\"blob\":\"{}\"}}",
            v.iter().map(|b| format!("{b:02x}")).collect::<String>()
        ),
        Value::Text(v) => {
            let mut out = String::from("\"");
            for c in v.chars() {
                match c {
                    '"' => out.push_str("\\\""),
                    '\\' => out.push_str("\\\\"),
                    c if c < ' ' => out.push_str(&format!("\\u{:04x}", c as u32)),
                    c => out.push(c),
                }
            }
            out.push('"');
            out
        }
        Value::Float(_) => panic!("nonfinite differential result"),
    }
}
fn collect_stream(mut stream: QueryStream<'_>) -> Result<StatementResult> {
    let mut result = StatementResult {
        columns: stream.columns().to_vec(),
        access_path: Some(stream.access_path().clone()),
        ..Default::default()
    };
    // The differential driver intentionally materializes output for JSON comparison;
    // application callers use batches directly.
    while let Some(batch) = stream.next_batch()? {
        result.rows.extend(batch);
    }
    Ok(result)
}
fn main() -> Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .expect("usage: sql_runner <new-file.odb>");
    let mut db = Database::create(&path)?;
    let mode = std::env::args().nth(2).unwrap_or_default();
    let prepared = matches!(
        mode.as_str(),
        "--prepared" | "--stream-prepared" | "--stream-prepared-spill"
    );
    let streaming = mode.starts_with("--stream");
    let spilling = mode.ends_with("-spill");
    let scratch = std::path::PathBuf::from(&path)
        .parent()
        .expect("fixture path parent")
        .join("sort-runs");
    if spilling {
        std::fs::create_dir(&scratch)?;
    }
    let mut cache: HashMap<String, PreparedStatement> = HashMap::new();
    for line in io::stdin().lock().lines() {
        let line = line?;
        if let Some(table) = line.strip_prefix("@snapshot ") {
            db.refresh_column_snapshot(table)?;
            println!("{{\"rows\":[],\"affected_rows\":0}}");
        } else if line == "@reopen" {
            db.check()?;
            db.close()?;
            db = Database::open(&path)?;
            println!("{{\"rows\":[],\"affected_rows\":0}}");
        } else {
            let mut options = StreamOptions {
                batch_rows: 17,
                ..Default::default()
            };
            options.query.memory_budget = 1024 * 1024;
            options.query.max_buffered_rows = 128;
            if spilling {
                options.query.max_buffered_rows = 16;
                options.spill = Some(opendb::SpillOptions {
                    directory: scratch.clone(),
                    max_bytes: 16 * 1024 * 1024,
                    merge_fan_in: 4,
                });
            }
            let result = if prepared {
                (|| {
                    if !cache.contains_key(&line) {
                        cache.insert(line.clone(), db.prepare(&line)?);
                    }
                    if streaming && line.starts_with("SELECT") {
                        collect_stream(db.stream_prepared(&cache[&line], &[], options)?)
                    } else {
                        db.execute_prepared(&cache[&line], &[])
                    }
                })()
            } else if streaming && line.starts_with("SELECT") {
                db.stream_sql(&line, &[], options).and_then(collect_stream)
            } else {
                db.execute(&line, &[])
            };
            match result {
                Ok(result) => println!(
                    "{{\"rows\":[{}],\"affected_rows\":{}}}",
                    result
                        .rows
                        .iter()
                        .map(|row| format!(
                            "[{}]",
                            row.iter().map(json).collect::<Vec<_>>().join(",")
                        ))
                        .collect::<Vec<_>>()
                        .join(","),
                    result.affected_rows
                ),
                Err(_) => println!("{{\"error\":true}}"),
            }
        }
    }
    db.check()?;
    db.close()
}
