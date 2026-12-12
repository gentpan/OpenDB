mod pgwire;
mod repl;

use opendb::{Database, Error, OpenOptions, Result, StatementResult, StreamOptions, Value};
use std::ffi::OsString;
use std::io::{Read, Write};
use std::time::Duration;

const USAGE: &str = "usage: opendb [path|:memory:] [-c <SQL>] [--mode box|table|csv|json|ndjson|markdown|line] [--passphrase <p>] [--busy-timeout <ms>] | opendb <create|info|check|checkpoint> <file.odb> | opendb stats <file.odb> [--json] [--passphrase <p>] [--busy-timeout <ms>] | opendb backup <source.odb> <target.odb> | opendb vacuum <file.odb> [<target.odb>] [--passphrase <p>] [--busy-timeout <ms>] | opendb rekey <file.odb> [--passphrase <old>] (--new-passphrase <new> | --plaintext) [--busy-timeout <ms>] | opendb export <source.odb> <target> [--format sql|parquet|csv] [--dialect sqlite|mysql|postgres] [--passphrase <p>] [--busy-timeout <ms>] | opendb migrate <source> [<target.odb>] [--from auto|sqlite|mysql|postgres|duckdb|parquet] [--dry-run] [--verify] [--compact-analytics] [--tables a,b] [--where <expr>] [--batch-size N] [--no-indexes] [--no-views] [--no-sequences] [--passphrase <p>] [--busy-timeout <ms>] | opendb serve <file.odb|:memory:> [--host 127.0.0.1] [--port 5432] [--password <pw>] | opendb <sql|stream> <file.odb> <SQL|-> [--spill (stream only)]";
const VERSION: &str = env!("CARGO_PKG_VERSION");
const HELP: &str = "\
An embedded HTAP SQL database

Interactive Shell:
  opendb                                 Start an in-memory SQL shell (:memory:)
  opendb <file.odb>                      Open or create a database and start SQL shell
  opendb [path|:memory:] -c <SQL>        Execute SQL statements and exit
  --mode <fmt>                           Output mode: box, table, csv, json, ndjson, markdown, line
  --passphrase <secret>                  Encrypt/decrypt database (or set OPENDB_PASSPHRASE)
  --busy-timeout <ms>                    Lock wait timeout in milliseconds

Commands:
  create <file.odb>                      Create a database file
  sql <file.odb> <SQL|->                  Run one statement and print JSON
  stream <file.odb> <SQL|-> [--spill]      Stream a SELECT as newline-delimited JSON
  info <file.odb>                        Show database metadata
  stats <file.odb> [--json]              Inspect page-kind and per-table space usage
  check <file.odb>                       Verify database integrity
  checkpoint <file.odb>                  Checkpoint committed writes
  backup <source.odb> <target.odb>        Create a consistent backup
  vacuum <file.odb> [<target.odb>]        Rebuild & compact DB in place (or VACUUM INTO <target>)
    [--passphrase <p>] [--busy-timeout <ms>]
  rekey <file.odb>                       Encrypt, rotate passphrase, or decrypt a database
    [--passphrase <old>] (--new-passphrase <new> | --plaintext) [--busy-timeout <ms>]
  export <source.odb> <target>           Export SQL dump (.sql) or DuckDB dir (Parquet/CSV)
    [--format sql|parquet|csv] [--dialect sqlite|mysql|postgres]
    [--passphrase <p>] [--busy-timeout <ms>]
  migrate <source> [<target.odb>]         Migrate SQLite3, MySQL, PostgreSQL, DuckDB dir, or Parquet
    [--from auto|sqlite|mysql|postgres|duckdb|parquet] [--dry-run] [--verify]
    [--compact-analytics] [--tables t1,t2] [--where <expr>] [--batch-size N]
    [--no-indexes] [--no-views] [--no-sequences] [--passphrase <p>] [--busy-timeout <ms>]
  serve <file.odb|:memory:>              Start PostgreSQL wire protocol v3 server (--host, --port, --password)

Use - as the SQL argument to read a statement from standard input.
Use --version to print the OpenDB version.";

pub(crate) fn json_string(value: &str) -> String {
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
pub(crate) fn json_value(value: &Value) -> Result<String> {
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
pub(crate) fn json_rows(rows: &[Vec<Value>]) -> Result<String> {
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

fn run_vacuum(raw: Vec<OsString>) -> Result<()> {
    let mut args = raw.into_iter().skip(1);
    let mut positional: Vec<OsString> = Vec::new();
    let mut opts = repl::default_cli_open_options();

    while let Some(arg) = args.next() {
        let s = arg
            .to_str()
            .ok_or_else(|| Error::Invalid("CLI arguments must be valid UTF-8".into()))?;
        match s {
            "--passphrase" => {
                let val = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--passphrase requires a value".into()))?;
                opts = opts.passphrase(val);
            }
            "--busy-timeout" => {
                let raw_ms = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--busy-timeout requires ms".into()))?;
                let ms: u64 = raw_ms
                    .parse()
                    .map_err(|_| Error::Invalid("invalid --busy-timeout integer".into()))?;
                opts = opts.busy_timeout(Duration::from_millis(ms));
            }
            other if other.starts_with('-') => {
                return Err(Error::Invalid(format!(
                    "unknown vacuum option '{other}'\n{USAGE}"
                )));
            }
            _ => positional.push(arg),
        }
    }

    if positional.is_empty() || positional.len() > 2 {
        return Err(Error::Invalid(USAGE.into()));
    }
    let src = &positional[0];
    let mut db = Database::open_with_options(src, opts)?;
    if let Some(target) = positional.get(1) {
        db.vacuum_into(target)?;
        db.close()?;
        println!("OK: vacuum into completed");
    } else {
        db.vacuum()?;
        db.close()?;
        println!("OK: vacuum completed");
    }
    Ok(())
}

fn run_rekey(raw: Vec<OsString>) -> Result<()> {
    let mut args = raw.into_iter().skip(1);
    let mut positional: Vec<OsString> = Vec::new();
    let mut opts = repl::default_cli_open_options();
    let mut new_secret: Option<Option<String>> = None;

    while let Some(arg) = args.next() {
        let s = arg
            .to_str()
            .ok_or_else(|| Error::Invalid("CLI arguments must be valid UTF-8".into()))?;
        match s {
            "--passphrase" => {
                let val = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--passphrase requires a value".into()))?;
                opts = opts.passphrase(val);
            }
            "--new-passphrase" => {
                if new_secret.is_some() {
                    return Err(Error::Invalid(
                        "specify at most one of --new-passphrase or --plaintext".into(),
                    ));
                }
                let val = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--new-passphrase requires a value".into()))?;
                new_secret = Some(Some(val));
            }
            "--plaintext" => {
                if new_secret.is_some() {
                    return Err(Error::Invalid(
                        "specify at most one of --new-passphrase or --plaintext".into(),
                    ));
                }
                new_secret = Some(None);
            }
            "--busy-timeout" => {
                let raw_ms = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--busy-timeout requires ms".into()))?;
                let ms: u64 = raw_ms
                    .parse()
                    .map_err(|_| Error::Invalid("invalid --busy-timeout integer".into()))?;
                opts = opts.busy_timeout(Duration::from_millis(ms));
            }
            other if other.starts_with('-') => {
                return Err(Error::Invalid(format!(
                    "unknown rekey option '{other}'\n{USAGE}"
                )));
            }
            _ => positional.push(arg),
        }
    }

    let Some(target_secret) = new_secret else {
        return Err(Error::Invalid(
            "rekey requires either --new-passphrase <secret> or --plaintext".into(),
        ));
    };
    if positional.len() != 1 {
        return Err(Error::Invalid(USAGE.into()));
    }
    let mut db = Database::open_with_options(&positional[0], opts)?;
    db.rekey_passphrase(target_secret.as_deref())?;
    db.close()?;
    if target_secret.is_some() {
        println!("OK: rekey completed (encrypted)");
    } else {
        println!("OK: rekey completed (plaintext)");
    }
    Ok(())
}

fn run_export(raw: Vec<OsString>) -> Result<()> {
    let mut args = raw.into_iter().skip(1);
    let mut positional: Vec<OsString> = Vec::new();
    let mut explicit_format: Option<opendb::ExportFormat> = None;
    let mut explicit_dialect: Option<opendb::ExportDialect> = None;
    let mut opts = repl::default_cli_open_options();

    while let Some(arg) = args.next() {
        let s = arg
            .to_str()
            .ok_or_else(|| Error::Invalid("CLI arguments must be valid UTF-8".into()))?;
        match s {
            "--format" => {
                let raw_fmt = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--format requires sql|parquet|csv".into()))?;
                explicit_format = Some(opendb::ExportFormat::parse(&raw_fmt)?);
            }
            "--dialect" => {
                let raw_d = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| {
                        Error::Invalid("--dialect requires sqlite|mysql|postgres".into())
                    })?;
                explicit_dialect = Some(opendb::ExportDialect::parse(&raw_d)?);
            }
            "--passphrase" => {
                let val = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--passphrase requires a value".into()))?;
                opts = opts.passphrase(val);
            }
            "--busy-timeout" => {
                let raw_ms = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--busy-timeout requires ms".into()))?;
                let ms: u64 = raw_ms
                    .parse()
                    .map_err(|_| Error::Invalid("invalid --busy-timeout integer".into()))?;
                opts = opts.busy_timeout(Duration::from_millis(ms));
            }
            other if other.starts_with('-') => {
                return Err(Error::Invalid(format!(
                    "unknown export option '{other}'\n{USAGE}"
                )));
            }
            _ => positional.push(arg),
        }
    }

    if positional.len() != 2 {
        return Err(Error::Invalid(USAGE.into()));
    }
    let src = positional[0]
        .to_str()
        .ok_or_else(|| Error::Invalid("source path must be UTF-8".into()))?;
    let target = positional[1]
        .to_str()
        .ok_or_else(|| Error::Invalid("target path must be UTF-8".into()))?;

    let fmt = match explicit_format {
        Some(f) => f,
        None => {
            if explicit_dialect.is_some() || target.to_ascii_lowercase().ends_with(".sql") {
                opendb::ExportFormat::Sql
            } else {
                opendb::ExportFormat::Parquet
            }
        }
    };
    if explicit_dialect.is_some() && fmt != opendb::ExportFormat::Sql {
        return Err(Error::Invalid(
            "--dialect is only valid with --format sql".into(),
        ));
    }

    let mut db = Database::open_with_options(src, opts)?;
    let report = match fmt {
        opendb::ExportFormat::Sql => db.export_sql(
            target,
            explicit_dialect.unwrap_or(opendb::ExportDialect::Sqlite),
        )?,
        opendb::ExportFormat::Parquet | opendb::ExportFormat::Csv => {
            db.export_database_dir(target, fmt)?
        }
    };
    db.close()?;
    println!(
        "OK: exported {} table(s), {} row(s), {} index(es), {} view(s), {} sequence(s) (format={})",
        report.tables.len(),
        report.total_rows(),
        report.indexes.len(),
        report.views.len(),
        report.sequences.len(),
        report.format
    );
    Ok(())
}

fn run_migrate(raw: Vec<OsString>) -> Result<()> {
    let mut args = raw.into_iter().skip(1);
    let mut positional: Vec<OsString> = Vec::new();
    let mut source_kind = opendb::MigrationSource::Auto;
    let mut opts = repl::default_cli_open_options();
    let mut mig_opts = opendb::MigrationOptions::default();

    while let Some(arg) = args.next() {
        let s = arg
            .to_str()
            .ok_or_else(|| Error::Invalid("CLI arguments must be valid UTF-8".into()))?;
        match s {
            "--from" => {
                let raw_fmt = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--from requires a source format".into()))?;
                source_kind = opendb::MigrationSource::parse(&raw_fmt)?;
            }
            "--dry-run" => mig_opts.dry_run = true,
            "--verify" => mig_opts.verify = true,
            "--compact-analytics" => mig_opts.compact_analytics = true,
            "--no-indexes" => mig_opts.include_indexes = false,
            "--no-views" => mig_opts.include_views = false,
            "--no-sequences" => mig_opts.include_sequences = false,
            "--tables" => {
                let list = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| {
                        Error::Invalid("--tables requires a comma-separated list".into())
                    })?;
                mig_opts.tables = list
                    .split(',')
                    .map(|t| t.trim().to_string())
                    .filter(|t| !t.is_empty())
                    .collect();
            }
            "--where" => {
                let expr = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| {
                        Error::Invalid("--where requires a predicate expression".into())
                    })?;
                mig_opts = mig_opts.where_clause(expr);
            }
            "--batch-size" => {
                let raw_n = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--batch-size requires an integer".into()))?;
                let n: usize = raw_n
                    .parse()
                    .map_err(|_| Error::Invalid("invalid --batch-size integer".into()))?;
                if n == 0 {
                    return Err(Error::Invalid("--batch-size must be >= 1".into()));
                }
                mig_opts.batch_size = n;
            }
            "--passphrase" => {
                let val = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--passphrase requires a value".into()))?;
                opts = opts.passphrase(val);
            }
            "--busy-timeout" => {
                let raw_ms = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--busy-timeout requires ms".into()))?;
                let ms: u64 = raw_ms
                    .parse()
                    .map_err(|_| Error::Invalid("invalid --busy-timeout integer".into()))?;
                opts = opts.busy_timeout(Duration::from_millis(ms));
            }
            other if other.starts_with('-') => {
                return Err(Error::Invalid(format!(
                    "unknown migrate option '{other}'\n{USAGE}"
                )));
            }
            _ => positional.push(arg),
        }
    }

    let src = positional
        .first()
        .and_then(|v| v.to_str())
        .ok_or_else(|| Error::Invalid(USAGE.into()))?;
    if positional.len() > 2 || (!mig_opts.dry_run && positional.len() != 2) {
        return Err(Error::Invalid(USAGE.into()));
    }

    let report = if mig_opts.dry_run {
        Database::assess_source(src, source_kind, &mig_opts)?
    } else {
        let dst = positional
            .get(1)
            .and_then(|v| v.to_str())
            .ok_or_else(|| Error::Invalid("target path must be UTF-8".into()))?;
        let mut db = repl::open_or_create_with_options(dst, opts)?;
        let report = db.migrate_source(src, source_kind, &mig_opts)?;
        db.close()?;
        report
    };

    print_migration_report_json(&report);
    Ok(())
}

fn print_migration_report_json(report: &opendb::MigrationReport) {
    let total = report.total_rows();
    let table_items = report
        .tables
        .iter()
        .map(|(name, rows)| format!("{{\"name\":{},\"rows\":{rows}}}", json_string(name)))
        .collect::<Vec<_>>()
        .join(",");
    let idx_items = report
        .indexes
        .iter()
        .map(|n| json_string(n))
        .collect::<Vec<_>>()
        .join(",");
    let view_items = report
        .views
        .iter()
        .map(|n| json_string(n))
        .collect::<Vec<_>>()
        .join(",");
    let seq_items = report
        .sequences
        .iter()
        .map(|(n, s)| format!("{{\"table\":{},\"sequence\":{s}}}", json_string(n)))
        .collect::<Vec<_>>()
        .join(",");
    let warn_items = report
        .warnings
        .iter()
        .map(|w| {
            format!(
                "{{\"object_type\":{},\"object_name\":{},\"message\":{}}}",
                json_string(&w.object_type),
                json_string(&w.object_name),
                json_string(&w.message)
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let ver_items = report
        .verified
        .iter()
        .map(|v| {
            format!(
                "{{\"table\":{},\"source_rows\":{},\"target_rows\":{},\"source_hash\":{},\"target_hash\":{},\"matched\":{}}}",
                json_string(&v.table),
                v.source_rows,
                v.target_rows,
                json_string(&v.source_hash),
                json_string(&v.target_hash),
                v.matched
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    println!(
        "{{\"tables\":[{table_items}],\"total_rows\":{total},\"dry_run\":{},\"wal_frames_applied\":{},\"indexes\":[{idx_items}],\"views\":[{view_items}],\"sequences\":[{seq_items}],\"warnings\":[{warn_items}],\"verified\":[{ver_items}]}}",
        report.dry_run, report.wal_frames_applied
    );
}

fn run_serve(raw: Vec<OsString>) -> Result<()> {
    let mut args = raw.into_iter().skip(1);
    let mut target: Option<String> = None;
    let mut host = String::from("127.0.0.1");
    let mut port: u16 = 5432;
    let mut password: Option<String> = std::env::var("OPENDB_SERVER_PASSWORD")
        .ok()
        .filter(|s| !s.is_empty());
    let mut opts = repl::default_cli_open_options();

    while let Some(arg) = args.next() {
        let s = arg
            .to_str()
            .ok_or_else(|| Error::Invalid("CLI arguments must be valid UTF-8".into()))?;
        match s {
            "--host" => {
                host = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--host requires an address".into()))?;
            }
            "--port" => {
                let raw_port = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--port requires a port number".into()))?;
                port = raw_port
                    .parse()
                    .map_err(|_| Error::Invalid("invalid --port integer".into()))?;
            }
            "--password" => {
                let pw = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--password requires a value".into()))?;
                password = Some(pw);
            }
            "--passphrase" => {
                let val = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--passphrase requires a value".into()))?;
                opts = opts.passphrase(val);
            }
            "--busy-timeout" => {
                let raw_ms = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--busy-timeout requires ms".into()))?;
                let ms: u64 = raw_ms
                    .parse()
                    .map_err(|_| Error::Invalid("invalid --busy-timeout integer".into()))?;
                opts = opts.busy_timeout(Duration::from_millis(ms));
            }
            other if other.starts_with('-') => {
                return Err(Error::Invalid(format!(
                    "unknown serve option '{other}'\n{USAGE}"
                )));
            }
            other => {
                if target.is_some() {
                    return Err(Error::Invalid(USAGE.into()));
                }
                target = Some(other.to_string());
            }
        }
    }
    let db_target = target.unwrap_or_else(|| ":memory:".to_string());
    let db = repl::open_or_create_with_options(&db_target, opts)?;
    pgwire::serve(
        db,
        pgwire::ServeConfig {
            host,
            port,
            password,
        },
    )
}

fn is_legacy_subcommand(s: &str) -> bool {
    matches!(
        s,
        "create" | "sql" | "stream" | "info" | "check" | "checkpoint" | "backup"
    )
}

fn run_legacy(raw: Vec<OsString>) -> Result<()> {
    let mut opts = repl::default_cli_open_options();
    let mut positional: Vec<OsString> = Vec::new();
    let mut raw_iter = raw.into_iter();
    while let Some(arg) = raw_iter.next() {
        match arg.to_str() {
            Some("--passphrase") => {
                let val = raw_iter
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--passphrase requires a value".into()))?;
                opts = opts.passphrase(val);
            }
            Some("--busy-timeout") => {
                let raw_ms = raw_iter
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--busy-timeout requires ms".into()))?;
                let ms: u64 = raw_ms
                    .parse()
                    .map_err(|_| Error::Invalid("invalid --busy-timeout integer".into()))?;
                opts = opts.busy_timeout(Duration::from_millis(ms));
            }
            _ => positional.push(arg),
        }
    }
    let mut args = positional.into_iter();
    let command = args.next();
    let path = args.next();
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
        Some("create") => Database::create_with_options(path, opts)?,
        Some("info" | "check" | "checkpoint" | "sql" | "stream" | "backup") => {
            Database::open_with_options(path, opts)?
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

fn page_kind_name(kind: u16) -> &'static str {
    match kind {
        1 => "heap",
        2 => "catalog",
        3 => "pk_leaf",
        4 => "pk_internal",
        5 => "pk_anchor",
        6 => "col_data",
        7 => "col_manifest",
        8 => "snapshot_manifest",
        9 => "freelist_dir",
        10 => "del_bitmap",
        11 => "analytics_manifest",
        12 => "overflow",
        13 => "ix_leaf",
        14 => "ix_internal",
        15 => "ix_anchor",
        _ => "unknown",
    }
}

fn run_stats(raw: Vec<OsString>) -> Result<()> {
    let mut args = raw.into_iter().skip(1);
    let mut positional: Vec<OsString> = Vec::new();
    let mut opts = repl::default_cli_open_options();
    let mut json_out = false;

    while let Some(arg) = args.next() {
        let s = arg
            .to_str()
            .ok_or_else(|| Error::Invalid("CLI arguments must be valid UTF-8".into()))?;
        match s {
            "--json" => json_out = true,
            "--passphrase" => {
                let val = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--passphrase requires a value".into()))?;
                opts = opts.passphrase(val);
            }
            "--busy-timeout" => {
                let raw_ms = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| Error::Invalid("--busy-timeout requires ms".into()))?;
                let ms: u64 = raw_ms
                    .parse()
                    .map_err(|_| Error::Invalid("invalid --busy-timeout integer".into()))?;
                opts = opts.busy_timeout(Duration::from_millis(ms));
            }
            other if other.starts_with('-') => {
                return Err(Error::Invalid(format!(
                    "unknown stats option '{other}'\n{USAGE}"
                )));
            }
            _ => positional.push(arg),
        }
    }

    if positional.len() != 1 {
        return Err(Error::Invalid(USAGE.into()));
    }
    let mut db = Database::open_with_options(&positional[0], opts)?;
    let stats = db.storage_stats()?;
    db.close()?;

    if json_out {
        let kinds = stats
            .kind_counts
            .iter()
            .map(|(k, v)| format!("\"{}\":{v}", page_kind_name(*k)))
            .collect::<Vec<_>>()
            .join(",");
        let tables = stats
            .tables
            .iter()
            .map(|t| {
                format!(
                    "{{\"name\":{},\"heap_pages\":{},\"overflow_pages\":{},\"pk_pages\":{},\"analytics_pages\":{},\"secondary_index_pages\":{}}}",
                    json_string(&t.name),
                    t.heap_pages,
                    t.overflow_pages,
                    t.pk_pages,
                    t.analytics_pages,
                    t.secondary_index_pages
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        println!(
            "{{\"page_size\":{},\"page_count\":{},\"total_bytes\":{},\"wal_bytes\":{},\"freelist_pages\":{},\"kinds\":{{{kinds}}},\"tables\":[{tables}]}}",
            stats.page_size,
            stats.page_count,
            stats.page_count.saturating_mul(stats.page_size as u64),
            stats.wal_bytes,
            stats.freelist_pages,
        );
        return Ok(());
    }

    let total_bytes = stats.page_count.saturating_mul(stats.page_size as u64);
    let total_mb = total_bytes as f64 / (1024.0 * 1024.0);
    let free_mb =
        stats.freelist_pages.saturating_mul(stats.page_size as u64) as f64 / (1024.0 * 1024.0);
    let wal_mb = stats.wal_bytes as f64 / (1024.0 * 1024.0);
    println!(
        "Pages: {} ({:.2} MiB, page_size={})  WAL: {:.2} MiB  Freelist: {} ({:.2} MiB)",
        stats.page_count, total_mb, stats.page_size, wal_mb, stats.freelist_pages, free_mb
    );
    println!("Page kinds:");
    for (kind, count) in &stats.kind_counts {
        let mb = (*count).saturating_mul(stats.page_size as u64) as f64 / (1024.0 * 1024.0);
        println!(
            "  {:<18} {:>10} pages ({:.2} MiB)",
            page_kind_name(*kind),
            count,
            mb
        );
    }
    println!("Tables:");
    for t in &stats.tables {
        let sum = t.heap_pages
            + t.overflow_pages
            + t.pk_pages
            + t.analytics_pages
            + t.secondary_index_pages;
        let mb = sum.saturating_mul(stats.page_size as u64) as f64 / (1024.0 * 1024.0);
        println!(
            "  {:<24} total={:>8} ({:.2} MiB)  heap={} overflow={} pk={} analytics={} ix={}",
            t.name,
            sum,
            mb,
            t.heap_pages,
            t.overflow_pages,
            t.pk_pages,
            t.analytics_pages,
            t.secondary_index_pages
        );
    }
    Ok(())
}

fn run() -> Result<()> {
    let raw: Vec<OsString> = std::env::args_os().skip(1).collect();
    if raw.len() == 1 {
        match raw[0].to_str() {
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
    if let Some(first) = raw.first().and_then(|a| a.to_str()) {
        if first == "vacuum" {
            return run_vacuum(raw);
        }
        if first == "stats" {
            return run_stats(raw);
        }
        if first == "rekey" {
            return run_rekey(raw);
        }
        if first == "export" {
            return run_export(raw);
        }
        if first == "migrate" {
            return run_migrate(raw);
        }
        if first == "serve" {
            return run_serve(raw);
        }
        if is_legacy_subcommand(first) {
            return run_legacy(raw);
        }
    }

    let mut cfg = repl::ReplConfig::default();
    let mut open_opts: OpenOptions = repl::default_cli_open_options();
    let mut target: Option<String> = None;
    let mut commands: Vec<String> = Vec::new();
    let mut i = 0usize;
    while i < raw.len() {
        let arg_str = raw[i]
            .to_str()
            .ok_or_else(|| Error::Invalid("CLI arguments must be valid UTF-8".into()))?;
        match arg_str {
            "-h" | "--help" => {
                println!("OpenDB {VERSION}\n{HELP}");
                return Ok(());
            }
            "-V" | "--version" => {
                println!("opendb {VERSION}");
                return Ok(());
            }
            "-c" | "--command" => {
                i += 1;
                let sql = raw
                    .get(i)
                    .and_then(|s| s.to_str())
                    .ok_or_else(|| Error::Invalid("-c/--command requires SQL text".into()))?;
                commands.push(sql.to_string());
            }
            "--mode" => {
                i += 1;
                let m = raw
                    .get(i)
                    .and_then(|s| s.to_str())
                    .ok_or_else(|| Error::Invalid("--mode requires a format name".into()))?;
                cfg.mode = repl::OutputMode::parse(m)?;
            }
            "--passphrase" => {
                i += 1;
                let p = raw
                    .get(i)
                    .and_then(|s| s.to_str())
                    .ok_or_else(|| Error::Invalid("--passphrase requires a secret".into()))?;
                open_opts = open_opts.passphrase(p);
            }
            "--busy-timeout" => {
                i += 1;
                let raw_ms = raw
                    .get(i)
                    .and_then(|s| s.to_str())
                    .ok_or_else(|| Error::Invalid("--busy-timeout requires ms".into()))?;
                let ms: u64 = raw_ms
                    .parse()
                    .map_err(|_| Error::Invalid("invalid --busy-timeout integer".into()))?;
                open_opts = open_opts.busy_timeout(Duration::from_millis(ms));
            }
            "--timer" => cfg.timer = true,
            "--no-headers" => cfg.headers = false,
            other if other.starts_with('-') => {
                return Err(Error::Invalid(format!("unknown option '{other}'\n{USAGE}")));
            }
            other => {
                if target.is_some() {
                    return Err(Error::Invalid(USAGE.into()));
                }
                target = Some(other.to_string());
            }
        }
        i += 1;
    }

    let db_target = target.unwrap_or_else(|| ":memory:".to_string());
    let mut db = repl::open_or_create_with_options(&db_target, open_opts)?;
    if !commands.is_empty() {
        for cmd in &commands {
            repl::run_sql_batch(&mut db, cmd, &cfg)?;
        }
        return db.close();
    }
    repl::run_interactive(db, &db_target, cfg)
}

fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1);
    }
}
