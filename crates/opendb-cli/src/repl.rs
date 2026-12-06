//! Commercial interactive REPL, output formatters, and dot-commands.
use opendb::{DataType, Database, Error, Result, StatementResult, Value};
use std::io::{BufRead, IsTerminal, Write};
use std::path::Path;
use std::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutputMode {
    Box,
    Table,
    Csv,
    Json,
    Ndjson,
    Markdown,
    Line,
}

impl OutputMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "box" => Ok(Self::Box),
            "table" => Ok(Self::Table),
            "csv" => Ok(Self::Csv),
            "json" => Ok(Self::Json),
            "ndjson" | "jsonl" => Ok(Self::Ndjson),
            "markdown" | "md" => Ok(Self::Markdown),
            "line" => Ok(Self::Line),
            other => Err(Error::Invalid(format!("unknown output mode '{other}'"))),
        }
    }
}

pub struct ReplConfig {
    pub mode: OutputMode,
    pub timer: bool,
    pub headers: bool,
    pub null_value: String,
    pub version: &'static str,
}

impl Default for ReplConfig {
    fn default() -> Self {
        Self {
            mode: OutputMode::Box,
            timer: false,
            headers: true,
            null_value: String::new(),
            version: env!("CARGO_PKG_VERSION"),
        }
    }
}

pub fn open_or_create(target: &str) -> Result<Database> {
    open_or_create_with_options(target, default_cli_open_options())
}

pub fn default_cli_open_options() -> opendb::OpenOptions {
    let mut opts = opendb::OpenOptions::default();
    if let Ok(pass) = std::env::var("OPENDB_PASSPHRASE")
        && !pass.is_empty()
    {
        opts = opts.passphrase(pass);
    }
    opts
}

pub fn open_or_create_with_options(target: &str, opts: opendb::OpenOptions) -> Result<Database> {
    if target == ":memory:" {
        Database::open_in_memory()
    } else if Path::new(target).exists() {
        Database::open_with_options(target, opts)
    } else {
        Database::create_with_options(target, opts)
    }
}

pub fn run_sql_batch(db: &mut Database, sql_text: &str, cfg: &ReplConfig) -> Result<()> {
    let mut acc = SqlAccumulator::new();
    for line in sql_text.lines() {
        if !acc.is_in_statement() && line.trim_start().starts_with('.') {
            // Skip dot-commands inside -c batches
            return Err(Error::Invalid(
                "dot-commands are only supported in REPL / .read mode".into(),
            ));
        }
        for stmt in acc.push_line(line) {
            exec_and_print(db, &stmt, cfg)?;
        }
    }
    if let Some(trailing) = acc.finish() {
        exec_and_print(db, &trailing, cfg)?;
    }
    Ok(())
}

pub fn run_interactive(mut db: Database, initial_target: &str, mut cfg: ReplConfig) -> Result<()> {
    let stdin = std::io::stdin();
    let interactive = stdin.is_terminal();
    let mut stdout = std::io::stdout().lock();

    if interactive {
        writeln!(
            stdout,
            "OpenDB {} ({initial_target})\nEnter \".help\" for usage hints. Connected to a {} database.",
            cfg.version,
            if initial_target == ":memory:" {
                "transient in-memory"
            } else {
                "persistent single-file"
            }
        )?;
    }

    let mut acc = SqlAccumulator::new();
    let mut reader = stdin.lock();
    let mut line = String::new();
    loop {
        if interactive {
            if acc.is_in_statement() {
                write!(stdout, "   ...> ")?;
            } else {
                write!(stdout, "opendb> ")?;
            }
            stdout.flush()?;
        }
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            if let Some(trailing) = acc.finish()
                && let Err(e) = exec_and_print(&mut db, &trailing, &cfg)
            {
                eprintln!("Error: {e}");
                if !interactive {
                    let _ = db.close();
                    return Err(e);
                }
            }
            break;
        }
        let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
        if !acc.is_in_statement() && trimmed.trim_start().starts_with('.') {
            match handle_dot_command(&mut db, trimmed.trim_start(), &mut cfg, &mut stdout) {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => {
                    eprintln!("Error: {e}");
                    if !interactive {
                        let _ = db.close();
                        return Err(e);
                    }
                }
            }
            continue;
        }
        for stmt in acc.push_line(trimmed) {
            if let Err(e) = exec_and_print(&mut db, &stmt, &cfg) {
                eprintln!("Error: {e}");
                if !interactive {
                    let _ = db.close();
                    return Err(e);
                }
            }
        }
    }
    db.close()
}

fn handle_dot_command(
    db: &mut Database,
    cmd_line: &str,
    cfg: &mut ReplConfig,
    out: &mut impl Write,
) -> Result<bool> {
    let parts = split_shell_words(cmd_line)?;
    let Some(cmd) = parts.first().map(String::as_str) else {
        return Ok(true);
    };
    match cmd {
        ".quit" | ".exit" => return Ok(false),
        ".help" => {
            writeln!(
                out,
                "\
.backup <file.odb>          Back up active database to file
.check                      Verify database page integrity
.databases                  List main and attached databases
.describe <table>           Show column definitions of a table/view
.dump <file.sql> [--dialect sqlite|mysql|postgres]  Export full database schema & data as SQL dump
.exit | .quit               Exit OpenDB shell
.export <file> <SQL>        Export SQL query result to CSV/JSON/NDJSON/Parquet
.headers <on|off>           Toggle column headers on output
.help                       Show this message
.import <file> <table>      Import CSV/JSON/NDJSON/Parquet file into table
.indexes [table]            List secondary indexes
.info                       Print database file metadata
.migrate <source> [--from auto|sqlite|mysql|postgres|duckdb|parquet] [--dry-run] [--verify] [--compact-analytics] [--tables t1,t2] [--where <expr>]  Import tables, constraints, indexes, views, sequences
.mode <fmt>                 Set output mode: box, table, csv, json, ndjson, markdown, line
.nullvalue <str>            Set string displayed for NULL values
.open <path|:memory:>       Close current database and open another
.read <file.sql>            Execute SQL statements from file
.schema [table]             Show CREATE definitions for tables/views
.tables                     List tables
.timer <on|off>             Toggle execution timing
.vacuum [<target.odb>]      Compact active database in place or into target file
.views                      List views"
            )?;
        }
        ".mode" => {
            let Some(m) = parts.get(1) else {
                writeln!(out, "current mode: {:?}", cfg.mode)?;
                return Ok(true);
            };
            cfg.mode = OutputMode::parse(m)?;
        }
        ".timer" => {
            let Some(arg) = parts.get(1) else {
                writeln!(out, "timer: {}", if cfg.timer { "on" } else { "off" })?;
                return Ok(true);
            };
            cfg.timer = match arg.to_ascii_lowercase().as_str() {
                "on" | "true" | "1" => true,
                "off" | "false" | "0" => false,
                _ => return Err(Error::Invalid("usage: .timer on|off".into())),
            };
        }
        ".headers" => {
            let Some(arg) = parts.get(1) else {
                writeln!(out, "headers: {}", if cfg.headers { "on" } else { "off" })?;
                return Ok(true);
            };
            cfg.headers = match arg.to_ascii_lowercase().as_str() {
                "on" | "true" | "1" => true,
                "off" | "false" | "0" => false,
                _ => return Err(Error::Invalid("usage: .headers on|off".into())),
            };
        }
        ".nullvalue" => {
            cfg.null_value = parts.get(1).cloned().unwrap_or_default();
        }
        ".tables" => exec_and_print(
            db,
            "SELECT name FROM opendb_tables() WHERE type='table' ORDER BY name",
            cfg,
        )?,
        ".views" => exec_and_print(
            db,
            "SELECT name FROM opendb_tables() WHERE type='view' ORDER BY name",
            cfg,
        )?,
        ".indexes" => {
            if let Some(tbl) = parts.get(1) {
                let esc = tbl.replace('\'', "''");
                exec_and_print(
                    db,
                    &format!(
                        "SELECT name, table_name, definition FROM opendb_indexes() WHERE table_name='{esc}' ORDER BY name"
                    ),
                    cfg,
                )?;
            } else {
                exec_and_print(
                    db,
                    "SELECT name, table_name, definition FROM opendb_indexes() ORDER BY name",
                    cfg,
                )?;
            }
        }
        ".describe" => {
            let Some(tbl) = parts.get(1) else {
                return Err(Error::Invalid("usage: .describe <table>".into()));
            };
            let quoted = format!("\"{}\"", tbl.replace('"', "\"\""));
            exec_and_print(db, &format!("DESCRIBE {quoted}"), cfg)?;
        }
        ".schema" => {
            if let Some(tbl) = parts.get(1) {
                let esc = tbl.replace('\'', "''");
                let res = db.execute(
                    &format!("SELECT sql FROM opendb_tables() WHERE name='{esc}'"),
                    &[],
                )?;
                for row in res.rows {
                    if let Some(Value::Text(sql)) = row.first() {
                        writeln!(out, "{sql};")?;
                    }
                }
            } else {
                let res = db.execute("SELECT name, sql FROM opendb_tables() ORDER BY name", &[])?;
                for row in res.rows {
                    if let Some(Value::Text(sql)) = row.get(1) {
                        writeln!(out, "{sql};")?;
                    }
                }
            }
        }
        ".read" => {
            let Some(path) = parts.get(1) else {
                return Err(Error::Invalid("usage: .read <file.sql>".into()));
            };
            let contents = std::fs::read_to_string(path)
                .map_err(|e| Error::Invalid(format!("failed to read '{path}': {e}")))?;
            let mut acc = SqlAccumulator::new();
            for l in contents.lines() {
                let lt = l.trim_end_matches('\r');
                if !acc.is_in_statement() && lt.trim_start().starts_with('.') {
                    if !handle_dot_command(db, lt.trim_start(), cfg, out)? {
                        return Ok(false);
                    }
                    continue;
                }
                for stmt in acc.push_line(lt) {
                    exec_and_print(db, &stmt, cfg)?;
                }
            }
            if let Some(trailing) = acc.finish() {
                exec_and_print(db, &trailing, cfg)?;
            }
        }
        ".import" => {
            if parts.len() != 3 {
                return Err(Error::Invalid("usage: .import <file> <table>".into()));
            }
            let file_esc = parts[1].replace('\'', "''");
            let tbl_esc = format!("\"{}\"", parts[2].replace('"', "\"\""));
            exec_and_print(db, &format!("COPY {tbl_esc} FROM '{file_esc}'"), cfg)?;
        }
        ".export" => {
            if parts.len() < 3 {
                return Err(Error::Invalid("usage: .export <file> <SQL>".into()));
            }
            let file_esc = parts[1].replace('\'', "''");
            let sql_rest = parts[2..].join(" ");
            let trimmed_sql = sql_rest.trim().trim_end_matches(';');
            exec_and_print(db, &format!("COPY ({trimmed_sql}) TO '{file_esc}'"), cfg)?;
        }
        ".open" => {
            let Some(target) = parts.get(1) else {
                return Err(Error::Invalid("usage: .open <path|:memory:>".into()));
            };
            let next_db = open_or_create(target)?;
            let prev = std::mem::replace(db, next_db);
            prev.close()?;
        }
        ".backup" => {
            let Some(target) = parts.get(1) else {
                return Err(Error::Invalid("usage: .backup <target.odb>".into()));
            };
            db.backup(target)?;
            writeln!(out, "OK: backup completed")?;
        }
        ".dump" => {
            let Some(target) = parts.get(1) else {
                return Err(Error::Invalid(
                    "usage: .dump <file.sql> [--dialect sqlite|mysql|postgres]".into(),
                ));
            };
            let mut dialect = opendb::ExportDialect::Sqlite;
            let mut idx = 2usize;
            while idx < parts.len() {
                match parts[idx].as_str() {
                    "--dialect" => {
                        idx += 1;
                        let val = parts.get(idx).ok_or_else(|| {
                            Error::Invalid("--dialect requires sqlite|mysql|postgres".into())
                        })?;
                        dialect = opendb::ExportDialect::parse(val)?;
                    }
                    other => {
                        return Err(Error::Invalid(format!("unknown .dump flag '{other}'")));
                    }
                }
                idx += 1;
            }
            let report = db.export_sql(target, dialect)?;
            writeln!(
                out,
                "OK: dumped {} table(s), {} row(s), {} index(es), {} view(s), {} sequence(s) ({})",
                report.tables.len(),
                report.total_rows(),
                report.indexes.len(),
                report.views.len(),
                report.sequences.len(),
                report.format
            )?;
        }
        ".migrate" => {
            let Some(source) = parts.get(1) else {
                return Err(Error::Invalid(
                    "usage: .migrate <source> [--from auto|sqlite|mysql|postgres|duckdb|parquet] [--dry-run] [--verify] [--compact-analytics] [--tables t1,t2] [--where <expr>]".into(),
                ));
            };
            let mut source_kind = opendb::MigrationSource::Auto;
            let mut mig_opts = opendb::MigrationOptions::default();
            let mut idx = 2usize;
            while idx < parts.len() {
                match parts[idx].as_str() {
                    "--from" => {
                        idx += 1;
                        let val = parts.get(idx).ok_or_else(|| {
                            Error::Invalid("--from requires a source format".into())
                        })?;
                        source_kind = opendb::MigrationSource::parse(val)?;
                    }
                    "--tables" => {
                        idx += 1;
                        let val = parts.get(idx).ok_or_else(|| {
                            Error::Invalid("--tables requires a comma-separated list".into())
                        })?;
                        mig_opts.tables = val
                            .split(',')
                            .map(|t| t.trim().to_string())
                            .filter(|t| !t.is_empty())
                            .collect();
                    }
                    "--where" => {
                        idx += 1;
                        let val = parts.get(idx).ok_or_else(|| {
                            Error::Invalid("--where requires a predicate expression".into())
                        })?;
                        mig_opts = mig_opts.where_clause(val.clone());
                    }
                    "--batch-size" => {
                        idx += 1;
                        let raw_n = parts.get(idx).ok_or_else(|| {
                            Error::Invalid("--batch-size requires an integer".into())
                        })?;
                        let n: usize = raw_n
                            .parse()
                            .map_err(|_| Error::Invalid("invalid --batch-size integer".into()))?;
                        if n == 0 {
                            return Err(Error::Invalid("--batch-size must be >= 1".into()));
                        }
                        mig_opts.batch_size = n;
                    }
                    "--dry-run" => mig_opts.dry_run = true,
                    "--verify" => mig_opts.verify = true,
                    "--compact-analytics" => mig_opts.compact_analytics = true,
                    "--no-indexes" => mig_opts.include_indexes = false,
                    "--no-views" => mig_opts.include_views = false,
                    "--no-sequences" => mig_opts.include_sequences = false,
                    other => {
                        return Err(Error::Invalid(format!("unknown .migrate flag '{other}'")));
                    }
                }
                idx += 1;
            }
            let report = db.migrate_source(source, source_kind, &mig_opts)?;
            let total = report.total_rows();
            let prefix = if report.dry_run {
                "DRY-RUN"
            } else {
                "OK: migrated"
            };
            writeln!(
                out,
                "{prefix} {} table(s), {} row(s), {} index(es), {} view(s), {} sequence(s), wal_frames={}, warnings={}, verified={}",
                report.tables.len(),
                total,
                report.indexes.len(),
                report.views.len(),
                report.sequences.len(),
                report.wal_frames_applied,
                report.warnings.len(),
                report.verified.len()
            )?;
            for w in &report.warnings {
                writeln!(
                    out,
                    "  warning [{} {}]: {}",
                    w.object_type, w.object_name, w.message
                )?;
            }
        }
        ".databases" => {
            exec_and_print(
                db,
                "SELECT name, type, path FROM opendb_databases() ORDER BY name",
                cfg,
            )?;
        }
        ".vacuum" => {
            if parts.len() > 2 {
                return Err(Error::Invalid("usage: .vacuum [<target.odb>]".into()));
            }
            if let Some(target) = parts.get(1) {
                db.vacuum_into(target)?;
                writeln!(out, "OK: vacuum into completed")?;
            } else {
                db.vacuum()?;
                writeln!(out, "OK: vacuum completed")?;
            }
        }
        ".check" => {
            let pages = db.check()?;
            writeln!(out, "OK: {pages} data pages checked")?;
        }
        ".info" => {
            let info = db.info();
            let uuid: String = info.uuid.iter().map(|b| format!("{b:02x}")).collect();
            writeln!(
                out,
                "OpenDB {}\nUUID: {uuid}\nFormat: {}\nPage size: {}\nPages: {}\nGeneration: {}\nCatalog root: {}\nTables: {}",
                cfg.version,
                info.format_version,
                info.page_size,
                info.page_count,
                info.generation,
                info.catalog_root,
                db.tables().count()
            )?;
        }
        _ => {
            return Err(Error::Invalid(format!(
                "unknown dot-command '{cmd}'; try .help"
            )));
        }
    }
    Ok(true)
}

fn exec_and_print(db: &mut Database, sql: &str, cfg: &ReplConfig) -> Result<()> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    let start = Instant::now();
    let res = db.execute(trimmed, &[])?;
    let elapsed = start.elapsed();

    let mut out = std::io::stdout().lock();
    render_result(&res, cfg, &mut out)?;
    if cfg.timer {
        writeln!(out, "Run Time (s): {:.6}", elapsed.as_secs_f64())?;
    }
    out.flush()?;
    Ok(())
}

pub fn render_result(res: &StatementResult, cfg: &ReplConfig, out: &mut impl Write) -> Result<()> {
    if res.columns.is_empty() {
        if res.affected_rows > 0 {
            match cfg.mode {
                OutputMode::Json => {
                    writeln!(
                        out,
                        "{{\"columns\":[],\"rows\":[],\"affected_rows\":{}}}",
                        res.affected_rows
                    )?;
                }
                OutputMode::Ndjson => {
                    writeln!(out, "{{\"affected_rows\":{}}}", res.affected_rows)?;
                }
                _ => writeln!(out, "{} row(s) affected", res.affected_rows)?,
            }
        }
        return Ok(());
    }

    match cfg.mode {
        OutputMode::Json => {
            let cols = res
                .columns
                .iter()
                .map(|c| super::json_string(&c.name))
                .collect::<Vec<_>>()
                .join(",");
            let rows = super::json_rows(&res.rows)?;
            writeln!(
                out,
                "{{\"columns\":[{cols}],\"rows\":[{rows}],\"affected_rows\":{}}}",
                res.affected_rows
            )?;
        }
        OutputMode::Ndjson => {
            for row in &res.rows {
                let mut pairs = Vec::with_capacity(res.columns.len());
                for (c, v) in res.columns.iter().zip(row.iter()) {
                    pairs.push(format!(
                        "{}:{}",
                        super::json_string(&c.name),
                        super::json_value(v)?
                    ));
                }
                writeln!(out, "{{{}}}", pairs.join(","))?;
            }
        }
        OutputMode::Csv => {
            if cfg.headers {
                let hdr: Vec<String> = res.columns.iter().map(|c| csv_escape(&c.name)).collect();
                writeln!(out, "{}", hdr.join(","))?;
            }
            for row in &res.rows {
                let cells: Vec<String> = row
                    .iter()
                    .map(|v| {
                        let s = format_cell(v, &cfg.null_value);
                        csv_escape(&s)
                    })
                    .collect();
                writeln!(out, "{}", cells.join(","))?;
            }
        }
        OutputMode::Line => {
            let width = res
                .columns
                .iter()
                .map(|c| display_width(&c.name))
                .max()
                .unwrap_or(1);
            for (idx, row) in res.rows.iter().enumerate() {
                if idx > 0 {
                    writeln!(out)?;
                }
                for (c, v) in res.columns.iter().zip(row.iter()) {
                    let s = format_cell(v, &cfg.null_value);
                    let pad = width.saturating_sub(display_width(&c.name));
                    writeln!(out, "{}{} = {s}", " ".repeat(pad), c.name)?;
                }
            }
        }
        OutputMode::Markdown => render_markdown(res, cfg, out)?,
        OutputMode::Box | OutputMode::Table => {
            render_grid(res, cfg, cfg.mode == OutputMode::Box, out)?
        }
    }
    Ok(())
}

fn render_markdown(res: &StatementResult, cfg: &ReplConfig, out: &mut impl Write) -> Result<()> {
    let ncols = res.columns.len();
    let mut widths: Vec<usize> = res
        .columns
        .iter()
        .map(|c| display_width(&c.name).max(1))
        .collect();
    let str_rows: Vec<Vec<String>> = res
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .map(|(i, v)| {
                    let s = format_cell(v, &cfg.null_value);
                    widths[i] = widths[i].max(display_width(&s));
                    s
                })
                .collect()
        })
        .collect();
    if cfg.headers {
        write!(out, "|")?;
        for (i, c) in res.columns.iter().enumerate() {
            write!(out, " {} |", pad_cell(&c.name, widths[i], false))?;
        }
        writeln!(out)?;
        write!(out, "|")?;
        for w in &widths {
            write!(out, " {} |", "-".repeat(*w))?;
        }
        writeln!(out)?;
    }
    for row in str_rows {
        write!(out, "|")?;
        for i in 0..ncols {
            let right = is_numeric_val(&res.columns[i].data_type, &row[i], &cfg.null_value);
            write!(out, " {} |", pad_cell(&row[i], widths[i], right))?;
        }
        writeln!(out)?;
    }
    Ok(())
}

fn render_grid(
    res: &StatementResult,
    cfg: &ReplConfig,
    unicode: bool,
    out: &mut impl Write,
) -> Result<()> {
    let ncols = res.columns.len();
    let mut widths: Vec<usize> = res
        .columns
        .iter()
        .map(|c| {
            let nw = display_width(&c.name);
            let tw = type_label(c.data_type).len();
            if cfg.headers { nw.max(tw) } else { 1 }
        })
        .collect();

    let str_rows: Vec<Vec<String>> = res
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .map(|(i, v)| {
                    let s = format_cell(v, &cfg.null_value);
                    widths[i] = widths[i].max(display_width(&s));
                    s
                })
                .collect()
        })
        .collect();

    let (tl, tm, tr, ml, mm, mr, bl, bm, br, h, v) = if unicode {
        ("┌", "┬", "┐", "├", "┼", "┤", "└", "┴", "┘", "─", "│")
    } else {
        ("+", "+", "+", "+", "+", "+", "+", "+", "+", "-", "|")
    };

    write_rule(out, tl, tm, tr, h, &widths)?;
    if cfg.headers {
        write!(out, "{v}")?;
        for (i, c) in res.columns.iter().enumerate() {
            write!(out, " {} {v}", pad_center(&c.name, widths[i]))?;
        }
        writeln!(out)?;
        if unicode {
            write!(out, "{v}")?;
            for (i, c) in res.columns.iter().enumerate() {
                write!(
                    out,
                    " {} {v}",
                    pad_center(type_label(c.data_type), widths[i])
                )?;
            }
            writeln!(out)?;
        }
        write_rule(out, ml, mm, mr, h, &widths)?;
    }
    for (r_idx, row) in str_rows.iter().enumerate() {
        write!(out, "{v}")?;
        for i in 0..ncols {
            let right = matches!(res.rows[r_idx][i], Value::Integer(_) | Value::Float(_));
            write!(out, " {} {v}", pad_cell(&row[i], widths[i], right))?;
        }
        writeln!(out)?;
    }
    write_rule(out, bl, bm, br, h, &widths)?;
    writeln!(
        out,
        "({} row{})",
        str_rows.len(),
        if str_rows.len() == 1 { "" } else { "s" }
    )?;
    Ok(())
}

fn write_rule(
    out: &mut impl Write,
    left: &str,
    mid: &str,
    right: &str,
    bar: &str,
    widths: &[usize],
) -> Result<()> {
    write!(out, "{left}")?;
    for (i, &w) in widths.iter().enumerate() {
        if i > 0 {
            write!(out, "{mid}")?;
        }
        for _ in 0..(w + 2) {
            write!(out, "{bar}")?;
        }
    }
    writeln!(out, "{right}")?;
    Ok(())
}

fn type_label(ty: DataType) -> &'static str {
    match ty {
        DataType::Integer => "bigint",
        DataType::Float => "double",
        DataType::Text => "varchar",
        DataType::Boolean => "boolean",
        DataType::Blob => "blob",
    }
}

fn format_cell(v: &Value, null_str: &str) -> String {
    match v {
        Value::Null => null_str.to_string(),
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => format!("{f}"),
        Value::Boolean(b) => b.to_string(),
        Value::Text(s) => s.replace(['\r', '\n'], " "),
        Value::Blob(b) => format!(
            "\\x{}",
            b.iter().map(|x| format!("{x:02x}")).collect::<String>()
        ),
    }
}

fn csv_escape(s: &str) -> String {
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

fn is_numeric_val(ty: &DataType, s: &str, null_str: &str) -> bool {
    matches!(ty, DataType::Integer | DataType::Float) && s != null_str
}

fn display_width(s: &str) -> usize {
    s.chars()
        .map(|c| {
            let cp = c as u32;
            if cp >= 0x1100
                && (cp <= 0x115f
                    || cp == 0x2329
                    || cp == 0x232a
                    || (0x2e80..=0xa4cf).contains(&cp) && cp != 0x303f
                    || (0xac00..=0xd7a3).contains(&cp)
                    || (0xf900..=0xfaff).contains(&cp)
                    || (0xfe10..=0xfe19).contains(&cp)
                    || (0xfe30..=0xfe6f).contains(&cp)
                    || (0xff00..=0xff60).contains(&cp)
                    || (0xffe0..=0xffe6).contains(&cp)
                    || (0x1f300..=0x1f64f).contains(&cp)
                    || (0x20000..=0x3fffd).contains(&cp))
            {
                2
            } else {
                1
            }
        })
        .sum()
}

fn pad_cell(s: &str, width: usize, right: bool) -> String {
    let w = display_width(s);
    let pad = width.saturating_sub(w);
    if right {
        format!("{}{s}", " ".repeat(pad))
    } else {
        format!("{s}{}", " ".repeat(pad))
    }
}

fn pad_center(s: &str, width: usize) -> String {
    let w = display_width(s);
    let total = width.saturating_sub(w);
    let left = total / 2;
    let right = total - left;
    format!("{}{s}{}", " ".repeat(left), " ".repeat(right))
}

fn split_shell_words(line: &str) -> Result<Vec<String>> {
    let mut words = Vec::new();
    let mut cur = String::new();
    let mut in_quote: Option<char> = None;
    let mut has_token = false;
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if let Some(q) = in_quote {
            if c == '\\'
                && q == '"'
                && let Some(nx) = chars.next()
            {
                cur.push(nx);
                continue;
            }
            if c == q {
                in_quote = None;
            } else {
                cur.push(c);
            }
        } else if c == '\'' || c == '"' {
            in_quote = Some(c);
            has_token = true;
        } else if c.is_whitespace() {
            if has_token {
                words.push(std::mem::take(&mut cur));
                has_token = false;
            }
        } else {
            cur.push(c);
            has_token = true;
        }
    }
    if in_quote.is_some() {
        return Err(Error::Invalid("unterminated quote in dot-command".into()));
    }
    if has_token {
        words.push(cur);
    }
    Ok(words)
}

pub struct SqlAccumulator {
    buf: String,
    in_single: bool,
    in_double: bool,
    block_comment: usize,
}

impl SqlAccumulator {
    pub fn new() -> Self {
        Self {
            buf: String::new(),
            in_single: false,
            in_double: false,
            block_comment: 0,
        }
    }

    pub fn is_in_statement(&self) -> bool {
        !self.buf.trim().is_empty()
    }

    pub fn push_line(&mut self, line: &str) -> Vec<String> {
        let mut completed = Vec::new();
        let chars: Vec<char> = line.chars().collect();
        let mut i = 0usize;
        let mut line_comment = false;
        while i < chars.len() {
            let c = chars[i];
            if line_comment {
                self.buf.push(c);
                i += 1;
                continue;
            }
            if self.block_comment > 0 {
                self.buf.push(c);
                if c == '*' && chars.get(i + 1) == Some(&'/') {
                    self.buf.push('/');
                    self.block_comment -= 1;
                    i += 2;
                    continue;
                }
                i += 1;
                continue;
            }
            if self.in_single {
                self.buf.push(c);
                if c == '\'' {
                    if chars.get(i + 1) == Some(&'\'') {
                        self.buf.push('\'');
                        i += 2;
                        continue;
                    }
                    self.in_single = false;
                }
                i += 1;
                continue;
            }
            if self.in_double {
                self.buf.push(c);
                if c == '"' {
                    if chars.get(i + 1) == Some(&'"') {
                        self.buf.push('"');
                        i += 2;
                        continue;
                    }
                    self.in_double = false;
                }
                i += 1;
                continue;
            }
            if c == '-' && chars.get(i + 1) == Some(&'-') {
                line_comment = true;
                self.buf.push('-');
                self.buf.push('-');
                i += 2;
                continue;
            }
            if c == '/' && chars.get(i + 1) == Some(&'*') {
                self.block_comment += 1;
                self.buf.push('/');
                self.buf.push('*');
                i += 2;
                continue;
            }
            if c == '\'' {
                self.in_single = true;
                self.buf.push(c);
                i += 1;
                continue;
            }
            if c == '"' {
                self.in_double = true;
                self.buf.push(c);
                i += 1;
                continue;
            }
            if c == ';' {
                let stmt = std::mem::take(&mut self.buf);
                let trimmed = stmt.trim();
                if !trimmed.is_empty() && !is_comment_only(trimmed) {
                    completed.push(trimmed.to_string());
                }
                i += 1;
                continue;
            }
            self.buf.push(c);
            i += 1;
        }
        if !self.buf.is_empty() {
            self.buf.push('\n');
        }
        completed
    }

    pub fn finish(&mut self) -> Option<String> {
        let rest = std::mem::take(&mut self.buf);
        let trimmed = rest.trim();
        if trimmed.is_empty() || is_comment_only(trimmed) {
            None
        } else {
            Some(trimmed.to_string())
        }
    }
}

fn is_comment_only(sql: &str) -> bool {
    let mut rem = sql.trim();
    loop {
        if let Some(after) = rem.strip_prefix("--") {
            if let Some(nl) = after.find('\n') {
                rem = after[nl + 1..].trim();
                continue;
            }
            return true;
        }
        if let Some(after) = rem.strip_prefix("/*") {
            if let Some(end) = after.find("*/") {
                rem = after[end + 2..].trim();
                continue;
            }
            return false;
        }
        return rem.is_empty();
    }
}
