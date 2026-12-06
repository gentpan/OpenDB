//! DuckDB `EXPORT DATABASE` directory importer and Parquet directory/glob bulk importer.

use super::migrate::{
    BatchInserter, MigColumnSpec, MigIndexSpec, MigTableSpec, MigViewSpec, MigrationOptions,
    MigrationReport, MigrationWarning, compact_migrated_tables, create_indexes_and_views,
    create_table_with_fallback, extract_mig_fk, finalize_verified_tables, index_sort_suffix,
    normalize_ident, normalize_mig_constant_default, object_table_name, quote_ident,
    validate_and_toposort_mig_tables,
};
use super::{FileFormat, FormatOptions, TableData, coerce_value, csv, expand_glob, json, parquet};
use crate::{Database, Error, Result};
use opendb_common::{DataType, Value};
use opendb_sql::{SqlDialect, ast, parse_dialect_statement};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
struct DuckCopyTask {
    columns: Option<Vec<String>>,
    file_path: PathBuf,
    format: Option<FileFormat>,
    header: Option<bool>,
    delimiter: Option<char>,
    quote: Option<char>,
    null_str: Option<String>,
}

#[derive(Default)]
struct DuckDirInventory {
    tables: Vec<MigTableSpec>,
    table_positions: HashMap<String, usize>,
    copies: HashMap<String, Vec<DuckCopyTask>>,
    indexes: Vec<MigIndexSpec>,
    views: Vec<MigViewSpec>,
    seq_starts: HashMap<String, i64>,
    seq_owners: HashMap<String, String>,
    warnings: Vec<MigrationWarning>,
}

fn split_duck_sql_statements(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let chars: Vec<char> = sql.chars().collect();
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut block_depth = 0usize;

    while i < chars.len() {
        let c = chars[i];
        if in_line_comment {
            if c == '\n' {
                in_line_comment = false;
                cur.push('\n');
            }
            i += 1;
            continue;
        }
        if block_depth > 0 {
            if c == '/' && chars.get(i + 1) == Some(&'*') {
                block_depth += 1;
                i += 2;
                continue;
            }
            if c == '*' && chars.get(i + 1) == Some(&'/') {
                block_depth -= 1;
                i += 2;
                continue;
            }
            i += 1;
            continue;
        }
        if in_single {
            cur.push(c);
            if c == '\'' {
                if chars.get(i + 1) == Some(&'\'') {
                    cur.push('\'');
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            cur.push(c);
            if c == '"' {
                if chars.get(i + 1) == Some(&'"') {
                    cur.push('"');
                    i += 2;
                    continue;
                }
                in_double = false;
            }
            i += 1;
            continue;
        }

        if c == '-' && chars.get(i + 1) == Some(&'-') {
            in_line_comment = true;
            i += 2;
            continue;
        }
        if c == '/' && chars.get(i + 1) == Some(&'*') {
            block_depth = 1;
            i += 2;
            continue;
        }
        if c == '\'' {
            in_single = true;
            cur.push(c);
            i += 1;
            continue;
        }
        if c == '"' {
            in_double = true;
            cur.push(c);
            i += 1;
            continue;
        }
        if c == ';' {
            let t = cur.trim();
            if !t.is_empty() {
                out.push(t.to_string());
            }
            cur.clear();
            i += 1;
            continue;
        }
        cur.push(c);
        i += 1;
    }
    let tail = cur.trim();
    if !tail.is_empty() {
        out.push(tail.to_string());
    }
    out
}

fn map_duckdb_type(
    dt: &ast::DataType,
    col_ref: &str,
    warnings: &mut Vec<MigrationWarning>,
) -> DataType {
    let raw = dt.to_string().to_ascii_lowercase();
    let base = raw.split('(').next().unwrap_or(&raw).trim();
    if matches!(
        base,
        "hugeint" | "uhugeint" | "ubigint" | "int128" | "uint64" | "uint128"
    ) {
        warnings.push(MigrationWarning {
            object_type: "type".into(),
            object_name: col_ref.to_string(),
            message: format!(
                "DuckDB {base} mapped to signed 64-bit INTEGER; values outside i64 range may overflow"
            ),
        });
        return DataType::Integer;
    }
    match dt {
        ast::DataType::Bool | ast::DataType::Boolean => DataType::Boolean,
        ast::DataType::TinyInt(_)
        | ast::DataType::UTinyInt
        | ast::DataType::SmallInt(_)
        | ast::DataType::USmallInt
        | ast::DataType::Int2(_)
        | ast::DataType::Int(_)
        | ast::DataType::Int4(_)
        | ast::DataType::Integer(_)
        | ast::DataType::IntUnsigned(_)
        | ast::DataType::Int4Unsigned(_)
        | ast::DataType::IntegerUnsigned(_)
        | ast::DataType::Int8(_)
        | ast::DataType::BigInt(_)
        | ast::DataType::Int16
        | ast::DataType::Int32
        | ast::DataType::Int64
        | ast::DataType::UInt8
        | ast::DataType::UInt16
        | ast::DataType::UInt32
        | ast::DataType::Bit(_) => DataType::Integer,
        ast::DataType::HugeInt
        | ast::DataType::UHugeInt
        | ast::DataType::UBigInt
        | ast::DataType::Int128
        | ast::DataType::UInt64
        | ast::DataType::UInt128
        | ast::DataType::BigIntUnsigned(_) => {
            warnings.push(MigrationWarning {
                object_type: "type".into(),
                object_name: col_ref.to_string(),
                message: "DuckDB 128-bit/unsigned integer mapped to signed 64-bit INTEGER".into(),
            });
            DataType::Integer
        }
        ast::DataType::Float(_)
        | ast::DataType::Float4
        | ast::DataType::Float32
        | ast::DataType::Real
        | ast::DataType::Double(_)
        | ast::DataType::DoublePrecision
        | ast::DataType::Float8
        | ast::DataType::Float64
        | ast::DataType::Decimal(_)
        | ast::DataType::Numeric(_)
        | ast::DataType::Dec(_) => DataType::Float,
        ast::DataType::Blob(_)
        | ast::DataType::Bytea
        | ast::DataType::Binary(_)
        | ast::DataType::Varbinary(_)
        | ast::DataType::Bytes(_) => DataType::Blob,
        ast::DataType::Custom(name, _) => {
            let n = name.to_string().to_ascii_lowercase();
            match n.as_str() {
                "tinyint" | "smallint" | "int1" | "int2" | "int4" | "integer" | "bigint"
                | "int8" | "utinyint" | "usmallint" | "uinteger" => DataType::Integer,
                "float" | "float4" | "double" | "float8" | "real" | "decimal" | "numeric" => {
                    DataType::Float
                }
                "bool" | "boolean" => DataType::Boolean,
                "blob" | "bytea" | "varbinary" => DataType::Blob,
                _ => DataType::Text,
            }
        }
        _ => DataType::Text,
    }
}

fn duckdb_nextval_seq_name(expr: &ast::Expr) -> Option<String> {
    if let ast::Expr::Function(f) = expr {
        let (_, fname) = object_table_name(&f.name);
        if fname.eq_ignore_ascii_case("nextval")
            && let ast::FunctionArguments::List(args) = &f.args
            && let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(first))) =
                args.args.first()
            && let ast::Expr::Value(v) = first
            && let ast::Value::SingleQuotedString(s) = &v.value
        {
            return Some(
                s.rsplit('.')
                    .next()
                    .unwrap_or(s)
                    .trim_matches('"')
                    .to_lowercase(),
            );
        }
    }
    None
}

fn duckdb_table_name(obj: &ast::ObjectName) -> String {
    let (_, tbl) = object_table_name(obj);
    tbl.to_lowercase()
}

fn parse_duck_schema_sql(dir: &Path, inv: &mut DuckDirInventory) -> Result<()> {
    let schema_path = dir.join("schema.sql");
    if !schema_path.exists() {
        return Ok(());
    }
    let content = std::fs::read_to_string(&schema_path)?;
    for stmt_str in split_duck_sql_statements(&content) {
        let upper = stmt_str.trim_start().to_ascii_uppercase();
        if upper.starts_with("CREATE SEQUENCE") {
            if let Ok(ast::Statement::CreateSequence {
                name,
                sequence_options,
                ..
            }) = parse_dialect_statement(SqlDialect::Duckdb, &stmt_str)
            {
                let seq_name = duckdb_table_name(&name);
                let mut start_val = 1i64;
                for opt in sequence_options {
                    if let ast::SequenceOptions::StartWith(expr, _) = opt
                        && let ast::Expr::Value(v) = expr
                        && let ast::Value::Number(raw, false) = v.value
                        && let Ok(n) = raw.parse::<i64>()
                    {
                        start_val = n;
                    }
                }
                if start_val > 1 {
                    inv.seq_starts.insert(seq_name, start_val.saturating_sub(1));
                }
            }
            continue;
        }
        if upper.starts_with("CREATE MACRO") || upper.starts_with("CREATE OR REPLACE MACRO") {
            inv.warnings.push(MigrationWarning {
                object_type: "macro".into(),
                object_name: stmt_str
                    .split_whitespace()
                    .nth(2)
                    .unwrap_or("macro")
                    .to_string(),
                message: "DuckDB MACRO skipped (stored macros are not migrated)".into(),
            });
            continue;
        }
        if upper.starts_with("CREATE TYPE") {
            inv.warnings.push(MigrationWarning {
                object_type: "type".into(),
                object_name: stmt_str
                    .split_whitespace()
                    .nth(2)
                    .unwrap_or("type")
                    .to_string(),
                message: "DuckDB custom TYPE skipped (mapped to TEXT/compatible scalar)".into(),
            });
            continue;
        }

        match parse_dialect_statement(SqlDialect::Duckdb, &stmt_str) {
            Ok(ast::Statement::CreateTable(ct)) => {
                let target_name = duckdb_table_name(&ct.name);
                if target_name.is_empty() {
                    continue;
                }
                let mut table_pk_cols = Vec::new();
                let mut unique_constraints = Vec::new();
                let mut table_checks = Vec::new();
                let mut foreign_keys = Vec::new();

                for constraint in &ct.constraints {
                    match constraint {
                        ast::TableConstraint::PrimaryKey(p) => {
                            table_pk_cols = p
                                .columns
                                .iter()
                                .filter_map(|ic| match &ic.column.expr {
                                    ast::Expr::Identifier(id) => {
                                        Some(normalize_ident(id).to_lowercase())
                                    }
                                    _ => None,
                                })
                                .collect();
                        }
                        ast::TableConstraint::Unique(u) => {
                            let ucols: Vec<String> = u
                                .columns
                                .iter()
                                .filter_map(|ic| match &ic.column.expr {
                                    ast::Expr::Identifier(id) => {
                                        Some(normalize_ident(id).to_lowercase())
                                    }
                                    _ => None,
                                })
                                .collect();
                            if !ucols.is_empty() {
                                unique_constraints.push(ucols);
                            }
                        }
                        ast::TableConstraint::Check(chk) => {
                            table_checks.push((*chk.expr).clone());
                        }
                        ast::TableConstraint::ForeignKey(fk) => {
                            let cols: Vec<String> = fk
                                .columns
                                .iter()
                                .map(|id| normalize_ident(id).to_lowercase())
                                .collect();
                            if let Some(fkspec) =
                                extract_mig_fk(fk, cols, &target_name, &mut inv.warnings)
                            {
                                foreign_keys.push(fkspec);
                            }
                        }
                        _ => {}
                    }
                }

                let mut cols = Vec::with_capacity(ct.columns.len());
                let mut inline_pk_cols = Vec::new();
                let mut has_autoincrement = false;
                for col in &ct.columns {
                    let cname = normalize_ident(&col.name);
                    let cname_lower = cname.to_lowercase();
                    let dt = map_duckdb_type(
                        &col.data_type,
                        &format!("{target_name}.{cname}"),
                        &mut inv.warnings,
                    );
                    let mut is_col_pk = false;
                    let mut not_null = false;
                    let mut unique = false;
                    let mut autoincrement = false;
                    let mut default_expr = None;
                    let mut col_checks = Vec::new();

                    for opt in &col.options {
                        match &opt.option {
                            ast::ColumnOption::PrimaryKey(_) => is_col_pk = true,
                            ast::ColumnOption::NotNull => not_null = true,
                            ast::ColumnOption::Unique(_) => unique = true,
                            ast::ColumnOption::Check(chk) => col_checks.push((*chk.expr).clone()),
                            ast::ColumnOption::DialectSpecific(tokens)
                                if tokens.iter().any(|t| {
                                    t.to_string().eq_ignore_ascii_case("AUTOINCREMENT")
                                }) =>
                            {
                                autoincrement = true;
                            }
                            ast::ColumnOption::Default(e) => {
                                if let Some(seq_name) = duckdb_nextval_seq_name(e) {
                                    autoincrement = true;
                                    not_null = true;
                                    inv.seq_owners.insert(seq_name, target_name.clone());
                                } else if let Some(norm) =
                                    normalize_mig_constant_default(e, Some(dt))
                                {
                                    default_expr = Some(norm);
                                } else {
                                    inv.warnings.push(MigrationWarning {
                                        object_type: "default".into(),
                                        object_name: format!("{target_name}.{cname}"),
                                        message: format!(
                                            "non-constant DuckDB DEFAULT ({e}) skipped"
                                        ),
                                    });
                                }
                            }
                            ast::ColumnOption::ForeignKey(fk) => {
                                if let Some(fkspec) = extract_mig_fk(
                                    fk,
                                    vec![cname_lower.clone()],
                                    &target_name,
                                    &mut inv.warnings,
                                ) {
                                    foreign_keys.push(fkspec);
                                }
                            }
                            _ => {}
                        }
                    }

                    if is_col_pk {
                        inline_pk_cols.push(cname_lower.clone());
                    }
                    let is_pk =
                        is_col_pk || (table_pk_cols.len() == 1 && table_pk_cols[0] == cname_lower);
                    let is_int_pk = is_pk && dt == DataType::Integer;
                    if autoincrement && is_int_pk {
                        has_autoincrement = true;
                    }
                    cols.push(MigColumnSpec {
                        name: cname,
                        data_type: Some(dt),
                        is_integer_pk: is_int_pk,
                        autoincrement: autoincrement && is_int_pk,
                        not_null: not_null || is_int_pk,
                        unique,
                        default_expr,
                        checks: col_checks,
                    });
                }

                let primary_key_cols = if !table_pk_cols.is_empty() {
                    table_pk_cols
                } else {
                    inline_pk_cols
                };
                for pk in &primary_key_cols {
                    if let Some(c) = cols.iter_mut().find(|c| c.name.eq_ignore_ascii_case(pk)) {
                        c.not_null = true;
                        if primary_key_cols.len() == 1 && c.data_type == Some(DataType::Integer) {
                            c.is_integer_pk = true;
                        }
                    }
                }

                let pos = inv.tables.len();
                inv.table_positions.insert(target_name.clone(), pos);
                inv.tables.push(MigTableSpec {
                    target_name,
                    columns: cols,
                    primary_key_cols,
                    unique_constraints,
                    checks: table_checks,
                    foreign_keys,
                    has_autoincrement,
                    sequence_watermark: None,
                });
            }
            Ok(ast::Statement::CreateIndex(ci)) => {
                let tbl = duckdb_table_name(&ci.table_name);
                let idx_name = ci
                    .name
                    .as_ref()
                    .map(duckdb_table_name)
                    .unwrap_or_else(|| format!("idx_{tbl}_{}", inv.indexes.len() + 1));
                let cols: Vec<String> = ci
                    .columns
                    .iter()
                    .filter_map(|ic| {
                        let dir = index_sort_suffix(ic);
                        match &ic.column.expr {
                            ast::Expr::Identifier(id) => {
                                Some(format!("{}{dir}", quote_ident(&normalize_ident(id))))
                            }
                            _ => None,
                        }
                    })
                    .collect();
                if !cols.is_empty() {
                    inv.indexes.push(MigIndexSpec {
                        name: idx_name,
                        table_name: tbl,
                        unique: ci.unique,
                        columns: cols,
                        predicate: ci.predicate.map(|p| p.to_string()),
                    });
                }
            }
            Ok(ast::Statement::CreateView(mut cv)) => {
                let vname = duckdb_table_name(&cv.name);
                cv.or_replace = false;
                cv.if_not_exists = false;
                cv.name = ast::ObjectName(vec![ast::ObjectNamePart::Identifier(
                    ast::Ident::with_quote('"', vname.clone()),
                )]);
                inv.views.push(MigViewSpec {
                    name: vname,
                    sql: ast::Statement::CreateView(cv).to_string(),
                });
            }
            Ok(_) => {}
            Err(e) => inv.warnings.push(MigrationWarning {
                object_type: "ddl".into(),
                object_name: "schema.sql".into(),
                message: format!("DuckDB DDL statement skipped: {e}"),
            }),
        }
    }

    for (seq_name, wm) in &inv.seq_starts {
        if let Some(tbl) = inv.seq_owners.get(seq_name)
            && let Some(&pos) = inv.table_positions.get(tbl)
        {
            inv.tables[pos].sequence_watermark =
                Some(inv.tables[pos].sequence_watermark.unwrap_or(0).max(*wm));
        }
    }

    Ok(())
}

fn resolve_duck_file_path(dir: &Path, raw_ref: &str) -> Result<PathBuf> {
    let direct = dir.join(raw_ref);
    if direct.exists() {
        return Ok(direct);
    }
    if let Some(fname) = Path::new(raw_ref).file_name() {
        let in_dir = dir.join(fname);
        if in_dir.exists() {
            return Ok(in_dir);
        }
    }
    let cwd_rel = Path::new(raw_ref);
    if cwd_rel.exists() {
        return Ok(cwd_rel.to_path_buf());
    }
    Err(Error::Invalid(format!(
        "DuckDB export referenced data file '{}' not found in '{}'",
        raw_ref,
        dir.display()
    )))
}

fn parse_duck_copy_statement(dir: &Path, stmt: &str) -> Result<Option<(String, DuckCopyTask)>> {
    let trimmed = stmt.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("COPY") {
        return Ok(None);
    }
    let Some(from_idx) = upper.find(" FROM ") else {
        return Err(Error::Invalid(format!(
            "invalid COPY statement in DuckDB load.sql: {trimmed}"
        )));
    };
    let lhs = trimmed[4..from_idx].trim();
    let (tbl_part, cols) = if let Some(open) = lhs.find('(') {
        let close = lhs
            .rfind(')')
            .ok_or_else(|| Error::Invalid("unclosed column list in DuckDB COPY".into()))?;
        let col_list = lhs[open + 1..close]
            .split(',')
            .map(|c| c.trim().trim_matches('"').to_lowercase())
            .filter(|c| !c.is_empty())
            .collect::<Vec<_>>();
        (lhs[..open].trim(), Some(col_list))
    } else {
        (lhs, None)
    };
    let table = tbl_part
        .rsplit('.')
        .next()
        .unwrap_or(tbl_part)
        .trim()
        .trim_matches('"')
        .to_lowercase();

    let after_from = trimmed[from_idx + 6..].trim_start();
    let Some(rest) = after_from.strip_prefix('\'') else {
        return Err(Error::Invalid(
            "DuckDB COPY FROM requires quoted path".into(),
        ));
    };
    let mut path_val = String::new();
    let mut chars = rest.char_indices();
    let mut after_path_idx = rest.len();
    while let Some((i, c)) = chars.next() {
        if c == '\'' {
            if chars.as_str().starts_with('\'') {
                path_val.push('\'');
                chars.next();
            } else {
                after_path_idx = i + 1;
                break;
            }
        } else {
            path_val.push(c);
        }
    }
    let resolved_path = resolve_duck_file_path(dir, &path_val)?;
    let opts_raw = rest[after_path_idx..].trim();

    let mut format = None;
    let mut header = None;
    let mut delimiter = None;
    let mut quote = None;
    let mut null_str = None;

    if let Some(inner) = opts_raw.strip_prefix('(').and_then(|s| s.strip_suffix(')')) {
        for opt in split_top_level_comma(inner) {
            let opt_t = opt.trim();
            if opt_t.is_empty() {
                continue;
            }
            let lower = opt_t.to_ascii_lowercase();
            let mut toks = opt_t.split_whitespace();
            let key = toks.next().unwrap_or("").to_ascii_lowercase();
            let val_raw = toks.collect::<Vec<_>>().join(" ");
            let val_clean = val_raw.trim().trim_matches('\'');
            if key == "format" {
                match val_clean.to_ascii_lowercase().as_str() {
                    "parquet" => format = Some(FileFormat::Parquet),
                    "csv" => format = Some(FileFormat::Csv),
                    "json" => format = Some(FileFormat::Json),
                    _ => {}
                }
            } else if key == "header" {
                header = match val_clean.to_ascii_lowercase().as_str() {
                    "" | "true" | "1" | "on" => Some(true),
                    "false" | "0" | "off" => Some(false),
                    _ => Some(true),
                };
            } else if key == "delimiter" || key == "delim" || key == "sep" {
                if let Some(ch) = val_clean.chars().next() {
                    delimiter = Some(ch);
                }
            } else if key == "quote" {
                if let Some(ch) = val_clean.chars().next() {
                    quote = Some(ch);
                }
            } else if key == "null" {
                null_str = Some(val_clean.replace("\\\\", "\\"));
            } else if lower == "parquet" {
                format = Some(FileFormat::Parquet);
            } else if lower == "csv" {
                format = Some(FileFormat::Csv);
            }
        }
    }

    Ok(Some((
        table,
        DuckCopyTask {
            columns: cols,
            file_path: resolved_path,
            format,
            header,
            delimiter,
            quote,
            null_str,
        },
    )))
}

fn split_top_level_comma(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if in_single {
            cur.push(c);
            if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    cur.push('\'');
                    chars.next();
                } else {
                    in_single = false;
                }
            }
        } else if c == '\'' {
            in_single = true;
            cur.push(c);
        } else if c == ',' {
            out.push(std::mem::take(&mut cur));
        } else {
            cur.push(c);
        }
    }
    if !cur.trim().is_empty() {
        out.push(cur);
    }
    out
}

fn read_duck_task_data(
    task: &DuckCopyTask,
    forced_types: Option<Vec<DataType>>,
) -> Result<TableData> {
    let fmt = super::detect_format(&task.file_path, task.format)?;
    let opts = FormatOptions {
        format: Some(fmt),
        header: task.header,
        delimiter: task.delimiter,
        quote: task.quote,
        null_str: task.null_str.clone(),
        compression: None,
        column_types: forced_types,
    };
    match fmt {
        FileFormat::Parquet => parquet::read_parquet_file(&task.file_path),
        FileFormat::Csv => csv::read_csv_file(&task.file_path, &opts),
        FileFormat::Json | FileFormat::Ndjson => json::read_json_file(&task.file_path, &opts),
    }
}

fn load_duckdb_directory_inventory(dir: &Path) -> Result<DuckDirInventory> {
    if !dir.is_dir() {
        return Err(Error::Invalid(format!(
            "DuckDB export source '{}' is not a directory",
            dir.display()
        )));
    }
    let mut inv = DuckDirInventory::default();
    parse_duck_schema_sql(dir, &mut inv)?;

    let load_path = dir.join("load.sql");
    if load_path.exists() {
        let load_sql = std::fs::read_to_string(&load_path)?;
        for stmt in split_duck_sql_statements(&load_sql) {
            if let Some((table, task)) = parse_duck_copy_statement(dir, &stmt)? {
                inv.copies.entry(table).or_default().push(task);
            }
        }
    } else {
        // Fallback: load all `.parquet` / `.csv` files inside directory matching stem -> table
        let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)?
            .filter_map(|e| e.ok().map(|x| x.path()))
            .filter(|p| p.is_file())
            .collect();
        entries.sort();
        for p in entries {
            let ext = p
                .extension()
                .and_then(|e| e.to_str())
                .map(str::to_ascii_lowercase)
                .unwrap_or_default();
            if matches!(ext.as_str(), "parquet" | "pq" | "csv")
                && let Some(stem) = p.file_stem().and_then(|s| s.to_str())
            {
                let tname = stem.to_lowercase();
                inv.copies.entry(tname).or_default().push(DuckCopyTask {
                    columns: None,
                    file_path: p,
                    format: None,
                    header: Some(true),
                    delimiter: None,
                    quote: None,
                    null_str: None,
                });
            }
        }
    }

    // Any table referenced in `load.sql` without an entry in `schema.sql` infers schema from data file.
    let mut missing_tables: Vec<String> = inv
        .copies
        .keys()
        .filter(|t| !inv.table_positions.contains_key(*t))
        .cloned()
        .collect();
    missing_tables.sort();
    for tname in missing_tables {
        if let Some(first_task) = inv.copies.get(&tname).and_then(|v| v.first()) {
            let td = read_duck_task_data(first_task, None)?;
            let cols = td
                .columns
                .into_iter()
                .map(|(cname, dt)| MigColumnSpec {
                    name: cname,
                    data_type: Some(dt),
                    is_integer_pk: false,
                    autoincrement: false,
                    not_null: false,
                    unique: false,
                    default_expr: None,
                    checks: Vec::new(),
                })
                .collect();
            let pos = inv.tables.len();
            inv.table_positions.insert(tname.clone(), pos);
            inv.tables.push(MigTableSpec {
                target_name: tname,
                columns: cols,
                primary_key_cols: Vec::new(),
                unique_constraints: Vec::new(),
                checks: Vec::new(),
                foreign_keys: Vec::new(),
                has_autoincrement: false,
                sequence_watermark: None,
            });
        }
    }

    Ok(inv)
}

fn filter_duck_tables(
    inv: &DuckDirInventory,
    options: &MigrationOptions,
    warnings: &mut Vec<MigrationWarning>,
) -> Result<Vec<MigTableSpec>> {
    let filter_set: HashSet<String> = options.tables.iter().map(|t| t.to_lowercase()).collect();
    let available: HashSet<String> = inv
        .tables
        .iter()
        .map(|s| s.target_name.to_lowercase())
        .collect();
    for requested in &filter_set {
        if !available.contains(requested) {
            return Err(Error::Invalid(format!(
                "table '{requested}' not found in DuckDB export"
            )));
        }
    }
    let filtered: Vec<MigTableSpec> = inv
        .tables
        .iter()
        .filter(|s| filter_set.is_empty() || filter_set.contains(&s.target_name.to_lowercase()))
        .cloned()
        .collect();
    Ok(validate_and_toposort_mig_tables(filtered, warnings))
}

fn table_spec_from_table_data(name: String, columns: &[(String, DataType)]) -> MigTableSpec {
    MigTableSpec {
        target_name: name,
        columns: columns
            .iter()
            .map(|(cname, dt)| MigColumnSpec {
                name: cname.clone(),
                data_type: Some(*dt),
                is_integer_pk: false,
                autoincrement: false,
                not_null: false,
                unique: false,
                default_expr: None,
                checks: Vec::new(),
            })
            .collect(),
        primary_key_cols: Vec::new(),
        unique_constraints: Vec::new(),
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        has_autoincrement: false,
        sequence_watermark: None,
    }
}

fn expand_parquet_targets(
    source: &str,
    options: &MigrationOptions,
) -> Result<BTreeMap<String, Vec<PathBuf>>> {
    let p = Path::new(source);
    let mut paths = if p.is_dir() {
        let mut collected: Vec<PathBuf> = std::fs::read_dir(p)?
            .filter_map(|e| e.ok().map(|x| x.path()))
            .filter(|f| {
                f.is_file()
                    && f.extension().and_then(|s| s.to_str()).is_some_and(|e| {
                        matches!(e.to_ascii_lowercase().as_str(), "parquet" | "pq")
                    })
            })
            .collect();
        collected.sort();
        if collected.is_empty() {
            return Err(Error::Invalid(format!(
                "no .parquet files found in directory '{}'",
                p.display()
            )));
        }
        collected
    } else {
        expand_glob(source)?
    };

    paths.sort();
    let mut grouped: BTreeMap<String, Vec<PathBuf>> = BTreeMap::new();
    for path in &paths {
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::Invalid("parquet file missing valid stem".into()))?
            .to_lowercase();
        grouped.entry(stem).or_default().push(path.clone());
    }

    if options.tables.is_empty() {
        return Ok(grouped);
    }

    if options.tables.len() == 1 {
        let target = options.tables[0].to_lowercase();
        if grouped.contains_key(&target) && p.is_dir() {
            grouped.retain(|k, _| k == &target);
            return Ok(grouped);
        }
        grouped.clear();
        grouped.insert(target, paths);
        return Ok(grouped);
    }

    let filter: HashSet<String> = options.tables.iter().map(|t| t.to_lowercase()).collect();
    for req in &filter {
        if !grouped.contains_key(req) {
            return Err(Error::Invalid(format!(
                "table '{req}' not found among Parquet files"
            )));
        }
    }
    grouped.retain(|k, _| filter.contains(k));
    Ok(grouped)
}

impl Database {
    /// Inspects a DuckDB `EXPORT DATABASE` directory without modifying any target DB.
    pub fn assess_duckdb_dir(
        dir: impl AsRef<Path>,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        let inv = load_duckdb_directory_inventory(dir.as_ref())?;
        let mut warnings = inv.warnings.clone();
        let specs = filter_duck_tables(&inv, options, &mut warnings)?;
        let selected: HashSet<String> = specs.iter().map(|s| s.target_name.clone()).collect();

        let mut report = MigrationReport {
            dry_run: true,
            ..Default::default()
        };
        for spec in &specs {
            let mut count = 0u64;
            if let Some(tasks) = inv.copies.get(&spec.target_name) {
                for task in tasks {
                    let td = read_duck_task_data(task, None)?;
                    count = count.saturating_add(td.rows.len() as u64);
                }
            }
            report.tables.push((spec.target_name.clone(), count));
            if options.include_sequences
                && spec.has_autoincrement
                && let Some(wm) = spec.sequence_watermark
                && wm > 0
            {
                report.sequences.push((spec.target_name.clone(), wm));
            }
        }
        if options.include_indexes {
            for idx in &inv.indexes {
                if selected.contains(&idx.table_name) {
                    report.indexes.push(idx.name.clone());
                }
            }
        }
        if options.include_views {
            for v in &inv.views {
                report.views.push(v.name.clone());
            }
        }
        report.warnings = warnings;
        Ok(report)
    }

    /// Migrates a DuckDB `EXPORT DATABASE` directory (`schema.sql` + `load.sql` + Parquet/CSV)
    /// into OpenDB.
    pub fn migrate_duckdb_dir(&mut self, dir: impl AsRef<Path>) -> Result<MigrationReport> {
        self.migrate_duckdb_dir_with_options(dir, &MigrationOptions::default())
    }

    /// Migrates a DuckDB `EXPORT DATABASE` directory with full filtering, compaction & verify.
    pub fn migrate_duckdb_dir_with_options(
        &mut self,
        dir: impl AsRef<Path>,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        if options.dry_run {
            return Self::assess_duckdb_dir(dir, options);
        }

        let inv = load_duckdb_directory_inventory(dir.as_ref())?;
        let mut warnings = inv.warnings.clone();
        let specs = filter_duck_tables(&inv, options, &mut warnings)?;
        let selected: HashSet<String> = specs.iter().map(|s| s.target_name.clone()).collect();

        let mut report = MigrationReport {
            dry_run: false,
            ..Default::default()
        };
        let mut digests: BTreeMap<String, (Vec<String>, u64, String)> = BTreeMap::new();
        let mut created_tables = Vec::with_capacity(specs.len());

        for spec in &specs {
            create_table_with_fallback(self, spec, &mut warnings)?;
            created_tables.push(spec.target_name.clone());
            let mut inserter = BatchInserter::new(self, spec, options)?;

            let col_types: Vec<DataType> = spec
                .columns
                .iter()
                .map(|c| c.data_type.unwrap_or(DataType::Text))
                .collect();

            if let Some(tasks) = inv.copies.get(&spec.target_name) {
                for task in tasks {
                    let col_map: Vec<usize> = if let Some(explicit) = &task.columns {
                        let mut map = Vec::with_capacity(explicit.len());
                        for cname in explicit {
                            let pos = spec
                                .columns
                                .iter()
                                .position(|c| c.name.eq_ignore_ascii_case(cname))
                                .ok_or_else(|| {
                                    Error::Invalid(format!(
                                        "column '{cname}' in load.sql not found in table '{}'",
                                        spec.target_name
                                    ))
                                })?;
                            map.push(pos);
                        }
                        map
                    } else {
                        (0..spec.columns.len()).collect()
                    };

                    let forced_types: Vec<DataType> =
                        col_map.iter().map(|&idx| col_types[idx]).collect();
                    let td = read_duck_task_data(task, Some(forced_types))?;
                    for raw_row in td.rows {
                        let mut full_row = vec![Value::Null; spec.columns.len()];
                        for (src_idx, val) in raw_row.into_iter().enumerate() {
                            if let Some(&dst_idx) = col_map.get(src_idx) {
                                full_row[dst_idx] = coerce_value(val, col_types[dst_idx]);
                            }
                        }
                        inserter.push(self, full_row)?;
                    }
                }
            }

            let (total_rows, max_auto_pk, opt_digest) = inserter.finish(self)?;
            if options.include_sequences && spec.has_autoincrement {
                let seq_val = spec.sequence_watermark.unwrap_or(0).max(max_auto_pk);
                if seq_val > 0 {
                    self.set_sql_sequence(&spec.target_name, seq_val)?;
                    report.sequences.push((spec.target_name.clone(), seq_val));
                }
            }
            report.tables.push((spec.target_name.clone(), total_rows));
            if let Some(hash) = opt_digest {
                digests.insert(
                    spec.target_name.clone(),
                    (spec.col_names(), total_rows, hash),
                );
            }
        }

        if options.compact_analytics {
            compact_migrated_tables(self, &created_tables, &mut warnings);
        }

        create_indexes_and_views(
            self,
            &selected,
            &inv.indexes,
            &inv.views,
            options,
            &mut report,
            &mut warnings,
        );
        finalize_verified_tables(self, digests, &mut report)?;
        report.warnings = warnings;
        Ok(report)
    }

    pub(crate) fn assess_parquet_source(
        source: &str,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        let groups = expand_parquet_targets(source, options)?;
        let mut report = MigrationReport {
            dry_run: true,
            ..Default::default()
        };
        for (tname, paths) in groups {
            let mut count = 0u64;
            for p in paths {
                let td = parquet::read_parquet_file(&p)?;
                count = count.saturating_add(td.rows.len() as u64);
            }
            report.tables.push((tname, count));
        }
        Ok(report)
    }

    pub(crate) fn migrate_parquet_source(
        &mut self,
        source: &str,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        if options.dry_run {
            return Self::assess_parquet_source(source, options);
        }
        let groups = expand_parquet_targets(source, options)?;
        let mut warnings = Vec::new();
        let mut report = MigrationReport {
            dry_run: false,
            ..Default::default()
        };
        let mut digests: BTreeMap<String, (Vec<String>, u64, String)> = BTreeMap::new();
        let mut created_tables = Vec::new();

        for (tname, paths) in groups {
            let mut parts = Vec::with_capacity(paths.len());
            for p in paths {
                parts.push(parquet::read_parquet_file(&p)?);
            }
            let unified = super::unify_tables(parts)?;
            let spec = table_spec_from_table_data(tname.clone(), &unified.columns);
            create_table_with_fallback(self, &spec, &mut warnings)?;
            created_tables.push(tname.clone());

            let mut inserter = BatchInserter::new(self, &spec, options)?;
            for row in unified.rows {
                inserter.push(self, row)?;
            }
            let (total_rows, _, opt_digest) = inserter.finish(self)?;
            report.tables.push((tname.clone(), total_rows));
            if let Some(hash) = opt_digest {
                digests.insert(tname, (spec.col_names(), total_rows, hash));
            }
        }

        if options.compact_analytics {
            compact_migrated_tables(self, &created_tables, &mut warnings);
        }
        finalize_verified_tables(self, digests, &mut report)?;
        report.warnings = warnings;
        Ok(report)
    }
}
