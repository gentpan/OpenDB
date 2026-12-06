//! Pure safe-Rust PostgreSQL migrator: offline `pg_dump` SQL + online PGWire v3.0 (`postgres://`).

use super::coerce_value;
use super::migrate::{
    BatchInserter, ConnUrl, MigColumnSpec, MigForeignKey, MigIndexSpec, MigTableSpec, MigViewSpec,
    MigrationOptions, MigrationReport, MigrationWarning, create_indexes_and_views,
    create_table_with_fallback, decode_hex_bytes, extract_mig_fk, finalize_verified_tables,
    index_sort_suffix, normalize_ident, normalize_mig_constant_default, object_table_name,
    parse_connection_url, parse_text_cell, quote_ident, strip_where_prefix,
    validate_and_toposort_mig_tables,
};
use super::wire_crypto::{
    base64_decode, base64_encode, constant_time_eq, hmac_sha256, md5_hex, pbkdf2_hmac_sha256,
    sha256,
};
use crate::{Database, Error, Result};
use opendb_common::{DataType, Value};
use opendb_sql::{SqlDialect, ast, parse_dialect_statement};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::TcpStream;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const MAX_PG_DDL_BYTES: usize = 8 * 1024 * 1024;
const MAX_PG_WIRE_PACKET: usize = 64 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Offline `pg_dump` SQL Importer (`pg_dump --format=plain` / `COPY` / `INSERT`)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct PgCopyRange {
    columns: Option<Vec<String>>,
    start: u64,
    end: u64,
}

#[derive(Clone, Debug)]
struct PgInsertRange {
    start: u64,
    end: u64,
}

#[derive(Default)]
struct PgDumpInventory {
    tables: Vec<MigTableSpec>,
    table_positions: HashMap<String, usize>,
    copies: HashMap<String, Vec<PgCopyRange>>,
    inserts: HashMap<String, Vec<PgInsertRange>>,
    indexes: Vec<MigIndexSpec>,
    views: Vec<MigViewSpec>,
    seq_owners: HashMap<String, (String, String)>,
    seq_watermarks: HashMap<String, i64>,
    warnings: Vec<MigrationWarning>,
}

fn pg_unqualified_name(
    obj: &ast::ObjectName,
    kind: &str,
    warnings: &mut Vec<MigrationWarning>,
) -> String {
    let (schema, name) = object_table_name(obj);
    let lower = name.to_lowercase();
    if let Some(s) = schema {
        let s_low = s.to_lowercase();
        if s_low != "public" && s_low != "pg_catalog" {
            warnings.push(MigrationWarning {
                object_type: "schema".into(),
                object_name: format!("{s}.{lower}"),
                message: format!(
                    "PostgreSQL schema prefix '{s}.' on {kind} mapped to OpenDB root table '{lower}'"
                ),
            });
        }
    }
    lower
}

fn map_pg_type_str(raw: &str) -> (DataType, bool) {
    let lower = raw.trim().to_ascii_lowercase();
    let base = lower.split('(').next().unwrap_or(&lower).trim();
    match base {
        "bool" | "boolean" => (DataType::Boolean, false),
        "smallserial" | "serial" | "serial2" | "serial4" | "bigserial" | "serial8" => {
            (DataType::Integer, true)
        }
        "int2" | "smallint" | "int" | "int4" | "integer" | "int8" | "bigint" | "oid" | "int16"
        | "int32" | "int64" | "hugeint" => (DataType::Integer, false),
        "float4" | "real" | "float8" | "double" | "double precision" | "numeric" | "decimal"
        | "dec" | "money" | "float32" | "float64" => (DataType::Float, false),
        "bytea" | "binary" | "varbinary" | "blob" | "bytes" => (DataType::Blob, false),
        _ => (DataType::Text, false),
    }
}

fn map_pg_ast_type(dt: &ast::DataType) -> (DataType, bool) {
    match dt {
        ast::DataType::Bool | ast::DataType::Boolean => (DataType::Boolean, false),
        ast::DataType::Int2(_)
        | ast::DataType::SmallInt(_)
        | ast::DataType::Int(_)
        | ast::DataType::Int4(_)
        | ast::DataType::Integer(_)
        | ast::DataType::Int8(_)
        | ast::DataType::BigInt(_)
        | ast::DataType::Int16
        | ast::DataType::Int32
        | ast::DataType::Int64
        | ast::DataType::HugeInt => (DataType::Integer, false),
        ast::DataType::Float(_)
        | ast::DataType::Float4
        | ast::DataType::Float8
        | ast::DataType::Float32
        | ast::DataType::Float64
        | ast::DataType::Real
        | ast::DataType::Double(_)
        | ast::DataType::DoublePrecision
        | ast::DataType::Decimal(_)
        | ast::DataType::Numeric(_)
        | ast::DataType::Dec(_) => (DataType::Float, false),
        ast::DataType::Bytea
        | ast::DataType::Binary(_)
        | ast::DataType::Varbinary(_)
        | ast::DataType::Blob(_)
        | ast::DataType::Bytes(_) => (DataType::Blob, false),
        ast::DataType::Custom(name, _) => map_pg_type_str(&name.to_string()),
        _ => (DataType::Text, false),
    }
}

fn pg_nextval_sequence_name(expr: &ast::Expr) -> Option<String> {
    if let ast::Expr::Function(f) = expr {
        let (_, fn_name) = object_table_name(&f.name);
        if fn_name.eq_ignore_ascii_case("nextval")
            && let ast::FunctionArguments::List(args) = &f.args
            && let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(first))) =
                args.args.first()
        {
            return extract_seq_name_from_expr(first);
        }
    }
    None
}

fn extract_seq_name_from_expr(expr: &ast::Expr) -> Option<String> {
    match expr {
        ast::Expr::Cast { expr: inner, .. } | ast::Expr::Nested(inner) => {
            extract_seq_name_from_expr(inner)
        }
        ast::Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(s) => Some(normalize_seq_name_str(s)),
            _ => None,
        },
        _ => None,
    }
}

fn normalize_seq_name_str(raw: &str) -> String {
    let trimmed = raw.trim().trim_matches(|c| c == '\'' || c == '"');
    let no_regclass = trimmed.split("::").next().unwrap_or(trimmed).trim();
    no_regclass
        .rsplit('.')
        .next()
        .unwrap_or(no_regclass)
        .trim_matches('"')
        .to_lowercase()
}

fn clean_pg_predicate(expr: &ast::Expr) -> String {
    match expr {
        ast::Expr::Cast { expr: inner, .. } => clean_pg_predicate(inner),
        ast::Expr::Nested(inner) => format!("({})", clean_pg_predicate(inner)),
        other => other.to_string(),
    }
}

fn index_col_names_pg(cols: &[ast::IndexColumn]) -> Vec<String> {
    cols.iter()
        .filter_map(|ic| match &ic.column.expr {
            ast::Expr::Identifier(id) => Some(normalize_ident(id).to_lowercase()),
            _ => None,
        })
        .collect()
}

fn parse_pg_create_table(ct: &ast::CreateTable, inv: &mut PgDumpInventory) {
    let target_name = pg_unqualified_name(&ct.name, "table", &mut inv.warnings);
    if target_name.is_empty() {
        return;
    }

    let mut table_pk_cols: Vec<String> = Vec::new();
    let mut unique_constraints: Vec<Vec<String>> = Vec::new();
    let mut table_checks: Vec<ast::Expr> = Vec::new();
    let mut foreign_keys: Vec<MigForeignKey> = Vec::new();

    for constraint in &ct.constraints {
        match constraint {
            ast::TableConstraint::PrimaryKey(p) => {
                table_pk_cols = index_col_names_pg(&p.columns);
            }
            ast::TableConstraint::Unique(u) => {
                let ucols = index_col_names_pg(&u.columns);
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
                if let Some(fkspec) = extract_mig_fk(fk, cols, &target_name, &mut inv.warnings) {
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
        let (dt, is_serial) = map_pg_ast_type(&col.data_type);
        let mut is_col_pk = false;
        let mut not_null = is_serial;
        let mut unique = false;
        let mut autoincrement = is_serial;
        let mut default_expr = None;
        let mut col_checks = Vec::new();

        for opt in &col.options {
            match &opt.option {
                ast::ColumnOption::PrimaryKey(_) => is_col_pk = true,
                ast::ColumnOption::NotNull => not_null = true,
                ast::ColumnOption::Unique(_) => unique = true,
                ast::ColumnOption::Check(chk) => col_checks.push((*chk.expr).clone()),
                ast::ColumnOption::Generated {
                    generation_expr: None,
                    ..
                } => {
                    if dt == DataType::Integer {
                        autoincrement = true;
                        not_null = true;
                    }
                }
                ast::ColumnOption::Generated {
                    generation_expr: Some(_),
                    ..
                } => {
                    inv.warnings.push(MigrationWarning {
                        object_type: "column".into(),
                        object_name: format!("{target_name}.{cname}"),
                        message: "PostgreSQL generated column treated as materialized column"
                            .into(),
                    });
                }
                ast::ColumnOption::Default(e) => {
                    if let Some(seq_name) = pg_nextval_sequence_name(e) {
                        autoincrement = true;
                        not_null = true;
                        inv.seq_owners
                            .insert(seq_name, (target_name.clone(), cname_lower.clone()));
                    } else if let Some(norm) = normalize_mig_constant_default(e, Some(dt)) {
                        default_expr = Some(norm);
                    } else {
                        inv.warnings.push(MigrationWarning {
                            object_type: "default".into(),
                            object_name: format!("{target_name}.{cname}"),
                            message: format!("non-constant PostgreSQL DEFAULT ({e}) skipped"),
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

        if is_serial {
            inv.seq_owners.insert(
                format!("{target_name}_{cname_lower}_seq"),
                (target_name.clone(), cname_lower.clone()),
            );
        }

        if is_col_pk {
            inline_pk_cols.push(cname_lower.clone());
        }
        let is_pk = is_col_pk || (table_pk_cols.len() == 1 && table_pk_cols[0] == cname_lower);
        if autoincrement && dt == DataType::Integer {
            has_autoincrement = true;
        }
        cols.push(MigColumnSpec {
            name: cname,
            data_type: Some(dt),
            is_integer_pk: is_pk && dt == DataType::Integer,
            autoincrement: autoincrement && dt == DataType::Integer,
            not_null: not_null || is_pk,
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
    for pk_col in &primary_key_cols {
        if let Some(col) = cols
            .iter_mut()
            .find(|c| c.name.eq_ignore_ascii_case(pk_col))
        {
            col.not_null = true;
            if primary_key_cols.len() == 1 && col.data_type == Some(DataType::Integer) {
                col.is_integer_pk = true;
            }
        }
    }

    let spec = MigTableSpec {
        target_name: target_name.clone(),
        columns: cols,
        primary_key_cols,
        unique_constraints,
        checks: table_checks,
        foreign_keys,
        has_autoincrement,
        sequence_watermark: None,
    };
    let pos = inv.tables.len();
    inv.table_positions.insert(target_name, pos);
    inv.tables.push(spec);
}

fn apply_pg_alter_table(at: &ast::AlterTable, inv: &mut PgDumpInventory) {
    let tbl_name = pg_unqualified_name(&at.name, "table", &mut inv.warnings);
    let Some(&pos) = inv.table_positions.get(&tbl_name) else {
        return;
    };
    for op in &at.operations {
        match op {
            ast::AlterTableOperation::AddConstraint { constraint, .. } => match constraint {
                ast::TableConstraint::PrimaryKey(p) => {
                    let pk = index_col_names_pg(&p.columns);
                    inv.tables[pos].primary_key_cols = pk.clone();
                    for c in &mut inv.tables[pos].columns {
                        if pk.iter().any(|pcol| c.name.eq_ignore_ascii_case(pcol)) {
                            c.not_null = true;
                            if pk.len() == 1 && c.data_type == Some(DataType::Integer) {
                                c.is_integer_pk = true;
                            }
                        }
                    }
                }
                ast::TableConstraint::Unique(u) => {
                    let ucols = index_col_names_pg(&u.columns);
                    if !ucols.is_empty() {
                        inv.tables[pos].unique_constraints.push(ucols);
                    }
                }
                ast::TableConstraint::ForeignKey(fk) => {
                    let cols: Vec<String> = fk
                        .columns
                        .iter()
                        .map(|id| normalize_ident(id).to_lowercase())
                        .collect();
                    if let Some(fkspec) = extract_mig_fk(fk, cols, &tbl_name, &mut inv.warnings) {
                        inv.tables[pos].foreign_keys.push(fkspec);
                    }
                }
                ast::TableConstraint::Check(chk) => {
                    inv.tables[pos].checks.push((*chk.expr).clone());
                }
                _ => {}
            },
            ast::AlterTableOperation::AlterColumn { column_name, op } => {
                let col_name = normalize_ident(column_name).to_lowercase();
                if let Some(col) = inv.tables[pos]
                    .columns
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(&col_name))
                {
                    match op {
                        ast::AlterColumnOperation::SetNotNull => col.not_null = true,
                        ast::AlterColumnOperation::DropNotNull => col.not_null = false,
                        ast::AlterColumnOperation::SetDefault { value } => {
                            if let Some(seq_name) = pg_nextval_sequence_name(value) {
                                if col.data_type == Some(DataType::Integer) {
                                    col.autoincrement = true;
                                    inv.tables[pos].has_autoincrement = true;
                                }
                                inv.seq_owners
                                    .insert(seq_name, (tbl_name.clone(), col_name));
                            } else if let Some(norm) =
                                normalize_mig_constant_default(value, col.data_type)
                            {
                                col.default_expr = Some(norm);
                            }
                        }
                        ast::AlterColumnOperation::AddGenerated { .. }
                            if col.data_type == Some(DataType::Integer) =>
                        {
                            col.autoincrement = true;
                            col.not_null = true;
                            inv.tables[pos].has_autoincrement = true;
                        }
                        _ => {}
                    }
                }
            }
            ast::AlterTableOperation::OwnerTo { .. } => {}
            _ => {}
        }
    }
}

fn handle_pg_sequence_stmt(stmt_str: &str, inv: &mut PgDumpInventory) {
    // Handle:
    // - ALTER SEQUENCE [schema.]seq OWNED BY [schema.]tbl.col
    // - ALTER SEQUENCE [schema.]seq RESTART WITH N
    // - SELECT pg_catalog.setval('...', val, is_called)
    let upper = stmt_str.to_ascii_uppercase();
    if upper.starts_with("ALTER SEQUENCE") {
        let rest = stmt_str["ALTER SEQUENCE".len()..].trim();
        let rest_no_if = if rest.len() >= 9 && rest[..9].eq_ignore_ascii_case("IF EXISTS") {
            rest[9..].trim_start()
        } else {
            rest
        };
        let mut tokens = rest_no_if.split_whitespace();
        let Some(seq_raw) = tokens.next() else {
            return;
        };
        let seq_name = normalize_seq_name_str(seq_raw);
        let tail = rest_no_if[seq_raw.len()..].trim();
        let tail_upper = tail.to_ascii_uppercase();
        if let Some(idx) = tail_upper.find("OWNED BY") {
            let target = tail[idx + "OWNED BY".len()..].trim();
            if !target.eq_ignore_ascii_case("NONE") {
                let parts: Vec<String> = target
                    .split('.')
                    .map(|p| p.trim().trim_matches('"').to_lowercase())
                    .collect();
                if parts.len() >= 2 {
                    let tbl = parts[parts.len() - 2].clone();
                    let col = parts[parts.len() - 1].clone();
                    inv.seq_owners
                        .insert(seq_name.clone(), (tbl.clone(), col.clone()));
                    if let Some(&pos) = inv.table_positions.get(&tbl)
                        && let Some(c) = inv.tables[pos]
                            .columns
                            .iter_mut()
                            .find(|c| c.name.eq_ignore_ascii_case(&col))
                        && c.data_type == Some(DataType::Integer)
                    {
                        c.autoincrement = true;
                        inv.tables[pos].has_autoincrement = true;
                    }
                }
            }
        } else if let Some(idx) = tail_upper.find("RESTART") {
            let mut after = tail[idx + "RESTART".len()..].trim_start();
            if after.len() >= 4 && after[..4].eq_ignore_ascii_case("WITH") {
                after = after[4..].trim_start();
            }
            if let Some(num_tok) = after.split_whitespace().next()
                && let Ok(n) = num_tok.parse::<i64>()
                && n > 1
            {
                inv.seq_watermarks.insert(seq_name, n.saturating_sub(1));
            }
        }
        return;
    }

    if let Ok(ast::Statement::Query(q)) = parse_dialect_statement(SqlDialect::Postgres, stmt_str)
        && let ast::SetExpr::Select(sel) = &*q.body
        && let Some(ast::SelectItem::UnnamedExpr(ast::Expr::Function(f))) = sel.projection.first()
    {
        let (_, fname) = object_table_name(&f.name);
        if fname.eq_ignore_ascii_case("setval")
            && let ast::FunctionArguments::List(args) = &f.args
            && args.args.len() >= 2
        {
            let seq_expr = match &args.args[0] {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => e,
                _ => return,
            };
            let val_expr = match &args.args[1] {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => e,
                _ => return,
            };
            let Some(seq_name) = extract_seq_name_from_expr(seq_expr) else {
                return;
            };
            let Some(val) = eval_pg_int_expr(val_expr) else {
                return;
            };
            let is_called = match args.args.get(2) {
                Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast::Expr::Value(
                    v,
                )))) => !matches!(v.value, ast::Value::Boolean(false)),
                _ => true,
            };
            let wm = if is_called {
                val
            } else {
                val.saturating_sub(1)
            };
            if wm > 0 {
                inv.seq_watermarks.insert(seq_name, wm);
            }
        }
    }
}

fn eval_pg_int_expr(expr: &ast::Expr) -> Option<i64> {
    match expr {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::Number(raw, false) => raw.parse::<i64>().ok(),
            _ => None,
        },
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } => eval_pg_int_expr(expr).map(|v| v.wrapping_neg()),
        ast::Expr::Nested(inner) | ast::Expr::Cast { expr: inner, .. } => eval_pg_int_expr(inner),
        _ => None,
    }
}

fn parse_pg_copy_header(stmt: &str) -> Option<(String, Option<Vec<String>>)> {
    // Expected form: COPY [ONLY] [schema.]table [(col1, col2)] FROM stdin [WITH ...]
    let trimmed = stmt.trim();
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("COPY") {
        return None;
    }
    let from_idx = upper.rfind("FROM")?;
    let after_from = trimmed[from_idx + 4..].trim_start();
    if !after_from.to_ascii_uppercase().starts_with("STDIN") {
        return None;
    }

    let mut head = trimmed[4..from_idx].trim();
    if head.len() >= 4 && head[..4].eq_ignore_ascii_case("ONLY") {
        let after_only = &head[4..];
        if after_only.starts_with(char::is_whitespace) {
            head = after_only.trim_start();
        }
    }

    let (tbl_part, cols) = if let Some(paren_open) = head.find('(') {
        let paren_close = head.rfind(')')?;
        if paren_close <= paren_open {
            return None;
        }
        let col_list = head[paren_open + 1..paren_close]
            .split(',')
            .map(|c| c.trim().trim_matches('"').to_lowercase())
            .filter(|c| !c.is_empty())
            .collect::<Vec<_>>();
        (head[..paren_open].trim(), Some(col_list))
    } else {
        (head, None)
    };

    let tbl_clean = tbl_part
        .split('.')
        .next_back()
        .unwrap_or(tbl_part)
        .trim()
        .trim_matches('"')
        .to_lowercase();
    if tbl_clean.is_empty() {
        return None;
    }
    Some((tbl_clean, cols))
}

fn parse_pg_dollar_tag(bytes: &[u8], start: usize) -> Option<Vec<u8>> {
    if bytes.get(start) != Some(&b'$') {
        return None;
    }
    if bytes.get(start + 1) == Some(&b'$') {
        return Some(b"$$".to_vec());
    }
    let first = *bytes.get(start + 1)?;
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return None;
    }
    let mut end = start + 2;
    while end < bytes.len() && end - start <= 64 {
        let c = bytes[end];
        if c == b'$' {
            return Some(bytes[start..=end].to_vec());
        }
        if !(c.is_ascii_alphanumeric() || c == b'_') {
            return None;
        }
        end += 1;
    }
    None
}

fn pg_keyword_starts_with(s: &str, kw: &str) -> bool {
    let t = s.trim_start();
    t.len() >= kw.len()
        && t[..kw.len()].eq_ignore_ascii_case(kw)
        && t.as_bytes()
            .get(kw.len())
            .is_none_or(|b| b.is_ascii_whitespace() || matches!(b, b'(' | b'"' | b';'))
}

fn extract_pg_insert_table_name(prefix: &str) -> Option<String> {
    let trimmed = prefix.trim_start();
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("INSERT") {
        return None;
    }
    let mut rest = trimmed[6..].trim_start();
    if rest.len() >= 4 && rest[..4].eq_ignore_ascii_case("INTO") {
        rest = rest[4..].trim_start();
    }
    let before_open = rest.split('(').next().unwrap_or(rest).trim();
    let tok = before_open.split_whitespace().next()?;
    let tbl = tok
        .rsplit('.')
        .next()
        .unwrap_or(tok)
        .trim_matches('"')
        .to_lowercase();
    (!tbl.is_empty()).then_some(tbl)
}

fn scan_pg_dump_inventory(path: &Path) -> Result<PgDumpInventory> {
    let mut reader = BufReader::with_capacity(64 * 1024, File::open(path)?);
    let mut inv = PgDumpInventory::default();
    let mut file_pos = 0u64;

    let mut stmt_bytes = Vec::<u8>::new();
    let mut stmt_start: Option<u64> = None;
    let mut is_insert_stmt = false;
    let mut insert_prefix = Vec::<u8>::new();
    let mut in_single = false;
    let mut single_is_e = false;
    let mut escaped = false;
    let mut in_double = false;
    let mut block_depth = 0usize;
    let mut dollar_tag: Option<Vec<u8>> = None;

    let mut reading_copy: Option<(String, Option<Vec<String>>, u64)> = None;
    let mut line_buf = Vec::<u8>::new();

    loop {
        line_buf.clear();
        let n = reader.read_until(b'\n', &mut line_buf)?;
        if n == 0 {
            break;
        }
        let line_start = file_pos;
        file_pos += n as u64;

        if let Some((copy_tbl, copy_cols, copy_data_start)) = reading_copy.take() {
            let trimmed = line_buf
                .strip_suffix(b"\n")
                .unwrap_or(&line_buf)
                .strip_suffix(b"\r")
                .unwrap_or_else(|| line_buf.strip_suffix(b"\n").unwrap_or(&line_buf));
            if trimmed == b"\\." {
                inv.copies.entry(copy_tbl).or_default().push(PgCopyRange {
                    columns: copy_cols,
                    start: copy_data_start,
                    end: line_start,
                });
            } else {
                reading_copy = Some((copy_tbl, copy_cols, copy_data_start));
            }
            continue;
        }

        let bytes = &line_buf;
        let mut i = 0usize;
        while i < bytes.len() {
            let b = bytes[i];
            let byte_off = line_start + i as u64;

            if block_depth > 0 {
                if !is_insert_stmt && stmt_bytes.len() < MAX_PG_DDL_BYTES {
                    stmt_bytes.push(b);
                }
                if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    block_depth += 1;
                    if !is_insert_stmt && stmt_bytes.len() < MAX_PG_DDL_BYTES {
                        stmt_bytes.push(b'*');
                    }
                    i += 2;
                    continue;
                }
                if b == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    block_depth -= 1;
                    if !is_insert_stmt && stmt_bytes.len() < MAX_PG_DDL_BYTES {
                        stmt_bytes.push(b'/');
                    }
                    i += 2;
                    continue;
                }
                i += 1;
                continue;
            }

            if let Some(ref tag) = dollar_tag {
                if !is_insert_stmt && stmt_bytes.len() < MAX_PG_DDL_BYTES {
                    stmt_bytes.push(b);
                }
                if b == b'$' && bytes[i..].starts_with(tag) {
                    if !is_insert_stmt && stmt_bytes.len() + tag.len() - 1 <= MAX_PG_DDL_BYTES {
                        stmt_bytes.extend_from_slice(&tag[1..]);
                    }
                    i += tag.len();
                    dollar_tag = None;
                    continue;
                }
                i += 1;
                continue;
            }

            if in_single {
                if !is_insert_stmt && stmt_bytes.len() < MAX_PG_DDL_BYTES {
                    stmt_bytes.push(b);
                }
                if single_is_e {
                    if escaped {
                        escaped = false;
                    } else if b == b'\\' {
                        escaped = true;
                    } else if b == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            if !is_insert_stmt && stmt_bytes.len() < MAX_PG_DDL_BYTES {
                                stmt_bytes.push(b'\'');
                            }
                            i += 2;
                            continue;
                        }
                        in_single = false;
                        single_is_e = false;
                    }
                } else if b == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        if !is_insert_stmt && stmt_bytes.len() < MAX_PG_DDL_BYTES {
                            stmt_bytes.push(b'\'');
                        }
                        i += 2;
                        continue;
                    }
                    in_single = false;
                }
                i += 1;
                continue;
            }

            if in_double {
                if !is_insert_stmt && stmt_bytes.len() < MAX_PG_DDL_BYTES {
                    stmt_bytes.push(b);
                }
                if insert_prefix.len() < 256 {
                    insert_prefix.push(b);
                }
                if b == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') {
                        if !is_insert_stmt && stmt_bytes.len() < MAX_PG_DDL_BYTES {
                            stmt_bytes.push(b'"');
                        }
                        i += 2;
                        continue;
                    }
                    in_double = false;
                }
                i += 1;
                continue;
            }

            // Outside quotes & comments
            if stmt_start.is_none() {
                if b.is_ascii_whitespace() {
                    i += 1;
                    continue;
                }
                if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                    break; // rest of line is comment
                }
                if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    block_depth = 1;
                    i += 2;
                    continue;
                }
                stmt_start = Some(byte_off);
                stmt_bytes.clear();
                insert_prefix.clear();
                is_insert_stmt = false;
            } else {
                if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                    break;
                }
                if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    block_depth = 1;
                    i += 2;
                    continue;
                }
            }

            if (b == b'E' || b == b'e') && bytes.get(i + 1) == Some(&b'\'') {
                in_single = true;
                single_is_e = true;
                escaped = false;
                if !is_insert_stmt && stmt_bytes.len() + 2 <= MAX_PG_DDL_BYTES {
                    stmt_bytes.push(b);
                    stmt_bytes.push(b'\'');
                }
                i += 2;
                continue;
            }
            if b == b'\'' {
                in_single = true;
                single_is_e = false;
                if !is_insert_stmt && stmt_bytes.len() < MAX_PG_DDL_BYTES {
                    stmt_bytes.push(b);
                }
                i += 1;
                continue;
            }
            if b == b'"' {
                in_double = true;
                if !is_insert_stmt && stmt_bytes.len() < MAX_PG_DDL_BYTES {
                    stmt_bytes.push(b);
                }
                if insert_prefix.len() < 256 {
                    insert_prefix.push(b);
                }
                i += 1;
                continue;
            }
            if b == b'$'
                && let Some(tag) = parse_pg_dollar_tag(bytes, i)
            {
                if !is_insert_stmt && stmt_bytes.len() + tag.len() <= MAX_PG_DDL_BYTES {
                    stmt_bytes.extend_from_slice(&tag);
                }
                i += tag.len();
                dollar_tag = Some(tag);
                continue;
            }

            if b == b';' {
                if let Some(st) = stmt_start.take() {
                    if is_insert_stmt {
                        let pfx = String::from_utf8_lossy(&insert_prefix);
                        if let Some(tbl) = extract_pg_insert_table_name(&pfx) {
                            inv.inserts.entry(tbl).or_default().push(PgInsertRange {
                                start: st,
                                end: byte_off,
                            });
                        }
                    } else {
                        let stmt_str = String::from_utf8_lossy(&stmt_bytes).into_owned();
                        if let Some((copy_tbl, copy_cols)) = parse_pg_copy_header(&stmt_str) {
                            // `pg_dump` places data immediately on lines after `COPY ... FROM stdin;\n`
                            reading_copy = Some((copy_tbl, copy_cols, file_pos));
                        } else {
                            process_pg_ddl_statement(&stmt_str, &mut inv);
                        }
                    }
                }
                stmt_bytes.clear();
                insert_prefix.clear();
                is_insert_stmt = false;
                i += 1;
                continue;
            }

            if insert_prefix.len() < 256 {
                insert_prefix.push(b);
                if !is_insert_stmt && (7..=16).contains(&insert_prefix.len()) {
                    let s = String::from_utf8_lossy(&insert_prefix);
                    if pg_keyword_starts_with(&s, "INSERT") {
                        is_insert_stmt = true;
                        stmt_bytes.clear();
                    }
                }
            }
            if !is_insert_stmt && stmt_bytes.len() < MAX_PG_DDL_BYTES {
                stmt_bytes.push(b);
            }
            i += 1;
        }
    }

    if let Some(st) = stmt_start.take() {
        if is_insert_stmt {
            let pfx = String::from_utf8_lossy(&insert_prefix);
            if let Some(tbl) = extract_pg_insert_table_name(&pfx) {
                inv.inserts.entry(tbl).or_default().push(PgInsertRange {
                    start: st,
                    end: file_pos,
                });
            }
        } else {
            let stmt_str = String::from_utf8_lossy(&stmt_bytes).into_owned();
            process_pg_ddl_statement(&stmt_str, &mut inv);
        }
    }

    // Attach collected sequence watermarks to their owning tables.
    for (seq_name, wm) in &inv.seq_watermarks {
        if let Some((tbl, _col)) = inv.seq_owners.get(seq_name) {
            if let Some(&pos) = inv.table_positions.get(tbl) {
                let cur = inv.tables[pos].sequence_watermark.unwrap_or(0);
                inv.tables[pos].sequence_watermark = Some(cur.max(*wm));
            }
        } else {
            // Heuristic `<tbl>_<col>_seq` match when explicit OWNED BY/nextval absent
            for spec in &mut inv.tables {
                if spec.has_autoincrement
                    && let Some(pk) = spec
                        .auto_pk_col()
                        .map(|i| spec.columns[i].name.to_lowercase())
                    && seq_name == &format!("{}_{}_seq", spec.target_name, pk)
                {
                    let cur = spec.sequence_watermark.unwrap_or(0);
                    spec.sequence_watermark = Some(cur.max(*wm));
                }
            }
        }
    }

    Ok(inv)
}

fn create_object_kind_keyword(stmt: &str) -> Option<String> {
    let mut words = stmt.split(|c: char| c.is_whitespace() || c == '(');
    let first = words.next()?;
    if !first.eq_ignore_ascii_case("CREATE") {
        return None;
    }
    let mut cur = words.find(|w| !w.is_empty())?;
    if cur.eq_ignore_ascii_case("OR") {
        let nx = words.find(|w| !w.is_empty())?;
        if nx.eq_ignore_ascii_case("REPLACE") {
            cur = words.find(|w| !w.is_empty())?;
        }
    }
    if cur.eq_ignore_ascii_case("TEMP")
        || cur.eq_ignore_ascii_case("TEMPORARY")
        || cur.eq_ignore_ascii_case("CONSTRAINT")
    {
        cur = words.find(|w| !w.is_empty())?;
    }
    Some(cur.to_ascii_uppercase())
}

fn process_pg_ddl_statement(raw: &str, inv: &mut PgDumpInventory) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return;
    }
    if pg_keyword_starts_with(trimmed, "SET")
        || pg_keyword_starts_with(trimmed, "BEGIN")
        || pg_keyword_starts_with(trimmed, "COMMIT")
        || pg_keyword_starts_with(trimmed, "START")
        || pg_keyword_starts_with(trimmed, "COMMENT")
        || pg_keyword_starts_with(trimmed, "GRANT")
        || pg_keyword_starts_with(trimmed, "REVOKE")
        || pg_keyword_starts_with(trimmed, "CREATE SCHEMA")
        || pg_keyword_starts_with(trimmed, "CREATE SEQUENCE")
        || pg_keyword_starts_with(trimmed, "DROP")
        || trimmed
            .to_ascii_lowercase()
            .contains("pg_catalog.set_config")
    {
        return;
    }

    if pg_keyword_starts_with(trimmed, "ALTER SEQUENCE")
        || trimmed.to_ascii_lowercase().contains("setval")
    {
        handle_pg_sequence_stmt(trimmed, inv);
        return;
    }

    if let Some(kind_kw) = create_object_kind_keyword(trimmed) {
        let skipped = match kind_kw.as_str() {
            "TRIGGER" => Some((
                "trigger",
                "PostgreSQL trigger skipped (triggers are not migrated)",
            )),
            "FUNCTION" => Some((
                "function",
                "PostgreSQL function skipped (stored functions are not migrated)",
            )),
            "PROCEDURE" => Some((
                "procedure",
                "PostgreSQL procedure skipped (stored procedures are not migrated)",
            )),
            "EXTENSION" => Some(("extension", "PostgreSQL extension skipped")),
            "TYPE" => Some((
                "type",
                "PostgreSQL custom TYPE skipped (mapped to TEXT/compatible scalar)",
            )),
            "DOMAIN" => Some(("type", "PostgreSQL DOMAIN skipped")),
            "POLICY" => Some(("policy", "PostgreSQL RLS POLICY skipped")),
            "RULE" => Some(("rule", "PostgreSQL RULE skipped")),
            _ => None,
        };
        if let Some((kind, msg)) = skipped {
            let obj_name = trimmed
                .split_whitespace()
                .nth(2)
                .unwrap_or(kind)
                .split('(')
                .next()
                .unwrap_or(kind)
                .trim_matches('"')
                .to_string();
            inv.warnings.push(MigrationWarning {
                object_type: kind.into(),
                object_name: obj_name,
                message: msg.into(),
            });
            return;
        }
    }

    match parse_dialect_statement(SqlDialect::Postgres, trimmed) {
        Ok(ast::Statement::CreateTable(ct)) => parse_pg_create_table(&ct, inv),
        Ok(ast::Statement::AlterTable(at)) => apply_pg_alter_table(&at, inv),
        Ok(ast::Statement::CreateIndex(ci)) => {
            let tbl = pg_unqualified_name(&ci.table_name, "table", &mut inv.warnings);
            let idx_name = ci
                .name
                .as_ref()
                .map(|n| pg_unqualified_name(n, "index", &mut inv.warnings))
                .unwrap_or_else(|| format!("idx_{tbl}_{}", inv.indexes.len() + 1));
            if let Some(using) = &ci.using {
                let ustr = using.to_string().to_ascii_uppercase();
                if ustr != "BTREE" {
                    inv.warnings.push(MigrationWarning {
                        object_type: "index".into(),
                        object_name: idx_name,
                        message: format!(
                            "PostgreSQL {ustr} index skipped (only BTREE/hash/unique supported)"
                        ),
                    });
                    return;
                }
            }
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
                    predicate: ci.predicate.as_ref().map(clean_pg_predicate),
                });
            }
        }
        Ok(ast::Statement::CreateView(mut cv)) => {
            let vname = pg_unqualified_name(&cv.name, "view", &mut inv.warnings);
            if cv.materialized {
                inv.warnings.push(MigrationWarning {
                    object_type: "view".into(),
                    object_name: vname,
                    message: "PostgreSQL MATERIALIZED VIEW skipped".into(),
                });
                return;
            }
            cv.or_replace = false;
            cv.if_not_exists = false;
            cv.name = ast::ObjectName(vec![ast::ObjectNamePart::Identifier(
                ast::Ident::with_quote('"', vname.clone()),
            )]);
            let sql = ast::Statement::CreateView(cv)
                .to_string()
                .replace("public.", "")
                .replace("\"public\".", "");
            inv.views.push(MigViewSpec { name: vname, sql });
        }
        Ok(_) => {}
        Err(e) => {
            if pg_keyword_starts_with(trimmed, "CREATE") {
                inv.warnings.push(MigrationWarning {
                    object_type: "ddl".into(),
                    object_name: trimmed
                        .split_whitespace()
                        .nth(2)
                        .unwrap_or("unknown")
                        .to_string(),
                    message: format!("PostgreSQL DDL statement skipped: {e}"),
                });
            }
        }
    }
}

fn unescape_pg_copy_field(raw: &str) -> Result<Vec<u8>> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            let nx = bytes[i + 1];
            match nx {
                b'b' => {
                    out.push(0x08);
                    i += 2;
                }
                b'f' => {
                    out.push(0x0c);
                    i += 2;
                }
                b'n' => {
                    out.push(b'\n');
                    i += 2;
                }
                b'r' => {
                    out.push(b'\r');
                    i += 2;
                }
                b't' => {
                    out.push(b'\t');
                    i += 2;
                }
                b'v' => {
                    out.push(0x0b);
                    i += 2;
                }
                b'\\' => {
                    out.push(b'\\');
                    i += 2;
                }
                b'x' => {
                    let mut val = 0u8;
                    let mut digits = 0usize;
                    while digits < 2
                        && let Some(&h) = bytes.get(i + 2 + digits)
                        && h.is_ascii_hexdigit()
                    {
                        let nib = match h {
                            b'0'..=b'9' => h - b'0',
                            b'a'..=b'f' => h - b'a' + 10,
                            _ => h - b'A' + 10,
                        };
                        val = (val << 4) | nib;
                        digits += 1;
                    }
                    if digits > 0 {
                        out.push(val);
                        i += 2 + digits;
                    } else {
                        out.push(b'x');
                        i += 2;
                    }
                }
                b'0'..=b'7' => {
                    let mut val = 0u16;
                    let mut digits = 0usize;
                    while digits < 3
                        && let Some(&o) = bytes.get(i + 1 + digits)
                        && (b'0'..=b'7').contains(&o)
                    {
                        val = (val << 3) | u16::from(o - b'0');
                        digits += 1;
                    }
                    out.push((val & 0xff) as u8);
                    i += 1 + digits;
                }
                other => {
                    out.push(other);
                    i += 2;
                }
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    Ok(out)
}

fn decode_pg_bytea_bytes(raw_after_copy: &[u8]) -> Result<Vec<u8>> {
    if let Some(hex_slice) = raw_after_copy.strip_prefix(b"\\x") {
        let hex_str = std::str::from_utf8(hex_slice)
            .map_err(|_| Error::Invalid("PostgreSQL bytea hex is not valid UTF-8".into()))?;
        return decode_hex_bytes(hex_str);
    }
    Ok(raw_after_copy.to_vec())
}

fn pg_copy_cell_to_value(raw_field: &str, target: DataType) -> Result<Value> {
    if raw_field == r"\N" {
        return Ok(Value::Null);
    }
    if target == DataType::Blob {
        if let Some(hex_only) = raw_field.strip_prefix(r"\x")
            && hex_only.bytes().all(|b| b.is_ascii_hexdigit())
            && hex_only.len().is_multiple_of(2)
        {
            return Ok(Value::Blob(decode_hex_bytes(hex_only)?));
        }
        let unescaped = unescape_pg_copy_field(raw_field)?;
        return Ok(Value::Blob(decode_pg_bytea_bytes(&unescaped)?));
    }
    let unescaped_bytes = unescape_pg_copy_field(raw_field)?;
    let text = String::from_utf8(unescaped_bytes)
        .map_err(|_| Error::Invalid("PostgreSQL COPY text field is not valid UTF-8".into()))?;
    parse_text_cell(&text, target)
}

fn stream_pg_copy_rows(
    file: &mut File,
    range: &PgCopyRange,
    spec: &MigTableSpec,
    on_row: &mut impl FnMut(Vec<Value>) -> Result<()>,
) -> Result<()> {
    file.seek(SeekFrom::Start(range.start))?;
    let total_len = range.end.saturating_sub(range.start);
    let mut reader = BufReader::with_capacity(64 * 1024, file.take(total_len));

    let col_map: Vec<usize> = if let Some(explicit) = &range.columns {
        let mut map = Vec::with_capacity(explicit.len());
        for cname in explicit {
            let pos = spec
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(cname))
                .ok_or_else(|| {
                    Error::Invalid(format!(
                        "column '{cname}' in COPY not found in table '{}'",
                        spec.target_name
                    ))
                })?;
            map.push(pos);
        }
        map
    } else {
        (0..spec.columns.len()).collect()
    };

    let template = default_pg_row_template(spec);
    let col_types: Vec<DataType> = spec
        .columns
        .iter()
        .map(|c| c.data_type.unwrap_or(DataType::Text))
        .collect();

    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            break;
        }
        let stripped = line.trim_end_matches(&['\r', '\n'][..]);
        if stripped == r"\." {
            break;
        }
        let mut row = template.clone();
        let mut col_idx = 0usize;
        for field in stripped.split('\t') {
            let Some(&dst) = col_map.get(col_idx) else {
                return Err(Error::Invalid(format!(
                    "COPY row width exceeds columns of '{}'",
                    spec.target_name
                )));
            };
            row[dst] = pg_copy_cell_to_value(field, col_types[dst])?;
            col_idx += 1;
        }
        if col_idx != col_map.len() {
            return Err(Error::Invalid(format!(
                "COPY row column count mismatch ({col_idx} vs {}) for '{}'",
                col_map.len(),
                spec.target_name
            )));
        }
        on_row(row)?;
    }
    Ok(())
}

fn eval_pg_literal_expr(e: &ast::Expr, target: DataType) -> Result<Value> {
    match e {
        ast::Expr::Nested(inner) | ast::Expr::Cast { expr: inner, .. } => {
            eval_pg_literal_expr(inner, target)
        }
        ast::Expr::Value(v) => match &v.value {
            ast::Value::Null => Ok(Value::Null),
            ast::Value::Boolean(b) => Ok(coerce_value(Value::Boolean(*b), target)),
            ast::Value::SingleQuotedString(s) => {
                if target == DataType::Blob {
                    if let Some(hex) = s.strip_prefix("\\x") {
                        return Ok(Value::Blob(decode_hex_bytes(hex)?));
                    }
                    return Ok(Value::Blob(s.as_bytes().to_vec()));
                }
                parse_text_cell(s, target)
            }
            ast::Value::EscapedStringLiteral(s) => {
                let unesc = super::migrate::unescape_mysql_string(s);
                if target == DataType::Blob {
                    if let Some(hex) = unesc.strip_prefix("\\x") {
                        return Ok(Value::Blob(decode_hex_bytes(hex)?));
                    }
                    return Ok(Value::Blob(unesc.as_bytes().to_vec()));
                }
                parse_text_cell(&unesc, target)
            }
            ast::Value::HexStringLiteral(h) => Ok(Value::Blob(decode_hex_bytes(h)?)),
            ast::Value::Number(raw, false) => parse_text_cell(raw, target),
            other => parse_text_cell(&other.to_string(), target),
        },
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } => match eval_pg_literal_expr(expr, target)? {
            Value::Integer(i) => Ok(Value::Integer(i.wrapping_neg())),
            Value::Float(f) => Ok(Value::Float(-f)),
            other => Ok(other),
        },
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Plus,
            expr,
        } => eval_pg_literal_expr(expr, target),
        other => Err(Error::Unsupported(format!(
            "unsupported INSERT expression in pg_dump: {other}"
        ))),
    }
}

fn default_pg_row_template(spec: &MigTableSpec) -> Vec<Value> {
    spec.columns
        .iter()
        .map(|c| {
            let dt = c.data_type.unwrap_or(DataType::Text);
            c.default_expr
                .as_ref()
                .and_then(|e| eval_pg_literal_expr(e, dt).ok())
                .unwrap_or(Value::Null)
        })
        .collect()
}

fn stream_pg_insert_rows(
    stmt_bytes: &[u8],
    spec: &MigTableSpec,
    on_row: &mut impl FnMut(Vec<Value>) -> Result<()>,
) -> Result<()> {
    let sql = std::str::from_utf8(stmt_bytes)
        .map_err(|_| Error::Invalid("pg_dump INSERT is not valid UTF-8".into()))?;
    let ast::Statement::Insert(ins) = parse_dialect_statement(SqlDialect::Postgres, sql)? else {
        return Ok(());
    };
    let Some(src) = ins.source else {
        return Ok(());
    };
    let ast::SetExpr::Values(vals) = *src.body else {
        return Ok(());
    };

    let col_map: Vec<usize> = if !ins.columns.is_empty() {
        let mut map = Vec::with_capacity(ins.columns.len());
        for cname in &ins.columns {
            let (_, n) = object_table_name(cname);
            let pos = spec
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(&n))
                .ok_or_else(|| {
                    Error::Invalid(format!(
                        "column '{n}' in INSERT not found in table '{}'",
                        spec.target_name
                    ))
                })?;
            map.push(pos);
        }
        map
    } else {
        (0..spec.columns.len()).collect()
    };

    let template = default_pg_row_template(spec);
    let col_types: Vec<DataType> = spec
        .columns
        .iter()
        .map(|c| c.data_type.unwrap_or(DataType::Text))
        .collect();

    for tuple in vals.rows {
        let mut row = template.clone();
        for (i, expr) in tuple.iter().enumerate() {
            let Some(&dst) = col_map.get(i) else {
                return Err(Error::Invalid(format!(
                    "INSERT tuple width exceeds columns of '{}'",
                    spec.target_name
                )));
            };
            row[dst] = eval_pg_literal_expr(expr, col_types[dst])?;
        }
        on_row(row)?;
    }
    Ok(())
}

fn filter_pg_tables(
    inv: &PgDumpInventory,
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
                "table '{requested}' not found in PostgreSQL source"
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

// ---------------------------------------------------------------------------
// Online PGWire v3.0 Client (`postgres://` / `postgresql://`)
// ---------------------------------------------------------------------------

struct PgConn {
    stream: TcpStream,
    params: HashMap<String, String>,
}

struct ScramClientState {
    password: String,
    client_nonce: String,
    client_first_bare: String,
    expected_server_sig: Option<[u8; 32]>,
}

impl PgConn {
    fn connect(url: &ConnUrl) -> Result<Self> {
        let stream = TcpStream::connect((url.host.as_str(), url.port)).map_err(|e| {
            Error::Invalid(format!(
                "failed to connect to PostgreSQL at {}:{}: {e}",
                url.host, url.port
            ))
        })?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
        let mut conn = Self {
            stream,
            params: HashMap::new(),
        };
        conn.startup_and_auth(url)?;
        Ok(conn)
    }

    fn server_version(&self) -> &str {
        self.params
            .get("server_version")
            .map(String::as_str)
            .unwrap_or("")
    }

    fn send_msg(&mut self, tag: u8, body: &[u8]) -> Result<()> {
        let total = 4 + body.len();
        let len_i32 = i32::try_from(total)
            .map_err(|_| Error::Invalid("PGWire outbound message overflow".into()))?;
        self.stream.write_all(&[tag])?;
        self.stream.write_all(&len_i32.to_be_bytes())?;
        if !body.is_empty() {
            self.stream.write_all(body)?;
        }
        self.stream.flush()?;
        Ok(())
    }

    fn read_msg(&mut self) -> Result<(u8, Vec<u8>)> {
        let mut hdr = [0u8; 5];
        self.stream.read_exact(&mut hdr)?;
        let tag = hdr[0];
        let total = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
        if total < 4 || total as usize > MAX_PG_WIRE_PACKET {
            return Err(Error::Invalid(
                "invalid PGWire backend packet length".into(),
            ));
        }
        let body_len = (total as usize) - 4;
        let mut body = vec![0u8; body_len];
        if body_len > 0 {
            self.stream.read_exact(&mut body)?;
        }
        Ok((tag, body))
    }

    fn startup_and_auth(&mut self, url: &ConnUrl) -> Result<()> {
        let user = url.user.as_deref().unwrap_or("postgres");
        let database = url.database.as_deref().unwrap_or(user);
        let password = url.password.as_deref().unwrap_or("");

        let mut body = Vec::new();
        for (k, v) in [
            ("user", user),
            ("database", database),
            ("client_encoding", "UTF8"),
        ] {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);

        let total = (8 + body.len()) as u32;
        self.stream.write_all(&total.to_be_bytes())?;
        self.stream.write_all(&196_608u32.to_be_bytes())?; // v3.0
        self.stream.write_all(&body)?;
        self.stream.flush()?;

        let mut scram_state: Option<ScramClientState> = None;

        loop {
            let (tag, pkt) = self.read_msg()?;
            match tag {
                b'R' => {
                    if pkt.len() < 4 {
                        return Err(Error::Invalid("truncated PGWire Auth message".into()));
                    }
                    let code = i32::from_be_bytes([pkt[0], pkt[1], pkt[2], pkt[3]]);
                    match code {
                        0 => {} // AuthenticationOk
                        3 => {
                            let mut pw = password.as_bytes().to_vec();
                            pw.push(0);
                            self.send_msg(b'p', &pw)?;
                        }
                        5 => {
                            if pkt.len() < 8 {
                                return Err(Error::Invalid("truncated PGWire MD5 salt".into()));
                            }
                            let salt = &pkt[4..8];
                            let mut inner_in = password.as_bytes().to_vec();
                            inner_in.extend_from_slice(user.as_bytes());
                            let inner_hex = md5_hex(&inner_in);
                            let mut outer_in = Vec::with_capacity(32 + 4);
                            outer_in.extend_from_slice(inner_hex.as_bytes());
                            outer_in.extend_from_slice(salt);
                            let mut resp = format!("md5{}", md5_hex(&outer_in)).into_bytes();
                            resp.push(0);
                            self.send_msg(b'p', &resp)?;
                        }
                        10 => {
                            // AuthenticationSASL
                            let mechs = parse_cstr_list(&pkt[4..]);
                            if !mechs.iter().any(|m| m == "SCRAM-SHA-256") {
                                return Err(Error::Unsupported(format!(
                                    "PGWire SASL mechanisms {:?} not supported (only SCRAM-SHA-256)",
                                    mechs
                                )));
                            }
                            let nonce = generate_scram_nonce();
                            let bare = format!("n=,r={nonce}");
                            let initial = format!("n,,{bare}");
                            let mut msg = Vec::with_capacity(32 + initial.len());
                            msg.extend_from_slice(b"SCRAM-SHA-256\0");
                            msg.extend_from_slice(&(initial.len() as i32).to_be_bytes());
                            msg.extend_from_slice(initial.as_bytes());
                            scram_state = Some(ScramClientState {
                                password: password.to_string(),
                                client_nonce: nonce,
                                client_first_bare: bare,
                                expected_server_sig: None,
                            });
                            self.send_msg(b'p', &msg)?;
                        }
                        11 => {
                            // AuthenticationSASLContinue
                            let st = scram_state.as_mut().ok_or_else(|| {
                                Error::Invalid("unexpected PGWire SASLContinue".into())
                            })?;
                            let server_first = std::str::from_utf8(&pkt[4..]).map_err(|_| {
                                Error::Invalid("SCRAM server-first-message is not UTF-8".into())
                            })?;
                            let client_final = build_scram_client_final(st, server_first)?;
                            self.send_msg(b'p', client_final.as_bytes())?;
                        }
                        12 => {
                            // AuthenticationSASLFinal
                            let st = scram_state.as_ref().ok_or_else(|| {
                                Error::Invalid("unexpected PGWire SASLFinal".into())
                            })?;
                            let server_final = std::str::from_utf8(&pkt[4..]).map_err(|_| {
                                Error::Invalid("SCRAM server-final-message is not UTF-8".into())
                            })?;
                            verify_scram_server_final(st, server_final)?;
                        }
                        other => {
                            return Err(Error::Unsupported(format!(
                                "unsupported PGWire authentication method code {other}"
                            )));
                        }
                    }
                }
                b'S' => {
                    if let Some((k, rest)) = split_cstr_slice(&pkt)
                        && let Some((v, _)) = split_cstr_slice(rest)
                    {
                        self.params.insert(k.to_string(), v.to_string());
                    }
                }
                b'K' | b'N' => {}
                b'E' => return Err(Error::Invalid(format_pg_error_packet(&pkt))),
                b'Z' => break,
                _ => {}
            }
        }
        Ok(())
    }

    fn query_stream(
        &mut self,
        sql: &str,
        mut on_row: impl FnMut(&[Option<&[u8]>]) -> Result<()>,
    ) -> Result<Vec<String>> {
        let mut q = sql.as_bytes().to_vec();
        q.push(0);
        self.send_msg(b'Q', &q)?;

        let mut col_names = Vec::new();
        let mut pending_err: Option<Error> = None;

        loop {
            let (tag, pkt) = self.read_msg()?;
            match tag {
                b'T' => {
                    col_names = parse_pg_row_desc(&pkt)?;
                }
                b'D' => {
                    if pending_err.is_none() {
                        let cells = parse_pg_data_row_refs(&pkt)?;
                        if let Err(e) = on_row(&cells) {
                            pending_err = Some(e);
                        }
                    }
                }
                b'E' => {
                    if pending_err.is_none() {
                        pending_err = Some(Error::Invalid(format_pg_error_packet(&pkt)));
                    }
                }
                b'S' => {
                    if let Some((k, rest)) = split_cstr_slice(&pkt)
                        && let Some((v, _)) = split_cstr_slice(rest)
                    {
                        self.params.insert(k.to_string(), v.to_string());
                    }
                }
                b'Z' => break,
                _ => {}
            }
        }
        if let Some(e) = pending_err {
            return Err(e);
        }
        Ok(col_names)
    }

    fn query_all(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        let mut rows = Vec::new();
        self.query_stream(sql, |cells| {
            let row = cells
                .iter()
                .map(|c| c.map(|b| String::from_utf8_lossy(b).into_owned()))
                .collect();
            rows.push(row);
            Ok(())
        })?;
        Ok(rows)
    }

    fn terminate(mut self) {
        let _ = self.send_msg(b'X', &[]);
    }
}

fn split_cstr_slice(buf: &[u8]) -> Option<(&str, &[u8])> {
    let nul = buf.iter().position(|&b| b == 0)?;
    let s = std::str::from_utf8(&buf[..nul]).ok()?;
    Some((s, &buf[nul + 1..]))
}

fn parse_cstr_list(mut buf: &[u8]) -> Vec<String> {
    let mut out = Vec::new();
    while !buf.is_empty() {
        let Some((s, rest)) = split_cstr_slice(buf) else {
            break;
        };
        if s.is_empty() {
            break;
        }
        out.push(s.to_string());
        buf = rest;
    }
    out
}

fn generate_scram_nonce() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0u128, |d| d.as_nanos());
    let mut seed = Vec::with_capacity(24);
    seed.extend_from_slice(&nanos.to_le_bytes());
    seed.extend_from_slice(&std::process::id().to_le_bytes());
    let addr = (&seed as *const Vec<u8> as usize) as u64;
    seed.extend_from_slice(&addr.to_le_bytes());
    let digest = sha256(&seed);
    base64_encode(&digest[..18])
}

fn parse_scram_kv(msg: &str) -> HashMap<char, &str> {
    let mut map = HashMap::new();
    for part in msg.split(',') {
        if let Some((k, v)) = part.split_once('=')
            && k.len() == 1
            && let Some(ch) = k.chars().next()
        {
            map.insert(ch, v);
        }
    }
    map
}

fn build_scram_client_final(st: &mut ScramClientState, server_first: &str) -> Result<String> {
    let kv = parse_scram_kv(server_first);
    let r = kv
        .get(&'r')
        .ok_or_else(|| Error::Invalid("SCRAM missing nonce 'r'".into()))?;
    if !r.starts_with(&st.client_nonce) {
        return Err(Error::Invalid("SCRAM server nonce mismatch".into()));
    }
    let s_b64 = kv
        .get(&'s')
        .ok_or_else(|| Error::Invalid("SCRAM missing salt 's'".into()))?;
    let i_str = kv
        .get(&'i')
        .ok_or_else(|| Error::Invalid("SCRAM missing iteration count 'i'".into()))?;
    let salt = base64_decode(s_b64)?;
    let iterations: u32 = i_str
        .parse()
        .map_err(|_| Error::Invalid("invalid SCRAM iteration count".into()))?;
    if iterations == 0 || iterations > 2_000_000 {
        return Err(Error::Invalid("out-of-range SCRAM iteration count".into()));
    }

    let salted_pw = pbkdf2_hmac_sha256(st.password.as_bytes(), &salt, iterations);
    let client_key = hmac_sha256(&salted_pw, b"Client Key");
    let stored_key = sha256(&client_key);
    let client_final_without_proof = format!("c=biws,r={r}");
    let auth_msg = format!(
        "{},{},{}",
        st.client_first_bare, server_first, client_final_without_proof
    );
    let client_sig = hmac_sha256(&stored_key, auth_msg.as_bytes());
    let mut proof = [0u8; 32];
    for idx in 0..32 {
        proof[idx] = client_key[idx] ^ client_sig[idx];
    }

    let server_key = hmac_sha256(&salted_pw, b"Server Key");
    st.expected_server_sig = Some(hmac_sha256(&server_key, auth_msg.as_bytes()));

    Ok(format!(
        "{client_final_without_proof},p={}",
        base64_encode(&proof)
    ))
}

fn verify_scram_server_final(st: &ScramClientState, server_final: &str) -> Result<()> {
    let kv = parse_scram_kv(server_final);
    if let Some(err) = kv.get(&'e') {
        return Err(Error::Invalid(format!("SCRAM authentication error: {err}")));
    }
    let v_b64 = kv
        .get(&'v')
        .ok_or_else(|| Error::Invalid("SCRAM missing server verifier 'v'".into()))?;
    let got_sig = base64_decode(v_b64)?;
    let expected = st
        .expected_server_sig
        .ok_or_else(|| Error::Invalid("missing expected SCRAM server signature".into()))?;
    if !constant_time_eq(&got_sig, &expected) {
        return Err(Error::Invalid(
            "SCRAM server signature verification failed".into(),
        ));
    }
    Ok(())
}

fn format_pg_error_packet(pkt: &[u8]) -> String {
    let mut pos = 0usize;
    let mut code = None::<String>;
    let mut msg = None::<String>;
    while pos < pkt.len() {
        let ftype = pkt[pos];
        pos += 1;
        if ftype == 0 {
            break;
        }
        let Some((val, rest)) = split_cstr_slice(&pkt[pos..]) else {
            break;
        };
        if ftype == b'C' {
            code = Some(val.to_string());
        } else if ftype == b'M' {
            msg = Some(val.to_string());
        }
        pos = pkt.len() - rest.len();
    }
    match (code, msg) {
        (Some(c), Some(m)) => format!("PostgreSQL error {c}: {m}"),
        (_, Some(m)) => format!("PostgreSQL error: {m}"),
        _ => "PostgreSQL error response".into(),
    }
}

fn parse_pg_row_desc(pkt: &[u8]) -> Result<Vec<String>> {
    if pkt.len() < 2 {
        return Err(Error::Invalid("truncated PGWire RowDescription".into()));
    }
    let count = u16::from_be_bytes([pkt[0], pkt[1]]) as usize;
    let mut pos = 2usize;
    let mut cols = Vec::with_capacity(count);
    for _ in 0..count {
        let Some((name, rest)) = split_cstr_slice(&pkt[pos..]) else {
            return Err(Error::Invalid(
                "truncated PGWire RowDescription column".into(),
            ));
        };
        cols.push(name.to_string());
        let consumed = pkt.len() - pos - rest.len();
        pos += consumed + 18;
        if pos > pkt.len() {
            return Err(Error::Invalid("truncated PGWire column attributes".into()));
        }
    }
    Ok(cols)
}

fn parse_pg_data_row_refs(pkt: &[u8]) -> Result<Vec<Option<&[u8]>>> {
    if pkt.len() < 2 {
        return Err(Error::Invalid("truncated PGWire DataRow".into()));
    }
    let count = u16::from_be_bytes([pkt[0], pkt[1]]) as usize;
    let mut pos = 2usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if pos + 4 > pkt.len() {
            return Err(Error::Invalid(
                "truncated PGWire DataRow column length".into(),
            ));
        }
        let flen = i32::from_be_bytes([pkt[pos], pkt[pos + 1], pkt[pos + 2], pkt[pos + 3]]);
        pos += 4;
        if flen < 0 {
            out.push(None);
        } else {
            let ulen = flen as usize;
            if pos + ulen > pkt.len() {
                return Err(Error::Invalid("truncated PGWire DataRow payload".into()));
            }
            out.push(Some(&pkt[pos..pos + ulen]));
            pos += ulen;
        }
    }
    Ok(out)
}

struct LivePgInventory {
    tables: Vec<MigTableSpec>,
    indexes: Vec<MigIndexSpec>,
    views: Vec<MigViewSpec>,
    warnings: Vec<MigrationWarning>,
}

fn discover_opendb_pgwire_inventory(
    conn: &mut PgConn,
    options: &MigrationOptions,
) -> Result<LivePgInventory> {
    let mut inv = PgDumpInventory::default();
    let objs = conn.query_all("SELECT name, type, sql FROM opendb_tables() ORDER BY name")?;
    for row in objs {
        if let (Some(Some(name)), Some(Some(kind)), Some(Some(sql))) =
            (row.first(), row.get(1), row.get(2))
        {
            match kind.as_str() {
                "table" => match parse_dialect_statement(SqlDialect::Sqlite, sql) {
                    Ok(ast::Statement::CreateTable(ct)) => parse_pg_create_table(&ct, &mut inv),
                    Ok(_) => {}
                    Err(e) => {
                        return Err(Error::Invalid(format!(
                            "failed parsing remote OpenDB DDL for '{name}': {e}"
                        )));
                    }
                },
                "view" => {
                    inv.views.push(MigViewSpec {
                        name: name.to_lowercase(),
                        sql: sql.clone(),
                    });
                }
                _ => {}
            }
        }
    }

    if let Ok(seq_rows) = conn.query_all("SELECT name, seq FROM opendb_sequences() ORDER BY name") {
        for row in seq_rows {
            if let (Some(Some(tname)), Some(Some(seq_str))) = (row.first(), row.get(1))
                && let Ok(seq) = seq_str.parse::<i64>()
                && let Some(&pos) = inv.table_positions.get(&tname.to_lowercase())
            {
                inv.tables[pos].has_autoincrement = true;
                inv.tables[pos].sequence_watermark = Some(seq);
                if let Some(pk) = inv.tables[pos].columns.iter_mut().find(|c| c.is_integer_pk) {
                    pk.autoincrement = true;
                }
            }
        }
    }

    if let Ok(idx_rows) =
        conn.query_all("SELECT name, table_name, definition FROM opendb_indexes() ORDER BY name")
    {
        for row in idx_rows {
            if let (Some(Some(iname)), Some(Some(tname)), Some(Some(def))) =
                (row.first(), row.get(1), row.get(2))
                && let Ok(ast::Statement::CreateIndex(ci)) =
                    parse_dialect_statement(SqlDialect::Sqlite, def)
            {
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
                        name: iname.to_lowercase(),
                        table_name: tname.to_lowercase(),
                        unique: ci.unique,
                        columns: cols,
                        predicate: ci.predicate.as_ref().map(clean_pg_predicate),
                    });
                }
            }
        }
    }

    let mut warnings = inv.warnings.clone();
    let sorted = filter_pg_tables(&inv, options, &mut warnings)?;
    Ok(LivePgInventory {
        tables: sorted,
        indexes: inv.indexes,
        views: inv.views,
        warnings,
    })
}

fn discover_pg_live_inventory(
    conn: &mut PgConn,
    options: &MigrationOptions,
) -> Result<LivePgInventory> {
    if conn.server_version().contains("OpenDB") {
        return discover_opendb_pgwire_inventory(conn, options);
    }

    let mut warnings = Vec::new();
    let filter_set: HashSet<String> = options.tables.iter().map(|t| t.to_lowercase()).collect();

    let tbl_rows = conn.query_all(
        "SELECT table_name FROM information_schema.tables \
         WHERE table_schema = 'public' AND table_type = 'BASE TABLE' ORDER BY table_name",
    )?;

    let mut table_order = Vec::<String>::new();
    let mut table_map = HashMap::<String, MigTableSpec>::new();
    for row in &tbl_rows {
        if let Some(Some(tname)) = row.first() {
            let tlower = tname.to_lowercase();
            table_order.push(tlower.clone());
            table_map.insert(
                tlower.clone(),
                MigTableSpec {
                    target_name: tlower,
                    columns: Vec::new(),
                    primary_key_cols: Vec::new(),
                    unique_constraints: Vec::new(),
                    checks: Vec::new(),
                    foreign_keys: Vec::new(),
                    has_autoincrement: false,
                    sequence_watermark: None,
                },
            );
        }
    }

    for requested in &filter_set {
        if !table_map.contains_key(requested) {
            return Err(Error::Invalid(format!(
                "table '{requested}' not found in PostgreSQL schema 'public'"
            )));
        }
    }

    let col_rows = conn.query_all(
        "SELECT table_name, column_name, data_type, udt_name, is_nullable, column_default, is_identity \
         FROM information_schema.columns WHERE table_schema = 'public' \
         ORDER BY table_name, ordinal_position",
    )?;
    let mut seq_map: Vec<(String, String)> = Vec::new();
    for row in col_rows {
        let (Some(tname), Some(cname)) = (
            row.first().and_then(|v| v.as_deref()),
            row.get(1).and_then(|v| v.as_deref()),
        ) else {
            continue;
        };
        let tlower = tname.to_lowercase();
        let Some(spec) = table_map.get_mut(&tlower) else {
            continue;
        };
        let dtype_str = row.get(2).and_then(|v| v.as_deref()).unwrap_or("text");
        let udt_str = row.get(3).and_then(|v| v.as_deref()).unwrap_or(dtype_str);
        let (dt, is_serial_udt) = map_pg_type_str(if udt_str.is_empty() {
            dtype_str
        } else {
            udt_str
        });
        let nullable = row
            .get(4)
            .and_then(|v| v.as_deref())
            .is_some_and(|s| s.eq_ignore_ascii_case("YES"));
        let col_def = row.get(5).and_then(|v| v.as_deref()).unwrap_or("");
        let is_identity = row
            .get(6)
            .and_then(|v| v.as_deref())
            .is_some_and(|s| s.eq_ignore_ascii_case("YES"));

        let mut auto = is_serial_udt || is_identity;
        let mut default_expr = None;
        if let Some(after_nv) = col_def.strip_prefix("nextval('") {
            auto = true;
            if let Some(end_q) = after_nv.find('\'') {
                let sname = after_nv[..end_q].to_string();
                seq_map.push((tlower.clone(), sname));
            }
        } else if !col_def.is_empty()
            && !col_def.to_ascii_lowercase().starts_with("nextval(")
            && let Ok(ast::Statement::Query(q)) =
                parse_dialect_statement(SqlDialect::Postgres, &format!("SELECT {col_def}"))
            && let ast::SetExpr::Select(sel) = &*q.body
            && let Some(ast::SelectItem::UnnamedExpr(expr)) = sel.projection.first()
            && let Some(norm) = normalize_mig_constant_default(expr, Some(dt))
        {
            default_expr = Some(norm);
        }

        if auto && dt == DataType::Integer {
            spec.has_autoincrement = true;
        }
        spec.columns.push(MigColumnSpec {
            name: cname.to_string(),
            data_type: Some(dt),
            is_integer_pk: false,
            autoincrement: auto && dt == DataType::Integer,
            not_null: !nullable || auto,
            unique: false,
            default_expr,
            checks: Vec::new(),
        });
    }

    for (tlower, seq_name) in seq_map {
        let escaped_seq = seq_name.replace('\'', "''");
        if let Ok(srows) =
            conn.query_all(&format!("SELECT last_value, is_called FROM {escaped_seq}"))
            && let Some(r) = srows.first()
            && let Some(val) = r
                .first()
                .and_then(|v| v.as_deref())
                .and_then(|s| s.parse::<i64>().ok())
        {
            let is_called = r
                .get(1)
                .and_then(|v| v.as_deref())
                .is_none_or(|b| b == "t" || b.eq_ignore_ascii_case("true"));
            let wm = if is_called {
                val
            } else {
                val.saturating_sub(1)
            };
            if wm > 0
                && let Some(spec) = table_map.get_mut(&tlower)
            {
                spec.sequence_watermark = Some(spec.sequence_watermark.unwrap_or(0).max(wm));
            }
        }
    }

    // PK + UNIQUE constraints
    let key_rows = conn.query_all(
        "SELECT tc.table_name, tc.constraint_name, tc.constraint_type, kcu.column_name \
         FROM information_schema.table_constraints tc \
         JOIN information_schema.key_column_usage kcu \
           ON tc.constraint_schema = kcu.constraint_schema \
          AND tc.table_name = kcu.table_name \
          AND tc.constraint_name = kcu.constraint_name \
         WHERE tc.table_schema = 'public' \
           AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE') \
         ORDER BY tc.table_name, tc.constraint_name, kcu.ordinal_position",
    )?;
    let mut grouped_keys: BTreeMap<(String, String, String), Vec<String>> = BTreeMap::new();
    for row in key_rows {
        if let (Some(Some(t)), Some(Some(cn)), Some(Some(ct)), Some(Some(col))) =
            (row.first(), row.get(1), row.get(2), row.get(3))
        {
            grouped_keys
                .entry((t.to_lowercase(), ct.to_ascii_uppercase(), cn.to_string()))
                .or_default()
                .push(col.to_lowercase());
        }
    }
    for ((tlower, ctype, _), cols) in grouped_keys {
        if let Some(spec) = table_map.get_mut(&tlower) {
            if ctype == "PRIMARY KEY" {
                spec.primary_key_cols = cols.clone();
                for c in &mut spec.columns {
                    if cols.iter().any(|pk| c.name.eq_ignore_ascii_case(pk)) {
                        c.not_null = true;
                        if cols.len() == 1 && c.data_type == Some(DataType::Integer) {
                            c.is_integer_pk = true;
                        }
                    }
                }
            } else if !cols.is_empty() {
                spec.unique_constraints.push(cols);
            }
        }
    }

    // Foreign keys
    let fk_rows = conn.query_all(
        "SELECT tc.table_name, tc.constraint_name, kcu.column_name, \
                ccu.table_name, ccu.column_name, rc.delete_rule \
         FROM information_schema.table_constraints tc \
         JOIN information_schema.key_column_usage kcu \
           ON tc.constraint_schema = kcu.constraint_schema \
          AND tc.constraint_name = kcu.constraint_name \
         JOIN information_schema.constraint_column_usage ccu \
           ON tc.constraint_schema = ccu.constraint_schema \
          AND tc.constraint_name = ccu.constraint_name \
         JOIN information_schema.referential_constraints rc \
           ON tc.constraint_schema = rc.constraint_schema \
          AND tc.constraint_name = rc.constraint_name \
         WHERE tc.table_schema = 'public' AND tc.constraint_type = 'FOREIGN KEY' \
         ORDER BY tc.table_name, tc.constraint_name, kcu.ordinal_position",
    )?;
    struct FkAcc {
        cols: Vec<String>,
        ref_table: String,
        ref_cols: Vec<String>,
        cascade: bool,
    }
    let mut fk_map: BTreeMap<(String, String), FkAcc> = BTreeMap::new();
    for row in fk_rows {
        if let (
            Some(Some(t)),
            Some(Some(cname)),
            Some(Some(col)),
            Some(Some(rtbl)),
            Some(Some(rcol)),
            Some(del_opt),
        ) = (
            row.first(),
            row.get(1),
            row.get(2),
            row.get(3),
            row.get(4),
            row.get(5),
        ) {
            let cascade = del_opt
                .as_deref()
                .is_some_and(|d| d.eq_ignore_ascii_case("CASCADE"));
            let entry = fk_map
                .entry((t.to_lowercase(), cname.clone()))
                .or_insert_with(|| FkAcc {
                    cols: Vec::new(),
                    ref_table: rtbl.to_lowercase(),
                    ref_cols: Vec::new(),
                    cascade,
                });
            entry.cols.push(col.to_lowercase());
            entry.ref_cols.push(rcol.to_lowercase());
        }
    }
    for ((tlower, _), acc) in fk_map {
        if let Some(spec) = table_map.get_mut(&tlower) {
            spec.foreign_keys.push(MigForeignKey {
                columns: acc.cols,
                ref_table: acc.ref_table,
                ref_columns: acc.ref_cols,
                on_delete_cascade: acc.cascade,
            });
        }
    }

    // Secondary indexes via pg_indexes
    let mut indexes = Vec::new();
    if let Ok(idx_rows) = conn.query_all(
        "SELECT tablename, indexname, indexdef FROM pg_indexes \
         WHERE schemaname = 'public' ORDER BY tablename, indexname",
    ) {
        let mut fake_inv = PgDumpInventory::default();
        for row in idx_rows {
            if let (Some(Some(tbl)), Some(Some(iname)), Some(Some(def))) =
                (row.first(), row.get(1), row.get(2))
            {
                let tlower = tbl.to_lowercase();
                if let Some(spec) = table_map.get(&tlower) {
                    let is_pk_idx = iname.eq_ignore_ascii_case(&format!("{tlower}_pkey"))
                        || (!spec.primary_key_cols.is_empty()
                            && def.to_ascii_uppercase().contains("_PKEY"));
                    if is_pk_idx {
                        continue;
                    }
                }
                process_pg_ddl_statement(def, &mut fake_inv);
            }
        }
        indexes = fake_inv.indexes;
        warnings.extend(fake_inv.warnings);
    }

    // Views
    let mut views = Vec::new();
    if let Ok(view_rows) = conn.query_all(
        "SELECT table_name, view_definition FROM information_schema.views \
         WHERE table_schema = 'public' ORDER BY table_name",
    ) {
        for row in view_rows {
            if let (Some(Some(vname)), Some(Some(def))) = (row.first(), row.get(1)) {
                let vlower = vname.to_lowercase();
                let body = def.trim().trim_end_matches(';');
                let sql = format!("CREATE VIEW {} AS {body}", quote_ident(&vlower));
                views.push(MigViewSpec { name: vlower, sql });
            }
        }
    }

    let selected: Vec<MigTableSpec> = table_order
        .into_iter()
        .filter(|t| filter_set.is_empty() || filter_set.contains(t))
        .filter_map(|t| table_map.remove(&t))
        .collect();
    let sorted = validate_and_toposort_mig_tables(selected, &mut warnings);
    Ok(LivePgInventory {
        tables: sorted,
        indexes,
        views,
        warnings,
    })
}

fn pgwire_row_cell_to_value(cell: Option<&[u8]>, target: DataType) -> Result<Value> {
    let Some(bytes) = cell else {
        return Ok(Value::Null);
    };
    if target == DataType::Blob {
        if let Some(hex) = bytes.strip_prefix(b"\\x") {
            let s = std::str::from_utf8(hex)
                .map_err(|_| Error::Invalid("PGWire bytea hex is not valid UTF-8".into()))?;
            return Ok(Value::Blob(decode_hex_bytes(s)?));
        }
        return Ok(Value::Blob(bytes.to_vec()));
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|_| Error::Invalid("PGWire DataRow cell is not valid UTF-8".into()))?;
    parse_text_cell(text, target)
}

// ---------------------------------------------------------------------------
// Public Database Entrypoints
// ---------------------------------------------------------------------------

impl Database {
    /// Inspects an offline `pg_dump` `.sql` file without modifying any target DB.
    pub fn assess_pg_dump(
        dump_path: impl AsRef<Path>,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        let inv = scan_pg_dump_inventory(dump_path.as_ref())?;
        let mut warnings = inv.warnings.clone();
        let specs = filter_pg_tables(&inv, options, &mut warnings)?;
        let selected_names: HashSet<String> = specs.iter().map(|s| s.target_name.clone()).collect();

        let mut report = MigrationReport {
            dry_run: true,
            ..Default::default()
        };

        let mut file = File::open(dump_path.as_ref())?;
        for spec in &specs {
            let mut count = 0u64;
            if let Some(copies) = inv.copies.get(&spec.target_name) {
                for c in copies {
                    stream_pg_copy_rows(&mut file, c, spec, &mut |_| {
                        count = count.saturating_add(1);
                        Ok(())
                    })?;
                }
            }
            if let Some(inserts) = inv.inserts.get(&spec.target_name) {
                for r in inserts {
                    let len = usize::try_from(r.end.saturating_sub(r.start))
                        .map_err(|_| Error::Invalid("INSERT size overflow".into()))?;
                    file.seek(SeekFrom::Start(r.start))?;
                    let mut buf = vec![0u8; len];
                    file.read_exact(&mut buf)?;
                    stream_pg_insert_rows(&buf, spec, &mut |_| {
                        count = count.saturating_add(1);
                        Ok(())
                    })?;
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
                if selected_names.contains(&idx.table_name) {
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

    /// Migrates an offline `pg_dump` `.sql` file (`COPY FROM stdin` / `INSERT`) into OpenDB.
    pub fn migrate_pg_dump(&mut self, dump_path: impl AsRef<Path>) -> Result<MigrationReport> {
        self.migrate_pg_dump_with_options(dump_path, &MigrationOptions::default())
    }

    /// Migrates an offline `pg_dump` `.sql` file with full options and optional verification.
    pub fn migrate_pg_dump_with_options(
        &mut self,
        dump_path: impl AsRef<Path>,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        if options.dry_run {
            return Self::assess_pg_dump(dump_path, options);
        }

        let inv = scan_pg_dump_inventory(dump_path.as_ref())?;
        let mut warnings = inv.warnings.clone();
        let specs = filter_pg_tables(&inv, options, &mut warnings)?;
        let selected_names: HashSet<String> = specs.iter().map(|s| s.target_name.clone()).collect();

        let mut report = MigrationReport {
            dry_run: false,
            ..Default::default()
        };
        let mut digests: BTreeMap<String, (Vec<String>, u64, String)> = BTreeMap::new();
        let mut file = File::open(dump_path.as_ref())?;

        for spec in &specs {
            create_table_with_fallback(self, spec, &mut warnings)?;
            let mut inserter = BatchInserter::new(self, spec, options)?;
            if let Some(copies) = inv.copies.get(&spec.target_name) {
                for c in copies {
                    stream_pg_copy_rows(&mut file, c, spec, &mut |row| inserter.push(self, row))?;
                }
            }
            if let Some(inserts) = inv.inserts.get(&spec.target_name) {
                for r in inserts {
                    let len = usize::try_from(r.end.saturating_sub(r.start))
                        .map_err(|_| Error::Invalid("INSERT size overflow".into()))?;
                    file.seek(SeekFrom::Start(r.start))?;
                    let mut buf = vec![0u8; len];
                    file.read_exact(&mut buf)?;
                    stream_pg_insert_rows(&buf, spec, &mut |row| inserter.push(self, row))?;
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

        create_indexes_and_views(
            self,
            &selected_names,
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

    /// Inspects a live PostgreSQL or `opendb serve` instance (`postgres://...`).
    pub fn assess_postgres_url(url: &str, options: &MigrationOptions) -> Result<MigrationReport> {
        let parsed = parse_connection_url(url, 5432)?;
        let mut conn = PgConn::connect(&parsed)?;
        let inv = discover_pg_live_inventory(&mut conn, options)?;
        let selected_names: HashSet<String> =
            inv.tables.iter().map(|s| s.target_name.clone()).collect();
        let where_sql = options
            .filter_where
            .as_deref()
            .map(strip_where_prefix)
            .filter(|w| !w.is_empty())
            .map(|w| format!(" WHERE {w}"))
            .unwrap_or_default();

        let mut report = MigrationReport {
            dry_run: true,
            ..Default::default()
        };
        for spec in &inv.tables {
            let tbl_q = quote_ident(&spec.target_name);
            let rows = conn.query_all(&format!("SELECT COUNT(*) FROM {tbl_q}{where_sql}"))?;
            let count = rows
                .first()
                .and_then(|r| r.first())
                .and_then(|c| c.as_deref())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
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
                if selected_names.contains(&idx.table_name) {
                    report.indexes.push(idx.name.clone());
                }
            }
        }
        if options.include_views {
            for v in &inv.views {
                report.views.push(v.name.clone());
            }
        }
        report.warnings = inv.warnings;
        conn.terminate();
        Ok(report)
    }

    /// Migrates tables, constraints, indexes, views, sequences, and data live over PGWire v3.0.
    pub fn migrate_postgres_url(&mut self, url: &str) -> Result<MigrationReport> {
        self.migrate_postgres_url_with_options(url, &MigrationOptions::default())
    }

    /// Migrates live over PGWire v3.0 with filtering, batching, and digest verification.
    pub fn migrate_postgres_url_with_options(
        &mut self,
        url: &str,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        if options.dry_run {
            return Self::assess_postgres_url(url, options);
        }
        let parsed = parse_connection_url(url, 5432)?;
        let mut conn = PgConn::connect(&parsed)?;
        let inv = discover_pg_live_inventory(&mut conn, options)?;
        let mut warnings = inv.warnings;
        let selected_names: HashSet<String> =
            inv.tables.iter().map(|s| s.target_name.clone()).collect();
        let where_sql = options
            .filter_where
            .as_deref()
            .map(strip_where_prefix)
            .filter(|w| !w.is_empty())
            .map(|w| format!(" WHERE {w}"))
            .unwrap_or_default();

        let mut report = MigrationReport {
            dry_run: false,
            ..Default::default()
        };
        let mut digests: BTreeMap<String, (Vec<String>, u64, String)> = BTreeMap::new();

        for spec in &inv.tables {
            create_table_with_fallback(self, spec, &mut warnings)?;
            let col_types: Vec<DataType> = spec
                .columns
                .iter()
                .map(|c| c.data_type.unwrap_or(DataType::Text))
                .collect();
            let select_cols = spec
                .columns
                .iter()
                .map(|c| quote_ident(&c.name))
                .collect::<Vec<_>>()
                .join(", ");
            let tbl_q = quote_ident(&spec.target_name);
            let select_sql = format!("SELECT {select_cols} FROM {tbl_q}{where_sql}");

            let mut inserter = BatchInserter::new(self, spec, options)?;
            conn.query_stream(&select_sql, |cells| {
                let mut row = Vec::with_capacity(col_types.len());
                for (i, &dt) in col_types.iter().enumerate() {
                    let val = pgwire_row_cell_to_value(cells.get(i).copied().flatten(), dt)?;
                    row.push(val);
                }
                inserter.push(self, row)
            })?;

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

        conn.terminate();

        create_indexes_and_views(
            self,
            &selected_names,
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
}
