//! Pure safe-Rust MySQL / MariaDB migrator: offline `mysqldump` SQL + online Wire v10 (`mysql://`).

use super::coerce_value;
use super::migrate::{
    BatchInserter, ConnUrl, MigColumnSpec, MigForeignKey, MigIndexSpec, MigTableSpec, MigViewSpec,
    MigrationOptions, MigrationReport, MigrationWarning, create_indexes_and_views,
    create_table_with_fallback, decode_hex_bytes, extract_mig_fk, finalize_verified_tables,
    index_sort_suffix, normalize_ident, normalize_mig_constant_default, object_table_name,
    parse_connection_url, parse_text_cell, quote_ident, strip_where_prefix, unescape_mysql_string,
    validate_and_toposort_mig_tables,
};
use super::wire_crypto::{sha1, sha256};
use crate::{Database, Error, Result};
use opendb_common::{DataType, Value};
use opendb_sql::{SqlDialect, ast, parse_dialect_statement};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::net::TcpStream;
use std::path::Path;
use std::time::Duration;

const MAX_MYSQL_DDL_BYTES: usize = 8 * 1024 * 1024;
const MAX_MYSQL_PACKET_BYTES: usize = 64 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Offline `mysqldump` Streaming Scanner & Migrator
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct InsertRange {
    start: u64,
    end: u64,
}

#[derive(Default)]
struct MysqlDumpInventory {
    tables: Vec<MigTableSpec>,
    table_positions: HashMap<String, usize>,
    inserts: HashMap<String, Vec<InsertRange>>,
    indexes: Vec<MigIndexSpec>,
    views: Vec<MigViewSpec>,
    warnings: Vec<MigrationWarning>,
}

fn mysql_table_auto_increment(options: &ast::CreateTableOptions) -> Option<i64> {
    let opts = match options {
        ast::CreateTableOptions::Plain(v)
        | ast::CreateTableOptions::With(v)
        | ast::CreateTableOptions::Options(v)
        | ast::CreateTableOptions::TableProperties(v) => v.as_slice(),
        ast::CreateTableOptions::None => return None,
    };
    for opt in opts {
        if let ast::SqlOption::KeyValue { key, value } = opt {
            let key_str = key.to_string().to_ascii_uppercase();
            if key_str == "AUTO_INCREMENT"
                && let ast::Expr::Value(v) = value
                && let ast::Value::Number(raw, false) = &v.value
                && let Ok(next_id) = raw.parse::<i64>()
                && next_id > 1
            {
                return Some(next_id.saturating_sub(1));
            }
        }
    }
    None
}

fn map_mysql_ast_type(
    dt: &ast::DataType,
    col_ref: &str,
    warnings: &mut Vec<MigrationWarning>,
) -> DataType {
    match dt {
        ast::DataType::Zerofill(inner) => map_mysql_ast_type(inner, col_ref, warnings),
        ast::DataType::Bool | ast::DataType::Boolean => DataType::Boolean,
        ast::DataType::TinyInt(Some(1)) => DataType::Boolean,
        ast::DataType::BigIntUnsigned(_) => {
            warnings.push(MigrationWarning {
                object_type: "type".into(),
                object_name: col_ref.to_string(),
                message: "MySQL BIGINT UNSIGNED mapped to signed 64-bit INTEGER; values > i64::MAX saturate/fail".into(),
            });
            DataType::Integer
        }
        ast::DataType::TinyInt(_)
        | ast::DataType::TinyIntUnsigned(_)
        | ast::DataType::UTinyInt
        | ast::DataType::Int2(_)
        | ast::DataType::Int2Unsigned(_)
        | ast::DataType::SmallInt(_)
        | ast::DataType::SmallIntUnsigned(_)
        | ast::DataType::USmallInt
        | ast::DataType::MediumInt(_)
        | ast::DataType::MediumIntUnsigned(_)
        | ast::DataType::Int(_)
        | ast::DataType::IntUnsigned(_)
        | ast::DataType::Int4(_)
        | ast::DataType::Int4Unsigned(_)
        | ast::DataType::Integer(_)
        | ast::DataType::IntegerUnsigned(_)
        | ast::DataType::Int8(_)
        | ast::DataType::Int8Unsigned(_)
        | ast::DataType::BigInt(_)
        | ast::DataType::UBigInt
        | ast::DataType::HugeInt
        | ast::DataType::UHugeInt
        | ast::DataType::Bit(_) => DataType::Integer,
        ast::DataType::Float(_)
        | ast::DataType::FloatUnsigned(_)
        | ast::DataType::Real
        | ast::DataType::RealUnsigned
        | ast::DataType::Double(_)
        | ast::DataType::DoubleUnsigned(_)
        | ast::DataType::DoublePrecision
        | ast::DataType::DoublePrecisionUnsigned
        | ast::DataType::Float4
        | ast::DataType::Float8
        | ast::DataType::Float32
        | ast::DataType::Float64
        | ast::DataType::Decimal(_)
        | ast::DataType::DecimalUnsigned(_)
        | ast::DataType::Numeric(_)
        | ast::DataType::Dec(_)
        | ast::DataType::DecUnsigned(_) => DataType::Float,
        ast::DataType::Binary(_)
        | ast::DataType::Varbinary(_)
        | ast::DataType::Blob(_)
        | ast::DataType::TinyBlob
        | ast::DataType::MediumBlob
        | ast::DataType::LongBlob
        | ast::DataType::Bytea
        | ast::DataType::Bytes(_) => DataType::Blob,
        ast::DataType::Custom(name, _) => map_mysql_type_str(&name.to_string(), col_ref, warnings),
        _ => DataType::Text,
    }
}

fn map_mysql_type_str(
    raw_col_type: &str,
    col_ref: &str,
    warnings: &mut Vec<MigrationWarning>,
) -> DataType {
    let lower = raw_col_type.trim().to_ascii_lowercase();
    let base = lower.split('(').next().unwrap_or(&lower).trim();
    if lower == "tinyint(1)"
        || lower.starts_with("tinyint(1) ")
        || matches!(base, "bool" | "boolean")
    {
        return DataType::Boolean;
    }
    if lower.contains("bigint") && lower.contains("unsigned") {
        warnings.push(MigrationWarning {
            object_type: "type".into(),
            object_name: col_ref.to_string(),
            message: "MySQL BIGINT UNSIGNED mapped to signed 64-bit INTEGER; values > i64::MAX may overflow".into(),
        });
        return DataType::Integer;
    }
    match base {
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" | "year" | "bit"
        | "int2" | "int4" | "int8" => DataType::Integer,
        "float" | "double" | "double precision" | "real" | "decimal" | "numeric" | "dec" => {
            DataType::Float
        }
        "blob" | "tinyblob" | "mediumblob" | "longblob" | "binary" | "varbinary" => DataType::Blob,
        _ => DataType::Text,
    }
}

fn extract_mysql_index_col(
    ic: &ast::IndexColumn,
    obj_name: &str,
    warnings: &mut Vec<MigrationWarning>,
) -> Option<String> {
    let dir = index_sort_suffix(ic);
    match &ic.column.expr {
        ast::Expr::Identifier(id) => Some(format!("{}{dir}", quote_ident(&normalize_ident(id)))),
        ast::Expr::Function(f) => {
            let (_, cname) = object_table_name(&f.name);
            if cname.is_empty() {
                None
            } else {
                warnings.push(MigrationWarning {
                    object_type: "index".into(),
                    object_name: obj_name.to_string(),
                    message: format!("MySQL prefix length on indexed column '{cname}' ignored"),
                });
                Some(format!("{}{dir}", quote_ident(&cname)))
            }
        }
        _ => None,
    }
}

fn index_cols_from_list(
    cols: &[ast::IndexColumn],
    obj_name: &str,
    warnings: &mut Vec<MigrationWarning>,
) -> Vec<String> {
    cols.iter()
        .filter_map(|c| extract_mysql_index_col(c, obj_name, warnings))
        .collect()
}

fn index_col_names_raw(cols: &[ast::IndexColumn]) -> Vec<String> {
    cols.iter()
        .filter_map(|ic| match &ic.column.expr {
            ast::Expr::Identifier(id) => Some(normalize_ident(id).to_lowercase()),
            ast::Expr::Function(f) => {
                let (_, n) = object_table_name(&f.name);
                (!n.is_empty()).then(|| n.to_lowercase())
            }
            _ => None,
        })
        .collect()
}

fn convert_backticks_to_double_quotes(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    let mut in_single = false;
    while let Some(c) = chars.next() {
        if in_single {
            out.push(c);
            if c == '\\' {
                if let Some(nx) = chars.next() {
                    out.push(nx);
                }
            } else if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    out.push('\'');
                    chars.next();
                } else {
                    in_single = false;
                }
            }
        } else if c == '\'' {
            in_single = true;
            out.push(c);
        } else if c == '`' {
            out.push('"');
            while let Some(inner) = chars.next() {
                if inner == '`' {
                    if chars.peek() == Some(&'`') {
                        out.push('"');
                        out.push('"');
                        chars.next();
                    } else {
                        break;
                    }
                } else {
                    if inner == '"' {
                        out.push('"');
                    }
                    out.push(inner);
                }
            }
            out.push('"');
        } else {
            out.push(c);
        }
    }
    out
}

fn parse_mysql_create_table(ct: &ast::CreateTable, inv: &mut MysqlDumpInventory) -> Result<()> {
    let (_, raw_name) = object_table_name(&ct.name);
    if raw_name.is_empty() {
        return Ok(());
    }
    let target_name = raw_name.to_lowercase();
    let mut table_pk_cols: Vec<String> = Vec::new();
    let mut unique_constraints: Vec<Vec<String>> = Vec::new();
    let mut table_checks: Vec<ast::Expr> = Vec::new();
    let mut foreign_keys: Vec<MigForeignKey> = Vec::new();
    let mut auto_idx_counter = 0usize;

    for constraint in &ct.constraints {
        match constraint {
            ast::TableConstraint::PrimaryKey(p) => {
                table_pk_cols = index_col_names_raw(&p.columns);
            }
            ast::TableConstraint::Unique(u) => {
                let ucols = index_col_names_raw(&u.columns);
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
            ast::TableConstraint::Index(ix) => {
                auto_idx_counter += 1;
                let idx_name = ix
                    .name
                    .as_ref()
                    .map(|id| normalize_ident(id).to_lowercase())
                    .unwrap_or_else(|| format!("idx_{target_name}_{auto_idx_counter}"));
                let cols = index_cols_from_list(&ix.columns, &idx_name, &mut inv.warnings);
                if !cols.is_empty() {
                    inv.indexes.push(MigIndexSpec {
                        name: idx_name,
                        table_name: target_name.clone(),
                        unique: false,
                        columns: cols,
                        predicate: None,
                    });
                }
            }
            ast::TableConstraint::FulltextOrSpatial(ft) => {
                let idx_name = ft
                    .opt_index_name
                    .as_ref()
                    .map(|id| normalize_ident(id).to_lowercase())
                    .unwrap_or_else(|| target_name.clone());
                let kind = if ft.fulltext { "FULLTEXT" } else { "SPATIAL" };
                inv.warnings.push(MigrationWarning {
                    object_type: "index".into(),
                    object_name: idx_name,
                    message: format!(
                        "MySQL {kind} index skipped (OpenDB uses binary B-tree/hash indexes + FTS)"
                    ),
                });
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
        let dt = map_mysql_ast_type(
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
                ast::ColumnOption::Default(e) => {
                    if let Some(norm) = normalize_mig_constant_default(e, Some(dt)) {
                        default_expr = Some(norm);
                    } else {
                        inv.warnings.push(MigrationWarning {
                            object_type: "default".into(),
                            object_name: format!("{target_name}.{cname}"),
                            message: format!(
                                "non-constant or type-mismatched DEFAULT ({e}) skipped"
                            ),
                        });
                    }
                }
                ast::ColumnOption::OnUpdate(_) => {
                    inv.warnings.push(MigrationWarning {
                        object_type: "column".into(),
                        object_name: format!("{target_name}.{cname}"),
                        message: "MySQL ON UPDATE trigger attribute skipped".into(),
                    });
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
                ast::ColumnOption::DialectSpecific(tokens)
                    if tokens
                        .iter()
                        .any(|t| t.to_string().eq_ignore_ascii_case("AUTO_INCREMENT")) =>
                {
                    autoincrement = true;
                }
                ast::ColumnOption::Generated { .. } => {
                    inv.warnings.push(MigrationWarning {
                        object_type: "column".into(),
                        object_name: format!("{target_name}.{cname}"),
                        message: "generated column treated as materialized column".into(),
                    });
                }
                _ => {}
            }
        }

        if is_col_pk {
            inline_pk_cols.push(cname_lower.clone());
        }
        let is_pk = is_col_pk || (table_pk_cols.len() == 1 && table_pk_cols[0] == cname_lower);
        let is_integer_pk = is_pk && dt == DataType::Integer;
        if autoincrement && is_integer_pk {
            has_autoincrement = true;
        }
        cols.push(MigColumnSpec {
            name: cname,
            data_type: Some(dt),
            is_integer_pk,
            autoincrement: autoincrement && is_integer_pk,
            not_null: not_null || is_integer_pk,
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
        }
    }

    let sequence_watermark = mysql_table_auto_increment(&ct.table_options);
    let spec = MigTableSpec {
        target_name: target_name.clone(),
        columns: cols,
        primary_key_cols,
        unique_constraints,
        checks: table_checks,
        foreign_keys,
        has_autoincrement,
        sequence_watermark,
    };
    let pos = inv.tables.len();
    inv.table_positions.insert(target_name, pos);
    inv.tables.push(spec);
    Ok(())
}

fn apply_mysql_alter_table(at: &ast::AlterTable, inv: &mut MysqlDumpInventory) {
    let (_, raw_name) = object_table_name(&at.name);
    let key = raw_name.to_lowercase();
    let Some(&pos) = inv.table_positions.get(&key) else {
        return;
    };
    for op in &at.operations {
        match op {
            ast::AlterTableOperation::AddConstraint { constraint, .. } => match constraint {
                ast::TableConstraint::PrimaryKey(p) => {
                    let pk = index_col_names_raw(&p.columns);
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
                    let ucols = index_col_names_raw(&u.columns);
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
                    if let Some(fkspec) = extract_mig_fk(fk, cols, &key, &mut inv.warnings) {
                        inv.tables[pos].foreign_keys.push(fkspec);
                    }
                }
                ast::TableConstraint::Check(chk) => {
                    inv.tables[pos].checks.push((*chk.expr).clone());
                }
                _ => {}
            },
            ast::AlterTableOperation::ModifyColumn {
                col_name, options, ..
            }
            | ast::AlterTableOperation::ChangeColumn {
                old_name: col_name,
                options,
                ..
            } => {
                let target_col = normalize_ident(col_name);
                let mut set_auto = false;
                if let Some(c) = inv.tables[pos]
                    .columns
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(&target_col))
                {
                    for opt in options {
                        if let ast::ColumnOption::DialectSpecific(tokens) = opt
                            && tokens
                                .iter()
                                .any(|t| t.to_string().eq_ignore_ascii_case("AUTO_INCREMENT"))
                            && c.data_type == Some(DataType::Integer)
                        {
                            c.autoincrement = true;
                            set_auto = true;
                        }
                    }
                }
                if set_auto {
                    inv.tables[pos].has_autoincrement = true;
                }
            }
            _ => {}
        }
    }
}

fn unwrap_mysql_conditional_comment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let chars: Vec<char> = raw.chars().collect();
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;
    let mut escaped = false;
    let mut conditional_depth = 0usize;

    while i < chars.len() {
        let c = chars[i];
        if in_single {
            out.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '\'' {
                if chars.get(i + 1) == Some(&'\'') {
                    out.push('\'');
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            out.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_double = false;
            }
            i += 1;
            continue;
        }
        if in_backtick {
            out.push(c);
            if c == '`' {
                in_backtick = false;
            }
            i += 1;
            continue;
        }

        if c == '\'' {
            in_single = true;
            out.push(c);
            i += 1;
            continue;
        }
        if c == '"' {
            in_double = true;
            out.push(c);
            i += 1;
            continue;
        }
        if c == '`' {
            in_backtick = true;
            out.push(c);
            i += 1;
            continue;
        }

        if c == '/' && chars.get(i + 1) == Some(&'*') && chars.get(i + 2) == Some(&'!') {
            i += 3;
            while i < chars.len() && chars[i].is_ascii_digit() {
                i += 1;
            }
            while i < chars.len() && chars[i].is_ascii_whitespace() {
                i += 1;
            }
            conditional_depth += 1;
            if !out.is_empty() && !out.ends_with(char::is_whitespace) {
                out.push(' ');
            }
            continue;
        }
        if conditional_depth > 0 && c == '*' && chars.get(i + 1) == Some(&'/') {
            conditional_depth -= 1;
            i += 2;
            continue;
        }
        out.push(c);
        i += 1;
    }
    out.trim().to_string()
}

fn scan_mysql_statement_prefix(
    file: &mut File,
    start: u64,
    end: u64,
    max_bytes: usize,
) -> Result<String> {
    let take = usize::try_from(end.saturating_sub(start))
        .unwrap_or(max_bytes)
        .min(max_bytes);
    file.seek(SeekFrom::Start(start))?;
    let mut buf = vec![0u8; take];
    file.read_exact(&mut buf)?;
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

fn extract_mysql_insert_table_name(prefix: &str) -> Option<String> {
    let trimmed = prefix.trim_start();
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("INSERT") {
        return None;
    }
    let mut rest = trimmed[6..].trim_start();
    for kw in [
        "LOW_PRIORITY ",
        "DELAYED ",
        "HIGH_PRIORITY ",
        "IGNORE ",
        "INTO ",
    ] {
        if rest.len() >= kw.len() && rest[..kw.len()].eq_ignore_ascii_case(kw) {
            rest = rest[kw.len()..].trim_start();
        }
    }
    // Parse `[db.]tbl` up to whitespace or `(`
    let mut parts: Vec<String> = Vec::new();
    loop {
        if let Some(after) = rest.strip_prefix('`') {
            let mut name = String::new();
            let mut chars = after.char_indices();
            let mut end_idx = after.len();
            while let Some((i, c)) = chars.next() {
                if c == '`' {
                    if chars.as_str().starts_with('`') {
                        name.push('`');
                        chars.next();
                    } else {
                        end_idx = i + 1;
                        break;
                    }
                } else {
                    name.push(c);
                }
            }
            parts.push(name);
            rest = after[end_idx..].trim_start();
        } else if let Some(after) = rest.strip_prefix('"') {
            if let Some(end_q) = after.find('"') {
                parts.push(after[..end_q].to_string());
                rest = after[end_q + 1..].trim_start();
            } else {
                break;
            }
        } else {
            let len = rest
                .find(|c: char| c.is_whitespace() || c == '(' || c == '.')
                .unwrap_or(rest.len());
            if len == 0 {
                break;
            }
            parts.push(rest[..len].to_lowercase());
            rest = rest[len..].trim_start();
        }
        if let Some(after_dot) = rest.strip_prefix('.') {
            rest = after_dot.trim_start();
            continue;
        }
        break;
    }
    parts.pop().map(|s| s.to_lowercase())
}

fn mysql_keyword_starts_with(s: &str, kw: &str) -> bool {
    let t = s.trim_start();
    t.len() >= kw.len()
        && t[..kw.len()].eq_ignore_ascii_case(kw)
        && t.as_bytes()
            .get(kw.len())
            .is_none_or(|b| b.is_ascii_whitespace() || matches!(b, b'(' | b'`' | b'"' | b';'))
}

struct ByteCursor {
    reader: BufReader<File>,
    pos: u64,
    peeked: Option<u8>,
}

impl ByteCursor {
    fn new(file: File) -> Self {
        Self {
            reader: BufReader::with_capacity(64 * 1024, file),
            pos: 0,
            peeked: None,
        }
    }

    fn next_byte(&mut self) -> Result<Option<(u64, u8)>> {
        if let Some(b) = self.peeked.take() {
            let off = self.pos;
            self.pos += 1;
            return Ok(Some((off, b)));
        }
        let mut one = [0u8; 1];
        let n = self.reader.read(&mut one)?;
        if n == 0 {
            return Ok(None);
        }
        let off = self.pos;
        self.pos += 1;
        Ok(Some((off, one[0])))
    }

    fn peek_byte(&mut self) -> Result<Option<u8>> {
        if self.peeked.is_some() {
            return Ok(self.peeked);
        }
        let mut one = [0u8; 1];
        let n = self.reader.read(&mut one)?;
        if n == 0 {
            return Ok(None);
        }
        self.peeked = Some(one[0]);
        Ok(Some(one[0]))
    }

    fn read_rest_of_line(&mut self) -> Result<String> {
        let mut out = Vec::new();
        while let Some((_, b)) = self.next_byte()? {
            if b == b'\n' {
                break;
            }
            out.push(b);
        }
        Ok(String::from_utf8_lossy(&out).into_owned())
    }
}

fn scan_mysql_dump_inventory(path: &Path) -> Result<MysqlDumpInventory> {
    let mut cur = ByteCursor::new(File::open(path)?);
    let mut inv = MysqlDumpInventory::default();
    let mut raw_stmt_ranges: Vec<(u64, u64, String)> = Vec::new();
    let mut delimiter = b";".to_vec();

    // Boundary-free byte-by-byte streaming SQL statement scanner.
    let mut stmt_start: Option<u64> = None;
    let mut prefix = Vec::<u8>::with_capacity(256);
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;
    let mut escaped = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;
    let mut block_conditional = false;
    let mut line_head = String::new();
    let mut at_line_start = true;
    let mut delim_matched = 0usize;

    let push_prefix = |pfx: &mut Vec<u8>, b: u8| {
        if pfx.len() < 256 {
            pfx.push(b);
        }
    };

    while let Some((off, b)) = cur.next_byte()? {
        if in_line_comment {
            if b == b'\n' {
                in_line_comment = false;
                at_line_start = true;
                line_head.clear();
            }
            continue;
        }

        if in_block_comment {
            if b == b'*' && cur.peek_byte()? == Some(b'/') {
                let _ = cur.next_byte()?;
                in_block_comment = false;
            }
            continue;
        }

        if in_single {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'\'' {
                if cur.peek_byte()? == Some(b'\'') {
                    let _ = cur.next_byte()?;
                } else {
                    in_single = false;
                }
            }
            continue;
        }

        if in_double {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                if cur.peek_byte()? == Some(b'"') {
                    let _ = cur.next_byte()?;
                } else {
                    in_double = false;
                }
            }
            continue;
        }

        if in_backtick {
            push_prefix(&mut prefix, b);
            if b == b'`' {
                if cur.peek_byte()? == Some(b'`') {
                    push_prefix(&mut prefix, b'`');
                    let _ = cur.next_byte()?;
                } else {
                    in_backtick = false;
                }
            }
            continue;
        }

        // Check DELIMITER directive at line start when no statement is open
        if stmt_start.is_none() && at_line_start {
            if b.is_ascii_alphabetic() && line_head.len() < 16 {
                line_head.push(b as char);
                if line_head.eq_ignore_ascii_case("DELIMITER")
                    && cur
                        .peek_byte()?
                        .is_some_and(|nx| nx.is_ascii_whitespace() && nx != b'\n')
                {
                    let rest = cur.read_rest_of_line()?;
                    let tok = rest.trim();
                    if !tok.is_empty() {
                        delimiter = tok.as_bytes().to_vec();
                    }
                    line_head.clear();
                    at_line_start = true;
                    continue;
                }
            } else if !b.is_ascii_whitespace() {
                // Re-emit buffered letters of line_head that weren't DELIMITER!
                at_line_start = false;
                if !line_head.is_empty() {
                    let head_len = line_head.len() as u64;
                    stmt_start = Some(off - head_len);
                    for hb in line_head.bytes() {
                        push_prefix(&mut prefix, hb);
                    }
                    line_head.clear();
                }
            } else if b == b'\n' {
                line_head.clear();
                at_line_start = true;
                continue;
            } else if line_head.is_empty() {
                continue;
            } else {
                // Non-DELIMITER word at start of line followed by whitespace -> start stmt!
                at_line_start = false;
                let head_len = line_head.len() as u64;
                stmt_start = Some(off - head_len);
                for hb in line_head.bytes() {
                    push_prefix(&mut prefix, hb);
                }
                line_head.clear();
            }
        }

        if stmt_start.is_none() && !line_head.is_empty() {
            continue;
        }

        if stmt_start.is_none() {
            if b.is_ascii_whitespace() {
                if b == b'\n' {
                    at_line_start = true;
                    line_head.clear();
                }
                continue;
            }
            if b == b'#' {
                in_line_comment = true;
                continue;
            }
            if b == b'-' && cur.peek_byte()? == Some(b'-') {
                let _ = cur.next_byte()?;
                in_line_comment = true;
                continue;
            }
            if b == b'/' && cur.peek_byte()? == Some(b'*') {
                let _ = cur.next_byte()?;
                if cur.peek_byte()? == Some(b'!') {
                    block_conditional = true;
                    stmt_start = Some(off);
                    push_prefix(&mut prefix, b'/');
                    push_prefix(&mut prefix, b'*');
                    continue;
                }
                in_block_comment = true;
                continue;
            }
            at_line_start = false;
            stmt_start = Some(off);
        } else if !block_conditional {
            if b == b'/' && cur.peek_byte()? == Some(b'*') {
                let _ = cur.next_byte()?;
                if cur.peek_byte()? != Some(b'!') {
                    in_block_comment = true;
                    delim_matched = 0;
                    continue;
                }
                // Conditional /*! inside statement: emit skipped "/*" bytes to prefix
                push_prefix(&mut prefix, b'/');
                push_prefix(&mut prefix, b'*');
                continue;
            }
            if b == b'-' && cur.peek_byte()? == Some(b'-') {
                let _ = cur.next_byte()?;
                in_line_comment = true;
                delim_matched = 0;
                continue;
            }
            if b == b'#' {
                in_line_comment = true;
                delim_matched = 0;
                continue;
            }
        }

        if b == b'\n' {
            at_line_start = true;
            line_head.clear();
        } else if !b.is_ascii_whitespace() {
            at_line_start = false;
        }

        if b == b'\'' {
            in_single = true;
            delim_matched = 0;
            push_prefix(&mut prefix, b);
            continue;
        }
        if b == b'"' {
            in_double = true;
            delim_matched = 0;
            push_prefix(&mut prefix, b);
            continue;
        }
        if b == b'`' {
            in_backtick = true;
            delim_matched = 0;
            push_prefix(&mut prefix, b);
            continue;
        }

        if block_conditional && b == b'*' && cur.peek_byte()? == Some(b'/') {
            push_prefix(&mut prefix, b'*');
            push_prefix(&mut prefix, b'/');
            let _ = cur.next_byte()?;
            block_conditional = false;
            delim_matched = 0;
            continue;
        }

        push_prefix(&mut prefix, b);

        if !block_conditional && !delimiter.is_empty() {
            if b == delimiter[delim_matched] {
                delim_matched += 1;
                if delim_matched == delimiter.len() {
                    if let Some(st) = stmt_start.take() {
                        let stmt_end = off + 1 - (delimiter.len() as u64);
                        let pfx_trim_len = prefix.len().saturating_sub(delimiter.len());
                        let pfx = String::from_utf8_lossy(&prefix[..pfx_trim_len]).into_owned();
                        raw_stmt_ranges.push((st, stmt_end, pfx));
                        prefix.clear();
                    }
                    delim_matched = 0;
                }
            } else {
                delim_matched = usize::from(b == delimiter[0]);
            }
        }
    }

    if let Some(st) = stmt_start.take() {
        let pfx = String::from_utf8_lossy(&prefix).into_owned();
        raw_stmt_ranges.push((st, cur.pos, pfx));
    }

    // Also handle edge case when delimiter markers sit near chunk boundaries: inspect classified statements cleanly!
    // Reopen file to read ONLY DDL statements (not INSERT payloads) into memory for Pass 1.
    let mut ddl_reader = File::open(path)?;
    for (start, end, pfx) in raw_stmt_ranges {
        let pfx_unwrapped = unwrap_mysql_conditional_comment(&pfx);
        if mysql_keyword_starts_with(&pfx_unwrapped, "INSERT") {
            if let Some(tbl) = extract_mysql_insert_table_name(&pfx_unwrapped) {
                inv.inserts
                    .entry(tbl)
                    .or_default()
                    .push(InsertRange { start, end });
            }
            continue;
        }
        if mysql_keyword_starts_with(&pfx_unwrapped, "SET")
            || mysql_keyword_starts_with(&pfx_unwrapped, "LOCK")
            || mysql_keyword_starts_with(&pfx_unwrapped, "UNLOCK")
            || mysql_keyword_starts_with(&pfx_unwrapped, "USE")
            || mysql_keyword_starts_with(&pfx_unwrapped, "DROP")
            || mysql_keyword_starts_with(&pfx_unwrapped, "START")
            || mysql_keyword_starts_with(&pfx_unwrapped, "BEGIN")
            || mysql_keyword_starts_with(&pfx_unwrapped, "COMMIT")
            || mysql_keyword_starts_with(&pfx_unwrapped, "SAVEPOINT")
        {
            continue;
        }
        if end.saturating_sub(start) > MAX_MYSQL_DDL_BYTES as u64 {
            continue;
        }
        let raw_sql =
            scan_mysql_statement_prefix(&mut ddl_reader, start, end, MAX_MYSQL_DDL_BYTES)?;
        let cleaned = unwrap_mysql_conditional_comment(&raw_sql);
        let trimmed = cleaned.trim();
        if trimmed.is_empty()
            || mysql_keyword_starts_with(trimmed, "SET")
            || mysql_keyword_starts_with(trimmed, "CREATE DATABASE")
            || mysql_keyword_starts_with(trimmed, "DROP")
            || mysql_keyword_starts_with(trimmed, "USE")
            || mysql_keyword_starts_with(trimmed, "LOCK")
            || mysql_keyword_starts_with(trimmed, "UNLOCK")
        {
            continue;
        }
        if mysql_keyword_starts_with(trimmed, "REPLACE") {
            inv.warnings.push(MigrationWarning {
                object_type: "statement".into(),
                object_name: "REPLACE".into(),
                message: "MySQL REPLACE INTO skipped in mysqldump importer".into(),
            });
            continue;
        }

        // Fast-path warning for triggers / procedures / functions which may use procedural syntax
        if let Some(routine_kind) = mysql_routine_or_trigger_kind(trimmed) {
            let name = extract_object_name_after_keyword(
                trimmed,
                routine_kind.to_ascii_uppercase().as_str(),
            )
            .unwrap_or_else(|| routine_kind.into());
            let msg = if routine_kind == "trigger" {
                "MySQL trigger skipped (triggers are not migrated)".to_string()
            } else {
                format!("MySQL {routine_kind} skipped (stored routines are not migrated)")
            };
            inv.warnings.push(MigrationWarning {
                object_type: routine_kind.into(),
                object_name: name,
                message: msg,
            });
            continue;
        }

        match parse_dialect_statement(SqlDialect::Mysql, trimmed) {
            Ok(ast::Statement::CreateTable(ct)) => parse_mysql_create_table(&ct, &mut inv)?,
            Ok(ast::Statement::AlterTable(at)) => apply_mysql_alter_table(&at, &mut inv),
            Ok(ast::Statement::CreateIndex(ci)) => {
                let (_, tbl) = object_table_name(&ci.table_name);
                let tbl_lower = tbl.to_lowercase();
                let idx_name = ci
                    .name
                    .as_ref()
                    .map(|n| object_table_name(n).1.to_lowercase())
                    .unwrap_or_else(|| format!("idx_{tbl_lower}_{}", inv.indexes.len() + 1));
                let cols = index_cols_from_list(&ci.columns, &idx_name, &mut inv.warnings);
                if !cols.is_empty() {
                    inv.indexes.push(MigIndexSpec {
                        name: idx_name,
                        table_name: tbl_lower,
                        unique: ci.unique,
                        columns: cols,
                        predicate: ci
                            .predicate
                            .map(|p| convert_backticks_to_double_quotes(&p.to_string())),
                    });
                }
            }
            Ok(ast::Statement::CreateView(mut cv)) => {
                let (_, vname) = object_table_name(&cv.name);
                let vname_lower = vname.to_lowercase();
                cv.params = None;
                cv.or_replace = false;
                cv.if_not_exists = false;
                cv.name = ast::ObjectName(vec![ast::ObjectNamePart::Identifier(
                    ast::Ident::with_quote('"', vname_lower.clone()),
                )]);
                let view_sql =
                    convert_backticks_to_double_quotes(&ast::Statement::CreateView(cv).to_string());
                inv.views.push(MigViewSpec {
                    name: vname_lower,
                    sql: view_sql,
                });
            }
            Ok(ast::Statement::CreateTrigger(_)) => {
                inv.warnings.push(MigrationWarning {
                    object_type: "trigger".into(),
                    object_name: "trigger".into(),
                    message: "MySQL trigger skipped (triggers are not migrated)".into(),
                });
            }
            Ok(_) => {}
            Err(e) => {
                if mysql_keyword_starts_with(trimmed, "CREATE") {
                    inv.warnings.push(MigrationWarning {
                        object_type: "ddl".into(),
                        object_name: trimmed
                            .split_whitespace()
                            .nth(2)
                            .unwrap_or("unknown")
                            .to_string(),
                        message: format!("MySQL DDL statement skipped: {e}"),
                    });
                }
            }
        }
    }

    Ok(inv)
}

fn mysql_routine_or_trigger_kind(sql: &str) -> Option<&'static str> {
    let mut words = sql.split(|c: char| c.is_whitespace() || c == '(');
    if !words.next()?.eq_ignore_ascii_case("CREATE") {
        return None;
    }
    for tok in words.take(6) {
        if tok.is_empty() {
            continue;
        }
        if tok.eq_ignore_ascii_case("TRIGGER") {
            return Some("trigger");
        }
        if tok.eq_ignore_ascii_case("PROCEDURE") {
            return Some("procedure");
        }
        if tok.eq_ignore_ascii_case("FUNCTION") {
            return Some("function");
        }
        if matches!(
            tok.to_ascii_uppercase().as_str(),
            "TABLE" | "TEMPORARY" | "VIEW" | "INDEX" | "UNIQUE" | "DATABASE" | "SCHEMA"
        ) {
            return None;
        }
    }
    None
}

fn extract_object_name_after_keyword(sql: &str, keyword: &str) -> Option<String> {
    let upper = sql.to_ascii_uppercase();
    let idx = upper.find(keyword)?;
    let rest = sql[idx + keyword.len()..].trim_start();
    let tok = rest.split_whitespace().next()?;
    Some(
        tok.trim_matches(|c| matches!(c, '`' | '"' | '('))
            .to_string(),
    )
}

fn parse_mysql_insert_cols(header: &str) -> Option<Vec<String>> {
    // Parse explicit column list `INSERT [IGNORE] INTO tbl (c1, c2) VALUES`
    let upper = header.to_ascii_uppercase();
    let val_idx = upper.find("VALUES").or_else(|| upper.find("VALUE"))?;
    let before = &header[..val_idx];
    let open = before.find('(')?;
    let close = before.rfind(')')?;
    if close <= open {
        return None;
    }
    let inner = &before[open + 1..close];
    let cols = inner
        .split(',')
        .map(|part| {
            part.trim()
                .trim_matches(|c| matches!(c, '`' | '"'))
                .to_lowercase()
        })
        .filter(|c| !c.is_empty())
        .collect::<Vec<_>>();
    (!cols.is_empty()).then_some(cols)
}

fn eval_default_expr_literal(e: &ast::Expr, dt: DataType) -> Result<Value> {
    match e {
        ast::Expr::Nested(inner) => eval_default_expr_literal(inner, dt),
        ast::Expr::Value(v) => match &v.value {
            ast::Value::Null => Ok(Value::Null),
            ast::Value::Boolean(b) => Ok(coerce_value(Value::Boolean(*b), dt)),
            ast::Value::SingleQuotedString(s) => Ok(coerce_value(Value::Text(s.clone()), dt)),
            ast::Value::HexStringLiteral(h) => Ok(Value::Blob(decode_hex_bytes(h)?)),
            ast::Value::Number(raw, false) => {
                if dt == DataType::Float {
                    let f = raw
                        .parse::<f64>()
                        .map_err(|_| Error::Invalid("invalid float default".into()))?;
                    Ok(Value::Float(f))
                } else if dt == DataType::Boolean {
                    Ok(Value::Boolean(raw != "0"))
                } else if let Ok(i) = raw.parse::<i64>() {
                    Ok(coerce_value(Value::Integer(i), dt))
                } else {
                    Ok(Value::Text(raw.clone()))
                }
            }
            _ => Ok(Value::Null),
        },
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } => match eval_default_expr_literal(expr, dt)? {
            Value::Integer(i) => Ok(Value::Integer(i.wrapping_neg())),
            Value::Float(f) => Ok(Value::Float(-f)),
            other => Ok(other),
        },
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Plus,
            expr,
        } => eval_default_expr_literal(expr, dt),
        _ => Ok(Value::Null),
    }
}

fn default_row_template(spec: &MigTableSpec) -> Vec<Value> {
    spec.columns
        .iter()
        .map(|c| {
            let dt = c.data_type.unwrap_or(DataType::Text);
            c.default_expr
                .as_ref()
                .and_then(|e| eval_default_expr_literal(e, dt).ok())
                .unwrap_or(Value::Null)
        })
        .collect()
}

fn coerce_mig_value(v: Value, target: DataType) -> Value {
    if v == Value::Null || v.data_type() == Some(target) {
        return v;
    }
    match (v, target) {
        (Value::Integer(i), DataType::Boolean) => Value::Boolean(i != 0),
        (Value::Float(f), DataType::Integer) => Value::Integer(f as i64),
        (Value::Blob(b), DataType::Text) => Value::Text(String::from_utf8_lossy(&b).into_owned()),
        (other, target) => coerce_value(other, target),
    }
}

fn unescape_mysql_bytes(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0usize;
    while i < raw.len() {
        if raw[i] == b'\\' && i + 1 < raw.len() {
            match raw[i + 1] {
                b'0' => out.push(0),
                b'b' => out.push(0x08),
                b'n' => out.push(b'\n'),
                b'r' => out.push(b'\r'),
                b't' => out.push(b'\t'),
                b'Z' => out.push(0x1a),
                b'\'' => out.push(b'\''),
                b'"' => out.push(b'"'),
                b'\\' => out.push(b'\\'),
                other => out.push(other),
            }
            i += 2;
        } else {
            out.push(raw[i]);
            i += 1;
        }
    }
    out
}

fn stream_mysql_insert_rows(
    stmt_bytes: &[u8],
    spec: &MigTableSpec,
    on_row: &mut impl FnMut(Vec<Value>) -> Result<()>,
) -> Result<()> {
    let s = std::str::from_utf8(stmt_bytes)
        .map_err(|_| Error::Invalid("mysqldump INSERT statement is not valid UTF-8".into()))?;
    // Find `VALUES` outside quotes/backticks
    let bytes = s.as_bytes();
    let mut in_single = false;
    let mut in_backtick = false;
    let mut escaped = false;
    let mut values_keyword_end = None;
    let mut idx = 0usize;
    while idx < bytes.len() {
        let b = bytes[idx];
        if in_single {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'\'' {
                if idx + 1 < bytes.len() && bytes[idx + 1] == b'\'' {
                    idx += 2;
                    continue;
                }
                in_single = false;
            }
            idx += 1;
            continue;
        }
        if in_backtick {
            if b == b'`' {
                in_backtick = false;
            }
            idx += 1;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            idx += 1;
            continue;
        }
        if b == b'`' {
            in_backtick = true;
            idx += 1;
            continue;
        }
        let prev_ok = idx == 0 || !bytes[idx - 1].is_ascii_alphanumeric() && bytes[idx - 1] != b'_';
        if prev_ok && idx + 6 <= bytes.len() && bytes[idx..idx + 6].eq_ignore_ascii_case(b"VALUES")
        {
            let next_ok = idx + 6 == bytes.len()
                || !bytes[idx + 6].is_ascii_alphanumeric() && bytes[idx + 6] != b'_';
            if next_ok {
                values_keyword_end = Some(idx + 6);
                break;
            }
        }
        if prev_ok && idx + 5 <= bytes.len() && bytes[idx..idx + 5].eq_ignore_ascii_case(b"VALUE") {
            let next_ok = idx + 5 == bytes.len()
                || !bytes[idx + 5].is_ascii_alphanumeric() && bytes[idx + 5] != b'_';
            if next_ok {
                values_keyword_end = Some(idx + 5);
                break;
            }
        }
        idx += 1;
    }

    let Some(val_pos) = values_keyword_end else {
        return Ok(());
    };
    let col_map: Vec<usize> = if let Some(explicit_cols) = parse_mysql_insert_cols(&s[..val_pos]) {
        let mut map = Vec::with_capacity(explicit_cols.len());
        for cname in explicit_cols {
            let pos = spec
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(&cname))
                .ok_or_else(|| {
                    Error::Invalid(format!(
                        "column '{cname}' in INSERT not found in table '{}'",
                        spec.target_name
                    ))
                })?;
            map.push(pos);
        }
        map
    } else {
        (0..spec.columns.len()).collect()
    };

    let template = default_row_template(spec);
    let col_types: Vec<DataType> = spec
        .columns
        .iter()
        .map(|c| c.data_type.unwrap_or(DataType::Text))
        .collect();

    let mut pos = val_pos;
    loop {
        while pos < bytes.len() && (bytes[pos].is_ascii_whitespace() || bytes[pos] == b',') {
            pos += 1;
        }
        if pos >= bytes.len() || bytes[pos] != b'(' {
            break;
        }
        pos += 1; // skip '('

        let mut row = template.clone();
        let mut tuple_col = 0usize;
        loop {
            while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            if pos >= bytes.len() {
                return Err(Error::Corrupt("unterminated INSERT VALUES tuple".into()));
            }
            if bytes[pos] == b')' {
                pos += 1;
                break;
            }

            let val = parse_mysql_literal_token(bytes, &mut pos)?;
            if let Some(&dst_idx) = col_map.get(tuple_col) {
                row[dst_idx] = coerce_mig_value(val, col_types[dst_idx]);
            } else {
                return Err(Error::Invalid(format!(
                    "INSERT tuple width exceeds columns of '{}'",
                    spec.target_name
                )));
            }
            tuple_col += 1;

            while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            if pos < bytes.len() && bytes[pos] == b',' {
                pos += 1;
            } else if pos < bytes.len() && bytes[pos] == b')' {
                pos += 1;
                break;
            } else {
                return Err(Error::Corrupt(
                    "malformed separator inside INSERT tuple".into(),
                ));
            }
        }
        on_row(row)?;
    }
    Ok(())
}

fn parse_mysql_literal_token(bytes: &[u8], pos: &mut usize) -> Result<Value> {
    let p = *pos;
    if p >= bytes.len() {
        return Err(Error::Corrupt("unexpected EOF in INSERT value".into()));
    }

    // Optional charset introducer e.g. _binary '...', _utf8mb4 '...'
    if bytes[p] == b'_' {
        let mut end = p + 1;
        while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
            end += 1;
        }
        let is_binary = bytes[p..end].eq_ignore_ascii_case(b"_binary");
        while end < bytes.len() && bytes[end].is_ascii_whitespace() {
            end += 1;
        }
        if end < bytes.len() && bytes[end] == b'\'' {
            *pos = end + 1;
            let raw = scan_quoted_mysql_bytes(bytes, pos, b'\'')?;
            let decoded = unescape_mysql_bytes(raw);
            return Ok(if is_binary {
                Value::Blob(decoded)
            } else {
                Value::Text(String::from_utf8_lossy(&decoded).into_owned())
            });
        }
        if end + 1 < bytes.len()
            && bytes[end] == b'0'
            && (bytes[end + 1] == b'x' || bytes[end + 1] == b'X')
        {
            *pos = end;
            return parse_mysql_literal_token(bytes, pos);
        }
    }

    // National string N'...'
    if (bytes[p] == b'N' || bytes[p] == b'n') && p + 1 < bytes.len() && bytes[p + 1] == b'\'' {
        *pos = p + 2;
        let s = scan_quoted_mysql_string(bytes, pos, b'\'')?;
        return Ok(Value::Text(s));
    }

    // Hex string X'...'
    if (bytes[p] == b'X' || bytes[p] == b'x') && p + 1 < bytes.len() && bytes[p + 1] == b'\'' {
        let start = p + 2;
        let Some(rel_end) = bytes[start..].iter().position(|&b| b == b'\'') else {
            return Err(Error::Corrupt("unterminated X'...' literal".into()));
        };
        let hex_str = std::str::from_utf8(&bytes[start..start + rel_end])
            .map_err(|_| Error::Invalid("non-UTF8 hex literal".into()))?;
        *pos = start + rel_end + 1;
        return Ok(Value::Blob(decode_hex_bytes(hex_str)?));
    }

    // Bit string b'...'
    if (bytes[p] == b'b' || bytes[p] == b'B') && p + 1 < bytes.len() && bytes[p + 1] == b'\'' {
        let start = p + 2;
        let Some(rel_end) = bytes[start..].iter().position(|&b| b == b'\'') else {
            return Err(Error::Corrupt("unterminated b'...' literal".into()));
        };
        let bits = std::str::from_utf8(&bytes[start..start + rel_end])
            .map_err(|_| Error::Invalid("non-UTF8 bit literal".into()))?;
        *pos = start + rel_end + 1;
        let v = i64::from_str_radix(bits, 2)
            .map_err(|_| Error::Invalid("invalid binary bit literal".into()))?;
        return Ok(Value::Integer(v));
    }

    if bytes[p] == b'\'' {
        *pos = p + 1;
        let s = scan_quoted_mysql_string(bytes, pos, b'\'')?;
        return Ok(Value::Text(s));
    }
    if bytes[p] == b'"' {
        *pos = p + 1;
        let s = scan_quoted_mysql_string(bytes, pos, b'"')?;
        return Ok(Value::Text(s));
    }

    // Unquoted token until `,` or `)` or whitespace
    let mut end = p;
    while end < bytes.len()
        && !bytes[end].is_ascii_whitespace()
        && bytes[end] != b','
        && bytes[end] != b')'
    {
        end += 1;
    }
    let tok = std::str::from_utf8(&bytes[p..end])
        .map_err(|_| Error::Invalid("non-UTF8 literal token".into()))?;
    *pos = end;

    if tok.eq_ignore_ascii_case("NULL") {
        return Ok(Value::Null);
    }
    if tok.eq_ignore_ascii_case("TRUE") {
        return Ok(Value::Boolean(true));
    }
    if tok.eq_ignore_ascii_case("FALSE") {
        return Ok(Value::Boolean(false));
    }
    if let Some(hex) = tok.strip_prefix("0x").or_else(|| tok.strip_prefix("0X")) {
        return Ok(Value::Blob(decode_hex_bytes(hex)?));
    }
    if let Ok(i) = tok.parse::<i64>() {
        return Ok(Value::Integer(i));
    }
    if let Ok(f) = tok.parse::<f64>()
        && f.is_finite()
    {
        return Ok(Value::Float(f));
    }
    Ok(Value::Text(tok.to_string()))
}

fn scan_quoted_mysql_bytes<'a>(bytes: &'a [u8], pos: &mut usize, quote: u8) -> Result<&'a [u8]> {
    let start = *pos;
    let mut i = start;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\\' {
            i += 2;
            continue;
        }
        if b == quote {
            if i + 1 < bytes.len() && bytes[i + 1] == quote {
                i += 2;
                continue;
            }
            let slice = &bytes[start..i];
            *pos = i + 1;
            return Ok(slice);
        }
        i += 1;
    }
    Err(Error::Corrupt(
        "unterminated string literal in INSERT".into(),
    ))
}

fn scan_quoted_mysql_string(bytes: &[u8], pos: &mut usize, quote: u8) -> Result<String> {
    let raw_bytes = scan_quoted_mysql_bytes(bytes, pos, quote)?;
    let raw = std::str::from_utf8(raw_bytes)
        .map_err(|_| Error::Invalid("string literal in mysqldump is not valid UTF-8".into()))?;
    let mut unescaped = unescape_mysql_string(raw);
    let q_double = if quote == b'\'' { "''" } else { "\"\"" };
    let q_single = if quote == b'\'' { "'" } else { "\"" };
    // Preserve backslash-escaped quotes while folding SQL-doubled quotes if not backslash-escaped
    if raw.contains(q_double) && !raw.contains('\\') {
        unescaped = raw.replace(q_double, q_single);
    }
    Ok(unescaped)
}

fn filter_mysql_tables(
    inv: &MysqlDumpInventory,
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
                "table '{requested}' not found in MySQL source"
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
// Online MySQL Wire Protocol v10 Client (`mysql://`)
// ---------------------------------------------------------------------------

struct MysqlConn {
    stream: TcpStream,
    server_version: String,
}

impl MysqlConn {
    fn connect(url: &ConnUrl) -> Result<Self> {
        let stream = TcpStream::connect((url.host.as_str(), url.port)).map_err(|e| {
            Error::Invalid(format!(
                "failed to connect to MySQL at {}:{}: {e}",
                url.host, url.port
            ))
        })?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
        let mut conn = Self {
            stream,
            server_version: String::new(),
        };
        conn.handshake(url)?;
        Ok(conn)
    }

    fn read_packet(&mut self) -> Result<(u8, Vec<u8>)> {
        let mut full = Vec::new();
        let mut seq;
        loop {
            let mut hdr = [0u8; 4];
            self.stream.read_exact(&mut hdr)?;
            let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
            seq = hdr[3];
            if full.len() + len > MAX_MYSQL_PACKET_BYTES {
                return Err(Error::Invalid(
                    "MySQL packet exceeded 64 MiB safety limit".into(),
                ));
            }
            let prev = full.len();
            full.resize(prev + len, 0);
            if len > 0 {
                self.stream.read_exact(&mut full[prev..])?;
            }
            if len < 0xFF_FFFF {
                break;
            }
        }
        Ok((seq, full))
    }

    fn write_packet(&mut self, mut seq: u8, payload: &[u8]) -> Result<()> {
        let mut off = 0usize;
        loop {
            let remain = payload.len() - off;
            let chunk = remain.min(0xFF_FFFF);
            let hdr = [
                (chunk & 0xff) as u8,
                ((chunk >> 8) & 0xff) as u8,
                ((chunk >> 16) & 0xff) as u8,
                seq,
            ];
            self.stream.write_all(&hdr)?;
            if chunk > 0 {
                self.stream.write_all(&payload[off..off + chunk])?;
            }
            off += chunk;
            seq = seq.wrapping_add(1);
            if chunk < 0xFF_FFFF {
                break;
            }
        }
        self.stream.flush()?;
        Ok(())
    }

    fn handshake(&mut self, url: &ConnUrl) -> Result<()> {
        let (srv_seq, greeting) = self.read_packet()?;
        if greeting.is_empty() {
            return Err(Error::Invalid("empty MySQL server greeting".into()));
        }
        if greeting[0] == 0xff {
            return Err(parse_mysql_err(&greeting));
        }
        if greeting[0] != 0x0a {
            return Err(Error::Unsupported(format!(
                "unsupported MySQL protocol version {}",
                greeting[0]
            )));
        }

        let mut pos = 1usize;
        let nul_ver = greeting[pos..]
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| Error::Invalid("truncated MySQL server version".into()))?;
        self.server_version = String::from_utf8_lossy(&greeting[pos..pos + nul_ver]).into_owned();
        pos += nul_ver + 1;

        if pos + 4 + 8 + 1 + 2 > greeting.len() {
            return Err(Error::Invalid("truncated MySQL HandshakeV10 packet".into()));
        }
        pos += 4; // connection_id
        let mut scramble = Vec::with_capacity(20);
        scramble.extend_from_slice(&greeting[pos..pos + 8]);
        pos += 8;
        pos += 1; // filler

        let cap_low = u16::from_le_bytes([greeting[pos], greeting[pos + 1]]) as u32;
        pos += 2;
        if cap_low & 0x0200 == 0 {
            return Err(Error::Unsupported(
                "MySQL server does not support CLIENT_PROTOCOL_41".into(),
            ));
        }

        let mut cap_flags = cap_low;
        let mut plugin_name = String::from("mysql_native_password");

        if pos + 1 + 2 + 2 + 1 + 10 <= greeting.len() {
            pos += 1; // charset
            pos += 2; // status flags
            let cap_high = u16::from_le_bytes([greeting[pos], greeting[pos + 1]]) as u32;
            pos += 2;
            cap_flags |= cap_high << 16;
            let auth_data_len = greeting[pos] as usize;
            pos += 1;
            pos += 10; // reserved

            if cap_flags & 0x8000 != 0 {
                let part2_len = auth_data_len.saturating_sub(8).max(13);
                if pos + part2_len <= greeting.len() {
                    let part2 = &greeting[pos..pos + part2_len];
                    let trimmed = part2.strip_suffix(&[0]).unwrap_or(part2);
                    scramble.extend_from_slice(trimmed);
                    pos += part2_len;
                }
            }
            if cap_flags & 0x0008_0000 != 0 && pos < greeting.len() {
                let nul = greeting[pos..]
                    .iter()
                    .position(|&b| b == 0)
                    .unwrap_or(greeting.len() - pos);
                plugin_name = String::from_utf8_lossy(&greeting[pos..pos + nul]).into_owned();
            }
        }

        let pw = url.password.as_deref().unwrap_or("");
        let user = url.user.as_deref().unwrap_or("root");
        let auth_resp = compute_mysql_auth_response(&plugin_name, pw, &scramble)?;

        let mut client_caps = 0x0000_0001u32 // LONG_PASSWORD
            | 0x0000_0200 // PROTOCOL_41
            | 0x0000_8000 // SECURE_CONNECTION
            | 0x0002_0000 // MULTI_RESULTS
            | 0x0008_0000; // PLUGIN_AUTH
        if url.database.is_some() {
            client_caps |= 0x0000_0008; // CONNECT_WITH_DB
        }

        let mut resp = Vec::with_capacity(128);
        resp.extend_from_slice(&client_caps.to_le_bytes());
        resp.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes()); // max_packet_size
        resp.push(45); // utf8mb4
        resp.extend_from_slice(&[0u8; 23]);
        resp.extend_from_slice(user.as_bytes());
        resp.push(0);
        if auth_resp.len() < 251 {
            resp.push(auth_resp.len() as u8);
            resp.extend_from_slice(&auth_resp);
        } else {
            return Err(Error::Invalid(
                "MySQL auth response exceeds 250 bytes".into(),
            ));
        }
        if let Some(db) = &url.database {
            resp.extend_from_slice(db.as_bytes());
            resp.push(0);
        }
        resp.extend_from_slice(plugin_name.as_bytes());
        resp.push(0);

        let mut next_seq = srv_seq.wrapping_add(1);
        self.write_packet(next_seq, &resp)?;

        loop {
            let (pseq, pkt) = self.read_packet()?;
            if pkt.is_empty() {
                return Err(Error::Invalid("empty MySQL auth reply".into()));
            }
            next_seq = pseq.wrapping_add(1);
            match pkt[0] {
                0x00 => return Ok(()),
                0xff => return Err(parse_mysql_err(&pkt)),
                0xfe => {
                    // AuthSwitchRequest
                    let nul = pkt[1..].iter().position(|&b| b == 0).ok_or_else(|| {
                        Error::Invalid("truncated MySQL AuthSwitchRequest".into())
                    })?;
                    let new_plugin = String::from_utf8_lossy(&pkt[1..1 + nul]).into_owned();
                    let seed_raw = &pkt[1 + nul + 1..];
                    let seed = seed_raw.strip_suffix(&[0]).unwrap_or(seed_raw);
                    let token = compute_mysql_auth_response(&new_plugin, pw, seed)?;
                    self.write_packet(next_seq, &token)?;
                }
                0x01 => {
                    // AuthMoreData (caching_sha2_password)
                    if pkt.len() >= 2 && pkt[1] == 0x03 {
                        continue; // Fast auth success; OK packet follows
                    }
                    return Err(Error::Unsupported(
                        "MySQL caching_sha2_password full RSA/TLS exchange required; use mysql_native_password or a local TLS tunnel".into(),
                    ));
                }
                other => {
                    return Err(Error::Invalid(format!(
                        "unexpected MySQL auth packet 0x{other:02x}"
                    )));
                }
            }
        }
    }

    fn query_stream(
        &mut self,
        sql: &str,
        mut on_row: impl FnMut(&[Option<&[u8]>]) -> Result<()>,
    ) -> Result<Vec<String>> {
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(0x03); // COM_QUERY
        cmd.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &cmd)?;

        let (_, first) = self.read_packet()?;
        if first.is_empty() {
            return Err(Error::Invalid("empty MySQL COM_QUERY reply".into()));
        }
        if first[0] == 0xff {
            return Err(parse_mysql_err(&first));
        }
        if first[0] == 0x00 {
            return Ok(Vec::new());
        }

        let (col_count_u64, _) = read_lenenc_int(&first, 0)?;
        let col_count = usize::try_from(col_count_u64)
            .map_err(|_| Error::Invalid("MySQL column count overflow".into()))?;

        let mut col_names = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            let (_, col_pkt) = self.read_packet()?;
            col_names.push(parse_column_def_name(&col_pkt)?);
        }

        let (_, eof_pkt) = self.read_packet()?;
        if eof_pkt.is_empty() || eof_pkt[0] != 0xfe || eof_pkt.len() >= 9 {
            return Err(Error::Invalid(
                "expected MySQL EOF after column definitions".into(),
            ));
        }

        loop {
            let (_, row_pkt) = self.read_packet()?;
            if row_pkt.is_empty() {
                return Err(Error::Invalid("empty MySQL row packet".into()));
            }
            if row_pkt[0] == 0xff {
                return Err(parse_mysql_err(&row_pkt));
            }
            if row_pkt[0] == 0xfe && row_pkt.len() < 9 {
                break;
            }
            let mut cells: Vec<Option<&[u8]>> = Vec::with_capacity(col_count);
            let mut pos = 0usize;
            for _ in 0..col_count {
                if pos >= row_pkt.len() {
                    return Err(Error::Invalid("truncated MySQL result row".into()));
                }
                if row_pkt[pos] == 0xfb {
                    cells.push(None);
                    pos += 1;
                } else {
                    let (slen_u64, next_pos) = read_lenenc_int(&row_pkt, pos)?;
                    let slen = usize::try_from(slen_u64)
                        .map_err(|_| Error::Invalid("MySQL cell length overflow".into()))?;
                    if next_pos + slen > row_pkt.len() {
                        return Err(Error::Invalid("truncated MySQL row cell".into()));
                    }
                    cells.push(Some(&row_pkt[next_pos..next_pos + slen]));
                    pos = next_pos + slen;
                }
            }
            on_row(&cells)?;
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

    fn quit(mut self) {
        let _ = self.write_packet(0, &[0x01]);
    }
}

fn compute_mysql_auth_response(plugin: &str, password: &str, scramble: &[u8]) -> Result<Vec<u8>> {
    if password.is_empty() {
        return Ok(Vec::new());
    }
    match plugin {
        "mysql_native_password" | "" => {
            let s1 = sha1(password.as_bytes());
            let s2 = sha1(&s1);
            let mut input = Vec::with_capacity(scramble.len() + s2.len());
            input.extend_from_slice(scramble);
            input.extend_from_slice(&s2);
            let h = sha1(&input);
            let mut token = Vec::with_capacity(20);
            for i in 0..20 {
                token.push(s1[i] ^ h[i]);
            }
            Ok(token)
        }
        "caching_sha2_password" => {
            let s1 = sha256(password.as_bytes());
            let s2 = sha256(&s1);
            let mut input = Vec::with_capacity(s2.len() + scramble.len());
            input.extend_from_slice(&s2);
            input.extend_from_slice(scramble);
            let h = sha256(&input);
            let mut token = Vec::with_capacity(32);
            for i in 0..32 {
                token.push(s1[i] ^ h[i]);
            }
            Ok(token)
        }
        "mysql_clear_password" => {
            let mut out = password.as_bytes().to_vec();
            out.push(0);
            Ok(out)
        }
        other => Err(Error::Unsupported(format!(
            "unsupported MySQL authentication plugin '{other}'"
        ))),
    }
}

fn parse_mysql_err(pkt: &[u8]) -> Error {
    if pkt.len() < 3 {
        return Error::Invalid("malformed MySQL error packet".into());
    }
    let code = u16::from_le_bytes([pkt[1], pkt[2]]);
    let msg_start = if pkt.get(3) == Some(&b'#') && pkt.len() >= 9 {
        9
    } else {
        3
    };
    let msg = String::from_utf8_lossy(&pkt[msg_start..]);
    Error::Invalid(format!("MySQL error {code}: {msg}"))
}

fn read_lenenc_int(buf: &[u8], pos: usize) -> Result<(u64, usize)> {
    if pos >= buf.len() {
        return Err(Error::Invalid(
            "truncated MySQL length-encoded integer".into(),
        ));
    }
    let first = buf[pos];
    match first {
        0..=250 => Ok((u64::from(first), pos + 1)),
        0xfc => {
            if pos + 3 > buf.len() {
                return Err(Error::Invalid("truncated 2-byte lenenc int".into()));
            }
            Ok((
                u64::from(u16::from_le_bytes([buf[pos + 1], buf[pos + 2]])),
                pos + 3,
            ))
        }
        0xfd => {
            if pos + 4 > buf.len() {
                return Err(Error::Invalid("truncated 3-byte lenenc int".into()));
            }
            let v = u64::from(buf[pos + 1])
                | (u64::from(buf[pos + 2]) << 8)
                | (u64::from(buf[pos + 3]) << 16);
            Ok((v, pos + 4))
        }
        0xfe => {
            if pos + 9 > buf.len() {
                return Err(Error::Invalid("truncated 8-byte lenenc int".into()));
            }
            let arr: [u8; 8] = buf[pos + 1..pos + 9].try_into().expect("8 bytes");
            Ok((u64::from_le_bytes(arr), pos + 9))
        }
        0xfb | 0xff => Err(Error::Invalid(format!(
            "unexpected MySQL lenenc prefix 0x{first:02x}"
        ))),
    }
}

fn parse_column_def_name(pkt: &[u8]) -> Result<String> {
    let mut pos = 0usize;
    // catalog, schema, table, org_table, name
    for idx in 0..5 {
        let (slen_u64, next_pos) = read_lenenc_int(pkt, pos)?;
        let slen = usize::try_from(slen_u64)
            .map_err(|_| Error::Invalid("column def string overflow".into()))?;
        if next_pos + slen > pkt.len() {
            return Err(Error::Invalid("truncated MySQL ColumnDefinition41".into()));
        }
        if idx == 4 {
            return Ok(String::from_utf8_lossy(&pkt[next_pos..next_pos + slen]).into_owned());
        }
        pos = next_pos + slen;
    }
    Ok(String::new())
}

fn mysql_escape_str(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "''")
}

fn mysql_quote_ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

struct LiveMysqlInventory {
    database: String,
    tables: Vec<MigTableSpec>,
    indexes: Vec<MigIndexSpec>,
    views: Vec<MigViewSpec>,
    warnings: Vec<MigrationWarning>,
}

fn discover_mysql_live_inventory(
    conn: &mut MysqlConn,
    url: &ConnUrl,
    options: &MigrationOptions,
) -> Result<LiveMysqlInventory> {
    let mut warnings = Vec::new();
    let db_name = match &url.database {
        Some(d) => d.clone(),
        None => {
            let rows = conn.query_all("SELECT DATABASE()")?;
            rows.first()
                .and_then(|r| r.first())
                .and_then(|c| c.clone())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    Error::Invalid(
                        "MySQL URL has no database and SELECT DATABASE() returned NULL".into(),
                    )
                })?
        }
    };
    let db_esc = mysql_escape_str(&db_name);

    let tbl_rows = conn.query_all(&format!(
        "SELECT table_name, auto_increment FROM information_schema.tables \
         WHERE table_schema = '{db_esc}' AND table_type = 'BASE TABLE' ORDER BY table_name"
    ))?;

    let mut table_order = Vec::<String>::new();
    let mut table_map = HashMap::<String, MigTableSpec>::new();
    let filter_set: HashSet<String> = options.tables.iter().map(|t| t.to_lowercase()).collect();

    for row in &tbl_rows {
        let Some(Some(tname)) = row.first() else {
            continue;
        };
        let tlower = tname.to_lowercase();
        let watermark = row
            .get(1)
            .and_then(|o| o.as_deref())
            .and_then(|s| s.parse::<i64>().ok())
            .filter(|&n| n > 1)
            .map(|n| n.saturating_sub(1));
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
                sequence_watermark: watermark,
            },
        );
    }

    for requested in &filter_set {
        if !table_map.contains_key(requested) {
            return Err(Error::Invalid(format!(
                "table '{requested}' not found in MySQL database '{db_name}'"
            )));
        }
    }

    let col_rows = conn.query_all(&format!(
        "SELECT table_name, column_name, column_type, is_nullable, column_default, extra \
         FROM information_schema.columns WHERE table_schema = '{db_esc}' \
         ORDER BY table_name, ordinal_position"
    ))?;
    for row in col_rows {
        let (Some(tname), Some(cname), Some(ctype)) = (
            row.first().and_then(|v| v.as_deref()),
            row.get(1).and_then(|v| v.as_deref()),
            row.get(2).and_then(|v| v.as_deref()),
        ) else {
            continue;
        };
        let tlower = tname.to_lowercase();
        let Some(spec) = table_map.get_mut(&tlower) else {
            continue;
        };
        if !filter_set.is_empty() && !filter_set.contains(&tlower) {
            continue;
        }
        let dt = map_mysql_type_str(ctype, &format!("{tlower}.{cname}"), &mut warnings);
        let nullable = row
            .get(3)
            .and_then(|v| v.as_deref())
            .is_some_and(|s| s.eq_ignore_ascii_case("YES"));
        let extra = row.get(5).and_then(|v| v.as_deref()).unwrap_or("");
        let auto = extra.to_ascii_lowercase().contains("auto_increment") && dt == DataType::Integer;
        if auto {
            spec.has_autoincrement = true;
        }
        let default_expr = row.get(4).and_then(|v| v.as_deref()).and_then(|d| {
            let lit = match dt {
                DataType::Integer => ast::Expr::value(ast::Value::Number(d.to_string(), false)),
                DataType::Float => ast::Expr::value(ast::Value::Number(d.to_string(), false)),
                DataType::Boolean => ast::Expr::value(ast::Value::Boolean(
                    d == "1" || d.eq_ignore_ascii_case("true"),
                )),
                DataType::Text => ast::Expr::value(ast::Value::SingleQuotedString(d.to_string())),
                DataType::Blob => return None,
            };
            normalize_mig_constant_default(&lit, Some(dt))
        });

        spec.columns.push(MigColumnSpec {
            name: cname.to_string(),
            data_type: Some(dt),
            is_integer_pk: false,
            autoincrement: auto,
            not_null: !nullable || auto,
            unique: false,
            default_expr,
            checks: Vec::new(),
        });
    }

    // Constraints (PK + UNIQUE)
    let key_rows = conn.query_all(&format!(
        "SELECT tc.table_name, tc.constraint_name, tc.constraint_type, kcu.column_name \
         FROM information_schema.table_constraints tc \
         JOIN information_schema.key_column_usage kcu \
           ON tc.constraint_schema = kcu.constraint_schema \
          AND tc.table_name = kcu.table_name \
          AND tc.constraint_name = kcu.constraint_name \
         WHERE tc.constraint_schema = '{db_esc}' \
           AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE') \
         ORDER BY tc.table_name, tc.constraint_name, kcu.ordinal_position"
    ))?;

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
    let fk_rows = conn.query_all(&format!(
        "SELECT kcu.table_name, kcu.constraint_name, kcu.column_name, \
                kcu.referenced_table_name, kcu.referenced_column_name, rc.delete_rule \
         FROM information_schema.key_column_usage kcu \
         JOIN information_schema.referential_constraints rc \
           ON kcu.constraint_schema = rc.constraint_schema \
          AND kcu.table_name = rc.table_name \
          AND kcu.constraint_name = rc.constraint_name \
         WHERE kcu.constraint_schema = '{db_esc}' \
           AND kcu.referenced_table_name IS NOT NULL \
         ORDER BY kcu.table_name, kcu.constraint_name, kcu.ordinal_position"
    ))?;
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

    // Secondary indexes
    let idx_rows = conn.query_all(&format!(
        "SELECT table_name, index_name, non_unique, column_name, index_type \
         FROM information_schema.statistics \
         WHERE table_schema = '{db_esc}' AND index_name <> 'PRIMARY' \
         ORDER BY table_name, index_name, seq_in_index"
    ))?;
    let mut idx_groups: BTreeMap<(String, String), (bool, String, Vec<String>)> = BTreeMap::new();
    for row in idx_rows {
        if let (Some(Some(t)), Some(Some(iname)), Some(Some(nu)), Some(Some(col))) =
            (row.first(), row.get(1), row.get(2), row.get(3))
        {
            let itype = row
                .get(4)
                .and_then(|v| v.as_deref())
                .unwrap_or("BTREE")
                .to_ascii_uppercase();
            let entry = idx_groups
                .entry((t.to_lowercase(), iname.to_lowercase()))
                .or_insert_with(|| (nu == "0", itype, Vec::new()));
            entry.2.push(quote_ident(col));
        }
    }
    let mut indexes = Vec::new();
    for ((tlower, iname), (unique, itype, cols)) in idx_groups {
        if !filter_set.is_empty() && !filter_set.contains(&tlower) {
            continue;
        }
        if matches!(itype.as_str(), "FULLTEXT" | "SPATIAL") {
            warnings.push(MigrationWarning {
                object_type: "index".into(),
                object_name: iname,
                message: format!("MySQL {itype} index skipped"),
            });
            continue;
        }
        indexes.push(MigIndexSpec {
            name: iname,
            table_name: tlower,
            unique,
            columns: cols,
            predicate: None,
        });
    }

    // Views
    let view_rows = conn.query_all(&format!(
        "SELECT table_name, view_definition FROM information_schema.views \
         WHERE table_schema = '{db_esc}' ORDER BY table_name"
    ))?;
    let mut views = Vec::new();
    let db_prefix = format!("`{}`.", db_name);
    for row in view_rows {
        if let (Some(Some(vname)), Some(Some(def))) = (row.first(), row.get(1)) {
            let vlower = vname.to_lowercase();
            let def_clean = def.replace(&db_prefix, "");
            let view_sql = convert_backticks_to_double_quotes(&format!(
                "CREATE VIEW {} AS {def_clean}",
                quote_ident(&vlower)
            ));
            views.push(MigViewSpec {
                name: vlower,
                sql: view_sql,
            });
        }
    }

    let selected: Vec<MigTableSpec> = table_order
        .into_iter()
        .filter(|t| filter_set.is_empty() || filter_set.contains(t))
        .filter_map(|t| table_map.remove(&t))
        .collect();
    let sorted = validate_and_toposort_mig_tables(selected, &mut warnings);

    Ok(LiveMysqlInventory {
        database: db_name,
        tables: sorted,
        indexes,
        views,
        warnings,
    })
}

fn mysql_row_cell_to_value(cell: Option<&[u8]>, target: DataType) -> Result<Value> {
    let Some(bytes) = cell else {
        return Ok(Value::Null);
    };
    if target == DataType::Blob {
        return Ok(Value::Blob(bytes.to_vec()));
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|_| Error::Invalid("MySQL wire cell is not valid UTF-8".into()))?;
    parse_text_cell(text, target)
}

// ---------------------------------------------------------------------------
// Public Database Entrypoints
// ---------------------------------------------------------------------------

impl Database {
    /// Inspects an offline `mysqldump` `.sql` file without modifying any target DB.
    pub fn assess_mysql_dump(
        dump_path: impl AsRef<Path>,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        let inv = scan_mysql_dump_inventory(dump_path.as_ref())?;
        let mut warnings = inv.warnings.clone();
        let specs = filter_mysql_tables(&inv, options, &mut warnings)?;
        let selected_names: HashSet<String> = specs.iter().map(|s| s.target_name.clone()).collect();

        let mut report = MigrationReport {
            dry_run: true,
            ..Default::default()
        };

        let mut file = File::open(dump_path.as_ref())?;
        for spec in &specs {
            let mut count = 0u64;
            if let Some(ranges) = inv.inserts.get(&spec.target_name) {
                for r in ranges {
                    let len = usize::try_from(r.end.saturating_sub(r.start))
                        .map_err(|_| Error::Invalid("INSERT size overflow".into()))?;
                    file.seek(SeekFrom::Start(r.start))?;
                    let mut buf = vec![0u8; len];
                    file.read_exact(&mut buf)?;
                    stream_mysql_insert_rows(&buf, spec, &mut |_| {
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

    /// Migrates an offline `mysqldump` `.sql` file into this OpenDB database.
    pub fn migrate_mysql_dump(&mut self, dump_path: impl AsRef<Path>) -> Result<MigrationReport> {
        self.migrate_mysql_dump_with_options(dump_path, &MigrationOptions::default())
    }

    /// Migrates an offline `mysqldump` `.sql` file with full options and optional verification.
    pub fn migrate_mysql_dump_with_options(
        &mut self,
        dump_path: impl AsRef<Path>,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        if options.dry_run {
            return Self::assess_mysql_dump(dump_path, options);
        }

        let inv = scan_mysql_dump_inventory(dump_path.as_ref())?;
        let mut warnings = inv.warnings.clone();
        let specs = filter_mysql_tables(&inv, options, &mut warnings)?;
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
            if let Some(ranges) = inv.inserts.get(&spec.target_name) {
                for r in ranges {
                    let len = usize::try_from(r.end.saturating_sub(r.start))
                        .map_err(|_| Error::Invalid("INSERT size overflow".into()))?;
                    file.seek(SeekFrom::Start(r.start))?;
                    let mut buf = vec![0u8; len];
                    file.read_exact(&mut buf)?;
                    stream_mysql_insert_rows(&buf, spec, &mut |row| inserter.push(self, row))?;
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

    /// Inspects a live MySQL server (`mysql://user:pass@host:port/db`) without modifying target DB.
    pub fn assess_mysql_url(url: &str, options: &MigrationOptions) -> Result<MigrationReport> {
        let parsed = parse_connection_url(url, 3306)?;
        let mut conn = MysqlConn::connect(&parsed)?;
        let inv = discover_mysql_live_inventory(&mut conn, &parsed, options)?;
        let selected_names: HashSet<String> =
            inv.tables.iter().map(|s| s.target_name.clone()).collect();
        let db_q = mysql_quote_ident(&inv.database);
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
            let tbl_q = mysql_quote_ident(&spec.target_name);
            let rows =
                conn.query_all(&format!("SELECT COUNT(*) FROM {db_q}.{tbl_q}{where_sql}"))?;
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
        conn.quit();
        Ok(report)
    }

    /// Migrates tables, constraints, indexes, views, sequences, and data live over MySQL Wire v10.
    pub fn migrate_mysql_url(&mut self, url: &str) -> Result<MigrationReport> {
        self.migrate_mysql_url_with_options(url, &MigrationOptions::default())
    }

    /// Migrates live from a MySQL Wire v10 URL with filtering, batching, and verification options.
    pub fn migrate_mysql_url_with_options(
        &mut self,
        url: &str,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        if options.dry_run {
            return Self::assess_mysql_url(url, options);
        }
        let parsed = parse_connection_url(url, 3306)?;
        let mut conn = MysqlConn::connect(&parsed)?;
        let inv = discover_mysql_live_inventory(&mut conn, &parsed, options)?;
        let mut warnings = inv.warnings;
        let selected_names: HashSet<String> =
            inv.tables.iter().map(|s| s.target_name.clone()).collect();
        let db_q = mysql_quote_ident(&inv.database);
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
                .map(|c| mysql_quote_ident(&c.name))
                .collect::<Vec<_>>()
                .join(", ");
            let tbl_q = mysql_quote_ident(&spec.target_name);
            let select_sql = format!("SELECT {select_cols} FROM {db_q}.{tbl_q}{where_sql}");

            let mut inserter = BatchInserter::new(self, spec, options)?;
            conn.query_stream(&select_sql, |cells| {
                let mut row = Vec::with_capacity(col_types.len());
                for (i, &dt) in col_types.iter().enumerate() {
                    let val = mysql_row_cell_to_value(cells.get(i).copied().flatten(), dt)?;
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

        conn.quit();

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
