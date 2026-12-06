//! Zero-lock-in OpenDB exporter: DuckDB `EXPORT DATABASE` directories & deterministic SQL dumps.

use super::migrate::{
    MigTableSpec, MigrationWarning, normalize_ident, normalize_mig_constant_default, quote_ident,
    validate_and_toposort_mig_tables,
};
use super::{FormatOptions, TableData, atomic_write_bytes, write_file};
use crate::{Database, Error, OutputColumn, Result, StreamOptions, Value};
use opendb_common::DataType;
use opendb_sql::{SqlDialect, ast, parse_dialect_statement};
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;

/// SQL dump dialect for `Database::export_sql` / `opendb export`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExportDialect {
    Sqlite,
    Mysql,
    Postgres,
}

impl ExportDialect {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "sqlite" | "sqlite3" => Ok(Self::Sqlite),
            "mysql" | "mariadb" => Ok(Self::Mysql),
            "postgres" | "postgresql" | "pg" => Ok(Self::Postgres),
            other => Err(Error::Invalid(format!(
                "unsupported export SQL dialect '{other}' (supported: sqlite, mysql, postgres)"
            ))),
        }
    }
}

/// Output format for `Database::export_*` / `opendb export`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExportFormat {
    Sql,
    Parquet,
    Csv,
}

impl ExportFormat {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "sql" => Ok(Self::Sql),
            "parquet" | "pq" => Ok(Self::Parquet),
            "csv" => Ok(Self::Csv),
            other => Err(Error::Invalid(format!(
                "unsupported export format '{other}' (supported: sql, parquet, csv)"
            ))),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sql => "sql",
            Self::Parquet => "parquet",
            Self::Csv => "csv",
        }
    }
}

/// Summary of tables, schemas, indexes, views, and sequences written during export.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExportReport {
    pub tables: Vec<(String, u64)>,
    pub indexes: Vec<String>,
    pub views: Vec<String>,
    pub sequences: Vec<(String, i64)>,
    pub format: String,
}

impl ExportReport {
    pub fn total_rows(&self) -> u64 {
        self.tables.iter().map(|(_, count)| *count).sum()
    }
}

pub(crate) struct ExportCatalog {
    pub(crate) tables: Vec<MigTableSpec>,
    pub(crate) raw_table_sqls: HashMap<String, String>,
    pub(crate) indexes: Vec<(String, String, String)>, // (name, table_name, raw_sql)
    pub(crate) views: Vec<(String, String)>,           // (name, raw_sql)
}

pub(crate) fn introspect_opendb_catalog(db: &mut Database) -> Result<ExportCatalog> {
    let mut specs = Vec::new();
    let mut raw_table_sqls = HashMap::new();
    let mut views = Vec::new();
    let mut warnings: Vec<MigrationWarning> = Vec::new();

    let tbl_res = db.execute(
        "SELECT name, type, sql FROM opendb_tables() ORDER BY name",
        &[],
    )?;
    let mut seq_map: HashMap<String, i64> = HashMap::new();
    let seq_res = db.execute(
        "SELECT name, seq FROM opendb_sequences() ORDER BY name",
        &[],
    )?;
    for row in seq_res.rows {
        if let [Value::Text(name), Value::Integer(seq)] = row.as_slice() {
            seq_map.insert(name.to_lowercase(), *seq);
        }
    }

    for row in tbl_res.rows {
        match row.as_slice() {
            [Value::Text(name), Value::Text(kind), sql_val] if kind == "table" => {
                let lower = name.to_lowercase();
                let seq = seq_map.get(&lower).copied();
                if let Value::Text(sql) = sql_val {
                    raw_table_sqls.insert(lower.clone(), sql.clone());
                    let spec = parse_opendb_table_ddl(&lower, sql, seq, &mut warnings)?;
                    specs.push(spec);
                } else {
                    // Fallback if a legacy storage table lacks stored SQL DDL
                    let col_res = db.execute(
                        &format!(
                            "SELECT cid, name, type, notnull, pk FROM opendb_columns('{}')",
                            name.replace('\'', "''")
                        ),
                        &[],
                    )?;
                    let mut cols = Vec::new();
                    let mut pk_cols = Vec::new();
                    for crow in col_res.rows {
                        if let [
                            _,
                            Value::Text(cn),
                            Value::Text(cty),
                            Value::Integer(nn),
                            Value::Integer(pk_ord),
                        ] = crow.as_slice()
                        {
                            let dt = match cty.as_str() {
                                "INTEGER" => DataType::Integer,
                                "DOUBLE" => DataType::Float,
                                "BOOLEAN" => DataType::Boolean,
                                "BLOB" => DataType::Blob,
                                _ => DataType::Text,
                            };
                            if *pk_ord > 0 {
                                pk_cols.push((*pk_ord, cn.to_lowercase()));
                            }
                            cols.push(super::migrate::MigColumnSpec {
                                name: cn.clone(),
                                data_type: Some(dt),
                                is_integer_pk: *pk_ord == 1 && dt == DataType::Integer,
                                autoincrement: seq.is_some()
                                    && *pk_ord == 1
                                    && dt == DataType::Integer,
                                not_null: *nn != 0 || *pk_ord > 0,
                                unique: false,
                                default_expr: None,
                                checks: Vec::new(),
                            });
                        }
                    }
                    pk_cols.sort_by_key(|(ord, _)| *ord);
                    let pk_names = pk_cols.into_iter().map(|(_, n)| n).collect();
                    specs.push(MigTableSpec {
                        target_name: lower,
                        columns: cols,
                        primary_key_cols: pk_names,
                        unique_constraints: Vec::new(),
                        checks: Vec::new(),
                        foreign_keys: Vec::new(),
                        has_autoincrement: seq.is_some(),
                        sequence_watermark: seq,
                    });
                }
            }
            [Value::Text(name), Value::Text(kind), Value::Text(sql)] if kind == "view" => {
                views.push((name.to_lowercase(), sql.clone()));
            }
            _ => {}
        }
    }

    let sorted = validate_and_toposort_mig_tables(specs, &mut warnings);

    let mut indexes = Vec::new();
    let idx_res = db.execute(
        "SELECT name, table_name, definition FROM opendb_indexes() ORDER BY name",
        &[],
    )?;
    for row in idx_res.rows {
        if let [Value::Text(iname), Value::Text(tname), Value::Text(def)] = row.as_slice() {
            indexes.push((iname.to_lowercase(), tname.to_lowercase(), def.clone()));
        }
    }

    Ok(ExportCatalog {
        tables: sorted,
        raw_table_sqls,
        indexes,
        views,
    })
}

fn parse_opendb_table_ddl(
    name: &str,
    sql: &str,
    seq: Option<i64>,
    warnings: &mut Vec<MigrationWarning>,
) -> Result<MigTableSpec> {
    let ast::Statement::CreateTable(ct) = parse_dialect_statement(SqlDialect::Sqlite, sql)? else {
        return Err(Error::Corrupt(format!(
            "invalid catalog DDL for table '{name}'"
        )));
    };
    let mut table_pk_cols = Vec::new();
    let mut unique_constraints = Vec::new();
    let mut table_checks = Vec::new();
    let mut foreign_keys = Vec::new();

    for c in &ct.constraints {
        match c {
            ast::TableConstraint::PrimaryKey(p) => {
                table_pk_cols = p
                    .columns
                    .iter()
                    .filter_map(|ic| match &ic.column.expr {
                        ast::Expr::Identifier(id) => Some(normalize_ident(id).to_lowercase()),
                        _ => None,
                    })
                    .collect();
            }
            ast::TableConstraint::Unique(u) => {
                let ucols: Vec<String> = u
                    .columns
                    .iter()
                    .filter_map(|ic| match &ic.column.expr {
                        ast::Expr::Identifier(id) => Some(normalize_ident(id).to_lowercase()),
                        _ => None,
                    })
                    .collect();
                if !ucols.is_empty() {
                    unique_constraints.push(ucols);
                }
            }
            ast::TableConstraint::Check(chk) => table_checks.push((*chk.expr).clone()),
            ast::TableConstraint::ForeignKey(fk) => {
                let cols: Vec<String> = fk
                    .columns
                    .iter()
                    .map(|id| normalize_ident(id).to_lowercase())
                    .collect();
                if let Some(fkspec) = super::migrate::extract_mig_fk(fk, cols, name, warnings) {
                    foreign_keys.push(fkspec);
                }
            }
            _ => {}
        }
    }

    let mut cols = Vec::with_capacity(ct.columns.len());
    let mut inline_pk = Vec::new();
    let mut has_autoincrement = seq.is_some();

    for col in &ct.columns {
        let cname = normalize_ident(&col.name);
        let dt_str = col.data_type.to_string().to_ascii_uppercase();
        let dt = match dt_str.as_str() {
            "INTEGER" | "BIGINT" | "INT" | "SMALLINT" | "TINYINT" => DataType::Integer,
            "DOUBLE" | "REAL" | "FLOAT" => DataType::Float,
            "BOOLEAN" | "BOOL" => DataType::Boolean,
            "BLOB" | "BYTEA" => DataType::Blob,
            _ => DataType::Text,
        };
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
                    default_expr = normalize_mig_constant_default(e, Some(dt));
                }
                ast::ColumnOption::DialectSpecific(toks)
                    if toks
                        .iter()
                        .any(|t| t.to_string().eq_ignore_ascii_case("AUTOINCREMENT")) =>
                {
                    autoincrement = true;
                    has_autoincrement = true;
                }
                ast::ColumnOption::ForeignKey(fk) => {
                    if let Some(fkspec) = super::migrate::extract_mig_fk(
                        fk,
                        vec![cname.to_lowercase()],
                        name,
                        warnings,
                    ) {
                        foreign_keys.push(fkspec);
                    }
                }
                _ => {}
            }
        }

        if is_col_pk {
            inline_pk.push(cname.to_lowercase());
        }
        let is_pk = is_col_pk
            || (table_pk_cols.len() == 1 && table_pk_cols[0].eq_ignore_ascii_case(&cname));
        let is_int_pk = is_pk && dt == DataType::Integer;
        if is_int_pk && seq.is_some() {
            autoincrement = true;
        }
        cols.push(super::migrate::MigColumnSpec {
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
        inline_pk
    };
    for pk in &primary_key_cols {
        if let Some(c) = cols.iter_mut().find(|c| c.name.eq_ignore_ascii_case(pk)) {
            c.not_null = true;
        }
    }

    Ok(MigTableSpec {
        target_name: name.to_string(),
        columns: cols,
        primary_key_cols,
        unique_constraints,
        checks: table_checks,
        foreign_keys,
        has_autoincrement,
        sequence_watermark: seq,
    })
}

pub(crate) fn read_table_data(db: &mut Database, spec: &MigTableSpec) -> Result<TableData> {
    let proj = spec
        .columns
        .iter()
        .map(|c| quote_ident(&c.name))
        .collect::<Vec<_>>()
        .join(", ");
    let mut sql = format!("SELECT {proj} FROM {}", quote_ident(&spec.target_name));
    if !spec.primary_key_cols.is_empty() {
        let ord = spec
            .primary_key_cols
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        sql.push_str(&format!(" ORDER BY {ord}"));
    }

    let mut rows = Vec::new();
    let mut stream = db.stream_sql(&sql, &[], StreamOptions::default())?;
    while let Some(batch) = stream.next_batch()? {
        rows.extend(batch);
    }
    let columns = spec
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.data_type.unwrap_or(DataType::Text)))
        .collect();
    Ok(TableData { columns, rows })
}

fn build_duckdb_export_table_sql(spec: &MigTableSpec, seq_name: Option<&str>) -> String {
    let use_inline_pk = spec.primary_key_cols.len() == 1
        && (spec.has_autoincrement
            || spec
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&spec.primary_key_cols[0]))
                .is_some_and(|c| c.is_integer_pk));

    let mut parts = Vec::with_capacity(spec.columns.len() + 4);
    for col in &spec.columns {
        let dt = col.data_type.unwrap_or(DataType::Text);
        let duck_ty = match dt {
            DataType::Integer => "BIGINT",
            DataType::Float => "DOUBLE",
            DataType::Boolean => "BOOLEAN",
            DataType::Text => "VARCHAR",
            DataType::Blob => "BLOB",
        };
        let mut decl = format!("{} {duck_ty}", quote_ident(&col.name));
        let is_this_pk = use_inline_pk && spec.primary_key_cols[0].eq_ignore_ascii_case(&col.name);
        if is_this_pk {
            decl.push_str(" PRIMARY KEY");
            if let Some(sname) = seq_name
                && col.autoincrement
            {
                decl.push_str(&format!(" DEFAULT nextval('{sname}')"));
            }
        } else if col.not_null {
            decl.push_str(" NOT NULL");
        }
        if col.unique && !is_this_pk {
            decl.push_str(" UNIQUE");
        }
        if let Some(def) = &col.default_expr {
            decl.push_str(&format!(" DEFAULT {def}"));
        }
        for chk in &col.checks {
            decl.push_str(&format!(" CHECK ({chk})"));
        }
        parts.push(decl);
    }
    if !spec.primary_key_cols.is_empty() && !use_inline_pk {
        let list = spec
            .primary_key_cols
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        parts.push(format!("PRIMARY KEY ({list})"));
    }
    for ucols in &spec.unique_constraints {
        let list = ucols
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        parts.push(format!("UNIQUE ({list})"));
    }
    for chk in &spec.checks {
        parts.push(format!("CHECK ({chk})"));
    }
    for fk in &spec.foreign_keys {
        let cols = fk
            .columns
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let rcols = fk
            .ref_columns
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let mut clause = format!(
            "FOREIGN KEY ({cols}) REFERENCES {} ({rcols})",
            quote_ident(&fk.ref_table)
        );
        if fk.on_delete_cascade {
            clause.push_str(" ON DELETE CASCADE");
        }
        parts.push(clause);
    }
    format!(
        "CREATE TABLE {} ({});",
        quote_ident(&spec.target_name),
        parts.join(", ")
    )
}

fn quote_mysql_ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

fn convert_double_quotes_to_backticks(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    let mut in_single = false;
    while let Some(c) = chars.next() {
        if in_single {
            out.push(c);
            if c == '\'' {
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
        } else if c == '"' {
            out.push('`');
            while let Some(inner) = chars.next() {
                if inner == '"' {
                    if chars.peek() == Some(&'"') {
                        out.push('`');
                        out.push('`');
                        chars.next();
                    } else {
                        break;
                    }
                } else {
                    out.push(inner);
                }
            }
            out.push('`');
        } else {
            out.push(c);
        }
    }
    out
}

fn format_sql_literal(v: &Value, dialect: ExportDialect) -> Result<String> {
    match v {
        Value::Null => Ok("NULL".into()),
        Value::Integer(i) => Ok(i.to_string()),
        Value::Boolean(b) => Ok(match dialect {
            ExportDialect::Sqlite | ExportDialect::Postgres => {
                if *b { "true" } else { "false" }.into()
            }
            ExportDialect::Mysql => if *b { "1" } else { "0" }.into(),
        }),
        Value::Float(f) => {
            if !f.is_finite() {
                return Err(Error::Invalid(
                    "cannot export non-finite float to SQL".into(),
                ));
            }
            Ok(format!("{f:?}"))
        }
        Value::Text(s) => match dialect {
            ExportDialect::Sqlite => Ok(format!("'{}'", s.replace('\'', "''"))),
            ExportDialect::Mysql => {
                let mut out = String::from("'");
                for ch in s.chars() {
                    match ch {
                        '\0' => out.push_str("\\0"),
                        '\n' => out.push_str("\\n"),
                        '\r' => out.push_str("\\r"),
                        '\t' => out.push_str("\\t"),
                        '\'' => out.push_str("\\'"),
                        '"' => out.push_str("\\\""),
                        '\\' => out.push_str("\\\\"),
                        other => out.push(other),
                    }
                }
                out.push('\'');
                Ok(out)
            }
            ExportDialect::Postgres => {
                let needs_e = s.chars().any(|c| matches!(c, '\0'..='\x1f' | '\\'));
                if !needs_e {
                    Ok(format!("'{}'", s.replace('\'', "''")))
                } else {
                    let mut out = String::from("E'");
                    for ch in s.chars() {
                        match ch {
                            '\n' => out.push_str("\\n"),
                            '\r' => out.push_str("\\r"),
                            '\t' => out.push_str("\\t"),
                            '\'' => out.push_str("''"),
                            '\\' => out.push_str("\\\\"),
                            other => out.push(other),
                        }
                    }
                    out.push('\'');
                    Ok(out)
                }
            }
        },
        Value::Blob(b) => {
            let hex: String = b.iter().map(|byte| format!("{byte:02x}")).collect();
            Ok(match dialect {
                ExportDialect::Sqlite => format!("X'{hex}'"),
                ExportDialect::Mysql => {
                    if b.is_empty() {
                        "X''".into()
                    } else {
                        format!("0x{hex}")
                    }
                }
                ExportDialect::Postgres => format!("'\\x{hex}'::bytea"),
            })
        }
    }
}

fn mysql_indexed_text_cols(
    spec: &MigTableSpec,
    indexes: &[(String, String, String)],
) -> HashSet<String> {
    let mut set = HashSet::new();
    for c in &spec.primary_key_cols {
        set.insert(c.to_lowercase());
    }
    for u in &spec.unique_constraints {
        for c in u {
            set.insert(c.to_lowercase());
        }
    }
    for c in &spec.columns {
        if c.unique {
            set.insert(c.name.to_lowercase());
        }
    }
    for (_, tname, def) in indexes {
        if tname.eq_ignore_ascii_case(&spec.target_name)
            && let Ok(ast::Statement::CreateIndex(ci)) =
                parse_dialect_statement(SqlDialect::Sqlite, def)
        {
            for ic in ci.columns {
                if let ast::Expr::Identifier(id) = ic.column.expr {
                    set.insert(normalize_ident(&id).to_lowercase());
                }
            }
        }
    }
    set
}

fn build_mysql_create_table_sql(spec: &MigTableSpec, indexed_text: &HashSet<String>) -> String {
    let use_inline_pk = spec.primary_key_cols.len() == 1
        && (spec.has_autoincrement
            || spec
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&spec.primary_key_cols[0]))
                .is_some_and(|c| c.is_integer_pk));

    let mut parts = Vec::with_capacity(spec.columns.len() + 4);
    for col in &spec.columns {
        let dt = col.data_type.unwrap_or(DataType::Text);
        let my_ty = match dt {
            DataType::Integer => "BIGINT",
            DataType::Float => "DOUBLE",
            DataType::Boolean => "TINYINT(1)",
            DataType::Blob => "LONGBLOB",
            DataType::Text => {
                if indexed_text.contains(&col.name.to_lowercase()) {
                    "VARCHAR(255)"
                } else {
                    "LONGTEXT"
                }
            }
        };
        let mut decl = format!("{} {my_ty}", quote_mysql_ident(&col.name));
        let is_this_pk = use_inline_pk && spec.primary_key_cols[0].eq_ignore_ascii_case(&col.name);
        if col.not_null || is_this_pk {
            decl.push_str(" NOT NULL");
        }
        if col.autoincrement {
            decl.push_str(" AUTO_INCREMENT");
        }
        if is_this_pk {
            decl.push_str(" PRIMARY KEY");
        } else if col.unique {
            decl.push_str(" UNIQUE");
        }
        if let Some(def) = &col.default_expr {
            decl.push_str(&format!(" DEFAULT {def}"));
        }
        parts.push(decl);
    }

    if !spec.primary_key_cols.is_empty() && !use_inline_pk {
        let list = spec
            .primary_key_cols
            .iter()
            .map(|c| quote_mysql_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        parts.push(format!("PRIMARY KEY ({list})"));
    }
    for ucols in &spec.unique_constraints {
        let list = ucols
            .iter()
            .map(|c| quote_mysql_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        parts.push(format!("UNIQUE ({list})"));
    }
    for fk in &spec.foreign_keys {
        let cols = fk
            .columns
            .iter()
            .map(|c| quote_mysql_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let rcols = fk
            .ref_columns
            .iter()
            .map(|c| quote_mysql_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let mut clause = format!(
            "FOREIGN KEY ({cols}) REFERENCES {} ({rcols})",
            quote_mysql_ident(&fk.ref_table)
        );
        if fk.on_delete_cascade {
            clause.push_str(" ON DELETE CASCADE");
        }
        parts.push(clause);
    }

    let auto_opt = if spec.has_autoincrement {
        let next_id = spec.sequence_watermark.unwrap_or(0).saturating_add(1);
        format!(" AUTO_INCREMENT={next_id}")
    } else {
        String::new()
    };
    format!(
        "CREATE TABLE {} ({}) ENGINE=InnoDB{auto_opt} DEFAULT CHARSET=utf8mb4;",
        quote_mysql_ident(&spec.target_name),
        parts.join(", ")
    )
}

fn build_postgres_create_table_sql(spec: &MigTableSpec) -> String {
    let use_inline_pk = spec.primary_key_cols.len() == 1;
    let mut parts = Vec::with_capacity(spec.columns.len() + 4);
    for col in &spec.columns {
        let dt = col.data_type.unwrap_or(DataType::Text);
        let pg_ty = match dt {
            DataType::Integer => "BIGINT",
            DataType::Float => "DOUBLE PRECISION",
            DataType::Boolean => "BOOLEAN",
            DataType::Text => "TEXT",
            DataType::Blob => "BYTEA",
        };
        let mut decl = format!("{} {pg_ty}", quote_ident(&col.name));
        let is_this_pk = use_inline_pk && spec.primary_key_cols[0].eq_ignore_ascii_case(&col.name);
        if is_this_pk {
            decl.push_str(" PRIMARY KEY");
        } else if col.not_null {
            decl.push_str(" NOT NULL");
        }
        if col.unique && !is_this_pk {
            decl.push_str(" UNIQUE");
        }
        if let Some(def) = &col.default_expr {
            decl.push_str(&format!(" DEFAULT {def}"));
        }
        for chk in &col.checks {
            decl.push_str(&format!(" CHECK ({chk})"));
        }
        parts.push(decl);
    }
    if !spec.primary_key_cols.is_empty() && !use_inline_pk {
        let list = spec
            .primary_key_cols
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        parts.push(format!("PRIMARY KEY ({list})"));
    }
    for ucols in &spec.unique_constraints {
        let list = ucols
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        parts.push(format!("UNIQUE ({list})"));
    }
    for chk in &spec.checks {
        parts.push(format!("CHECK ({chk})"));
    }
    for fk in &spec.foreign_keys {
        let cols = fk
            .columns
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let rcols = fk
            .ref_columns
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let mut clause = format!(
            "FOREIGN KEY ({cols}) REFERENCES {} ({rcols})",
            quote_ident(&fk.ref_table)
        );
        if fk.on_delete_cascade {
            clause.push_str(" ON DELETE CASCADE");
        }
        parts.push(clause);
    }
    format!(
        "CREATE TABLE {} ({});",
        quote_ident(&spec.target_name),
        parts.join(", ")
    )
}

fn stream_insert_statements(
    db: &mut Database,
    spec: &MigTableSpec,
    dialect: ExportDialect,
    writer: &mut BufWriter<File>,
) -> Result<u64> {
    let proj = spec
        .columns
        .iter()
        .map(|c| quote_ident(&c.name))
        .collect::<Vec<_>>()
        .join(", ");
    let mut sql = format!("SELECT {proj} FROM {}", quote_ident(&spec.target_name));
    if !spec.primary_key_cols.is_empty() {
        let ord = spec
            .primary_key_cols
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        sql.push_str(&format!(" ORDER BY {ord}"));
    }

    let tname_q = match dialect {
        ExportDialect::Mysql => quote_mysql_ident(&spec.target_name),
        ExportDialect::Sqlite | ExportDialect::Postgres => quote_ident(&spec.target_name),
    };
    let col_list = spec
        .columns
        .iter()
        .map(|c| match dialect {
            ExportDialect::Mysql => quote_mysql_ident(&c.name),
            ExportDialect::Sqlite | ExportDialect::Postgres => quote_ident(&c.name),
        })
        .collect::<Vec<_>>()
        .join(", ");

    let mut total = 0u64;
    let mut stream = db.stream_sql(&sql, &[], StreamOptions::default())?;
    let mut pending_tuples: Vec<String> = Vec::with_capacity(200);
    let mut pending_bytes = 0usize;

    let flush_tuples = |w: &mut BufWriter<File>, buf: &mut Vec<String>| -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        writeln!(
            w,
            "INSERT INTO {tname_q} ({col_list}) VALUES {};",
            buf.join(", ")
        )?;
        buf.clear();
        Ok(())
    };

    while let Some(batch) = stream.next_batch()? {
        for row in batch {
            let mut vals = Vec::with_capacity(row.len());
            for v in &row {
                vals.push(format_sql_literal(v, dialect)?);
            }
            let tuple = format!("({})", vals.join(", "));
            pending_bytes += tuple.len();
            pending_tuples.push(tuple);
            total = total.saturating_add(1);
            if pending_tuples.len() >= 200 || pending_bytes >= 512 * 1024 {
                flush_tuples(writer, &mut pending_tuples)?;
                pending_bytes = 0;
            }
        }
    }
    flush_tuples(writer, &mut pending_tuples)?;
    Ok(total)
}

pub(crate) fn try_parse_export_database_sql(
    sql: &str,
    parameters: &[Value],
) -> Result<Option<(String, ExportFormat)>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let Some(first) = trimmed.split_whitespace().next() else {
        return Ok(None);
    };
    if !first.eq_ignore_ascii_case("EXPORT") {
        return Ok(None);
    }
    let after_export = trimmed[first.len()..].trim_start();
    let Some(second) = after_export.split_whitespace().next() else {
        return Ok(None);
    };
    if !second.eq_ignore_ascii_case("DATABASE") {
        return Ok(None);
    }
    if !parameters.is_empty() {
        return Err(Error::Invalid(
            "EXPORT DATABASE does not accept bind parameters".into(),
        ));
    }

    let rest = after_export[second.len()..].trim_start();
    let Some(after_q) = rest.strip_prefix('\'') else {
        return Err(Error::Invalid(
            "EXPORT DATABASE requires a single-quoted target directory: EXPORT DATABASE '<dir>' [(FORMAT PARQUET|CSV)]".into(),
        ));
    };
    let mut dir = String::new();
    let mut chars = after_q.char_indices();
    let mut end_idx = None;
    while let Some((i, c)) = chars.next() {
        if c == '\'' {
            if chars.as_str().starts_with('\'') {
                dir.push('\'');
                chars.next();
            } else {
                end_idx = Some(i + 1);
                break;
            }
        } else {
            dir.push(c);
        }
    }
    let Some(end_pos) = end_idx else {
        return Err(Error::Invalid(
            "unterminated directory string in EXPORT DATABASE".into(),
        ));
    };
    if dir.trim().is_empty() {
        return Err(Error::Invalid(
            "EXPORT DATABASE directory cannot be empty".into(),
        ));
    }

    let tail = after_q[end_pos..].trim();
    let mut format = ExportFormat::Parquet;
    if !tail.is_empty() {
        let inner = tail
            .strip_prefix('(')
            .and_then(|s| s.strip_suffix(')'))
            .ok_or_else(|| {
                Error::Invalid("EXPORT DATABASE options must use (FORMAT PARQUET|CSV)".into())
            })?
            .trim();
        let parts: Vec<&str> = inner.split_whitespace().collect();
        if parts.len() != 2 || !parts[0].eq_ignore_ascii_case("FORMAT") {
            return Err(Error::Invalid(
                "EXPORT DATABASE supports (FORMAT PARQUET) or (FORMAT CSV)".into(),
            ));
        }
        let fmt_val = parts[1].trim_matches('\'');
        format = ExportFormat::parse(fmt_val)?;
        if format == ExportFormat::Sql {
            return Err(Error::Invalid(
                "EXPORT DATABASE requires FORMAT PARQUET or CSV (use `opendb export` for SQL dumps)".into(),
            ));
        }
    }

    Ok(Some((dir, format)))
}

impl Database {
    /// Exports every user table, sequence, secondary index, and view in DuckDB `EXPORT DATABASE`
    /// directory layout (`schema.sql` + `load.sql` + `<table_name>.parquet` or `.csv`).
    pub fn export_database_dir(
        &mut self,
        dir: impl AsRef<Path>,
        format: ExportFormat,
    ) -> Result<ExportReport> {
        if format == ExportFormat::Sql {
            return Err(Error::Invalid(
                "export_database_dir supports ExportFormat::Parquet or ExportFormat::Csv".into(),
            ));
        }
        let target_dir = dir.as_ref();
        fs::create_dir_all(target_dir).map_err(|e| {
            Error::Invalid(format!(
                "failed to create export directory '{}': {e}",
                target_dir.display()
            ))
        })?;

        let cat = introspect_opendb_catalog(self)?;
        let mut schema_sql = String::from("-- OpenDB DuckDB-Compatible Export\n");
        let mut load_sql = String::new();
        let mut report = ExportReport {
            format: format.as_str().to_string(),
            ..Default::default()
        };

        let ext = match format {
            ExportFormat::Parquet => "parquet",
            ExportFormat::Csv => "csv",
            ExportFormat::Sql => unreachable!(),
        };

        for spec in &cat.tables {
            let mut seq_name = None;
            if spec.has_autoincrement
                && let Some(pk) = spec
                    .columns
                    .iter()
                    .find(|c| c.autoincrement || c.is_integer_pk)
            {
                let sname = format!("{}_{}_seq", spec.target_name, pk.name.to_lowercase());
                let seq_val = spec.sequence_watermark.unwrap_or(0);
                let next_start = seq_val.saturating_add(1);
                schema_sql.push_str(&format!(
                    "CREATE SEQUENCE {} START WITH {next_start};\n",
                    quote_ident(&sname)
                ));
                if seq_val > 0 {
                    report.sequences.push((spec.target_name.clone(), seq_val));
                }
                seq_name = Some(sname);
            }
            schema_sql.push_str(&build_duckdb_export_table_sql(spec, seq_name.as_deref()));
            schema_sql.push('\n');

            let td = read_table_data(self, spec)?;
            let fname = format!("{}.{ext}", spec.target_name);
            let fpath = target_dir.join(&fname);
            let write_opts = match format {
                ExportFormat::Parquet => FormatOptions::default(),
                ExportFormat::Csv => FormatOptions {
                    header: Some(true),
                    null_str: Some(r"\N".into()),
                    ..Default::default()
                },
                ExportFormat::Sql => unreachable!(),
            };
            let rows_written = write_file(&fpath, &td, &write_opts)?;
            report.tables.push((spec.target_name.clone(), rows_written));

            match format {
                ExportFormat::Parquet => {
                    load_sql.push_str(&format!(
                        "COPY {} FROM '{fname}' (FORMAT PARQUET);\n",
                        quote_ident(&spec.target_name)
                    ));
                }
                ExportFormat::Csv => {
                    load_sql.push_str(&format!(
                        "COPY {} FROM '{fname}' (FORMAT CSV, HEADER true, NULL '\\N');\n",
                        quote_ident(&spec.target_name)
                    ));
                }
                ExportFormat::Sql => unreachable!(),
            }
        }

        for (iname, _, def) in &cat.indexes {
            let clean = def.trim().trim_end_matches(';');
            schema_sql.push_str(&format!("{clean};\n"));
            report.indexes.push(iname.clone());
        }
        for (vname, vsql) in &cat.views {
            let clean = vsql.trim().trim_end_matches(';');
            schema_sql.push_str(&format!("{clean};\n"));
            report.views.push(vname.clone());
        }

        atomic_write_bytes(&target_dir.join("schema.sql"), schema_sql.as_bytes())?;
        atomic_write_bytes(&target_dir.join("load.sql"), load_sql.as_bytes())?;
        Ok(report)
    }

    /// Exports the full database atomically to a deterministic `.sql` dump in SQLite, MySQL,
    /// or PostgreSQL dialect.
    pub fn export_sql(
        &mut self,
        out_path: impl AsRef<Path>,
        dialect: ExportDialect,
    ) -> Result<ExportReport> {
        let dest = out_path.as_ref();
        let parent = dest
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        if !parent.exists() {
            return Err(Error::Invalid(format!(
                "output directory does not exist: '{}'",
                parent.display()
            )));
        }
        let file_name = dest
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("export.sql");
        let pid = std::process::id();
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let tmp_path = parent.join(format!(".{file_name}.opendb_tmp_{pid}_{nonce}"));

        let cat = introspect_opendb_catalog(self)?;
        let mut report = ExportReport {
            format: match dialect {
                ExportDialect::Sqlite => "sql:sqlite",
                ExportDialect::Mysql => "sql:mysql",
                ExportDialect::Postgres => "sql:postgres",
            }
            .to_string(),
            ..Default::default()
        };

        let res = (|| -> Result<()> {
            let f = File::create(&tmp_path).map_err(|e| {
                Error::Invalid(format!("failed to create '{}': {e}", dest.display()))
            })?;
            let mut w = BufWriter::with_capacity(64 * 1024, f);

            match dialect {
                ExportDialect::Sqlite => {
                    writeln!(w, "-- OpenDB SQLite3 Export")?;
                    writeln!(w, "PRAGMA foreign_keys=OFF;")?;
                    writeln!(w, "BEGIN TRANSACTION;")?;
                }
                ExportDialect::Mysql => {
                    writeln!(w, "-- MySQL dump (OpenDB Export)")?;
                    writeln!(w, "SET FOREIGN_KEY_CHECKS=0;")?;
                    writeln!(w, "SET SQL_MODE='NO_AUTO_VALUE_ON_ZERO';")?;
                }
                ExportDialect::Postgres => {
                    writeln!(w, "-- PostgreSQL database dump (OpenDB Export)")?;
                    writeln!(w, "BEGIN;")?;
                }
            }

            for spec in &cat.tables {
                match dialect {
                    ExportDialect::Sqlite => {
                        let need_auto =
                            spec.has_autoincrement && spec.sequence_watermark.unwrap_or(0) > 0;
                        let ddl = cat
                            .raw_table_sqls
                            .get(&spec.target_name)
                            .filter(|raw| {
                                !need_auto || raw.to_ascii_uppercase().contains("AUTOINCREMENT")
                            })
                            .cloned()
                            .unwrap_or_else(|| {
                                super::migrate::build_mig_create_table_sql(spec, true)
                            });
                        writeln!(w, "{};", ddl.trim().trim_end_matches(';'))?;
                    }
                    ExportDialect::Mysql => {
                        let idx_cols = mysql_indexed_text_cols(spec, &cat.indexes);
                        writeln!(w, "{}", build_mysql_create_table_sql(spec, &idx_cols))?;
                    }
                    ExportDialect::Postgres => {
                        writeln!(w, "{}", build_postgres_create_table_sql(spec))?;
                    }
                }

                let rows_written = stream_insert_statements(self, spec, dialect, &mut w)?;
                report.tables.push((spec.target_name.clone(), rows_written));

                if spec.has_autoincrement {
                    let seq_val = spec.sequence_watermark.unwrap_or(0);
                    if seq_val > 0 {
                        report.sequences.push((spec.target_name.clone(), seq_val));
                    }
                    match dialect {
                        ExportDialect::Sqlite => {
                            if seq_val > 0 {
                                let esc = spec.target_name.replace('\'', "''");
                                writeln!(
                                    w,
                                    "DELETE FROM \"sqlite_sequence\" WHERE \"name\" = '{esc}';"
                                )?;
                                writeln!(
                                    w,
                                    "INSERT INTO \"sqlite_sequence\"(\"name\", \"seq\") VALUES ('{esc}', {seq_val});"
                                )?;
                            }
                        }
                        ExportDialect::Mysql => {} // emitted cleanly in ENGINE=InnoDB AUTO_INCREMENT=N
                        ExportDialect::Postgres => {
                            if let Some(pk) = spec
                                .columns
                                .iter()
                                .find(|c| c.autoincrement || c.is_integer_pk)
                            {
                                let seq_name =
                                    format!("{}_{}_seq", spec.target_name, pk.name.to_lowercase());
                                writeln!(w, "CREATE SEQUENCE {};", quote_ident(&seq_name))?;
                                writeln!(
                                    w,
                                    "ALTER TABLE {} ALTER COLUMN {} SET DEFAULT nextval('{}');",
                                    quote_ident(&spec.target_name),
                                    quote_ident(&pk.name),
                                    seq_name.replace('\'', "''")
                                )?;
                                writeln!(
                                    w,
                                    "ALTER SEQUENCE {} OWNED BY {}.{};",
                                    quote_ident(&seq_name),
                                    quote_ident(&spec.target_name),
                                    quote_ident(&pk.name)
                                )?;
                                if seq_val > 0 {
                                    writeln!(
                                        w,
                                        "SELECT pg_catalog.setval('{}', {seq_val}, true);",
                                        seq_name.replace('\'', "''")
                                    )?;
                                }
                            }
                        }
                    }
                }
            }

            for (iname, _, def) in &cat.indexes {
                let clean = def.trim().trim_end_matches(';');
                match dialect {
                    ExportDialect::Mysql => {
                        writeln!(w, "{};", convert_double_quotes_to_backticks(clean))?;
                    }
                    ExportDialect::Sqlite | ExportDialect::Postgres => {
                        writeln!(w, "{clean};")?;
                    }
                }
                report.indexes.push(iname.clone());
            }

            for (vname, vsql) in &cat.views {
                let clean = vsql.trim().trim_end_matches(';');
                match dialect {
                    ExportDialect::Mysql => {
                        writeln!(w, "{};", convert_double_quotes_to_backticks(clean))?;
                    }
                    ExportDialect::Sqlite | ExportDialect::Postgres => {
                        writeln!(w, "{clean};")?;
                    }
                }
                report.views.push(vname.clone());
            }

            match dialect {
                ExportDialect::Sqlite => {
                    writeln!(w, "COMMIT;")?;
                    writeln!(w, "PRAGMA foreign_keys=ON;")?;
                }
                ExportDialect::Mysql => {
                    writeln!(w, "SET FOREIGN_KEY_CHECKS=1;")?;
                }
                ExportDialect::Postgres => {
                    writeln!(w, "COMMIT;")?;
                }
            }

            w.flush()?;
            let inner = w
                .into_inner()
                .map_err(|e| Error::Invalid(format!("flush failed: {e}")))?;
            inner.sync_all()?;
            fs::rename(&tmp_path, dest).map_err(|e| {
                Error::Invalid(format!("failed to finalize '{}': {e}", dest.display()))
            })?;
            Ok(())
        })();

        if res.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        res?;
        Ok(report)
    }
}

pub(crate) fn export_statement_result(rep: &ExportReport) -> crate::StatementResult {
    let total = rep.total_rows();
    let rows = rep
        .tables
        .iter()
        .map(|(tname, cnt)| {
            vec![
                Value::Text(tname.clone()),
                Value::Integer(*cnt as i64),
                Value::Text(rep.format.clone()),
            ]
        })
        .collect();
    crate::StatementResult {
        columns: vec![
            OutputColumn {
                name: "table_name".into(),
                data_type: DataType::Text,
                nullable: false,
            },
            OutputColumn {
                name: "rows".into(),
                data_type: DataType::Integer,
                nullable: false,
            },
            OutputColumn {
                name: "format".into(),
                data_type: DataType::Text,
                nullable: false,
            },
        ],
        rows,
        affected_rows: total,
        access_path: None,
    }
}
