//! Shared migration options, reporting, dialect schema builders, URL parsing, and verification.

use super::coerce_value;
use crate::{Database, PreparedStatement, StreamOptions};
use opendb_common::{DataType, Error, Result, Value};
use opendb_sql::ast;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::Read;
use std::path::Path;

const DEFAULT_BATCH_SIZE: usize = 4096;
const MAX_BATCH_BYTES: usize = 32 * 1024 * 1024;

/// Source format / protocol selector for database migrations (`Database::migrate_source`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationSource {
    Auto,
    Sqlite,
    Mysql,
    Postgres,
    Duckdb,
    Parquet,
}

impl MigrationSource {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "sqlite" | "sqlite3" => Ok(Self::Sqlite),
            "mysql" | "mariadb" => Ok(Self::Mysql),
            "postgres" | "postgresql" | "pg" => Ok(Self::Postgres),
            "duckdb" => Ok(Self::Duckdb),
            "parquet" | "pq" => Ok(Self::Parquet),
            other => Err(Error::Invalid(format!(
                "unsupported migration source '{other}' (supported: auto, sqlite, mysql, postgres, duckdb, parquet)"
            ))),
        }
    }
}

/// Configuration options controlling database migrations (`migrate_*` / `assess_*`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationOptions {
    /// Inspect source schema, row counts, and warnings without writing target DB.
    pub dry_run: bool,
    /// Stream target tables back after import and verify row counts + order-independent digests.
    pub verify: bool,
    /// Optional case-insensitive table filter (empty means all user tables).
    pub tables: Vec<String>,
    /// Rows per write transaction batch when caller is not already inside an explicit transaction.
    pub batch_size: usize,
    /// Migrate secondary / unique / partial indexes when supported.
    pub include_indexes: bool,
    /// Migrate views when supported.
    pub include_views: bool,
    /// Restore AUTOINCREMENT / sequence watermarks.
    pub include_sequences: bool,
    /// Optional SQL WHERE predicate applied to online source table extraction.
    pub filter_where: Option<String>,
    /// Compact migrated tables into analytics tier column-chunks immediately after ingest.
    pub compact_analytics: bool,
}

impl Default for MigrationOptions {
    fn default() -> Self {
        Self {
            dry_run: false,
            verify: false,
            tables: Vec::new(),
            batch_size: DEFAULT_BATCH_SIZE,
            include_indexes: true,
            include_views: true,
            include_sequences: true,
            filter_where: None,
            compact_analytics: false,
        }
    }
}

impl MigrationOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn dry_run(mut self, enabled: bool) -> Self {
        self.dry_run = enabled;
        self
    }

    pub fn verify(mut self, enabled: bool) -> Self {
        self.verify = enabled;
        self
    }

    pub fn tables(mut self, tables: Vec<String>) -> Self {
        self.tables = tables;
        self
    }

    pub fn batch_size(mut self, size: usize) -> Self {
        self.batch_size = size;
        self
    }

    pub fn include_indexes(mut self, enabled: bool) -> Self {
        self.include_indexes = enabled;
        self
    }

    pub fn include_views(mut self, enabled: bool) -> Self {
        self.include_views = enabled;
        self
    }

    pub fn include_sequences(mut self, enabled: bool) -> Self {
        self.include_sequences = enabled;
        self
    }

    pub fn where_clause(mut self, clause: impl Into<String>) -> Self {
        let s = clause.into();
        let trimmed = s.trim();
        self.filter_where = (!trimmed.is_empty()).then(|| trimmed.to_string());
        self
    }

    pub fn compact_analytics(mut self, enabled: bool) -> Self {
        self.compact_analytics = enabled;
        self
    }

    pub(crate) fn resolved_batch_size(&self) -> usize {
        if self.batch_size == 0 {
            DEFAULT_BATCH_SIZE
        } else {
            self.batch_size
        }
    }
}

/// Non-fatal compatibility note emitted during schema assessment or migration.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MigrationWarning {
    pub object_type: String,
    pub object_name: String,
    pub message: String,
}

/// Verification result comparing source vs. imported rows for one migrated table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VerifiedTable {
    pub table: String,
    pub source_rows: u64,
    pub target_rows: u64,
    pub source_hash: String,
    pub target_hash: String,
    pub matched: bool,
}

/// Summary of schema objects, rows, warnings, and optional verification from a migration run.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MigrationReport {
    pub tables: Vec<(String, u64)>,
    pub indexes: Vec<String>,
    pub views: Vec<String>,
    pub sequences: Vec<(String, i64)>,
    pub warnings: Vec<MigrationWarning>,
    pub verified: Vec<VerifiedTable>,
    pub dry_run: bool,
    pub wal_frames_applied: u64,
}

impl MigrationReport {
    pub fn total_rows(&self) -> u64 {
        self.tables.iter().map(|(_, count)| *count).sum()
    }
}

/// Order-independent streaming multiset digest over row slices for migration verification.
#[derive(Clone, Debug)]
pub(crate) struct RowDigest {
    count: u64,
    sum1: u64,
    sum2: u64,
    xor1: u64,
}

impl Default for RowDigest {
    fn default() -> Self {
        Self::new()
    }
}

impl RowDigest {
    pub(crate) fn new() -> Self {
        Self {
            count: 0,
            sum1: 0,
            sum2: 0,
            xor1: 0,
        }
    }

    pub(crate) fn update(&mut self, row: &[Value]) {
        let mut h1 = 0x517c_c1b7_2722_0a95u64 ^ mix64(row.len() as u64);
        let mut h2 = 0x9e37_79b9_7f4a_7c15u64 ^ mix64((row.len() as u64).wrapping_add(17));
        for val in row {
            hash_value(&mut h1, &mut h2, val);
        }
        let f1 = mix64(h1);
        let f2 = mix64(h2);
        self.count = self.count.saturating_add(1);
        self.sum1 = self.sum1.wrapping_add(f1);
        self.sum2 = self.sum2.wrapping_add(f2);
        self.xor1 ^= f1;
    }

    pub(crate) fn count(&self) -> u64 {
        self.count
    }

    pub(crate) fn finish_hex(&self) -> String {
        format!("{:016x}{:016x}{:016x}", self.sum1, self.sum2, self.xor1)
    }
}

#[inline]
fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[inline]
fn feed_bytes(h1: &mut u64, h2: &mut u64, tag: u8, bytes: &[u8]) {
    *h1 = mix64(*h1 ^ u64::from(tag) ^ ((bytes.len() as u64).rotate_left(19)));
    *h2 = mix64(h2.rotate_left(13) ^ u64::from(tag) ^ (bytes.len() as u64));
    for chunk in bytes.chunks(8) {
        let mut word = [0u8; 8];
        word[..chunk.len()].copy_from_slice(chunk);
        let v = u64::from_le_bytes(word);
        *h1 = mix64(*h1 ^ v);
        *h2 = mix64(h2.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ v.rotate_left(29));
    }
}

fn hash_value(h1: &mut u64, h2: &mut u64, val: &Value) {
    match val {
        Value::Null => feed_bytes(h1, h2, 0, &[]),
        Value::Integer(i) => feed_bytes(h1, h2, 1, &i.to_le_bytes()),
        Value::Boolean(b) => feed_bytes(h1, h2, 2, &[u8::from(*b)]),
        Value::Float(f) => {
            let norm = if *f == 0.0 { 0.0f64 } else { *f };
            feed_bytes(h1, h2, 3, &norm.to_bits().to_le_bytes());
        }
        Value::Text(s) => feed_bytes(h1, h2, 4, s.as_bytes()),
        Value::Blob(b) => feed_bytes(h1, h2, 5, b),
    }
}

pub(crate) fn index_sort_suffix(ic: &ast::IndexColumn) -> &'static str {
    match ic.column.options.sort {
        Some(ast::OrderBySort::Desc) => " DESC",
        Some(ast::OrderBySort::Asc) => " ASC",
        _ => "",
    }
}

pub(crate) fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

pub(crate) fn opendb_sql_type(ty: DataType) -> &'static str {
    match ty {
        DataType::Integer => "INTEGER",
        DataType::Float => "DOUBLE",
        DataType::Boolean => "BOOLEAN",
        DataType::Text => "TEXT",
        DataType::Blob => "BLOB",
    }
}

pub(crate) fn verify_table_against_digest(
    db: &mut Database,
    table_name: &str,
    col_names: &[String],
    expected_rows: u64,
    expected_hash: &str,
) -> Result<VerifiedTable> {
    if col_names.is_empty() {
        return Err(Error::Invalid(format!(
            "cannot verify table '{table_name}' with zero columns"
        )));
    }
    let proj = col_names
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {proj} FROM {}", quote_ident(table_name));
    let mut digest = RowDigest::new();
    let mut stream = db.stream_sql(&sql, &[], StreamOptions::default())?;
    while let Some(batch) = stream.next_batch()? {
        for row in batch {
            digest.update(&row);
        }
    }
    let target_rows = digest.count();
    let target_hash = digest.finish_hex();
    let matched = target_rows == expected_rows && target_hash == expected_hash;
    Ok(VerifiedTable {
        table: table_name.to_string(),
        source_rows: expected_rows,
        target_rows,
        source_hash: expected_hash.to_string(),
        target_hash,
        matched,
    })
}

pub(crate) fn finalize_verified_tables(
    db: &mut Database,
    digests: BTreeMap<String, (Vec<String>, u64, String)>,
    report: &mut MigrationReport,
) -> Result<()> {
    for (tname, (cols, expected_rows, expected_hash)) in digests {
        let v = verify_table_against_digest(db, &tname, &cols, expected_rows, &expected_hash)?;
        if !v.matched {
            return Err(Error::Corrupt(format!(
                "migration verification failed on table '{tname}': rows {}/{}, digest {}/{}",
                v.source_rows, v.target_rows, v.source_hash, v.target_hash
            )));
        }
        report.verified.push(v);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Dialect-Agnostic Migration Schema, Topological FK Sort, & Batch Inserter
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) struct MigColumnSpec {
    pub name: String,
    pub data_type: Option<DataType>,
    pub is_integer_pk: bool,
    pub autoincrement: bool,
    pub not_null: bool,
    pub unique: bool,
    pub default_expr: Option<ast::Expr>,
    pub checks: Vec<ast::Expr>,
}

#[derive(Clone, Debug)]
pub(crate) struct MigForeignKey {
    pub columns: Vec<String>,
    pub ref_table: String,
    pub ref_columns: Vec<String>,
    pub on_delete_cascade: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct MigTableSpec {
    pub target_name: String,
    pub columns: Vec<MigColumnSpec>,
    pub primary_key_cols: Vec<String>,
    pub unique_constraints: Vec<Vec<String>>,
    pub checks: Vec<ast::Expr>,
    pub foreign_keys: Vec<MigForeignKey>,
    pub has_autoincrement: bool,
    pub sequence_watermark: Option<i64>,
}

impl MigTableSpec {
    pub(crate) fn col_names(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.name.clone()).collect()
    }

    pub(crate) fn has_unique_key(&self, cols: &[String]) -> bool {
        if self.primary_key_cols.len() == cols.len()
            && self
                .primary_key_cols
                .iter()
                .zip(cols)
                .all(|(a, b)| a.eq_ignore_ascii_case(b))
        {
            return true;
        }
        if cols.len() == 1
            && let Some(c) = self
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&cols[0]))
            && (c.unique || c.is_integer_pk)
        {
            return true;
        }
        self.unique_constraints.iter().any(|u| {
            u.len() == cols.len() && u.iter().zip(cols).all(|(a, b)| a.eq_ignore_ascii_case(b))
        })
    }

    pub(crate) fn column_type(&self, name: &str) -> Option<DataType> {
        self.columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name))
            .and_then(|c| c.data_type)
    }

    pub(crate) fn auto_pk_col(&self) -> Option<usize> {
        self.columns.iter().position(|c| c.autoincrement)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct MigIndexSpec {
    pub name: String,
    pub table_name: String,
    pub unique: bool,
    pub columns: Vec<String>,
    pub predicate: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct MigViewSpec {
    pub name: String,
    pub sql: String,
}

pub(crate) fn normalize_ident(id: &ast::Ident) -> String {
    if id.quote_style.is_some() {
        id.value.clone()
    } else {
        id.value.to_lowercase()
    }
}

pub(crate) fn object_table_name(obj: &ast::ObjectName) -> (Option<String>, String) {
    let parts: Vec<String> = obj
        .0
        .iter()
        .filter_map(|p| p.as_ident())
        .map(normalize_ident)
        .collect();
    match parts.as_slice() {
        [] => (None, String::new()),
        [single] => (None, single.clone()),
        [.., schema, table] => (Some(schema.clone()), table.clone()),
    }
}

pub(crate) fn normalize_mig_constant_default(
    e: &ast::Expr,
    col_ty: Option<DataType>,
) -> Option<ast::Expr> {
    match e {
        ast::Expr::Nested(inner) => normalize_mig_constant_default(inner, col_ty),
        ast::Expr::Cast { expr, .. } => normalize_mig_constant_default(expr, col_ty),
        ast::Expr::Value(v) => match &v.value {
            ast::Value::Null => Some(e.clone()),
            ast::Value::Boolean(_) => matches!(col_ty, Some(DataType::Boolean)).then(|| e.clone()),
            ast::Value::SingleQuotedString(s) => {
                if matches!(col_ty, Some(DataType::Boolean)) {
                    match s.to_ascii_lowercase().as_str() {
                        "true" | "t" | "1" => Some(ast::Expr::value(ast::Value::Boolean(true))),
                        "false" | "f" | "0" => Some(ast::Expr::value(ast::Value::Boolean(false))),
                        _ => None,
                    }
                } else {
                    matches!(col_ty, Some(DataType::Text) | None)
                        .then(|| ast::Expr::value(ast::Value::SingleQuotedString(s.clone())))
                }
            }
            ast::Value::EscapedStringLiteral(s) => matches!(col_ty, Some(DataType::Text) | None)
                .then(|| ast::Expr::value(ast::Value::SingleQuotedString(s.clone()))),
            ast::Value::HexStringLiteral(_) => {
                matches!(col_ty, Some(DataType::Blob)).then(|| e.clone())
            }
            ast::Value::SingleQuotedByteStringLiteral(s)
                if matches!(col_ty, Some(DataType::Boolean | DataType::Integer)) =>
            {
                let v = if s.chars().all(|c| c == '0' || c == '1') && !s.is_empty() {
                    i64::from_str_radix(s, 2).ok()?
                } else {
                    return None;
                };
                if matches!(col_ty, Some(DataType::Boolean)) {
                    Some(ast::Expr::value(ast::Value::Boolean(v != 0)))
                } else {
                    Some(ast::Expr::value(ast::Value::Number(v.to_string(), false)))
                }
            }
            ast::Value::Number(raw, false) => match col_ty {
                Some(DataType::Integer) | None => {
                    (!raw.contains(['.', 'e', 'E'])).then(|| e.clone())
                }
                Some(DataType::Float) => {
                    if raw.contains(['.', 'e', 'E']) {
                        Some(e.clone())
                    } else if let Ok(i) = raw.parse::<i64>() {
                        Some(ast::Expr::value(ast::Value::Number(
                            format!("{i}.0"),
                            false,
                        )))
                    } else {
                        None
                    }
                }
                Some(DataType::Boolean) => match raw.as_str() {
                    "0" => Some(ast::Expr::value(ast::Value::Boolean(false))),
                    "1" => Some(ast::Expr::value(ast::Value::Boolean(true))),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        },
        ast::Expr::UnaryOp {
            op: op @ (ast::UnaryOperator::Plus | ast::UnaryOperator::Minus),
            expr,
        } => {
            let inner = normalize_mig_constant_default(expr, col_ty)?;
            Some(ast::Expr::UnaryOp {
                op: *op,
                expr: Box::new(inner),
            })
        }
        _ => None,
    }
}

pub(crate) fn extract_mig_fk(
    fk: &ast::ForeignKeyConstraint,
    cols: Vec<String>,
    table_name: &str,
    warnings: &mut Vec<MigrationWarning>,
) -> Option<MigForeignKey> {
    if fk.index_name.is_some()
        || !matches!(
            fk.on_update,
            None | Some(ast::ReferentialAction::Restrict | ast::ReferentialAction::NoAction)
        )
    {
        warnings.push(MigrationWarning {
            object_type: "foreign_key".into(),
            object_name: table_name.to_string(),
            message: "unsupported ON UPDATE or FK modifier; FK dropped".into(),
        });
        return None;
    }
    let on_delete_cascade = match fk.on_delete {
        None | Some(ast::ReferentialAction::Restrict | ast::ReferentialAction::NoAction) => false,
        Some(ast::ReferentialAction::Cascade) => true,
        Some(other) => {
            warnings.push(MigrationWarning {
                object_type: "foreign_key".into(),
                object_name: table_name.to_string(),
                message: format!("unsupported ON DELETE {other}; FK dropped"),
            });
            return None;
        }
    };
    let (_, ref_tbl) = object_table_name(&fk.foreign_table);
    if ref_tbl.is_empty() {
        return None;
    }
    let ref_columns = fk
        .referred_columns
        .iter()
        .map(|c| normalize_ident(c).to_lowercase())
        .collect();
    Some(MigForeignKey {
        columns: cols,
        ref_table: ref_tbl.to_lowercase(),
        ref_columns,
        on_delete_cascade,
    })
}

pub(crate) fn validate_and_toposort_mig_tables(
    mut specs: Vec<MigTableSpec>,
    warnings: &mut Vec<MigrationWarning>,
) -> Vec<MigTableSpec> {
    let by_name: HashMap<String, MigTableSpec> = specs
        .iter()
        .map(|s| (s.target_name.to_lowercase(), s.clone()))
        .collect();

    for spec in &mut specs {
        let mut valid_fks = Vec::new();
        for mut fk in std::mem::take(&mut spec.foreign_keys) {
            let ref_key = fk.ref_table.to_lowercase();
            let Some(parent) = by_name.get(&ref_key) else {
                warnings.push(MigrationWarning {
                    object_type: "foreign_key".into(),
                    object_name: spec.target_name.clone(),
                    message: format!(
                        "FK target table '{}' not in migration set; FK dropped",
                        fk.ref_table
                    ),
                });
                continue;
            };
            fk.ref_table = parent.target_name.clone();
            if fk.ref_columns.is_empty() {
                if parent.primary_key_cols.len() == fk.columns.len() {
                    fk.ref_columns = parent.primary_key_cols.clone();
                } else {
                    warnings.push(MigrationWarning {
                        object_type: "foreign_key".into(),
                        object_name: spec.target_name.clone(),
                        message: format!(
                            "FK target '{}' lacks matching PK columns; FK dropped",
                            fk.ref_table
                        ),
                    });
                    continue;
                }
            }
            if !parent.has_unique_key(&fk.ref_columns) {
                warnings.push(MigrationWarning {
                    object_type: "foreign_key".into(),
                    object_name: spec.target_name.clone(),
                    message: format!(
                        "FK target '{}({})' lacks UNIQUE/PK constraint; FK dropped",
                        fk.ref_table,
                        fk.ref_columns.join(",")
                    ),
                });
                continue;
            }
            let types_ok = fk.columns.len() == fk.ref_columns.len()
                && fk.columns.iter().zip(&fk.ref_columns).all(|(c, rc)| {
                    spec.column_type(c).is_some() && spec.column_type(c) == parent.column_type(rc)
                });
            if !types_ok {
                warnings.push(MigrationWarning {
                    object_type: "foreign_key".into(),
                    object_name: spec.target_name.clone(),
                    message: format!(
                        "FK column types incompatible with '{}'; FK dropped",
                        fk.ref_table
                    ),
                });
                continue;
            }
            valid_fks.push(fk);
        }
        spec.foreign_keys = valid_fks;
    }

    let n = specs.len();
    let idx_map: HashMap<String, usize> = specs
        .iter()
        .enumerate()
        .map(|(i, s)| (s.target_name.to_lowercase(), i))
        .collect();
    let mut indegree = vec![0usize; n];
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (child_idx, spec) in specs.iter().enumerate() {
        let mut seen_parents = HashSet::new();
        for fk in &spec.foreign_keys {
            if let Some(&parent_idx) = idx_map.get(&fk.ref_table.to_lowercase())
                && parent_idx != child_idx
                && seen_parents.insert(parent_idx)
            {
                indegree[child_idx] += 1;
                dependents[parent_idx].push(child_idx);
            }
        }
    }

    let mut queue: VecDeque<usize> = (0..n).filter(|&i| indegree[i] == 0).collect();
    let mut order = Vec::with_capacity(n);
    let mut placed = vec![false; n];
    while let Some(u) = queue.pop_front() {
        placed[u] = true;
        order.push(u);
        for &v in &dependents[u] {
            indegree[v] -= 1;
            if indegree[v] == 0 {
                queue.push_back(v);
            }
        }
    }

    if order.len() < n {
        let unplaced_names: HashSet<String> = (0..n)
            .filter(|&i| !placed[i])
            .map(|i| specs[i].target_name.to_lowercase())
            .collect();
        for (i, is_placed) in placed.iter().enumerate() {
            if !is_placed {
                specs[i]
                    .foreign_keys
                    .retain(|fk| !unplaced_names.contains(&fk.ref_table.to_lowercase()));
                warnings.push(MigrationWarning {
                    object_type: "foreign_key".into(),
                    object_name: specs[i].target_name.clone(),
                    message: "cyclic FK dependency broken (FK omitted)".into(),
                });
                order.push(i);
            }
        }
    }

    let mut ordered_specs = Vec::with_capacity(n);
    let mut slots: Vec<Option<MigTableSpec>> = specs.into_iter().map(Some).collect();
    for idx in order {
        if let Some(s) = slots[idx].take() {
            ordered_specs.push(s);
        }
    }
    ordered_specs
}

pub(crate) fn build_mig_create_table_sql(spec: &MigTableSpec, include_checks: bool) -> String {
    let use_inline_pk = spec.primary_key_cols.len() == 1
        && (spec.has_autoincrement
            || spec
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&spec.primary_key_cols[0]))
                .is_some_and(|c| c.is_integer_pk));

    let mut parts: Vec<String> = Vec::with_capacity(spec.columns.len() + 4);
    for col in &spec.columns {
        let dt = col.data_type.unwrap_or(DataType::Text);
        let mut decl = format!("{} {}", quote_ident(&col.name), opendb_sql_type(dt));
        let is_this_inline_pk =
            use_inline_pk && spec.primary_key_cols[0].eq_ignore_ascii_case(&col.name);
        if is_this_inline_pk {
            decl.push_str(" PRIMARY KEY");
            if col.autoincrement {
                decl.push_str(" AUTOINCREMENT");
            }
        } else if col.not_null {
            decl.push_str(" NOT NULL");
        }
        if col.unique && !is_this_inline_pk {
            decl.push_str(" UNIQUE");
        }
        if let Some(def) = &col.default_expr {
            decl.push_str(&format!(" DEFAULT {def}"));
        }
        if include_checks {
            for chk in &col.checks {
                decl.push_str(&format!(" CHECK ({chk})"));
            }
        }
        parts.push(decl);
    }

    if !spec.primary_key_cols.is_empty() && !use_inline_pk {
        let pk_list = spec
            .primary_key_cols
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        parts.push(format!("PRIMARY KEY ({pk_list})"));
    }

    for ucols in &spec.unique_constraints {
        let matches_pk = ucols.len() == spec.primary_key_cols.len()
            && ucols
                .iter()
                .zip(&spec.primary_key_cols)
                .all(|(a, b)| a.eq_ignore_ascii_case(b));
        if !matches_pk {
            let list = ucols
                .iter()
                .map(|c| quote_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            parts.push(format!("UNIQUE ({list})"));
        }
    }

    if include_checks {
        for chk in &spec.checks {
            parts.push(format!("CHECK ({chk})"));
        }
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
        "CREATE TABLE {} ({})",
        quote_ident(&spec.target_name),
        parts.join(", ")
    )
}

pub(crate) fn create_table_with_fallback(
    db: &mut Database,
    spec: &MigTableSpec,
    warnings: &mut Vec<MigrationWarning>,
) -> Result<()> {
    let ddl = build_mig_create_table_sql(spec, true);
    if db.execute(&ddl, &[]).is_err() {
        let fallback = build_mig_create_table_sql(spec, false);
        db.execute(&fallback, &[])?;
        warnings.push(MigrationWarning {
            object_type: "check".into(),
            object_name: spec.target_name.clone(),
            message: "unsupported CHECK expression dropped during table creation".into(),
        });
    }
    Ok(())
}

pub(crate) fn build_mig_create_index_sql(idx: &MigIndexSpec) -> String {
    let uniq = if idx.unique { "UNIQUE " } else { "" };
    let cols = idx.columns.join(", ");
    let mut sql = format!(
        "CREATE {uniq}INDEX IF NOT EXISTS {} ON {} ({cols})",
        quote_ident(&idx.name),
        quote_ident(&idx.table_name)
    );
    if let Some(pred) = &idx.predicate {
        sql.push_str(&format!(" WHERE {pred}"));
    }
    sql
}

pub(crate) fn create_indexes_and_views(
    db: &mut Database,
    selected_names: &HashSet<String>,
    indexes: &[MigIndexSpec],
    views: &[MigViewSpec],
    options: &MigrationOptions,
    report: &mut MigrationReport,
    warnings: &mut Vec<MigrationWarning>,
) {
    if options.include_indexes {
        for idx in indexes {
            if !selected_names.contains(&idx.table_name.to_lowercase()) {
                continue;
            }
            let sql = build_mig_create_index_sql(idx);
            match db.execute(&sql, &[]) {
                Ok(_) => report.indexes.push(idx.name.clone()),
                Err(e) => warnings.push(MigrationWarning {
                    object_type: "index".into(),
                    object_name: idx.name.clone(),
                    message: format!("index skipped: {e}"),
                }),
            }
        }
    }
    if options.include_views {
        for view in views {
            match db.execute(&view.sql, &[]) {
                Ok(_) => report.views.push(view.name.clone()),
                Err(e) => warnings.push(MigrationWarning {
                    object_type: "view".into(),
                    object_name: view.name.clone(),
                    message: format!("view skipped: {e}"),
                }),
            }
        }
    }
}

fn estimate_row_bytes(row: &[Value]) -> usize {
    row.iter().fold(64, |acc, v| {
        acc.saturating_add(match v {
            Value::Text(s) => s.len(),
            Value::Blob(b) => b.len(),
            _ => 16,
        })
    })
}

pub(crate) struct BatchInserter {
    stmt_single: PreparedStatement,
    stmt_chunk: Option<PreparedStatement>,
    col_count: usize,
    chunk_rows: usize,
    batch_limit: usize,
    caller_in_tx: bool,
    auto_pk_col: Option<usize>,
    max_auto_pk: i64,
    total_rows: u64,
    digest: Option<RowDigest>,
    batch: Vec<Vec<Value>>,
    batch_bytes: usize,
}

impl BatchInserter {
    pub(crate) fn new(
        db: &mut Database,
        spec: &MigTableSpec,
        options: &MigrationOptions,
    ) -> Result<Self> {
        let col_count = spec.columns.len().max(1);
        let single_placeholders = vec!["?"; col_count].join(", ");
        let single_sql = format!(
            "INSERT INTO {} VALUES ({single_placeholders})",
            quote_ident(&spec.target_name)
        );
        let stmt_single = db.prepare(&single_sql)?;

        let chunk_rows = (256 / col_count).clamp(1, 32);
        let stmt_chunk = if chunk_rows > 1 {
            let row_tuple = format!("({single_placeholders})");
            let multi = vec![row_tuple; chunk_rows].join(", ");
            let chunk_sql = format!(
                "INSERT INTO {} VALUES {multi}",
                quote_ident(&spec.target_name)
            );
            Some(db.prepare(&chunk_sql)?)
        } else {
            None
        };

        let batch_limit = options.resolved_batch_size();
        Ok(Self {
            stmt_single,
            stmt_chunk,
            col_count,
            chunk_rows,
            batch_limit,
            caller_in_tx: db.in_transaction(),
            auto_pk_col: spec.auto_pk_col(),
            max_auto_pk: 0,
            total_rows: 0,
            digest: options.verify.then(RowDigest::new),
            batch: Vec::with_capacity(batch_limit.min(chunk_rows * 16)),
            batch_bytes: 0,
        })
    }

    pub(crate) fn push(&mut self, db: &mut Database, row: Vec<Value>) -> Result<()> {
        if let Some(pk_idx) = self.auto_pk_col
            && let Some(Value::Integer(pk_v)) = row.get(pk_idx)
            && *pk_v > self.max_auto_pk
        {
            self.max_auto_pk = *pk_v;
        }
        if let Some(d) = &mut self.digest {
            d.update(&row);
        }
        self.batch_bytes = self.batch_bytes.saturating_add(estimate_row_bytes(&row));
        self.batch.push(row);
        self.total_rows = self.total_rows.saturating_add(1);
        if self.batch.len() >= self.batch_limit || self.batch_bytes >= MAX_BATCH_BYTES {
            self.flush(db)?;
        }
        Ok(())
    }

    fn flush(&mut self, db: &mut Database) -> Result<()> {
        if self.batch.is_empty() {
            return Ok(());
        }
        let owns_tx = if !self.caller_in_tx {
            db.begin()?;
            true
        } else {
            false
        };
        let write_res = (|| -> Result<()> {
            let mut idx = 0usize;
            if let Some(ref sc) = self.stmt_chunk {
                while idx + self.chunk_rows <= self.batch.len() {
                    let mut flat = Vec::with_capacity(self.chunk_rows * self.col_count);
                    for r in &self.batch[idx..idx + self.chunk_rows] {
                        flat.extend(r.iter().cloned());
                    }
                    db.execute_prepared(sc, &flat)?;
                    idx += self.chunk_rows;
                }
            }
            for r in &self.batch[idx..] {
                db.execute_prepared(&self.stmt_single, r)?;
            }
            Ok(())
        })();
        match write_res {
            Ok(()) => {
                if owns_tx {
                    db.commit()?;
                }
                self.batch.clear();
                self.batch_bytes = 0;
                Ok(())
            }
            Err(e) => {
                if owns_tx {
                    let _ = db.rollback();
                }
                Err(e)
            }
        }
    }

    pub(crate) fn finish(mut self, db: &mut Database) -> Result<(u64, i64, Option<String>)> {
        self.flush(db)?;
        let digest_hex = self.digest.map(|d| d.finish_hex());
        Ok((self.total_rows, self.max_auto_pk, digest_hex))
    }
}

// ---------------------------------------------------------------------------
// Connection URL Parsing, Hex/Escape Decoding, Text Coercion, & Auto-Sniffing
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ConnUrl {
    pub scheme: String,
    pub user: Option<String>,
    pub password: Option<String>,
    pub host: String,
    pub port: u16,
    pub database: Option<String>,
    pub sslmode: Option<String>,
}

fn percent_decode(s: &str) -> Result<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(Error::Invalid("truncated percent escape in URL".into()));
            }
            let hi = hex_nibble(bytes[i + 1])?;
            let lo = hex_nibble(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| Error::Invalid("URL component is not valid UTF-8".into()))
}

#[inline]
pub(crate) fn hex_nibble(b: u8) -> Result<u8> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(Error::Invalid("invalid hex digit".into())),
    }
}

pub(crate) fn decode_hex_bytes(hex: &str) -> Result<Vec<u8>> {
    let trimmed = hex.trim();
    if !trimmed.len().is_multiple_of(2) {
        return Err(Error::Invalid("odd-length hex literal".into()));
    }
    let bytes = trimmed.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

pub(crate) fn parse_connection_url(url: &str, default_port: u16) -> Result<ConnUrl> {
    let Some((scheme_raw, after_scheme)) = url.split_once("://") else {
        return Err(Error::Invalid(format!("invalid connection URL '{url}'")));
    };
    let scheme = scheme_raw.trim().to_ascii_lowercase();
    let no_frag = after_scheme.split('#').next().unwrap_or(after_scheme);
    let (auth_and_path, query) = match no_frag.split_once('?') {
        Some((a, q)) => (a, Some(q)),
        None => (no_frag, None),
    };
    let (authority, database) = match auth_and_path.split_once('/') {
        Some((auth, path_raw)) => {
            let db_trimmed = path_raw
                .trim_start_matches('/')
                .split('/')
                .next()
                .unwrap_or("");
            let db = if db_trimmed.is_empty() {
                None
            } else {
                Some(percent_decode(db_trimmed)?)
            };
            (auth, db)
        }
        None => (auth_and_path, None),
    };

    let (user, password, hostport) = if let Some((userinfo, hp)) = authority.rsplit_once('@') {
        let (u, p) = match userinfo.split_once(':') {
            Some((u_raw, p_raw)) => (Some(percent_decode(u_raw)?), Some(percent_decode(p_raw)?)),
            None => (Some(percent_decode(userinfo)?), None),
        };
        (u, p, hp)
    } else {
        (None, None, authority)
    };

    let (host, port) = if let Some(rest) = hostport.strip_prefix('[') {
        let Some((ipv6, tail)) = rest.split_once(']') else {
            return Err(Error::Invalid("unclosed IPv6 host in URL".into()));
        };
        let port = if let Some(p_str) = tail.strip_prefix(':') {
            if p_str.is_empty() {
                default_port
            } else {
                p_str
                    .parse::<u16>()
                    .map_err(|_| Error::Invalid("invalid URL port".into()))?
            }
        } else if tail.is_empty() {
            default_port
        } else {
            return Err(Error::Invalid(
                "unexpected characters after IPv6 host".into(),
            ));
        };
        (ipv6.to_string(), port)
    } else if let Some((h, p_str)) = hostport.split_once(':') {
        let port = if p_str.is_empty() {
            default_port
        } else {
            p_str
                .parse::<u16>()
                .map_err(|_| Error::Invalid("invalid URL port".into()))?
        };
        (h.to_string(), port)
    } else {
        (hostport.to_string(), default_port)
    };

    if host.is_empty() {
        return Err(Error::Invalid(format!("missing host in URL '{url}'")));
    }

    let mut sslmode = None;
    if let Some(q) = query {
        for pair in q.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (k_raw, v_raw) = pair.split_once('=').unwrap_or((pair, ""));
            let k = percent_decode(k_raw)?.to_ascii_lowercase();
            let v = percent_decode(v_raw)?.to_ascii_lowercase();
            if k == "sslmode" || k == "ssl-mode" {
                if matches!(v.as_str(), "require" | "verify-ca" | "verify-full") {
                    return Err(Error::Unsupported(format!(
                        "TLS mode '{v}' is not supported by OpenDB's zero-dependency wire extractor; use plaintext or a local TLS/SSH tunnel"
                    )));
                }
                sslmode = Some(v);
            }
        }
    }

    Ok(ConnUrl {
        scheme,
        user,
        password,
        host,
        port,
        database,
        sslmode,
    })
}

pub(crate) fn strip_where_prefix(clause: &str) -> &str {
    let t = clause.trim();
    if t.len() >= 6 && t[..5].eq_ignore_ascii_case("WHERE") && t.as_bytes()[5].is_ascii_whitespace()
    {
        t[6..].trim()
    } else {
        t
    }
}

pub(crate) fn unescape_mysql_string(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('0') => out.push('\0'),
                Some('b') => out.push('\u{0008}'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('Z') => out.push('\u{001A}'),
                Some('\'') => out.push('\''),
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some(other) => out.push(other),
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

pub(crate) fn parse_text_cell(text: &str, target: DataType) -> Result<Value> {
    match target {
        DataType::Text => Ok(Value::Text(text.to_string())),
        DataType::Integer => {
            let trimmed = text.trim();
            if let Ok(i) = trimmed.parse::<i64>() {
                Ok(Value::Integer(i))
            } else if trimmed.eq_ignore_ascii_case("true") || trimmed == "t" {
                Ok(Value::Integer(1))
            } else if trimmed.eq_ignore_ascii_case("false") || trimmed == "f" {
                Ok(Value::Integer(0))
            } else if let Ok(f) = trimmed.parse::<f64>()
                && f.is_finite()
            {
                Ok(Value::Integer(f as i64))
            } else {
                Err(Error::Invalid(format!(
                    "cannot parse integer cell '{text}'"
                )))
            }
        }
        DataType::Float => {
            let trimmed = text.trim();
            let f = trimmed
                .parse::<f64>()
                .map_err(|_| Error::Invalid(format!("cannot parse float cell '{text}'")))?;
            Ok(coerce_value(Value::Float(f), DataType::Float))
        }
        DataType::Boolean => match text.trim().to_ascii_lowercase().as_str() {
            "1" | "t" | "true" | "y" | "yes" | "on" | "\x01" => Ok(Value::Boolean(true)),
            "0" | "f" | "false" | "n" | "no" | "off" | "\x00" => Ok(Value::Boolean(false)),
            other => {
                if let Ok(i) = other.parse::<i64>() {
                    Ok(Value::Boolean(i != 0))
                } else {
                    Err(Error::Invalid(format!(
                        "cannot parse boolean cell '{text}'"
                    )))
                }
            }
        },
        DataType::Blob => Ok(Value::Blob(text.as_bytes().to_vec())),
    }
}

pub(crate) fn looks_like_url(s: &str) -> bool {
    let lower = s.to_ascii_lowercase();
    lower.starts_with("mysql://")
        || lower.starts_with("mariadb://")
        || lower.starts_with("postgres://")
        || lower.starts_with("postgresql://")
}

pub(crate) fn sniff_file_source(path: &Path) -> Result<MigrationSource> {
    let mut f = File::open(path)?;
    let mut buf = [0u8; 8192];
    let n = f.read(&mut buf)?;
    let head = &buf[..n];
    if head.starts_with(b"SQLite format 3\0") {
        return Ok(MigrationSource::Sqlite);
    }
    if head.starts_with(b"PAR1") {
        return Ok(MigrationSource::Parquet);
    }

    let text_lower = String::from_utf8_lossy(head).to_ascii_lowercase();
    let mut mysql_score = 0i32;
    let mut pg_score = 0i32;

    for marker in [
        "-- mysql dump",
        "-- mariadb dump",
        "/*!40101",
        "engine=",
        "auto_increment",
        "create table `",
        "lock tables ",
    ] {
        if text_lower.contains(marker) {
            mysql_score += 2;
        }
    }
    if text_lower.contains('`') && !text_lower.contains("pg_catalog.") {
        mysql_score += 1;
    }

    for marker in [
        "-- postgresql database dump",
        "-- pg_dump",
        "pg_catalog.",
        "set statement_timeout",
        "from stdin;",
        "alter table only ",
        "pg_catalog.setval",
    ] {
        if text_lower.contains(marker) {
            pg_score += 2;
        }
    }

    if mysql_score > pg_score && mysql_score > 0 {
        return Ok(MigrationSource::Mysql);
    }
    if pg_score > mysql_score && pg_score > 0 {
        return Ok(MigrationSource::Postgres);
    }

    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("sqlite" | "sqlite3" | "db") => Ok(MigrationSource::Sqlite),
        Some("parquet" | "pq") => Ok(MigrationSource::Parquet),
        _ => Err(Error::Invalid(format!(
            "cannot auto-detect migration source for '{}'; specify --from sqlite|mysql|postgres|duckdb|parquet",
            path.display()
        ))),
    }
}

impl Database {
    /// Inspects a migration source (file, directory, glob, or live URL) without modifying any target DB.
    pub fn assess_source(
        source: &str,
        kind: MigrationSource,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        let resolved = resolve_migration_source(source, kind)?;
        match resolved {
            ResolvedSource::Sqlite(p) => Self::assess_sqlite(p, options),
            ResolvedSource::MysqlDump(p) => Self::assess_mysql_dump(p, options),
            ResolvedSource::MysqlUrl(u) => Self::assess_mysql_url(u, options),
            ResolvedSource::PostgresDump(p) => Self::assess_pg_dump(p, options),
            ResolvedSource::PostgresUrl(u) => Self::assess_postgres_url(u, options),
            ResolvedSource::DuckdbDir(p) => Self::assess_duckdb_dir(p, options),
            ResolvedSource::Parquet(s) => Self::assess_parquet_source(s, options),
        }
    }

    /// Migrates tables, constraints, sequences, indexes, views, and rows from SQLite,
    /// MySQL (`mysqldump` or `mysql://`), PostgreSQL (`pg_dump` or `postgres://`),
    /// DuckDB (`EXPORT DATABASE` directory), or Parquet files/directories/globs.
    pub fn migrate_source(
        &mut self,
        source: &str,
        kind: MigrationSource,
        options: &MigrationOptions,
    ) -> Result<MigrationReport> {
        if options.dry_run {
            return Self::assess_source(source, kind, options);
        }
        let resolved = resolve_migration_source(source, kind)?;
        match resolved {
            ResolvedSource::DuckdbDir(p) => self.migrate_duckdb_dir_with_options(p, options),
            ResolvedSource::Parquet(s) => self.migrate_parquet_source(s, options),
            other => {
                let mut report = match other {
                    ResolvedSource::Sqlite(p) => self.migrate_sqlite_with_options(p, options)?,
                    ResolvedSource::MysqlDump(p) => {
                        self.migrate_mysql_dump_with_options(p, options)?
                    }
                    ResolvedSource::MysqlUrl(u) => {
                        self.migrate_mysql_url_with_options(u, options)?
                    }
                    ResolvedSource::PostgresDump(p) => {
                        self.migrate_pg_dump_with_options(p, options)?
                    }
                    ResolvedSource::PostgresUrl(u) => {
                        self.migrate_postgres_url_with_options(u, options)?
                    }
                    ResolvedSource::DuckdbDir(_) | ResolvedSource::Parquet(_) => unreachable!(),
                };
                if options.compact_analytics && !report.dry_run {
                    let tbls: Vec<String> = report.tables.iter().map(|(t, _)| t.clone()).collect();
                    compact_migrated_tables(self, &tbls, &mut report.warnings);
                }
                Ok(report)
            }
        }
    }
}

pub(crate) fn compact_migrated_tables(
    db: &mut Database,
    tables: &[String],
    warnings: &mut Vec<MigrationWarning>,
) {
    for table in tables {
        let sql = format!(
            "CALL opendb_compact_analytics('{}')",
            table.replace('\'', "''")
        );
        if let Err(e) = db.execute(&sql, &[]) {
            warnings.push(MigrationWarning {
                object_type: "analytics".into(),
                object_name: table.clone(),
                message: format!("analytics compaction skipped: {e}"),
            });
        }
    }
}

enum ResolvedSource<'a> {
    Sqlite(&'a Path),
    MysqlDump(&'a Path),
    MysqlUrl(&'a str),
    PostgresDump(&'a Path),
    PostgresUrl(&'a str),
    DuckdbDir(&'a Path),
    Parquet(&'a str),
}

fn dir_contains_parquet(dir: &Path) -> Result<bool> {
    for entry in std::fs::read_dir(dir)? {
        let p = entry?.path();
        if p.is_file()
            && p.extension()
                .and_then(|s| s.to_str())
                .is_some_and(|e| matches!(e.to_ascii_lowercase().as_str(), "parquet" | "pq"))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn resolve_migration_source(source: &str, kind: MigrationSource) -> Result<ResolvedSource<'_>> {
    match kind {
        MigrationSource::Auto => {
            let lower = source.to_ascii_lowercase();
            if lower.starts_with("mysql://") || lower.starts_with("mariadb://") {
                Ok(ResolvedSource::MysqlUrl(source))
            } else if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
                Ok(ResolvedSource::PostgresUrl(source))
            } else if source.contains('*') || source.contains('?') || source.contains('[') {
                if lower.ends_with(".parquet")
                    || lower.ends_with(".pq")
                    || super::expand_glob(source)?.iter().all(|p| {
                        p.extension().and_then(|s| s.to_str()).is_some_and(|e| {
                            matches!(e.to_ascii_lowercase().as_str(), "parquet" | "pq")
                        })
                    })
                {
                    Ok(ResolvedSource::Parquet(source))
                } else {
                    Err(Error::Invalid(format!(
                        "glob migration source '{source}' only supports .parquet files"
                    )))
                }
            } else {
                let p = Path::new(source);
                if p.is_dir() {
                    if p.join("schema.sql").is_file() || p.join("load.sql").is_file() {
                        Ok(ResolvedSource::DuckdbDir(p))
                    } else if dir_contains_parquet(p)? {
                        Ok(ResolvedSource::Parquet(source))
                    } else {
                        Err(Error::Invalid(format!(
                            "directory '{}' is neither a DuckDB EXPORT DATABASE folder nor a Parquet directory",
                            p.display()
                        )))
                    }
                } else {
                    match sniff_file_source(p)? {
                        MigrationSource::Sqlite => Ok(ResolvedSource::Sqlite(p)),
                        MigrationSource::Mysql => Ok(ResolvedSource::MysqlDump(p)),
                        MigrationSource::Postgres => Ok(ResolvedSource::PostgresDump(p)),
                        MigrationSource::Parquet => Ok(ResolvedSource::Parquet(source)),
                        MigrationSource::Auto | MigrationSource::Duckdb => unreachable!(),
                    }
                }
            }
        }
        MigrationSource::Sqlite => Ok(ResolvedSource::Sqlite(Path::new(source))),
        MigrationSource::Mysql => {
            if looks_like_url(source) {
                Ok(ResolvedSource::MysqlUrl(source))
            } else {
                Ok(ResolvedSource::MysqlDump(Path::new(source)))
            }
        }
        MigrationSource::Postgres => {
            if looks_like_url(source) {
                Ok(ResolvedSource::PostgresUrl(source))
            } else {
                Ok(ResolvedSource::PostgresDump(Path::new(source)))
            }
        }
        MigrationSource::Duckdb => Ok(ResolvedSource::DuckdbDir(Path::new(source))),
        MigrationSource::Parquet => Ok(ResolvedSource::Parquet(source)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_urls_with_percent_escapes_ipv6_and_sslmode() {
        let u = parse_connection_url(
            "postgres://alice:p%40ss%3A1@[::1]:5433/prod_db?sslmode=disable",
            5432,
        )
        .unwrap();
        assert_eq!(u.user.as_deref(), Some("alice"));
        assert_eq!(u.password.as_deref(), Some("p@ss:1"));
        assert_eq!(u.host, "::1");
        assert_eq!(u.port, 5433);
        assert_eq!(u.database.as_deref(), Some("prod_db"));
        assert_eq!(u.sslmode.as_deref(), Some("disable"));

        let err =
            parse_connection_url("mysql://root@db.local/app?sslmode=require", 3306).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
    }

    #[test]
    fn unescapes_mysql_strings() {
        assert_eq!(
            unescape_mysql_string(r#"hello\' \"world\" \\ \n\r\t\0\b"#),
            "hello' \"world\" \\ \n\r\t\0\u{0008}"
        );
    }
}
