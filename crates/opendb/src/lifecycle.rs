//! Operational lifecycle & SQL/API conveniences:
//! - `VACUUM` & `VACUUM INTO '<file>'`
//! - `Database::rekey` & `Database::rekey_passphrase`
//! - `ATTACH DATABASE` / `DETACH DATABASE` (`.odb` & `.sqlite`)
//! - DuckDB-compatible `SUMMARIZE <table>|<query>`

use crate::io_formats::TableData;
use crate::io_formats::export::introspect_opendb_catalog;
use crate::io_formats::migrate::{BatchInserter, MigrationOptions, quote_ident};
use crate::relational::expr::compare as cmp_values;
use crate::{
    CancellationToken, DataType, Database, EncryptionKey, Error, OpenOptions, OutputColumn,
    QueryOptions, Result, StatementResult, StreamOptions, Value, decode_table_row,
};
use opendb_sql::{SqlDialect, ast, parse_dialect_statement};
use opendb_storage::Storage;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

pub(crate) enum AttachedDatabase {
    OpenDb { path: PathBuf, db: Box<Database> },
    Sqlite { path: PathBuf },
}

fn parent_or_dot(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

pub(crate) fn canonical_db_path(path: &Path) -> PathBuf {
    let parent = parent_or_dot(path);
    let canon_parent = fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf());
    match path.file_name() {
        Some(name) => canon_parent.join(name),
        None => path.to_path_buf(),
    }
}

fn temp_sibling_path(target: &Path, tag: &str) -> PathBuf {
    let parent = parent_or_dot(target);
    let file_name = target
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("db.odb");
    let pid = std::process::id();
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    parent.join(format!(".{file_name}.{tag}_{pid}_{nonce}"))
}

fn wal_path_for(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push("-wal");
    PathBuf::from(os)
}

fn sync_parent_dir(target: &Path) {
    #[cfg(unix)]
    {
        if let Ok(dir) = fs::File::open(parent_or_dot(target)) {
            let _ = dir.sync_all();
        }
    }
    #[cfg(not(unix))]
    let _ = target;
}

fn ensure_absent_file(path: &Path, what: &str) -> Result<()> {
    let wal = wal_path_for(path);
    for candidate in [path, wal.as_path()] {
        match fs::symlink_metadata(candidate) {
            Ok(_) => {
                return Err(Error::Invalid(format!(
                    "{what} target or its WAL already exists: '{}'",
                    candidate.display()
                )));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

fn is_sqlite_header(path: &Path) -> Result<bool> {
    use std::io::Read;
    let mut f = fs::File::open(path)?;
    let mut head = [0u8; 16];
    match f.read_exact(&mut head) {
        Ok(()) => Ok(&head == b"SQLite format 3\0"),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(false),
        Err(e) => Err(e.into()),
    }
}

fn collect_fts_defs(db: &mut Database) -> Result<Vec<(String, String, Vec<String>)>> {
    if !db.has_fts_meta() {
        return Ok(Vec::new());
    }
    let meta_table = db.active_catalog().table("__opendb_fts_meta")?.clone();
    let mut cursor = meta_table.heap().cursor();
    let mut out = Vec::new();
    loop {
        let batch = db.read(|view| cursor.next_batch(view, 64))?;
        if batch.is_empty() {
            break;
        }
        for (_, encoded) in batch {
            let vals = decode_table_row(&meta_table, &encoded)?;
            if let [
                Value::Text(table_name),
                Value::Text(id_col),
                Value::Text(cols_json),
                ..,
            ] = vals.as_slice()
            {
                let text_cols: Vec<String> = serde_json::from_str(cols_json)
                    .map_err(|_| Error::Corrupt("invalid FTS columns metadata".into()))?;
                out.push((table_name.clone(), id_col.clone(), text_cols));
            }
        }
    }
    Ok(out)
}

fn index_is_unique(def: &str) -> bool {
    let trimmed = def.trim().trim_end_matches(';');
    match parse_dialect_statement(SqlDialect::Sqlite, trimmed) {
        Ok(ast::Statement::CreateIndex(ci)) => ci.unique,
        _ => true,
    }
}

fn rebuild_compacted_into(src: &mut Database, dst: &mut Database) -> Result<()> {
    let cat = introspect_opendb_catalog(src)?;
    let analytics_tables: HashSet<String> = src
        .tables()
        .filter(|t| !t.schema.name.starts_with("__opendb_") && t.analytics.is_some())
        .map(|t| t.schema.name.to_lowercase())
        .collect();
    let fts_defs = collect_fts_defs(src)?;

    let mut pre_analytics_non_unique: HashMap<String, Vec<String>> = HashMap::new();
    let mut deferred_indexes: Vec<String> = Vec::new();
    for (_, tname, def) in &cat.indexes {
        let stmt = def.trim().trim_end_matches(';').to_string();
        if analytics_tables.contains(tname) && !index_is_unique(&stmt) {
            pre_analytics_non_unique
                .entry(tname.clone())
                .or_default()
                .push(stmt);
        } else {
            deferred_indexes.push(stmt);
        }
    }

    for spec in &cat.tables {
        let target_lower = spec.target_name.to_lowercase();
        let is_analytics = analytics_tables.contains(&target_lower);
        if let Some(raw_ddl) = cat.raw_table_sqls.get(&spec.target_name) {
            dst.execute(raw_ddl, &[])?;

            let mut use_analytics = false;
            if is_analytics {
                if dst
                    .active_catalog()
                    .table(&spec.target_name)?
                    .primary_key
                    .is_some()
                {
                    dst.compact_analytics(&spec.target_name)?;
                    use_analytics = true;
                }
                if let Some(ix_ddls) = pre_analytics_non_unique.remove(&target_lower) {
                    for ix_ddl in ix_ddls {
                        dst.execute(&ix_ddl, &[])?;
                    }
                }
            }

            let col_list = spec
                .columns
                .iter()
                .map(|c| quote_ident(&c.name))
                .collect::<Vec<_>>()
                .join(", ");
            let select_sql = format!("SELECT {col_list} FROM {}", quote_ident(&spec.target_name));
            let loaded_direct = if use_analytics {
                dst.bulk_load_analytics_direct(src, &select_sql, &spec.target_name)?
            } else {
                false
            };
            if !loaded_direct {
                let mut stream = src.stream_sql(&select_sql, &[], StreamOptions::default())?;
                let mut inserter = BatchInserter::new(dst, spec, &MigrationOptions::default())?;
                while let Some(batch) = stream.next_batch()? {
                    for row in batch {
                        inserter.push(dst, row)?;
                    }
                }
                drop(stream);
                let _ = inserter.finish(dst)?;
            }

            if spec.has_autoincrement
                && let Some(wm) = spec.sequence_watermark
                && wm > 0
            {
                dst.set_sql_sequence(&spec.target_name, wm)?;
            }

            if use_analytics && !loaded_direct {
                dst.compact_analytics(&spec.target_name)?;
            }
        } else {
            let src_tbl = src.active_catalog().table(&spec.target_name)?.clone();
            dst.create_table(src_tbl.schema.clone())?;
            let use_analytics = is_analytics
                && dst
                    .active_catalog()
                    .table(&spec.target_name)?
                    .primary_key
                    .is_some();
            if use_analytics {
                dst.compact_analytics(&spec.target_name)?;
            }
            let mut cursor = src_tbl.heap().cursor();
            loop {
                let batch = src.read(|view| cursor.next_batch(view, 256))?;
                if batch.is_empty() {
                    break;
                }
                for (_, encoded) in batch {
                    let row = decode_table_row(&src_tbl, &encoded)?;
                    dst.raw_insert(&src_tbl.schema.name, &row)?;
                }
            }
            if use_analytics {
                dst.compact_analytics(&spec.target_name)?;
            }
        }
    }

    for ix_ddl in deferred_indexes {
        dst.execute(&ix_ddl, &[])?;
    }

    // Retry views across passes to honor inter-view dependencies cleanly.
    let mut pending_views: Vec<String> = cat
        .views
        .iter()
        .map(|(_, sql)| sql.trim().trim_end_matches(';').to_string())
        .collect();
    while !pending_views.is_empty() {
        let before = pending_views.len();
        let mut next = Vec::new();
        let mut last_err = None;
        for vsql in pending_views {
            match dst.execute(&vsql, &[]) {
                Ok(_) => {}
                Err(e) => {
                    last_err = Some(e);
                    next.push(vsql);
                }
            }
        }
        if next.len() == before {
            return Err(last_err.expect("view error"));
        }
        pending_views = next;
    }

    for (tname, id_col, text_cols) in &fts_defs {
        let mut arg_list = vec![
            format!("'{}'", tname.replace('\'', "''")),
            format!("'{}'", id_col.replace('\'', "''")),
        ];
        for c in text_cols {
            arg_list.push(format!("'{}'", c.replace('\'', "''")));
        }
        let call_sql = format!("CALL create_fts_index({})", arg_list.join(", "));
        dst.execute(&call_sql, &[])?;
    }

    Ok(())
}

fn swap_db_file_atomically(
    db: &mut Database,
    tmp_path: &Path,
    new_opts: OpenOptions,
) -> Result<()> {
    let Some(db_path) = db.db_path.clone() else {
        return Err(Error::Invalid(
            "atomic file swap requires a file-backed database".into(),
        ));
    };
    let old_wal = db.storage.wal_path().to_path_buf();
    let old_opts = db.open_options.clone();

    db.storage.checkpoint()?;
    db.reset_runtime_caches();

    // Drop the old Storage (releasing flock and read-only mmap) before renaming over db_path.
    db.storage = Storage::in_memory(1)?;

    if let Err(err) = fs::rename(tmp_path, &db_path) {
        let _ = fs::remove_file(tmp_path);
        if let Ok(restored) = Database::open_with_options(&db_path, old_opts) {
            db.storage = restored.storage;
            db.catalog = restored.catalog;
        }
        return Err(err.into());
    }

    let _ = fs::remove_file(&old_wal);
    sync_parent_dir(&db_path);

    let reopened = Database::open_with_options(&db_path, new_opts.clone())?;
    let Database {
        storage, catalog, ..
    } = reopened;
    db.storage = storage;
    db.catalog = catalog;
    db.open_options = new_opts;
    db.apply_sync_policy();
    db.reset_runtime_caches();
    Ok(())
}

impl Database {
    /// Returns the canonical filesystem path for a file-backed DB, or `None` for `:memory:`.
    pub fn path(&self) -> Option<&Path> {
        self.db_path.as_deref()
    }

    /// Rebuilds the committed database into a new compacted file at `target` without
    /// modifying or closing the source database.
    pub fn vacuum_into(&mut self, target: impl AsRef<Path>) -> Result<()> {
        if self.in_transaction() {
            return Err(Error::Invalid(
                "cannot VACUUM inside an active transaction; commit or roll back first".into(),
            ));
        }
        if self.storage.is_read_snapshot() {
            return Err(Error::Invalid("cannot VACUUM a read snapshot".into()));
        }
        let target = target.as_ref();
        ensure_absent_file(target, "VACUUM INTO")?;
        if !parent_or_dot(target).exists() {
            return Err(Error::Invalid(format!(
                "VACUUM INTO target directory does not exist: '{}'",
                parent_or_dot(target).display()
            )));
        }

        self.storage.checkpoint()?;
        let tmp_path = temp_sibling_path(target, "opendb_vacuum_into");
        let mut tmp_wal = wal_path_for(&tmp_path);
        let res = (|| -> Result<()> {
            let mut dst = Database::create_with_options(&tmp_path, self.open_options.clone())?;
            tmp_wal = dst.storage.wal_path().to_path_buf();
            rebuild_compacted_into(self, &mut dst)?;
            dst.storage.checkpoint()?;
            dst.check()?;
            dst.close()?;
            let _ = fs::remove_file(&tmp_wal);
            ensure_absent_file(target, "VACUUM INTO")?;
            fs::rename(&tmp_path, target)?;
            sync_parent_dir(target);
            Ok(())
        })();
        if res.is_err() {
            let _ = fs::remove_file(&tmp_path);
            let _ = fs::remove_file(&tmp_wal);
        }
        res
    }

    /// Rebuilds and compacts the active database in place, reclaiming freed pages and stale segments.
    pub fn vacuum(&mut self) -> Result<()> {
        if self.in_transaction() {
            return Err(Error::Invalid(
                "cannot VACUUM inside an active transaction; commit or roll back first".into(),
            ));
        }
        if self.storage.is_read_snapshot() {
            return Err(Error::Invalid("cannot VACUUM a read snapshot".into()));
        }
        if self.storage.has_active_readers() {
            return Err(Error::Invalid(
                "cannot VACUUM while read snapshots or streams are active".into(),
            ));
        }

        if self.storage.is_in_memory() {
            let mut dst = Database::open_in_memory_with_options(self.open_options.clone())?;
            rebuild_compacted_into(self, &mut dst)?;
            let Database {
                storage, catalog, ..
            } = dst;
            self.storage = storage;
            self.catalog = catalog;
            self.reset_runtime_caches();
            return Ok(());
        }

        let Some(db_path) = self.db_path.clone() else {
            return Err(Error::Invalid(
                "VACUUM requires an open database path".into(),
            ));
        };
        self.storage.checkpoint()?;
        let tmp_path = temp_sibling_path(&db_path, "opendb_vacuum");
        let mut tmp_wal = wal_path_for(&tmp_path);
        let res = (|| -> Result<()> {
            let mut dst = Database::create_with_options(&tmp_path, self.open_options.clone())?;
            tmp_wal = dst.storage.wal_path().to_path_buf();
            rebuild_compacted_into(self, &mut dst)?;
            dst.storage.checkpoint()?;
            dst.check()?;
            dst.close()?;
            let _ = fs::remove_file(&tmp_wal);
            swap_db_file_atomically(self, &tmp_path, self.open_options.clone())
        })();
        if res.is_err() {
            let _ = fs::remove_file(&tmp_path);
            let _ = fs::remove_file(&tmp_wal);
        }
        res
    }

    /// Re-encrypts (plaintext -> encrypted), rotates keys (old -> new), or decrypts
    /// (encrypted -> plaintext when `new_key` is `None`) the entire database atomically.
    pub fn rekey(&mut self, new_key: Option<EncryptionKey>) -> Result<()> {
        if self.in_transaction() {
            return Err(Error::Invalid(
                "cannot rekey inside an active transaction; commit or roll back first".into(),
            ));
        }
        if self.storage.is_read_snapshot() {
            return Err(Error::Invalid("cannot rekey a read snapshot".into()));
        }
        if self.storage.has_active_readers() {
            return Err(Error::Invalid(
                "cannot rekey while read snapshots or streams are active".into(),
            ));
        }

        let mut new_opts = self.open_options.clone();
        new_opts.encryption = new_key.clone();

        if self.storage.is_in_memory() {
            self.storage.rekey_in_memory(new_key.as_ref())?;
            self.open_options = new_opts;
            return Ok(());
        }

        let Some(db_path) = self.db_path.clone() else {
            return Err(Error::Invalid(
                "rekey requires an open database path".into(),
            ));
        };
        self.check()?;
        self.storage.checkpoint()?;

        let tmp_path = temp_sibling_path(&db_path, "opendb_rekey");
        let tmp_wal = wal_path_for(&tmp_path);
        let res = (|| -> Result<()> {
            self.storage
                .rekey_to_file(&tmp_path, new_key.as_ref(), &CancellationToken::new())?;
            let _ = fs::remove_file(&tmp_wal);
            swap_db_file_atomically(self, &tmp_path, new_opts)
        })();
        if res.is_err() {
            let _ = fs::remove_file(&tmp_path);
            let _ = fs::remove_file(&tmp_wal);
        }
        res
    }

    /// Convenience wrapper around [`Database::rekey`] using a UTF-8 passphrase (`None` decrypts).
    pub fn rekey_passphrase(&mut self, new_passphrase: Option<&str>) -> Result<()> {
        let key = new_passphrase.map(|p| EncryptionKey::Passphrase(p.to_string()));
        self.rekey(key)
    }

    /// Attaches an external `.odb` or `.sqlite` database under `alias` for cross-DB queries.
    pub fn attach(&mut self, path: impl AsRef<Path>, alias: &str) -> Result<()> {
        self.attach_with_options(path, alias, OpenOptions::default())
    }

    /// Attaches an external database under `alias` with explicit [`OpenOptions`] (e.g. passphrase).
    pub fn attach_with_options(
        &mut self,
        path: impl AsRef<Path>,
        alias: &str,
        options: OpenOptions,
    ) -> Result<()> {
        if self.in_transaction() {
            return Err(Error::Invalid(
                "cannot ATTACH inside an active transaction; commit or roll back first".into(),
            ));
        }
        let norm = alias.trim().to_ascii_lowercase();
        if norm.is_empty()
            || norm.contains('.')
            || norm.chars().any(|c| c.is_whitespace())
            || matches!(norm.as_str(), "main" | "temp")
            || norm.starts_with("__opendb_")
        {
            return Err(Error::Invalid(format!("invalid ATTACH alias '{alias}'")));
        }
        if self.attached.contains_key(&norm) {
            return Err(Error::Invalid(format!(
                "database alias '{norm}' is already attached"
            )));
        }

        let raw_path = path.as_ref();
        if raw_path == Path::new(":memory:") {
            let db = Database::open_in_memory_with_options(options)?;
            self.attached.insert(
                norm,
                AttachedDatabase::OpenDb {
                    path: PathBuf::from(":memory:"),
                    db: Box::new(db),
                },
            );
            return Ok(());
        }

        let abs_path = canonical_db_path(raw_path);
        if self.db_path.as_ref().is_some_and(|p| p == &abs_path) {
            return Err(Error::Invalid(
                "cannot ATTACH the primary database onto itself".into(),
            ));
        }
        for existing in self.attached.values() {
            if let AttachedDatabase::OpenDb { path: p, .. } = existing
                && p == &abs_path
            {
                return Err(Error::Invalid(format!(
                    "database '{}' is already attached",
                    abs_path.display()
                )));
            }
        }

        if abs_path.is_file() {
            if is_sqlite_header(&abs_path)? {
                if options.encryption.is_some() {
                    return Err(Error::Unsupported(
                        "SQLite ATTACH does not accept OpenDB encryption passphrase".into(),
                    ));
                }
                crate::io_formats::sqlite::validate_sqlite_file(&abs_path)?;
                self.attached
                    .insert(norm, AttachedDatabase::Sqlite { path: abs_path });
            } else {
                let db = Database::open_with_options(&abs_path, options)?;
                self.attached.insert(
                    norm,
                    AttachedDatabase::OpenDb {
                        path: abs_path,
                        db: Box::new(db),
                    },
                );
            }
            return Ok(());
        }

        if abs_path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| matches!(e.to_ascii_lowercase().as_str(), "sqlite" | "sqlite3"))
        {
            return Err(Error::Invalid(format!(
                "SQLite database does not exist: '{}'",
                abs_path.display()
            )));
        }

        let db = Database::create_with_options(&abs_path, options)?;
        self.attached.insert(
            norm,
            AttachedDatabase::OpenDb {
                path: abs_path,
                db: Box::new(db),
            },
        );
        Ok(())
    }

    /// Detaches an attached database alias and closes it if it is an OpenDB handle.
    pub fn detach(&mut self, alias: &str) -> Result<()> {
        if self.in_transaction() {
            return Err(Error::Invalid(
                "cannot DETACH inside an active transaction; commit or roll back first".into(),
            ));
        }
        let norm = alias.trim().to_ascii_lowercase();
        let entry = self
            .attached
            .remove(&norm)
            .ok_or_else(|| Error::Invalid(format!("no such attached database: '{alias}'")))?;
        if let AttachedDatabase::OpenDb { db, .. } = entry {
            db.close()?;
        }
        Ok(())
    }

    /// Lists `(alias, engine_kind, path)` for all currently attached databases.
    pub fn attached_databases(&self) -> Vec<(String, String, String)> {
        self.attached
            .iter()
            .map(|(alias, entry)| match entry {
                AttachedDatabase::OpenDb { path, .. } => (
                    alias.clone(),
                    "opendb".to_string(),
                    path.display().to_string(),
                ),
                AttachedDatabase::Sqlite { path } => (
                    alias.clone(),
                    "sqlite".to_string(),
                    path.display().to_string(),
                ),
            })
            .collect()
    }

    pub(crate) fn read_attached_table(
        &mut self,
        alias: &str,
        table: &str,
        describing: bool,
    ) -> Result<TableData> {
        let entry = self
            .attached
            .get_mut(&alias.to_lowercase())
            .ok_or_else(|| Error::Invalid(format!("unknown attached database '{alias}'")))?;
        match entry {
            AttachedDatabase::OpenDb { db, .. } => {
                let esc = table.replace('"', "\"\"");
                let sql = if describing {
                    format!("SELECT * FROM \"{esc}\" LIMIT 0")
                } else {
                    format!("SELECT * FROM \"{esc}\"")
                };
                let mut stream = db.stream_sql(&sql, &[], StreamOptions::default())?;
                let columns: Vec<(String, DataType)> = stream
                    .columns()
                    .iter()
                    .map(|c| (c.name.clone(), c.data_type))
                    .collect();
                let mut rows = Vec::new();
                while let Some(batch) = stream.next_batch()? {
                    rows.extend(batch);
                }
                Ok(TableData { columns, rows })
            }
            AttachedDatabase::Sqlite { path } => {
                let mut td = crate::io_formats::sqlite::read_sqlite_table(path, table)?;
                if describing {
                    td.rows.clear();
                }
                Ok(td)
            }
        }
    }
}

fn parse_single_quoted_prefix(s: &str) -> Result<(String, &str)> {
    let Some(after_q) = s.strip_prefix('\'') else {
        return Err(Error::Invalid(
            "expected single-quoted string literal".into(),
        ));
    };
    let mut out = String::new();
    let mut chars = after_q.char_indices();
    while let Some((idx, ch)) = chars.next() {
        if ch == '\'' {
            if chars.as_str().starts_with('\'') {
                out.push('\'');
                chars.next();
            } else {
                return Ok((out, &after_q[idx + 1..]));
            }
        } else {
            out.push(ch);
        }
    }
    Err(Error::Invalid("unterminated single-quoted string".into()))
}

fn parse_ident_prefix(s: &str) -> Result<(String, &str)> {
    let trimmed = s.trim_start();
    if let Some(rest) = trimmed.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = rest.char_indices();
        while let Some((idx, ch)) = chars.next() {
            if ch == '"' {
                if chars.as_str().starts_with('"') {
                    out.push('"');
                    chars.next();
                } else {
                    return Ok((out, &rest[idx + 1..]));
                }
            } else {
                out.push(ch);
            }
        }
        return Err(Error::Invalid(
            "unterminated double-quoted identifier".into(),
        ));
    }
    if let Some(rest) = trimmed.strip_prefix('`') {
        let Some(end) = rest.find('`') else {
            return Err(Error::Invalid("unterminated backtick identifier".into()));
        };
        return Ok((rest[..end].to_string(), &rest[end + 1..]));
    }
    let end = trimmed
        .find(|c: char| !(c.is_alphanumeric() || c == '_'))
        .unwrap_or(trimmed.len());
    if end == 0 {
        return Err(Error::Invalid("expected SQL identifier".into()));
    }
    Ok((trimmed[..end].to_string(), &trimmed[end..]))
}

fn strip_leading_kw<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let t = s.trim_start();
    if t.len() < kw.len() || !t[..kw.len()].eq_ignore_ascii_case(kw) {
        return None;
    }
    let after = &t[kw.len()..];
    if after.is_empty() || after.starts_with(char::is_whitespace) || after.starts_with('(') {
        Some(after.trim_start())
    } else {
        None
    }
}

fn format_summary_number(v: f64) -> String {
    if !v.is_finite() {
        return v.to_string();
    }
    if v == 0.0 {
        return "0".into();
    }
    if v.abs() >= 1e-6 && v.abs() < 1e12 {
        let rounded = format!("{v:.6}");
        if rounded.contains('.') {
            let trimmed = rounded.trim_end_matches('0').trim_end_matches('.');
            return if trimmed == "-0" {
                "0".into()
            } else {
                trimmed.to_string()
            };
        }
    }
    format!("{v}")
}

fn format_summary_value(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => format_summary_number(*f),
        Value::Boolean(b) => b.to_string(),
        Value::Text(s) => s.clone(),
        Value::Blob(b) => {
            let mut s = String::with_capacity(2 + b.len() * 2);
            s.push_str("0x");
            for byte in b {
                s.push_str(&format!("{byte:02x}"));
            }
            s
        }
    }
}

fn build_summarize_result(res: StatementResult) -> Result<StatementResult> {
    let row_count = res.rows.len();
    let mut summary_rows = Vec::with_capacity(res.columns.len());

    for (col_idx, col) in res.columns.iter().enumerate() {
        let type_str = match col.data_type {
            DataType::Integer => "INTEGER",
            DataType::Float => "DOUBLE",
            DataType::Boolean => "BOOLEAN",
            DataType::Text => "TEXT",
            DataType::Blob => "BLOB",
        };
        let mut nulls = 0usize;
        let mut non_null: Vec<&Value> = Vec::new();
        let mut distinct_keys: HashSet<Vec<u8>> = HashSet::new();
        let mut nums: Vec<f64> = Vec::new();

        for row in &res.rows {
            let v = &row[col_idx];
            if *v == Value::Null {
                nulls += 1;
            } else {
                non_null.push(v);
                distinct_keys.insert(opendb_common::encode_record(std::slice::from_ref(v))?);
                if matches!(col.data_type, DataType::Integer | DataType::Float) {
                    match v {
                        Value::Integer(i) => nums.push(*i as f64),
                        Value::Float(f) if f.is_finite() => nums.push(*f),
                        _ => {}
                    }
                }
            }
        }

        let (min_val, max_val) = if non_null.is_empty() {
            (Value::Null, Value::Null)
        } else {
            let mut min_v = non_null[0];
            let mut max_v = non_null[0];
            for &cand in &non_null[1..] {
                if cmp_values(cand, min_v)
                    .map(|o| o == Ordering::Less)
                    .unwrap_or(false)
                {
                    min_v = cand;
                }
                if cmp_values(cand, max_v)
                    .map(|o| o == Ordering::Greater)
                    .unwrap_or(false)
                {
                    max_v = cand;
                }
            }
            (
                Value::Text(format_summary_value(min_v)),
                Value::Text(format_summary_value(max_v)),
            )
        };

        let (avg_v, std_v, q25_v, q50_v, q75_v) =
            if matches!(col.data_type, DataType::Integer | DataType::Float) && !nums.is_empty() {
                let n = nums.len() as f64;
                let mean = nums.iter().sum::<f64>() / n;
                let std_cell = if nums.len() > 1 {
                    let var = nums.iter().map(|x| (x - mean) * (x - mean)).sum::<f64>() / (n - 1.0);
                    Value::Text(format_summary_number(var.sqrt()))
                } else {
                    Value::Null
                };
                nums.sort_by(f64::total_cmp);
                let quantile = |p: f64| -> String {
                    let pos = p * (nums.len() - 1) as f64;
                    let lo = pos.floor() as usize;
                    let hi = pos.ceil() as usize;
                    let frac = pos - lo as f64;
                    let val = nums[lo] + frac * (nums[hi] - nums[lo]);
                    format_summary_number(val)
                };
                (
                    Value::Text(format_summary_number(mean)),
                    std_cell,
                    Value::Text(quantile(0.25)),
                    Value::Text(quantile(0.50)),
                    Value::Text(quantile(0.75)),
                )
            } else {
                (
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                )
            };

        let null_pct = if row_count == 0 {
            "0.00%".to_string()
        } else {
            format!("{:.2}%", (nulls as f64 / row_count as f64) * 100.0)
        };

        summary_rows.push(vec![
            Value::Text(col.name.clone()),
            Value::Text(type_str.to_string()),
            min_val,
            max_val,
            Value::Integer(distinct_keys.len() as i64),
            avg_v,
            std_v,
            q25_v,
            q50_v,
            q75_v,
            Value::Integer(row_count as i64),
            Value::Text(null_pct),
        ]);
    }

    Ok(StatementResult {
        columns: vec![
            OutputColumn {
                name: "column_name".into(),
                data_type: DataType::Text,
                nullable: false,
            },
            OutputColumn {
                name: "column_type".into(),
                data_type: DataType::Text,
                nullable: false,
            },
            OutputColumn {
                name: "min".into(),
                data_type: DataType::Text,
                nullable: true,
            },
            OutputColumn {
                name: "max".into(),
                data_type: DataType::Text,
                nullable: true,
            },
            OutputColumn {
                name: "approx_unique".into(),
                data_type: DataType::Integer,
                nullable: false,
            },
            OutputColumn {
                name: "avg".into(),
                data_type: DataType::Text,
                nullable: true,
            },
            OutputColumn {
                name: "std".into(),
                data_type: DataType::Text,
                nullable: true,
            },
            OutputColumn {
                name: "q25".into(),
                data_type: DataType::Text,
                nullable: true,
            },
            OutputColumn {
                name: "q50".into(),
                data_type: DataType::Text,
                nullable: true,
            },
            OutputColumn {
                name: "q75".into(),
                data_type: DataType::Text,
                nullable: true,
            },
            OutputColumn {
                name: "count".into(),
                data_type: DataType::Integer,
                nullable: false,
            },
            OutputColumn {
                name: "null_percentage".into(),
                data_type: DataType::Text,
                nullable: false,
            },
        ],
        rows: summary_rows,
        affected_rows: 0,
        access_path: None,
    })
}

pub(crate) fn try_execute_lifecycle_sql(
    db: &mut Database,
    sql: &str,
    parameters: &[Value],
    options: QueryOptions,
) -> Result<Option<StatementResult>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Ok(None);
    }

    if let Some(rest) = strip_leading_kw(trimmed, "VACUUM") {
        if !parameters.is_empty() {
            return Err(Error::Invalid(
                "VACUUM does not accept bind parameters".into(),
            ));
        }
        if rest.is_empty() {
            db.vacuum()?;
            return Ok(Some(StatementResult::default()));
        }
        if let Some(after_into) = strip_leading_kw(rest, "INTO") {
            let (path, tail) = parse_single_quoted_prefix(after_into)?;
            if !tail.trim().is_empty() || path.trim().is_empty() {
                return Err(Error::Invalid("expected VACUUM INTO '<path>'".into()));
            }
            db.vacuum_into(path)?;
            return Ok(Some(StatementResult::default()));
        }
        return Err(Error::Invalid(
            "expected VACUUM or VACUUM INTO '<path>'".into(),
        ));
    }

    if let Some(rest) = strip_leading_kw(trimmed, "ATTACH") {
        if !parameters.is_empty() {
            return Err(Error::Invalid(
                "ATTACH does not accept bind parameters".into(),
            ));
        }
        let after_kw = strip_leading_kw(rest, "DATABASE").unwrap_or(rest);
        let (path, after_path) = parse_single_quoted_prefix(after_kw)?;
        let after_as = strip_leading_kw(after_path, "AS")
            .ok_or_else(|| Error::Invalid("ATTACH requires AS <alias>".into()))?;
        let (alias, tail) = parse_ident_prefix(after_as)?;
        let mut attach_opts = OpenOptions::default();
        let tail = tail.trim();
        if !tail.is_empty() {
            let inner = tail
                .strip_prefix('(')
                .and_then(|s| s.strip_suffix(')'))
                .ok_or_else(|| Error::Invalid("ATTACH options must be parenthesized".into()))?
                .trim();
            if let Some(pw_rest) = strip_leading_kw(inner, "PASSPHRASE") {
                let (pw, pw_tail) = parse_single_quoted_prefix(pw_rest)?;
                if !pw_tail.trim().is_empty() {
                    return Err(Error::Invalid("unexpected tokens after PASSPHRASE".into()));
                }
                attach_opts = attach_opts.passphrase(pw);
            } else {
                return Err(Error::Invalid(
                    "ATTACH only supports (PASSPHRASE '<secret>') option".into(),
                ));
            }
        }
        db.attach_with_options(path, &alias, attach_opts)?;
        return Ok(Some(StatementResult::default()));
    }

    if let Some(rest) = strip_leading_kw(trimmed, "DETACH") {
        if !parameters.is_empty() {
            return Err(Error::Invalid(
                "DETACH does not accept bind parameters".into(),
            ));
        }
        if db.in_transaction() {
            return Err(Error::Invalid(
                "cannot DETACH inside an active transaction; commit or roll back first".into(),
            ));
        }
        let after_kw = strip_leading_kw(rest, "DATABASE").unwrap_or(rest);
        let (if_exists, after_ie) = if let Some(after_if) = strip_leading_kw(after_kw, "IF") {
            let after_ex = strip_leading_kw(after_if, "EXISTS")
                .ok_or_else(|| Error::Invalid("expected IF EXISTS in DETACH".into()))?;
            (true, after_ex)
        } else {
            (false, after_kw)
        };
        let (alias, tail) = parse_ident_prefix(after_ie)?;
        if !tail.trim().is_empty() {
            return Err(Error::Invalid(
                "unexpected trailing tokens in DETACH".into(),
            ));
        }
        match db.detach(&alias) {
            Ok(()) => return Ok(Some(StatementResult::default())),
            Err(_) if if_exists && !db.attached.contains_key(&alias.to_ascii_lowercase()) => {
                return Ok(Some(StatementResult::default()));
            }
            Err(e) => return Err(e),
        }
    }

    if let Some(target) = strip_leading_kw(trimmed, "SUMMARIZE") {
        if target.is_empty() {
            return Err(Error::Invalid(
                "SUMMARIZE requires a table, view, file, or SELECT query".into(),
            ));
        }
        let is_query = strip_leading_kw(target, "SELECT").is_some()
            || strip_leading_kw(target, "WITH").is_some()
            || strip_leading_kw(target, "VALUES").is_some()
            || target.starts_with('(');
        let query_sql = if is_query {
            target.to_string()
        } else {
            format!("SELECT * FROM {target}")
        };
        let res = db.execute_with_options(&query_sql, parameters, options)?;
        return Ok(Some(build_summarize_result(res)?));
    }

    Ok(None)
}

fn pragma_row(col: &str, data_type: DataType, val: Value) -> StatementResult {
    StatementResult {
        columns: vec![OutputColumn {
            name: col.into(),
            data_type,
            nullable: false,
        }],
        rows: vec![vec![val]],
        affected_rows: 0,
        access_path: None,
    }
}

fn parse_pragma_bool(raw: &str) -> Result<bool> {
    let clean = raw.trim().trim_matches('\'').trim_matches('"');
    if clean.eq_ignore_ascii_case("on")
        || clean.eq_ignore_ascii_case("true")
        || clean.eq_ignore_ascii_case("yes")
        || clean == "1"
    {
        Ok(true)
    } else if clean.eq_ignore_ascii_case("off")
        || clean.eq_ignore_ascii_case("false")
        || clean.eq_ignore_ascii_case("no")
        || clean == "0"
    {
        Ok(false)
    } else {
        Err(Error::Invalid(format!(
            "invalid boolean PRAGMA value: {raw}"
        )))
    }
}

pub(crate) fn try_execute_pragma_sql(
    db: &mut Database,
    sql: &str,
    parameters: &[Value],
) -> Result<Option<StatementResult>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let Some(rest) = strip_leading_kw(trimmed, "PRAGMA") else {
        return Ok(None);
    };
    if !parameters.is_empty() {
        return Err(Error::Invalid(
            "PRAGMA does not accept bind parameters".into(),
        ));
    }
    let body = rest.trim();
    if body.is_empty() {
        return Err(Error::Invalid("expected PRAGMA name".into()));
    }

    let (raw_name, arg) = if let Some(eq) = body.find('=') {
        (&body[..eq], Some(body[eq + 1..].trim()))
    } else if let Some(lp) = body.find('(') {
        let Some(rp) = body.strip_suffix(')') else {
            return Err(Error::Invalid("unclosed PRAGMA argument list".into()));
        };
        (&body[..lp], Some(rp[lp + 1..].trim()))
    } else {
        (body, None)
    };

    let name_clean = raw_name.trim();
    let name = name_clean
        .strip_prefix("main.")
        .or_else(|| name_clean.strip_prefix("MAIN."))
        .unwrap_or(name_clean)
        .to_ascii_lowercase();

    match name.as_str() {
        "synchronous" => match arg {
            None => Ok(Some(pragma_row(
                "synchronous",
                DataType::Integer,
                Value::Integer(i64::from(db.sync_level)),
            ))),
            Some(v) => {
                if db.in_transaction() {
                    return Err(Error::Invalid(
                        "cannot change PRAGMA synchronous inside an active transaction".into(),
                    ));
                }
                let clean = v.trim().trim_matches('\'').trim_matches('"');
                let level = if clean.eq_ignore_ascii_case("off") || clean == "0" {
                    0u8
                } else if clean.eq_ignore_ascii_case("normal") || clean == "1" {
                    1u8
                } else if clean.eq_ignore_ascii_case("full")
                    || clean.eq_ignore_ascii_case("extra")
                    || clean == "2"
                    || clean == "3"
                {
                    2u8
                } else {
                    return Err(Error::Invalid(format!(
                        "unsupported PRAGMA synchronous value: {v}"
                    )));
                };
                db.sync_level = level;
                db.apply_sync_policy();
                Ok(Some(StatementResult::default()))
            }
        },
        "fullfsync" | "checkpoint_fullfsync" => match arg {
            None => Ok(Some(pragma_row(
                &name,
                DataType::Integer,
                Value::Integer(i64::from(db.fullfsync_enabled)),
            ))),
            Some(v) => {
                if db.in_transaction() {
                    return Err(Error::Invalid(
                        "cannot change PRAGMA fullfsync inside an active transaction".into(),
                    ));
                }
                db.fullfsync_enabled = parse_pragma_bool(v)?;
                db.apply_sync_policy();
                Ok(Some(StatementResult::default()))
            }
        },
        "cache_size" => match arg {
            None => Ok(Some(pragma_row(
                "cache_size",
                DataType::Integer,
                Value::Integer(db.storage.cache_pages() as i64),
            ))),
            Some(v) => {
                let raw: i64 = v
                    .trim()
                    .trim_matches('\'')
                    .parse()
                    .map_err(|_| Error::Invalid(format!("invalid PRAGMA cache_size: {v}")))?;
                let pages = if raw < 0 {
                    let kib = raw.unsigned_abs();
                    let bytes = kib.saturating_mul(1024);
                    usize::try_from(bytes.div_ceil(opendb_storage::PAGE_SIZE as u64))
                        .unwrap_or(1_048_576)
                } else {
                    usize::try_from(raw).unwrap_or(1_048_576)
                }
                .min(1_048_576);
                db.set_cache_pages(pages);
                Ok(Some(StatementResult::default()))
            }
        },
        "journal_mode" => match arg {
            None => Ok(Some(pragma_row(
                "journal_mode",
                DataType::Text,
                Value::Text("wal".into()),
            ))),
            Some(v) => {
                let clean = v.trim().trim_matches('\'').trim_matches('"');
                if clean.eq_ignore_ascii_case("wal") {
                    Ok(Some(pragma_row(
                        "journal_mode",
                        DataType::Text,
                        Value::Text("wal".into()),
                    )))
                } else {
                    Err(Error::Unsupported(
                        "OpenDB only supports WAL journal_mode".into(),
                    ))
                }
            }
        },
        "wal_autocheckpoint" => match arg {
            None => Ok(Some(pragma_row(
                "wal_autocheckpoint",
                DataType::Integer,
                Value::Integer(
                    (db.storage.wal_checkpoint_bytes() / opendb_storage::PAGE_SIZE) as i64,
                ),
            ))),
            Some(v) => {
                let pages: i64 = v.trim().trim_matches('\'').parse().map_err(|_| {
                    Error::Invalid(format!("invalid PRAGMA wal_autocheckpoint: {v}"))
                })?;
                if pages < 0 {
                    return Err(Error::Invalid(format!(
                        "invalid PRAGMA wal_autocheckpoint: {v}"
                    )));
                }
                let bytes = if pages == 0 {
                    usize::MAX
                } else {
                    (pages as usize).saturating_mul(opendb_storage::PAGE_SIZE)
                };
                db.storage.set_wal_checkpoint_bytes(bytes);
                Ok(Some(StatementResult::default()))
            }
        },
        "wal_checkpoint" => {
            if let Some(v) = arg {
                let clean = v.trim().trim_matches('\'').trim_matches('"');
                if !clean.is_empty()
                    && !clean.eq_ignore_ascii_case("passive")
                    && !clean.eq_ignore_ascii_case("full")
                    && !clean.eq_ignore_ascii_case("restart")
                    && !clean.eq_ignore_ascii_case("truncate")
                {
                    return Err(Error::Invalid(format!(
                        "unsupported PRAGMA wal_checkpoint mode: {v}"
                    )));
                }
            }
            db.storage.checkpoint()?;
            Ok(Some(StatementResult {
                columns: vec![
                    OutputColumn {
                        name: "busy".into(),
                        data_type: DataType::Integer,
                        nullable: false,
                    },
                    OutputColumn {
                        name: "log".into(),
                        data_type: DataType::Integer,
                        nullable: false,
                    },
                    OutputColumn {
                        name: "checkpointed".into(),
                        data_type: DataType::Integer,
                        nullable: false,
                    },
                ],
                rows: vec![vec![
                    Value::Integer(0),
                    Value::Integer(0),
                    Value::Integer(0),
                ]],
                affected_rows: 0,
                access_path: None,
            }))
        }
        "foreign_keys" => match arg {
            None => Ok(Some(pragma_row(
                "foreign_keys",
                DataType::Integer,
                Value::Integer(1),
            ))),
            Some(v) => {
                if parse_pragma_bool(v)? {
                    Ok(Some(StatementResult::default()))
                } else {
                    Err(Error::Unsupported(
                        "OpenDB always enforces schema foreign keys".into(),
                    ))
                }
            }
        },
        _ => Err(Error::Unsupported(format!("unsupported PRAGMA: {name}"))),
    }
}
