//! Experimental embedded database with typed APIs and a strict SQL subset.
mod analytics;
mod backup;
mod check;
pub use check::{StorageStats, StorageSummary, TableStorageStats};
mod column_cache;
mod freelist;
mod hybrid;
pub(crate) mod io_formats;
pub use io_formats::export::{ExportDialect, ExportFormat, ExportReport};
pub use io_formats::migrate::{
    MigrationOptions, MigrationReport, MigrationSource, MigrationWarning, VerifiedTable,
};
mod lifecycle;
mod mutation_scan;
mod overlay;
mod pool;
mod query;
mod relational;
mod secondary;
mod spill;
mod sql;
mod stream;
mod transaction;
use opendb_catalog::Catalog;
pub use opendb_catalog::{Column, PrimaryKey, PublishedOverlay, PublishedSnapshot, Schema, Table};
pub use opendb_column::{
    ColumnBatch, ColumnSegment, ColumnSnapshot, ColumnVector, IntegerSlice, TextDictionaryView,
};
pub use opendb_common::{CancellationToken, DataType, Error, PageId, RecordValue, Result, Value};
use opendb_common::{decode_record, encode_record, encode_record_values};
pub use opendb_executor::{Aggregate, Compare, HashAggregate, Predicate, Truth};
use opendb_index::BTree;
pub use opendb_planner::{
    AccessPath, AggregateExpr, BoundQuery, Filter, Operand, OrderItem, OutputColumn, OutputRef,
    Query, SelectItem,
};
pub use opendb_row::{HeapBoundary, MAX_LOGICAL_RECORD, RecordId};
use opendb_storage::Storage;
pub use opendb_storage::{
    DatabaseInfo, EncryptionKey, MAX_PAYLOAD, PAGE_SIZE, Page, PageStore, StorageOptions, SyncMode,
};
pub use query::{PointRow, QueryOptions, QueryResult, SingleRowResult};
pub use spill::SpillOptions;
pub use sql::{PreparedStatement, StatementResult};
use std::{collections::BTreeMap, ops::Bound, path::Path};
pub use stream::{QueryStream, StreamBatch, StreamOptions};
use transaction::{Changes, Pending, View};

const DEFAULT_COLUMN_CACHE_BYTES: usize = 128 * 1024 * 1024;
const MAX_ENV_COLUMN_CACHE_MB: usize = 16_384;
const DEFAULT_PAGE_CACHE_PAGES: usize = 1024;

/// Configuration options for opening or creating an OpenDB database.
#[derive(Clone, Debug, Default)]
pub struct OpenOptions {
    pub cache_pages: Option<usize>,
    pub column_cache_bytes: Option<usize>,
    pub busy_timeout: std::time::Duration,
    pub encryption: Option<EncryptionKey>,
    pub sync_mode: SyncMode,
    pub wal_checkpoint_bytes: Option<usize>,
}

impl OpenOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cache_pages(mut self, pages: usize) -> Self {
        self.cache_pages = Some(pages);
        self
    }

    pub fn column_cache_bytes(mut self, bytes: usize) -> Self {
        self.column_cache_bytes = Some(bytes);
        self
    }

    pub fn busy_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.busy_timeout = timeout;
        self
    }

    pub fn passphrase(mut self, passphrase: impl Into<String>) -> Self {
        self.encryption = Some(EncryptionKey::Passphrase(passphrase.into()));
        self
    }

    pub fn encryption_key(mut self, key: [u8; 32]) -> Self {
        self.encryption = Some(EncryptionKey::Raw(key));
        self
    }

    pub fn sync_mode(mut self, sync_mode: SyncMode) -> Self {
        self.sync_mode = sync_mode;
        self
    }

    pub fn wal_checkpoint_bytes(mut self, bytes: usize) -> Self {
        self.wal_checkpoint_bytes = Some(bytes);
        self
    }

    fn resolved_cache_pages(&self) -> usize {
        self.cache_pages.unwrap_or(DEFAULT_PAGE_CACHE_PAGES)
    }

    fn resolved_column_cache_bytes(&self) -> usize {
        self.column_cache_bytes
            .unwrap_or_else(default_column_cache_budget)
    }

    fn storage_options(&self) -> StorageOptions {
        let mut opts = StorageOptions::new(self.resolved_cache_pages())
            .with_busy_timeout(self.busy_timeout)
            .with_sync_mode(self.sync_mode);
        if let Some(key) = &self.encryption {
            opts = opts.with_encryption(key.clone());
        }
        if let Some(bytes) = self.wal_checkpoint_bytes {
            opts = opts.with_wal_checkpoint_bytes(bytes);
        }
        opts
    }
}

fn parse_column_cache_budget_mb(raw: Option<&str>) -> usize {
    raw.and_then(|value| value.trim().parse::<usize>().ok())
        .map_or(DEFAULT_COLUMN_CACHE_BYTES, |mb| {
            mb.min(MAX_ENV_COLUMN_CACHE_MB).saturating_mul(1024 * 1024)
        })
}

fn default_column_cache_budget() -> usize {
    let raw = std::env::var("OPENDB_COLUMN_CACHE_MB").ok();
    parse_column_cache_budget_mb(raw.as_deref())
}

pub struct Database {
    storage: Storage,
    catalog: Catalog,
    pending: Option<Pending>,
    sql_atomic_scope: bool,
    compacting_analytics: bool,
    heap_hints: BTreeMap<u64, PageId>,
    column_cache: column_cache::ColumnCache,
    analytics_manifests:
        std::collections::HashMap<(u64, u64), std::sync::Arc<opendb_column::AnalyticsManifest>>,
    point_segment_indices:
        std::collections::HashMap<(u64, u64), std::sync::Arc<opendb_column::PointSegmentIndex>>,
    point_plan_cache: Option<std::sync::Arc<query::CachedPointPlan>>,
    sql_definitions: std::collections::HashMap<String, relational::schema::Rules>,
    fast_insert_cache: std::collections::HashMap<(u64, u64, u64, bool), bool>,
    cluster_cols_cache: std::collections::HashMap<(u64, u64), Vec<usize>>,
    tables_needing_vacuum: std::collections::HashSet<String>,
    pk_deleted_rows: std::collections::HashMap<String, u64>,
    savepoints: Vec<(String, Pending, bool)>,
    pub(crate) db_path: Option<std::path::PathBuf>,
    pub(crate) open_options: OpenOptions,
    pub(crate) attached: BTreeMap<String, lifecycle::AttachedDatabase>,
    pub(crate) sync_level: u8,
    pub(crate) fullfsync_enabled: bool,
}

impl Database {
    pub(crate) fn reset_runtime_caches(&mut self) {
        self.pending = None;
        self.sql_atomic_scope = false;
        self.compacting_analytics = false;
        self.savepoints.clear();
        self.heap_hints.clear();
        self.analytics_manifests.clear();
        self.point_segment_indices.clear();
        self.point_plan_cache = None;
        self.sql_definitions.clear();
        self.fast_insert_cache.clear();
        self.cluster_cols_cache.clear();
        self.tables_needing_vacuum.clear();
        self.pk_deleted_rows.clear();
        self.column_cache =
            column_cache::ColumnCache::new(self.open_options.resolved_column_cache_bytes());
    }

    fn from_storage(
        storage: Storage,
        catalog: Catalog,
        db_path: Option<std::path::PathBuf>,
        open_options: OpenOptions,
    ) -> Self {
        let column_cache_bytes = open_options.resolved_column_cache_bytes();
        let (sync_level, fullfsync_enabled) = match storage.sync_mode() {
            SyncMode::Off => (0, true),
            SyncMode::Normal => (1, true),
            SyncMode::Fsync => (2, false),
            SyncMode::Full => (2, true),
        };
        Self {
            storage,
            catalog,
            pending: None,
            sql_atomic_scope: false,
            compacting_analytics: false,
            heap_hints: BTreeMap::new(),
            column_cache: column_cache::ColumnCache::new(column_cache_bytes),
            analytics_manifests: Default::default(),
            point_segment_indices: Default::default(),
            point_plan_cache: None,
            sql_definitions: Default::default(),
            fast_insert_cache: Default::default(),
            cluster_cols_cache: Default::default(),
            tables_needing_vacuum: Default::default(),
            pk_deleted_rows: Default::default(),
            savepoints: Vec::new(),
            db_path,
            open_options,
            attached: BTreeMap::new(),
            sync_level,
            fullfsync_enabled,
        }
    }

    pub fn open_in_memory() -> Result<Self> {
        Self::open_in_memory_with_options(OpenOptions::default())
    }

    fn open_in_memory_with_options(options: OpenOptions) -> Result<Self> {
        Ok(Self::from_storage(
            Storage::in_memory_with_options(options.storage_options())?,
            Catalog::default(),
            None,
            options,
        ))
    }

    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        Self::create_with_options(path, OpenOptions::default())
    }

    /// Creates a new database file using explicit open options.
    pub fn create_with_options(path: impl AsRef<Path>, options: OpenOptions) -> Result<Self> {
        if path.as_ref() == Path::new(":memory:") {
            return Self::open_in_memory_with_options(options);
        }
        let storage = Storage::create_with_options(path.as_ref(), options.storage_options())?;
        let canon = lifecycle::canonical_db_path(path.as_ref());
        Ok(Self::from_storage(
            storage,
            Catalog::default(),
            Some(canon),
            options,
        ))
    }

    /// Opens an existing file and completes WAL recovery before loading the catalog.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_options(path, OpenOptions::default())
    }

    /// Opens an existing database using explicit open options.
    pub fn open_with_options(path: impl AsRef<Path>, options: OpenOptions) -> Result<Self> {
        if path.as_ref() == Path::new(":memory:") {
            return Self::open_in_memory_with_options(options);
        }
        let mut storage = Storage::open_with_options(path.as_ref(), options.storage_options())?;
        let root = storage.info().catalog_root;
        let catalog = Catalog::load(&mut storage, root)?;
        let canon = lifecycle::canonical_db_path(path.as_ref());
        let mut database = Self::from_storage(storage, catalog, Some(canon), options);
        if (database.info().feature_flags & 32 != 0) != database.has_sql_schema() {
            return Err(Error::Corrupt("SQL schema feature/catalog mismatch".into()));
        }
        let has_analytics = database.catalog.freelist_root() != 0
            || database.catalog.tables().any(|t| t.analytics.is_some());
        if has_analytics && database.info().feature_flags & 1024 == 0 {
            return Err(Error::Corrupt(
                "analytics tier or freelist without required file feature".into(),
            ));
        }
        let tables = database.catalog.tables().cloned().collect::<Vec<_>>();
        for table in tables {
            if let Some(hint) = table.append_hint {
                if database.info().feature_flags & 512 == 0 || hint >= database.info().page_count {
                    return Err(Error::Corrupt(
                        "heap cursor requires feature 0x200 and allocated page".into(),
                    ));
                }
                opendb_row::SlottedPage::decode(&database.storage.read_page(hint)?, table.id)?;
            }
            if table
                .column_snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.boundary.is_some())
            {
                if database.info().feature_flags & 8 == 0 {
                    return Err(Error::Corrupt(
                        "append coverage requires file feature 0x8".into(),
                    ));
                }
                if table
                    .column_snapshot
                    .as_ref()
                    .is_some_and(|snapshot| snapshot.overlay.is_some())
                    && database.info().feature_flags & 16 == 0
                {
                    return Err(Error::Corrupt(
                        "covered updates require file feature 0x10".into(),
                    ));
                }
                if table
                    .column_snapshot
                    .as_ref()
                    .and_then(|snapshot| snapshot.boundary)
                    .is_some_and(|boundary| boundary.page >= database.info().page_count)
                {
                    return Err(Error::Corrupt("append boundary outside file".into()));
                }
                database.read(|view| hybrid::validate_coverage(view, &table))?;
                if table
                    .column_snapshot
                    .as_ref()
                    .and_then(|snapshot| snapshot.overlay)
                    .is_some_and(|overlay| overlay.count > 0)
                {
                    database.read(|view| {
                        // Every segment is read and validated before this
                        // handle is returned. Retain it in the normal bounded
                        // cache so the first query can reuse that work.
                        hybrid::check_snapshot_with(
                            view,
                            &table,
                            hybrid::current_snapshot(&table).expect("covered snapshot"),
                            true,
                            &CancellationToken::new(),
                            View::load_column,
                        )
                    })?;
                }
            }
        }
        database.validate_sql_schema(&CancellationToken::new())?;
        database.validate_sql_indexes(&CancellationToken::new(), false)?;
        Ok(database)
    }
    /// Durable metadata, excluding staged transaction changes.
    pub fn info(&self) -> DatabaseInfo {
        self.storage.info()
    }
    /// Independent committed read view, stable across writes/checkpoints.
    pub fn read_snapshot(&mut self) -> Result<Self> {
        if self.pending.is_some() {
            return Err(Error::Invalid(
                "read snapshot requires committed state".into(),
            ));
        }
        Ok(Self {
            storage: self.storage.read_snapshot()?,
            catalog: self.catalog.clone(),
            pending: None,
            sql_atomic_scope: false,
            compacting_analytics: false,
            heap_hints: BTreeMap::new(),
            column_cache: column_cache::ColumnCache::new(self.column_cache.budget()),
            analytics_manifests: Default::default(),
            point_segment_indices: Default::default(),
            point_plan_cache: None,
            sql_definitions: Default::default(),
            fast_insert_cache: Default::default(),
            cluster_cols_cache: Default::default(),
            tables_needing_vacuum: Default::default(),
            pk_deleted_rows: Default::default(),
            savepoints: Vec::new(),
            db_path: None,
            open_options: self.open_options.clone(),
            attached: BTreeMap::new(),
            sync_level: self.sync_level,
            fullfsync_enabled: self.fullfsync_enabled,
        })
    }
    pub fn in_transaction(&self) -> bool {
        self.pending.is_some()
    }
    pub fn begin(&mut self) -> Result<()> {
        self.storage.healthy()?;
        if self.pending.is_some() {
            return Err(Error::Invalid("transaction already active".into()));
        }
        self.point_plan_cache = None;
        self.pending = Some(Pending {
            changes: self.new_changes(),
            catalog: self.catalog.clone(),
            staged: None,
        });
        Ok(())
    }
    pub fn commit(&mut self) -> Result<()> {
        let pending = self
            .pending
            .take()
            .ok_or_else(|| Error::Invalid("no active transaction".into()))?;
        self.savepoints.clear();
        self.publish(pending)
    }
    pub fn rollback(&mut self) -> Result<()> {
        if self.pending.take().is_none() {
            return Err(Error::Invalid("no active transaction".into()));
        }
        // Uncommitted segment page IDs may be reused by a later transaction.
        self.savepoints.clear();
        self.column_cache.clear();
        self.invalidate_metadata_caches();
        self.fast_insert_cache.clear();
        self.cluster_cols_cache.clear();
        self.tables_needing_vacuum.clear();
        self.pk_deleted_rows.clear();
        Ok(())
    }
    pub fn savepoint(&mut self, name: &str) -> Result<()> {
        self.storage.healthy()?;
        let implicit = if self.pending.is_none() {
            self.begin()?;
            true
        } else {
            false
        };
        self.materialize_tx_staging()?;
        let snapshot = self
            .pending
            .clone()
            .ok_or_else(|| Error::Invalid("no active transaction".into()))?;
        self.savepoints
            .push((name.to_lowercase(), snapshot, implicit));
        Ok(())
    }
    pub fn release_savepoint(&mut self, name: &str) -> Result<()> {
        self.storage.healthy()?;
        let target = name.to_lowercase();
        let idx = self
            .savepoints
            .iter()
            .rposition(|(n, _, _)| *n == target)
            .ok_or_else(|| Error::Invalid(format!("unknown savepoint {name}")))?;
        let implicit = self.savepoints[idx].2;
        self.savepoints.truncate(idx);
        if implicit && self.savepoints.is_empty() && self.pending.is_some() {
            self.commit()?;
        }
        Ok(())
    }
    pub fn rollback_to_savepoint(&mut self, name: &str) -> Result<()> {
        self.storage.healthy()?;
        let target = name.to_lowercase();
        let idx = self
            .savepoints
            .iter()
            .rposition(|(n, _, _)| *n == target)
            .ok_or_else(|| Error::Invalid(format!("unknown savepoint {name}")))?;
        self.pending = Some(self.savepoints[idx].1.clone());
        self.savepoints.truncate(idx + 1);
        self.column_cache.clear();
        self.invalidate_metadata_caches();
        self.fast_insert_cache.clear();
        self.cluster_cols_cache.clear();
        self.tables_needing_vacuum.clear();
        self.pk_deleted_rows.clear();
        Ok(())
    }
    /// Sets the immutable column-data cache budget (default 128 MiB charged
    /// allocations). Under pressure, bounded shared vectors and immutable
    /// encodings avoid decoding columns a query never accesses.
    /// Zero disables it. This is not a process RSS limit.
    pub fn set_column_cache_budget(&mut self, bytes: usize) {
        self.column_cache = column_cache::ColumnCache::new(bytes);
        self.point_plan_cache = None;
    }

    /// Returns the active commit/WAL synchronization policy.
    #[inline]
    pub fn sync_mode(&self) -> SyncMode {
        self.storage.sync_mode()
    }

    /// Configures commit/WAL synchronization policy at runtime.
    pub fn set_sync_mode(&mut self, mode: SyncMode) {
        let (level, fullfsync) = match mode {
            SyncMode::Off => (0, true),
            SyncMode::Normal => (1, true),
            SyncMode::Fsync => (2, false),
            SyncMode::Full => (2, true),
        };
        self.sync_level = level;
        self.fullfsync_enabled = fullfsync;
        self.storage.set_sync_mode(mode);
        self.open_options.sync_mode = mode;
    }

    #[inline]
    pub(crate) fn apply_sync_policy(&mut self) {
        let mode = match self.sync_level {
            0 => SyncMode::Off,
            1 => SyncMode::Normal,
            _ => {
                if self.fullfsync_enabled {
                    SyncMode::Full
                } else {
                    SyncMode::Fsync
                }
            }
        };
        self.storage.set_sync_mode(mode);
        self.open_options.sync_mode = mode;
    }

    /// Resizes the raw B-Tree/heap page cache (in 4 KiB pages).
    pub fn set_cache_pages(&mut self, pages: usize) {
        self.storage.set_cache_pages(pages);
        self.open_options.cache_pages = Some(pages);
    }
    #[inline]
    pub(crate) fn invalidate_metadata_caches(&mut self) {
        self.analytics_manifests.clear();
        self.point_segment_indices.clear();
        self.point_plan_cache = None;
    }
    pub(crate) fn materialize_tx_staging(&mut self) -> Result<()> {
        let Some(mut pending) = self.pending.take() else {
            return Ok(());
        };
        let Some(staged) = pending.staged.take() else {
            self.pending = Some(pending);
            return Ok(());
        };
        let res = materialize_staged_into_pending(
            &mut self.storage,
            &mut self.column_cache,
            &mut pending,
            staged,
        );
        self.pending = Some(pending);
        res
    }
    fn publish(&mut self, mut pending: Pending) -> Result<()> {
        self.storage.healthy()?;
        if let Some(staged) = pending.staged.take() {
            let (hot_rows, has_snapshot) = {
                let cur_table = pending.catalog.table(&staged.table_name)?;
                (
                    cur_table.analytics.map_or(u64::MAX, |m| m.hot_rows),
                    cur_table.column_snapshot.is_some(),
                )
            };
            if !has_snapshot
                && hot_rows == 0
                && staged.stager.len() >= analytics::DIRECT_COLD_FLUSH_MIN_ROWS
            {
                pending = self.flush_staged_direct_cold(pending, staged)?;
            } else {
                materialize_staged_into_pending(
                    &mut self.storage,
                    &mut self.column_cache,
                    &mut pending,
                    staged,
                )?;
            }
        }
        let pending = self.try_fuse_analytics_compaction(pending);
        let Pending {
            changes, catalog, ..
        } = pending;
        if !changes.pages.is_empty() || changes.catalog_root != self.storage.info().catalog_root {
            self.storage.commit_shared_pages_with_features(
                &changes.pages,
                changes.page_count,
                changes.catalog_root,
                changes.features,
            )?;
        }
        self.catalog = catalog;
        self.heap_hints = changes.heap_hints;
        self.invalidate_metadata_caches();
        self.maybe_auto_compact_analytics()?;
        Ok(())
    }
    fn new_changes(&self) -> Changes {
        let mut changes = Changes::new(&self.storage);
        changes.heap_hints = self.heap_hints.clone();
        changes.freelist_root = self.catalog.freelist_root();
        changes
    }
    fn mutate<R>(
        &mut self,
        operation: impl FnOnce(&mut View<'_>, &mut Catalog) -> Result<R>,
    ) -> Result<R> {
        self.storage.writable()?;
        self.materialize_tx_staging()?;
        // SQL already owns a complete statement savepoint. Reuse its overlay
        // rather than cloning every staged page-map/catalog for each index step.
        // Every error must propagate to sql_atomic; recoverable helper attempts
        // establish their own nested sql_atomic savepoint explicitly.
        if self.sql_atomic_scope {
            let mut staged = self.pending.take().ok_or_else(|| {
                Error::Invalid("SQL mutation requires an active statement overlay".into())
            })?;
            let mut view = View {
                storage: &mut self.storage,
                changes: &mut staged.changes,
                columns: &mut self.column_cache,
            };
            let result = operation(&mut view, &mut staged.catalog);
            if result.is_ok()
                && let Err(err) = view.flush_freelist(&mut staged.catalog)
            {
                self.pending = Some(staged);
                return Err(err);
            }
            self.pending = Some(staged);
            return result;
        }
        if !self.sql_atomic_scope
            && let Some(mut staged) = self.pending.take()
        {
            let cp = staged.changes.begin_undo();
            let cat_backup = staged.catalog.clone();
            let res = (|| -> Result<R> {
                let mut view = View {
                    storage: &mut self.storage,
                    changes: &mut staged.changes,
                    columns: &mut self.column_cache,
                };
                let value = operation(&mut view, &mut staged.catalog)?;
                view.flush_freelist(&mut staged.catalog)?;
                Ok(value)
            })();
            match res {
                Ok(value) => {
                    staged.changes.commit_undo(&cp);
                    self.pending = Some(staged);
                    return Ok(value);
                }
                Err(err) => {
                    staged.changes.rollback_undo(cp);
                    staged.catalog = cat_backup;
                    self.pending = Some(staged);
                    return Err(err);
                }
            }
        }
        let mut staged = Pending {
            changes: self.new_changes(),
            catalog: self.catalog.clone(),
            staged: None,
        };
        let mut view = View {
            storage: &mut self.storage,
            changes: &mut staged.changes,
            columns: &mut self.column_cache,
        };
        let value = operation(&mut view, &mut staged.catalog)?;
        view.flush_freelist(&mut staged.catalog)?;
        self.publish(staged)?;
        Ok(value)
    }
    fn mutate_table_append<R>(
        &mut self,
        table_name: &str,
        operation: impl FnOnce(&mut View<'_>, &mut Catalog) -> Result<R>,
    ) -> Result<R> {
        self.storage.writable()?;
        self.materialize_tx_staging()?;
        if !self.sql_atomic_scope
            && let Some(p) = &self.pending
            && p.catalog.table_append_checkpoint(table_name).is_some()
        {
            let mut staged = self.pending.take().expect("checked active pending");
            let cp_changes = staged.changes.begin_undo();
            let cp_cat = staged
                .catalog
                .table_append_checkpoint(table_name)
                .expect("checked table checkpoint");
            let res = (|| -> Result<R> {
                let mut view = View {
                    storage: &mut self.storage,
                    changes: &mut staged.changes,
                    columns: &mut self.column_cache,
                };
                let value = operation(&mut view, &mut staged.catalog)?;
                view.flush_freelist(&mut staged.catalog)?;
                Ok(value)
            })();
            return match res {
                Ok(value) => {
                    staged.changes.commit_undo(&cp_changes);
                    self.pending = Some(staged);
                    Ok(value)
                }
                Err(err) => {
                    staged.changes.rollback_undo(cp_changes);
                    staged.catalog.restore_table_append_checkpoint(cp_cat);
                    self.pending = Some(staged);
                    Err(err)
                }
            };
        }
        self.mutate(operation)
    }
    fn read<R>(&mut self, operation: impl FnOnce(&mut View<'_>) -> Result<R>) -> Result<R> {
        self.storage.healthy()?;
        self.materialize_tx_staging()?;
        let mut empty = Changes::new(&self.storage);
        let changes = match &mut self.pending {
            Some(p) => &mut p.changes,
            None => &mut empty,
        };
        operation(&mut View {
            storage: &mut self.storage,
            changes,
            columns: &mut self.column_cache,
        })
    }
    fn active_catalog(&self) -> &Catalog {
        self.pending
            .as_ref()
            .map_or(&self.catalog, |pending| &pending.catalog)
    }
    pub fn allocate_page(&mut self) -> Result<PageId> {
        self.mutate(|view, _| view.allocate_page())
    }
    pub fn read_page(&mut self, id: PageId) -> Result<Page> {
        self.read(|view| view.read_page(id))
    }
    pub fn write_page(&mut self, page: &Page) -> Result<()> {
        self.sql_write_only()?;
        self.column_cache.clear();
        self.invalidate_metadata_caches();
        self.mutate(|view, catalog| {
            if page.kind == opendb_catalog::CATALOG_PAGE_KIND || catalog.contains_page(page.id) {
                return Err(Error::Invalid(
                    "public raw catalog writes are forbidden".into(),
                ));
            }
            view.changes.heap_hints.clear();
            view.changes.reclaim_hints.clear();
            view.write_page(page)?;
            catalog.invalidate_snapshots(view)
        })
    }
    pub fn sync(&mut self) -> Result<()> {
        if self.in_transaction() {
            return Err(Error::Invalid("use commit or rollback before sync".into()));
        }
        self.storage.sync()
    }
    pub fn checkpoint(&mut self) -> Result<()> {
        if self.in_transaction() {
            return Err(Error::Invalid(
                "cannot checkpoint an active transaction".into(),
            ));
        }
        let flush_tables: Vec<(String, bool)> = self
            .catalog
            .tables()
            .filter(|t| {
                !t.schema.name.starts_with("__opendb_")
                    && t.column_snapshot.is_none()
                    && t.primary_key.is_some()
            })
            .filter_map(|t| t.analytics.map(|m| (t.schema.name.clone(), m.hot_rows > 0)))
            .collect();
        for (name, has_hot) in flush_tables {
            if has_hot
                || self.tables_needing_vacuum.contains(&name)
                || self.pk_deleted_rows.contains_key(&name)
                || {
                    let tbl = self.catalog.table(&name)?.clone();
                    self.has_sparse_cold_segments(&tbl)? || self.has_sparse_pk_btree(&tbl)?
                }
            {
                self.compact_analytics(&name)?;
            }
        }
        self.storage.checkpoint()
    }
    /// Explicit fallible close. Drop discards staged changes and never implicitly commits.
    pub fn close(mut self) -> Result<()> {
        let mut first_err: Option<Error> = None;
        let attached = std::mem::take(&mut self.attached);
        for (_, entry) in attached {
            if let lifecycle::AttachedDatabase::OpenDb { db, .. } = entry
                && let Err(e) = db.close()
                && first_err.is_none()
            {
                first_err = Some(e);
            }
        }
        self.pending = None;
        self.savepoints.clear();
        self.storage.checkpoint()?;
        if let Some(e) = first_err {
            return Err(e);
        }
        Ok(())
    }
    pub fn tables(&self) -> impl Iterator<Item = &Table> {
        self.active_catalog().tables()
    }
    pub fn create_table(&mut self, schema: Schema) -> Result<Table> {
        if schema.name.starts_with("__opendb_") {
            return Err(Error::Invalid("reserved SQL schema name".into()));
        }
        self.raw_create_table(schema)
    }
    pub(crate) fn raw_create_table(&mut self, schema: Schema) -> Result<Table> {
        self.mutate(|view, catalog| {
            let (table, root) = catalog.create_table(view, schema)?;
            view.set_catalog_root(root);
            Ok(table)
        })
    }
    pub(crate) fn collect_table_pages(view: &mut View<'_>, table: &Table) -> Result<Vec<PageId>> {
        let mut pages = Vec::new();
        pages.extend(table.heap().collect_pages(view)?);
        if let Some(pk) = &table.primary_key {
            pages.extend(BTree { anchor: pk.anchor }.collect_pages(view)?);
        }
        if let Some(meta) = &table.analytics
            && meta.manifest_root != 0
        {
            let manifest =
                opendb_column::AnalyticsManifest::load(view, meta.manifest_root, table.id)?;
            pages.extend(manifest.collect_owned_pages());
            for leaf in &manifest.leaves {
                for seg in &leaf.segments {
                    pages.extend(seg.segment.collect_pages(view)?);
                    if seg.del_page != 0 {
                        pages.push(seg.del_page);
                    }
                }
            }
        }
        if let Some(snapshot) = &table.column_snapshot {
            if let Some(overlay) = snapshot.overlay
                && overlay.anchor != 0
            {
                pages.extend(
                    BTree {
                        anchor: overlay.anchor,
                    }
                    .collect_pages(view)?,
                );
            }
            if snapshot.root != 0 {
                let mut next = snapshot.root;
                let mut seen_manifests = std::collections::HashSet::new();
                while next != 0 && seen_manifests.insert(next) {
                    let page = view.read_page(next)?;
                    if page.kind != opendb_column::SNAPSHOT_MANIFEST_KIND {
                        break;
                    }
                    pages.push(next);
                    let mut d = opendb_common::Decoder::new(&page.payload);
                    if d.take(4)? != b"CSP1" {
                        break;
                    }
                    let _ = (d.u64()?, d.u64()?, d.u64()?, d.u64()?);
                    next = d.u64()?;
                    let count = d.u16()? as usize;
                    let _ = d.u16()?;
                    for _ in 0..count {
                        let anchor = d.u64()?;
                        let _rows = d.u32()?;
                        let _res = d.u32()?;
                        if anchor >= 2 {
                            pages.extend(
                                ColumnSegment {
                                    anchor,
                                    table_id: table.id,
                                }
                                .collect_pages(view)?,
                            );
                        }
                    }
                }
            }
        }
        Ok(pages)
    }
    pub(crate) fn drop_table_storage(&mut self, name: &str) -> Result<()> {
        let table = self.active_catalog().table(name)?.clone();
        self.column_cache.clear();
        self.invalidate_metadata_caches();
        self.fast_insert_cache.clear();
        self.cluster_cols_cache.clear();
        self.tables_needing_vacuum.remove(name);
        self.pk_deleted_rows.remove(name);
        self.mutate(|view, catalog| {
            let mut owned = Self::collect_table_pages(view, &table)?;
            let mut owned_set: std::collections::HashSet<PageId> = owned.iter().copied().collect();
            let existing_freed = crate::freelist::collect_all(
                view,
                view.changes.freelist_root,
                view.changes.page_count,
            )?;
            let page_count = view.changes.page_count;
            let (removed, removed_cat_page, new_root) = catalog.drop_table(view, table.id)?;
            owned.push(removed_cat_page);
            owned_set.insert(removed_cat_page);
            view.changes.heap_hints.remove(&removed.id);
            view.changes.reclaim_hints.remove(&removed.id);
            for pid in 2..page_count {
                if owned_set.contains(&pid) {
                    continue;
                }
                if new_root != 0 && existing_freed.contains(&pid) {
                    continue;
                }
                let page = view.read_scan_page(pid)?;
                if page.kind == opendb_column::SNAPSHOT_MANIFEST_KIND && page.payload.len() >= 20 {
                    let tid = u64::from_le_bytes(page.payload[12..20].try_into().unwrap());
                    if tid == removed.id || new_root == 0 {
                        if new_root == 0 {
                            view.write_owned_page(Page::new(pid, 0, Vec::new())?)?;
                        } else if owned_set.insert(pid) {
                            owned.push(pid);
                        }
                    }
                } else if page.kind == opendb_column::COLUMN_MANIFEST_KIND
                    && page.payload.len() >= 12
                {
                    let tid = u64::from_le_bytes(page.payload[4..12].try_into().unwrap());
                    if tid == removed.id || new_root == 0 {
                        if new_root == 0 {
                            view.write_owned_page(Page::new(pid, 0, Vec::new())?)?;
                        } else if owned_set.insert(pid) {
                            owned.push(pid);
                        }
                    }
                }
            }
            view.set_catalog_root(new_root);
            if new_root == 0 {
                for &pid in &owned {
                    let page = view.read_scan_page(pid)?;
                    if matches!(
                        page.kind,
                        opendb_column::SNAPSHOT_MANIFEST_KIND | opendb_column::COLUMN_MANIFEST_KIND
                    ) {
                        view.write_owned_page(Page::new(pid, 0, Vec::new())?)?;
                    }
                }
                view.changes.freelist_root = 0;
                view.changes.freelist_head = None;
            } else {
                let mut dedup = std::collections::HashSet::new();
                owned.retain(|pid| !existing_freed.contains(pid) && dedup.insert(*pid));
                view.free_pages(&owned)?;
            }
            Ok(())
        })
    }
    pub(crate) fn reset_table_storage_for_alter(
        &mut self,
        name: &str,
        new_schema: Schema,
        pk_column: Option<usize>,
    ) -> Result<()> {
        let table = self.active_catalog().table(name)?.clone();
        self.column_cache.clear();
        self.invalidate_metadata_caches();
        self.fast_insert_cache.clear();
        self.cluster_cols_cache.clear();
        self.tables_needing_vacuum.remove(name);
        self.pk_deleted_rows.remove(name);
        self.mutate(|view, catalog| {
            let mut owned = Self::collect_table_pages(view, &table)?;
            let existing_freed = crate::freelist::collect_all(
                view,
                view.changes.freelist_root,
                view.changes.page_count,
            )?;
            let mut dedup = std::collections::HashSet::new();
            owned.retain(|pid| !existing_freed.contains(pid) && dedup.insert(*pid));
            view.free_pages(&owned)?;
            let new_heap_root = opendb_row::Heap::create(view, table.id)?.root;
            let new_pk = pk_column
                .map(|column| {
                    Ok::<_, Error>(PrimaryKey {
                        column,
                        anchor: BTree::create(view)?.anchor,
                    })
                })
                .transpose()?;
            view.changes.heap_hints.remove(&table.id);
            view.changes.reclaim_hints.remove(&table.id);
            catalog.replace_schema(view, table.id, new_schema, new_heap_root, new_pk)
        })
    }
    pub fn create_table_with_primary_key(&mut self, schema: Schema, column: &str) -> Result<Table> {
        if schema.name.starts_with("__opendb_") {
            return Err(Error::Invalid("reserved SQL schema name".into()));
        }
        self.raw_create_table_with_primary_key(schema, column)
    }
    pub(crate) fn raw_create_table_with_primary_key(
        &mut self,
        schema: Schema,
        column: &str,
    ) -> Result<Table> {
        self.mutate(|view, catalog| {
            let (table, root) = catalog.create_table_with_primary_key(view, schema, column)?;
            view.set_catalog_root(root);
            Ok(table)
        })
    }
    pub fn insert(&mut self, table: &str, values: &[Value]) -> Result<RecordId> {
        self.sql_write_only()?;
        self.raw_insert(table, values)
    }
    pub(crate) fn raw_insert(&mut self, table: &str, values: &[Value]) -> Result<RecordId> {
        self.mutate_table_append(table, |view, catalog| {
            let table = catalog.table(table)?;
            table.schema.validate_row(values)?;
            // BTree::insert enforces uniqueness in the same statement overlay.
            // A conflict rolls back the staged Heap write as well; a preceding
            // point lookup would repeat the complete index traversal per row.
            let hint = view
                .changes
                .heap_hints
                .get(&table.id)
                .copied()
                .or(table.append_hint);
            let boundary = table
                .column_snapshot
                .as_ref()
                .filter(|snapshot| snapshot.usable_at(table.revision))
                .and_then(|snapshot| snapshot.boundary);
            let encoded = encode_record(values)?;
            let id = if let Some(boundary) = boundary {
                table.heap().append_after(view, &encoded, hint, boundary)?
            } else {
                table.heap().insert_with_hint(view, &encoded, hint)?
            };
            if let Some(pk) = &table.primary_key {
                BTree { anchor: pk.anchor }.insert(view, integer_key(values, pk.column)?, id)?;
            }
            let table_id = table.id;
            catalog.record_append_with_hint(view, table_id, 1, id.page)?;
            view.changes.heap_hints.insert(table_id, id.page);
            view.changes.reclaim_hints.remove(&table_id);
            Ok(id)
        })
    }
    /// Inserts a complete batch atomically, including inside an explicit transaction.
    /// A failed batch preserves all preceding statements. Empty batches validate
    /// the table but perform no mutation. Revisions still advance once per row.
    pub fn insert_batch(&mut self, name: &str, rows: &[Vec<Value>]) -> Result<Vec<RecordId>> {
        self.sql_write_only()?;
        self.raw_insert_batch(name, rows)
    }
    pub(crate) fn raw_insert_batch(
        &mut self,
        name: &str,
        rows: &[Vec<Value>],
    ) -> Result<Vec<RecordId>> {
        self.mutate_table_append(name, |view, catalog| {
            let table = catalog.table(name)?;
            let encoded = rows
                .iter()
                .map(|values| {
                    table.schema.validate_row(values)?;
                    encode_record(values)
                })
                .collect::<Result<Vec<_>>>()?;
            let ids = insert_encoded_rows(view, table, &encoded, |row, column| {
                integer_key(&rows[row], column)
            })?;
            let table_id = table.id;
            if let Some(id) = ids.last() {
                catalog.record_append_with_hint(view, table_id, ids.len() as u64, id.page)?;
                view.changes.heap_hints.insert(table_id, id.page);
                view.changes.reclaim_hints.remove(&table_id);
            }
            Ok(ids)
        })
    }
    pub(crate) fn insert_parameter_batch(
        &mut self,
        name: &str,
        values: &[Value],
        width: usize,
    ) -> Result<Vec<RecordId>> {
        if width == 0 || !values.len().is_multiple_of(width) {
            return Err(Error::Invalid("INSERT value count".into()));
        }
        if values.len() <= 256
            && !values
                .iter()
                .any(|v| matches!(v, Value::Float(f) if !f.is_finite()))
        {
            let mut borrowed = [RecordValue::Null; 256];
            for (dst, src) in borrowed.iter_mut().zip(values.iter()) {
                *dst = RecordValue::from(src);
            }
            if self.try_stage_record_values(name, &borrowed[..values.len()], width)? {
                return Ok(Vec::new());
            }
        }
        self.mutate_table_append(name, |view, catalog| {
            let table = catalog.table(name)?;
            let encoded = values
                .chunks(width)
                .map(|row| {
                    table.schema.validate_row(row)?;
                    encode_record(row)
                })
                .collect::<Result<Vec<_>>>()?;
            let ids = insert_encoded_rows(view, table, &encoded, |row, column| {
                integer_key(&values[row * width..(row + 1) * width], column)
            })?;
            let table_id = table.id;
            if let Some(id) = ids.last() {
                catalog.record_append_with_hint(view, table_id, ids.len() as u64, id.page)?;
                view.changes.heap_hints.insert(table_id, id.page);
                view.changes.reclaim_hints.remove(&table_id);
            }
            Ok(ids)
        })
    }
    pub(crate) fn insert_borrowed_batch(
        &mut self,
        name: &str,
        rows: &[Vec<&Value>],
    ) -> Result<Vec<RecordId>> {
        self.mutate_table_append(name, |view, catalog| {
            let table = catalog.table(name)?;
            let encoded = rows
                .iter()
                .map(|values| {
                    table.schema.validate_row_refs(values)?;
                    opendb_common::encode_record_refs(values)
                })
                .collect::<Result<Vec<_>>>()?;
            let ids = insert_encoded_rows(view, table, &encoded, |row, column| {
                integer_key_ref(&rows[row], column)
            })?;
            let table_id = table.id;
            if let Some(id) = ids.last() {
                catalog.record_append_with_hint(view, table_id, ids.len() as u64, id.page)?;
                view.changes.heap_hints.insert(table_id, id.page);
                view.changes.reclaim_hints.remove(&table_id);
            }
            Ok(ids)
        })
    }
    pub(crate) fn insert_record_values_batch(
        &mut self,
        name: &str,
        values: &[RecordValue<'_>],
        width: usize,
    ) -> Result<Vec<RecordId>> {
        if width == 0 || !values.len().is_multiple_of(width) {
            return Err(Error::Invalid("INSERT value count".into()));
        }
        if self.try_stage_record_values(name, values, width)? {
            return Ok(Vec::new());
        }
        self.mutate_table_append(name, |view, catalog| {
            let table = catalog.table(name)?;
            let mut encoded = Vec::with_capacity(values.len() / width);
            for row in values.chunks(width) {
                table.schema.validate_record_values(row)?;
                encoded.push(encode_record_values(row)?);
            }
            let ids = insert_encoded_rows(view, table, &encoded, |row, column| {
                match values.get(row * width + column) {
                    Some(RecordValue::Integer(v)) => Ok(*v),
                    _ => Err(Error::Corrupt("primary key is not an integer".into())),
                }
            })?;
            let table_id = table.id;
            if let Some(id) = ids.last() {
                catalog.record_append_with_hint(view, table_id, ids.len() as u64, id.page)?;
                view.changes.heap_hints.insert(table_id, id.page);
                view.changes.reclaim_hints.remove(&table_id);
            }
            Ok(ids)
        })
    }

    fn try_stage_record_values(
        &mut self,
        name: &str,
        values: &[RecordValue<'_>],
        width: usize,
    ) -> Result<bool> {
        if self.sql_atomic_scope || self.compacting_analytics || self.pending.is_none() {
            return Ok(false);
        }
        if (self.has_sql_schema() || self.has_fts_index_fast(name))
            && !self.can_fast_insert(name)?
        {
            return Ok(false);
        }
        let row_count = values.len() / width;
        if row_count == 0 {
            return Ok(true);
        }

        let (table_id, pk_col, pk_anchor, col_len) = {
            let table = self.active_catalog().table(name)?;
            if table.analytics.is_none() || table.column_snapshot.is_some() {
                return Ok(false);
            }
            let Some(pk) = &table.primary_key else {
                return Ok(false);
            };
            if width != table.schema.columns.len() {
                return Err(Error::Invalid("INSERT value count".into()));
            }
            for row in values.chunks(width) {
                table.schema.validate_record_values(row)?;
            }
            (table.id, pk.column, pk.anchor, table.schema.columns.len())
        };

        let mut est_bytes = 0usize;
        for row in values.chunks(width) {
            let mut row_encoded = 6 + col_len;
            for val in row {
                match val {
                    RecordValue::Null => {}
                    RecordValue::Integer(_) => {
                        row_encoded += 8;
                        est_bytes = est_bytes.saturating_add(8);
                    }
                    RecordValue::Boolean(_) => {
                        row_encoded += 1;
                        est_bytes = est_bytes.saturating_add(1);
                    }
                    RecordValue::Float(f) => {
                        if !f.is_finite() {
                            return Ok(false);
                        }
                        row_encoded += 8;
                        est_bytes = est_bytes.saturating_add(8);
                    }
                    RecordValue::Text(s) => {
                        row_encoded += 4 + s.len();
                        est_bytes = est_bytes.saturating_add(s.len());
                    }
                    RecordValue::Blob(b) => {
                        row_encoded += 4 + b.len();
                        est_bytes = est_bytes.saturating_add(b.len());
                    }
                }
            }
            if row_encoded > opendb_row::MAX_RECORD_SIZE {
                self.materialize_tx_staging()?;
                return Ok(false);
            }
        }
        if row_count > opendb_column::MAX_ANALYTICS_SEGMENT_ROWS
            || est_bytes > analytics::SEG_BYTE_SOFT_CAP
        {
            self.materialize_tx_staging()?;
            return Ok(false);
        }

        let needs_reset = self
            .pending
            .as_ref()
            .expect("checked active pending")
            .staged
            .as_ref()
            .is_some_and(|s| {
                s.table_name != name
                    || s.stager.len() + row_count > opendb_column::MAX_ANALYTICS_SEGMENT_ROWS
                    || s.stager.expanded_bytes() + est_bytes > analytics::SEG_BYTE_SOFT_CAP
            });
        if needs_reset {
            self.materialize_tx_staging()?;
            return Ok(false);
        }

        let mut in_batch_prev: Option<i64> = None;
        let mut first_pk = 0i64;
        for (i, row) in values.chunks(width).enumerate() {
            let RecordValue::Integer(k) = row[pk_col] else {
                return Err(Error::Corrupt("primary key is not an integer".into()));
            };
            if i == 0 {
                first_pk = k;
            } else if in_batch_prev.is_some_and(|prev| k <= prev) {
                if self
                    .pending
                    .as_ref()
                    .and_then(|p| p.staged.as_ref())
                    .is_some()
                {
                    self.materialize_tx_staging()?;
                }
                return Ok(false);
            }
            in_batch_prev = Some(k);
        }
        let last_in_batch = in_batch_prev.expect("nonempty staged batch");

        let has_staged = self
            .pending
            .as_ref()
            .and_then(|p| p.staged.as_ref())
            .is_some();
        if has_staged {
            let fits_monotonic = self
                .pending
                .as_ref()
                .and_then(|p| p.staged.as_ref())
                .is_some_and(|s| s.last_pk.is_none_or(|prev| first_pk > prev));
            if !fits_monotonic {
                self.materialize_tx_staging()?;
                return Ok(false);
            }
            let p = self.pending.as_mut().expect("checked pending");
            let staged = p.staged.as_mut().expect("checked staged");
            let prev_rows = staged.stager.len();
            let prev_exp = staged.stager.expanded_bytes();
            for row in values.chunks(width) {
                if let Err(err) = staged.stager.push_record_values(row) {
                    staged.stager.truncate(prev_rows, prev_exp);
                    return Err(err);
                }
            }
            staged.last_pk = Some(last_in_batch);
            return Ok(true);
        }

        let (types, nullable): (Vec<_>, Vec<_>) = {
            let table = self.active_catalog().table(name)?;
            (
                table.schema.columns.iter().map(|c| c.data_type).collect(),
                table.schema.columns.iter().map(|c| c.nullable).collect(),
            )
        };
        let mut p = self.pending.take().expect("checked pending");
        let max_existing_res = {
            let mut view = View {
                storage: &mut self.storage,
                changes: &mut p.changes,
                columns: &mut self.column_cache,
            };
            BTree { anchor: pk_anchor }.max_key(&mut view)
        };
        self.pending = Some(p);
        let max_existing = max_existing_res?;
        if max_existing.is_some_and(|prev| first_pk <= prev) {
            return Ok(false);
        }

        let mut stager = opendb_column::AnalyticsColumnStager::new_with_initial(
            &types,
            &nullable,
            opendb_column::MAX_ANALYTICS_SEGMENT_ROWS,
            row_count.clamp(1024, opendb_column::MAX_ANALYTICS_SEGMENT_ROWS),
        )?;
        for row in values.chunks(width) {
            stager.push_record_values(row)?;
        }
        let p = self.pending.as_mut().expect("checked pending");
        p.staged = Some(transaction::TxStagedTable {
            table_name: name.to_owned(),
            table_id,
            pk_col,
            pk_anchor,
            last_pk: Some(last_in_batch),
            stager,
        });
        Ok(true)
    }
    pub fn get(&mut self, table: &str, id: RecordId) -> Result<Option<Vec<Value>>> {
        self.materialize_tx_staging()?;
        let table = self.active_catalog().table(table)?.clone();
        if analytics::is_cold_record(id) {
            let manifest = self.load_analytics_manifest(&table)?;
            return self.read(|view| analytics::get_cold_row(view, &table, &manifest, id));
        }
        self.read(|view| {
            table
                .heap()
                .get(view, id)?
                .map(|bytes| decode_table_row(&table, &bytes))
                .transpose()
        })
    }
    /// Materializes the complete table. Use query/execute for bounded batch execution.
    pub fn scan(&mut self, table: &str) -> Result<Vec<(RecordId, Vec<Value>)>> {
        self.materialize_tx_staging()?;
        let table = self.active_catalog().table(table)?.clone();
        let manifest = if table.analytics.is_some() {
            Some(self.load_analytics_manifest(&table)?)
        } else {
            None
        };
        self.read(|view| {
            let mut out = Vec::new();
            if let Some(manifest) = &manifest {
                for leaf in &manifest.leaves {
                    for seg in &leaf.segments {
                        let del = if seg.del_page != 0 {
                            Some(opendb_column::DeletionBitmap::decode(
                                &view.read_page(seg.del_page)?,
                                table.id,
                                seg.segment_id,
                            )?)
                        } else {
                            None
                        };
                        let batch = view.load_column(seg.segment)?;
                        for row_idx in 0..batch.row_count() {
                            if del.as_ref().is_some_and(|b| b.is_deleted(row_idx)) {
                                continue;
                            }
                            out.push((
                                analytics::cold_record_id(seg.segment_id, row_idx),
                                batch.row(row_idx)?,
                            ));
                        }
                    }
                }
            }
            for (id, bytes) in table.heap().scan(view)? {
                out.push((id, decode_table_row(&table, &bytes)?));
            }
            Ok(out)
        })
    }
    pub fn update(&mut self, table: &str, id: RecordId, values: &[Value]) -> Result<()> {
        self.sql_write_only()?;
        self.raw_update(table, id, values)
    }
    pub(crate) fn raw_update(&mut self, table: &str, id: RecordId, values: &[Value]) -> Result<()> {
        self.mutate(|view, catalog| {
            let table = catalog.table(table)?;
            if analytics::is_cold_record(id) {
                return Err(Error::Invalid(
                    "raw_update cannot update cold analytics records directly; use SQL UPDATE"
                        .into(),
                ));
            }
            table.schema.validate_row(values)?;
            let old = table
                .heap()
                .get(view, id)?
                .ok_or_else(|| Error::Invalid("stale or missing record ID".into()))?;
            let encoded = encode_record(values)?;
            let shrank = encoded.len() < old.len();
            let mut covered = None;
            if let Some(pk) = &table.primary_key {
                let old_key = integer_key(&decode_record(&old)?, pk.column)?;
                let new_key = integer_key(values, pk.column)?;
                let tree = BTree { anchor: pk.anchor };
                if tree.get(view, old_key)? != Some(id) {
                    return Err(Error::Corrupt(
                        "primary key points to a different record".into(),
                    ));
                }
                if old_key != new_key {
                    if tree.get(view, new_key)?.is_some() {
                        return Err(Error::Invalid("duplicate primary key".into()));
                    }
                    if tree.get(view, old_key)? != Some(id) {
                        return Err(Error::Corrupt(
                            "primary key points to a different record".into(),
                        ));
                    }
                    tree.delete(view, old_key)?;
                    tree.insert(view, new_key, id)?;
                }
                covered = overlay::prepare_change(view, table, id, old_key, false)?;
            }
            let freed = table.heap().update_returning_freed(view, id, &encoded)?;
            if !freed.is_empty() {
                view.free_pages(&freed)?;
            }
            let table_id = table.id;
            if let Some(covered) = covered {
                catalog.record_covered_mutation(view, table_id, covered)?;
                view.changes.heap_hints.remove(&table_id);
                view.changes.reclaim_hints.remove(&table_id);
            } else {
                // The changed row's Heap page remains linked and owned. Start
                // at known reclaimed space rather than rediscovering it from
                // the root of a multi-million-row table after a cold reopen.
                let hint = if shrank {
                    Some(
                        *view
                            .changes
                            .reclaim_hints
                            .entry(table_id)
                            .or_insert(id.page),
                    )
                } else {
                    table.append_hint
                };
                catalog.record_mutation_with_hint(view, table_id, hint)?;
                if let Some(hint) = hint {
                    view.changes.heap_hints.insert(table_id, hint);
                }
            }
            Ok(())
        })
    }
    pub fn delete(&mut self, table: &str, id: RecordId) -> Result<bool> {
        self.sql_write_only()?;
        self.raw_delete(table, id)
    }
    pub(crate) fn raw_delete(&mut self, table: &str, id: RecordId) -> Result<bool> {
        self.mutate(|view, catalog| {
            let table = catalog.table(table)?;
            if analytics::is_cold_record(id) {
                return Err(Error::Invalid(
                    "raw_delete cannot delete cold analytics records directly; use SQL DELETE"
                        .into(),
                ));
            }
            let mut covered = None;
            if let Some(pk) = &table.primary_key {
                let Some(old) = table.heap().get(view, id)? else {
                    return Ok(false);
                };
                let key = integer_key(&decode_record(&old)?, pk.column)?;
                let tree = BTree { anchor: pk.anchor };
                if tree.get(view, key)? != Some(id) {
                    return Err(Error::Corrupt(
                        "missing or incorrect primary key entry".into(),
                    ));
                }
                covered = overlay::prepare_change(view, table, id, key, true)?;
                tree.delete(view, key)?;
            }
            let (deleted, freed) = table.heap().delete_returning_freed(view, id)?;
            if !freed.is_empty() {
                view.free_pages(&freed)?;
            }
            let table_id = table.id;
            if deleted {
                if let Some(covered) = covered {
                    catalog.record_covered_mutation(view, table_id, covered)?;
                    view.changes.heap_hints.remove(&table_id);
                    view.changes.reclaim_hints.remove(&table_id);
                } else {
                    let hint = *view
                        .changes
                        .reclaim_hints
                        .entry(table_id)
                        .or_insert(id.page);
                    if table.analytics.is_some() {
                        catalog.record_hot_deletions(view, table_id, 1, Some(hint))?;
                    } else {
                        catalog.record_mutation_with_hint(view, table_id, Some(hint))?;
                    }
                    view.changes.heap_hints.insert(table_id, hint);
                }
            }
            Ok(deleted)
        })
    }
    pub fn get_by_key(&mut self, table: &str, key: i64) -> Result<Option<Vec<Value>>> {
        self.materialize_tx_staging()?;
        let table = self.active_catalog().table(table)?.clone();
        let pk = table
            .primary_key
            .clone()
            .ok_or_else(|| Error::Invalid("table has no primary key".into()))?;
        self.read(|view| {
            let Some(id) = (BTree { anchor: pk.anchor }).get(view, key)? else {
                return Ok(None);
            };
            Ok(Some(indexed_row(view, &table, &pk, key, id)?))
        })
    }
    pub fn range_by_key(
        &mut self,
        table: &str,
        lower: Bound<i64>,
        upper: Bound<i64>,
    ) -> Result<Vec<(i64, Vec<Value>)>> {
        self.materialize_tx_staging()?;
        let table = self.active_catalog().table(table)?.clone();
        let pk = table
            .primary_key
            .clone()
            .ok_or_else(|| Error::Invalid("table has no primary key".into()))?;
        self.read(|view| {
            (BTree { anchor: pk.anchor })
                .range(view, lower, upper)?
                .into_iter()
                .map(|(key, id)| Ok((key, indexed_row(view, &table, &pk, key, id)?)))
                .collect()
        })
    }
    /// Creates a detached immutable segment. It does not replace or hide heap rows.
    pub fn write_column_segment(
        &mut self,
        table: &str,
        rows: &[Vec<Value>],
    ) -> Result<ColumnSegment> {
        self.mutate(|view, catalog| {
            let table = catalog.table(table)?;
            for row in rows {
                table.schema.validate_row(row)?;
            }
            let types: Vec<_> = table.schema.columns.iter().map(|c| c.data_type).collect();
            let batch = ColumnBatch::from_rows(&types, rows)?;
            ColumnSegment::create(view, table.id, &batch)
        })
    }
    /// Reads a detached segment handle; refresh_column_snapshot publishes table snapshots.
    pub fn read_column_segment(
        &mut self,
        table: &str,
        segment: ColumnSegment,
    ) -> Result<ColumnBatch> {
        let table = self.active_catalog().table(table)?.clone();
        if table.id != segment.table_id {
            return Err(Error::Invalid(
                "column segment belongs to another table".into(),
            ));
        }
        self.read(|view| {
            let batch = segment.load(view)?;
            if batch.columns().len() != table.schema.columns.len()
                || batch
                    .columns()
                    .iter()
                    .zip(&table.schema.columns)
                    .any(|(vector, column)| vector.data_type() != column.data_type)
            {
                return Err(Error::Corrupt("column segment schema mismatch".into()));
            }
            for index in 0..batch.row_count() {
                table
                    .schema
                    .validate_row(&batch.row(index)?)
                    .map_err(|e| Error::Corrupt(e.to_string()))?;
            }
            Ok(batch)
        })
    }
    /// Stream heap pages into 1024-row typed batches and bounded hash state.
    /// Uses explicitly bound column indices; this is not a SQL API.
    pub fn aggregate_table(
        &mut self,
        table: &str,
        keys: Vec<usize>,
        aggregates: Vec<Aggregate>,
        predicate: Option<&Predicate>,
        budget: usize,
    ) -> Result<Vec<Vec<Value>>> {
        let table = self.active_catalog().table(table)?.clone();
        let types: Vec<_> = table.schema.columns.iter().map(|c| c.data_type).collect();
        self.read(|view| {
            let mut operator = HashAggregate::new(keys, aggregates, budget)?;
            // Validate bound columns even for an empty table.
            operator.consume(&ColumnBatch::from_rows(&types, &[])?, predicate)?;
            let mut source = query::Source::scan(&table);
            while let Some(batch) = source.next_batch(view, &table)? {
                operator.consume(&batch, predicate)?;
            }
            operator.finish()
        })
    }
}

fn insert_encoded_rows(
    view: &mut View<'_>,
    table: &Table,
    encoded: &[Vec<u8>],
    key: impl Fn(usize, usize) -> Result<i64>,
) -> Result<Vec<RecordId>> {
    let hint = view
        .changes
        .heap_hints
        .get(&table.id)
        .copied()
        .or(table.append_hint);
    let boundary = table
        .column_snapshot
        .as_ref()
        .filter(|snapshot| snapshot.usable_at(table.revision))
        .and_then(|snapshot| snapshot.boundary);
    let ids = if let Some(boundary) = boundary {
        table
            .heap()
            .append_batch_after(view, encoded, hint, boundary)?
    } else {
        table.heap().insert_batch_with_hint(view, encoded, hint)?
    };
    if let Some(pk) = &table.primary_key {
        let entries = ids
            .iter()
            .enumerate()
            .map(|(row, id)| Ok((key(row, pk.column)?, *id)))
            .collect::<Result<Vec<_>>>()?;
        BTree { anchor: pk.anchor }.insert_batch(view, &entries)?;
    }
    Ok(ids)
}
fn materialize_staged_into_pending(
    storage: &mut Storage,
    column_cache: &mut column_cache::ColumnCache,
    pending: &mut Pending,
    staged: transaction::TxStagedTable,
) -> Result<()> {
    if staged.stager.is_empty() {
        return Ok(());
    }
    let cp_changes = pending.changes.begin_undo();
    let cp_cat = pending.catalog.table_append_checkpoint(&staged.table_name);
    let res = (|| -> Result<()> {
        let row_count = staged.stager.len();
        let col_count = pending
            .catalog
            .table(&staged.table_name)?
            .schema
            .columns
            .len();
        let mut flat = Vec::with_capacity(
            staged
                .stager
                .expanded_bytes()
                .saturating_add(row_count * (6 + col_count * 5)),
        );
        let mut ranges = Vec::with_capacity(row_count);
        for row_idx in 0..row_count {
            let start = flat.len();
            staged.stager.encode_row_into(row_idx, &mut flat)?;
            ranges.push((start, flat.len()));
        }
        let slices: Vec<&[u8]> = ranges.iter().map(|&(s, e)| &flat[s..e]).collect();
        let pks = staged.stager.pk_slice(staged.pk_col)?;
        let table = pending.catalog.table(&staged.table_name)?.clone();
        let mut view = View {
            storage,
            changes: &mut pending.changes,
            columns: column_cache,
        };
        let hint = view
            .changes
            .heap_hints
            .get(&table.id)
            .copied()
            .or(table.append_hint);
        if table.column_snapshot.as_ref().is_some_and(|snapshot| {
            snapshot.usable_at(table.revision) && snapshot.boundary.is_some()
        }) {
            return Err(Error::Invalid(
                "staged materialization unsupported with append boundary".into(),
            ));
        }
        let ids = table
            .heap()
            .insert_batch_slices_with_hint(&mut view, &slices, hint)?;
        let entries: Vec<(i64, RecordId)> = pks.iter().copied().zip(ids.iter().copied()).collect();
        BTree {
            anchor: staged.pk_anchor,
        }
        .insert_batch(&mut view, &entries)?;
        if let Some(last_id) = ids.last() {
            pending.catalog.record_append_with_hint(
                &mut view,
                staged.table_id,
                ids.len() as u64,
                last_id.page,
            )?;
            view.changes
                .heap_hints
                .insert(staged.table_id, last_id.page);
            view.changes.reclaim_hints.remove(&staged.table_id);
        }
        view.flush_freelist(&mut pending.catalog)?;
        Ok(())
    })();
    match res {
        Ok(()) => {
            pending.changes.commit_undo(&cp_changes);
            Ok(())
        }
        Err(err) => {
            pending.changes.rollback_undo(cp_changes);
            if let Some(cp) = cp_cat {
                pending.catalog.restore_table_append_checkpoint(cp);
            }
            Err(err)
        }
    }
}
fn integer_key_ref(values: &[&Value], column: usize) -> Result<i64> {
    match values.get(column).copied() {
        Some(Value::Integer(v)) => Ok(*v),
        _ => Err(Error::Corrupt("primary key is not an integer".into())),
    }
}

fn integer_key(values: &[Value], column: usize) -> Result<i64> {
    match values.get(column) {
        Some(Value::Integer(v)) => Ok(*v),
        _ => Err(Error::Corrupt("primary key is not an integer".into())),
    }
}
fn indexed_row(
    view: &mut impl PageStore,
    table: &Table,
    pk: &PrimaryKey,
    key: i64,
    id: RecordId,
) -> Result<Vec<Value>> {
    indexed_row_projected(view, table, pk, key, id, None)
}
fn indexed_row_projected(
    view: &mut impl PageStore,
    table: &Table,
    pk: &PrimaryKey,
    key: i64,
    id: RecordId,
    retained: Option<&[bool]>,
) -> Result<Vec<Value>> {
    if analytics::is_cold_record(id) {
        let Some(meta) = &table.analytics else {
            return Err(Error::Corrupt(
                "cold primary key without analytics tier".into(),
            ));
        };
        let manifest = opendb_column::AnalyticsManifest::load(view, meta.manifest_root, table.id)?;
        let (segment_id, row_idx) = analytics::decode_cold_record(id);
        let seg = manifest
            .find_segment(segment_id)
            .ok_or_else(|| Error::Corrupt("dangling cold primary key segment".into()))?;
        if row_idx >= seg.rows as usize {
            return Err(Error::Corrupt("cold primary key row out of range".into()));
        }
        if seg.del_page != 0 {
            let del = opendb_column::DeletionBitmap::decode(
                &view.read_page(seg.del_page)?,
                table.id,
                segment_id,
            )?;
            if del.is_deleted(row_idx) {
                return Err(Error::Corrupt("dangling cold primary key entry".into()));
            }
        }
        let values = if let Some(retained) = retained {
            let mut need = retained.to_vec();
            if let Some(flag) = need.get_mut(pk.column) {
                *flag = true;
            }
            seg.segment
                .load_single_row_analytics(view, row_idx, Some(&need))?
        } else {
            seg.segment.load_single_row_analytics(view, row_idx, None)?
        };
        if integer_key(&values, pk.column)? != key {
            return Err(Error::Corrupt(
                "cold index key differs from segment value".into(),
            ));
        }
        return Ok(values);
    }
    let bytes = table
        .heap()
        .get(view, id)?
        .ok_or_else(|| Error::Corrupt("dangling primary key entry".into()))?;
    let values = if let Some(retained) = retained {
        let mut need = retained.to_vec();
        if let Some(flag) = need.get_mut(pk.column) {
            *flag = true;
        }
        decode_projected_table_row(table, &bytes, &need)?
    } else {
        decode_table_row(table, &bytes)?
    };
    if integer_key(&values, pk.column)? != key {
        return Err(Error::Corrupt("index key differs from heap value".into()));
    }
    Ok(values)
}

fn decode_table_row(table: &Table, bytes: &[u8]) -> Result<Vec<Value>> {
    let values = decode_record(bytes)?;
    table
        .schema
        .validate_row(&values)
        .map_err(|e| Error::Corrupt(e.to_string()))?;
    Ok(values)
}

fn decode_projected_table_row(
    table: &Table,
    bytes: &[u8],
    retained: &[bool],
) -> Result<Vec<Value>> {
    if retained.len() != table.schema.columns.len() || retained.iter().all(|v| *v) {
        return decode_table_row(table, bytes);
    }
    let mut values = vec![Value::Null; table.schema.columns.len()];
    let count = opendb_common::visit_record(bytes, |index, field| {
        let Some(column) = table.schema.columns.get(index) else {
            return Err(Error::Corrupt("row column count mismatch".into()));
        };
        match field.data_type() {
            None if column.nullable => {}
            Some(t) if t == column.data_type => {}
            _ => {
                return Err(Error::Corrupt(format!(
                    "column {}: type or NOT NULL constraint",
                    column.name
                )));
            }
        }
        if retained[index] {
            values[index] = field.into_owned();
        }
        Ok(())
    })?;
    if count != table.schema.columns.len() {
        return Err(Error::Corrupt("row column count mismatch".into()));
    }
    Ok(values)
}

#[cfg(test)]
mod column_cache_config_tests {
    use super::*;

    #[test]
    fn parse_column_cache_budget_handles_defaults_bounds_and_invalid_inputs() {
        assert_eq!(
            parse_column_cache_budget_mb(None),
            DEFAULT_COLUMN_CACHE_BYTES
        );
        assert_eq!(
            parse_column_cache_budget_mb(Some("")),
            DEFAULT_COLUMN_CACHE_BYTES
        );
        assert_eq!(
            parse_column_cache_budget_mb(Some("bad")),
            DEFAULT_COLUMN_CACHE_BYTES
        );
        assert_eq!(
            parse_column_cache_budget_mb(Some("-8")),
            DEFAULT_COLUMN_CACHE_BYTES
        );
        assert_eq!(parse_column_cache_budget_mb(Some("0")), 0);
        assert_eq!(parse_column_cache_budget_mb(Some("16")), 16 * 1024 * 1024);
        assert_eq!(parse_column_cache_budget_mb(Some(" 32 ")), 32 * 1024 * 1024);
        assert_eq!(
            parse_column_cache_budget_mb(Some("999999")),
            MAX_ENV_COLUMN_CACHE_MB * 1024 * 1024
        );
    }

    #[test]
    fn read_snapshot_inherits_writer_column_cache_budget() {
        let dir = std::env::temp_dir().join(format!("opendb-snap-budget-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("test.odb");
        let mut db = Database::create(&path).unwrap();
        db.set_column_cache_budget(8 * 1024 * 1024);
        let snap = db.read_snapshot().unwrap();
        assert_eq!(snap.column_cache.budget(), 8 * 1024 * 1024);
        snap.close().unwrap();
        db.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
