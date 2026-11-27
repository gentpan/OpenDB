//! Experimental embedded database with typed APIs and a strict SQL subset.
mod backup;
mod check;
mod column_cache;
mod hybrid;
mod overlay;
mod query;
mod spill;
mod sql;
mod stream;
mod transaction;
use opendb_catalog::Catalog;
pub use opendb_catalog::{Column, PrimaryKey, PublishedOverlay, PublishedSnapshot, Schema, Table};
pub use opendb_column::{ColumnBatch, ColumnSegment, ColumnSnapshot};
pub use opendb_common::{CancellationToken, DataType, Error, PageId, Result, Value};
use opendb_common::{decode_record, encode_record};
pub use opendb_executor::{Aggregate, Compare, HashAggregate, Predicate, Truth};
use opendb_index::BTree;
pub use opendb_planner::{
    AccessPath, AggregateExpr, BoundQuery, Filter, Operand, OrderItem, OutputColumn, OutputRef,
    Query, SelectItem,
};
pub use opendb_row::{HeapBoundary, RecordId};
use opendb_storage::Storage;
pub use opendb_storage::{DatabaseInfo, MAX_PAYLOAD, PAGE_SIZE, Page, PageStore};
pub use query::{QueryOptions, QueryResult};
pub use spill::SpillOptions;
pub use sql::{PreparedStatement, StatementResult};
use std::{collections::BTreeMap, ops::Bound, path::Path};
pub use stream::{QueryStream, StreamOptions};
use transaction::{Changes, Pending, View};

pub struct Database {
    storage: Storage,
    catalog: Catalog,
    pending: Option<Pending>,
    heap_hints: BTreeMap<u64, PageId>,
    column_cache: column_cache::ColumnCache,
}

impl Database {
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            storage: Storage::create(path, 64)?,
            catalog: Catalog::default(),
            pending: None,
            heap_hints: BTreeMap::new(),
            column_cache: column_cache::ColumnCache::new(64 * 1024 * 1024),
        })
    }
    /// Opens an existing file and completes WAL recovery before loading the catalog.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let mut storage = Storage::open(path, 64)?;
        let root = storage.info().catalog_root;
        let catalog = Catalog::load(&mut storage, root)?;
        let mut database = Self {
            storage,
            catalog,
            pending: None,
            heap_hints: BTreeMap::new(),
            column_cache: column_cache::ColumnCache::new(64 * 1024 * 1024),
        };
        let tables = database.catalog.tables().cloned().collect::<Vec<_>>();
        for table in tables {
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
        Ok(database)
    }
    /// Durable metadata, excluding staged transaction changes.
    pub fn info(&self) -> DatabaseInfo {
        self.storage.info()
    }
    pub fn in_transaction(&self) -> bool {
        self.pending.is_some()
    }
    pub fn begin(&mut self) -> Result<()> {
        self.storage.healthy()?;
        if self.pending.is_some() {
            return Err(Error::Invalid("transaction already active".into()));
        }
        self.pending = Some(Pending {
            changes: self.new_changes(),
            catalog: self.catalog.clone(),
        });
        Ok(())
    }
    pub fn commit(&mut self) -> Result<()> {
        let pending = self
            .pending
            .take()
            .ok_or_else(|| Error::Invalid("no active transaction".into()))?;
        self.publish(pending)
    }
    pub fn rollback(&mut self) -> Result<()> {
        if self.pending.take().is_none() {
            return Err(Error::Invalid("no active transaction".into()));
        }
        // Uncommitted segment page IDs may be reused by a later transaction.
        self.column_cache.clear();
        Ok(())
    }
    /// Sets the immutable column-data cache budget (default 64 MiB charged
    /// allocations). Under pressure, bounded shared vectors and immutable
    /// encodings avoid decoding columns a query never accesses.
    /// Zero disables it. This is not a process RSS limit.
    pub fn set_column_cache_budget(&mut self, bytes: usize) {
        self.column_cache = column_cache::ColumnCache::new(bytes);
    }
    fn publish(&mut self, pending: Pending) -> Result<()> {
        self.storage.healthy()?;
        let Pending { changes, catalog } = pending;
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
        Ok(())
    }
    fn new_changes(&self) -> Changes {
        let mut changes = Changes::new(&self.storage);
        changes.heap_hints = self.heap_hints.clone();
        changes
    }
    fn mutate<R>(
        &mut self,
        operation: impl FnOnce(&mut View<'_>, &mut Catalog) -> Result<R>,
    ) -> Result<R> {
        self.storage.healthy()?;
        // A private statement savepoint prevents errors leaving partial heap/catalog changes.
        let explicit = self.pending.is_some();
        let mut staged = self.pending.clone().unwrap_or_else(|| Pending {
            changes: self.new_changes(),
            catalog: self.catalog.clone(),
        });
        let mut view = View {
            storage: &mut self.storage,
            changes: &mut staged.changes,
            columns: &mut self.column_cache,
        };
        let value = operation(&mut view, &mut staged.catalog)?;
        if explicit {
            self.pending = Some(staged);
        } else {
            self.publish(staged)?;
        }
        Ok(value)
    }
    fn read<R>(&mut self, operation: impl FnOnce(&mut View<'_>) -> Result<R>) -> Result<R> {
        self.storage.healthy()?;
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
        self.column_cache.clear();
        self.mutate(|view, catalog| {
            if page.kind == opendb_catalog::CATALOG_PAGE_KIND || catalog.contains_page(page.id) {
                return Err(Error::Invalid(
                    "public raw catalog writes are forbidden".into(),
                ));
            }
            view.changes.heap_hints.clear();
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
        self.storage.checkpoint()
    }
    /// Explicit fallible close. Drop discards staged changes and never implicitly commits.
    pub fn close(mut self) -> Result<()> {
        self.pending = None;
        self.storage.checkpoint()
    }
    pub fn tables(&self) -> impl Iterator<Item = &Table> {
        self.active_catalog().tables()
    }
    pub fn create_table(&mut self, schema: Schema) -> Result<Table> {
        self.mutate(|view, catalog| {
            let (table, root) = catalog.create_table(view, schema)?;
            view.set_catalog_root(root);
            Ok(table)
        })
    }
    pub fn create_table_with_primary_key(&mut self, schema: Schema, column: &str) -> Result<Table> {
        self.mutate(|view, catalog| {
            let (table, root) = catalog.create_table_with_primary_key(view, schema, column)?;
            view.set_catalog_root(root);
            Ok(table)
        })
    }
    pub fn insert(&mut self, table: &str, values: &[Value]) -> Result<RecordId> {
        self.mutate(|view, catalog| {
            let table = catalog.table(table)?;
            table.schema.validate_row(values)?;
            // BTree::insert enforces uniqueness in the same statement overlay.
            // A conflict rolls back the staged Heap write as well; a preceding
            // point lookup would repeat the complete index traversal per row.
            let hint = view.changes.heap_hints.get(&table.id).copied();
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
            catalog.record_append(view, table_id, 1)?;
            view.changes.heap_hints.insert(table_id, id.page);
            Ok(id)
        })
    }
    /// Inserts a complete batch atomically, including inside an explicit transaction.
    /// A failed batch preserves all preceding statements. Empty batches validate
    /// the table but perform no mutation. Revisions still advance once per row.
    pub fn insert_batch(&mut self, name: &str, rows: &[Vec<Value>]) -> Result<Vec<RecordId>> {
        self.mutate(|view, catalog| {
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
                catalog.record_append(view, table_id, ids.len() as u64)?;
                view.changes.heap_hints.insert(table_id, id.page);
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
        self.mutate(|view, catalog| {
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
                catalog.record_append(view, table_id, ids.len() as u64)?;
                view.changes.heap_hints.insert(table_id, id.page);
            }
            Ok(ids)
        })
    }
    pub(crate) fn insert_borrowed_batch(
        &mut self,
        name: &str,
        rows: &[Vec<&Value>],
    ) -> Result<Vec<RecordId>> {
        self.mutate(|view, catalog| {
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
                catalog.record_append(view, table_id, ids.len() as u64)?;
                view.changes.heap_hints.insert(table_id, id.page);
            }
            Ok(ids)
        })
    }
    pub fn get(&mut self, table: &str, id: RecordId) -> Result<Option<Vec<Value>>> {
        let table = self.active_catalog().table(table)?.clone();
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
        let table = self.active_catalog().table(table)?.clone();
        self.read(|view| {
            table
                .heap()
                .scan(view)?
                .into_iter()
                .map(|(id, bytes)| Ok((id, decode_table_row(&table, &bytes)?)))
                .collect()
        })
    }
    pub fn update(&mut self, table: &str, id: RecordId, values: &[Value]) -> Result<()> {
        self.mutate(|view, catalog| {
            let table = catalog.table(table)?;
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
            table.heap().update(view, id, &encoded)?;
            let table_id = table.id;
            if let Some(covered) = covered {
                catalog.record_covered_mutation(view, table_id, covered)?;
            } else {
                catalog.record_mutation(view, table_id)?;
            }
            // Equal-size/growing updates create no earlier free space. Keep
            // the validated append hint instead of rescanning from Heap root.
            if shrank {
                view.changes.heap_hints.remove(&table_id);
            }
            Ok(())
        })
    }
    pub fn delete(&mut self, table: &str, id: RecordId) -> Result<bool> {
        self.mutate(|view, catalog| {
            let table = catalog.table(table)?;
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
            let deleted = table.heap().delete(view, id)?;
            let table_id = table.id;
            if deleted {
                if let Some(covered) = covered {
                    catalog.record_covered_mutation(view, table_id, covered)?;
                } else {
                    catalog.record_mutation(view, table_id)?;
                }
                view.changes.heap_hints.remove(&table_id);
            }
            Ok(deleted)
        })
    }
    pub fn get_by_key(&mut self, table: &str, key: i64) -> Result<Option<Vec<Value>>> {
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
    let hint = view.changes.heap_hints.get(&table.id).copied();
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
    view: &mut View<'_>,
    table: &Table,
    pk: &PrimaryKey,
    key: i64,
    id: RecordId,
) -> Result<Vec<Value>> {
    let bytes = table
        .heap()
        .get(view, id)?
        .ok_or_else(|| Error::Corrupt("dangling primary key entry".into()))?;
    let values = decode_table_row(table, &bytes)?;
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
