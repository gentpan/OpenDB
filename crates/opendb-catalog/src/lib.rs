//! Typed table catalog. One catalog page per table; schema evolution is deferred.
use opendb_common::{DataType, Decoder, Error, PageId, Result, Value, put_bytes};
use opendb_row::Heap;
use opendb_storage::{MAX_PAYLOAD, Page, PageStore};
use std::collections::HashSet;

pub const CATALOG_PAGE_KIND: u16 = 2;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schema {
    pub name: String,
    pub columns: Vec<Column>,
}

impl Schema {
    pub fn validate(&self) -> Result<()> {
        fn name(name: &str) -> bool {
            !name.is_empty() && name.len() <= 255 && !name.contains('\0')
        }
        if !name(&self.name) || self.columns.is_empty() || self.columns.len() > 256 {
            return Err(Error::Invalid(
                "schema requires a name and 1..256 columns; names <=255 UTF-8 bytes".into(),
            ));
        }
        let mut names = HashSet::new();
        for column in &self.columns {
            if !name(&column.name) || !names.insert(&column.name) {
                return Err(Error::Invalid("invalid or duplicate column name".into()));
            }
        }
        Ok(())
    }
    pub fn validate_row(&self, values: &[Value]) -> Result<()> {
        self.validate_types(values.iter().map(Value::data_type))
    }
    pub fn validate_row_refs(&self, values: &[&Value]) -> Result<()> {
        self.validate_types(values.iter().copied().map(Value::data_type))
    }
    pub fn validate_record_values(&self, values: &[opendb_common::RecordValue<'_>]) -> Result<()> {
        self.validate_types(
            values
                .iter()
                .copied()
                .map(opendb_common::RecordValue::data_type),
        )
    }
    fn validate_types(
        &self,
        values: impl ExactSizeIterator<Item = Option<DataType>>,
    ) -> Result<()> {
        if values.len() != self.columns.len() {
            return Err(Error::Invalid("row column count mismatch".into()));
        }
        for (column, ty) in self.columns.iter().zip(values) {
            match ty {
                None if column.nullable => {}
                Some(t) if t == column.data_type => {}
                _ => {
                    return Err(Error::Invalid(format!(
                        "column {}: type or NOT NULL constraint",
                        column.name
                    )));
                }
            }
        }
        Ok(())
    }
    fn encode(&self, bytes: &mut Vec<u8>) -> Result<()> {
        self.validate()?;
        put_bytes(bytes, self.name.as_bytes())?;
        bytes.extend_from_slice(&(self.columns.len() as u16).to_le_bytes());
        for c in &self.columns {
            put_bytes(bytes, c.name.as_bytes())?;
            bytes.push(c.data_type as u8);
            bytes.push(u8::from(c.nullable));
        }
        Ok(())
    }
    fn decode(d: &mut Decoder<'_>) -> Result<Self> {
        let name = d.string()?;
        let count = d.u16()?;
        if count == 0 || count > 256 {
            return Err(Error::Corrupt("catalog column count".into()));
        }
        let mut columns = Vec::new();
        for _ in 0..count {
            columns.push(Column {
                name: d.string()?,
                data_type: DataType::from_tag(d.u8()?)?,
                nullable: match d.u8()? {
                    0 => false,
                    1 => true,
                    _ => return Err(Error::Corrupt("catalog nullable flag".into())),
                },
            });
        }
        let schema = Self { name, columns };
        schema
            .validate()
            .map_err(|e| Error::Corrupt(e.to_string()))?;
        Ok(schema)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrimaryKey {
    pub column: usize,
    pub anchor: PageId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedSnapshot {
    pub root: PageId,
    pub revision: u64,
    pub boundary: Option<opendb_row::HeapBoundary>,
    pub overlay: Option<PublishedOverlay>,
}
pub const MAX_OVERLAY_ROWS: u32 = 4096;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublishedOverlay {
    pub anchor: PageId,
    pub count: u32,
    pub tail_rows: u64,
}
impl PublishedSnapshot {
    pub fn usable_at(&self, revision: u64) -> bool {
        self.revision <= revision && (self.revision == revision || self.boundary.is_some())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AnalyticsTierMeta {
    pub manifest_root: PageId,
    pub next_segment_id: u64,
    pub cold_live_rows: u64,
    pub hot_rows: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Table {
    pub id: u64,
    pub heap_root: PageId,
    pub schema: Schema,
    pub primary_key: Option<PrimaryKey>,
    pub revision: u64,
    pub column_snapshot: Option<PublishedSnapshot>,
    /// Transactionally persisted advisory insertion cursor; never a row boundary.
    pub append_hint: Option<PageId>,
    pub analytics: Option<AnalyticsTierMeta>,
}
impl Table {
    pub fn heap(&self) -> Heap {
        Heap {
            table_id: self.id,
            root: self.heap_root,
        }
    }
    #[cfg(test)]
    fn encode(&self, page: PageId, next: PageId) -> Result<Page> {
        self.encode_with_freelist(page, next, 0)
    }
    #[cfg(test)]
    fn encode_with_freelist(
        &self,
        page: PageId,
        next: PageId,
        freelist_root: PageId,
    ) -> Result<Page> {
        self.encode_with_schema(page, next, freelist_root, None)
    }
    fn encode_with_freelist_cached(
        &self,
        page: PageId,
        next: PageId,
        freelist_root: PageId,
        schema_bytes: &[u8],
    ) -> Result<Page> {
        self.encode_with_schema(page, next, freelist_root, Some(schema_bytes))
    }
    fn encode_with_schema(
        &self,
        page: PageId,
        next: PageId,
        freelist_root: PageId,
        schema_bytes: Option<&[u8]>,
    ) -> Result<Page> {
        let append = self
            .column_snapshot
            .as_ref()
            .is_some_and(|snapshot| snapshot.boundary.is_some());
        let overlay = self
            .column_snapshot
            .as_ref()
            .is_some_and(|snapshot| snapshot.overlay.is_some());
        if overlay && !append {
            return Err(Error::Invalid("overlay requires a covered snapshot".into()));
        }
        let mut bytes = if overlay {
            b"CAT5"
        } else if append {
            b"CAT4"
        } else {
            b"CAT3"
        }
        .to_vec();
        bytes.extend_from_slice(&next.to_le_bytes());
        bytes.extend_from_slice(&self.id.to_le_bytes());
        bytes.extend_from_slice(&self.heap_root.to_le_bytes());
        if self.analytics.is_some() || freelist_root != 0 {
            if let Some(hint) = self.append_hint
                && hint < 2
            {
                return Err(Error::Corrupt("invalid persisted heap cursor".into()));
            }
            if freelist_root == 1 {
                return Err(Error::Corrupt("invalid freelist root".into()));
            }
            let inner = bytes[3];
            bytes[..4].copy_from_slice(b"CAT7");
            bytes.push(inner);
            let mut flags = 0u8;
            if self.append_hint.is_some() {
                flags |= 1;
            }
            if self.analytics.is_some() {
                flags |= 2;
            }
            if freelist_root != 0 {
                flags |= 4;
            }
            bytes.push(flags);
            if let Some(hint) = self.append_hint {
                bytes.extend_from_slice(&hint.to_le_bytes());
            }
            if let Some(analytics) = &self.analytics {
                bytes.extend_from_slice(&analytics.manifest_root.to_le_bytes());
                bytes.extend_from_slice(&analytics.next_segment_id.to_le_bytes());
                bytes.extend_from_slice(&analytics.cold_live_rows.to_le_bytes());
                bytes.extend_from_slice(&analytics.hot_rows.to_le_bytes());
            }
            if freelist_root != 0 {
                bytes.extend_from_slice(&freelist_root.to_le_bytes());
            }
        } else if let Some(hint) = self.append_hint {
            if hint < 2 {
                return Err(Error::Corrupt("invalid persisted heap cursor".into()));
            }
            let inner = bytes[3];
            bytes[..4].copy_from_slice(b"CAT6");
            bytes.push(inner);
            bytes.extend_from_slice(&hint.to_le_bytes());
        }
        bytes.extend_from_slice(&self.revision.to_le_bytes());
        bytes.push(u8::from(self.primary_key.is_some()));
        if let Some(pk) = &self.primary_key {
            bytes.extend_from_slice(&(pk.column as u16).to_le_bytes());
            bytes.extend_from_slice(&pk.anchor.to_le_bytes());
        }
        bytes.push(u8::from(self.column_snapshot.is_some()));
        if let Some(snapshot) = &self.column_snapshot {
            bytes.extend_from_slice(&snapshot.root.to_le_bytes());
            bytes.extend_from_slice(&snapshot.revision.to_le_bytes());
            if let Some(boundary) = snapshot.boundary {
                bytes.extend_from_slice(&boundary.page.to_le_bytes());
                bytes.extend_from_slice(&boundary.slot.to_le_bytes());
                bytes.extend_from_slice(&0u16.to_le_bytes());
            }
            if let Some(overlay) = snapshot.overlay {
                bytes.extend_from_slice(&overlay.tail_rows.to_le_bytes());
                bytes.extend_from_slice(&overlay.anchor.to_le_bytes());
                bytes.extend_from_slice(&overlay.count.to_le_bytes());
                bytes.extend_from_slice(&0u32.to_le_bytes());
            }
        }
        if let Some(sb) = schema_bytes {
            bytes.extend_from_slice(sb);
        } else {
            self.schema.encode(&mut bytes)?;
        }
        if bytes.len() > MAX_PAYLOAD {
            return Err(Error::Invalid(
                "schema exceeds catalog page capacity".into(),
            ));
        }
        Page::new(page, CATALOG_PAGE_KIND, bytes)
    }
    fn decode(page: &Page) -> Result<(Self, PageId, PageId)> {
        if page.kind != CATALOG_PAGE_KIND {
            return Err(Error::Corrupt("not a catalog page".into()));
        }
        let mut d = Decoder::new(&page.payload);
        let mut magic = d.take(4)?;
        if magic != b"CAT1"
            && magic != b"CAT2"
            && magic != b"CAT3"
            && magic != b"CAT4"
            && magic != b"CAT5"
            && magic != b"CAT6"
            && magic != b"CAT7"
        {
            return Err(Error::Corrupt("catalog magic".into()));
        }
        let next = d.u64()?;
        let id = d.u64()?;
        let heap_root = d.u64()?;
        let mut analytics = None;
        let mut freelist_root = 0u64;
        let append_hint = if magic == b"CAT7" {
            magic = match d.u8()? {
                b'3' => b"CAT3",
                b'4' => b"CAT4",
                b'5' => b"CAT5",
                _ => return Err(Error::Corrupt("invalid CAT7 catalog version".into())),
            };
            let flags = d.u8()?;
            if flags & !7 != 0 {
                return Err(Error::Corrupt("invalid CAT7 flags".into()));
            }
            let hint = if flags & 1 != 0 {
                let h = d.u64()?;
                if h < 2 {
                    return Err(Error::Corrupt("invalid persisted heap cursor".into()));
                }
                Some(h)
            } else {
                None
            };
            if flags & 2 != 0 {
                let manifest_root = d.u64()?;
                let next_segment_id = d.u64()?;
                let cold_live_rows = d.u64()?;
                let hot_rows = d.u64()?;
                if manifest_root == 1 || next_segment_id == 0 {
                    return Err(Error::Corrupt("invalid analytics tier metadata".into()));
                }
                analytics = Some(AnalyticsTierMeta {
                    manifest_root,
                    next_segment_id,
                    cold_live_rows,
                    hot_rows,
                });
            }
            if flags & 4 != 0 {
                freelist_root = d.u64()?;
                if freelist_root < 2 {
                    return Err(Error::Corrupt("invalid freelist root".into()));
                }
            }
            hint
        } else if magic == b"CAT6" {
            magic = match d.u8()? {
                b'3' => b"CAT3",
                b'4' => b"CAT4",
                b'5' => b"CAT5",
                _ => return Err(Error::Corrupt("invalid heap cursor catalog version".into())),
            };
            let hint = d.u64()?;
            if hint < 2 {
                return Err(Error::Corrupt("invalid persisted heap cursor".into()));
            }
            Some(hint)
        } else {
            None
        };
        if id == 0 || heap_root < 2 || next == 1 {
            return Err(Error::Corrupt("invalid catalog references".into()));
        }
        let modern = magic == b"CAT3" || magic == b"CAT4" || magic == b"CAT5";
        let revision = if modern { d.u64()? } else { 0 };
        let has_primary = if modern {
            match d.u8()? {
                0 => false,
                1 => true,
                _ => return Err(Error::Corrupt("invalid primary key flag".into())),
            }
        } else {
            magic == b"CAT2"
        };
        let primary_key = if has_primary {
            Some(PrimaryKey {
                column: d.u16()? as usize,
                anchor: d.u64()?,
            })
        } else {
            None
        };
        let column_snapshot = if modern {
            match d.u8()? {
                0 => None,
                1 => {
                    let root = d.u64()?;
                    let snapshot_revision = d.u64()?;
                    if root < 2 || snapshot_revision > revision {
                        return Err(Error::Corrupt(
                            "invalid published snapshot reference".into(),
                        ));
                    }
                    Some(PublishedSnapshot {
                        root,
                        revision: snapshot_revision,
                        boundary: if magic == b"CAT4" || magic == b"CAT5" {
                            let page = d.u64()?;
                            let slot = d.u16()?;
                            if page < 2 || d.u16()? != 0 {
                                return Err(Error::Corrupt("invalid append boundary".into()));
                            }
                            Some(opendb_row::HeapBoundary { page, slot })
                        } else {
                            None
                        },
                        overlay: if magic == b"CAT5" {
                            let tail_rows = d.u64()?;
                            let anchor = d.u64()?;
                            let count = d.u32()?;
                            if d.u32()? != 0
                                || count > MAX_OVERLAY_ROWS
                                || (anchor == 0) != (count == 0)
                                || anchor == 1
                                || tail_rows
                                    .checked_add(u64::from(count))
                                    .is_none_or(|n| n > revision - snapshot_revision)
                            {
                                return Err(Error::Corrupt(
                                    "invalid snapshot overlay metadata".into(),
                                ));
                            }
                            Some(PublishedOverlay {
                                anchor,
                                count,
                                tail_rows,
                            })
                        } else {
                            None
                        },
                    })
                }
                _ => return Err(Error::Corrupt("invalid snapshot flag".into())),
            }
        } else {
            None
        };
        if (magic == b"CAT4" || magic == b"CAT5") && column_snapshot.is_none() {
            return Err(Error::Corrupt("CAT4 requires a covered snapshot".into()));
        }
        let schema = Schema::decode(&mut d)?;
        if magic == b"CAT5" && primary_key.is_none() {
            return Err(Error::Corrupt(
                "CAT5 requires an integer primary key".into(),
            ));
        }
        if let Some(pk) = &primary_key {
            let Some(column) = schema.columns.get(pk.column) else {
                return Err(Error::Corrupt("primary key column outside schema".into()));
            };
            if pk.anchor < 2 || column.data_type != DataType::Integer || column.nullable {
                return Err(Error::Corrupt("invalid primary key schema".into()));
            }
        }
        d.finish()?;
        Ok((
            Self {
                id,
                heap_root,
                schema,
                primary_key,
                revision,
                column_snapshot,
                append_hint,
                analytics,
            },
            next,
            freelist_root,
        ))
    }
}

fn encode_schema_bytes(schema: &Schema) -> Result<std::sync::Arc<[u8]>> {
    let mut bytes = Vec::new();
    schema.encode(&mut bytes)?;
    Ok(std::sync::Arc::from(bytes))
}

#[derive(Clone, Debug)]
pub struct TableAppendCheckpoint {
    index: usize,
    freelist_root: PageId,
    append_hint: Option<PageId>,
    analytics: Option<AnalyticsTierMeta>,
    column_snapshot: Option<PublishedSnapshot>,
    revision: u64,
}

#[derive(Clone, Debug, Default)]
pub struct Catalog {
    entries: Vec<(PageId, Table, std::sync::Arc<[u8]>)>,
    freelist_root: PageId,
}
impl Catalog {
    pub fn load(store: &mut impl PageStore, root: PageId) -> Result<Self> {
        let mut entries = Vec::new();
        let mut visited = HashSet::new();
        let mut names = HashSet::new();
        let mut ids = HashSet::new();
        let mut heaps = HashSet::new();
        let mut freelist_root = 0;
        let mut current = root;
        while current != 0 {
            if !visited.insert(current) {
                return Err(Error::Corrupt("catalog cycle".into()));
            }
            let (table, next, entry_freelist) = Table::decode(&store.read_page(current)?)?;
            if entry_freelist != 0 {
                if !entries.is_empty() {
                    return Err(Error::Corrupt(
                        "freelist root outside first catalog entry".into(),
                    ));
                }
                freelist_root = entry_freelist;
            }
            if !names.insert(table.schema.name.clone())
                || !ids.insert(table.id)
                || !heaps.insert(table.heap_root)
            {
                return Err(Error::Corrupt("duplicate catalog table or heap".into()));
            }
            // Validate root kind and table ownership before exposing a table.
            opendb_row::SlottedPage::decode(&store.read_page(table.heap_root)?, table.id)?;
            let schema_bytes =
                encode_schema_bytes(&table.schema).map_err(|e| Error::Corrupt(e.to_string()))?;
            entries.push((current, table, schema_bytes));
            current = next;
        }
        Ok(Self {
            entries,
            freelist_root,
        })
    }
    pub fn table_append_checkpoint(&self, name: &str) -> Option<TableAppendCheckpoint> {
        self.entries
            .iter()
            .position(|(_, table, _)| table.schema.name == name)
            .map(|index| {
                let table = &self.entries[index].1;
                TableAppendCheckpoint {
                    index,
                    freelist_root: self.freelist_root,
                    append_hint: table.append_hint,
                    analytics: table.analytics,
                    column_snapshot: table.column_snapshot.clone(),
                    revision: table.revision,
                }
            })
    }
    pub fn restore_table_append_checkpoint(&mut self, cp: TableAppendCheckpoint) {
        self.freelist_root = cp.freelist_root;
        let table = &mut self.entries[cp.index].1;
        table.append_hint = cp.append_hint;
        table.analytics = cp.analytics;
        table.column_snapshot = cp.column_snapshot;
        table.revision = cp.revision;
    }
    pub fn freelist_root(&self) -> PageId {
        self.freelist_root
    }
    pub fn set_freelist_root(&mut self, store: &mut impl PageStore, root: PageId) -> Result<()> {
        if self.entries.is_empty() {
            return Err(Error::Invalid(
                "freelist requires at least one catalog table".into(),
            ));
        }
        if self.freelist_root == root {
            return Ok(());
        }
        self.freelist_root = root;
        let next = self.entries.get(1).map_or(0, |(page, _, _)| *page);
        let page_id = self.entries[0].0;
        let page = self.entries[0].1.encode_with_freelist_cached(
            page_id,
            next,
            root,
            &self.entries[0].2,
        )?;
        store.write_owned_page(page)?;
        Ok(())
    }
    pub fn tables(&self) -> impl Iterator<Item = &Table> {
        self.entries.iter().map(|(_, table, _)| table)
    }
    pub fn table(&self, name: &str) -> Result<&Table> {
        self.tables()
            .find(|t| t.schema.name == name)
            .ok_or_else(|| Error::Invalid(format!("unknown table {name}")))
    }
    fn replace(&mut self, store: &mut impl PageStore, index: usize, table: Table) -> Result<()> {
        let next = self.entries.get(index + 1).map_or(0, |(page, _, _)| *page);
        let freelist = if index == 0 { self.freelist_root } else { 0 };
        store.write_owned_page(table.encode_with_freelist_cached(
            self.entries[index].0,
            next,
            freelist,
            &self.entries[index].2,
        )?)?;
        self.entries[index].1 = table;
        Ok(())
    }
    pub fn update_analytics(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        heap_root: Option<PageId>,
        append_hint: Option<PageId>,
        analytics: AnalyticsTierMeta,
        revision_delta: u64,
    ) -> Result<()> {
        let index = self
            .entries
            .iter()
            .position(|(_, t, _)| t.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        let mut table = self.entries[index].1.clone();
        if let Some(root) = heap_root {
            table.heap_root = root;
        }
        table.append_hint = append_hint;
        table.analytics = Some(analytics);
        table.revision = table
            .revision
            .checked_add(revision_delta)
            .ok_or_else(|| Error::Invalid("table revision exhausted".into()))?;
        self.replace(store, index, table)
    }
    pub fn reset_table_storage(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        new_heap_root: PageId,
        new_pk_anchor: Option<PageId>,
    ) -> Result<()> {
        let index = self
            .entries
            .iter()
            .position(|(_, t, _)| t.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        let mut table = self.entries[index].1.clone();
        table.heap_root = new_heap_root;
        table.append_hint = Some(new_heap_root);
        if let Some(anchor) = new_pk_anchor
            && let Some(pk) = &mut table.primary_key
        {
            pk.anchor = anchor;
        }
        table.revision = table
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("table revision exhausted".into()))?;
        self.replace(store, index, table)
    }
    pub fn record_hot_deletions(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        count: u64,
        hint: Option<PageId>,
    ) -> Result<()> {
        let index = self
            .entries
            .iter()
            .position(|(_, t, _)| t.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        let mut table = self.entries[index].1.clone();
        if count == 0 {
            return Ok(());
        }
        table.append_hint = hint;
        if let Some(analytics) = table.analytics.as_mut() {
            analytics.hot_rows = analytics.hot_rows.saturating_sub(count);
        }
        if let Some(snapshot) = &mut table.column_snapshot {
            snapshot.boundary = None;
            snapshot.overlay = None;
        }
        table.revision = table
            .revision
            .checked_add(count)
            .ok_or_else(|| Error::Invalid("table revision exhausted".into()))?;
        self.replace(store, index, table)
    }
    /// Atomically append columns after the caller rewrites every heap row and
    /// adjusts relocated integer-index entries in the same staged transaction.
    pub fn append_columns(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        schema: Schema,
    ) -> Result<()> {
        schema.validate()?;
        let index = self
            .entries
            .iter()
            .position(|(_, t, _)| t.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        let mut table = self.entries[index].1.clone();
        if schema.name != table.schema.name
            || schema.columns.len() <= table.schema.columns.len()
            || !schema.columns.starts_with(&table.schema.columns)
        {
            return Err(Error::Invalid("schema change must append columns".into()));
        }
        if table.column_snapshot.is_some() {
            return Err(Error::Unsupported(
                "ALTER on a table with column snapshots".into(),
            ));
        }
        let schema_bytes = encode_schema_bytes(&schema)?;
        table.schema = schema;
        table.revision = table
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("table revision exhausted".into()))?;
        let next = self.entries.get(index + 1).map_or(0, |(page, _, _)| *page);
        let freelist = if index == 0 { self.freelist_root } else { 0 };
        store.write_owned_page(table.encode_with_freelist_cached(
            self.entries[index].0,
            next,
            freelist,
            &schema_bytes,
        )?)?;
        self.entries[index].1 = table;
        self.entries[index].2 = schema_bytes;
        Ok(())
    }
    pub fn drop_table(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
    ) -> Result<(Table, PageId, PageId)> {
        let index = self
            .entries
            .iter()
            .position(|(_, t, _)| t.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        let (removed_page, removed_table, _) = self.entries.remove(index);
        if self.entries.is_empty() {
            self.freelist_root = 0;
            return Ok((removed_table, removed_page, 0));
        }
        let target_idx = if index == 0 { 0 } else { index - 1 };
        let next = self
            .entries
            .get(target_idx + 1)
            .map_or(0, |(page, _, _)| *page);
        let freelist = if target_idx == 0 {
            self.freelist_root
        } else {
            0
        };
        store.write_owned_page(self.entries[target_idx].1.encode_with_freelist_cached(
            self.entries[target_idx].0,
            next,
            freelist,
            &self.entries[target_idx].2,
        )?)?;
        Ok((removed_table, removed_page, self.entries[0].0))
    }
    pub fn rename_table(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        new_name: String,
    ) -> Result<()> {
        let index = self
            .entries
            .iter()
            .position(|(_, t, _)| t.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        if self
            .entries
            .iter()
            .any(|(_, t, _)| t.schema.name == new_name && t.id != table_id)
        {
            return Err(Error::Invalid("table already exists".into()));
        }
        let mut table = self.entries[index].1.clone();
        table.schema.name = new_name;
        table.schema.validate()?;
        table.revision = table
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("table revision exhausted".into()))?;
        let schema_bytes = encode_schema_bytes(&table.schema)?;
        let next = self.entries.get(index + 1).map_or(0, |(page, _, _)| *page);
        let freelist = if index == 0 { self.freelist_root } else { 0 };
        store.write_owned_page(table.encode_with_freelist_cached(
            self.entries[index].0,
            next,
            freelist,
            &schema_bytes,
        )?)?;
        self.entries[index].1 = table;
        self.entries[index].2 = schema_bytes;
        Ok(())
    }
    pub fn rename_column(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        old_name: &str,
        new_name: String,
    ) -> Result<()> {
        let index = self
            .entries
            .iter()
            .position(|(_, t, _)| t.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        let mut table = self.entries[index].1.clone();
        if table.column_snapshot.is_some() {
            return Err(Error::Unsupported(
                "ALTER on a table with column snapshots".into(),
            ));
        }
        let col_idx = table
            .schema
            .columns
            .iter()
            .position(|c| c.name == old_name)
            .ok_or_else(|| Error::Invalid("unknown column".into()))?;
        table.schema.columns[col_idx].name = new_name;
        table.schema.validate()?;
        table.revision = table
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("table revision exhausted".into()))?;
        let schema_bytes = encode_schema_bytes(&table.schema)?;
        let next = self.entries.get(index + 1).map_or(0, |(page, _, _)| *page);
        let freelist = if index == 0 { self.freelist_root } else { 0 };
        store.write_owned_page(table.encode_with_freelist_cached(
            self.entries[index].0,
            next,
            freelist,
            &schema_bytes,
        )?)?;
        self.entries[index].1 = table;
        self.entries[index].2 = schema_bytes;
        Ok(())
    }
    pub fn replace_schema(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        schema: Schema,
        new_heap_root: PageId,
        new_pk: Option<PrimaryKey>,
    ) -> Result<()> {
        schema.validate()?;
        let index = self
            .entries
            .iter()
            .position(|(_, t, _)| t.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        let mut table = self.entries[index].1.clone();
        if table.column_snapshot.is_some() {
            return Err(Error::Unsupported(
                "ALTER on a table with column snapshots".into(),
            ));
        }
        if schema.name != table.schema.name {
            return Err(Error::Invalid(
                "schema replacement cannot rename table".into(),
            ));
        }
        if let Some(pk) = &new_pk {
            let col = schema
                .columns
                .get(pk.column)
                .ok_or_else(|| Error::Invalid("unknown primary key column".into()))?;
            if col.data_type != DataType::Integer || col.nullable {
                return Err(Error::Invalid(
                    "primary key requires a NOT NULL integer column".into(),
                ));
            }
        }
        let schema_bytes = encode_schema_bytes(&schema)?;
        table.schema = schema;
        table.heap_root = new_heap_root;
        table.append_hint = Some(new_heap_root);
        table.primary_key = new_pk;
        table.analytics = None;
        table.revision = table
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("table revision exhausted".into()))?;
        let next = self.entries.get(index + 1).map_or(0, |(page, _, _)| *page);
        let freelist = if index == 0 { self.freelist_root } else { 0 };
        store.write_owned_page(table.encode_with_freelist_cached(
            self.entries[index].0,
            next,
            freelist,
            &schema_bytes,
        )?)?;
        self.entries[index].1 = table;
        self.entries[index].2 = schema_bytes;
        Ok(())
    }
    /// Must participate in the same atomic batch as the logical row mutation.
    pub fn record_mutation(&mut self, store: &mut impl PageStore, table_id: u64) -> Result<()> {
        self.record_mutations(store, table_id, 1)
    }
    /// Publish one catalog image for a statement, preserving per-row revisions.
    pub fn record_mutations(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        count: u64,
    ) -> Result<()> {
        self.record_changes(store, table_id, count, false, None)
    }
    pub fn record_append(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        count: u64,
    ) -> Result<()> {
        self.record_changes(store, table_id, count, true, None)
    }
    pub fn record_append_with_hint(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        count: u64,
        hint: PageId,
    ) -> Result<()> {
        self.record_changes(store, table_id, count, true, Some(hint))
    }
    pub fn record_mutation_with_hint(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        hint: Option<PageId>,
    ) -> Result<()> {
        self.record_changes(store, table_id, 1, false, hint)
    }
    pub fn record_mutations_with_hint(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        count: u64,
        hint: Option<PageId>,
    ) -> Result<()> {
        self.record_changes(store, table_id, count, false, hint)
    }
    fn record_changes(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        count: u64,
        append: bool,
        hint: Option<PageId>,
    ) -> Result<()> {
        let index = self
            .entries
            .iter()
            .position(|(_, table, _)| table.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        if count == 0 {
            return Ok(());
        }
        let next = self.entries.get(index + 1).map_or(0, |(page, _, _)| *page);
        let freelist = if index == 0 { self.freelist_root } else { 0 };
        let page_id = self.entries[index].0;
        let saved_hint = self.entries[index].1.append_hint;
        let saved_analytics = self.entries[index].1.analytics;
        let saved_snapshot = self.entries[index].1.column_snapshot.clone();
        let saved_rev = self.entries[index].1.revision;
        let apply = (|| -> Result<()> {
            let table = &mut self.entries[index].1;
            table.append_hint = hint;
            if let Some(analytics) = table.analytics.as_mut()
                && append
            {
                analytics.hot_rows = analytics
                    .hot_rows
                    .checked_add(count)
                    .ok_or_else(|| Error::Invalid("hot row count exhausted".into()))?;
            }
            if !append && let Some(snapshot) = &mut table.column_snapshot {
                snapshot.boundary = None;
                snapshot.overlay = None;
            } else if append
                && let Some(overlay) = table
                    .column_snapshot
                    .as_mut()
                    .and_then(|snapshot| snapshot.overlay.as_mut())
            {
                overlay.tail_rows = overlay
                    .tail_rows
                    .checked_add(count)
                    .ok_or_else(|| Error::Invalid("tail row count exhausted".into()))?;
            }
            table.revision = table
                .revision
                .checked_add(count)
                .ok_or_else(|| Error::Invalid("table revision exhausted".into()))?;
            let page = self.entries[index].1.encode_with_freelist_cached(
                page_id,
                next,
                freelist,
                &self.entries[index].2,
            )?;
            store.write_owned_page(page)
        })();
        if let Err(err) = apply {
            let table = &mut self.entries[index].1;
            table.append_hint = saved_hint;
            table.analytics = saved_analytics;
            table.column_snapshot = saved_snapshot;
            table.revision = saved_rev;
            return Err(err);
        }
        Ok(())
    }
    pub fn publish_snapshot(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        revision: u64,
        root: PageId,
    ) -> Result<()> {
        self.publish_snapshot_with_boundary(store, table_id, revision, root, None)
    }
    pub fn publish_append_snapshot(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        revision: u64,
        root: PageId,
        boundary: opendb_row::HeapBoundary,
    ) -> Result<()> {
        self.publish_snapshot_with_boundary(store, table_id, revision, root, Some(boundary))
    }
    fn publish_snapshot_with_boundary(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        revision: u64,
        root: PageId,
        boundary: Option<opendb_row::HeapBoundary>,
    ) -> Result<()> {
        let index = self
            .entries
            .iter()
            .position(|(_, table, _)| table.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        let mut table = self.entries[index].1.clone();
        if table.revision != revision || root < 2 {
            return Err(Error::Invalid(
                "snapshot revision changed before publication".into(),
            ));
        }
        table.column_snapshot = Some(PublishedSnapshot {
            root,
            revision,
            boundary,
            overlay: if boundary.is_some() && table.primary_key.is_some() {
                Some(PublishedOverlay {
                    anchor: 0,
                    count: 0,
                    tail_rows: 0,
                })
            } else {
                None
            },
        });
        self.replace(store, index, table)
    }
    pub fn contains_page(&self, id: PageId) -> bool {
        self.entries.iter().any(|(page, _, _)| *page == id)
    }
    /// Public raw writes cannot retain a logical covered prefix.
    pub fn invalidate_snapshots(&mut self, store: &mut impl PageStore) -> Result<()> {
        for index in 0..self.entries.len() {
            if self.entries[index].1.column_snapshot.is_some()
                || self.entries[index].1.append_hint.is_some()
            {
                let mut table = self.entries[index].1.clone();
                table.append_hint = None;
                // Keep the reference so check/backup still validate damaged
                // immutable pages; advance revision to persist invalidation.
                table.revision = table
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| Error::Invalid("table revision exhausted".into()))?;
                if let Some(snapshot) = table.column_snapshot.as_mut() {
                    snapshot.boundary = None;
                    snapshot.overlay = None;
                }
                self.replace(store, index, table)?;
            }
        }
        Ok(())
    }
    pub fn record_covered_mutation(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        overlay: PublishedOverlay,
    ) -> Result<()> {
        self.record_covered_mutations(store, table_id, overlay, 1)
    }
    pub fn record_covered_mutations(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        overlay: PublishedOverlay,
        count: u64,
    ) -> Result<()> {
        let index = self
            .entries
            .iter()
            .position(|(_, table, _)| table.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        let mut table = self.entries[index].1.clone();
        let snapshot = table
            .column_snapshot
            .as_mut()
            .filter(|snapshot| snapshot.boundary.is_some() && snapshot.overlay.is_some())
            .ok_or_else(|| Error::Invalid("no overlay-capable snapshot".into()))?;
        snapshot.overlay = Some(overlay);
        table.append_hint = None;
        table.revision = table
            .revision
            .checked_add(count)
            .ok_or_else(|| Error::Invalid("table revision exhausted".into()))?;
        self.replace(store, index, table)
    }
    /// Returns the catalog root to publish. Caller must sync and publish it.
    pub fn create_table(
        &mut self,
        store: &mut impl PageStore,
        schema: Schema,
    ) -> Result<(Table, PageId)> {
        self.create_table_impl(store, schema, None)
    }
    pub fn create_table_with_primary_key(
        &mut self,
        store: &mut impl PageStore,
        schema: Schema,
        column: &str,
    ) -> Result<(Table, PageId)> {
        let index = schema
            .columns
            .iter()
            .position(|c| c.name == column)
            .ok_or_else(|| Error::Invalid("unknown primary key column".into()))?;
        if schema.columns[index].data_type != DataType::Integer || schema.columns[index].nullable {
            return Err(Error::Invalid(
                "primary key requires a NOT NULL integer column".into(),
            ));
        }
        self.create_table_impl(store, schema, Some(index))
    }
    fn create_table_impl(
        &mut self,
        store: &mut impl PageStore,
        schema: Schema,
        primary_column: Option<usize>,
    ) -> Result<(Table, PageId)> {
        schema.validate()?;
        if self.tables().any(|t| t.schema.name == schema.name) {
            return Err(Error::Invalid("table already exists".into()));
        }
        let id = self
            .tables()
            .map(|t| t.id)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("table IDs exhausted".into()))?;
        let mut table = Table {
            id,
            heap_root: 2,
            schema,
            primary_key: primary_column.map(|column| PrimaryKey { column, anchor: 2 }),
            revision: 0,
            column_snapshot: None,
            append_hint: Some(2),
            analytics: None,
        };
        let schema_bytes = encode_schema_bytes(&table.schema)?;
        table.encode_with_freelist_cached(2, 0, 0, &schema_bytes)?; // Validate capacity before allocating anything.
        table.heap_root = Heap::create(store, id)?.root;
        table.append_hint = Some(table.heap_root);
        if let Some(pk) = &mut table.primary_key {
            pk.anchor = opendb_index::BTree::create(store)?.anchor;
        }
        let catalog_page = store.allocate_page()?;
        store.write_owned_page(table.encode_with_freelist_cached(
            catalog_page,
            0,
            0,
            &schema_bytes,
        )?)?;
        if let Some((last_id, last, last_schema)) = self.entries.last() {
            let freelist = if self.entries.len() == 1 {
                self.freelist_root
            } else {
                0
            };
            store.write_owned_page(last.encode_with_freelist_cached(
                *last_id,
                catalog_page,
                freelist,
                last_schema,
            )?)?;
        }
        self.entries
            .push((catalog_page, table.clone(), schema_bytes));
        Ok((table, self.entries[0].0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cursor_wrapper_roundtrips_each_snapshot_layout_and_rejects_invalid_metadata() {
        let mut table = Table {
            id: 1,
            heap_root: 2,
            schema: Schema {
                name: "items".into(),
                columns: vec![Column {
                    name: "id".into(),
                    data_type: DataType::Integer,
                    nullable: false,
                }],
            },
            primary_key: Some(PrimaryKey {
                column: 0,
                anchor: 4,
            }),
            revision: 9,
            column_snapshot: None,
            append_hint: None,
            analytics: None,
        };
        for version in *b"345" {
            table.column_snapshot = if version == b'3' {
                None
            } else {
                Some(PublishedSnapshot {
                    root: 6,
                    revision: 8,
                    boundary: Some(opendb_row::HeapBoundary { page: 7, slot: 2 }),
                    overlay: if version == b'5' {
                        Some(PublishedOverlay {
                            anchor: 0,
                            count: 0,
                            tail_rows: 0,
                        })
                    } else {
                        None
                    },
                })
            };
            table.append_hint = None;
            let legacy = table.encode(3, 0).unwrap();
            assert_eq!(legacy.payload[3], version);
            assert_eq!(Table::decode(&legacy).unwrap().0, table);
            table.append_hint = Some(8);
            let page = table.encode(3, 0).unwrap();
            assert_eq!(&page.payload[..4], b"CAT6");
            assert_eq!(page.payload[28], version);
            assert_eq!(Table::decode(&page).unwrap().0, table);
            for (offset, value) in [(28, b'1'), (29, 1)] {
                let mut broken = page.clone();
                if offset == 29 {
                    broken.payload[29..37].fill(0);
                }
                broken.payload[offset] = value;
                assert!(Table::decode(&broken).is_err());
            }
        }
    }
    #[test]
    fn legacy_catalog_versions_decode_without_snapshot_or_revision() {
        let schema = Schema {
            name: "old".into(),
            columns: vec![Column {
                name: "id".into(),
                data_type: DataType::Integer,
                nullable: false,
            }],
        };
        for magic in [b"CAT1", b"CAT2"] {
            let mut bytes = magic.to_vec();
            for value in [0u64, 1, 2] {
                bytes.extend_from_slice(&value.to_le_bytes());
            }
            if magic == b"CAT2" {
                bytes.extend_from_slice(&0u16.to_le_bytes());
                bytes.extend_from_slice(&4u64.to_le_bytes());
            }
            schema.encode(&mut bytes).unwrap();
            let (table, next, _) =
                Table::decode(&Page::new(3, CATALOG_PAGE_KIND, bytes).unwrap()).unwrap();
            assert_eq!(table.schema, schema);
            assert_eq!(table.revision, 0);
            assert!(table.column_snapshot.is_none());
            assert_eq!(next, 0);
            assert_eq!(table.primary_key.is_some(), magic == b"CAT2");
            let (round_trip, _, _) = Table::decode(&table.encode(3, 0).unwrap()).unwrap();
            assert_eq!(round_trip, table);
        }
    }
    #[test]
    fn cat7_analytics_and_freelist_roundtrip() {
        let mut table = Table {
            id: 1,
            heap_root: 2,
            schema: Schema {
                name: "events".into(),
                columns: vec![Column {
                    name: "id".into(),
                    data_type: DataType::Integer,
                    nullable: false,
                }],
            },
            primary_key: Some(PrimaryKey {
                column: 0,
                anchor: 4,
            }),
            revision: 12,
            column_snapshot: None,
            append_hint: Some(9),
            analytics: Some(AnalyticsTierMeta {
                manifest_root: 15,
                next_segment_id: 7,
                cold_live_rows: 4096,
                hot_rows: 256,
            }),
        };
        let page = table.encode_with_freelist(3, 0, 21).unwrap();
        assert_eq!(&page.payload[..4], b"CAT7");
        let (decoded, next, freelist) = Table::decode(&page).unwrap();
        assert_eq!(decoded, table);
        assert_eq!(next, 0);
        assert_eq!(freelist, 21);
        table.analytics = None;
        let page = table.encode_with_freelist(3, 0, 21).unwrap();
        let (decoded, _, freelist) = Table::decode(&page).unwrap();
        assert_eq!(decoded, table);
        assert_eq!(freelist, 21);
    }
}
