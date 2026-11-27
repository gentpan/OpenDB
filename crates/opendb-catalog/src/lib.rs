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
        self.validate_fields(values.iter())
    }
    pub fn validate_row_refs(&self, values: &[&Value]) -> Result<()> {
        self.validate_fields(values.iter().copied())
    }
    fn validate_fields<'a>(&self, values: impl ExactSizeIterator<Item = &'a Value>) -> Result<()> {
        if values.len() != self.columns.len() {
            return Err(Error::Invalid("row column count mismatch".into()));
        }
        for (column, value) in self.columns.iter().zip(values) {
            match value.data_type() {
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Table {
    pub id: u64,
    pub heap_root: PageId,
    pub schema: Schema,
    pub primary_key: Option<PrimaryKey>,
    pub revision: u64,
    pub column_snapshot: Option<PublishedSnapshot>,
}
impl Table {
    pub fn heap(&self) -> Heap {
        Heap {
            table_id: self.id,
            root: self.heap_root,
        }
    }
    fn encode(&self, page: PageId, next: PageId) -> Result<Page> {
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
        self.schema.encode(&mut bytes)?;
        if bytes.len() > MAX_PAYLOAD {
            return Err(Error::Invalid(
                "schema exceeds catalog page capacity".into(),
            ));
        }
        Page::new(page, CATALOG_PAGE_KIND, bytes)
    }
    fn decode(page: &Page) -> Result<(Self, PageId)> {
        if page.kind != CATALOG_PAGE_KIND {
            return Err(Error::Corrupt("not a catalog page".into()));
        }
        let mut d = Decoder::new(&page.payload);
        let magic = d.take(4)?;
        if magic != b"CAT1"
            && magic != b"CAT2"
            && magic != b"CAT3"
            && magic != b"CAT4"
            && magic != b"CAT5"
        {
            return Err(Error::Corrupt("catalog magic".into()));
        }
        let next = d.u64()?;
        let id = d.u64()?;
        let heap_root = d.u64()?;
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
            },
            next,
        ))
    }
}

#[derive(Clone, Debug, Default)]
pub struct Catalog {
    entries: Vec<(PageId, Table)>,
}
impl Catalog {
    pub fn load(store: &mut impl PageStore, root: PageId) -> Result<Self> {
        let mut entries = Vec::new();
        let mut visited = HashSet::new();
        let mut names = HashSet::new();
        let mut ids = HashSet::new();
        let mut heaps = HashSet::new();
        let mut current = root;
        while current != 0 {
            if !visited.insert(current) {
                return Err(Error::Corrupt("catalog cycle".into()));
            }
            let (table, next) = Table::decode(&store.read_page(current)?)?;
            if !names.insert(table.schema.name.clone())
                || !ids.insert(table.id)
                || !heaps.insert(table.heap_root)
            {
                return Err(Error::Corrupt("duplicate catalog table or heap".into()));
            }
            // Validate root kind and table ownership before exposing a table.
            opendb_row::SlottedPage::decode(&store.read_page(table.heap_root)?, table.id)?;
            entries.push((current, table));
            current = next;
        }
        Ok(Self { entries })
    }
    pub fn tables(&self) -> impl Iterator<Item = &Table> {
        self.entries.iter().map(|(_, table)| table)
    }
    pub fn table(&self, name: &str) -> Result<&Table> {
        self.tables()
            .find(|t| t.schema.name == name)
            .ok_or_else(|| Error::Invalid(format!("unknown table {name}")))
    }
    fn replace(&mut self, store: &mut impl PageStore, index: usize, table: Table) -> Result<()> {
        let next = self.entries.get(index + 1).map_or(0, |(page, _)| *page);
        store.write_owned_page(table.encode(self.entries[index].0, next)?)?;
        self.entries[index].1 = table;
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
        self.record_changes(store, table_id, count, false)
    }
    pub fn record_append(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        count: u64,
    ) -> Result<()> {
        self.record_changes(store, table_id, count, true)
    }
    fn record_changes(
        &mut self,
        store: &mut impl PageStore,
        table_id: u64,
        count: u64,
        append: bool,
    ) -> Result<()> {
        let index = self
            .entries
            .iter()
            .position(|(_, table)| table.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        let mut table = self.entries[index].1.clone();
        if count == 0 {
            return Ok(());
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
        self.replace(store, index, table)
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
            .position(|(_, table)| table.id == table_id)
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
        self.entries.iter().any(|(page, _)| *page == id)
    }
    /// Public raw writes cannot retain a logical covered prefix.
    pub fn invalidate_snapshots(&mut self, store: &mut impl PageStore) -> Result<()> {
        for index in 0..self.entries.len() {
            if self.entries[index].1.column_snapshot.is_some() {
                let mut table = self.entries[index].1.clone();
                // Keep the reference so check/backup still validate damaged
                // immutable pages; advance revision to persist invalidation.
                table.revision = table
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| Error::Invalid("table revision exhausted".into()))?;
                table
                    .column_snapshot
                    .as_mut()
                    .expect("present snapshot")
                    .boundary = None;
                table
                    .column_snapshot
                    .as_mut()
                    .expect("present snapshot")
                    .overlay = None;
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
        let index = self
            .entries
            .iter()
            .position(|(_, table)| table.id == table_id)
            .ok_or_else(|| Error::Invalid("unknown table ID".into()))?;
        let mut table = self.entries[index].1.clone();
        let snapshot = table
            .column_snapshot
            .as_mut()
            .filter(|snapshot| snapshot.boundary.is_some() && snapshot.overlay.is_some())
            .ok_or_else(|| Error::Invalid("no overlay-capable snapshot".into()))?;
        snapshot.overlay = Some(overlay);
        table.revision = table
            .revision
            .checked_add(1)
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
        };
        table.encode(2, 0)?; // Validate capacity before allocating anything.
        table.heap_root = Heap::create(store, id)?.root;
        if let Some(pk) = &mut table.primary_key {
            pk.anchor = opendb_index::BTree::create(store)?.anchor;
        }
        let catalog_page = store.allocate_page()?;
        store.write_owned_page(table.encode(catalog_page, 0)?)?;
        if let Some((last_id, last)) = self.entries.last() {
            store.write_owned_page(last.encode(*last_id, catalog_page)?)?;
        }
        self.entries.push((catalog_page, table.clone()));
        Ok((table, self.entries[0].0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
            let (table, next) =
                Table::decode(&Page::new(3, CATALOG_PAGE_KIND, bytes).unwrap()).unwrap();
            assert_eq!(table.schema, schema);
            assert_eq!(table.revision, 0);
            assert!(table.column_snapshot.is_none());
            assert_eq!(next, 0);
            assert_eq!(table.primary_key.is_some(), magic == b"CAT2");
            let (round_trip, _) = Table::decode(&table.encode(3, 0).unwrap()).unwrap();
            assert_eq!(round_trip, table);
        }
    }
}
