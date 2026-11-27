use crate::{ColumnBatch, ColumnSegment, MAX_BATCH_ROWS};
use opendb_common::{Decoder, Error, PageId, Result};
use opendb_storage::{MAX_PAYLOAD, Page, PageStore};
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

pub const SNAPSHOT_MANIFEST_KIND: u16 = 8;
const HEADER_SIZE: usize = 48;
const ENTRY_SIZE: usize = 16;
const ENTRIES_PER_PAGE: usize = (MAX_PAYLOAD - HEADER_SIZE) / ENTRY_SIZE;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentRef {
    pub segment: ColumnSegment,
    pub rows: u32,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColumnSnapshot {
    pub root: PageId,
    pub table_id: u64,
    pub revision: u64,
}

impl ColumnSnapshot {
    /// Creates an immutable segment list; the caller atomically publishes root in Catalog.
    pub fn create(
        store: &mut impl PageStore,
        table_id: u64,
        revision: u64,
        entries: &[SegmentRef],
    ) -> Result<Self> {
        if table_id == 0 {
            return Err(Error::Invalid("snapshot table ID must be nonzero".into()));
        }
        let mut seen = HashSet::new();
        let mut total = 0u64;
        for entry in entries {
            if entry.segment.table_id != table_id
                || entry.segment.anchor < 2
                || entry.rows == 0
                || entry.rows as usize > MAX_BATCH_ROWS
                || !seen.insert(entry.segment.anchor)
            {
                return Err(Error::Invalid("invalid snapshot segment reference".into()));
            }
            total = total
                .checked_add(u64::from(entry.rows))
                .ok_or_else(|| Error::Invalid("snapshot row count overflow".into()))?;
        }
        let count = entries.len().div_ceil(ENTRIES_PER_PAGE).max(1);
        let mut pages = Vec::new();
        for _ in 0..count {
            pages.push(store.allocate_page()?);
        }
        let snapshot = Self {
            root: pages[0],
            table_id,
            revision,
        };
        for (index, id) in pages.iter().enumerate() {
            let start = index * ENTRIES_PER_PAGE;
            let end = (start + ENTRIES_PER_PAGE).min(entries.len());
            let mut bytes = b"CSP1".to_vec();
            for value in [
                snapshot.root,
                table_id,
                revision,
                total,
                pages.get(index + 1).copied().unwrap_or(0),
            ] {
                bytes.extend_from_slice(&value.to_le_bytes());
            }
            bytes.extend_from_slice(&((end - start) as u16).to_le_bytes());
            bytes.extend_from_slice(&0u16.to_le_bytes());
            for entry in &entries[start..end] {
                bytes.extend_from_slice(&entry.segment.anchor.to_le_bytes());
                bytes.extend_from_slice(&entry.rows.to_le_bytes());
                bytes.extend_from_slice(&0u32.to_le_bytes());
            }
            store.write_page(&Page::new(*id, SNAPSHOT_MANIFEST_KIND, bytes)?)?;
        }
        Ok(snapshot)
    }
    pub fn cursor(&self) -> SnapshotCursor {
        SnapshotCursor {
            snapshot: *self,
            next: self.root,
            entries: VecDeque::new(),
            manifests: HashSet::new(),
            segments: HashSet::new(),
            total: None,
            observed: 0,
            failed: false,
            finished: false,
        }
    }
    /// Validates the complete manifest chain without decoding segment data.
    /// Callers reusing data must separately validate/load each referenced segment.
    pub fn references(&self, store: &mut impl PageStore) -> Result<Vec<SegmentRef>> {
        let mut cursor = self.cursor();
        let mut entries = Vec::new();
        while let Some(entry) = cursor.next_reference(store)? {
            entries.push(entry);
        }
        Ok(entries)
    }
}

pub struct SnapshotCursor {
    snapshot: ColumnSnapshot,
    next: PageId,
    entries: VecDeque<SegmentRef>,
    manifests: HashSet<PageId>,
    segments: HashSet<PageId>,
    total: Option<u64>,
    observed: u64,
    failed: bool,
    finished: bool,
}
impl SnapshotCursor {
    pub fn next_batch(&mut self, store: &mut impl PageStore) -> Result<Option<ColumnBatch>> {
        Ok(self
            .next_batch_with(store, |store, segment| Ok(Arc::new(segment.load(store)?)))?
            .map(Arc::unwrap_or_clone))
    }
    /// Uses a caller-owned immutable decoded-data cache. The loader must return
    /// a fully validated segment for the supplied identity and stable view.
    pub fn next_batch_with<S: PageStore>(
        &mut self,
        store: &mut S,
        load: impl FnMut(&mut S, ColumnSegment) -> Result<Arc<ColumnBatch>>,
    ) -> Result<Option<Arc<ColumnBatch>>> {
        if self.failed {
            return Err(Error::Invalid("snapshot cursor previously failed".into()));
        }
        if self.finished {
            return Ok(None);
        }
        let result = self.next_inner(store, load);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn next_inner<S: PageStore>(
        &mut self,
        store: &mut S,
        mut load: impl FnMut(&mut S, ColumnSegment) -> Result<Arc<ColumnBatch>>,
    ) -> Result<Option<Arc<ColumnBatch>>> {
        let Some(entry) = self.next_reference(store)? else {
            return Ok(None);
        };
        let batch = load(store, entry.segment)?;
        if batch.row_count() != entry.rows as usize {
            return Err(Error::Corrupt("snapshot/segment row count mismatch".into()));
        }
        Ok(Some(batch))
    }
    fn next_reference(&mut self, store: &mut impl PageStore) -> Result<Option<SegmentRef>> {
        loop {
            if let Some(entry) = self.entries.pop_front() {
                if !self.segments.insert(entry.segment.anchor) {
                    return Err(Error::Corrupt("duplicate snapshot segment".into()));
                }
                self.observed = self
                    .observed
                    .checked_add(u64::from(entry.rows))
                    .filter(|n| *n <= self.total.unwrap_or(0))
                    .ok_or_else(|| Error::Corrupt("snapshot exceeds declared row count".into()))?;
                return Ok(Some(entry));
            }
            if self.next == 0 {
                if self.total != Some(self.observed) {
                    return Err(Error::Corrupt("snapshot row count incomplete".into()));
                }
                self.finished = true;
                return Ok(None);
            }
            let id = self.next;
            if !self.manifests.insert(id) {
                return Err(Error::Corrupt("snapshot manifest cycle".into()));
            }
            let page = store.read_page(id)?;
            if page.kind != SNAPSHOT_MANIFEST_KIND {
                return Err(Error::Corrupt("not a snapshot manifest".into()));
            }
            let mut d = Decoder::new(&page.payload);
            if d.take(4)? != b"CSP1"
                || d.u64()? != self.snapshot.root
                || d.u64()? != self.snapshot.table_id
                || d.u64()? != self.snapshot.revision
            {
                return Err(Error::Corrupt(
                    "snapshot identity or revision mismatch".into(),
                ));
            }
            let total = d.u64()?;
            if self.total.is_some_and(|previous| previous != total) {
                return Err(Error::Corrupt(
                    "snapshot row total changed across manifests".into(),
                ));
            }
            self.total = Some(total);
            self.next = d.u64()?;
            let count = d.u16()? as usize;
            if count > ENTRIES_PER_PAGE
                || d.u16()? != 0
                || self.next == 1
                || (self.next != 0 && count != ENTRIES_PER_PAGE)
                || (count == 0 && (total != 0 || id != self.snapshot.root || self.next != 0))
            {
                return Err(Error::Corrupt("snapshot manifest dimensions".into()));
            }
            for _ in 0..count {
                let anchor = d.u64()?;
                let rows = d.u32()?;
                if anchor < 2 || rows == 0 || rows as usize > MAX_BATCH_ROWS || d.u32()? != 0 {
                    return Err(Error::Corrupt("invalid snapshot segment entry".into()));
                }
                self.entries.push_back(SegmentRef {
                    segment: ColumnSegment {
                        anchor,
                        table_id: self.snapshot.table_id,
                    },
                    rows,
                });
            }
            d.finish()?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendb_common::{DataType, Value};
    use std::collections::BTreeMap;
    struct Memory {
        pages: BTreeMap<PageId, Page>,
        next: PageId,
    }
    impl Memory {
        fn new() -> Self {
            Self {
                pages: BTreeMap::new(),
                next: 2,
            }
        }
    }
    impl PageStore for Memory {
        fn allocate_page(&mut self) -> Result<PageId> {
            let id = self.next;
            self.next += 1;
            self.pages.insert(id, Page::new(id, 0, vec![])?);
            Ok(id)
        }
        fn read_page(&mut self, id: PageId) -> Result<Page> {
            self.pages
                .get(&id)
                .cloned()
                .ok_or_else(|| Error::Corrupt("missing test page".into()))
        }
        fn write_page(&mut self, page: &Page) -> Result<()> {
            self.pages.insert(page.id, page.clone());
            Ok(())
        }
        fn sync(&mut self) -> Result<()> {
            Ok(())
        }
    }
    #[test]
    fn chained_manifests_preserve_segment_order_and_detect_cycles() {
        let mut store = Memory::new();
        let mut entries = Vec::new();
        for value in 0..ENTRIES_PER_PAGE + 3 {
            let batch =
                ColumnBatch::from_rows(&[DataType::Integer], &[vec![Value::Integer(value as i64)]])
                    .unwrap();
            entries.push(SegmentRef {
                segment: ColumnSegment::create(&mut store, 1, &batch).unwrap(),
                rows: 1,
            });
        }
        let snapshot = ColumnSnapshot::create(&mut store, 1, 42, &entries).unwrap();
        let mut cursor = snapshot.cursor();
        for value in 0..entries.len() {
            assert_eq!(
                cursor
                    .next_batch(&mut store)
                    .unwrap()
                    .unwrap()
                    .row(0)
                    .unwrap(),
                vec![Value::Integer(value as i64)]
            );
        }
        assert!(cursor.next_batch(&mut store).unwrap().is_none());
        assert!(cursor.next_batch(&mut store).unwrap().is_none());
        let mut root = store.read_page(snapshot.root).unwrap();
        root.payload[36..44].copy_from_slice(&snapshot.root.to_le_bytes());
        store.write_page(&root).unwrap();
        let mut cursor = snapshot.cursor();
        for _ in 0..ENTRIES_PER_PAGE {
            cursor.next_batch(&mut store).unwrap();
        }
        assert!(cursor.next_batch(&mut store).is_err());
        assert!(cursor.next_batch(&mut store).is_err());
    }
    #[test]
    fn empty_snapshot_and_duplicate_segment_input() {
        let mut store = Memory::new();
        let empty = ColumnSnapshot::create(&mut store, 1, 0, &[]).unwrap();
        assert!(empty.cursor().next_batch(&mut store).unwrap().is_none());
        let batch =
            ColumnBatch::from_rows(&[DataType::Integer], &[vec![Value::Integer(1)]]).unwrap();
        let entry = SegmentRef {
            segment: ColumnSegment::create(&mut store, 1, &batch).unwrap(),
            rows: 1,
        };
        let before = store.next;
        assert!(ColumnSnapshot::create(&mut store, 1, 1, &[entry, entry]).is_err());
        assert_eq!(store.next, before);
    }
}
