//! Slotted heap pages. Stable IDs with generations prevent deleted-slot aliasing.
use opendb_common::{Decoder, Error, PageId, Result};
use opendb_storage::{MAX_PAYLOAD, Page, PageStore};
use std::collections::HashSet;

mod overflow;
pub use overflow::{MAX_LOGICAL_RECORD, OVERFLOW_PAGE_KIND};

pub const HEAP_PAGE_KIND: u16 = 1;
const HEADER: usize = 32;
const SLOT: usize = 12;
pub const MAX_RECORD_SIZE: usize = MAX_PAYLOAD - HEADER - SLOT;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RecordId {
    pub page: PageId,
    pub slot: u16,
    pub generation: u32,
}
/// Physical exclusive boundary, including deleted slots and empty tail pages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeapBoundary {
    pub page: PageId,
    pub slot: u16,
}

#[derive(Clone, Debug)]
struct Slot {
    generation: u32,
    value: Option<Vec<u8>>,
}

#[derive(Clone, Debug)]
pub struct SlottedPage {
    pub table_id: u64,
    pub next: PageId,
    slots: Vec<Slot>,
}

// Validate the complete canonical page without allocating a buffer for every
// record. Readers and appenders can then use the original bytes directly.
struct Layout {
    next: PageId,
    count: usize,
    end: usize,
    reusable: bool,
}
fn u16_at(bytes: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(
        bytes[offset..offset + 2]
            .try_into()
            .expect("validated offset"),
    )
}
fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(
        bytes[offset..offset + 4]
            .try_into()
            .expect("validated offset"),
    )
}
fn layout(page: &Page, table_id: u64) -> Result<Layout> {
    if page.kind != HEAP_PAGE_KIND || page.payload.len() != MAX_PAYLOAD {
        return Err(Error::Corrupt("not a heap page".into()));
    }
    let bytes = &page.payload;
    let mut d = Decoder::new(&bytes[..HEADER]);
    if d.take(4)? != b"HEP1" || d.u64()? != table_id {
        return Err(Error::Corrupt("heap magic or table mismatch".into()));
    }
    let next = d.u64()?;
    let count = d.u16()? as usize;
    if d.take(10)?.iter().any(|b| *b != 0) || HEADER + count * SLOT > MAX_PAYLOAD || next == 1 {
        return Err(Error::Corrupt("invalid heap header".into()));
    }
    let mut end = MAX_PAYLOAD;
    let mut reusable = false;
    for index in 0..count {
        let start = HEADER + index * SLOT;
        let offset = u16_at(bytes, start) as usize;
        let len = u16_at(bytes, start + 2) as usize;
        let generation = u32_at(bytes, start + 4);
        let state = bytes[start + 8];
        if generation == 0 || state > 1 || bytes[start + 9..start + SLOT].iter().any(|b| *b != 0) {
            return Err(Error::Corrupt("invalid slot metadata".into()));
        }
        if state == 1 {
            end = end
                .checked_sub(len)
                .ok_or_else(|| Error::Corrupt("slot length overflow".into()))?;
            if offset != end || offset < HEADER + count * SLOT {
                return Err(Error::Corrupt("overlapping or noncanonical slot".into()));
            }
        } else {
            if offset != 0 || len != 0 {
                return Err(Error::Corrupt("deleted slot has payload".into()));
            }
            reusable |= generation < u32::MAX;
        }
    }
    if bytes[HEADER + count * SLOT..end].iter().any(|b| *b != 0) {
        return Err(Error::Corrupt("nonzero heap free space".into()));
    }
    Ok(Layout {
        next,
        count,
        end,
        reusable,
    })
}

// Only called with a fully validated canonical layout and no slot reuse.
fn append_batch_to_page<T: AsRef<[u8]>>(
    page: &mut Page,
    info: &mut Layout,
    values: &[T],
    records: &mut Vec<RecordId>,
) -> bool {
    let before = records.len();
    while let Some(value) = values.get(records.len()) {
        let value = value.as_ref();
        if value.len() + SLOT > info.end - HEADER - info.count * SLOT {
            break;
        }
        info.end -= value.len();
        let slot = HEADER + info.count * SLOT;
        page.payload[slot..slot + 2].copy_from_slice(&(info.end as u16).to_le_bytes());
        page.payload[slot + 2..slot + 4].copy_from_slice(&(value.len() as u16).to_le_bytes());
        page.payload[slot + 4..slot + 8].copy_from_slice(&1u32.to_le_bytes());
        page.payload[slot + 8] = 1;
        page.payload[info.end..info.end + value.len()].copy_from_slice(value);
        records.push(RecordId {
            page: page.id,
            slot: info.count as u16,
            generation: 1,
        });
        info.count += 1;
    }
    if records.len() == before {
        return false;
    }
    page.payload[20..22].copy_from_slice(&(info.count as u16).to_le_bytes());
    true
}

impl SlottedPage {
    pub fn new(table_id: u64) -> Self {
        Self {
            table_id,
            next: 0,
            slots: Vec::new(),
        }
    }
    pub fn free_bytes(&self) -> usize {
        MAX_PAYLOAD
            - HEADER
            - self.slots.len() * SLOT
            - self
                .slots
                .iter()
                .filter_map(|s| s.value.as_ref())
                .map(Vec::len)
                .sum::<usize>()
    }
    pub fn insert(&mut self, value: &[u8]) -> Result<Option<(u16, u32)>> {
        if value.len() > MAX_RECORD_SIZE {
            return Err(Error::Invalid("record exceeds single-page limit".into()));
        }
        let reusable = self
            .slots
            .iter()
            .position(|s| s.value.is_none() && s.generation < u32::MAX);
        if value.len() + if reusable.is_some() { 0 } else { SLOT } > self.free_bytes() {
            return Ok(None);
        }
        let slot = if let Some(slot) = reusable {
            self.slots[slot].generation += 1;
            self.slots[slot].value = Some(value.to_vec());
            slot
        } else {
            self.slots.push(Slot {
                generation: 1,
                value: Some(value.to_vec()),
            });
            self.slots.len() - 1
        };
        Ok(Some((slot as u16, self.slots[slot].generation)))
    }
    pub fn get(&self, slot: u16, generation: u32) -> Option<&[u8]> {
        self.slots
            .get(slot as usize)
            .filter(|s| s.generation == generation)?
            .value
            .as_deref()
    }
    pub fn delete(&mut self, slot: u16, generation: u32) -> bool {
        if let Some(s) = self.slots.get_mut(slot as usize)
            && s.generation == generation
            && s.value.is_some()
        {
            s.value = None;
            return true;
        }
        false
    }
    pub fn update(&mut self, slot: u16, generation: u32, value: &[u8]) -> Result<()> {
        let old = self
            .get(slot, generation)
            .ok_or_else(|| Error::Invalid("stale or missing record ID".into()))?
            .len();
        if value.len() > old + self.free_bytes() {
            return Err(Error::Invalid("record growth exceeds page capacity".into()));
        }
        self.slots[slot as usize].value = Some(value.to_vec());
        Ok(())
    }
    pub fn encode(&self, id: PageId) -> Result<Page> {
        let mut bytes = vec![0; MAX_PAYLOAD];
        bytes[..4].copy_from_slice(b"HEP1");
        bytes[4..12].copy_from_slice(&self.table_id.to_le_bytes());
        bytes[12..20].copy_from_slice(&self.next.to_le_bytes());
        bytes[20..22].copy_from_slice(&(self.slots.len() as u16).to_le_bytes());
        let mut end = MAX_PAYLOAD;
        for (index, slot) in self.slots.iter().enumerate() {
            let start = HEADER + index * SLOT;
            bytes[start + 4..start + 8].copy_from_slice(&slot.generation.to_le_bytes());
            if let Some(value) = &slot.value {
                end -= value.len();
                bytes[end..end + value.len()].copy_from_slice(value);
                bytes[start..start + 2].copy_from_slice(&(end as u16).to_le_bytes());
                bytes[start + 2..start + 4].copy_from_slice(&(value.len() as u16).to_le_bytes());
                bytes[start + 8] = 1;
            }
        }
        Page::new(id, HEAP_PAGE_KIND, bytes)
    }
    pub fn decode(page: &Page, table_id: u64) -> Result<Self> {
        let layout = layout(page, table_id)?;
        let bytes = &page.payload;
        let mut slots = Vec::with_capacity(layout.count);
        for index in 0..layout.count {
            let start = HEADER + index * SLOT;
            let offset = u16_at(bytes, start) as usize;
            let len = u16_at(bytes, start + 2) as usize;
            let generation = u32_at(bytes, start + 4);
            let value = if bytes[start + 8] == 1 {
                Some(bytes[offset..offset + len].to_vec())
            } else {
                None
            };
            slots.push(Slot { generation, value });
        }
        Ok(Self {
            table_id,
            next: layout.next,
            slots,
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Heap {
    pub table_id: u64,
    pub root: PageId,
}
impl Heap {
    pub fn create(store: &mut impl PageStore, table_id: u64) -> Result<Self> {
        let root = store.allocate_page()?;
        store.write_owned_page(SlottedPage::new(table_id).encode(root)?)?;
        Ok(Self { table_id, root })
    }
    fn load(&self, store: &mut impl PageStore, id: PageId) -> Result<SlottedPage> {
        SlottedPage::decode(&store.read_page(id)?, self.table_id)
    }
    /// Advisory in-memory location. Ownership and capacity are always revalidated.
    /// Callers may point directly at reclaimed Heap pages after deletion/shrink.
    /// None starts at the root; owner, CRC, capacity and links remain checked.
    pub fn insert_with_hint(
        &self,
        store: &mut impl PageStore,
        value: &[u8],
        hint: Option<PageId>,
    ) -> Result<RecordId> {
        let value = overflow::store_value(store, self.table_id, value)?;
        self.insert_with_hint_stored(store, &value, hint)
    }
    fn insert_with_hint_stored(
        &self,
        store: &mut impl PageStore,
        value: &[u8],
        hint: Option<PageId>,
    ) -> Result<RecordId> {
        if value.len() > MAX_RECORD_SIZE {
            return Err(Error::Invalid("record exceeds single-page limit".into()));
        }
        // An advisory cursor already skips earlier free slots. Keep moving
        // forward when a larger record outgrows its current page instead of
        // rescanning the entire prefix for every change in record size.
        self.insert_stored_from(store, value, hint.unwrap_or(self.root))
    }
    /// Fill each validated append page before publishing its next image.
    /// Tombstone reuse and page transitions retain the scalar insertion rules.
    /// The caller supplies the statement-atomic PageStore overlay.
    pub fn insert_batch_with_hint(
        &self,
        store: &mut impl PageStore,
        values: &[Vec<u8>],
        hint: Option<PageId>,
    ) -> Result<Vec<RecordId>> {
        self.insert_batch_mode(store, values, hint, None)
    }
    pub fn insert_batch_slices_with_hint(
        &self,
        store: &mut impl PageStore,
        values: &[&[u8]],
        hint: Option<PageId>,
    ) -> Result<Vec<RecordId>> {
        self.insert_batch_mode(store, values, hint, None)
    }
    pub fn append_batch_after(
        &self,
        store: &mut impl PageStore,
        values: &[Vec<u8>],
        hint: Option<PageId>,
        boundary: HeapBoundary,
    ) -> Result<Vec<RecordId>> {
        self.insert_batch_mode(store, values, hint, Some(boundary))
    }
    fn insert_batch_mode<T: AsRef<[u8]>>(
        &self,
        store: &mut impl PageStore,
        values: &[T],
        hint: Option<PageId>,
        boundary: Option<HeapBoundary>,
    ) -> Result<Vec<RecordId>> {
        let stored = values
            .iter()
            .map(|v| overflow::store_value(store, self.table_id, v.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        self.insert_batch_stored(store, &stored, hint, boundary)
    }
    fn insert_batch_stored(
        &self,
        store: &mut impl PageStore,
        values: &[std::borrow::Cow<'_, [u8]>],
        mut hint: Option<PageId>,
        boundary: Option<HeapBoundary>,
    ) -> Result<Vec<RecordId>> {
        let mut records = Vec::with_capacity(values.len());
        let mut tail_probe = hint;
        while records.len() < values.len() {
            // Probe the incoming hint only once. Once filled, the remaining
            // values need the existing scalar transition, not another probe.
            // On the advisory tail, validate the full page once and publish one
            // final image for all fitting rows. Tombstone reuse and transitions
            // retain the existing scalar fallback.
            if let Some(id) = tail_probe.take() {
                let mut page = store.read_page(id)?;
                let mut info = layout(&page, self.table_id)?;
                if let Some(boundary) = boundary
                    && info.next == 0
                    && id == boundary.page
                    && boundary.slot as usize > info.count
                {
                    return Err(Error::Corrupt("append boundary slot outside page".into()));
                }
                if info.next == 0
                    && (!info.reusable || boundary.is_some())
                    && append_batch_to_page(&mut page, &mut info, values, &mut records)
                {
                    store.write_owned_page(page)?;
                    continue;
                }
            }
            let first = if let Some(boundary) = boundary {
                self.append_after_stored(store, &values[records.len()], hint, boundary)?
            } else {
                self.insert_with_hint_stored(store, &values[records.len()], hint)?
            };
            records.push(first);
            hint = Some(first.page);
            let mut page = store.read_page(first.page)?;
            let mut info = layout(&page, self.table_id)?;
            // Reuse changes canonical packing and slot generations.
            if info.reusable && boundary.is_none() {
                continue;
            }
            if append_batch_to_page(&mut page, &mut info, values, &mut records) {
                store.write_owned_page(page)?;
            }
        }
        Ok(records)
    }
    /// Append a new slot at the true tail, never reuse a prefix tombstone.
    /// The caller validates the persisted boundary before exposing a read view.
    pub fn append_after(
        &self,
        store: &mut impl PageStore,
        value: &[u8],
        hint: Option<PageId>,
        boundary: HeapBoundary,
    ) -> Result<RecordId> {
        let value = overflow::store_value(store, self.table_id, value)?;
        self.append_after_stored(store, &value, hint, boundary)
    }
    fn append_after_stored(
        &self,
        store: &mut impl PageStore,
        value: &[u8],
        hint: Option<PageId>,
        boundary: HeapBoundary,
    ) -> Result<RecordId> {
        if value.len() > MAX_RECORD_SIZE {
            return Err(Error::Invalid("record exceeds single-page limit".into()));
        }
        let mut id = boundary.page;
        if let Some(hint) = hint {
            let page = store.read_page(hint)?;
            if layout(&page, self.table_id)?.next == 0 {
                id = hint;
            }
        }
        let mut visited = HashSet::new();
        loop {
            if !visited.insert(id) {
                return Err(Error::Corrupt("heap page cycle".into()));
            }
            let mut page = store.read_page(id)?;
            let info = layout(&page, self.table_id)?;
            if id == boundary.page && boundary.slot as usize > info.count {
                return Err(Error::Corrupt("append boundary slot outside page".into()));
            }
            if info.next != 0 {
                id = info.next;
                continue;
            }
            if value.len() + SLOT <= info.end - HEADER - info.count * SLOT {
                let end = info.end - value.len();
                let slot = HEADER + info.count * SLOT;
                page.payload[20..22].copy_from_slice(&((info.count + 1) as u16).to_le_bytes());
                page.payload[slot..slot + 2].copy_from_slice(&(end as u16).to_le_bytes());
                page.payload[slot + 2..slot + 4]
                    .copy_from_slice(&(value.len() as u16).to_le_bytes());
                page.payload[slot + 4..slot + 8].copy_from_slice(&1u32.to_le_bytes());
                page.payload[slot + 8] = 1;
                page.payload[end..end + value.len()].copy_from_slice(value);
                store.write_owned_page(page)?;
                return Ok(RecordId {
                    page: id,
                    slot: info.count as u16,
                    generation: 1,
                });
            }
            let next = store.allocate_page()?;
            let mut fresh = SlottedPage::new(self.table_id);
            let (slot, generation) = fresh.insert(value)?.expect("validated record size");
            store.write_owned_page(fresh.encode(next)?)?;
            page.payload[12..20].copy_from_slice(&next.to_le_bytes());
            store.write_owned_page(page)?;
            return Ok(RecordId {
                page: next,
                slot,
                generation,
            });
        }
    }
    fn try_insert(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        value: &[u8],
    ) -> Result<(Option<RecordId>, PageId)> {
        let mut page = store.read_page(id)?;
        let info = layout(&page, self.table_id)?;
        if info.reusable {
            // Filling an earlier slot changes canonical packing. Keep the owned
            // mutation path for tombstones, including generation exhaustion.
            let mut decoded = SlottedPage::decode(&page, self.table_id)?;
            if let Some((slot, generation)) = decoded.insert(value)? {
                store.write_owned_page(decoded.encode(id)?)?;
                return Ok((
                    Some(RecordId {
                        page: id,
                        slot,
                        generation,
                    }),
                    info.next,
                ));
            }
        } else if value.len() + SLOT <= info.end - HEADER - info.count * SLOT {
            let end = info.end - value.len();
            let slot = HEADER + info.count * SLOT;
            page.payload[20..22].copy_from_slice(&((info.count + 1) as u16).to_le_bytes());
            page.payload[slot..slot + 2].copy_from_slice(&(end as u16).to_le_bytes());
            page.payload[slot + 2..slot + 4].copy_from_slice(&(value.len() as u16).to_le_bytes());
            page.payload[slot + 4..slot + 8].copy_from_slice(&1u32.to_le_bytes());
            page.payload[slot + 8] = 1;
            page.payload[end..end + value.len()].copy_from_slice(value);
            store.write_owned_page(page)?;
            return Ok((
                Some(RecordId {
                    page: id,
                    slot: info.count as u16,
                    generation: 1,
                }),
                info.next,
            ));
        }
        if info.next != 0 {
            return Ok((None, info.next));
        }
        let next = store.allocate_page()?;
        let mut fresh = SlottedPage::new(self.table_id);
        let (slot, generation) = fresh.insert(value)?.expect("record fits an empty page");
        store.write_owned_page(fresh.encode(next)?)?;
        page.payload[12..20].copy_from_slice(&next.to_le_bytes());
        store.write_owned_page(page)?;
        Ok((
            Some(RecordId {
                page: next,
                slot,
                generation,
            }),
            next,
        ))
    }
    pub fn insert(&self, store: &mut impl PageStore, value: &[u8]) -> Result<RecordId> {
        let value = overflow::store_value(store, self.table_id, value)?;
        self.insert_stored(store, &value)
    }
    fn insert_stored(&self, store: &mut impl PageStore, value: &[u8]) -> Result<RecordId> {
        self.insert_stored_from(store, value, self.root)
    }
    fn insert_stored_from(
        &self,
        store: &mut impl PageStore,
        value: &[u8],
        start: PageId,
    ) -> Result<RecordId> {
        if value.len() > MAX_RECORD_SIZE {
            return Err(Error::Invalid("record exceeds single-page limit".into()));
        }
        let mut id = start;
        let mut visited = HashSet::new();
        loop {
            if !visited.insert(id) {
                return Err(Error::Corrupt("heap page cycle".into()));
            }
            let (record, next) = self.try_insert(store, id, value)?;
            if let Some(record) = record {
                return Ok(record);
            }
            id = next;
        }
    }
    pub fn get(&self, store: &mut impl PageStore, id: RecordId) -> Result<Option<Vec<u8>>> {
        self.with_record(store, id, |bytes| Ok(bytes.to_vec()))
    }
    /// Validate the entire heap page, then borrow one live record only for the
    /// callback. No reference can escape the owned page; stale IDs never call it.
    pub fn with_record<R>(
        &self,
        store: &mut impl PageStore,
        id: RecordId,
        visitor: impl FnOnce(&[u8]) -> Result<R>,
    ) -> Result<Option<R>> {
        let mut visitor = Some(visitor);
        let raw = store.with_page(id.page, |page| {
            let info = layout(page, self.table_id)?;
            if id.slot as usize >= info.count {
                return Ok(None);
            }
            let start = HEADER + id.slot as usize * SLOT;
            if page.payload[start + 8] == 0 || u32_at(&page.payload, start + 4) != id.generation {
                return Ok(None);
            }
            let offset = u16_at(&page.payload, start) as usize;
            let len = u16_at(&page.payload, start + 2) as usize;
            let bytes = &page.payload[offset..offset + len];
            if bytes.starts_with(b"OVR1") {
                Ok(Some(Err(bytes.to_vec())))
            } else {
                visitor.take().expect("one visitor")(bytes).map(|r| Some(Ok(r)))
            }
        })?;
        match raw {
            None => Ok(None),
            Some(Ok(r)) => Ok(Some(r)),
            Some(Err(bytes)) => visitor.take().expect("one visitor")(&overflow::load_value(
                store,
                self.table_id,
                &bytes,
            )?)
            .map(Some),
        }
    }
    /// A covered ID cannot have been reused: a missing generation is corruption,
    /// while a tombstone with the original generation represents a deletion.
    pub fn get_covered(&self, store: &mut impl PageStore, id: RecordId) -> Result<Option<Vec<u8>>> {
        let raw = store.with_page(id.page, |page| {
            Ok(Self::covered_record(page, &layout(page, self.table_id)?, id)?.map(<[u8]>::to_vec))
        })?;
        raw.map(|b| overflow::load_value(store, self.table_id, &b).map(|v| v.into_owned()))
            .transpose()
    }
    /// Visit covered records in input order. Adjacent IDs on the same heap page
    /// share page validation, and the encoded bytes are borrowed for the callback.
    pub fn visit_covered(
        &self,
        store: &mut impl PageStore,
        ids: &[RecordId],
        mut visit: impl FnMut(Option<&[u8]>) -> Result<()>,
    ) -> Result<()> {
        for &id in ids {
            let bytes = self.get_covered(store, id)?;
            visit(bytes.as_deref())?;
        }
        Ok(())
    }
    fn covered_record<'a>(page: &'a Page, info: &Layout, id: RecordId) -> Result<Option<&'a [u8]>> {
        let start = HEADER + id.slot as usize * SLOT;
        if id.slot as usize >= info.count || u32_at(&page.payload, start + 4) != id.generation {
            return Err(Error::Corrupt(
                "covered record ID was reused or is outside page".into(),
            ));
        }
        if page.payload[start + 8] == 0 {
            return Ok(None);
        }
        let offset = u16_at(&page.payload, start) as usize;
        let len = u16_at(&page.payload, start + 2) as usize;
        Ok(Some(&page.payload[offset..offset + len]))
    }
    pub fn update(&self, store: &mut impl PageStore, id: RecordId, value: &[u8]) -> Result<()> {
        self.update_returning_freed(store, id, value).map(|_| ())
    }
    /// Replace a heap record, returning any previous overflow page IDs freed by this update.
    pub fn update_returning_freed(
        &self,
        store: &mut impl PageStore,
        id: RecordId,
        value: &[u8],
    ) -> Result<Vec<PageId>> {
        if value.len() > MAX_LOGICAL_RECORD {
            return Err(Error::Invalid("record exceeds 8 MiB logical limit".into()));
        }
        let mut raw = store.read_page(id.page)?;
        let info = layout(&raw, self.table_id)?;
        if id.slot as usize >= info.count {
            return Err(Error::Invalid("stale or missing record ID".into()));
        }
        let start = HEADER + id.slot as usize * SLOT;
        if raw.payload[start + 8] == 0 || u32_at(&raw.payload, start + 4) != id.generation {
            return Err(Error::Invalid("stale or missing record ID".into()));
        }
        let old_offset = u16_at(&raw.payload, start) as usize;
        let old_len = u16_at(&raw.payload, start + 2) as usize;
        let old_bytes = &raw.payload[old_offset..old_offset + old_len];
        let needed_len = overflow::stored_len(value);
        if needed_len > old_len {
            let decoded = SlottedPage::decode(&raw, self.table_id)?;
            if needed_len > old_len + decoded.free_bytes() {
                return Err(Error::Invalid("record growth exceeds page capacity".into()));
            }
        }
        let mut freed = Vec::new();
        overflow::collect_pages(store, self.table_id, old_bytes, &mut freed)?;
        let stored = overflow::store_value(store, self.table_id, value)?;
        if stored.len() == old_len {
            raw.payload[old_offset..old_offset + old_len].copy_from_slice(&stored);
            store.write_owned_page(raw)?;
        } else {
            let mut page = SlottedPage::decode(&raw, self.table_id)?;
            page.update(id.slot, id.generation, &stored)?;
            store.write_owned_page(page.encode(id.page)?)?;
        }
        Ok(freed)
    }
    pub fn delete(&self, store: &mut impl PageStore, id: RecordId) -> Result<bool> {
        self.delete_returning_freed(store, id)
            .map(|(deleted, _)| deleted)
    }
    /// Delete a heap record, returning whether it existed and any overflow page IDs freed.
    pub fn delete_returning_freed(
        &self,
        store: &mut impl PageStore,
        id: RecordId,
    ) -> Result<(bool, Vec<PageId>)> {
        let mut page = self.load(store, id.page)?;
        let Some(bytes) = page.get(id.slot, id.generation) else {
            return Ok((false, Vec::new()));
        };
        let mut freed = Vec::new();
        overflow::collect_pages(store, self.table_id, bytes, &mut freed)?;
        let deleted = page.delete(id.slot, id.generation);
        debug_assert!(deleted);
        store.write_owned_page(page.encode(id.page)?)?;
        Ok((true, freed))
    }
    /// Delete a batch of record IDs grouped by page so each touched heap page
    /// is decoded, updated and re-encoded once.
    pub fn delete_batch(&self, store: &mut impl PageStore, ids: &[RecordId]) -> Result<usize> {
        self.delete_batch_returning_freed(store, ids)
            .map(|(deleted, _)| deleted)
    }
    /// Delete a batch of record IDs grouped by page, returning the count deleted and any overflow page IDs freed.
    pub fn delete_batch_returning_freed(
        &self,
        store: &mut impl PageStore,
        ids: &[RecordId],
    ) -> Result<(usize, Vec<PageId>)> {
        if ids.is_empty() {
            return Ok((0, Vec::new()));
        }
        let mut sorted = ids.to_vec();
        sorted.sort_unstable_by_key(|id| (id.page, id.slot));
        let mut deleted = 0usize;
        let mut freed = Vec::new();
        let mut start = 0usize;
        while start < sorted.len() {
            let page_id = sorted[start].page;
            let mut end = start + 1;
            while end < sorted.len() && sorted[end].page == page_id {
                end += 1;
            }
            let mut page = self.load(store, page_id)?;
            let mut modified = false;
            for &id in &sorted[start..end] {
                if let Some(bytes) = page.get(id.slot, id.generation) {
                    overflow::collect_pages(store, self.table_id, bytes, &mut freed)?;
                    if page.delete(id.slot, id.generation) {
                        deleted += 1;
                        modified = true;
                    }
                }
            }
            if modified {
                store.write_owned_page(page.encode(page_id)?)?;
            }
            start = end;
        }
        Ok((deleted, freed))
    }
    /// Collect every page owned by this heap (slotted heap pages and live overflow chains).
    pub fn collect_pages(&self, store: &mut impl PageStore) -> Result<Vec<PageId>> {
        let mut pages = Vec::new();
        let mut visited = HashSet::new();
        let mut id = self.root;
        while id != 0 {
            if !visited.insert(id) {
                return Err(Error::Corrupt("heap page cycle".into()));
            }
            let page = store.read_page(id)?;
            let info = layout(&page, self.table_id)?;
            pages.push(id);
            for slot in 0..info.count {
                let start = HEADER + slot * SLOT;
                if page.payload[start + 8] == 1 {
                    let offset = u16_at(&page.payload, start) as usize;
                    let len = u16_at(&page.payload, start + 2) as usize;
                    let bytes = &page.payload[offset..offset + len];
                    overflow::collect_pages(store, self.table_id, bytes, &mut pages)?;
                }
            }
            id = info.next;
        }
        Ok(pages)
    }
    pub fn scan(&self, store: &mut impl PageStore) -> Result<Vec<(RecordId, Vec<u8>)>> {
        let mut records = Vec::new();
        let mut cursor = self.cursor();
        loop {
            let batch = cursor.next_batch(store, 1024)?;
            if batch.is_empty() {
                break;
            }
            records.extend(batch);
        }
        Ok(records)
    }
    pub fn cursor(&self) -> HeapCursor {
        HeapCursor {
            heap: *self,
            id: self.root,
            page: None,
            slot: 0,
            visited: HashSet::new(),
            failed: false,
            start_slot: None,
            stop: None,
            end: None,
            monotonic: true,
        }
    }
    pub fn cursor_after(&self, boundary: HeapBoundary) -> HeapCursor {
        let mut cursor = self.cursor();
        cursor.id = boundary.page;
        cursor.start_slot = Some(boundary.slot as usize);
        cursor
    }
    pub fn cursor_prefix(&self, boundary: HeapBoundary) -> HeapCursor {
        let mut cursor = self.cursor();
        cursor.stop = Some(boundary);
        cursor
    }
}

/// The caller must keep the underlying snapshot stable across batches.
pub struct HeapCursor {
    heap: Heap,
    id: PageId,
    page: Option<(Page, Layout)>,
    slot: usize,
    visited: HashSet<PageId>,
    failed: bool,
    start_slot: Option<usize>,
    stop: Option<HeapBoundary>,
    end: Option<HeapBoundary>,
    monotonic: bool,
}
impl HeapCursor {
    pub fn end_position(&self) -> Option<HeapBoundary> {
        if self.id == 0 && !self.failed {
            self.end
        } else {
            None
        }
    }
    pub fn physical_monotonic(&self) -> bool {
        self.monotonic
    }
    pub fn visited_page(&self, id: PageId) -> bool {
        self.visited.contains(&id)
    }
    pub fn next_batch(
        &mut self,
        store: &mut impl PageStore,
        limit: usize,
    ) -> Result<Vec<(RecordId, Vec<u8>)>> {
        let mut records = Vec::new();
        self.visit_batch(store, limit, |id, bytes| {
            records.push((id, bytes.to_vec()));
            Ok(())
        })?;
        Ok(records)
    }
    /// Visits at most limit live records without copying their encoded bytes.
    /// The slice is valid only during the callback. On a read/callback error,
    /// the cursor fails permanently; callbacks already delivered are not undone.
    pub fn visit_batch(
        &mut self,
        store: &mut impl PageStore,
        limit: usize,
        mut visit: impl FnMut(RecordId, &[u8]) -> Result<()>,
    ) -> Result<usize> {
        if self.failed {
            return Err(Error::Invalid("heap cursor previously failed".into()));
        }
        if limit == 0 || limit > 2048 {
            return Err(Error::Invalid("heap batch size must be 1..2048".into()));
        }
        let result = self.visit_inner(store, limit, &mut visit);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn visit_inner(
        &mut self,
        store: &mut impl PageStore,
        limit: usize,
        visit: &mut impl FnMut(RecordId, &[u8]) -> Result<()>,
    ) -> Result<usize> {
        let mut records = 0;
        let mut logical_bytes = 0usize;
        while self.id != 0 && records < limit {
            if self.page.is_none() {
                if !self.visited.insert(self.id) {
                    return Err(Error::Corrupt("heap page cycle".into()));
                }
                let page = store.read_scan_page(self.id)?;
                let mut info = layout(&page, self.heap.table_id)?;
                self.monotonic &= info.next == 0 || info.next > self.id;
                if let Some(stop) = self.stop
                    && self.id == stop.page
                {
                    if stop.slot as usize > info.count {
                        return Err(Error::Corrupt("prefix boundary slot outside page".into()));
                    }
                    info.count = stop.slot as usize;
                    info.next = 0;
                }
                self.slot = self.start_slot.take().unwrap_or(0);
                if self.slot > info.count {
                    return Err(Error::Corrupt("tail boundary slot outside page".into()));
                }
                self.page = Some((page, info));
            }
            let (page, info) = self.page.as_ref().expect("page loaded");
            while self.slot < info.count && records < limit {
                let index = self.slot;
                self.slot += 1;
                let start = HEADER + index * SLOT;
                if page.payload[start + 8] == 1 {
                    let offset = u16_at(&page.payload, start) as usize;
                    let len = u16_at(&page.payload, start + 2) as usize;
                    let logical = overflow::load_value(
                        store,
                        self.heap.table_id,
                        &page.payload[offset..offset + len],
                    )?;
                    visit(
                        RecordId {
                            page: self.id,
                            slot: index as u16,
                            generation: u32_at(&page.payload, start + 4),
                        },
                        &logical,
                    )?;
                    records += 1;
                    logical_bytes = logical_bytes.saturating_add(logical.len());
                    if logical_bytes >= 1024 * 1024 {
                        return Ok(records);
                    }
                }
            }
            if self.slot == info.count {
                self.end = Some(HeapBoundary {
                    page: self.id,
                    slot: info.count as u16,
                });
                self.id = info.next;
                self.page = None;
            }
        }
        if self.id == 0
            && self
                .stop
                .is_some_and(|stop| !self.visited.contains(&stop.page))
        {
            return Err(Error::Corrupt("unreachable heap prefix boundary".into()));
        }
        Ok(records)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    #[test]
    fn overflow_chain_rejects_content_owner_and_cycle_corruption() {
        let mut store = Memory::default();
        let heap = Heap::create(&mut store, 91).unwrap();
        let bytes = vec![42; 50_000];
        let id = heap.insert(&mut store, &bytes).unwrap();
        assert_eq!(heap.get(&mut store, id).unwrap(), Some(bytes));
        let page = store
            .0
            .values()
            .find(|p| p.kind == OVERFLOW_PAGE_KIND)
            .unwrap()
            .clone();
        for case in 0..3 {
            let mut bad = page.clone();
            match case {
                0 => bad.payload[28] ^= 1,
                1 => bad.payload[4] ^= 1,
                _ => bad.payload[20..28].copy_from_slice(&bad.id.to_le_bytes()),
            };
            store.0.insert(page.id, bad);
            assert!(heap.get(&mut store, id).is_err());
            store.0.insert(page.id, page.clone());
        }
        let escaped = heap.insert(&mut store, b"OVR1literal").unwrap();
        assert_eq!(
            heap.get(&mut store, escaped).unwrap().unwrap(),
            b"OVR1literal"
        );
    }
    #[test]
    fn equal_size_update_matches_canonical_rebuild_and_validates_whole_page() {
        let mut store = Memory::default();
        let heap = Heap::create(&mut store, 19).unwrap();
        let ids: Vec<_> = (0..12)
            .map(|n| heap.insert(&mut store, &[n; 37]).unwrap())
            .collect();
        for id in ids {
            let mut expected = SlottedPage::decode(&store.0[&id.page], 19).unwrap();
            expected.update(id.slot, id.generation, &[91; 37]).unwrap();
            heap.update(&mut store, id, &[91; 37]).unwrap();
            assert_eq!(
                store.0[&id.page].payload,
                expected.encode(id.page).unwrap().payload
            );
            let before = store.0[&id.page].payload.clone();
            assert!(
                heap.update(
                    &mut store,
                    RecordId {
                        generation: id.generation + 1,
                        ..id
                    },
                    &[0; 37]
                )
                .is_err()
            );
            assert_eq!(store.0[&id.page].payload, before);
        }
        let id = heap.insert(&mut store, &[]).unwrap();
        heap.update(&mut store, id, &[]).unwrap();
        store.0.get_mut(&id.page).unwrap().payload[HEADER + 9] = 1;
        assert!(matches!(
            heap.update(&mut store, id, &[]),
            Err(Error::Corrupt(_))
        ));
    }
    #[test]
    fn hinted_tail_batch_matches_scalar_after_prefix_deletions_and_page_transitions() {
        let mut scalar = Memory::default();
        let mut batch = Memory::default();
        let a = Heap::create(&mut scalar, 1).unwrap();
        let b = Heap::create(&mut batch, 1).unwrap();
        let initial = (0..40).map(|i| vec![i as u8; 43]).collect::<Vec<_>>();
        let ids = initial
            .iter()
            .map(|v| a.insert(&mut scalar, v).unwrap())
            .collect::<Vec<_>>();
        for v in &initial {
            b.insert(&mut batch, v).unwrap();
        }
        for id in &ids[..10] {
            a.delete(&mut scalar, *id).unwrap();
            b.delete(&mut batch, *id).unwrap();
        }
        let last = *ids.last().unwrap();
        let boundary = HeapBoundary {
            page: last.page,
            slot: last.slot + 1,
        };
        let values = (0..130)
            .map(|i| {
                vec![
                    i as u8;
                    match i % 7 {
                        0 => MAX_RECORD_SIZE,
                        1 => 0,
                        _ => 73,
                    }
                ]
            })
            .collect::<Vec<_>>();
        let mut hint = Some(last.page);
        let mut want = Vec::new();
        for v in &values {
            let id = a.append_after(&mut scalar, v, hint, boundary).unwrap();
            hint = Some(id.page);
            want.push(id);
        }
        let actual = b
            .append_batch_after(&mut batch, &values, Some(last.page), boundary)
            .unwrap();
        assert_eq!(actual, want);
        assert_eq!(scalar.0.len(), batch.0.len());
        for (id, page) in &scalar.0 {
            assert_eq!(page.payload, batch.0[id].payload);
        }
        let before = batch.0[&last.page].payload.clone();
        assert!(
            b.append_batch_after(
                &mut batch,
                &[vec![1]],
                Some(last.page),
                HeapBoundary {
                    page: last.page,
                    slot: u16::MAX
                }
            )
            .is_err()
        );
        assert_eq!(batch.0[&last.page].payload, before);
    }
    #[test]
    fn batch_insert_matches_scalar_ids_bytes_tombstones_and_transitions() {
        let mut scalar = Memory::default();
        let heap = Heap::create(&mut scalar, 3).unwrap();
        let mut old = Vec::new();
        for n in 0..90 {
            old.push(heap.insert(&mut scalar, &[n; 101]).unwrap());
        }
        for n in [0, 30, 89] {
            heap.delete(&mut scalar, old[n]).unwrap();
        }
        let mut batched = Memory(scalar.0.clone());
        let values = (0..500)
            .map(|n| vec![(n % 256) as u8; 19 + n % 130])
            .collect::<Vec<_>>();
        let mut hint = None;
        let expected = values
            .iter()
            .map(|v| {
                let id = heap.insert_with_hint(&mut scalar, v, hint).unwrap();
                hint = Some(id.page);
                id
            })
            .collect::<Vec<_>>();
        let actual = heap
            .insert_batch_with_hint(&mut batched, &values, None)
            .unwrap();
        assert_eq!(actual, expected);
        assert_eq!(
            heap.scan(&mut scalar).unwrap(),
            heap.scan(&mut batched).unwrap()
        );
        let mut page = batched.read_page(actual.last().unwrap().page).unwrap();
        page.payload[22] = 1;
        batched.write_page(&page).unwrap();
        assert!(
            heap.insert_batch_with_hint(&mut batched, &[vec![1]], Some(page.id))
                .is_err()
        );
    }
    #[test]
    fn borrowed_cursor_preserves_pagination_deleted_slots_and_callback_failure() {
        let mut memory = Memory::default();
        let heap = Heap::create(&mut memory, 10).unwrap();
        let mut expected = Vec::new();
        for number in 0..100 {
            let bytes = vec![number; 111];
            let id = heap.insert(&mut memory, &bytes).unwrap();
            expected.push((id, bytes));
        }
        for index in [15, 63] {
            heap.delete(&mut memory, expected[index].0).unwrap();
        }
        let mut cursor = heap.cursor();
        let mut actual = Vec::new();
        loop {
            let count = cursor
                .visit_batch(&mut memory, 7, |id, bytes| {
                    actual.push((id, bytes.to_vec()));
                    Ok(())
                })
                .unwrap();
            assert!(count <= 7);
            if count == 0 {
                break;
            }
        }
        let expected = expected
            .into_iter()
            .enumerate()
            .filter_map(|(index, row)| (![15, 63].contains(&index)).then_some(row))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        let mut cursor = heap.cursor();
        assert!(matches!(
            cursor.visit_batch(&mut memory, 7, |_, _| Err(Error::Cancelled)),
            Err(Error::Cancelled)
        ));
        assert!(matches!(
            cursor.next_batch(&mut memory, 7),
            Err(Error::Invalid(_))
        ));
    }
    #[derive(Default)]
    struct Memory(BTreeMap<PageId, Page>);
    #[derive(Default)]
    struct CountingMemory {
        inner: Memory,
        reads: Vec<PageId>,
    }
    impl PageStore for CountingMemory {
        fn read_page(&mut self, id: PageId) -> Result<Page> {
            self.reads.push(id);
            self.inner.read_page(id)
        }
        fn write_page(&mut self, page: &Page) -> Result<()> {
            self.inner.write_page(page)
        }
        fn allocate_page(&mut self) -> Result<PageId> {
            self.inner.allocate_page()
        }
        fn sync(&mut self) -> Result<()> {
            self.inner.sync()
        }
    }
    #[test]
    fn full_non_tail_hint_advances_without_reading_the_old_prefix() {
        let mut store = CountingMemory::default();
        let heap = Heap::create(&mut store, 41).unwrap();
        let mut pages = vec![heap.root];
        for _ in 1..100 {
            pages.push(store.allocate_page().unwrap());
        }
        for (i, id) in pages.iter().enumerate() {
            let mut page = SlottedPage::new(41);
            page.next = pages.get(i + 1).copied().unwrap_or(0);
            page.insert(if i == 99 {
                b"small"
            } else {
                &[7; MAX_RECORD_SIZE]
            })
            .unwrap()
            .unwrap();
            store.write_page(&page.encode(*id).unwrap()).unwrap();
        }
        store.reads.clear();
        let row = heap
            .insert_with_hint(&mut store, &[9; 100], Some(pages[98]))
            .unwrap();
        assert_eq!(row.page, pages[99]);
        assert_eq!(store.reads, pages[98..]);
        assert_eq!(heap.get(&mut store, row).unwrap(), Some(vec![9; 100]));
        // Forward traversal keeps ownership, canonical-layout and cycle checks.
        let mut broken = store.inner.0[&pages[98]].clone();
        broken.payload[12..20].copy_from_slice(&pages[98].to_le_bytes());
        store.write_page(&broken).unwrap();
        assert!(matches!(
            heap.insert_with_hint(&mut store, &[9; 100], Some(pages[98])),
            Err(Error::Corrupt(_))
        ));
        let other = Heap::create(&mut store, 42).unwrap();
        assert!(matches!(
            heap.insert_with_hint(&mut store, b"x", Some(other.root)),
            Err(Error::Corrupt(_))
        ));
    }
    #[test]
    fn reclaimed_tail_cursor_avoids_reading_the_unchanged_prefix() {
        let mut store = CountingMemory::default();
        let heap = Heap::create(&mut store, 71).unwrap();
        let mut pages = vec![heap.root];
        for _ in 1..100 {
            pages.push(store.allocate_page().unwrap());
        }
        let mut ids = Vec::new();
        for (i, id) in pages.iter().enumerate() {
            let mut page = SlottedPage::new(71);
            page.next = pages.get(i + 1).copied().unwrap_or(0);
            let (slot, generation) = page.insert(&[7; MAX_RECORD_SIZE]).unwrap().unwrap();
            ids.push(RecordId {
                page: *id,
                slot,
                generation,
            });
            store.write_page(&page.encode(*id).unwrap()).unwrap();
        }
        for id in &ids[97..] {
            assert!(heap.delete(&mut store, *id).unwrap());
        }
        store.reads.clear();
        let row = heap
            .insert_with_hint(&mut store, &[9; 100], Some(ids[97].page))
            .unwrap();
        assert_eq!(row.page, ids[97].page);
        assert_eq!(store.reads, vec![pages[97]]);
        assert_ne!(row.generation, ids[97].generation);
        assert_eq!(heap.get(&mut store, row).unwrap(), Some(vec![9; 100]));
    }

    impl PageStore for Memory {
        fn read_page(&mut self, id: PageId) -> Result<Page> {
            self.0
                .get(&id)
                .cloned()
                .ok_or_else(|| Error::Corrupt("missing test page".into()))
        }
        fn write_page(&mut self, page: &Page) -> Result<()> {
            self.0.insert(page.id, page.clone());
            Ok(())
        }
        fn allocate_page(&mut self) -> Result<PageId> {
            let id = self.0.last_key_value().map_or(2, |(id, _)| id + 1);
            self.0.insert(id, Page::new(id, 0, vec![])?);
            Ok(id)
        }
        fn sync(&mut self) -> Result<()> {
            Ok(())
        }
    }
    #[test]
    fn encoded_append_matches_canonical_page_and_preserves_slot_reuse() {
        let mut store = Memory::default();
        let heap = Heap::create(&mut store, 17).unwrap();
        let mut expected = SlottedPage::new(17);
        let mut records = Vec::new();
        for number in 0..60 {
            let value = vec![number as u8; (number * 7) % 43];
            let (slot, generation) = expected.insert(&value).unwrap().unwrap();
            let actual = heap
                .insert_with_hint(&mut store, &value, Some(heap.root))
                .unwrap();
            assert_eq!(
                actual,
                RecordId {
                    page: heap.root,
                    slot,
                    generation
                }
            );
            assert_eq!(store.0[&heap.root], expected.encode(heap.root).unwrap());
            assert_eq!(heap.get(&mut store, actual).unwrap(), Some(value));
            records.push(actual);
        }
        let deleted = records[11];
        assert!(heap.delete(&mut store, deleted).unwrap());
        assert!(expected.delete(deleted.slot, deleted.generation));
        let value = b"replacement";
        let (slot, generation) = expected.insert(value).unwrap().unwrap();
        let replacement = heap
            .insert_with_hint(&mut store, value, Some(heap.root))
            .unwrap();
        assert_eq!(
            replacement,
            RecordId {
                page: heap.root,
                slot,
                generation
            }
        );
        assert_eq!(generation, deleted.generation + 1);
        assert!(heap.get(&mut store, deleted).unwrap().is_none());
        assert_eq!(store.0[&heap.root], expected.encode(heap.root).unwrap());
        // An exhausted tombstone stays unavailable; direct append must retain it.
        expected.delete(slot, generation);
        expected.slots[slot as usize].generation = u32::MAX;
        store
            .write_page(&expected.encode(heap.root).unwrap())
            .unwrap();
        let (slot, generation) = expected.insert(b"new slot").unwrap().unwrap();
        let actual = heap
            .insert_with_hint(&mut store, b"new slot", Some(heap.root))
            .unwrap();
        assert_eq!((actual.slot, actual.generation), (slot, generation));
        assert_eq!(store.0[&heap.root], expected.encode(heap.root).unwrap());
    }
    #[test]
    fn direct_read_and_append_reject_corruption_in_unrequested_slots_and_free_space() {
        let mut store = Memory::default();
        let heap = Heap::create(&mut store, 9).unwrap();
        let first = heap.insert(&mut store, b"first").unwrap();
        let second = heap.insert(&mut store, b"second").unwrap();
        let original = store.0[&heap.root].clone();
        for offset in [HEADER + second.slot as usize * SLOT + 4, HEADER + 2 * SLOT] {
            let mut damaged = original.clone();
            if offset == HEADER + 2 * SLOT {
                damaged.payload[offset] = 1;
            } else {
                damaged.payload[offset..offset + 4].fill(0);
            }
            store.write_page(&damaged).unwrap();
            assert!(matches!(
                heap.get(&mut store, first),
                Err(Error::Corrupt(_))
            ));
            assert!(matches!(
                heap.insert_with_hint(&mut store, b"new", Some(heap.root)),
                Err(Error::Corrupt(_))
            ));
            assert_eq!(store.0[&heap.root], damaged);
        }
    }
    #[test]
    fn stable_slots_reuse_compaction_and_stale_ids() {
        let mut page = SlottedPage::new(1);
        let first = page.insert(&vec![1; 2000]).unwrap().unwrap();
        let second = page.insert(&vec![2; 1000]).unwrap().unwrap();
        assert!(page.delete(first.0, first.1));
        let third = page.insert(&vec![3; 2500]).unwrap().unwrap();
        assert_eq!(first.0, third.0);
        assert_ne!(first.1, third.1);
        assert!(page.get(first.0, first.1).is_none());
        assert_eq!(page.get(second.0, second.1).unwrap(), vec![2; 1000]);
        let page = SlottedPage::decode(&page.encode(2).unwrap(), 1).unwrap();
        assert_eq!(page.get(third.0, third.1).unwrap(), vec![3; 2500]);
    }
    #[test]
    fn failed_growth_preserves_old_record_and_empty_record_is_live() {
        let mut page = SlottedPage::new(7);
        let (slot, generation) = page.insert(&[]).unwrap().unwrap();
        assert_eq!(page.get(slot, generation), Some(&[][..]));
        page.insert(&vec![4; 4000]).unwrap().unwrap();
        assert!(page.update(slot, generation, &[0; 100]).is_err());
        assert_eq!(page.get(slot, generation), Some(&[][..]));
    }
    #[test]
    fn rejects_slot_overlap_and_wrong_table() {
        let mut page = SlottedPage::new(1);
        page.insert(b"value").unwrap();
        let mut bytes = page.encode(2).unwrap();
        assert!(SlottedPage::decode(&bytes, 2).is_err());
        bytes.payload[HEADER] = 0;
        assert!(SlottedPage::decode(&bytes, 1).is_err());
    }
    #[test]
    fn deterministic_mutation_model() {
        let mut page = SlottedPage::new(9);
        let mut live = Vec::new();
        let mut seed = 42u64;
        for _ in 0..2000 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            if seed & 1 == 0 && !live.is_empty() {
                let index = (seed as usize >> 8) % live.len();
                let (slot, generation, _) = live.remove(index);
                assert!(page.delete(slot, generation));
            } else {
                let value = vec![(seed >> 32) as u8; (seed as usize >> 8) % 80];
                if let Some((slot, generation)) = page.insert(&value).unwrap() {
                    live.push((slot, generation, value));
                }
            }
            page = SlottedPage::decode(&page.encode(2).unwrap(), 9).unwrap();
            for (slot, generation, value) in &live {
                assert_eq!(page.get(*slot, *generation), Some(value.as_slice()));
            }
        }
    }
    #[test]
    fn borrowed_record_validates_unselected_slots_and_keeps_stale_and_error_semantics() {
        let mut store = Memory::default();
        let heap = Heap::create(&mut store, 17).unwrap();
        let first = heap.insert_with_hint(&mut store, b"first", None).unwrap();
        let second = heap
            .insert_with_hint(&mut store, b"second", Some(first.page))
            .unwrap();
        assert_eq!(
            heap.with_record(&mut store, first, |bytes| Ok(bytes.to_vec()))
                .unwrap(),
            heap.get(&mut store, first).unwrap()
        );
        assert!(matches!(
            heap.with_record(&mut store, first, |_| Err::<(), _>(Error::Cancelled)),
            Err(Error::Cancelled)
        ));
        heap.delete(&mut store, second).unwrap();
        assert!(
            heap.with_record::<()>(&mut store, second, |_| panic!("stale callback"))
                .unwrap()
                .is_none()
        );
        let bad = store.0.get_mut(&first.page).unwrap();
        bad.payload[HEADER + SLOT + 9] = 1;
        assert!(
            heap.with_record::<()>(&mut store, first, |_| panic!("corrupt callback"))
                .is_err()
        );
    }
    #[test]
    fn batch_delete_updates_shared_pages_once_and_preserves_remaining_slots() {
        let mut store = Memory::default();
        let heap = Heap::create(&mut store, 23).unwrap();
        let payload = vec![b"row-payload".to_vec(); 64];
        let ids = heap
            .insert_batch_with_hint(&mut store, &payload, None)
            .unwrap();
        let to_delete: Vec<_> = ids.iter().step_by(2).copied().collect();
        let mut shuffled = to_delete.clone();
        shuffled.reverse();
        assert_eq!(
            heap.delete_batch(&mut store, &shuffled).unwrap(),
            to_delete.len()
        );
        assert_eq!(heap.delete_batch(&mut store, &shuffled).unwrap(), 0);
        for (i, &id) in ids.iter().enumerate() {
            if i % 2 == 0 {
                assert!(heap.get(&mut store, id).unwrap().is_none());
            } else {
                assert_eq!(
                    heap.get(&mut store, id).unwrap().as_deref(),
                    Some(b"row-payload".as_slice())
                );
            }
        }
    }
}
