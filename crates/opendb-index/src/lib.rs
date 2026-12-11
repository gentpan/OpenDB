//! Persistent unique i64 B+Tree. Node splits propagate; deletion keeps sparse nodes.
//! Mutations must run inside the caller's atomic PageStore overlay.
use opendb_common::{Decoder, Error, PageId, Result};
use opendb_row::RecordId;
use opendb_storage::{MAX_PAYLOAD, Page, PageStore};
use std::{collections::HashSet, ops::Bound};

pub const LEAF_KIND: u16 = 3;
pub const INTERNAL_KIND: u16 = 4;
pub const ANCHOR_KIND: u16 = 5;

mod byte_btree;
pub use byte_btree::{
    BYTE_ANCHOR_KIND, BYTE_INTERNAL_KIND, BYTE_LEAF_KIND, BYTE_MAX_KEY_BYTES, ByteBTree,
    ByteRangeCursor,
};
const HEADER: usize = 32;
const LEAF_CAPACITY: usize = (MAX_PAYLOAD - HEADER) / 24;
const INTERNAL_CAPACITY: usize = (MAX_PAYLOAD - HEADER - 8) / 16;
const MAX_HEIGHT: usize = 16;
const BTL2_MAX_ENTRIES: usize = 16_384;
const BTL2_TARGET_BYTES: usize = MAX_PAYLOAD - 256;
const BTL2_MIN_KEEP_COUNT: usize = 12_288;
const BTL2_MIN_KEEP_BYTES: usize = BTL2_TARGET_BYTES * 3 / 4;

pub(crate) fn put_varint(buf: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        buf.push((value as u8) | 0x80);
        value >>= 7;
    }
    buf.push(value as u8);
}

pub(crate) fn varint_len(mut value: u64) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

pub(crate) fn read_varint(d: &mut Decoder<'_>) -> Result<u64> {
    let mut out = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = d.u8()?;
        if shift == 63 && byte > 1 {
            return Err(Error::Corrupt("BTL2 varint overflow".into()));
        }
        if byte & 0x80 == 0 {
            if shift > 0 && byte == 0 {
                return Err(Error::Corrupt("non-canonical BTL2 varint".into()));
            }
            return Ok(out | (u64::from(byte) << shift));
        }
        out |= u64::from(byte & 0x7F) << shift;
        shift += 7;
        if shift > 63 {
            return Err(Error::Corrupt("BTL2 varint too long".into()));
        }
    }
}

fn entry_delta_cost(prev_key: i64, prev_rid: RecordId, key: i64, rid: RecordId) -> usize {
    let gap_minus_1 = key.abs_diff(prev_key) - 1;
    let key_len = if gap_minus_1 == 0 {
        0
    } else if gap_minus_1 <= 255 {
        1
    } else {
        varint_len(gap_minus_1)
    };
    let slot_len = if rid.slot == prev_rid.slot {
        0
    } else if rid.slot > prev_rid.slot && (rid.slot - prev_rid.slot) <= 256 {
        1
    } else {
        2
    };
    let page_len = if rid.page == prev_rid.page || prev_rid.page.checked_add(1) == Some(rid.page) {
        0
    } else {
        let x = rid.page ^ prev_rid.page;
        let vl = varint_len(x);
        if vl < 8 { vl } else { 8 }
    };
    let gen_len = if rid.generation == prev_rid.generation {
        0
    } else {
        4
    };
    1 + key_len + slot_len + page_len + gen_len
}

fn encode_btl2_page(
    id: PageId,
    anchor: PageId,
    next: PageId,
    entries: &[(i64, RecordId)],
) -> Result<Page> {
    if entries.is_empty() || entries.len() > BTL2_MAX_ENTRIES {
        return Err(Error::Invalid("BTL2 leaf count out of bounds".into()));
    }
    let mut bytes = Vec::with_capacity(entries.len().min(512) * 4 + HEADER + 22);
    bytes.extend_from_slice(b"BTL2");
    bytes.extend_from_slice(&anchor.to_le_bytes());
    bytes.extend_from_slice(&next.to_le_bytes());
    bytes.extend_from_slice(&(entries.len() as u16).to_le_bytes());
    bytes.resize(HEADER, 0);

    let (first_key, first_rid) = entries[0];
    if first_rid.page < 2 || first_rid.generation == 0 {
        return Err(Error::Invalid("invalid record ID".into()));
    }
    bytes.extend_from_slice(&first_key.to_le_bytes());
    bytes.extend_from_slice(&first_rid.page.to_le_bytes());
    bytes.extend_from_slice(&first_rid.slot.to_le_bytes());
    bytes.extend_from_slice(&first_rid.generation.to_le_bytes());

    let mut prev_key = first_key;
    let mut prev_rid = first_rid;
    let mut i = 1usize;
    while i < entries.len() {
        let mut run = 0usize;
        let mut rk = prev_key;
        let mut rs = prev_rid.slot;
        while run < 128 && i + run < entries.len() {
            let (nk, nr) = entries[i + run];
            let Some(next_k) = rk.checked_add(1) else {
                break;
            };
            let Some(next_s) = rs.checked_add(1) else {
                break;
            };
            if nk == next_k
                && nr.page == prev_rid.page
                && nr.generation == prev_rid.generation
                && nr.slot == next_s
            {
                rk = next_k;
                rs = next_s;
                run += 1;
            } else {
                break;
            }
        }
        if run > 0 {
            bytes.push(0x80 + (run - 1) as u8);
            prev_key = rk;
            prev_rid.slot = rs;
            i += run;
            continue;
        }

        let (key, rid) = entries[i];
        if key <= prev_key || rid.page < 2 || rid.generation == 0 {
            return Err(Error::Invalid("unsorted or invalid BTL2 entry".into()));
        }
        let gap_minus_1 = key.abs_diff(prev_key) - 1;
        let key_mode = if gap_minus_1 == 0 {
            0u8
        } else if gap_minus_1 <= 255 {
            1u8
        } else {
            2u8
        };
        let slot_mode = if rid.slot == prev_rid.slot {
            0u8
        } else if rid.slot > prev_rid.slot && (rid.slot - prev_rid.slot) <= 256 {
            1u8
        } else {
            2u8
        };
        let page_xor = rid.page ^ prev_rid.page;
        let page_mode = if rid.page == prev_rid.page {
            0u8
        } else if prev_rid.page.checked_add(1) == Some(rid.page) {
            1u8
        } else if varint_len(page_xor) < 8 {
            2u8
        } else {
            3u8
        };
        let gen_mode = u8::from(rid.generation != prev_rid.generation);
        bytes.push(key_mode | (slot_mode << 2) | (page_mode << 4) | (gen_mode << 6));
        match key_mode {
            0 => {}
            1 => bytes.push(gap_minus_1 as u8),
            _ => put_varint(&mut bytes, gap_minus_1),
        }
        match slot_mode {
            0 => {}
            1 => bytes.push((rid.slot - prev_rid.slot - 1) as u8),
            _ => bytes.extend_from_slice(&rid.slot.to_le_bytes()),
        }
        match page_mode {
            0 | 1 => {}
            2 => put_varint(&mut bytes, page_xor),
            _ => bytes.extend_from_slice(&rid.page.to_le_bytes()),
        }
        if gen_mode == 1 {
            bytes.extend_from_slice(&rid.generation.to_le_bytes());
        }
        prev_key = key;
        prev_rid = rid;
        i += 1;
    }
    Page::new(id, LEAF_KIND, bytes)
}

fn btl2_chunks(entries: &[(i64, RecordId)], target_bytes: usize) -> Vec<&[(i64, RecordId)]> {
    if entries.is_empty() {
        return vec![entries];
    }
    let mut chunks = Vec::new();
    let mut start = 0usize;
    while start < entries.len() {
        let mut end = start + 1;
        let mut bytes = HEADER + 22;
        let mut run = 0usize;
        let (mut prev_key, mut prev_rid) = entries[start];
        while end < entries.len() {
            let count = end - start;
            if count >= BTL2_MAX_ENTRIES {
                break;
            }
            let (key, rid) = entries[end];
            let sequential = prev_key.checked_add(1) == Some(key)
                && rid.page == prev_rid.page
                && rid.generation == prev_rid.generation
                && prev_rid.slot.checked_add(1) == Some(rid.slot);
            let (cost, next_run) = if sequential {
                if run > 0 && run < 128 {
                    (0usize, run + 1)
                } else {
                    (1usize, 1usize)
                }
            } else {
                (entry_delta_cost(prev_key, prev_rid, key, rid), 0usize)
            };
            if count >= LEAF_CAPACITY && bytes + cost > target_bytes {
                break;
            }
            bytes += cost;
            run = next_run;
            prev_key = key;
            prev_rid = rid;
            end += 1;
        }
        chunks.push(&entries[start..end]);
        start = end;
    }
    chunks
}

fn visit_btl2_runs(
    d: &mut Decoder<'_>,
    count: usize,
    mut accept_run: impl FnMut(i64, RecordId, usize),
) -> Result<()> {
    if count == 0 || count > BTL2_MAX_ENTRIES {
        return Err(Error::Corrupt("invalid BTL2 leaf count".into()));
    }
    let mut prev_key = i64::from_le_bytes(d.take(8)?.try_into().expect("fixed i64"));
    let page = d.u64()?;
    let slot = d.u16()?;
    let generation = d.u32()?;
    if page < 2 || generation == 0 {
        return Err(Error::Corrupt("invalid indexed record ID".into()));
    }
    let mut prev_rid = RecordId {
        page,
        slot,
        generation,
    };
    accept_run(prev_key, prev_rid, 1);
    let mut remaining = count - 1;
    while remaining > 0 {
        let op = d.u8()?;
        if op >= 0x80 {
            let run_len = (op - 0x80) as usize + 1;
            if run_len > remaining {
                return Err(Error::Corrupt("BTL2 run exceeds leaf count".into()));
            }
            let Some(start_key) = prev_key.checked_add(1) else {
                return Err(Error::Corrupt("BTL2 key overflow".into()));
            };
            let Some(end_key) = prev_key.checked_add(run_len as i64) else {
                return Err(Error::Corrupt("BTL2 key overflow".into()));
            };
            let Some(start_slot) = prev_rid.slot.checked_add(1) else {
                return Err(Error::Corrupt("BTL2 slot overflow".into()));
            };
            let Some(end_slot) = prev_rid.slot.checked_add(run_len as u16) else {
                return Err(Error::Corrupt("BTL2 slot overflow".into()));
            };
            accept_run(
                start_key,
                RecordId {
                    page: prev_rid.page,
                    slot: start_slot,
                    generation: prev_rid.generation,
                },
                run_len,
            );
            prev_key = end_key;
            prev_rid.slot = end_slot;
            remaining -= run_len;
        } else {
            let key_mode = op & 0x03;
            let slot_mode = (op >> 2) & 0x03;
            let page_mode = (op >> 4) & 0x03;
            let gen_mode = (op >> 6) & 0x01;
            let key = match key_mode {
                0 => prev_key
                    .checked_add(1)
                    .ok_or_else(|| Error::Corrupt("BTL2 key overflow".into()))?,
                1 => prev_key
                    .checked_add_unsigned(u64::from(d.u8()?) + 1)
                    .ok_or_else(|| Error::Corrupt("BTL2 key overflow".into()))?,
                2 => {
                    let gap = read_varint(d)?
                        .checked_add(1)
                        .ok_or_else(|| Error::Corrupt("BTL2 key gap overflow".into()))?;
                    prev_key
                        .checked_add_unsigned(gap)
                        .ok_or_else(|| Error::Corrupt("BTL2 key overflow".into()))?
                }
                _ => return Err(Error::Corrupt("invalid BTL2 key mode".into())),
            };
            let slot = match slot_mode {
                0 => prev_rid.slot,
                1 => prev_rid
                    .slot
                    .checked_add(u16::from(d.u8()?) + 1)
                    .ok_or_else(|| Error::Corrupt("BTL2 slot overflow".into()))?,
                2 => d.u16()?,
                _ => return Err(Error::Corrupt("invalid BTL2 slot mode".into())),
            };
            let page = match page_mode {
                0 => prev_rid.page,
                1 => prev_rid
                    .page
                    .checked_add(1)
                    .ok_or_else(|| Error::Corrupt("BTL2 page overflow".into()))?,
                2 => prev_rid.page ^ read_varint(d)?,
                _ => d.u64()?,
            };
            let generation = if gen_mode == 0 {
                prev_rid.generation
            } else {
                d.u32()?
            };
            if page < 2 || generation == 0 {
                return Err(Error::Corrupt("invalid indexed record ID".into()));
            }
            let rid = RecordId {
                page,
                slot,
                generation,
            };
            accept_run(key, rid, 1);
            prev_key = key;
            prev_rid = rid;
            remaining -= 1;
        }
    }
    Ok(())
}

#[derive(Debug)]
enum Node {
    Leaf {
        next: PageId,
        entries: Vec<(i64, RecordId)>,
    },
    Internal {
        keys: Vec<i64>,
        children: Vec<PageId>,
    },
}
impl Node {
    fn encode(&self, id: PageId, anchor: PageId) -> Result<Page> {
        let (kind, magic, next, count) = match self {
            Self::Leaf { next, entries } if entries.len() > LEAF_CAPACITY => {
                return encode_btl2_page(id, anchor, *next, entries);
            }
            Self::Leaf { next, entries } => (LEAF_KIND, b"BTL1", *next, entries.len()),
            Self::Internal { keys, .. } => (INTERNAL_KIND, b"BTI1", 0, keys.len()),
        };
        let mut bytes = Vec::with_capacity(MAX_PAYLOAD);
        bytes.extend_from_slice(magic);
        bytes.extend_from_slice(&anchor.to_le_bytes());
        bytes.extend_from_slice(&next.to_le_bytes());
        bytes.extend_from_slice(&(count as u16).to_le_bytes());
        bytes.resize(HEADER, 0);
        match self {
            Self::Leaf { entries, .. } => {
                for (key, rid) in entries {
                    bytes.extend_from_slice(&key.to_le_bytes());
                    bytes.extend_from_slice(&rid.page.to_le_bytes());
                    bytes.extend_from_slice(&rid.slot.to_le_bytes());
                    bytes.extend_from_slice(&rid.generation.to_le_bytes());
                    bytes.extend_from_slice(&0u16.to_le_bytes());
                }
            }
            Self::Internal { keys, children } => {
                bytes.extend_from_slice(&children[0].to_le_bytes());
                for (key, child) in keys.iter().zip(&children[1..]) {
                    bytes.extend_from_slice(&key.to_le_bytes());
                    bytes.extend_from_slice(&child.to_le_bytes());
                }
            }
        }
        Page::new(id, kind, bytes)
    }
    fn decode(page: &Page, anchor: PageId) -> Result<Self> {
        let (header, mut d) = node_header(page, anchor)?;
        let node = match header {
            NodeHeader::Leaf {
                next,
                count,
                compressed: false,
            } => {
                let mut entries = Vec::with_capacity(count);
                visit_leaf(&mut d, count, |key, id| entries.push((key, id)))?;
                Self::Leaf { next, entries }
            }
            NodeHeader::Leaf {
                next,
                count,
                compressed: true,
            } => {
                let mut entries = Vec::with_capacity(count);
                visit_btl2_runs(&mut d, count, |start_key, start_rid, len| {
                    for i in 0..len {
                        entries.push((
                            start_key + i as i64,
                            RecordId {
                                page: start_rid.page,
                                slot: start_rid.slot + i as u16,
                                generation: start_rid.generation,
                            },
                        ));
                    }
                })?;
                Self::Leaf { next, entries }
            }
            NodeHeader::Internal { count } => {
                let mut keys = Vec::with_capacity(count);
                let mut children = Vec::with_capacity(count + 1);
                children.push(0);
                children[0] = visit_internal(&mut d, count, |key, child| {
                    keys.push(key);
                    children.push(child);
                })?;
                Self::Internal { keys, children }
            }
        };
        d.finish()?;
        Ok(node)
    }
    /// Validate every field, including entries outside the requested path, but
    /// retain only the selected child or record instead of allocating a node.
    fn step_raw(kind: u16, payload: &[u8], anchor: PageId, requested: i64) -> Result<LookupStep> {
        let (header, mut d) = node_header_raw(kind, payload, anchor)?;
        let step = match header {
            NodeHeader::Leaf {
                count,
                compressed: false,
                ..
            } => {
                let mut found = None;
                visit_leaf(&mut d, count, |key, id| {
                    if key == requested {
                        found = Some(id);
                    }
                })?;
                LookupStep::Leaf(found)
            }
            NodeHeader::Leaf {
                count,
                compressed: true,
                ..
            } => {
                let mut found = None;
                visit_btl2_runs(&mut d, count, |start_key, start_rid, len| {
                    let end_key = start_key + (len - 1) as i64;
                    if requested >= start_key && requested <= end_key {
                        found = Some(RecordId {
                            page: start_rid.page,
                            slot: start_rid.slot + (requested - start_key) as u16,
                            generation: start_rid.generation,
                        });
                    }
                })?;
                LookupStep::Leaf(found)
            }
            NodeHeader::Internal { count } => {
                let mut selected = None;
                let first = visit_internal(&mut d, count, |key, child| {
                    if key <= requested {
                        selected = Some(child);
                    }
                })?;
                LookupStep::Child(selected.unwrap_or(first))
            }
        };
        d.finish()?;
        Ok(step)
    }
    fn step(page: &Page, anchor: PageId, requested: i64) -> Result<LookupStep> {
        Self::step_raw(page.kind, &page.payload, anchor, requested)
    }
}

enum NodeHeader {
    Leaf {
        next: PageId,
        count: usize,
        compressed: bool,
    },
    Internal {
        count: usize,
    },
}
#[derive(Debug)]
enum LookupStep {
    Leaf(Option<RecordId>),
    Child(PageId),
}
fn node_header_raw(kind: u16, payload: &[u8], anchor: PageId) -> Result<(NodeHeader, Decoder<'_>)> {
    let mut d = Decoder::new(payload);
    let magic = d.take(4)?;
    if d.u64()? != anchor {
        return Err(Error::Corrupt("B+Tree ownership mismatch".into()));
    }
    let next = d.u64()?;
    let count = d.u16()? as usize;
    if d.take(10)?.iter().any(|b| *b != 0) || next == 1 {
        return Err(Error::Corrupt("B+Tree reserved fields".into()));
    }
    let header = match (kind, magic) {
        (LEAF_KIND, b"BTL1") if count <= LEAF_CAPACITY => NodeHeader::Leaf {
            next,
            count,
            compressed: false,
        },
        (LEAF_KIND, b"BTL2") if count > 0 && count <= BTL2_MAX_ENTRIES => NodeHeader::Leaf {
            next,
            count,
            compressed: true,
        },
        (INTERNAL_KIND, b"BTI1") if count > 0 && count <= INTERNAL_CAPACITY && next == 0 => {
            NodeHeader::Internal { count }
        }
        _ => return Err(Error::Corrupt("invalid B+Tree node".into())),
    };
    Ok((header, d))
}
fn node_header(page: &Page, anchor: PageId) -> Result<(NodeHeader, Decoder<'_>)> {
    node_header_raw(page.kind, &page.payload, anchor)
}
fn visit_leaf(
    d: &mut Decoder<'_>,
    count: usize,
    mut accept: impl FnMut(i64, RecordId),
) -> Result<()> {
    let mut previous = None;
    let mut ordered = true;
    // The header has bounded count. Validate the complete fixed-width region
    // once, while still checking every entry, including non-target records.
    for bytes in d.take(count * 24)?.as_chunks::<24>().0 {
        let key = i64::from_le_bytes(bytes[..8].try_into().expect("fixed entry"));
        let id = RecordId {
            page: u64::from_le_bytes(bytes[8..16].try_into().expect("fixed entry")),
            slot: u16::from_le_bytes(bytes[16..18].try_into().expect("fixed entry")),
            generation: u32::from_le_bytes(bytes[18..22].try_into().expect("fixed entry")),
        };
        if id.page < 2 || id.generation == 0 || bytes[22..24] != [0, 0] {
            return Err(Error::Corrupt("invalid indexed record ID".into()));
        }
        ordered &= previous.is_none_or(|before| before < key);
        previous = Some(key);
        accept(key, id);
    }
    if !ordered {
        return Err(Error::Corrupt("unordered B+Tree leaf".into()));
    }
    Ok(())
}
fn visit_internal(
    d: &mut Decoder<'_>,
    count: usize,
    mut accept: impl FnMut(i64, PageId),
) -> Result<PageId> {
    let first = d.u64()?;
    let mut valid = first >= 2;
    let mut previous = None;
    for bytes in d.take(count * 16)?.as_chunks::<16>().0 {
        let key = i64::from_le_bytes(bytes[..8].try_into().expect("fixed entry"));
        let child = u64::from_le_bytes(bytes[8..16].try_into().expect("fixed entry"));
        valid &= child >= 2 && previous.is_none_or(|before| before < key);
        previous = Some(key);
        accept(key, child);
    }
    if !valid {
        return Err(Error::Corrupt("unordered B+Tree internal node".into()));
    }
    Ok(first)
}

#[derive(Clone, Copy, Debug)]
pub struct BTree {
    pub anchor: PageId,
}

/// Read-only ascending range cursor. The caller keeps the PageStore view stable.
/// Retains at most one decoded leaf and a constant-size cycle detector.
pub struct RangeCursor {
    tree: BTree,
    lower: i64,
    upper: i64,
    started: bool,
    done: bool,
    failed: bool,
    id: PageId,
    next: PageId,
    loaded: bool,
    entries: Vec<(i64, RecordId)>,
    position: usize,
    previous_last: Option<i64>,
    cycle_checkpoint: PageId,
    cycle_power: u64,
    cycle_distance: u64,
}
impl RangeCursor {
    fn new(tree: BTree, lower: Bound<i64>, upper: Bound<i64>) -> Self {
        let lower = match lower {
            Bound::Included(v) => Some(v),
            Bound::Excluded(v) => v.checked_add(1),
            Bound::Unbounded => Some(i64::MIN),
        };
        let upper = match upper {
            Bound::Included(v) => Some(v),
            Bound::Excluded(v) => v.checked_sub(1),
            Bound::Unbounded => Some(i64::MAX),
        };
        let done = !matches!((lower,upper),(Some(a),Some(b)) if a <= b);
        Self {
            tree,
            lower: lower.unwrap_or(i64::MAX),
            upper: upper.unwrap_or(i64::MIN),
            started: false,
            done,
            failed: false,
            id: 0,
            next: 0,
            loaded: false,
            entries: Vec::new(),
            position: 0,
            previous_last: None,
            cycle_checkpoint: 0,
            cycle_power: 1,
            cycle_distance: 0,
        }
    }
    /// Returns up to limit entries, without reading the rest of the range.
    /// A failed cursor cannot be resumed. Limits must be 1..=2048.
    pub fn next_batch(
        &mut self,
        store: &mut impl PageStore,
        limit: usize,
    ) -> Result<Vec<(i64, RecordId)>> {
        if self.failed {
            return Err(Error::Invalid(
                "B+Tree range cursor previously failed".into(),
            ));
        }
        if !(1..=2048).contains(&limit) {
            return Err(Error::Invalid("index batch size must be 1..2048".into()));
        }
        let result = self.next_inner(store, limit);
        if result.is_err() {
            self.failed = true;
            self.entries.clear();
        }
        result
    }
    fn next_inner(
        &mut self,
        store: &mut impl PageStore,
        limit: usize,
    ) -> Result<Vec<(i64, RecordId)>> {
        if self.done {
            return Ok(Vec::new());
        }
        if !self.started {
            self.id = self.tree.leaf_for(store, self.lower)?;
            self.cycle_checkpoint = self.id;
            self.started = true;
        }
        let mut output = Vec::new();
        while output.len() < limit && !self.done {
            if !self.loaded {
                let Node::Leaf { next, entries } = self.tree.load(store, self.id)? else {
                    return Err(Error::Corrupt("leaf chain targets internal node".into()));
                };
                if entries.first().is_some_and(|(key, _)| {
                    self.previous_last.is_some_and(|previous| previous >= *key)
                }) {
                    return Err(Error::Corrupt("unordered B+Tree leaf chain".into()));
                }
                if let Some((key, _)) = entries.last() {
                    self.previous_last = Some(*key);
                }
                self.position = entries.partition_point(|(key, _)| *key < self.lower);
                self.entries = entries;
                self.next = next;
                self.loaded = true;
            }
            while self.position < self.entries.len() && output.len() < limit {
                let entry = self.entries[self.position];
                if entry.0 > self.upper {
                    self.done = true;
                    break;
                }
                self.position += 1;
                output.push(entry);
                if entry.0 == self.upper {
                    self.done = true;
                    break;
                }
            }
            if self.done {
                self.entries.clear();
                break;
            }
            if self.position == self.entries.len() {
                if self.next == 0 {
                    self.done = true;
                    self.entries.clear();
                    break;
                }
                // Brent's cycle detector needs no visited-page set, including
                // chains containing arbitrarily many empty leaves after deletes.
                self.cycle_distance = self
                    .cycle_distance
                    .checked_add(1)
                    .ok_or_else(|| Error::Corrupt("index traversal overflow".into()))?;
                if self.next == self.cycle_checkpoint {
                    return Err(Error::Corrupt("B+Tree leaf chain cycle".into()));
                }
                if self.cycle_distance == self.cycle_power {
                    self.cycle_checkpoint = self.next;
                    self.cycle_power = self.cycle_power.saturating_mul(2);
                    self.cycle_distance = 0;
                }
                self.id = self.next;
                self.loaded = false;
                self.entries.clear();
            }
        }
        Ok(output)
    }
}
impl BTree {
    pub fn create(store: &mut impl PageStore) -> Result<Self> {
        let anchor = store.allocate_page()?;
        let root = store.allocate_page()?;
        let tree = Self { anchor };
        tree.write_node(
            store,
            root,
            &Node::Leaf {
                next: 0,
                entries: Vec::new(),
            },
        )?;
        tree.set_root(store, root)?;
        Ok(tree)
    }
    fn set_root(&self, store: &mut impl PageStore, root: PageId) -> Result<()> {
        let mut bytes = b"BTA1".to_vec();
        bytes.extend_from_slice(&root.to_le_bytes());
        store.write_owned_page(Page::new(self.anchor, ANCHOR_KIND, bytes)?)
    }
    fn root(&self, store: &mut impl PageStore) -> Result<PageId> {
        store.with_page(self.anchor, |page| {
            if page.kind != ANCHOR_KIND {
                return Err(Error::Corrupt("invalid B+Tree anchor kind".into()));
            }
            let mut d = Decoder::new(&page.payload);
            if d.take(4)? != b"BTA1" {
                return Err(Error::Corrupt("invalid B+Tree anchor magic".into()));
            }
            let root = d.u64()?;
            d.finish()?;
            if root < 2 || root == self.anchor {
                return Err(Error::Corrupt("invalid B+Tree root".into()));
            }
            Ok(root)
        })
    }
    fn load(&self, store: &mut impl PageStore, id: PageId) -> Result<Node> {
        Node::decode(&store.read_page(id)?, self.anchor)
    }
    fn write_node(&self, store: &mut impl PageStore, id: PageId, node: &Node) -> Result<()> {
        store.write_owned_page(node.encode(id, self.anchor)?)
    }
    fn leaf_for(&self, store: &mut impl PageStore, key: i64) -> Result<PageId> {
        self.leaf_node(store, key).map(|(id, _)| id)
    }
    fn leaf_node(&self, store: &mut impl PageStore, key: i64) -> Result<(PageId, Node)> {
        let mut id = self.root(store)?;
        // The height limit bounds the complete path. Keep exactly the same
        // cycle detection without allocating/hashing a set on each lookup.
        let mut visited = [0; MAX_HEIGHT];
        for depth in 0..MAX_HEIGHT {
            if visited[..depth].contains(&id) {
                return Err(Error::Corrupt("B+Tree cycle".into()));
            }
            visited[depth] = id;
            match self.load(store, id)? {
                node @ Node::Leaf { .. } => return Ok((id, node)),
                Node::Internal { keys, children } => {
                    id = children[keys.partition_point(|v| *v <= key)];
                }
            }
        }
        Err(Error::Corrupt("B+Tree exceeds height limit".into()))
    }
    pub fn get(&self, store: &mut impl PageStore, key: i64) -> Result<Option<RecordId>> {
        let mut id = self.root(store)?;
        let mut visited = [0; MAX_HEIGHT];
        for depth in 0..MAX_HEIGHT {
            if visited[..depth].contains(&id) {
                return Err(Error::Corrupt("B+Tree cycle".into()));
            }
            visited[depth] = id;
            let step = if depth <= 1 && !store.has_zero_copy_store() {
                store.with_page(id, |page| Node::step(page, self.anchor, key))?
            } else {
                store.with_point_page(id, |kind, payload| {
                    Node::step_raw(kind, payload, self.anchor, key)
                })?
            };
            match step {
                LookupStep::Leaf(found) => return Ok(found),
                LookupStep::Child(child) => id = child,
            }
        }
        Err(Error::Corrupt("B+Tree exceeds height limit".into()))
    }
    /// Largest live key. Sparse empty leaves left by deletion are skipped;
    /// the normal append-only case reads just the rightmost root-to-leaf path.
    pub fn last_entry(&self, store: &mut impl PageStore) -> Result<Option<(i64, RecordId)>> {
        let root = self.root(store)?;
        self.last_node(
            store,
            root,
            Bound::Unbounded,
            Bound::Unbounded,
            0,
            &mut HashSet::new(),
        )
    }
    fn last_node(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        lower: Bound<i64>,
        upper: Bound<i64>,
        depth: usize,
        visited: &mut HashSet<PageId>,
    ) -> Result<Option<(i64, RecordId)>> {
        if depth >= MAX_HEIGHT || !visited.insert(id) {
            return Err(Error::Corrupt("B+Tree maximum path cycle or height".into()));
        }
        let contains = |key: i64| {
            let lo = match lower {
                Bound::Unbounded => true,
                Bound::Included(n) => key >= n,
                Bound::Excluded(n) => key > n,
            };
            let hi = match upper {
                Bound::Unbounded => true,
                Bound::Included(n) => key <= n,
                Bound::Excluded(n) => key < n,
            };
            lo && hi
        };
        match self.load(store, id)? {
            Node::Leaf { entries, .. } => {
                if entries.first().is_some_and(|(k, _)| !contains(*k))
                    || entries.last().is_some_and(|(k, _)| !contains(*k))
                {
                    return Err(Error::Corrupt(
                        "B+Tree maximum leaf outside parent bounds".into(),
                    ));
                }
                Ok(entries.last().copied())
            }
            Node::Internal { keys, children } => {
                if keys.iter().any(|k| !contains(*k)) {
                    return Err(Error::Corrupt(
                        "B+Tree maximum separator outside parent bounds".into(),
                    ));
                }
                for i in (0..children.len()).rev() {
                    let lo = if i == 0 {
                        lower
                    } else {
                        Bound::Included(keys[i - 1])
                    };
                    let hi = if i == keys.len() {
                        upper
                    } else {
                        Bound::Excluded(keys[i])
                    };
                    if let Some(entry) =
                        self.last_node(store, children[i], lo, hi, depth + 1, visited)?
                    {
                        return Ok(Some(entry));
                    }
                }
                Ok(None)
            }
        }
    }
    /// Resolve a batch of keys in input order, including misses and duplicates.
    /// A node shared by multiple search paths is decoded and validated together.
    pub fn get_many(
        &self,
        store: &mut impl PageStore,
        keys: &[i64],
    ) -> Result<Vec<Option<RecordId>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut queries: Vec<_> = keys.iter().copied().zip(0..keys.len()).collect();
        if !keys.is_sorted() {
            queries.sort_unstable_by_key(|&(key, _)| key);
        }
        let mut found = vec![None; keys.len()];
        let root = self.root(store)?;
        self.lookup_sorted(store, root, &queries, &mut found, &mut [0; MAX_HEIGHT], 0)?;
        Ok(found)
    }
    fn lookup_sorted(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        mut queries: &[(i64, usize)],
        found: &mut [Option<RecordId>],
        path: &mut [PageId; MAX_HEIGHT],
        depth: usize,
    ) -> Result<()> {
        if depth == MAX_HEIGHT {
            return Err(Error::Corrupt("B+Tree exceeds height limit".into()));
        }
        if path[..depth].contains(&id) {
            return Err(Error::Corrupt("B+Tree cycle".into()));
        }
        path[depth] = id;
        match store.with_page(id, |page| Node::decode(page, self.anchor))? {
            Node::Leaf { entries, .. } => {
                let mut entries = entries.iter().peekable();
                for &(key, index) in queries {
                    while entries.peek().is_some_and(|entry| entry.0 < key) {
                        entries.next();
                    }
                    if let Some(entry) = entries.peek()
                        && entry.0 == key
                    {
                        found[index] = Some(entry.1);
                    }
                }
            }
            Node::Internal { keys, children } => {
                while let Some(&(key, _)) = queries.first() {
                    let child = keys.partition_point(|separator| *separator <= key);
                    let end = keys.get(child).map_or(queries.len(), |&upper| {
                        queries.partition_point(|&(key, _)| key < upper)
                    });
                    let (group, rest) = queries.split_at(end);
                    self.lookup_sorted(store, children[child], group, found, path, depth + 1)?;
                    queries = rest;
                }
            }
        }
        Ok(())
    }
    pub fn insert(&self, store: &mut impl PageStore, key: i64, rid: RecordId) -> Result<()> {
        if rid.page < 2 || rid.generation == 0 {
            return Err(Error::Invalid("invalid record ID".into()));
        }
        let root = self.root(store)?;
        if let Some((separator, right)) = self.insert_node(store, root, key, rid, 0)? {
            let new_root = store.allocate_page()?;
            self.write_node(
                store,
                new_root,
                &Node::Internal {
                    keys: vec![separator],
                    children: vec![root, right],
                },
            )?;
            self.set_root(store, new_root)?;
        }
        Ok(())
    }
    /// Bulk append sorted keys to a validated rightmost leaf. Unsorted input,
    /// interior insertions and splits use the existing general tree algorithm.
    /// Like insert(), this requires the caller's statement-atomic overlay.
    // Retain canonical leaf bytes after validating every field on the path.
    fn leaf_page(&self, store: &mut impl PageStore, key: i64) -> Result<Page> {
        let mut id = self.root(store)?;
        let mut visited = [0; MAX_HEIGHT];
        for depth in 0..MAX_HEIGHT {
            if visited[..depth].contains(&id) {
                return Err(Error::Corrupt("B+Tree cycle".into()));
            }
            visited[depth] = id;
            let page = store.read_page(id)?;
            match Node::step(&page, self.anchor, key)? {
                LookupStep::Leaf(_) => return Ok(page),
                LookupStep::Child(child) => id = child,
            }
        }
        Err(Error::Corrupt("B+Tree exceeds height limit".into()))
    }
    pub fn max_key(&self, store: &mut impl PageStore) -> Result<Option<i64>> {
        let mut id = self.root(store)?;
        let mut visited = [0; MAX_HEIGHT];
        for depth in 0..MAX_HEIGHT {
            if visited[..depth].contains(&id) {
                return Err(Error::Corrupt("B+Tree cycle".into()));
            }
            visited[depth] = id;
            match self.load(store, id)? {
                Node::Leaf { next, entries } => {
                    if next != 0 {
                        return Err(Error::Corrupt("rightmost leaf has non-zero next".into()));
                    }
                    return Ok(entries.last().map(|&(key, _)| key));
                }
                Node::Internal { children, .. } => {
                    id = *children.last().expect("nonempty internal node");
                }
            }
        }
        Err(Error::Corrupt("B+Tree exceeds height limit".into()))
    }
    /// Append strictly increasing cold entries directly to the rightmost leaf
    /// as packed `BTL2` leaves, falling back to `insert_batch` if keys overlap
    /// or are unsorted.
    pub fn append_sorted_cold_entries(
        &self,
        store: &mut impl PageStore,
        input: &[(i64, RecordId)],
    ) -> Result<()> {
        if input.is_empty() {
            return Ok(());
        }
        if input
            .iter()
            .any(|(_, rid)| rid.page < 2 || rid.generation == 0)
        {
            return Err(Error::Invalid("invalid record ID".into()));
        }
        if !input.windows(2).all(|w| w[0].0 < w[1].0) {
            return self.insert_batch(store, input);
        }
        let root = self.root(store)?;
        let mut id = root;
        let mut visited = [0; MAX_HEIGHT];
        let mut path: Vec<(PageId, usize, Vec<i64>, Vec<PageId>)> = Vec::with_capacity(MAX_HEIGHT);
        for depth in 0..MAX_HEIGHT {
            if visited[..depth].contains(&id) {
                return Err(Error::Corrupt("B+Tree cycle".into()));
            }
            visited[depth] = id;
            match self.load(store, id)? {
                Node::Leaf { next, mut entries } => {
                    if next != 0 {
                        return Err(Error::Corrupt("rightmost leaf has non-zero next".into()));
                    }
                    if entries
                        .last()
                        .is_some_and(|&(last_k, _)| last_k >= input[0].0)
                    {
                        return self.insert_batch(store, input);
                    }
                    entries.extend_from_slice(input);
                    let mut pending_splits =
                        self.write_leaf_or_split_target(store, id, 0, entries, BTL2_TARGET_BYTES)?;
                    while let Some((parent_id, child_idx, keys, children)) = path.pop() {
                        if pending_splits.is_empty() {
                            return Ok(());
                        }
                        pending_splits = self.insert_child_splits(
                            store,
                            parent_id,
                            keys,
                            children,
                            vec![(child_idx, pending_splits)],
                        )?;
                    }
                    if !pending_splits.is_empty() {
                        self.apply_root_splits(store, root, pending_splits)?;
                    }
                    return Ok(());
                }
                Node::Internal { keys, children } => {
                    let child_idx = children.len() - 1;
                    let next_id = children[child_idx];
                    path.push((id, child_idx, keys, children));
                    id = next_id;
                }
            }
        }
        Err(Error::Corrupt("B+Tree exceeds height limit".into()))
    }
    pub fn insert_batch(
        &self,
        store: &mut impl PageStore,
        input: &[(i64, RecordId)],
    ) -> Result<()> {
        if input
            .iter()
            .any(|(_, rid)| rid.page < 2 || rid.generation == 0)
        {
            return Err(Error::Invalid("invalid record ID".into()));
        }
        if !input.windows(2).all(|w| w[0].0 < w[1].0) {
            for (key, rid) in input {
                self.insert(store, *key, *rid)?;
            }
            return Ok(());
        }
        let mut position = 0;
        while position < input.len() {
            let mut page = self.leaf_page(store, input[position].0)?;
            // leaf_page validated kind, count, exact length, ordering and every RID.
            let bytes = &mut page.payload;
            let is_btl1 = &bytes[..4] == b"BTL1";
            let next = u64::from_le_bytes(bytes[12..20].try_into().expect("validated header"));
            let count =
                u16::from_le_bytes(bytes[20..22].try_into().expect("validated header")) as usize;
            let last = (is_btl1 && count > 0).then(|| {
                i64::from_le_bytes(
                    bytes[HEADER + (count - 1) * 24..HEADER + (count - 1) * 24 + 8]
                        .try_into()
                        .expect("validated leaf"),
                )
            });
            if is_btl1
                && next == 0
                && last.is_none_or(|last| last < input[position].0)
                && count < LEAF_CAPACITY
            {
                let added = (LEAF_CAPACITY - count).min(input.len() - position);
                bytes.reserve(added * 24);
                for (key, rid) in &input[position..position + added] {
                    bytes.extend_from_slice(&key.to_le_bytes());
                    bytes.extend_from_slice(&rid.page.to_le_bytes());
                    bytes.extend_from_slice(&rid.slot.to_le_bytes());
                    bytes.extend_from_slice(&rid.generation.to_le_bytes());
                    bytes.extend_from_slice(&0u16.to_le_bytes());
                }
                bytes[20..22].copy_from_slice(&((count + added) as u16).to_le_bytes());
                store.write_owned_page(page)?;
                position += added;
            } else {
                let (key, rid) = input[position];
                self.insert(store, key, rid)?;
                position += 1;
            }
        }
        Ok(())
    }
    fn insert_node(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        key: i64,
        rid: RecordId,
        depth: usize,
    ) -> Result<Option<(i64, PageId)>> {
        if depth >= MAX_HEIGHT {
            return Err(Error::Corrupt("B+Tree height or cycle".into()));
        }
        let mut page = store.read_page(id)?;
        let is_btl1 = &page.payload[..4] == b"BTL1";
        match Node::decode(&page, self.anchor)? {
            Node::Leaf { next, mut entries } => {
                let index = match entries.binary_search_by_key(&key, |(k, _)| *k) {
                    Ok(_) => return Err(Error::Invalid("duplicate unique index key".into())),
                    Err(index) => index,
                };
                if is_btl1 && entries.len() < LEAF_CAPACITY {
                    // The complete node has been validated above. Insert one
                    // fixed-size entry in its canonical bytes instead of
                    // serializing every unchanged entry in the leaf again.
                    let offset = HEADER + index * 24;
                    let end = page.payload.len();
                    page.payload.resize(end + 24, 0);
                    page.payload.copy_within(offset..end, offset + 24);
                    let target = &mut page.payload[offset..offset + 24];
                    target[..8].copy_from_slice(&key.to_le_bytes());
                    target[8..16].copy_from_slice(&rid.page.to_le_bytes());
                    target[16..18].copy_from_slice(&rid.slot.to_le_bytes());
                    target[18..22].copy_from_slice(&rid.generation.to_le_bytes());
                    target[22..24].fill(0);
                    page.payload[20..22]
                        .copy_from_slice(&((entries.len() + 1) as u16).to_le_bytes());
                    store.write_owned_page(page)?;
                    return Ok(None);
                }
                if !is_btl1 && next == 0 && index == entries.len() {
                    let right = store.allocate_page()?;
                    page.payload[12..20].copy_from_slice(&right.to_le_bytes());
                    store.write_owned_page(page)?;
                    self.write_node(
                        store,
                        right,
                        &Node::Leaf {
                            next: 0,
                            entries: vec![(key, rid)],
                        },
                    )?;
                    return Ok(Some((key, right)));
                }
                entries.insert(index, (key, rid));
                if !is_btl1
                    && entries.len() <= BTL2_MAX_ENTRIES
                    && let Ok(encoded) = encode_btl2_page(id, self.anchor, next, &entries)
                {
                    store.write_owned_page(encoded)?;
                    return Ok(None);
                }
                // Ascending inserts cannot fill the old half of a balanced
                // split again. Seal the full rightmost leaf and start a new
                // one; interior/random insertions retain balanced splitting.
                let split = if next == 0 && index + 1 == entries.len() {
                    entries.len() - 1
                } else if !is_btl1 {
                    let chunks = btl2_chunks(&entries, MAX_PAYLOAD - 64);
                    if chunks.len() == 2 {
                        chunks[0].len()
                    } else {
                        entries.len() / 2
                    }
                } else {
                    entries.len() / 2
                };
                let right_entries = entries.split_off(split);
                let separator = right_entries[0].0;
                let right = store.allocate_page()?;
                self.write_node(
                    store,
                    right,
                    &Node::Leaf {
                        next,
                        entries: right_entries,
                    },
                )?;
                self.write_node(
                    store,
                    id,
                    &Node::Leaf {
                        next: right,
                        entries,
                    },
                )?;
                Ok(Some((separator, right)))
            }
            Node::Internal {
                mut keys,
                mut children,
            } => {
                let index = keys.partition_point(|v| *v <= key);
                if let Some((separator, right)) =
                    self.insert_node(store, children[index], key, rid, depth + 1)?
                {
                    keys.insert(index, separator);
                    children.insert(index + 1, right);
                    if keys.len() <= INTERNAL_CAPACITY {
                        self.write_node(store, id, &Node::Internal { keys, children })?;
                        return Ok(None);
                    }
                    let mid = keys.len() / 2;
                    let right_keys = keys.split_off(mid + 1);
                    let separator = keys.pop().expect("split has separator");
                    let right_children = children.split_off(mid + 1);
                    let right = store.allocate_page()?;
                    self.write_node(
                        store,
                        right,
                        &Node::Internal {
                            keys: right_keys,
                            children: right_children,
                        },
                    )?;
                    self.write_node(store, id, &Node::Internal { keys, children })?;
                    return Ok(Some((separator, right)));
                }
                Ok(None)
            }
        }
    }
    pub fn delete(&self, store: &mut impl PageStore, key: i64) -> Result<bool> {
        Ok(self.remove(store, key)?.is_some())
    }
    fn write_leaf_or_split(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        next: PageId,
        entries: Vec<(i64, RecordId)>,
    ) -> Result<Vec<(i64, PageId)>> {
        self.write_leaf_or_split_target(store, id, next, entries, MAX_PAYLOAD)
    }
    fn write_leaf_or_split_target(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        next: PageId,
        entries: Vec<(i64, RecordId)>,
        target_bytes: usize,
    ) -> Result<Vec<(i64, PageId)>> {
        if entries.len() <= LEAF_CAPACITY {
            self.write_node(store, id, &Node::Leaf { next, entries })?;
            return Ok(Vec::new());
        }
        if entries.len() <= BTL2_MAX_ENTRIES
            && let Ok(encoded) = encode_btl2_page(id, self.anchor, next, &entries)
        {
            store.write_owned_page(encoded)?;
            return Ok(Vec::new());
        }
        let chunks = btl2_chunks(&entries, target_bytes);
        let k = chunks.len();
        let mut new_ids = Vec::with_capacity(k);
        new_ids.push(id);
        for _ in 1..k {
            new_ids.push(store.allocate_page()?);
        }
        let mut splits = Vec::with_capacity(k - 1);
        for (idx, chunk) in chunks.into_iter().enumerate() {
            let chunk_next = if idx + 1 < k { new_ids[idx + 1] } else { next };
            self.write_node(
                store,
                new_ids[idx],
                &Node::Leaf {
                    next: chunk_next,
                    entries: chunk.to_vec(),
                },
            )?;
            if idx > 0 {
                splits.push((chunk[0].0, new_ids[idx]));
            }
        }
        Ok(splits)
    }

    fn insert_child_splits(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        mut keys: Vec<i64>,
        mut children: Vec<PageId>,
        child_splits: Vec<(usize, Vec<(i64, PageId)>)>,
    ) -> Result<Vec<(i64, PageId)>> {
        for (child_idx, splits) in child_splits.into_iter().rev() {
            let mut s_keys = Vec::with_capacity(splits.len());
            let mut s_pages = Vec::with_capacity(splits.len());
            for (k, p) in splits {
                s_keys.push(k);
                s_pages.push(p);
            }
            keys.splice(child_idx..child_idx, s_keys);
            children.splice(child_idx + 1..child_idx + 1, s_pages);
        }
        if keys.len() <= INTERNAL_CAPACITY {
            self.write_node(store, id, &Node::Internal { keys, children })?;
            return Ok(Vec::new());
        }
        let total = children.len();
        let max_children = INTERNAL_CAPACITY + 1;
        let num_chunks = total.div_ceil(max_children);
        let base = total / num_chunks;
        let rem = total % num_chunks;
        let mut parent_splits = Vec::with_capacity(num_chunks - 1);
        let mut cursor = 0usize;
        for chunk_idx in 0..num_chunks {
            let len = base + usize::from(chunk_idx < rem);
            let node = Node::Internal {
                keys: keys[cursor..cursor + len - 1].to_vec(),
                children: children[cursor..cursor + len].to_vec(),
            };
            if chunk_idx == 0 {
                self.write_node(store, id, &node)?;
            } else {
                let right = store.allocate_page()?;
                self.write_node(store, right, &node)?;
                parent_splits.push((keys[cursor - 1], right));
            }
            cursor += len;
        }
        Ok(parent_splits)
    }

    fn apply_root_splits(
        &self,
        store: &mut impl PageStore,
        mut root: PageId,
        mut splits: Vec<(i64, PageId)>,
    ) -> Result<()> {
        while !splits.is_empty() {
            let mut children = Vec::with_capacity(1 + splits.len());
            children.push(root);
            let mut keys = Vec::with_capacity(splits.len());
            for (k, p) in splits {
                keys.push(k);
                children.push(p);
            }
            if keys.len() <= INTERNAL_CAPACITY {
                let new_root = store.allocate_page()?;
                self.write_node(store, new_root, &Node::Internal { keys, children })?;
                self.set_root(store, new_root)?;
                return Ok(());
            }
            let total = children.len();
            let max_children = INTERNAL_CAPACITY + 1;
            let num_chunks = total.div_ceil(max_children);
            let base = total / num_chunks;
            let rem = total % num_chunks;
            let mut next_splits = Vec::with_capacity(num_chunks - 1);
            let mut cursor = 0usize;
            let mut first_parent = 0;
            for chunk_idx in 0..num_chunks {
                let len = base + usize::from(chunk_idx < rem);
                let node = Node::Internal {
                    keys: keys[cursor..cursor + len - 1].to_vec(),
                    children: children[cursor..cursor + len].to_vec(),
                };
                let page_id = store.allocate_page()?;
                self.write_node(store, page_id, &node)?;
                if chunk_idx == 0 {
                    first_parent = page_id;
                } else {
                    next_splits.push((keys[cursor - 1], page_id));
                }
                cursor += len;
            }
            root = first_parent;
            splits = next_splits;
        }
        Ok(())
    }

    /// Return the record actually unlinked so callers can check its identity
    /// in the same traversal that stages the leaf change.
    pub fn remove(&self, store: &mut impl PageStore, key: i64) -> Result<Option<RecordId>> {
        let root = self.root(store)?;
        let (removed, splits) = self.remove_node(store, root, key, 0)?;
        if !splits.is_empty() {
            self.apply_root_splits(store, root, splits)?;
        }
        Ok(removed)
    }
    #[allow(clippy::type_complexity)]
    fn remove_node(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        key: i64,
        depth: usize,
    ) -> Result<(Option<RecordId>, Vec<(i64, PageId)>)> {
        if depth >= MAX_HEIGHT {
            return Err(Error::Corrupt("B+Tree exceeds height limit".into()));
        }
        match self.load(store, id)? {
            Node::Leaf { next, mut entries } => {
                let Ok(index) = entries.binary_search_by_key(&key, |(k, _)| *k) else {
                    return Ok((None, Vec::new()));
                };
                let (_, removed) = entries.remove(index);
                let splits = self.write_leaf_or_split(store, id, next, entries)?;
                Ok((Some(removed), splits))
            }
            Node::Internal { keys, children } => {
                let child_idx = keys.partition_point(|v| *v <= key);
                let (removed, splits) =
                    self.remove_node(store, children[child_idx], key, depth + 1)?;
                let parent_splits = if splits.is_empty() {
                    Vec::new()
                } else {
                    self.insert_child_splits(store, id, keys, children, vec![(child_idx, splits)])?
                };
                Ok((removed, parent_splits))
            }
        }
    }
    /// Remove every `(key, expected)` pair in one tree traversal, rewriting each
    /// touched leaf page once instead of walking from the root per entry.
    pub fn remove_matching_batch(
        &self,
        store: &mut impl PageStore,
        targets: &[(i64, RecordId)],
    ) -> Result<()> {
        if targets.is_empty() {
            return Ok(());
        }
        let mut sorted = targets.to_vec();
        if !sorted.windows(2).all(|w| w[0].0 < w[1].0) {
            sorted.sort_unstable_by_key(|&(key, _)| key);
            if sorted.windows(2).any(|w| w[0].0 == w[1].0) {
                return Err(Error::Invalid("duplicate key in batch removal".into()));
            }
        }
        let root = self.root(store)?;
        let splits = self.remove_sorted(store, root, &sorted, &mut [0; MAX_HEIGHT], 0)?;
        if !splits.is_empty() {
            self.apply_root_splits(store, root, splits)?;
        }
        Ok(())
    }
    fn remove_sorted(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        mut targets: &[(i64, RecordId)],
        path: &mut [PageId; MAX_HEIGHT],
        depth: usize,
    ) -> Result<Vec<(i64, PageId)>> {
        if depth == MAX_HEIGHT {
            return Err(Error::Corrupt("B+Tree exceeds height limit".into()));
        }
        if path[..depth].contains(&id) {
            return Err(Error::Corrupt("B+Tree cycle".into()));
        }
        path[depth] = id;
        let page = store.read_page(id)?;
        match Node::decode(&page, self.anchor)? {
            Node::Leaf { next, entries } => {
                let mut updated = Vec::with_capacity(entries.len().saturating_sub(targets.len()));
                let mut target_idx = 0;
                for (key, rid) in entries {
                    if target_idx < targets.len() && targets[target_idx].0 < key {
                        return Err(Error::Invalid("missing key in batch removal".into()));
                    }
                    if target_idx < targets.len() && targets[target_idx].0 == key {
                        if targets[target_idx].1 != rid {
                            return Err(Error::Invalid(
                                "record ID mismatch in batch removal".into(),
                            ));
                        }
                        target_idx += 1;
                    } else {
                        updated.push((key, rid));
                    }
                }
                if target_idx != targets.len() {
                    return Err(Error::Invalid("missing key in batch removal".into()));
                }
                self.write_leaf_or_split(store, id, next, updated)
            }
            Node::Internal { keys, children } => {
                let mut child_splits = Vec::new();
                while let Some(&(key, _)) = targets.first() {
                    let child = keys.partition_point(|separator| *separator <= key);
                    let end = keys.get(child).map_or(targets.len(), |&upper| {
                        targets.partition_point(|&(key, _)| key < upper)
                    });
                    let (group, rest) = targets.split_at(end);
                    let splits =
                        self.remove_sorted(store, children[child], group, path, depth + 1)?;
                    if !splits.is_empty() {
                        child_splits.push((child, splits));
                    }
                    targets = rest;
                }
                if child_splits.is_empty() {
                    Ok(Vec::new())
                } else {
                    self.insert_child_splits(store, id, keys, children, child_splits)
                }
            }
        }
    }
    /// Update `(key, new_rid)` entries in one sorted tree traversal.
    pub fn update_matching_batch(
        &self,
        store: &mut impl PageStore,
        targets: &[(i64, RecordId)],
    ) -> Result<()> {
        if targets.is_empty() {
            return Ok(());
        }
        if targets
            .iter()
            .any(|(_, rid)| rid.page < 2 || rid.generation == 0)
        {
            return Err(Error::Invalid("invalid record ID".into()));
        }
        let mut sorted = targets.to_vec();
        if !sorted.windows(2).all(|w| w[0].0 < w[1].0) {
            sorted.sort_unstable_by_key(|&(key, _)| key);
            if sorted.windows(2).any(|w| w[0].0 == w[1].0) {
                return Err(Error::Invalid("duplicate key in batch update".into()));
            }
        }
        let root = self.root(store)?;
        let splits = self.update_sorted(store, root, &sorted, &mut [0; MAX_HEIGHT], 0)?;
        if !splits.is_empty() {
            self.apply_root_splits(store, root, splits)?;
        }
        Ok(())
    }
    fn update_sorted(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        mut targets: &[(i64, RecordId)],
        path: &mut [PageId; MAX_HEIGHT],
        depth: usize,
    ) -> Result<Vec<(i64, PageId)>> {
        if depth == MAX_HEIGHT {
            return Err(Error::Corrupt("B+Tree exceeds height limit".into()));
        }
        if path[..depth].contains(&id) {
            return Err(Error::Corrupt("B+Tree cycle".into()));
        }
        path[depth] = id;
        let page = store.read_page(id)?;
        match Node::decode(&page, self.anchor)? {
            Node::Leaf { next, mut entries } => {
                let mut entry_idx = 0usize;
                for &(key, new_rid) in targets {
                    while entry_idx < entries.len() && entries[entry_idx].0 < key {
                        entry_idx += 1;
                    }
                    if entry_idx >= entries.len() || entries[entry_idx].0 != key {
                        return Err(Error::Invalid("missing key in batch update".into()));
                    }
                    entries[entry_idx].1 = new_rid;
                    entry_idx += 1;
                }
                self.write_leaf_or_split(store, id, next, entries)
            }
            Node::Internal { keys, children } => {
                let mut child_splits = Vec::new();
                while let Some(&(key, _)) = targets.first() {
                    let child = keys.partition_point(|separator| *separator <= key);
                    let end = keys.get(child).map_or(targets.len(), |&upper| {
                        targets.partition_point(|&(key, _)| key < upper)
                    });
                    let (group, rest) = targets.split_at(end);
                    let splits =
                        self.update_sorted(store, children[child], group, path, depth + 1)?;
                    if !splits.is_empty() {
                        child_splits.push((child, splits));
                    }
                    targets = rest;
                }
                if child_splits.is_empty() {
                    Ok(Vec::new())
                } else {
                    self.insert_child_splits(store, id, keys, children, child_splits)
                }
            }
        }
    }
    /// Collect every page owned by this B+Tree (anchor, internal nodes and leaves).
    pub fn collect_pages(&self, store: &mut impl PageStore) -> Result<Vec<PageId>> {
        let root = self.root(store)?;
        let mut visited = HashSet::new();
        let mut pages = vec![self.anchor];
        let mut leaves = Vec::new();
        let mut leaf_depth = None;
        self.check_node(
            store,
            root,
            Bound::Unbounded,
            Bound::Unbounded,
            0,
            &mut CheckState {
                visited: &mut visited,
                leaves: &mut leaves,
                leaf_depth: &mut leaf_depth,
            },
        )?;
        pages.extend(visited);
        Ok(pages)
    }

    fn leaf_meta_fast(
        &self,
        store: &mut impl PageStore,
        id: PageId,
    ) -> Result<(usize, PageId, bool, usize)> {
        store.with_page(id, |page| {
            let (header, mut d) = node_header(page, self.anchor)?;
            let plen = page.payload.len();
            match header {
                NodeHeader::Leaf {
                    next,
                    count,
                    compressed: false,
                } => {
                    d.take(count * 24)?;
                    d.finish()?;
                    Ok((count, next, false, plen))
                }
                NodeHeader::Leaf {
                    next,
                    count,
                    compressed: true,
                } => {
                    visit_btl2_runs(&mut d, count, |_, _, _| {})?;
                    d.finish()?;
                    Ok((count, next, true, plen))
                }
                NodeHeader::Internal { .. } => {
                    Err(Error::Corrupt("expected B+Tree leaf node".into()))
                }
            }
        })
    }

    fn height_and_leaves(&self, store: &mut impl PageStore) -> Result<(usize, Vec<PageId>)> {
        let root = self.root(store)?;
        let mut id = root;
        let mut height = 0usize;
        let mut level_nodes = vec![id];
        let mut visited = HashSet::new();
        visited.insert(id);
        loop {
            if height >= MAX_HEIGHT {
                return Err(Error::Corrupt("B+Tree exceeds height limit".into()));
            }
            match self.load(store, id)? {
                Node::Leaf { .. } => {
                    return Ok((height, level_nodes));
                }
                Node::Internal { .. } => {
                    height += 1;
                    let mut next_level = Vec::new();
                    for node_id in level_nodes {
                        let Node::Internal { children, .. } = self.load(store, node_id)? else {
                            return Err(Error::Corrupt("unbalanced B+Tree height".into()));
                        };
                        for child in children {
                            if !visited.insert(child) {
                                return Err(Error::Corrupt("B+Tree cycle".into()));
                            }
                            next_level.push(child);
                        }
                    }
                    id = next_level[0];
                    level_nodes = next_level;
                }
            }
        }
    }

    #[cfg(test)]
    fn height_and_leaf_count(&self, store: &mut impl PageStore) -> Result<(usize, usize)> {
        let (height, leaves) = self.height_and_leaves(store)?;
        Ok((height, leaves.len()))
    }

    /// Cheap structural check using internal nodes + live row estimate.
    pub fn is_likely_sparse(&self, store: &mut impl PageStore, live_rows: u64) -> Result<bool> {
        let (height, leaves) = self.height_and_leaves(store)?;
        let leaf_count = leaves.len();
        if height == 0 || leaf_count < 4 {
            return Ok(false);
        }
        let samples = leaf_count.min(8);
        let mut cap_sum = 0u64;
        for s in 0..samples {
            let idx = s * (leaf_count - 1) / (samples - 1).max(1);
            let (cnt, _, compressed, plen) = self.leaf_meta_fast(store, leaves[idx])?;
            let est = if compressed {
                if plen >= BTL2_MIN_KEEP_BYTES {
                    cnt.max(LEAF_CAPACITY)
                } else {
                    BTL2_MAX_ENTRIES
                }
            } else {
                LEAF_CAPACITY
            };
            cap_sum += est as u64;
        }
        let avg_cap = (cap_sum / samples as u64).max(LEAF_CAPACITY as u64);
        let needed = live_rows.div_ceil(avg_cap);
        let capacity = (leaf_count as u64).saturating_mul(avg_cap);
        Ok(leaf_count as u64 >= needed + 2
            && live_rows.saturating_mul(4) <= capacity.saturating_mul(3))
    }

    fn find_prev_leaf(
        &self,
        store: &mut impl PageStore,
        stack: &[(PageId, usize)],
    ) -> Result<Option<PageId>> {
        let Some(&(anc_id, child_idx)) = stack.iter().rev().find(|&&(_, idx)| idx > 0) else {
            return Ok(None);
        };
        let Node::Internal { children, .. } = self.load(store, anc_id)? else {
            return Err(Error::Corrupt("expected internal B+Tree ancestor".into()));
        };
        let mut cur = children[child_idx - 1];
        for _ in 0..MAX_HEIGHT {
            match self.load(store, cur)? {
                Node::Leaf { .. } => return Ok(Some(cur)),
                Node::Internal { children, .. } => {
                    cur = *children.last().expect("nonempty internal node");
                }
            }
        }
        Err(Error::Corrupt("B+Tree exceeds height limit".into()))
    }

    fn fix_underflow_internal(
        &self,
        store: &mut impl PageStore,
        stack: &[(PageId, usize)],
        node_id: PageId,
        sole_child: PageId,
        freed: &mut Vec<PageId>,
    ) -> Result<()> {
        let Some((&(parent_id, idx), rest)) = stack.split_last() else {
            self.set_root(store, sole_child)?;
            freed.push(node_id);
            return Ok(());
        };
        let Node::Internal {
            mut keys,
            mut children,
        } = self.load(store, parent_id)?
        else {
            return Err(Error::Corrupt("expected internal B+Tree parent".into()));
        };
        let sib_idx = if idx + 1 < children.len() {
            idx + 1
        } else {
            idx - 1
        };
        let sib_id = children[sib_idx];
        let Node::Internal {
            keys: mut sk,
            children: mut sc,
        } = self.load(store, sib_id)?
        else {
            return Err(Error::Corrupt("expected internal B+Tree sibling".into()));
        };
        if sc.len() <= INTERNAL_CAPACITY {
            if sib_idx == idx + 1 {
                let sep = keys.remove(idx);
                children.remove(idx);
                sk.insert(0, sep);
                sc.insert(0, sole_child);
            } else {
                let sep = keys.remove(idx - 1);
                children.remove(idx);
                sk.push(sep);
                sc.push(sole_child);
            }
            self.write_node(
                store,
                sib_id,
                &Node::Internal {
                    keys: sk,
                    children: sc,
                },
            )?;
            freed.push(node_id);
            if children.len() == 1 {
                self.fix_underflow_internal(store, rest, parent_id, children[0], freed)?;
            } else {
                self.write_node(store, parent_id, &Node::Internal { keys, children })?;
            }
        } else if sib_idx == idx + 1 {
            let borrowed_child = sc.remove(0);
            let new_sep = sk.remove(0);
            let old_sep = std::mem::replace(&mut keys[idx], new_sep);
            self.write_node(
                store,
                node_id,
                &Node::Internal {
                    keys: vec![old_sep],
                    children: vec![sole_child, borrowed_child],
                },
            )?;
            self.write_node(
                store,
                sib_id,
                &Node::Internal {
                    keys: sk,
                    children: sc,
                },
            )?;
            self.write_node(store, parent_id, &Node::Internal { keys, children })?;
        } else {
            let borrowed_child = sc.pop().expect("nonempty sibling children");
            let new_sep = sk.pop().expect("nonempty sibling keys");
            let old_sep = std::mem::replace(&mut keys[idx - 1], new_sep);
            self.write_node(
                store,
                node_id,
                &Node::Internal {
                    keys: vec![old_sep],
                    children: vec![borrowed_child, sole_child],
                },
            )?;
            self.write_node(
                store,
                sib_id,
                &Node::Internal {
                    keys: sk,
                    children: sc,
                },
            )?;
            self.write_node(store, parent_id, &Node::Internal { keys, children })?;
        }
        Ok(())
    }

    /// Compacts at most one bounded sparse region of leaves (and empty/mergeable
    /// height-1 parents), preserving exact B+Tree balance, height uniformity, and
    /// leaf chain order, returning reclaimed `PageId`s for caller freelist push.
    pub fn compact_sparse_step(
        &self,
        store: &mut impl PageStore,
        max_writes: usize,
    ) -> Result<Vec<PageId>> {
        let budget = max_writes.max(520);
        let root = self.root(store)?;
        let mut height = 0usize;
        let mut cur = root;
        loop {
            if height >= MAX_HEIGHT {
                return Err(Error::Corrupt("B+Tree exceeds height limit".into()));
            }
            match self.load(store, cur)? {
                Node::Leaf { .. } => break,
                Node::Internal { children, .. } => {
                    height += 1;
                    cur = children[0];
                }
            }
        }
        if height == 0 {
            return Ok(Vec::new());
        }
        if height == 1 {
            let Node::Internal { children, .. } = self.load(store, root)? else {
                unreachable!()
            };
            let m = children.len();
            let mut total = 0usize;
            let mut has_btl2 = false;
            let mut sparse_btl2 = false;
            let mut has_empty = false;
            let mut btl1_count = 0usize;
            for &leaf_id in &children {
                let (cnt, _, compressed, plen) = self.leaf_meta_fast(store, leaf_id)?;
                if cnt == 0 {
                    has_empty = true;
                }
                if compressed {
                    has_btl2 = true;
                    if cnt < BTL2_MIN_KEEP_COUNT && plen < BTL2_MIN_KEEP_BYTES {
                        sparse_btl2 = true;
                    }
                } else {
                    btl1_count += 1;
                }
                total += cnt;
            }
            if has_btl2 && !sparse_btl2 && !has_empty && btl1_count < 2 && total > LEAF_CAPACITY {
                return Ok(Vec::new());
            }
            if has_btl2 && total > LEAF_CAPACITY {
                let (_, freed) = self.compact_height1_parent_run(store, root, true, budget)?;
                return Ok(freed);
            }
            let needed = if has_btl2 {
                total.div_ceil(BTL2_MAX_ENTRIES)
            } else {
                total.div_ceil(LEAF_CAPACITY)
            };
            let should_compact =
                needed <= 1 || (needed < m && (m - needed >= 2 || needed * 4 <= m * 3));
            if !should_compact {
                return Ok(Vec::new());
            }
            let mut entries = Vec::with_capacity(total);
            for &leaf_id in &children {
                let Node::Leaf { entries: le, .. } = self.load(store, leaf_id)? else {
                    return Err(Error::Corrupt("expected leaf child at height 1".into()));
                };
                entries.extend(le);
            }
            let chunks: Vec<&[(i64, RecordId)]> = if has_btl2 {
                btl2_chunks(&entries, BTL2_TARGET_BYTES)
            } else {
                entries.chunks(LEAF_CAPACITY).collect()
            };
            let actual_needed = chunks.len();
            if entries.is_empty() || actual_needed <= 1 {
                self.write_node(store, children[0], &Node::Leaf { next: 0, entries })?;
                self.set_root(store, children[0])?;
                let mut freed = Vec::with_capacity(m);
                freed.push(root);
                freed.extend_from_slice(&children[1..]);
                return Ok(freed);
            }
            if actual_needed >= m {
                return Ok(Vec::new());
            }
            let mut keys = Vec::with_capacity(actual_needed - 1);
            for (idx, chunk) in chunks.iter().enumerate() {
                if idx > 0 {
                    keys.push(chunk[0].0);
                }
                let next = if idx + 1 < actual_needed {
                    children[idx + 1]
                } else {
                    0
                };
                self.write_node(
                    store,
                    children[idx],
                    &Node::Leaf {
                        next,
                        entries: chunk.to_vec(),
                    },
                )?;
            }
            self.write_node(
                store,
                root,
                &Node::Internal {
                    keys,
                    children: children[..actual_needed].to_vec(),
                },
            )?;
            return Ok(children[actual_needed..].to_vec());
        }
        let mut stack = Vec::with_capacity(height);
        Ok(self
            .compact_level_h2(store, root, height, &mut stack, budget)?
            .unwrap_or_default())
    }

    /// Compacts only the rightmost leaf parent path in O(1) internal steps,
    /// keeping appended cold flushes compacted without scanning older leaves.
    pub fn compact_rightmost_cold_leaves(&self, store: &mut impl PageStore) -> Result<Vec<PageId>> {
        let budget = 520usize;
        let root = self.root(store)?;
        let mut path = Vec::with_capacity(MAX_HEIGHT);
        let mut cur = root;
        loop {
            if path.len() >= MAX_HEIGHT {
                return Err(Error::Corrupt("B+Tree exceeds height limit".into()));
            }
            match self.load(store, cur)? {
                Node::Leaf { .. } => break,
                Node::Internal { children, .. } => {
                    let idx = children.len() - 1;
                    path.push((cur, idx));
                    cur = children[idx];
                }
            }
        }
        let height = path.len();
        if height == 0 {
            return Ok(Vec::new());
        }
        if height == 1 {
            let (_, freed) = self.compact_height1_parent_run(store, root, true, budget)?;
            return Ok(freed);
        }
        let (g_id, _) = path[height - 2];
        let stack = &path[..height - 2];
        let Node::Internal {
            keys: mut g_keys,
            children: mut g_children,
        } = self.load(store, g_id)?
        else {
            return Err(Error::Corrupt("expected height-2 internal node".into()));
        };
        let last_p = *g_children.last().expect("nonempty internal node");
        let (last_len, freed) = self.compact_height1_parent_run(store, last_p, false, budget)?;
        if !freed.is_empty() {
            return Ok(freed);
        }
        if g_children.len() >= 2 {
            let prev_idx = g_children.len() - 2;
            let Node::Internal {
                children: prev_children,
                ..
            } = self.load(store, g_children[prev_idx])?
            else {
                return Err(Error::Corrupt("expected height-1 internal node".into()));
            };
            if prev_children.len() + last_len <= INTERNAL_CAPACITY + 1 {
                let last_idx = g_children.len() - 1;
                let merged_freed = self.merge_parent_range(
                    store,
                    g_id,
                    &mut g_keys,
                    &mut g_children,
                    stack,
                    prev_idx,
                    last_idx,
                )?;
                return Ok(merged_freed);
            }
        }
        Ok(Vec::new())
    }

    /// Compacts runs of uncompressed `BTL1` or partial `BTL2` leaves into
    /// dense `BTL2` leaves, then merges underfull height-1 internal parents
    /// without re-reading already-packed `BTL2` leaves.
    pub fn compact_cold_leaves_step(
        &self,
        store: &mut impl PageStore,
        max_writes: usize,
    ) -> Result<Vec<PageId>> {
        let budget = max_writes.max(256);
        let root = self.root(store)?;
        let mut height = 0usize;
        let mut cur = root;
        loop {
            if height >= MAX_HEIGHT {
                return Err(Error::Corrupt("B+Tree exceeds height limit".into()));
            }
            match self.load(store, cur)? {
                Node::Leaf { .. } => break,
                Node::Internal { children, .. } => {
                    height += 1;
                    cur = children[0];
                }
            }
        }
        if height == 0 {
            return Ok(Vec::new());
        }
        if height == 1 {
            let (_, freed) = self.compact_height1_parent_run(store, root, true, budget)?;
            return Ok(freed);
        }
        let mut stack = Vec::with_capacity(height);
        Ok(self
            .compact_cold_h2(store, root, height, &mut stack, budget)?
            .unwrap_or_default())
    }

    fn compact_height1_parent_run(
        &self,
        store: &mut impl PageStore,
        p_id: PageId,
        allow_collapse_root: bool,
        budget: usize,
    ) -> Result<(usize, Vec<PageId>)> {
        let Node::Internal {
            keys: mut p_keys,
            children: mut p_children,
        } = self.load(store, p_id)?
        else {
            return Err(Error::Corrupt("expected height-1 internal node".into()));
        };
        let orig_len = p_children.len();
        let mut start_idx = 0usize;
        while let Some((a, b, mut entries, after_next)) = self.find_compactable_leaf_run(
            store,
            &p_children,
            start_idx,
            budget,
            allow_collapse_root,
        )? {
            if entries.is_empty() {
                if allow_collapse_root && a == 0 && b == orig_len {
                    self.write_node(store, p_children[0], &Node::Leaf { next: 0, entries })?;
                    self.set_root(store, p_children[0])?;
                    let mut freed = Vec::with_capacity(orig_len);
                    freed.push(p_id);
                    freed.extend_from_slice(&p_children[1..]);
                    return Ok((1, freed));
                }
                if allow_collapse_root && a == 0 && b < orig_len {
                    let remaining = orig_len - b;
                    if remaining == 1 {
                        self.set_root(store, p_children[b])?;
                        let mut freed = Vec::with_capacity(b + 1);
                        freed.push(p_id);
                        freed.extend_from_slice(&p_children[0..b]);
                        return Ok((1, freed));
                    }
                    let freed = p_children[0..b].to_vec();
                    p_keys.drain(0..b);
                    p_children.drain(0..b);
                    self.write_node(
                        store,
                        p_id,
                        &Node::Internal {
                            keys: p_keys,
                            children: p_children,
                        },
                    )?;
                    return Ok((remaining, freed));
                }
                let keep = if !allow_collapse_root && orig_len - (b - a) + 1 < 2 {
                    2
                } else {
                    1
                };
                if b - a <= keep {
                    start_idx = b;
                    continue;
                }
                if keep == 1 {
                    self.write_node(
                        store,
                        p_children[a],
                        &Node::Leaf {
                            next: after_next,
                            entries: Vec::new(),
                        },
                    )?;
                    let freed = p_children[a + 1..b].to_vec();
                    p_keys.drain(a..b - 1);
                    p_children.drain(a + 1..b);
                    let remaining = p_children.len();
                    self.write_node(
                        store,
                        p_id,
                        &Node::Internal {
                            keys: p_keys,
                            children: p_children,
                        },
                    )?;
                    return Ok((remaining, freed));
                }
                self.write_node(
                    store,
                    p_children[0],
                    &Node::Leaf {
                        next: p_children[1],
                        entries: Vec::new(),
                    },
                )?;
                self.write_node(
                    store,
                    p_children[1],
                    &Node::Leaf {
                        next: after_next,
                        entries: Vec::new(),
                    },
                )?;
                let freed = p_children[2..orig_len].to_vec();
                p_keys.truncate(1);
                p_children.truncate(2);
                self.write_node(
                    store,
                    p_id,
                    &Node::Internal {
                        keys: p_keys,
                        children: p_children,
                    },
                )?;
                return Ok((2, freed));
            }
            let mut chunks: Vec<Vec<(i64, RecordId)>> = btl2_chunks(&entries, BTL2_TARGET_BYTES)
                .into_iter()
                .map(|c| c.to_vec())
                .collect();
            if allow_collapse_root && a == 0 && b == orig_len && chunks.len() == 1 {
                self.write_node(store, p_children[0], &Node::Leaf { next: 0, entries })?;
                self.set_root(store, p_children[0])?;
                let mut freed = Vec::with_capacity(orig_len);
                freed.push(p_id);
                freed.extend_from_slice(&p_children[1..]);
                return Ok((1, freed));
            }
            let mut k = chunks.len();
            if !allow_collapse_root && orig_len - (b - a) + k < 2 {
                if b - a > 2 && entries.len() >= 2 && k == 1 {
                    let mid = entries.len() / 2;
                    let right = entries.split_off(mid);
                    chunks = vec![entries, right];
                    k = 2;
                } else {
                    start_idx = b;
                    continue;
                }
            }
            if k >= b - a {
                start_idx = b;
                continue;
            }
            let mut inner_seps = Vec::with_capacity(k - 1);
            for (idx, chunk) in chunks.into_iter().enumerate() {
                if idx > 0 {
                    inner_seps.push(chunk[0].0);
                }
                let next = if idx + 1 < k {
                    p_children[a + idx + 1]
                } else {
                    after_next
                };
                self.write_node(
                    store,
                    p_children[a + idx],
                    &Node::Leaf {
                        next,
                        entries: chunk,
                    },
                )?;
            }
            let freed = p_children[a + k..b].to_vec();
            p_keys.splice(a..b - 1, inner_seps);
            p_children.splice(a + k..b, std::iter::empty());
            let remaining = p_children.len();
            self.write_node(
                store,
                p_id,
                &Node::Internal {
                    keys: p_keys,
                    children: p_children,
                },
            )?;
            return Ok((remaining, freed));
        }
        Ok((orig_len, Vec::new()))
    }

    #[allow(clippy::too_many_arguments)]
    fn merge_parent_range(
        &self,
        store: &mut impl PageStore,
        node_id: PageId,
        g_keys: &mut Vec<i64>,
        g_children: &mut Vec<PageId>,
        stack: &[(PageId, usize)],
        a: usize,
        b: usize,
    ) -> Result<Vec<PageId>> {
        let mut merged_keys = Vec::new();
        let mut merged_children = Vec::new();
        for idx in a..=b {
            let Node::Internal { keys, children } = self.load(store, g_children[idx])? else {
                return Err(Error::Corrupt("expected height-1 internal node".into()));
            };
            if idx > a {
                merged_keys.push(g_keys[idx - 1]);
            }
            merged_keys.extend(keys);
            merged_children.extend(children);
        }
        let target_parent = g_children[a];
        self.write_node(
            store,
            target_parent,
            &Node::Internal {
                keys: merged_keys,
                children: merged_children,
            },
        )?;
        let mut freed = g_children[a + 1..=b].to_vec();
        g_children.drain(a + 1..=b);
        g_keys.drain(a..b);
        if g_children.len() == 1 {
            self.fix_underflow_internal(store, stack, node_id, g_children[0], &mut freed)?;
        } else {
            self.write_node(
                store,
                node_id,
                &Node::Internal {
                    keys: std::mem::take(g_keys),
                    children: std::mem::take(g_children),
                },
            )?;
        }
        Ok(freed)
    }

    #[allow(clippy::type_complexity)]
    fn find_compactable_leaf_run(
        &self,
        store: &mut impl PageStore,
        children: &[PageId],
        start_idx: usize,
        budget: usize,
        allow_collapse_to_one: bool,
    ) -> Result<Option<(usize, usize, Vec<(i64, RecordId)>, PageId)>> {
        if start_idx >= children.len() {
            return Ok(None);
        }
        let mut metas = Vec::with_capacity(children.len());
        for &leaf_id in children {
            metas.push(self.leaf_meta_fast(store, leaf_id)?);
        }
        let is_eligible = |(cnt, _, compressed, plen): (usize, PageId, bool, usize)| {
            !compressed || (cnt < BTL2_MIN_KEEP_COUNT && plen < BTL2_MIN_KEEP_BYTES)
        };
        let mut idx = start_idx;
        while idx < metas.len() {
            if !is_eligible(metas[idx]) {
                idx += 1;
                continue;
            }
            let a = idx;
            let mut b = a + 1;
            let mut total_entries = metas[a].0;
            while b < metas.len() && is_eligible(metas[b]) && (b - a) < budget {
                total_entries += metas[b].0;
                b += 1;
            }
            let run_len = b - a;
            let can_shrink_empty = total_entries == 0
                && if allow_collapse_to_one && a == 0 {
                    run_len >= 2 || (run_len == 1 && b < metas.len())
                } else if !allow_collapse_to_one && metas.len() - run_len + 1 < 2 {
                    run_len > 2
                } else {
                    run_len >= 2
                };
            let can_shrink_nonempty = total_entries > 0
                && run_len >= 2
                && (total_entries > LEAF_CAPACITY
                    || allow_collapse_to_one
                    || metas.len() - run_len + 1 >= 2
                    || (run_len > 2 && total_entries >= 2));
            if can_shrink_empty || can_shrink_nonempty {
                let mut entries = Vec::with_capacity(total_entries);
                if total_entries > 0 {
                    for &leaf_id in &children[a..b] {
                        let Node::Leaf { entries: le, .. } = self.load(store, leaf_id)? else {
                            return Err(Error::Corrupt(
                                "expected leaf child during cold compaction".into(),
                            ));
                        };
                        entries.extend(le);
                    }
                }
                let after_next = metas[b - 1].1;
                return Ok(Some((a, b, entries, after_next)));
            }
            idx = b;
        }
        Ok(None)
    }

    fn compact_cold_h2(
        &self,
        store: &mut impl PageStore,
        node_id: PageId,
        dist_above_leaves: usize,
        stack: &mut Vec<(PageId, usize)>,
        budget: usize,
    ) -> Result<Option<Vec<PageId>>> {
        if dist_above_leaves > 2 {
            let Node::Internal { children, .. } = self.load(store, node_id)? else {
                return Err(Error::Corrupt(
                    "expected internal node above height 2".into(),
                ));
            };
            for (idx, child) in children.into_iter().enumerate() {
                stack.push((node_id, idx));
                if let Some(freed) =
                    self.compact_cold_h2(store, child, dist_above_leaves - 1, stack, budget)?
                {
                    return Ok(Some(freed));
                }
                stack.pop();
            }
            return Ok(None);
        }

        let Node::Internal {
            keys: mut g_keys,
            children: mut g_children,
        } = self.load(store, node_id)?
        else {
            return Err(Error::Corrupt("expected height-2 internal node".into()));
        };

        let mut parent_leaf_counts = vec![0usize; g_children.len()];
        for (p_idx, &p_id) in g_children.iter().enumerate().rev() {
            let (orig_len, freed) = self.compact_height1_parent_run(store, p_id, false, budget)?;
            parent_leaf_counts[p_idx] = orig_len;
            if !freed.is_empty() {
                return Ok(Some(freed));
            }
        }

        // Pass 2: merge adjacent underfull height-1 parents with 0 leaf I/O.
        let max_children = INTERNAL_CAPACITY + 1;
        let mut a = 0usize;
        while a + 1 < parent_leaf_counts.len() {
            if parent_leaf_counts[a] + parent_leaf_counts[a + 1] > max_children {
                a += 1;
                continue;
            }
            let mut b = a + 1;
            let mut sum = parent_leaf_counts[a] + parent_leaf_counts[a + 1];
            while b + 1 < parent_leaf_counts.len()
                && sum + parent_leaf_counts[b + 1] <= max_children
                && (b - a + 1) < 64
            {
                b += 1;
                sum += parent_leaf_counts[b];
            }
            let freed =
                self.merge_parent_range(store, node_id, &mut g_keys, &mut g_children, stack, a, b)?;
            return Ok(Some(freed));
        }
        Ok(None)
    }

    fn compact_level_h2(
        &self,
        store: &mut impl PageStore,
        node_id: PageId,
        dist_above_leaves: usize,
        stack: &mut Vec<(PageId, usize)>,
        budget: usize,
    ) -> Result<Option<Vec<PageId>>> {
        if dist_above_leaves > 2 {
            let Node::Internal { children, .. } = self.load(store, node_id)? else {
                return Err(Error::Corrupt(
                    "expected internal node above height 2".into(),
                ));
            };
            for (idx, child) in children.into_iter().enumerate() {
                stack.push((node_id, idx));
                if let Some(freed) =
                    self.compact_level_h2(store, child, dist_above_leaves - 1, stack, budget)?
                {
                    return Ok(Some(freed));
                }
                stack.pop();
            }
            return Ok(None);
        }

        let Node::Internal {
            keys: mut g_keys,
            children: mut g_children,
        } = self.load(store, node_id)?
        else {
            return Err(Error::Corrupt("expected height-2 internal node".into()));
        };

        struct ChildSummary {
            leaves: Vec<PageId>,
            total_entries: usize,
            has_btl2: bool,
            sparse: bool,
            last_next: PageId,
        }

        let mut summaries = Vec::with_capacity(g_children.len());
        for &p_id in &g_children {
            let Node::Internal {
                children: p_leaves, ..
            } = self.load(store, p_id)?
            else {
                return Err(Error::Corrupt("expected height-1 internal node".into()));
            };
            let mut total_entries = 0usize;
            let mut last_next = 0;
            let mut has_btl2 = false;
            let mut sparse_btl2 = false;
            for &leaf_id in &p_leaves {
                let (cnt, next, compressed, plen) = self.leaf_meta_fast(store, leaf_id)?;
                if compressed {
                    has_btl2 = true;
                    if cnt < BTL2_MIN_KEEP_COUNT && plen < BTL2_MIN_KEEP_BYTES {
                        sparse_btl2 = true;
                    }
                }
                total_entries += cnt;
                last_next = next;
            }
            let m = p_leaves.len();
            let needed = if has_btl2 {
                total_entries.div_ceil(BTL2_MAX_ENTRIES)
            } else {
                total_entries.div_ceil(LEAF_CAPACITY)
            };
            let sparse = total_entries == 0
                || sparse_btl2
                || (!has_btl2
                    && (needed <= 1 || (needed < m && (m - needed >= 2 || needed * 4 <= m * 3))));
            summaries.push(ChildSummary {
                leaves: p_leaves,
                total_entries,
                has_btl2,
                sparse,
                last_next,
            });
        }

        let mut search_from = 0usize;
        while search_from < summaries.len() {
            let Some(mut a) = (search_from..summaries.len()).find(|&i| {
                let leaf_cap = if summaries[i].has_btl2 {
                    BTL2_MAX_ENTRIES
                } else {
                    LEAF_CAPACITY
                };
                summaries[i].sparse
                    || (i + 1 < summaries.len()
                        && (summaries[i].total_entries + summaries[i + 1].total_entries)
                            .div_ceil(leaf_cap)
                            <= INTERNAL_CAPACITY + 1)
            }) else {
                return Ok(None);
            };
            let mut b = a;
            let mut slice_leaves = summaries[a].leaves.len();
            let mut slice_total = summaries[a].total_entries;
            let mut slice_has_btl2 = summaries[a].has_btl2;
            while b + 1 < summaries.len() {
                let next_m = summaries[b + 1].leaves.len();
                let next_total = summaries[b + 1].total_entries;
                let cost = slice_leaves + next_m + (b + 2 - a);
                if cost > budget {
                    break;
                }
                let next_has_btl2 = slice_has_btl2 || summaries[b + 1].has_btl2;
                let leaf_cap = if next_has_btl2 {
                    BTL2_MAX_ENTRIES
                } else {
                    LEAF_CAPACITY
                };
                let can_merge_pair =
                    (slice_total + next_total).div_ceil(leaf_cap) <= INTERNAL_CAPACITY + 1;
                if slice_total <= LEAF_CAPACITY || summaries[b + 1].sparse || can_merge_pair {
                    b += 1;
                    slice_leaves += next_m;
                    slice_total += next_total;
                    slice_has_btl2 = next_has_btl2;
                } else {
                    break;
                }
            }
            if slice_total <= LEAF_CAPACITY
                && slice_leaves <= 2
                && a == b
                && a > 0
                && summaries[a - 1].leaves.len() + slice_leaves + 2 <= budget
            {
                a -= 1;
                slice_leaves += summaries[a].leaves.len();
                slice_total += summaries[a].total_entries;
                slice_has_btl2 |= summaries[a].has_btl2;
            }

            let all_parents: Vec<PageId> = g_children[a..=b].to_vec();
            let mut all_leaves = Vec::with_capacity(slice_leaves);
            for summary in &summaries[a..=b] {
                all_leaves.extend_from_slice(&summary.leaves);
            }
            let after_next = summaries[b].last_next;
            let any_sparse = summaries[a..=b].iter().any(|s| s.sparse);
            let r_est = if slice_has_btl2 {
                slice_total.div_ceil(BTL2_MAX_ENTRIES)
            } else {
                slice_total.div_ceil(LEAF_CAPACITY)
            };

            // Check whether this slice actually frees at least one page before doing full leaf reads.
            let can_shrink = if slice_total == 0 {
                true
            } else if r_est <= 1 {
                (a == 0 && b + 1 == g_children.len() && stack.is_empty())
                    || all_leaves.len() > 2
                    || all_parents.len() > 1
            } else if slice_has_btl2 {
                any_sparse || all_parents.len() > all_leaves.len().div_ceil(INTERNAL_CAPACITY + 1)
            } else {
                let num_p = r_est.div_ceil(INTERNAL_CAPACITY + 1);
                all_leaves.len() > r_est || all_parents.len() > num_p
            };
            if !can_shrink {
                search_from = b + 1;
                continue;
            }

            let mut entries = Vec::with_capacity(slice_total);
            for &leaf_id in &all_leaves {
                let Node::Leaf { entries: le, .. } = self.load(store, leaf_id)? else {
                    return Err(Error::Corrupt(
                        "expected leaf during B+Tree compaction".into(),
                    ));
                };
                entries.extend(le);
            }

            if entries.is_empty() {
                if a == 0 && b + 1 == g_children.len() {
                    if stack.is_empty() {
                        self.write_node(
                            store,
                            all_leaves[0],
                            &Node::Leaf {
                                next: 0,
                                entries: Vec::new(),
                            },
                        )?;
                        self.set_root(store, all_leaves[0])?;
                        let mut freed =
                            Vec::with_capacity(1 + all_parents.len() + all_leaves.len());
                        freed.push(node_id);
                        freed.extend_from_slice(&all_parents);
                        freed.extend_from_slice(&all_leaves[1..]);
                        return Ok(Some(freed));
                    }
                    if let Some(prev_leaf) = self.find_prev_leaf(store, stack)? {
                        let Node::Leaf {
                            entries: prev_entries,
                            ..
                        } = self.load(store, prev_leaf)?
                        else {
                            return Err(Error::Corrupt("expected previous B+Tree leaf".into()));
                        };
                        self.write_node(
                            store,
                            prev_leaf,
                            &Node::Leaf {
                                next: after_next,
                                entries: prev_entries,
                            },
                        )?;
                    }
                    let mut freed = Vec::with_capacity(1 + all_parents.len() + all_leaves.len());
                    freed.push(node_id);
                    freed.extend_from_slice(&all_parents);
                    freed.extend_from_slice(&all_leaves);
                    let (&(anc_id, anc_idx), rest_stack) =
                        stack.split_last().expect("checked non-root stack");
                    let Node::Internal {
                        keys: mut ak,
                        children: mut ac,
                    } = self.load(store, anc_id)?
                    else {
                        return Err(Error::Corrupt("expected internal B+Tree ancestor".into()));
                    };
                    ac.remove(anc_idx);
                    if anc_idx == 0 {
                        ak.remove(0);
                    } else {
                        ak.remove(anc_idx - 1);
                    }
                    if ac.len() == 1 {
                        self.fix_underflow_internal(store, rest_stack, anc_id, ac[0], &mut freed)?;
                    } else {
                        self.write_node(
                            store,
                            anc_id,
                            &Node::Internal {
                                keys: ak,
                                children: ac,
                            },
                        )?;
                    }
                    return Ok(Some(freed));
                }

                let prev_leaf = if a > 0 {
                    let prev_right_id = *summaries[a - 1].leaves.last().expect("nonempty sibling");
                    Some(prev_right_id)
                } else {
                    self.find_prev_leaf(store, stack)?
                };
                if let Some(prev_id) = prev_leaf {
                    let Node::Leaf {
                        entries: prev_entries,
                        ..
                    } = self.load(store, prev_id)?
                    else {
                        return Err(Error::Corrupt("expected previous B+Tree leaf".into()));
                    };
                    self.write_node(
                        store,
                        prev_id,
                        &Node::Leaf {
                            next: after_next,
                            entries: prev_entries,
                        },
                    )?;
                }
                g_children.drain(a..=b);
                if a == 0 {
                    g_keys.drain(0..=b);
                } else {
                    g_keys.drain((a - 1)..b);
                }
                let mut freed = Vec::with_capacity(all_parents.len() + all_leaves.len());
                freed.extend_from_slice(&all_parents);
                freed.extend_from_slice(&all_leaves);
                if g_children.len() == 1 {
                    self.fix_underflow_internal(store, stack, node_id, g_children[0], &mut freed)?;
                } else {
                    self.write_node(
                        store,
                        node_id,
                        &Node::Internal {
                            keys: g_keys,
                            children: g_children,
                        },
                    )?;
                }
                return Ok(Some(freed));
            }

            let chunks: Vec<&[(i64, RecordId)]> = if slice_has_btl2 {
                btl2_chunks(&entries, BTL2_TARGET_BYTES)
            } else {
                entries.chunks(LEAF_CAPACITY).collect()
            };
            let r = chunks.len();
            if r == 1 {
                if a == 0 && b + 1 == g_children.len() && stack.is_empty() {
                    self.write_node(store, all_leaves[0], &Node::Leaf { next: 0, entries })?;
                    self.set_root(store, all_leaves[0])?;
                    let mut freed = Vec::with_capacity(1 + all_parents.len() + all_leaves.len());
                    freed.push(node_id);
                    freed.extend_from_slice(&all_parents);
                    freed.extend_from_slice(&all_leaves[1..]);
                    return Ok(Some(freed));
                }
                let (left_e, right_e) = if entries.len() >= 2 {
                    let mid = entries.len() / 2;
                    let right_e = entries.split_off(mid);
                    (entries, right_e)
                } else {
                    (Vec::new(), entries)
                };
                let sep = right_e[0].0;
                self.write_node(
                    store,
                    all_leaves[0],
                    &Node::Leaf {
                        next: all_leaves[1],
                        entries: left_e,
                    },
                )?;
                self.write_node(
                    store,
                    all_leaves[1],
                    &Node::Leaf {
                        next: after_next,
                        entries: right_e,
                    },
                )?;
                self.write_node(
                    store,
                    all_parents[0],
                    &Node::Internal {
                        keys: vec![sep],
                        children: vec![all_leaves[0], all_leaves[1]],
                    },
                )?;
                g_children.splice(a..=b, [all_parents[0]]);
                g_keys.drain(a..b);
                let mut freed = Vec::with_capacity(all_parents.len() + all_leaves.len());
                freed.extend_from_slice(&all_parents[1..]);
                freed.extend_from_slice(&all_leaves[2..]);
                if g_children.len() == 1 {
                    self.fix_underflow_internal(store, stack, node_id, g_children[0], &mut freed)?;
                } else {
                    self.write_node(
                        store,
                        node_id,
                        &Node::Internal {
                            keys: g_keys,
                            children: g_children,
                        },
                    )?;
                }
                return Ok(Some(freed));
            }

            let num_p = r.div_ceil(INTERNAL_CAPACITY + 1);
            if r >= all_leaves.len() && num_p >= all_parents.len() {
                search_from = b + 1;
                continue;
            }
            let mut first_keys = Vec::with_capacity(r);
            for (idx, chunk) in chunks.iter().enumerate() {
                first_keys.push(chunk[0].0);
                let next = if idx + 1 < r {
                    all_leaves[idx + 1]
                } else {
                    after_next
                };
                self.write_node(
                    store,
                    all_leaves[idx],
                    &Node::Leaf {
                        next,
                        entries: chunk.to_vec(),
                    },
                )?;
            }
            let base = r / num_p;
            let rem = r % num_p;
            let mut leaf_cursor = 0usize;
            let mut new_p_seps = Vec::with_capacity(num_p.saturating_sub(1));
            for (p_idx, &parent_id) in all_parents.iter().take(num_p).enumerate() {
                let count = base + usize::from(p_idx < rem);
                if p_idx > 0 {
                    new_p_seps.push(first_keys[leaf_cursor]);
                }
                let child_slice = &all_leaves[leaf_cursor..leaf_cursor + count];
                let mut p_keys = Vec::with_capacity(count - 1);
                for &k in &first_keys[leaf_cursor + 1..leaf_cursor + count] {
                    p_keys.push(k);
                }
                self.write_node(
                    store,
                    parent_id,
                    &Node::Internal {
                        keys: p_keys,
                        children: child_slice.to_vec(),
                    },
                )?;
                leaf_cursor += count;
            }
            g_children.splice(a..=b, all_parents[..num_p].iter().copied());
            g_keys.splice(a..b, new_p_seps);
            let mut freed = Vec::with_capacity(all_parents.len() + all_leaves.len());
            freed.extend_from_slice(&all_parents[num_p..]);
            freed.extend_from_slice(&all_leaves[r..]);
            if g_children.len() == 1 {
                self.fix_underflow_internal(store, stack, node_id, g_children[0], &mut freed)?;
            } else {
                self.write_node(
                    store,
                    node_id,
                    &Node::Internal {
                        keys: g_keys,
                        children: g_children,
                    },
                )?;
            }
            return Ok(Some(freed));
        }

        Ok(None)
    }
    pub fn range(
        &self,
        store: &mut impl PageStore,
        lower: Bound<i64>,
        upper: Bound<i64>,
    ) -> Result<Vec<(i64, RecordId)>> {
        let mut cursor = self.range_cursor(lower, upper);
        let mut output = Vec::new();
        loop {
            let batch = cursor.next_batch(store, 1024)?;
            if batch.is_empty() {
                break;
            }
            output.extend(batch);
        }
        Ok(output)
    }
    /// Creates a lazy bounded cursor. Empty integer-domain ranges do no I/O.
    pub fn range_cursor(&self, lower: Bound<i64>, upper: Bound<i64>) -> RangeCursor {
        RangeCursor::new(*self, lower, upper)
    }
    /// Traverses every node and compares tree-order leaves with their sibling chain.
    pub fn check(&self, store: &mut impl PageStore) -> Result<usize> {
        let root = self.root(store)?;
        let mut visited = HashSet::new();
        let mut leaves = Vec::new();
        let mut leaf_depth = None;
        self.check_node(
            store,
            root,
            Bound::Unbounded,
            Bound::Unbounded,
            0,
            &mut CheckState {
                visited: &mut visited,
                leaves: &mut leaves,
                leaf_depth: &mut leaf_depth,
            },
        )?;
        for (i, (_, next)) in leaves.iter().enumerate() {
            if *next != leaves.get(i + 1).map_or(0, |(id, _)| *id) {
                return Err(Error::Corrupt("B+Tree leaf chain differs from tree".into()));
            }
        }
        Ok(visited.len())
    }
    fn check_node(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        lower: Bound<i64>,
        upper: Bound<i64>,
        depth: usize,
        state: &mut CheckState<'_>,
    ) -> Result<()> {
        if depth >= MAX_HEIGHT || !state.visited.insert(id) {
            return Err(Error::Corrupt(
                "B+Tree height, duplicate child or cycle".into(),
            ));
        }
        match self.load(store, id)? {
            Node::Leaf { next, entries } => {
                if state.leaf_depth.is_some_and(|v| v != depth) {
                    return Err(Error::Corrupt("unbalanced B+Tree".into()));
                }
                *state.leaf_depth = Some(depth);
                for (key, _) in entries {
                    if matches!(lower, Bound::Included(v) if key < v)
                        || matches!(upper, Bound::Excluded(v) if key >= v)
                    {
                        return Err(Error::Corrupt("B+Tree key outside parent bounds".into()));
                    }
                }
                state.leaves.push((id, next));
            }
            Node::Internal { keys, children } => {
                if keys.iter().any(|key| {
                    matches!(lower, Bound::Included(v) if *key < v)
                        || matches!(upper, Bound::Excluded(v) if *key >= v)
                }) {
                    return Err(Error::Corrupt(
                        "B+Tree separator outside parent bounds".into(),
                    ));
                }
                for (index, child) in children.into_iter().enumerate() {
                    self.check_node(
                        store,
                        child,
                        if index == 0 {
                            lower
                        } else {
                            Bound::Included(keys[index - 1])
                        },
                        if index == keys.len() {
                            upper
                        } else {
                            Bound::Excluded(keys[index])
                        },
                        depth + 1,
                        state,
                    )?;
                }
            }
        }
        Ok(())
    }
}
struct CheckState<'a> {
    visited: &'a mut HashSet<PageId>,
    leaves: &'a mut Vec<(PageId, PageId)>,
    leaf_depth: &'a mut Option<usize>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    struct Memory {
        pages: BTreeMap<PageId, Page>,
        next: PageId,
        reads: usize,
    }
    impl Memory {
        fn new() -> Self {
            Self {
                pages: BTreeMap::new(),
                next: 2,
                reads: 0,
            }
        }
    }
    impl PageStore for Memory {
        fn read_page(&mut self, id: PageId) -> Result<Page> {
            self.reads += 1;
            self.pages
                .get(&id)
                .cloned()
                .ok_or_else(|| Error::Corrupt("missing page".into()))
        }
        fn write_page(&mut self, page: &Page) -> Result<()> {
            self.pages.insert(page.id, page.clone());
            Ok(())
        }
        fn allocate_page(&mut self) -> Result<PageId> {
            let id = self.next;
            self.next += 1;
            self.pages.insert(id, Page::new(id, 0, vec![])?);
            Ok(id)
        }
        fn sync(&mut self) -> Result<()> {
            Ok(())
        }
    }
    fn rid(key: i64) -> RecordId {
        RecordId {
            page: key.unsigned_abs() + 2,
            slot: 0,
            generation: 1,
        }
    }

    #[test]
    fn maximum_uses_right_edge_and_skips_deleted_sparse_leaves() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        assert_eq!(tree.last_entry(&mut memory).unwrap(), None);
        for base in (0..50000).step_by(500) {
            let entries = (base..base + 500).map(|k| (k, rid(k))).collect::<Vec<_>>();
            tree.insert_batch(&mut memory, &entries).unwrap();
        }
        memory.reads = 0;
        assert_eq!(
            tree.last_entry(&mut memory).unwrap(),
            Some((49999, rid(49999)))
        );
        assert!(
            memory.reads <= MAX_HEIGHT + 1,
            "maximum unexpectedly scanned the tree"
        );
        for k in 1000..50000 {
            tree.delete(&mut memory, k).unwrap();
        }
        assert_eq!(tree.last_entry(&mut memory).unwrap(), Some((999, rid(999))));
        for k in 0..1000 {
            tree.delete(&mut memory, k).unwrap();
        }
        assert_eq!(tree.last_entry(&mut memory).unwrap(), None);
        let root = tree.root(&mut memory).unwrap();
        memory.pages.get_mut(&root).unwrap().payload[0] ^= 1;
        assert!(matches!(
            tree.last_entry(&mut memory),
            Err(Error::Corrupt(_))
        ));
    }

    #[test]
    fn batch_right_edge_splits_interior_fallback_duplicates_and_corruption() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        for base in (0..50000).step_by(513) {
            let entries = (base..(base + 513).min(50000))
                .map(|key| (key, rid(key)))
                .collect::<Vec<_>>();
            tree.insert_batch(&mut memory, &entries).unwrap();
        }
        tree.check(&mut memory).unwrap();
        assert_eq!(
            tree.range(&mut memory, Bound::Included(167), Bound::Excluded(350))
                .unwrap(),
            (167..350).map(|key| (key, rid(key))).collect::<Vec<_>>()
        );
        for key in [0, 167, 168, 42168, 49999] {
            assert_eq!(tree.get(&mut memory, key).unwrap(), Some(rid(key)));
        }
        for key in [0, 169, 49998] {
            tree.delete(&mut memory, key).unwrap();
        }
        tree.insert_batch(
            &mut memory,
            &[(169, rid(169)), (0, rid(0)), (49998, rid(49998))],
        )
        .unwrap();
        assert!(tree.insert_batch(&mut memory, &[(49999, rid(1))]).is_err());
        assert!(
            tree.insert_batch(&mut memory, &[(50000, rid(1)), (50000, rid(2))])
                .is_err()
        );
        tree.check(&mut memory).unwrap();
        let (leaf, _) = tree.leaf_node(&mut memory, 60000).unwrap();
        memory.pages.get_mut(&leaf).unwrap().payload[22] = 1;
        assert!(tree.insert_batch(&mut memory, &[(60000, rid(1))]).is_err());
    }

    #[test]
    fn shuffled_splits_and_ranges_match_btreemap() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        let mut keys: Vec<i64> = (-1500..1500).collect();
        let mut seed = 123u64;
        for i in (1..keys.len()).rev() {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            keys.swap(i, seed as usize % (i + 1));
        }
        let mut reference = BTreeMap::new();
        for &key in &keys {
            tree.insert(&mut memory, key, rid(key)).unwrap();
            reference.insert(key, rid(key));
        }
        assert!(tree.check(&mut memory).unwrap() > 2);
        for key in -1500..1500 {
            assert_eq!(
                tree.get(&mut memory, key).unwrap(),
                reference.get(&key).copied()
            );
        }
        let mut requested = keys;
        requested.extend([i64::MAX, 42, 42, i64::MIN]);
        assert_eq!(
            tree.get_many(&mut memory, &requested).unwrap(),
            requested
                .iter()
                .map(|key| reference.get(key).copied())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            tree.range(&mut memory, Bound::Included(-8), Bound::Excluded(37))
                .unwrap(),
            reference
                .range(-8..37)
                .map(|(k, v)| (*k, *v))
                .collect::<Vec<_>>()
        );
        assert!(tree.insert(&mut memory, 0, rid(0)).is_err());
    }

    #[test]
    fn batch_search_checks_non_target_leaf_records_and_path_cycles() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        let entries: Vec<_> = (0..500).map(|key| (key, rid(key))).collect();
        tree.insert_batch(&mut memory, &entries).unwrap();
        let leaf = tree.leaf_for(&mut memory, 0).unwrap();
        let offset = HEADER + 24 + 22;
        memory.pages.get_mut(&leaf).unwrap().payload[offset] = 1;
        assert!(matches!(
            tree.get_many(&mut memory, &[0, 0]),
            Err(Error::Corrupt(_))
        ));
        memory.pages.get_mut(&leaf).unwrap().payload[offset] = 0;
        let root = tree.root(&mut memory).unwrap();
        let first_child = &mut memory.pages.get_mut(&root).unwrap().payload[HEADER..HEADER + 8];
        first_child.copy_from_slice(&root.to_le_bytes());
        assert!(matches!(
            tree.get_many(&mut memory, &[0, 0]),
            Err(Error::Corrupt(_))
        ));
    }

    #[test]
    fn internal_split_and_sparse_deletion_preserve_balanced_search() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        // 50k still force an internal/root split with dense right-edge leaves.
        for key in 0..50000 {
            tree.insert(&mut memory, key, rid(key)).unwrap();
        }
        assert_eq!(
            memory
                .pages
                .values()
                .filter(|page| page.kind == LEAF_KIND)
                .count(),
            50000usize.div_ceil(LEAF_CAPACITY)
        );
        tree.insert(&mut memory, i64::MIN, rid(0)).unwrap();
        tree.insert(&mut memory, i64::MAX, rid(1)).unwrap();
        tree.check(&mut memory).unwrap();
        for key in 0..500 {
            assert!(tree.delete(&mut memory, key).unwrap());
        }
        for key in 0..500 {
            assert!(tree.get(&mut memory, key).unwrap().is_none());
        }
        assert_eq!(tree.get(&mut memory, 500).unwrap(), Some(rid(500)));
        assert_eq!(tree.get(&mut memory, i64::MIN).unwrap(), Some(rid(0)));
        tree.check(&mut memory).unwrap();
        for key in (0..500).rev() {
            tree.insert(&mut memory, key, rid(key)).unwrap();
        }
        assert_eq!(
            tree.range(&mut memory, Bound::Unbounded, Bound::Unbounded)
                .unwrap()
                .len(),
            50002
        );
        tree.check(&mut memory).unwrap();
    }

    #[test]
    fn detects_cyclic_leaf_chain() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        let root = tree.root(&mut memory).unwrap();
        tree.write_node(
            &mut memory,
            root,
            &Node::Leaf {
                next: root,
                entries: vec![],
            },
        )
        .unwrap();
        assert!(
            tree.range(&mut memory, Bound::Unbounded, Bound::Unbounded)
                .is_err()
        );
        assert!(tree.check(&mut memory).is_err());
    }

    #[test]
    fn range_cursor_is_lazy_and_bounded_across_sparse_leaves_and_extremes() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        let mut expected = BTreeMap::new();
        for key in 0..8000 {
            tree.insert(&mut memory, key, rid(key)).unwrap();
            expected.insert(key, rid(key));
        }
        for (key, value) in [(i64::MIN, rid(1)), (i64::MAX, rid(2))] {
            tree.insert(&mut memory, key, value).unwrap();
            expected.insert(key, value);
        }
        for key in 0..700 {
            tree.delete(&mut memory, key).unwrap();
            expected.remove(&key);
        }
        memory.reads = 0;
        let mut cursor = tree.range_cursor(Bound::Included(3000), Bound::Excluded(7000));
        assert_eq!(memory.reads, 0);
        let first = cursor.next_batch(&mut memory, 3).unwrap();
        assert_eq!(
            first.iter().map(|e| e.0).collect::<Vec<_>>(),
            vec![3000, 3001, 3002]
        );
        assert!(
            memory.reads <= 6,
            "first small batch scanned the index: {} reads",
            memory.reads
        );
        let bounds = [
            Bound::Unbounded,
            Bound::Included(i64::MIN),
            Bound::Excluded(i64::MIN),
            Bound::Included(0),
            Bound::Excluded(0),
            Bound::Included(850),
            Bound::Excluded(850),
            Bound::Included(i64::MAX),
            Bound::Excluded(i64::MAX),
        ];
        for lower in bounds {
            for upper in bounds {
                let above = |key: i64| match lower {
                    Bound::Unbounded => true,
                    Bound::Included(v) => key >= v,
                    Bound::Excluded(v) => key > v,
                };
                let below = |key: i64| match upper {
                    Bound::Unbounded => true,
                    Bound::Included(v) => key <= v,
                    Bound::Excluded(v) => key < v,
                };
                let wanted: Vec<_> = expected
                    .iter()
                    .filter(|(key, _)| above(**key) && below(**key))
                    .map(|(k, v)| (*k, *v))
                    .collect();
                let mut cursor = tree.range_cursor(lower, upper);
                let mut actual = Vec::new();
                loop {
                    let batch = cursor.next_batch(&mut memory, 37).unwrap();
                    assert!(batch.len() <= 37);
                    if batch.is_empty() {
                        break;
                    }
                    actual.extend(batch);
                }
                assert_eq!(actual, wanted, "bounds {lower:?} {upper:?}");
                assert!(cursor.next_batch(&mut memory, 37).unwrap().is_empty());
            }
        }
        memory.reads = 0;
        let mut empty = tree.range_cursor(Bound::Excluded(i64::MAX), Bound::Unbounded);
        assert!(empty.next_batch(&mut memory, 1).unwrap().is_empty());
        assert_eq!(memory.reads, 0);
    }

    #[test]
    fn range_cursor_detects_multi_empty_leaf_cycles_and_latches_failure() {
        let mut memory = Memory::new();
        let tree = BTree::create(&mut memory).unwrap();
        let left = tree.root(&mut memory).unwrap();
        let right = memory.allocate_page().unwrap();
        tree.write_node(
            &mut memory,
            left,
            &Node::Leaf {
                next: right,
                entries: vec![],
            },
        )
        .unwrap();
        tree.write_node(
            &mut memory,
            right,
            &Node::Leaf {
                next: left,
                entries: vec![],
            },
        )
        .unwrap();
        let mut cursor = tree.range_cursor(Bound::Unbounded, Bound::Unbounded);
        assert!(cursor.next_batch(&mut memory, 0).is_err());
        assert!(matches!(
            cursor.next_batch(&mut memory, 1),
            Err(Error::Corrupt(_))
        ));
        assert!(matches!(
            cursor.next_batch(&mut memory, 1),
            Err(Error::Invalid(_))
        ));
        tree.write_node(
            &mut memory,
            right,
            &Node::Internal {
                keys: vec![1],
                children: vec![left, left],
            },
        )
        .unwrap();
        let mut cursor = tree.range_cursor(Bound::Unbounded, Bound::Unbounded);
        assert!(matches!(
            cursor.next_batch(&mut memory, 1),
            Err(Error::Corrupt(_))
        ));
    }
    #[test]
    fn fixed_path_retains_cycle_and_exact_height_bound_checks() {
        for depth in [MAX_HEIGHT, MAX_HEIGHT + 1] {
            let mut memory = Memory::new();
            let tree = BTree::create(&mut memory).unwrap();
            let root = tree.root(&mut memory).unwrap();
            let mut ids = vec![root];
            for _ in 1..depth {
                ids.push(memory.allocate_page().unwrap());
            }
            for (level, id) in ids.iter().copied().enumerate() {
                let node = if level + 1 == depth {
                    Node::Leaf {
                        next: 0,
                        entries: vec![(0, rid(0))],
                    }
                } else {
                    Node::Internal {
                        keys: vec![1],
                        children: vec![ids[level + 1], ids[level + 1]],
                    }
                };
                tree.write_node(&mut memory, id, &node).unwrap();
            }
            if depth == MAX_HEIGHT {
                assert_eq!(tree.get(&mut memory, 0).unwrap(), Some(rid(0)));
            } else {
                assert!(matches!(tree.get(&mut memory, 0), Err(Error::Corrupt(_))));
            }
            let last = ids[depth - 1];
            tree.write_node(
                &mut memory,
                last,
                &Node::Internal {
                    keys: vec![1],
                    children: vec![root, root],
                },
            )
            .unwrap();
            assert!(matches!(tree.get(&mut memory, 0), Err(Error::Corrupt(_))));
        }
    }
    #[test]
    fn lookup_step_and_owned_decoder_reject_all_mutated_or_truncated_fields() {
        let anchor = 2;
        let pages = [
            Node::Leaf {
                next: 9,
                entries: vec![(1, rid(1)), (3, rid(3)), (7, rid(7))],
            }
            .encode(3, anchor)
            .unwrap(),
            Node::Internal {
                keys: vec![3, 7],
                children: vec![3, 4, 5],
            }
            .encode(6, anchor)
            .unwrap(),
        ];
        for page in pages {
            for length in 0..page.payload.len() {
                let mut bad = page.clone();
                bad.payload.truncate(length);
                assert_eq!(
                    Node::decode(&bad, anchor).is_ok(),
                    Node::step(&bad, anchor, 3).is_ok()
                );
            }
            for offset in 0..page.payload.len() {
                let mut bad = page.clone();
                bad.payload[offset] ^= 0x80;
                for key in [-1, 1, 3, 7, 100] {
                    let owned = Node::decode(&bad, anchor);
                    let step = Node::step(&bad, anchor, key);
                    assert_eq!(owned.is_ok(), step.is_ok(), "offset {offset}, key {key}");
                    if let (Ok(node), Ok(step)) = (owned, step) {
                        match (node, step) {
                            (Node::Leaf { entries, .. }, LookupStep::Leaf(found)) => assert_eq!(
                                found,
                                entries.iter().find(|(k, _)| *k == key).map(|(_, id)| *id)
                            ),
                            (Node::Internal { keys, children }, LookupStep::Child(child)) => {
                                assert_eq!(child, children[keys.partition_point(|v| *v <= key)])
                            }
                            _ => panic!("node kind changed"),
                        }
                    }
                }
            }
            let mut trailing = page.clone();
            trailing.payload.push(0);
            assert!(Node::step(&trailing, anchor, 0).is_err());
        }
    }
    #[test]
    fn canonical_batch_append_matches_scalar_pages_and_rejects_unselected_corruption() {
        let mut batch = Memory::new();
        let mut scalar = Memory::new();
        let a = BTree::create(&mut batch).unwrap();
        let b = BTree::create(&mut scalar).unwrap();
        for start in (0..2000).step_by(50) {
            let entries = (start..start + 50).map(|k| (k, rid(k))).collect::<Vec<_>>();
            a.insert_batch(&mut batch, &entries).unwrap();
            for (k, id) in entries {
                b.insert(&mut scalar, k, id).unwrap();
            }
        }
        assert_eq!(a.check(&mut batch).unwrap(), b.check(&mut scalar).unwrap());
        for key in 0..2000 {
            assert_eq!(a.get(&mut batch, key).unwrap(), Some(rid(key)));
        }
        assert_eq!(batch.pages.len(), scalar.pages.len());
        for (id, page) in &batch.pages {
            assert_eq!(page.payload, scalar.pages[id].payload);
        }
        let leaf = a.leaf_page(&mut batch, 2000).unwrap();
        let mut bad = leaf.clone();
        bad.payload[HEADER + 22] = 1;
        batch.pages.insert(bad.id, bad);
        assert!(a.insert_batch(&mut batch, &[(2000, rid(2000))]).is_err());
    }
    #[test]
    fn batch_removal_matches_scalar_and_rejects_missing_or_mismatched_targets() {
        let mut store = Memory::new();
        let tree = BTree::create(&mut store).unwrap();
        let records: Vec<_> = (0..600)
            .map(|k| {
                (
                    k * 3,
                    RecordId {
                        page: 10 + (k as u64 / 4),
                        slot: (k % 4) as u16,
                        generation: 1,
                    },
                )
            })
            .collect();
        tree.insert_batch(&mut store, &records).unwrap();
        let to_remove: Vec<_> = records.iter().step_by(5).copied().collect();
        let wrong_rid = (
            to_remove[0].0,
            RecordId {
                page: 999,
                slot: 0,
                generation: 1,
            },
        );
        assert!(
            tree.remove_matching_batch(&mut store, &[wrong_rid])
                .is_err()
        );
        assert!(
            tree.remove_matching_batch(&mut store, &[(1, to_remove[0].1)])
                .is_err()
        );
        let mut shuffled = to_remove.clone();
        shuffled.reverse();
        tree.remove_matching_batch(&mut store, &shuffled).unwrap();
        tree.check(&mut store).unwrap();
        for &(k, _) in &to_remove {
            assert_eq!(tree.get(&mut store, k).unwrap(), None);
        }
        for (i, &(k, rid)) in records.iter().enumerate() {
            if i % 5 != 0 {
                assert_eq!(tree.get(&mut store, k).unwrap(), Some(rid));
            }
        }
    }
}

#[cfg(test)]
mod fixed_entry_tests {
    use super::*;
    #[test]
    fn fixed_entries_reject_all_truncations_trailing_bytes_and_off_path_damage() {
        let leaf = Node::Leaf {
            next: 0,
            entries: vec![
                (
                    1,
                    RecordId {
                        page: 10,
                        slot: 0,
                        generation: 1,
                    },
                ),
                (
                    2,
                    RecordId {
                        page: 11,
                        slot: 1,
                        generation: 2,
                    },
                ),
                (
                    3,
                    RecordId {
                        page: 12,
                        slot: 2,
                        generation: 3,
                    },
                ),
            ],
        }
        .encode(5, 2)
        .unwrap();
        let internal = Node::Internal {
            keys: vec![1, 2, 3],
            children: vec![4, 5, 6, 7],
        }
        .encode(8, 2)
        .unwrap();
        for original in [&leaf, &internal] {
            for len in 0..original.payload.len() {
                let mut bad = original.clone();
                bad.payload.truncate(len);
                assert!(Node::step(&bad, 2, 1).is_err());
                assert!(Node::decode(&bad, 2).is_err());
            }
            let mut bad = original.clone();
            bad.payload.push(0);
            assert!(Node::step(&bad, 2, 1).is_err());
        }
        for range in [
            HEADER + 2 * 24 + 8..HEADER + 2 * 24 + 16,
            HEADER + 2 * 24 + 18..HEADER + 2 * 24 + 22,
            HEADER + 2 * 24 + 22..HEADER + 2 * 24 + 24,
        ] {
            let mut bad = leaf.clone();
            bad.payload[range.clone()].fill(0);
            if range.end == HEADER + 3 * 24 {
                bad.payload[range.start] = 1;
            }
            assert!(Node::step(&bad, 2, 1).is_err());
        }
        let mut bad = internal.clone();
        bad.payload[HEADER + 8 + 2 * 16 + 8..HEADER + 8 + 3 * 16].fill(0);
        assert!(Node::step(&bad, 2, i64::MIN).is_err());
    }
}

#[cfg(test)]
mod compact_sparse_tests {
    use super::*;
    use std::collections::BTreeMap;

    struct ReclaimStore {
        pages: BTreeMap<PageId, Page>,
        freed: HashSet<PageId>,
        free_list: Vec<PageId>,
        next: PageId,
    }
    impl ReclaimStore {
        fn new() -> Self {
            Self {
                pages: BTreeMap::new(),
                freed: HashSet::new(),
                free_list: Vec::new(),
                next: 2,
            }
        }
        fn free_all(&mut self, ids: &[PageId]) {
            for &id in ids {
                assert!(self.freed.insert(id), "double free page {id}");
                self.free_list.push(id);
            }
        }
    }
    impl PageStore for ReclaimStore {
        fn read_page(&mut self, id: PageId) -> Result<Page> {
            assert!(!self.freed.contains(&id), "read freed page {id}");
            self.pages
                .get(&id)
                .cloned()
                .ok_or_else(|| Error::Corrupt("missing page".into()))
        }
        fn write_page(&mut self, page: &Page) -> Result<()> {
            assert!(
                !self.freed.contains(&page.id),
                "write freed page {}",
                page.id
            );
            self.pages.insert(page.id, page.clone());
            Ok(())
        }
        fn allocate_page(&mut self) -> Result<PageId> {
            let id = if let Some(id) = self.free_list.pop() {
                self.freed.remove(&id);
                id
            } else {
                let id = self.next;
                self.next += 1;
                id
            };
            self.pages.insert(id, Page::new(id, 0, vec![])?);
            Ok(id)
        }
        fn sync(&mut self) -> Result<()> {
            Ok(())
        }
    }

    fn rid(key: i64) -> RecordId {
        RecordId {
            page: key.unsigned_abs() + 2,
            slot: 0,
            generation: 1,
        }
    }

    fn compact_all(tree: &BTree, store: &mut ReclaimStore) {
        let mut total_freed = 0usize;
        for step in 0..512 {
            let freed = tree.compact_sparse_step(store, 520).unwrap();
            if freed.is_empty() {
                return;
            }
            total_freed += freed.len();
            store.free_all(&freed);
            tree.check(store)
                .unwrap_or_else(|e| panic!("tree.check failed at step {step}: {e:?}"));
        }
        panic!("compaction did not converge after reclaiming {total_freed} pages");
    }

    #[test]
    fn height1_collapse_on_full_and_95pct_delete() {
        for delete_mod in [1, 20] {
            let mut store = ReclaimStore::new();
            let tree = BTree::create(&mut store).unwrap();
            let total = 600i64;
            let entries: Vec<_> = (0..total).map(|k| (k, rid(k))).collect();
            tree.insert_batch(&mut store, &entries).unwrap();
            assert_eq!(tree.height_and_leaf_count(&mut store).unwrap().0, 1);

            let mut expected = BTreeMap::new();
            let mut removals = Vec::new();
            for k in 0..total {
                if delete_mod == 1 || k % delete_mod != 0 {
                    removals.push((k, rid(k)));
                } else {
                    expected.insert(k, rid(k));
                }
            }
            tree.remove_matching_batch(&mut store, &removals).unwrap();
            assert!(
                tree.is_likely_sparse(&mut store, expected.len() as u64)
                    .unwrap()
            );
            compact_all(&tree, &mut store);
            assert_eq!(tree.height_and_leaf_count(&mut store).unwrap(), (0, 1));
            assert_eq!(
                tree.range(&mut store, Bound::Unbounded, Bound::Unbounded)
                    .unwrap(),
                expected.into_iter().collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn height2_scattered_70pct_delete_reclaims_over_60pct_and_matches_btreemap() {
        let mut store = ReclaimStore::new();
        let tree = BTree::create(&mut store).unwrap();
        let n = 50_000i64;
        for base in (0..n).step_by(500) {
            let entries: Vec<_> = (base..(base + 500).min(n)).map(|k| (k, rid(k))).collect();
            tree.insert_batch(&mut store, &entries).unwrap();
        }
        assert_eq!(tree.height_and_leaf_count(&mut store).unwrap().0, 2);
        let initial_pages = tree.collect_pages(&mut store).unwrap().len();
        assert!(!tree.is_likely_sparse(&mut store, n as u64).unwrap());

        let mut expected = BTreeMap::new();
        let mut removals = Vec::new();
        for k in 0..n {
            if k % 10 >= 3 {
                removals.push((k, rid(k)));
            } else {
                expected.insert(k, rid(k));
            }
        }
        tree.remove_matching_batch(&mut store, &removals).unwrap();
        assert!(
            tree.is_likely_sparse(&mut store, expected.len() as u64)
                .unwrap()
        );
        compact_all(&tree, &mut store);
        let after_pages = tree.collect_pages(&mut store).unwrap().len();
        assert!(
            after_pages * 100 <= initial_pages * 40,
            "expected >60% reclaimed: initial={initial_pages}, after={after_pages}"
        );
        assert_eq!(
            tree.range(&mut store, Bound::Unbounded, Bound::Unbounded)
                .unwrap(),
            expected.into_iter().collect::<Vec<_>>()
        );
    }

    #[test]
    fn height2_contiguous_left_and_right_deletes_and_i64_max_boundary() {
        for (del_start, del_end) in [(0, 35_000), (15_000, 50_000)] {
            let mut store = ReclaimStore::new();
            let tree = BTree::create(&mut store).unwrap();
            let n = 50_000i64;
            for base in (0..n).step_by(500) {
                let entries: Vec<_> = (base..(base + 500).min(n)).map(|k| (k, rid(k))).collect();
                tree.insert_batch(&mut store, &entries).unwrap();
            }
            let mut expected = BTreeMap::new();
            let mut removals = Vec::new();
            for k in 0..n {
                if k >= del_start && k < del_end {
                    removals.push((k, rid(k)));
                } else {
                    expected.insert(k, rid(k));
                }
            }
            tree.remove_matching_batch(&mut store, &removals).unwrap();
            compact_all(&tree, &mut store);
            tree.check(&mut store).unwrap();
            assert_eq!(
                tree.last_entry(&mut store).unwrap(),
                expected.last_key_value().map(|(&k, &v)| (k, v))
            );
            assert_eq!(
                tree.range(&mut store, Bound::Unbounded, Bound::Unbounded)
                    .unwrap(),
                expected.into_iter().collect::<Vec<_>>()
            );
        }

        // Single surviving key at i64::MAX under height-2 tree.
        let mut store = ReclaimStore::new();
        let tree = BTree::create(&mut store).unwrap();
        for base in (0..45_000i64).step_by(500) {
            let entries: Vec<_> = (base..(base + 500).min(45_000))
                .map(|k| (k, rid(k)))
                .collect();
            tree.insert_batch(&mut store, &entries).unwrap();
        }
        tree.insert(&mut store, i64::MAX, rid(45_000)).unwrap();
        assert_eq!(tree.height_and_leaf_count(&mut store).unwrap().0, 2);
        let removals: Vec<_> = (0..45_000i64).map(|k| (k, rid(k))).collect();
        tree.remove_matching_batch(&mut store, &removals).unwrap();
        compact_all(&tree, &mut store);
        assert_eq!(
            tree.range(&mut store, Bound::Unbounded, Bound::Unbounded)
                .unwrap(),
            vec![(i64::MAX, rid(45_000))]
        );
    }

    #[test]
    fn btl2_cold_leaf_compression_lookup_mutation_and_sparse_vacuum() {
        let mut store = ReclaimStore::new();
        let tree = BTree::create(&mut store).unwrap();
        let cold_rid = |idx: i64| RecordId {
            page: (1u64 << 63) | ((idx as u64 / 16_384) + 1),
            slot: (idx as u64 % 16_384) as u16,
            generation: 1,
        };
        let n = 60_000i64;
        for base in (0..n).step_by(1000) {
            let entries: Vec<_> = (base..(base + 1000).min(n))
                .map(|k| (k + 1, cold_rid(k)))
                .collect();
            tree.insert_batch(&mut store, &entries).unwrap();
        }
        let pages_before = tree.collect_pages(&mut store).unwrap().len();
        assert!(pages_before > 300);

        loop {
            let freed = tree.compact_cold_leaves_step(&mut store, 256).unwrap();
            if freed.is_empty() {
                break;
            }
            store.free_all(&freed);
            tree.check(&mut store).unwrap();
        }
        let pages_after = tree.collect_pages(&mut store).unwrap().len();
        assert!(
            pages_after <= 25,
            "expected >= 90% BTL2 reduction: before={pages_before}, after={pages_after}"
        );

        for k in [1, 2, 168, 4096, 4097, 16384, 16385, 32768, 60000] {
            assert_eq!(tree.get(&mut store, k).unwrap(), Some(cold_rid(k - 1)));
        }
        assert_eq!(tree.get(&mut store, 0).unwrap(), None);
        assert_eq!(tree.get(&mut store, 60001).unwrap(), None);

        // Append past compacted rightmost BTL2 leaf via insert_batch.
        let tail: Vec<_> = (n..n + 500).map(|k| (k + 1, cold_rid(k))).collect();
        tree.insert_batch(&mut store, &tail).unwrap();
        tree.check(&mut store).unwrap();
        assert_eq!(tree.get(&mut store, 60500).unwrap(), Some(cold_rid(60499)));

        // Interior point insert, batch update with mixed high-entropy RIDs, and remove.
        tree.insert(&mut store, -50, cold_rid(99)).unwrap();
        let updates: Vec<_> = (1..=5000).step_by(3).map(|k| (k, rid(k * 997))).collect();
        tree.update_matching_batch(&mut store, &updates).unwrap();
        tree.check(&mut store).unwrap();
        assert_eq!(tree.get(&mut store, 4).unwrap(), Some(rid(4 * 997)));
        assert_eq!(tree.remove(&mut store, -50).unwrap(), Some(cold_rid(99)));
        tree.check(&mut store).unwrap();

        // Scattered 80% delete on BTL2 tree triggers sparse detection and compaction.
        let mut expected = Vec::new();
        let mut removals = Vec::new();
        for k in 1..=60500i64 {
            let cur = tree.get(&mut store, k).unwrap().unwrap();
            if k % 5 != 0 {
                removals.push((k, cur));
            } else {
                expected.push((k, cur));
            }
        }
        tree.remove_matching_batch(&mut store, &removals).unwrap();
        assert!(
            tree.is_likely_sparse(&mut store, expected.len() as u64)
                .unwrap()
        );
        compact_all(&tree, &mut store);
        assert_eq!(
            tree.range(&mut store, Bound::Unbounded, Bound::Unbounded)
                .unwrap(),
            expected
        );
    }

    #[test]
    fn btl2_contiguous_left_delete_reclaims_empty_leaves_and_keeps_rightmost_compaction_active() {
        let mut store = ReclaimStore::new();
        let tree = BTree::create(&mut store).unwrap();
        let cold_rid = |idx: i64| RecordId {
            page: (1u64 << 63) | ((idx as u64 / 16_384) + 1),
            slot: (idx as u64 % 16_384) as u16,
            generation: 1,
        };
        let n = 25_000i64;
        for base in (0..n).step_by(1000) {
            let entries: Vec<_> = (base..(base + 1000).min(n))
                .map(|k| (k + 1, cold_rid(k)))
                .collect();
            tree.insert_batch(&mut store, &entries).unwrap();
        }
        loop {
            let freed = tree.compact_cold_leaves_step(&mut store, 256).unwrap();
            if freed.is_empty() {
                break;
            }
            store.free_all(&freed);
        }
        assert_eq!(tree.height_and_leaf_count(&mut store).unwrap().0, 1);

        let removals: Vec<_> = (1..=18_000i64).map(|k| (k, cold_rid(k - 1))).collect();
        tree.remove_matching_batch(&mut store, &removals).unwrap();

        let mut reclaimed_pages = 0usize;
        loop {
            let freed = tree.compact_sparse_step(&mut store, 520).unwrap();
            if freed.is_empty() {
                break;
            }
            reclaimed_pages += freed.len();
            store.free_all(&freed);
            tree.check(&mut store).unwrap();
        }
        assert!(reclaimed_pages > 0);
        loop {
            let freed = tree.compact_rightmost_cold_leaves(&mut store).unwrap();
            if freed.is_empty() {
                break;
            }
            store.free_all(&freed);
            tree.check(&mut store).unwrap();
        }

        for base in (n..n + 18_000).step_by(1000) {
            let entries: Vec<_> = (base..(base + 1000).min(n + 18_000))
                .map(|k| (k + 1, cold_rid(k)))
                .collect();
            tree.insert_batch(&mut store, &entries).unwrap();
        }
        loop {
            let freed = tree.compact_rightmost_cold_leaves(&mut store).unwrap();
            if freed.is_empty() {
                break;
            }
            store.free_all(&freed);
            tree.check(&mut store).unwrap();
        }
        let (height, leaves) = tree.height_and_leaf_count(&mut store).unwrap();
        assert_eq!(height, 1);
        assert!(
            leaves <= 12,
            "expected compact BTL2 leaf count, got {leaves}"
        );
        let got = tree
            .range(&mut store, Bound::Unbounded, Bound::Unbounded)
            .unwrap();
        let expected: Vec<_> = (18_000..n + 18_000).map(|k| (k + 1, cold_rid(k))).collect();
        assert_eq!(got, expected);
    }

    #[test]
    fn append_sorted_cold_entries_and_max_key_handle_multi_batch_and_fallback() {
        let mut store = ReclaimStore::new();
        let tree = BTree::create(&mut store).unwrap();
        assert_eq!(tree.max_key(&mut store).unwrap(), None);

        let cold_rid = |idx: i64| RecordId {
            page: (1u64 << 63) | ((idx as u64 / 10_000) + 1),
            slot: (idx as u64 % 10_000) as u16,
            generation: 1,
        };

        // Empty -> 10,000 -> 20,000 -> 50,000 strictly sorted cold appends.
        let batches = [0..10_000i64, 10_000..20_000i64, 20_000..50_000i64];
        for r in batches {
            let entries: Vec<_> = r.map(|k| ((k + 1) * 2, cold_rid(k))).collect();
            tree.append_sorted_cold_entries(&mut store, &entries)
                .unwrap();
            tree.check(&mut store).unwrap();
        }
        assert_eq!(tree.max_key(&mut store).unwrap(), Some(100_000));

        // Verify point lookups across split leaves and fallback with an interior odd key.
        assert_eq!(tree.get(&mut store, 2).unwrap(), Some(cold_rid(0)));
        assert_eq!(
            tree.get(&mut store, 32_768).unwrap(),
            Some(cold_rid(16_383))
        );
        assert_eq!(
            tree.get(&mut store, 100_000).unwrap(),
            Some(cold_rid(49_999))
        );

        // Non-tail keys fall back cleanly to insert_batch.
        let interior = [(10_001i64, cold_rid(60_001)), (50_001i64, cold_rid(60_002))];
        tree.append_sorted_cold_entries(&mut store, &interior)
            .unwrap();
        tree.check(&mut store).unwrap();
        assert_eq!(
            tree.get(&mut store, 10_001).unwrap(),
            Some(cold_rid(60_001))
        );
        assert_eq!(
            tree.get(&mut store, 50_001).unwrap(),
            Some(cold_rid(60_002))
        );
        assert_eq!(tree.max_key(&mut store).unwrap(), Some(100_000));

        let all = tree
            .range(&mut store, Bound::Unbounded, Bound::Unbounded)
            .unwrap();
        assert_eq!(all.len(), 50_002);
        assert!(all.windows(2).all(|w| w[0].0 < w[1].0));
    }
}
