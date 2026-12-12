//! Prefix-compressed, single-tree B+Tree mapping composite byte keys `(key, RecordId)`
//! in strict ascending `(key, rid.page, rid.slot, rid.generation)` order.
//! Mutations run inside the caller's atomic `PageStore` overlay.

use crate::{put_varint, read_varint, varint_len};
use opendb_common::{Decoder, Error, PageId, Result};
use opendb_row::RecordId;
use opendb_storage::{MAX_PAYLOAD, Page, PageStore};
use std::{cmp::Ordering, collections::HashSet, ops::Bound};

pub const BYTE_LEAF_KIND: u16 = 13;
pub const BYTE_INTERNAL_KIND: u16 = 14;
pub const BYTE_ANCHOR_KIND: u16 = 15;
pub const BYTE_MAX_KEY_BYTES: usize = 1280;

const ANCHOR_MAGIC: &[u8; 4] = b"KBA1";
const LEAF_MAGIC: &[u8; 4] = b"KBL1";
const INTERNAL_MAGIC: &[u8; 4] = b"KBI1";

const ANCHOR_SIZE: usize = 32;
const NODE_HEADER_SIZE: usize = 24;
const BULK_TARGET_BYTES: usize = MAX_PAYLOAD - 256;
const MAX_HEIGHT: usize = 16;

const RID_MIN: RecordId = RecordId {
    page: 0,
    slot: 0,
    generation: 0,
};
const RID_MAX: RecordId = RecordId {
    page: u64::MAX,
    slot: u16::MAX,
    generation: u32::MAX,
};

pub type ByteEntry = (Vec<u8>, RecordId);

#[inline]
fn cmp_rid(a: RecordId, b: RecordId) -> Ordering {
    a.page
        .cmp(&b.page)
        .then_with(|| a.slot.cmp(&b.slot))
        .then_with(|| a.generation.cmp(&b.generation))
}

#[inline]
pub(crate) fn cmp_composite(k1: &[u8], r1: RecordId, k2: &[u8], r2: RecordId) -> Ordering {
    k1.cmp(k2).then_with(|| cmp_rid(r1, r2))
}

#[inline]
fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count()
}

fn validate_rid(rid: RecordId) -> Result<()> {
    if rid.page < 2 || rid.generation == 0 {
        return Err(Error::Invalid("invalid ByteBTree record ID".into()));
    }
    Ok(())
}

fn validate_key(key: &[u8]) -> Result<()> {
    if key.len() > BYTE_MAX_KEY_BYTES {
        return Err(Error::Invalid(format!(
            "ByteBTree key length {} exceeds maximum {BYTE_MAX_KEY_BYTES}",
            key.len()
        )));
    }
    Ok(())
}

fn rid_modes_and_len(prev: RecordId, rid: RecordId) -> (u8, u8, u8, usize) {
    let page_xor = rid.page ^ prev.page;
    let (page_mode, page_len) = if rid.page == prev.page {
        (0u8, 0usize)
    } else if prev.page.checked_add(1) == Some(rid.page) {
        (1u8, 0usize)
    } else {
        let vl = varint_len(page_xor);
        if vl < 8 { (2u8, vl) } else { (3u8, 8usize) }
    };
    let (slot_mode, slot_len) = if rid.slot == prev.slot {
        (0u8, 0usize)
    } else if rid.slot > prev.slot && (rid.slot - prev.slot) <= 256 {
        (1u8, 1usize)
    } else {
        (2u8, 2usize)
    };
    let (gen_mode, gen_len) = if rid.generation == prev.generation {
        (0u8, 0usize)
    } else {
        (1u8, varint_len(u64::from(rid.generation)))
    };
    (
        page_mode,
        slot_mode,
        gen_mode,
        1 + page_len + slot_len + gen_len,
    )
}

fn encoded_entry_cost(prev_key: &[u8], prev_rid: RecordId, key: &[u8], rid: RecordId) -> usize {
    let shared = common_prefix_len(prev_key, key);
    let suffix_len = key.len() - shared;
    let (_, _, _, rid_len) = rid_modes_and_len(prev_rid, rid);
    varint_len(shared as u64) + varint_len(suffix_len as u64) + suffix_len + rid_len
}

fn encode_compressed_entry(
    out: &mut Vec<u8>,
    prev_key: &[u8],
    prev_rid: RecordId,
    key: &[u8],
    rid: RecordId,
) -> Result<()> {
    validate_key(key)?;
    validate_rid(rid)?;
    let shared = common_prefix_len(prev_key, key);
    let suffix = &key[shared..];
    put_varint(out, shared as u64);
    put_varint(out, suffix.len() as u64);
    out.extend_from_slice(suffix);

    let (page_mode, slot_mode, gen_mode, _) = rid_modes_and_len(prev_rid, rid);
    out.push(page_mode | (slot_mode << 2) | (gen_mode << 4));
    match page_mode {
        0 | 1 => {}
        2 => put_varint(out, rid.page ^ prev_rid.page),
        _ => out.extend_from_slice(&rid.page.to_le_bytes()),
    }
    match slot_mode {
        0 => {}
        1 => out.push((rid.slot - prev_rid.slot - 1) as u8),
        _ => out.extend_from_slice(&rid.slot.to_le_bytes()),
    }
    if gen_mode == 1 {
        put_varint(out, u64::from(rid.generation));
    }
    Ok(())
}

fn decode_compressed_entry_into(
    d: &mut Decoder<'_>,
    key_buf: &mut Vec<u8>,
    prev_rid: RecordId,
    first: bool,
) -> Result<RecordId> {
    let shared_u64 = read_varint(d)?;
    let suffix_u64 = read_varint(d)?;
    let shared = usize::try_from(shared_u64)
        .map_err(|_| Error::Corrupt("ByteBTree prefix length overflow".into()))?;
    let suffix_len = usize::try_from(suffix_u64)
        .map_err(|_| Error::Corrupt("ByteBTree suffix length overflow".into()))?;
    if shared > key_buf.len()
        || (first && shared != 0)
        || shared.saturating_add(suffix_len) > BYTE_MAX_KEY_BYTES
    {
        return Err(Error::Corrupt(
            "invalid ByteBTree prefix compression".into(),
        ));
    }
    let suffix = d.take(suffix_len)?;
    let key_ord = if first {
        Ordering::Less
    } else {
        key_buf[shared..].cmp(suffix)
    };
    key_buf.truncate(shared);
    key_buf.extend_from_slice(suffix);

    let flags = d.u8()?;
    if flags & 0xE0 != 0 {
        return Err(Error::Corrupt("unsupported ByteBTree rid flags".into()));
    }
    let page_mode = flags & 0x03;
    let slot_mode = (flags >> 2) & 0x03;
    let gen_mode = (flags >> 4) & 0x01;

    let page = match page_mode {
        0 => prev_rid.page,
        1 => prev_rid
            .page
            .checked_add(1)
            .ok_or_else(|| Error::Corrupt("ByteBTree page overflow".into()))?,
        2 => prev_rid.page ^ read_varint(d)?,
        _ => d.u64()?,
    };
    let slot = match slot_mode {
        0 => prev_rid.slot,
        1 => prev_rid
            .slot
            .checked_add(u16::from(d.u8()?) + 1)
            .ok_or_else(|| Error::Corrupt("ByteBTree slot overflow".into()))?,
        2 => d.u16()?,
        _ => return Err(Error::Corrupt("invalid ByteBTree slot mode".into())),
    };
    let generation = if gen_mode == 0 {
        prev_rid.generation
    } else {
        u32::try_from(read_varint(d)?)
            .map_err(|_| Error::Corrupt("ByteBTree generation overflow".into()))?
    };
    let rid = RecordId {
        page,
        slot,
        generation,
    };
    if rid.page < 2 || rid.generation == 0 {
        return Err(Error::Corrupt("invalid ByteBTree record ID".into()));
    }
    if !first && key_ord.then_with(|| cmp_rid(prev_rid, rid)) != Ordering::Less {
        return Err(Error::Corrupt("unordered ByteBTree entries".into()));
    }
    Ok(rid)
}

#[derive(Clone, Copy, Debug)]
struct AnchorState {
    root: PageId,
    height: u16,
    entry_count: u64,
}

impl AnchorState {
    fn encode(self, anchor: PageId) -> Result<Page> {
        if self.root < 2
            || self.root == anchor
            || self.height == 0
            || usize::from(self.height) > MAX_HEIGHT
        {
            return Err(Error::Invalid("invalid ByteBTree anchor metadata".into()));
        }
        let mut bytes = Vec::with_capacity(ANCHOR_SIZE);
        bytes.extend_from_slice(ANCHOR_MAGIC);
        bytes.extend_from_slice(&self.root.to_le_bytes());
        bytes.extend_from_slice(&self.height.to_le_bytes());
        bytes.extend_from_slice(&0u16.to_le_bytes());
        bytes.extend_from_slice(&self.entry_count.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        Page::new(anchor, BYTE_ANCHOR_KIND, bytes)
    }

    fn decode(kind: u16, payload: &[u8], anchor: PageId) -> Result<Self> {
        if kind != BYTE_ANCHOR_KIND {
            return Err(Error::Corrupt("invalid ByteBTree anchor kind".into()));
        }
        if payload.len() != ANCHOR_SIZE {
            return Err(Error::Corrupt("invalid ByteBTree anchor length".into()));
        }
        let mut d = Decoder::new(payload);
        if d.take(4)? != ANCHOR_MAGIC {
            return Err(Error::Corrupt("invalid ByteBTree anchor magic".into()));
        }
        let root = d.u64()?;
        let height = d.u16()?;
        let res16 = d.u16()?;
        let entry_count = d.u64()?;
        let res64 = d.u64()?;
        d.finish()?;
        if res16 != 0
            || res64 != 0
            || root < 2
            || root == anchor
            || height == 0
            || usize::from(height) > MAX_HEIGHT
        {
            return Err(Error::Corrupt("invalid ByteBTree anchor fields".into()));
        }
        Ok(Self {
            root,
            height,
            entry_count,
        })
    }
}

#[derive(Debug)]
struct ByteLeaf {
    next: PageId,
    entries: Vec<ByteEntry>,
}

#[derive(Debug)]
struct ByteInternal {
    keys: Vec<ByteEntry>,
    children: Vec<PageId>,
}

#[derive(Debug)]
enum ByteNode {
    Leaf(ByteLeaf),
    Internal(ByteInternal),
}

fn leaf_encoded_size(entries: &[ByteEntry]) -> usize {
    let mut size = NODE_HEADER_SIZE;
    let mut prev_key: &[u8] = &[];
    let mut prev_rid = RID_MIN;
    for (k, r) in entries {
        size += encoded_entry_cost(prev_key, prev_rid, k, *r);
        prev_key = k;
        prev_rid = *r;
    }
    size
}

fn internal_encoded_size(keys: &[ByteEntry]) -> usize {
    let mut size = NODE_HEADER_SIZE + 8;
    let mut prev_key: &[u8] = &[];
    let mut prev_rid = RID_MIN;
    for (k, r) in keys {
        size += encoded_entry_cost(prev_key, prev_rid, k, *r) + 8;
        prev_key = k;
        prev_rid = *r;
    }
    size
}

impl ByteNode {
    fn encode(&self, id: PageId, anchor: PageId) -> Result<Page> {
        match self {
            Self::Leaf(leaf) => {
                if leaf.next == 1 || leaf.next == id || leaf.next == anchor {
                    return Err(Error::Invalid("invalid ByteBTree leaf next pointer".into()));
                }
                let count = u16::try_from(leaf.entries.len())
                    .map_err(|_| Error::Invalid("ByteBTree leaf entry count overflow".into()))?;
                let mut bytes =
                    Vec::with_capacity(MAX_PAYLOAD.min(leaf_encoded_size(&leaf.entries)));
                bytes.extend_from_slice(LEAF_MAGIC);
                bytes.extend_from_slice(&anchor.to_le_bytes());
                bytes.extend_from_slice(&leaf.next.to_le_bytes());
                bytes.extend_from_slice(&count.to_le_bytes());
                bytes.extend_from_slice(&0u16.to_le_bytes());

                let mut prev_key: &[u8] = &[];
                let mut prev_rid = RID_MIN;
                for (i, (k, r)) in leaf.entries.iter().enumerate() {
                    if i > 0 && cmp_composite(prev_key, prev_rid, k, *r) != Ordering::Less {
                        return Err(Error::Invalid("unsorted ByteBTree leaf entries".into()));
                    }
                    encode_compressed_entry(&mut bytes, prev_key, prev_rid, k, *r)?;
                    prev_key = k;
                    prev_rid = *r;
                }
                if bytes.len() > MAX_PAYLOAD {
                    return Err(Error::Invalid(
                        "ByteBTree leaf exceeds page capacity".into(),
                    ));
                }
                Page::new(id, BYTE_LEAF_KIND, bytes)
            }
            Self::Internal(internal) => {
                if internal.keys.is_empty() || internal.children.len() != internal.keys.len() + 1 {
                    return Err(Error::Invalid(
                        "invalid ByteBTree internal node shape".into(),
                    ));
                }
                for &child in &internal.children {
                    if child < 2 || child == id || child == anchor {
                        return Err(Error::Invalid("invalid ByteBTree child pointer".into()));
                    }
                }
                let count = u16::try_from(internal.keys.len())
                    .map_err(|_| Error::Invalid("ByteBTree internal count overflow".into()))?;
                let mut bytes =
                    Vec::with_capacity(MAX_PAYLOAD.min(internal_encoded_size(&internal.keys)));
                bytes.extend_from_slice(INTERNAL_MAGIC);
                bytes.extend_from_slice(&anchor.to_le_bytes());
                bytes.extend_from_slice(&internal.children[0].to_le_bytes());
                bytes.extend_from_slice(&count.to_le_bytes());
                bytes.extend_from_slice(&0u16.to_le_bytes());

                let mut prev_key: &[u8] = &[];
                let mut prev_rid = RID_MIN;
                for (i, ((k, r), &child)) in internal
                    .keys
                    .iter()
                    .zip(&internal.children[1..])
                    .enumerate()
                {
                    if i > 0 && cmp_composite(prev_key, prev_rid, k, *r) != Ordering::Less {
                        return Err(Error::Invalid(
                            "unsorted ByteBTree internal separators".into(),
                        ));
                    }
                    encode_compressed_entry(&mut bytes, prev_key, prev_rid, k, *r)?;
                    bytes.extend_from_slice(&child.to_le_bytes());
                    prev_key = k;
                    prev_rid = *r;
                }
                if bytes.len() > MAX_PAYLOAD {
                    return Err(Error::Invalid(
                        "ByteBTree internal node exceeds page capacity".into(),
                    ));
                }
                Page::new(id, BYTE_INTERNAL_KIND, bytes)
            }
        }
    }

    fn decode_raw(kind: u16, payload: &[u8], id: PageId, anchor: PageId) -> Result<Self> {
        let mut d = Decoder::new(payload);
        let magic = d.take(4)?;
        if d.u64()? != anchor {
            return Err(Error::Corrupt("ByteBTree ownership mismatch".into()));
        }
        let ptr_field = d.u64()?;
        let count = d.u16()? as usize;
        if d.u16()? != 0 {
            return Err(Error::Corrupt("ByteBTree reserved fields".into()));
        }
        match (kind, magic) {
            (BYTE_LEAF_KIND, m) if m == LEAF_MAGIC => {
                if ptr_field == 1 || ptr_field == id || ptr_field == anchor {
                    return Err(Error::Corrupt("invalid ByteBTree leaf next pointer".into()));
                }
                let mut entries = Vec::with_capacity(count.min(1024));
                let mut key_buf = Vec::new();
                let mut prev_rid = RID_MIN;
                for i in 0..count {
                    let rid = decode_compressed_entry_into(&mut d, &mut key_buf, prev_rid, i == 0)?;
                    prev_rid = rid;
                    entries.push((key_buf.clone(), rid));
                }
                d.finish()?;
                Ok(Self::Leaf(ByteLeaf {
                    next: ptr_field,
                    entries,
                }))
            }
            (BYTE_INTERNAL_KIND, m) if m == INTERNAL_MAGIC => {
                if count == 0 || ptr_field < 2 || ptr_field == id || ptr_field == anchor {
                    return Err(Error::Corrupt("invalid ByteBTree internal header".into()));
                }
                let mut keys = Vec::with_capacity(count.min(1024));
                let mut children = Vec::with_capacity(count.min(1024) + 1);
                children.push(ptr_field);
                let mut key_buf = Vec::new();
                let mut prev_rid = RID_MIN;
                for i in 0..count {
                    let rid = decode_compressed_entry_into(&mut d, &mut key_buf, prev_rid, i == 0)?;
                    let child = d.u64()?;
                    if child < 2 || child == id || child == anchor {
                        return Err(Error::Corrupt("invalid ByteBTree child pointer".into()));
                    }
                    prev_rid = rid;
                    keys.push((key_buf.clone(), rid));
                    children.push(child);
                }
                d.finish()?;
                Ok(Self::Internal(ByteInternal { keys, children }))
            }
            _ => Err(Error::Corrupt(
                "invalid ByteBTree page kind or magic".into(),
            )),
        }
    }
}

enum DescendStep {
    Leaf,
    Child {
        next: PageId,
        child_idx: usize,
        upper: Option<ByteEntry>,
    },
}

fn step_internal_raw(
    kind: u16,
    payload: &[u8],
    id: PageId,
    anchor: PageId,
    target: Option<(&[u8], RecordId)>,
) -> Result<DescendStep> {
    if kind == BYTE_LEAF_KIND {
        return Ok(DescendStep::Leaf);
    }
    if kind != BYTE_INTERNAL_KIND {
        return Err(Error::Corrupt("unexpected ByteBTree node kind".into()));
    }
    let mut d = Decoder::new(payload);
    if d.take(4)? != INTERNAL_MAGIC || d.u64()? != anchor {
        return Err(Error::Corrupt("ByteBTree internal header mismatch".into()));
    }
    let first_child = d.u64()?;
    let count = d.u16()? as usize;
    if d.u16()? != 0 || count == 0 || first_child < 2 || first_child == id || first_child == anchor
    {
        return Err(Error::Corrupt("invalid ByteBTree internal node".into()));
    }
    let mut key_buf = Vec::new();
    let mut prev_rid = RID_MIN;
    let mut selected_child = first_child;
    let mut selected_idx = 0usize;
    let mut upper: Option<ByteEntry> = None;

    for i in 0..count {
        let rid = decode_compressed_entry_into(&mut d, &mut key_buf, prev_rid, i == 0)?;
        let child = d.u64()?;
        if child < 2 || child == id || child == anchor {
            return Err(Error::Corrupt("invalid ByteBTree child pointer".into()));
        }
        prev_rid = rid;
        if let Some((tk, tr)) = target {
            if cmp_composite(&key_buf, rid, tk, tr) != Ordering::Greater {
                selected_child = child;
                selected_idx = i + 1;
            } else if upper.is_none() {
                upper = Some((key_buf.clone(), rid));
            }
        } else if i == 0 {
            upper = Some((key_buf.clone(), rid));
        }
    }
    d.finish()?;
    Ok(DescendStep::Child {
        next: selected_child,
        child_idx: selected_idx,
        upper,
    })
}

fn collect_internal_children_raw(
    kind: u16,
    payload: &[u8],
    id: PageId,
    anchor: PageId,
) -> Result<Option<Vec<PageId>>> {
    if kind == BYTE_LEAF_KIND {
        let mut d = Decoder::new(payload);
        if d.take(4)? != LEAF_MAGIC || d.u64()? != anchor {
            return Err(Error::Corrupt("ByteBTree leaf header mismatch".into()));
        }
        return Ok(None);
    }
    if kind != BYTE_INTERNAL_KIND {
        return Err(Error::Corrupt("unexpected ByteBTree node kind".into()));
    }
    let ByteNode::Internal(internal) = ByteNode::decode_raw(kind, payload, id, anchor)? else {
        unreachable!()
    };
    Ok(Some(internal.children))
}

fn split_leaf_entries(
    entries: Vec<ByteEntry>,
    target_bytes: usize,
    prefer_right_append: bool,
) -> Result<Vec<Vec<ByteEntry>>> {
    let total = leaf_encoded_size(&entries);
    if total <= target_bytes {
        return Ok(vec![entries]);
    }

    // Try a balanced or append-skewed 2-way split when possible and desired.
    if target_bytes == MAX_PAYLOAD && entries.len() >= 2 {
        let mut cum = Vec::with_capacity(entries.len() + 1);
        cum.push(NODE_HEADER_SIZE);
        let mut prev_key: &[u8] = &[];
        let mut prev_rid = RID_MIN;
        let mut acc = NODE_HEADER_SIZE;
        for (k, r) in &entries {
            acc += encoded_entry_cost(prev_key, prev_rid, k, *r);
            cum.push(acc);
            prev_key = k;
            prev_rid = *r;
        }
        let goal = if prefer_right_append && entries.len() >= 4 {
            (MAX_PAYLOAD * 82) / 100
        } else {
            acc / 2
        };
        let mut mid = cum.partition_point(|&c| c < goal);
        mid = mid.clamp(1, entries.len() - 1);
        for delta in 0..entries.len() {
            for candidate in [
                mid.checked_sub(delta),
                if delta > 0 {
                    mid.checked_add(delta)
                } else {
                    None
                },
            ]
            .into_iter()
            .flatten()
            {
                if candidate == 0 || candidate >= entries.len() {
                    continue;
                }
                if cum[candidate] <= MAX_PAYLOAD
                    && leaf_encoded_size(&entries[candidate..]) <= MAX_PAYLOAD
                {
                    let mut left = entries;
                    let right = left.split_off(candidate);
                    return Ok(vec![left, right]);
                }
            }
        }
    }

    // Multi-way greedy chunking respecting `target_bytes` and hard cap `MAX_PAYLOAD`.
    let cap = target_bytes.min(MAX_PAYLOAD);
    let mut chunks = Vec::new();
    let mut start = 0usize;
    while start < entries.len() {
        let mut end = start + 1;
        let mut bytes = NODE_HEADER_SIZE
            + encoded_entry_cost(&[], RID_MIN, &entries[start].0, entries[start].1);
        while end < entries.len() {
            let cost = encoded_entry_cost(
                &entries[end - 1].0,
                entries[end - 1].1,
                &entries[end].0,
                entries[end].1,
            );
            if bytes + cost > cap {
                break;
            }
            bytes += cost;
            end += 1;
        }
        chunks.push(entries[start..end].to_vec());
        start = end;
    }
    Ok(chunks)
}

fn split_internal_entries(
    keys: Vec<ByteEntry>,
    children: Vec<PageId>,
) -> Result<(Vec<ByteInternal>, Vec<ByteEntry>)> {
    if keys.is_empty() || children.len() != keys.len() + 1 {
        return Err(Error::Invalid(
            "invalid ByteBTree internal split input".into(),
        ));
    }
    if internal_encoded_size(&keys) <= MAX_PAYLOAD {
        return Ok((vec![ByteInternal { keys, children }], Vec::new()));
    }

    if keys.len() >= 3 {
        let mut cum = Vec::with_capacity(keys.len() + 1);
        cum.push(NODE_HEADER_SIZE + 8);
        let mut prev_key: &[u8] = &[];
        let mut prev_rid = RID_MIN;
        let mut acc = NODE_HEADER_SIZE + 8;
        for (k, r) in &keys {
            acc += encoded_entry_cost(prev_key, prev_rid, k, *r) + 8;
            cum.push(acc);
            prev_key = k;
            prev_rid = *r;
        }
        let goal = acc / 2;
        let mut mid = cum.partition_point(|&c| c < goal);
        mid = mid.clamp(1, keys.len() - 2);
        for delta in 0..keys.len() {
            for s in [
                mid.checked_sub(delta),
                if delta > 0 {
                    mid.checked_add(delta)
                } else {
                    None
                },
            ]
            .into_iter()
            .flatten()
            {
                if s == 0 || s + 1 >= keys.len() {
                    continue;
                }
                if cum[s] <= MAX_PAYLOAD && internal_encoded_size(&keys[s + 1..]) <= MAX_PAYLOAD {
                    let mut left_keys = keys;
                    let mut right_keys = left_keys.split_off(s);
                    let promo = right_keys.remove(0);
                    let mut left_children = children;
                    let right_children = left_children.split_off(s + 1);
                    return Ok((
                        vec![
                            ByteInternal {
                                keys: left_keys,
                                children: left_children,
                            },
                            ByteInternal {
                                keys: right_keys,
                                children: right_children,
                            },
                        ],
                        vec![promo],
                    ));
                }
            }
        }
    }

    // General multi-way partition where every chunk has >= 1 key and <= MAX_PAYLOAD.
    let mut nodes = Vec::new();
    let mut promos = Vec::new();
    let mut start = 0usize;
    while start < keys.len() {
        let mut end = start + 1;
        let mut bytes = NODE_HEADER_SIZE
            + 8
            + encoded_entry_cost(&[], RID_MIN, &keys[start].0, keys[start].1)
            + 8;
        while end < keys.len() {
            let cost =
                encoded_entry_cost(&keys[end - 1].0, keys[end - 1].1, &keys[end].0, keys[end].1)
                    + 8;
            if bytes + cost > MAX_PAYLOAD {
                break;
            }
            bytes += cost;
            end += 1;
        }
        if end == keys.len() {
            nodes.push(ByteInternal {
                keys: keys[start..end].to_vec(),
                children: children[start..=end].to_vec(),
            });
            break;
        }
        // Leave >= 1 key for the trailing node after promoting `keys[end]`.
        if keys.len() - (end + 1) == 0 {
            if end - start < 2 {
                return Err(Error::Invalid(
                    "ByteBTree internal separator exceeds node capacity".into(),
                ));
            }
            end -= 1;
        }
        nodes.push(ByteInternal {
            keys: keys[start..end].to_vec(),
            children: children[start..=end].to_vec(),
        });
        promos.push(keys[end].clone());
        start = end + 1;
    }
    Ok((nodes, promos))
}

fn bounds_satisfiable(lower: &Bound<Vec<u8>>, upper: &Bound<Vec<u8>>) -> bool {
    match (lower, upper) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => true,
        (Bound::Included(a), Bound::Included(b)) => a <= b,
        (Bound::Included(a), Bound::Excluded(b))
        | (Bound::Excluded(a), Bound::Included(b))
        | (Bound::Excluded(a), Bound::Excluded(b)) => a < b,
    }
}

struct LeafPath {
    path: Vec<(PageId, usize)>,
    leaf_id: PageId,
    upper: Option<ByteEntry>,
}

#[derive(Clone, Copy, Debug)]
pub struct ByteBTree {
    pub anchor: PageId,
}

impl ByteBTree {
    pub fn create(store: &mut impl PageStore) -> Result<Self> {
        let anchor = store.allocate_page()?;
        let root = store.allocate_page()?;
        let tree = Self { anchor };
        tree.write_node(
            store,
            root,
            &ByteNode::Leaf(ByteLeaf {
                next: 0,
                entries: Vec::new(),
            }),
        )?;
        AnchorState {
            root,
            height: 1,
            entry_count: 0,
        }
        .encode(anchor)
        .and_then(|page| store.write_owned_page(page))?;
        Ok(tree)
    }

    /// Resets the tree to an empty single-leaf state reusing `self.anchor` and
    /// returns all previous non-anchor page IDs to be freed by the caller.
    pub fn reset(&self, store: &mut impl PageStore) -> Result<Vec<PageId>> {
        let pages = self.collect_pages(store)?;
        let freed: Vec<PageId> = pages
            .into_iter()
            .filter(|&pid| pid != self.anchor)
            .collect();
        let fresh_root = store.allocate_page()?;
        self.write_node(
            store,
            fresh_root,
            &ByteNode::Leaf(ByteLeaf {
                next: 0,
                entries: Vec::new(),
            }),
        )?;
        AnchorState {
            root: fresh_root,
            height: 1,
            entry_count: 0,
        }
        .encode(self.anchor)
        .and_then(|page| store.write_owned_page(page))?;
        Ok(freed)
    }

    pub fn entry_count(&self, store: &mut impl PageStore) -> Result<u64> {
        Ok(self.anchor_state(store)?.entry_count)
    }

    fn anchor_state(&self, store: &mut impl PageStore) -> Result<AnchorState> {
        store.with_page(self.anchor, |page| {
            AnchorState::decode(page.kind, &page.payload, self.anchor)
        })
    }

    fn write_anchor(&self, store: &mut impl PageStore, state: AnchorState) -> Result<()> {
        store.write_owned_page(state.encode(self.anchor)?)
    }

    fn load_node(&self, store: &mut impl PageStore, id: PageId) -> Result<ByteNode> {
        let page = store.read_page(id)?;
        ByteNode::decode_raw(page.kind, &page.payload, id, self.anchor)
    }

    fn load_leaf(&self, store: &mut impl PageStore, id: PageId) -> Result<ByteLeaf> {
        match self.load_node(store, id)? {
            ByteNode::Leaf(leaf) => Ok(leaf),
            ByteNode::Internal(_) => Err(Error::Corrupt("expected ByteBTree leaf node".into())),
        }
    }

    fn load_internal(&self, store: &mut impl PageStore, id: PageId) -> Result<ByteInternal> {
        match self.load_node(store, id)? {
            ByteNode::Internal(internal) => Ok(internal),
            ByteNode::Leaf(_) => Err(Error::Corrupt("expected ByteBTree internal node".into())),
        }
    }

    fn write_node(&self, store: &mut impl PageStore, id: PageId, node: &ByteNode) -> Result<()> {
        store.write_owned_page(node.encode(id, self.anchor)?)
    }

    fn leaf_for_with_path(
        &self,
        store: &mut impl PageStore,
        state: AnchorState,
        target: Option<(&[u8], RecordId)>,
    ) -> Result<LeafPath> {
        let mut id = state.root;
        let mut visited = [0u64; MAX_HEIGHT];
        let mut path = Vec::with_capacity(usize::from(state.height));
        let mut tightest_upper: Option<ByteEntry> = None;

        for depth in 0..usize::from(state.height) {
            if visited[..depth].contains(&id) {
                return Err(Error::Corrupt("ByteBTree cycle".into()));
            }
            visited[depth] = id;
            let step = if depth <= 1 && !store.has_zero_copy_store() {
                store.with_page(id, |page| {
                    step_internal_raw(page.kind, &page.payload, id, self.anchor, target)
                })?
            } else {
                store.with_point_page(id, |kind, payload| {
                    step_internal_raw(kind, payload, id, self.anchor, target)
                })?
            };
            match step {
                DescendStep::Leaf => {
                    if depth + 1 != usize::from(state.height) {
                        return Err(Error::Corrupt("ByteBTree leaf at unexpected depth".into()));
                    }
                    return Ok(LeafPath {
                        path,
                        leaf_id: id,
                        upper: tightest_upper,
                    });
                }
                DescendStep::Child {
                    next,
                    child_idx,
                    upper,
                } => {
                    if depth + 1 == usize::from(state.height) {
                        return Err(Error::Corrupt("expected ByteBTree leaf at height".into()));
                    }
                    if let Some(u) = upper {
                        tightest_upper = Some(u);
                    }
                    path.push((id, child_idx));
                    id = next;
                }
            }
        }
        Err(Error::Corrupt(
            "ByteBTree missing leaf within declared height".into(),
        ))
    }

    fn leaf_for(
        &self,
        store: &mut impl PageStore,
        target: Option<(&[u8], RecordId)>,
    ) -> Result<PageId> {
        let state = self.anchor_state(store)?;
        let lp = self.leaf_for_with_path(store, state, target)?;
        Ok(lp.leaf_id)
    }

    fn apply_promoted_splits(
        &self,
        store: &mut impl PageStore,
        state: &mut AnchorState,
        mut path: Vec<(PageId, usize)>,
        mut promos: Vec<(ByteEntry, PageId)>,
    ) -> Result<()> {
        while !promos.is_empty() {
            if let Some((parent_id, child_idx)) = path.pop() {
                let mut internal = self.load_internal(store, parent_id)?;
                if child_idx >= internal.children.len() {
                    return Err(Error::Corrupt(
                        "ByteBTree parent child index out of range".into(),
                    ));
                }
                let insert_pos = child_idx;
                let extra = promos.len();
                let mut new_keys = Vec::with_capacity(internal.keys.len() + extra);
                new_keys.extend_from_slice(&internal.keys[..insert_pos]);
                for (k, _) in &promos {
                    new_keys.push(k.clone());
                }
                new_keys.extend_from_slice(&internal.keys[insert_pos..]);

                let mut new_children = Vec::with_capacity(internal.children.len() + extra);
                new_children.extend_from_slice(&internal.children[..=child_idx]);
                for (_, cid) in &promos {
                    new_children.push(*cid);
                }
                new_children.extend_from_slice(&internal.children[child_idx + 1..]);

                if internal_encoded_size(&new_keys) <= MAX_PAYLOAD {
                    internal.keys = new_keys;
                    internal.children = new_children;
                    self.write_node(store, parent_id, &ByteNode::Internal(internal))?;
                    promos.clear();
                    break;
                }

                let (mut chunks, up_promos) = split_internal_entries(new_keys, new_children)?;
                let first = chunks.remove(0);
                self.write_node(store, parent_id, &ByteNode::Internal(first))?;
                let mut next_promos = Vec::with_capacity(chunks.len());
                for (node, sep) in chunks.into_iter().zip(up_promos) {
                    let nid = store.allocate_page()?;
                    self.write_node(store, nid, &ByteNode::Internal(node))?;
                    next_promos.push((sep, nid));
                }
                promos = next_promos;
            } else {
                // Build one or more root layers until a single root node holds all pointers.
                let mut level_children = Vec::with_capacity(promos.len() + 1);
                level_children.push(state.root);
                let mut level_keys = Vec::with_capacity(promos.len());
                for (k, cid) in promos {
                    level_keys.push(k);
                    level_children.push(cid);
                }
                while !level_keys.is_empty() {
                    state.height = state
                        .height
                        .checked_add(1)
                        .filter(|&h| usize::from(h) <= MAX_HEIGHT)
                        .ok_or_else(|| Error::Invalid("ByteBTree exceeds height limit".into()))?;
                    let (chunks, up_promos) = split_internal_entries(level_keys, level_children)?;
                    if chunks.len() == 1 {
                        let root_id = store.allocate_page()?;
                        self.write_node(
                            store,
                            root_id,
                            &ByteNode::Internal(chunks.into_iter().next().unwrap()),
                        )?;
                        state.root = root_id;
                        break;
                    }
                    let mut next_children = Vec::with_capacity(chunks.len());
                    for node in chunks {
                        let nid = store.allocate_page()?;
                        self.write_node(store, nid, &ByteNode::Internal(node))?;
                        next_children.push(nid);
                    }
                    level_keys = up_promos;
                    level_children = next_children;
                }
                promos = Vec::new();
            }
        }
        Ok(())
    }

    pub fn contains(&self, store: &mut impl PageStore, key: &[u8], rid: RecordId) -> Result<bool> {
        validate_key(key)?;
        validate_rid(rid)?;
        let state = self.anchor_state(store)?;
        let LeafPath { leaf_id, .. } = self.leaf_for_with_path(store, state, Some((key, rid)))?;
        let leaf = self.load_leaf(store, leaf_id)?;
        let pos = leaf
            .entries
            .partition_point(|(ek, er)| cmp_composite(ek, *er, key, rid) == Ordering::Less);
        Ok(matches!(
            leaf.entries.get(pos),
            Some((ek, er)) if ek.as_slice() == key && *er == rid
        ))
    }

    pub fn insert(&self, store: &mut impl PageStore, key: &[u8], rid: RecordId) -> Result<bool> {
        validate_key(key)?;
        validate_rid(rid)?;
        let mut state = self.anchor_state(store)?;
        let LeafPath { path, leaf_id, .. } =
            self.leaf_for_with_path(store, state, Some((key, rid)))?;
        let mut leaf = self.load_leaf(store, leaf_id)?;
        let pos = leaf
            .entries
            .partition_point(|(ek, er)| cmp_composite(ek, *er, key, rid) == Ordering::Less);
        if let Some((ek, er)) = leaf.entries.get(pos)
            && ek.as_slice() == key
            && *er == rid
        {
            return Ok(false);
        }
        let appended_end = pos == leaf.entries.len();
        leaf.entries.insert(pos, (key.to_vec(), rid));
        state.entry_count = state
            .entry_count
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("ByteBTree entry count overflow".into()))?;

        if leaf_encoded_size(&leaf.entries) <= MAX_PAYLOAD {
            self.write_node(store, leaf_id, &ByteNode::Leaf(leaf))?;
            self.write_anchor(store, state)?;
            return Ok(true);
        }

        let old_next = leaf.next;
        let mut chunks = split_leaf_entries(leaf.entries, MAX_PAYLOAD, appended_end)?;
        let first_entries = chunks.remove(0);
        let mut chunk_ids = Vec::with_capacity(chunks.len());
        for _ in &chunks {
            chunk_ids.push(store.allocate_page()?);
        }

        let first_next = chunk_ids.first().copied().unwrap_or(old_next);
        self.write_node(
            store,
            leaf_id,
            &ByteNode::Leaf(ByteLeaf {
                next: first_next,
                entries: first_entries,
            }),
        )?;

        let mut promos = Vec::with_capacity(chunks.len());
        for (i, entries) in chunks.into_iter().enumerate() {
            let cid = chunk_ids[i];
            let next = chunk_ids.get(i + 1).copied().unwrap_or(old_next);
            let sep = entries[0].clone();
            self.write_node(store, cid, &ByteNode::Leaf(ByteLeaf { next, entries }))?;
            promos.push((sep, cid));
        }
        self.apply_promoted_splits(store, &mut state, path, promos)?;
        self.write_anchor(store, state)?;
        Ok(true)
    }

    pub fn delete(&self, store: &mut impl PageStore, key: &[u8], rid: RecordId) -> Result<bool> {
        validate_key(key)?;
        validate_rid(rid)?;
        let mut state = self.anchor_state(store)?;
        let LeafPath { leaf_id, .. } = self.leaf_for_with_path(store, state, Some((key, rid)))?;
        let mut leaf = self.load_leaf(store, leaf_id)?;
        let pos = leaf
            .entries
            .partition_point(|(ek, er)| cmp_composite(ek, *er, key, rid) == Ordering::Less);
        let Some((ek, er)) = leaf.entries.get(pos) else {
            return Ok(false);
        };
        if ek.as_slice() != key || *er != rid {
            return Ok(false);
        }
        leaf.entries.remove(pos);
        self.write_node(store, leaf_id, &ByteNode::Leaf(leaf))?;
        state.entry_count = state
            .entry_count
            .checked_sub(1)
            .ok_or_else(|| Error::Corrupt("ByteBTree entry count underflow".into()))?;
        self.write_anchor(store, state)?;
        Ok(true)
    }

    /// Inserts all entries from `entries`, sorting and deduplicating in place.
    /// When the tree is currently empty, builds leaves bottom-up at high density
    /// reusing the initial empty root leaf so zero orphan pages are created.
    pub fn insert_batch(
        &self,
        store: &mut impl PageStore,
        entries: &mut Vec<ByteEntry>,
    ) -> Result<usize> {
        if entries.is_empty() {
            return Ok(0);
        }
        for (k, r) in entries.iter() {
            validate_key(k)?;
            validate_rid(*r)?;
        }
        entries.sort_unstable_by(|a, b| cmp_composite(&a.0, a.1, &b.0, b.1));
        entries.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);

        let mut state = self.anchor_state(store)?;
        if state.entry_count == 0 && state.height == 1 {
            let root_leaf = self.load_leaf(store, state.root)?;
            if root_leaf.entries.is_empty() && root_leaf.next == 0 {
                let taken = std::mem::take(entries);
                let inserted = taken.len();
                let chunks = split_leaf_entries(taken, BULK_TARGET_BYTES, false)?;
                let mut page_ids = Vec::with_capacity(chunks.len());
                page_ids.push(state.root);
                for _ in 1..chunks.len() {
                    page_ids.push(store.allocate_page()?);
                }
                let mut seps = Vec::with_capacity(chunks.len().saturating_sub(1));
                for (i, chunk) in chunks.into_iter().enumerate() {
                    if i > 0 {
                        seps.push(chunk[0].clone());
                    }
                    let next = page_ids.get(i + 1).copied().unwrap_or(0);
                    self.write_node(
                        store,
                        page_ids[i],
                        &ByteNode::Leaf(ByteLeaf {
                            next,
                            entries: chunk,
                        }),
                    )?;
                }
                let mut level_children = page_ids;
                let mut level_keys = seps;
                while !level_keys.is_empty() {
                    state.height = state
                        .height
                        .checked_add(1)
                        .filter(|&h| usize::from(h) <= MAX_HEIGHT)
                        .ok_or_else(|| Error::Invalid("ByteBTree exceeds height limit".into()))?;
                    let (nodes, up_promos) = split_internal_entries(level_keys, level_children)?;
                    let mut next_children = Vec::with_capacity(nodes.len());
                    for node in nodes {
                        let nid = store.allocate_page()?;
                        self.write_node(store, nid, &ByteNode::Internal(node))?;
                        next_children.push(nid);
                    }
                    if next_children.len() == 1 {
                        state.root = next_children[0];
                        break;
                    }
                    level_keys = up_promos;
                    level_children = next_children;
                }
                state.entry_count = inserted as u64;
                self.write_anchor(store, state)?;
                return Ok(inserted);
            }
        }

        let taken = std::mem::take(entries);
        let mut iter = taken.into_iter().peekable();
        let mut inserted = 0usize;

        while let Some(first) = iter.peek() {
            let LeafPath {
                path,
                leaf_id,
                upper,
            } = self.leaf_for_with_path(store, state, Some((&first.0, first.1)))?;
            let mut batch_slice = Vec::new();
            while let Some(next_item) = iter.peek() {
                if let Some((uk, ur)) = &upper
                    && cmp_composite(&next_item.0, next_item.1, uk, *ur) != Ordering::Less
                {
                    break;
                }
                batch_slice.push(iter.next().expect("peeked entry"));
            }

            let leaf = self.load_leaf(store, leaf_id)?;
            let old_len = leaf.entries.len();
            let old_next = leaf.next;
            let mut merged = Vec::with_capacity(old_len + batch_slice.len());
            let mut a = leaf.entries.into_iter().peekable();
            let mut b = batch_slice.into_iter().peekable();
            while let (Some(x), Some(y)) = (a.peek(), b.peek()) {
                match cmp_composite(&x.0, x.1, &y.0, y.1) {
                    Ordering::Less => merged.push(a.next().unwrap()),
                    Ordering::Greater => merged.push(b.next().unwrap()),
                    Ordering::Equal => {
                        merged.push(a.next().unwrap());
                        let _ = b.next();
                    }
                }
            }
            merged.extend(a);
            merged.extend(b);

            let delta = merged.len() - old_len;
            if delta == 0 {
                continue;
            }
            inserted += delta;
            state.entry_count = state
                .entry_count
                .checked_add(delta as u64)
                .ok_or_else(|| Error::Invalid("ByteBTree entry count overflow".into()))?;

            if leaf_encoded_size(&merged) <= MAX_PAYLOAD {
                self.write_node(
                    store,
                    leaf_id,
                    &ByteNode::Leaf(ByteLeaf {
                        next: old_next,
                        entries: merged,
                    }),
                )?;
                continue;
            }

            let target = if old_next == 0 && merged.len() > old_len && old_len == 0 {
                BULK_TARGET_BYTES
            } else {
                MAX_PAYLOAD
            };
            let mut chunks = split_leaf_entries(merged, target, true)?;
            let first_entries = chunks.remove(0);
            let mut chunk_ids = Vec::with_capacity(chunks.len());
            for _ in &chunks {
                chunk_ids.push(store.allocate_page()?);
            }
            let first_next = chunk_ids.first().copied().unwrap_or(old_next);
            self.write_node(
                store,
                leaf_id,
                &ByteNode::Leaf(ByteLeaf {
                    next: first_next,
                    entries: first_entries,
                }),
            )?;
            let mut promos = Vec::with_capacity(chunks.len());
            for (i, chunk) in chunks.into_iter().enumerate() {
                let cid = chunk_ids[i];
                let next = chunk_ids.get(i + 1).copied().unwrap_or(old_next);
                let sep = chunk[0].clone();
                self.write_node(
                    store,
                    cid,
                    &ByteNode::Leaf(ByteLeaf {
                        next,
                        entries: chunk,
                    }),
                )?;
                promos.push((sep, cid));
            }
            self.apply_promoted_splits(store, &mut state, path, promos)?;
        }

        if inserted > 0 {
            self.write_anchor(store, state)?;
        }
        Ok(inserted)
    }

    pub fn remove_batch(
        &self,
        store: &mut impl PageStore,
        entries: &mut Vec<ByteEntry>,
    ) -> Result<usize> {
        self.remove_batch_inner(store, entries, false)
            .map(|(removed, _)| removed)
    }

    pub fn remove_batch_present(
        &self,
        store: &mut impl PageStore,
        entries: &mut Vec<ByteEntry>,
    ) -> Result<Vec<ByteEntry>> {
        self.remove_batch_inner(store, entries, true)
            .map(|(_, present)| present)
    }

    fn remove_batch_inner(
        &self,
        store: &mut impl PageStore,
        entries: &mut Vec<ByteEntry>,
        collect_present: bool,
    ) -> Result<(usize, Vec<ByteEntry>)> {
        if entries.is_empty() {
            return Ok((0, Vec::new()));
        }
        for (k, r) in entries.iter() {
            validate_key(k)?;
            validate_rid(*r)?;
        }
        entries.sort_unstable_by(|a, b| cmp_composite(&a.0, a.1, &b.0, b.1));
        entries.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);

        let mut state = self.anchor_state(store)?;
        let taken = std::mem::take(entries);
        let mut iter = taken.into_iter().peekable();
        let mut removed = 0usize;
        let mut present = Vec::new();

        while let Some(first) = iter.peek() {
            let LeafPath { leaf_id, upper, .. } =
                self.leaf_for_with_path(store, state, Some((&first.0, first.1)))?;
            let mut batch_slice = Vec::new();
            while let Some(next_item) = iter.peek() {
                if let Some((uk, ur)) = &upper
                    && cmp_composite(&next_item.0, next_item.1, uk, *ur) != Ordering::Less
                {
                    break;
                }
                batch_slice.push(iter.next().expect("peeked entry"));
            }

            let leaf = self.load_leaf(store, leaf_id)?;
            if leaf.entries.is_empty() {
                continue;
            }
            let mut kept = Vec::with_capacity(leaf.entries.len());
            let mut local_removed = 0usize;
            let mut r_idx = 0usize;
            for item in leaf.entries {
                while r_idx < batch_slice.len()
                    && cmp_composite(&batch_slice[r_idx].0, batch_slice[r_idx].1, &item.0, item.1)
                        == Ordering::Less
                {
                    r_idx += 1;
                }
                if r_idx < batch_slice.len()
                    && batch_slice[r_idx].0 == item.0
                    && batch_slice[r_idx].1 == item.1
                {
                    local_removed += 1;
                    r_idx += 1;
                    if collect_present {
                        present.push(item);
                    }
                } else {
                    kept.push(item);
                }
            }
            if local_removed > 0 {
                removed += local_removed;
                self.write_node(
                    store,
                    leaf_id,
                    &ByteNode::Leaf(ByteLeaf {
                        next: leaf.next,
                        entries: kept,
                    }),
                )?;
            }
        }

        if removed > 0 {
            state.entry_count = state
                .entry_count
                .checked_sub(removed as u64)
                .ok_or_else(|| Error::Corrupt("ByteBTree entry count underflow".into()))?;
            self.write_anchor(store, state)?;
        }
        Ok((removed, present))
    }

    pub fn has_key(&self, store: &mut impl PageStore, key: &[u8]) -> Result<bool> {
        let mut cursor =
            self.range_cursor(Bound::Included(key.to_vec()), Bound::Included(key.to_vec()));
        Ok(!cursor.next_batch(store, 1)?.is_empty())
    }

    pub fn has_any_in_range(
        &self,
        store: &mut impl PageStore,
        lower: &Bound<Vec<u8>>,
        upper: &Bound<Vec<u8>>,
    ) -> Result<bool> {
        if !bounds_satisfiable(lower, upper) {
            return Ok(false);
        }
        let mut cursor = self.range_cursor(lower.clone(), upper.clone());
        Ok(!cursor.next_batch(store, 1)?.is_empty())
    }

    pub fn range_cursor(&self, lower: Bound<Vec<u8>>, upper: Bound<Vec<u8>>) -> ByteRangeCursor {
        ByteRangeCursor::new(*self, lower, upper)
    }

    pub fn collect_pages(&self, store: &mut impl PageStore) -> Result<Vec<PageId>> {
        let state = self.anchor_state(store)?;
        let mut pages = vec![self.anchor];
        let mut seen = HashSet::new();
        seen.insert(self.anchor);
        let mut stack = vec![state.root];
        while let Some(id) = stack.pop() {
            if !seen.insert(id) {
                return Err(Error::Corrupt("ByteBTree page cycle".into()));
            }
            pages.push(id);
            let children = store.with_page(id, |page| {
                collect_internal_children_raw(page.kind, &page.payload, id, self.anchor)
            })?;
            if let Some(ch) = children {
                for &child in ch.iter().rev() {
                    stack.push(child);
                }
            }
        }
        Ok(pages)
    }

    pub fn check(&self, store: &mut impl PageStore) -> Result<u64> {
        let state = self.anchor_state(store)?;
        let mut visited = HashSet::new();
        visited.insert(self.anchor);
        let mut leaves: Vec<(PageId, PageId, u64)> = Vec::new();
        let mut total_entries = 0u64;

        self.check_node(
            store,
            state.root,
            state.height,
            0,
            None,
            None,
            &mut visited,
            &mut leaves,
            &mut total_entries,
        )?;

        if total_entries != state.entry_count {
            return Err(Error::Corrupt(
                "ByteBTree entry count disagrees with leaves".into(),
            ));
        }
        for pair in leaves.windows(2) {
            if pair[0].1 != pair[1].0 {
                return Err(Error::Corrupt("ByteBTree leaf next chain mismatch".into()));
            }
        }
        if leaves.last().is_some_and(|l| l.1 != 0) {
            return Err(Error::Corrupt(
                "ByteBTree rightmost leaf has non-zero next".into(),
            ));
        }
        Ok(total_entries)
    }

    #[allow(clippy::too_many_arguments)]
    fn check_node(
        &self,
        store: &mut impl PageStore,
        id: PageId,
        height: u16,
        depth: usize,
        lower: Option<&ByteEntry>,
        upper: Option<&ByteEntry>,
        visited: &mut HashSet<PageId>,
        leaves: &mut Vec<(PageId, PageId, u64)>,
        total_entries: &mut u64,
    ) -> Result<()> {
        if depth >= usize::from(height) || !visited.insert(id) {
            return Err(Error::Corrupt("ByteBTree depth or cycle violation".into()));
        }
        match self.load_node(store, id)? {
            ByteNode::Leaf(leaf) => {
                if depth + 1 != usize::from(height) {
                    return Err(Error::Corrupt("ByteBTree leaf at invalid depth".into()));
                }
                if let (Some(lo), Some((fk, fr))) = (lower, leaf.entries.first())
                    && cmp_composite(fk, *fr, &lo.0, lo.1) == Ordering::Less
                {
                    return Err(Error::Corrupt(
                        "ByteBTree leaf below lower separator".into(),
                    ));
                }
                if let (Some(hi), Some((lk, lr))) = (upper, leaf.entries.last())
                    && cmp_composite(lk, *lr, &hi.0, hi.1) != Ordering::Less
                {
                    return Err(Error::Corrupt(
                        "ByteBTree leaf meets/exceeds upper separator".into(),
                    ));
                }
                let cnt = leaf.entries.len() as u64;
                *total_entries = total_entries
                    .checked_add(cnt)
                    .ok_or_else(|| Error::Corrupt("ByteBTree entry total overflow".into()))?;
                leaves.push((id, leaf.next, cnt));
                Ok(())
            }
            ByteNode::Internal(internal) => {
                if depth + 1 >= usize::from(height) || internal.keys.is_empty() {
                    return Err(Error::Corrupt(
                        "ByteBTree internal depth or empty violation".into(),
                    ));
                }
                if let Some(lo) = lower
                    && cmp_composite(&internal.keys[0].0, internal.keys[0].1, &lo.0, lo.1)
                        == Ordering::Less
                {
                    return Err(Error::Corrupt(
                        "ByteBTree separator below lower bound".into(),
                    ));
                }
                if let (Some(hi), Some((lk, lr))) = (upper, internal.keys.last())
                    && cmp_composite(lk, *lr, &hi.0, hi.1) != Ordering::Less
                {
                    return Err(Error::Corrupt(
                        "ByteBTree separator meets/exceeds upper bound".into(),
                    ));
                }
                for (i, &child) in internal.children.iter().enumerate() {
                    let c_lo = if i == 0 {
                        lower
                    } else {
                        Some(&internal.keys[i - 1])
                    };
                    let c_hi = if i == internal.keys.len() {
                        upper
                    } else {
                        Some(&internal.keys[i])
                    };
                    self.check_node(
                        store,
                        child,
                        height,
                        depth + 1,
                        c_lo,
                        c_hi,
                        visited,
                        leaves,
                        total_entries,
                    )?;
                }
                Ok(())
            }
        }
    }
}

pub struct ByteRangeCursor {
    tree: ByteBTree,
    lower: Bound<Vec<u8>>,
    upper: Bound<Vec<u8>>,
    started: bool,
    done: bool,
    failed: bool,
    id: PageId,
    next: PageId,
    loaded: bool,
    entries: Vec<ByteEntry>,
    position: usize,
    previous_last: Option<ByteEntry>,
    cycle_checkpoint: PageId,
    cycle_power: u64,
    cycle_distance: u64,
}

impl ByteRangeCursor {
    fn new(tree: ByteBTree, lower: Bound<Vec<u8>>, upper: Bound<Vec<u8>>) -> Self {
        let done = !bounds_satisfiable(&lower, &upper);
        Self {
            tree,
            lower,
            upper,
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

    pub fn next_batch(
        &mut self,
        store: &mut impl PageStore,
        limit: usize,
    ) -> Result<Vec<ByteEntry>> {
        if self.failed {
            return Err(Error::Invalid(
                "ByteBTree range cursor previously failed".into(),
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

    fn next_inner(&mut self, store: &mut impl PageStore, limit: usize) -> Result<Vec<ByteEntry>> {
        if self.done {
            return Ok(Vec::new());
        }
        if !self.started {
            self.id = match &self.lower {
                Bound::Included(k) => self.tree.leaf_for(store, Some((k.as_slice(), RID_MIN)))?,
                Bound::Excluded(k) => self.tree.leaf_for(store, Some((k.as_slice(), RID_MAX)))?,
                Bound::Unbounded => self.tree.leaf_for(store, None)?,
            };
            self.cycle_checkpoint = self.id;
            self.started = true;
        }
        let mut output = Vec::new();
        while output.len() < limit && !self.done {
            if !self.loaded {
                let leaf = self.tree.load_leaf(store, self.id)?;
                if let (Some(prev), Some((fk, fr))) = (&self.previous_last, leaf.entries.first())
                    && cmp_composite(&prev.0, prev.1, fk, *fr) != Ordering::Less
                {
                    return Err(Error::Corrupt("unordered ByteBTree leaf chain".into()));
                }
                if let Some(last) = leaf.entries.last() {
                    self.previous_last = Some(last.clone());
                }
                self.position = match &self.lower {
                    Bound::Included(k) => leaf
                        .entries
                        .partition_point(|(ek, _)| ek.as_slice() < k.as_slice()),
                    Bound::Excluded(k) => leaf
                        .entries
                        .partition_point(|(ek, _)| ek.as_slice() <= k.as_slice()),
                    Bound::Unbounded => 0,
                };
                self.entries = leaf.entries;
                self.next = leaf.next;
                self.loaded = true;
            }
            while self.position < self.entries.len() && output.len() < limit {
                let exceeds = match &self.upper {
                    Bound::Included(u) => self.entries[self.position].0.as_slice() > u.as_slice(),
                    Bound::Excluded(u) => self.entries[self.position].0.as_slice() >= u.as_slice(),
                    Bound::Unbounded => false,
                };
                if exceeds {
                    self.done = true;
                    break;
                }
                let k = std::mem::take(&mut self.entries[self.position].0);
                let r = self.entries[self.position].1;
                self.position += 1;
                output.push((k, r));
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
                self.cycle_distance = self
                    .cycle_distance
                    .checked_add(1)
                    .ok_or_else(|| Error::Corrupt("ByteBTree traversal overflow".into()))?;
                if self.next == self.cycle_checkpoint {
                    return Err(Error::Corrupt("ByteBTree leaf chain cycle".into()));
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

#[cfg(test)]
mod tests {
    use super::*;
    use opendb_storage::Storage;
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_store() -> (std::path::PathBuf, Storage) {
        let p = std::env::temp_dir().join(format!(
            "opendb-byte-btree-test-{}-{}.odb",
            std::process::id(),
            SEQ.fetch_add(1, AtomicOrdering::Relaxed)
        ));
        let _ = std::fs::remove_file(&p);
        let s = Storage::create(&p, 64).unwrap();
        (p, s)
    }

    fn rid(i: u64) -> RecordId {
        RecordId {
            page: 2 + (i / 100),
            slot: (i % 100) as u16,
            generation: 1 + ((i % 7) as u32),
        }
    }

    #[test]
    fn empty_singleton_and_duplicates_across_leaves() {
        let (path, mut store) = temp_store();
        let tree = ByteBTree::create(&mut store).unwrap();
        assert_eq!(tree.check(&mut store).unwrap(), 0);
        assert!(!tree.has_key(&mut store, b"a").unwrap());
        assert!(
            tree.range_cursor(Bound::Unbounded, Bound::Unbounded)
                .next_batch(&mut store, 64)
                .unwrap()
                .is_empty()
        );

        assert!(tree.insert(&mut store, b"a", rid(1)).unwrap());
        assert!(!tree.insert(&mut store, b"a", rid(1)).unwrap());
        assert!(tree.has_key(&mut store, b"a").unwrap());
        assert_eq!(tree.entry_count(&mut store).unwrap(), 1);

        // Insert 600 duplicate entries with identical key -> spans multiple leaves.
        for i in 2..=600 {
            assert!(tree.insert(&mut store, b"dup", rid(i)).unwrap());
        }
        assert_eq!(tree.check(&mut store).unwrap(), 600);

        let mut all_dup = Vec::new();
        let mut cur = tree.range_cursor(
            Bound::Included(b"dup".to_vec()),
            Bound::Included(b"dup".to_vec()),
        );
        loop {
            let b = cur.next_batch(&mut store, 37).unwrap();
            if b.is_empty() {
                break;
            }
            all_dup.extend(b);
        }
        assert_eq!(all_dup.len(), 599);

        // Delete every other duplicate and check empty-leaf traversal + has_key.
        for i in 2..=590 {
            assert!(tree.delete(&mut store, b"dup", rid(i)).unwrap());
        }
        assert!(!tree.delete(&mut store, b"dup", rid(2)).unwrap());
        assert!(tree.has_key(&mut store, b"dup").unwrap());
        assert_eq!(tree.check(&mut store).unwrap(), 11);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn append_density_and_random_insert_delete_oracle() {
        let (path, mut store) = temp_store();
        let tree = ByteBTree::create(&mut store).unwrap();

        for i in 0u64..10_000 {
            let mut k = b"site1:".to_vec();
            k.extend_from_slice(&(1_700_000_000u64 + i).to_be_bytes());
            assert!(tree.insert(&mut store, &k, rid(i)).unwrap());
        }
        assert_eq!(tree.check(&mut store).unwrap(), 10_000);
        let pages = tree.collect_pages(&mut store).unwrap();
        // ~10K monotonic composite entries should fit in well under 80 pages.
        assert!(pages.len() < 80, "too many pages: {}", pages.len());

        // Interleave pseudo-random inserts and deletes against BTreeSet oracle.
        let tree2 = ByteBTree::create(&mut store).unwrap();
        let mut oracle: BTreeSet<(Vec<u8>, u64)> = BTreeSet::new();
        let mut rng = 0x9e37_79b9_7f4a_7c15u64;
        for step in 0..4000u64 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let k = format!("vis:{:08x}", rng % 700).into_bytes();
            let id_idx = (rng >> 12) % 3000;
            let r = rid(id_idx);
            if step % 3 == 0 && !oracle.is_empty() {
                let first = oracle
                    .iter()
                    .nth((rng as usize) % oracle.len())
                    .unwrap()
                    .clone();
                assert!(tree2.delete(&mut store, &first.0, rid(first.1)).unwrap());
                oracle.remove(&first);
            } else {
                let want = oracle.insert((k.clone(), id_idx));
                assert_eq!(tree2.insert(&mut store, &k, r).unwrap(), want);
            }
        }
        assert_eq!(tree2.check(&mut store).unwrap(), oracle.len() as u64);

        let mut got = Vec::new();
        let mut cur = tree2.range_cursor(Bound::Unbounded, Bound::Unbounded);
        loop {
            let b = cur.next_batch(&mut store, 128).unwrap();
            if b.is_empty() {
                break;
            }
            got.extend(b);
        }
        let expected: Vec<_> = oracle.into_iter().map(|(k, i)| (k, rid(i))).collect();
        assert_eq!(got, expected);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn batch_bulk_load_incremental_merge_remove_and_reset() {
        let (path, mut store) = temp_store();
        let tree = ByteBTree::create(&mut store).unwrap();
        let initial_pages = tree.collect_pages(&mut store).unwrap().len();
        assert_eq!(initial_pages, 2);

        let mut batch1: Vec<ByteEntry> = (0..5000u64)
            .map(|i| {
                let mut k = format!("k:{:05}", i * 2).into_bytes();
                if i % 3 == 0 {
                    k.truncate(4); // duplicates too
                }
                (k, rid(i))
            })
            .collect();
        // Add an exact duplicate entry in batch input to test dedup.
        batch1.push(batch1[10].clone());
        let inserted = tree.insert_batch(&mut store, &mut batch1).unwrap();
        assert_eq!(inserted, 5000);
        assert_eq!(tree.check(&mut store).unwrap(), 5000);

        // Reuse of empty root leaf means collect_pages matches all allocated pages - 0 leaks.
        let after_bulk_pages = tree.collect_pages(&mut store).unwrap();
        assert_eq!(after_bulk_pages.len() as u64, store.info().page_count - 2);

        // Incremental batch insert merging odd keys + one duplicate.
        let mut batch2: Vec<ByteEntry> = (0..2500u64)
            .map(|i| (format!("k:{:05}", i * 2 + 1).into_bytes(), rid(6000 + i)))
            .collect();
        batch2.push((b"k:00001".to_vec(), rid(6000)));
        assert_eq!(tree.insert_batch(&mut store, &mut batch2).unwrap(), 2500);
        assert_eq!(tree.check(&mut store).unwrap(), 7500);

        // Bounds testing.
        assert!(
            tree.has_any_in_range(
                &mut store,
                &Bound::Excluded(b"k:00000".to_vec()),
                &Bound::Excluded(b"k:00003".to_vec())
            )
            .unwrap()
        );
        assert!(
            !tree
                .has_any_in_range(
                    &mut store,
                    &Bound::Excluded(b"k:00001".to_vec()),
                    &Bound::Excluded(b"k:00002".to_vec())
                )
                .unwrap()
        );

        // Batch removal.
        let mut to_remove: Vec<ByteEntry> = (0..2500u64)
            .map(|i| (format!("k:{:05}", i * 2 + 1).into_bytes(), rid(6000 + i)))
            .collect();
        to_remove.push((b"missing".to_vec(), rid(99999)));
        assert_eq!(tree.remove_batch(&mut store, &mut to_remove).unwrap(), 2500);
        assert_eq!(tree.check(&mut store).unwrap(), 5000);

        let freed = tree.reset(&mut store).unwrap();
        assert!(!freed.is_empty());
        assert_eq!(tree.check(&mut store).unwrap(), 0);
        assert_eq!(tree.collect_pages(&mut store).unwrap().len(), 2);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn cold_rids_and_max_key_bytes_work_and_corruption_is_rejected() {
        let (path, mut store) = temp_store();
        let tree = ByteBTree::create(&mut store).unwrap();

        let shared_prefix = vec![b'x'; 1200];
        for i in 0..40u64 {
            let mut k = shared_prefix.clone();
            k.extend_from_slice(&i.to_be_bytes());
            let cold = RecordId {
                page: (1u64 << 63) | (100 + i / 5),
                slot: (i % 5) as u16,
                generation: 1,
            };
            assert!(tree.insert(&mut store, &k, cold).unwrap());
        }
        let max_k = vec![b'z'; BYTE_MAX_KEY_BYTES];
        assert!(tree.insert(&mut store, &max_k, rid(1)).unwrap());
        assert!(
            tree.insert(&mut store, &[b'y'; BYTE_MAX_KEY_BYTES + 1], rid(2))
                .is_err()
        );
        assert_eq!(tree.check(&mut store).unwrap(), 41);

        // Corrupt anchor page and verify check catches it.
        let state = tree.anchor_state(&mut store).unwrap();
        let bad_anchor = Page::new(tree.anchor, BYTE_ANCHOR_KIND, vec![0; ANCHOR_SIZE]).unwrap();
        store.write_owned_page(bad_anchor).unwrap();
        assert!(tree.check(&mut store).is_err());
        store
            .write_owned_page(state.encode(tree.anchor).unwrap())
            .unwrap();
        assert_eq!(tree.check(&mut store).unwrap(), 41);
        assert!(tree.contains(&mut store, &max_k, rid(1)).unwrap());
        assert!(!tree.contains(&mut store, &max_k, rid(2)).unwrap());
        assert!(!tree.contains(&mut store, b"absent", rid(1)).unwrap());
        assert!(tree.delete(&mut store, &max_k, rid(1)).unwrap());
        assert!(!tree.contains(&mut store, &max_k, rid(1)).unwrap());

        let _ = std::fs::remove_file(path);
    }
}
