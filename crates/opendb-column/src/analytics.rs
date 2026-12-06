//! Analytics tier primitives: cold record IDs, deletion vectors, zone maps, and chunked manifests.
use crate::{ColumnBatch, ColumnSegment, MAX_ANALYTICS_SEGMENT_ROWS};
use opendb_common::{DataType, Decoder, Error, PageId, Result};
use opendb_storage::{MAX_PAYLOAD, Page, PageStore};
use std::collections::HashSet;

pub const COLD_RECORD_FLAG: u64 = 1u64 << 63;
pub const FREELIST_PAGE_KIND: u16 = 9;
pub const DELETION_VECTOR_KIND: u16 = 10;
pub const ANALYTICS_MANIFEST_KIND: u16 = 11;

const MAX_ZONE_MAPS: usize = 32;
const MAX_TEXT_ZONE_MAPS: usize = 16;
const TEXT_ZM_MAX_BYTES: usize = 24;
const DIR_HEADER: usize = 24;
const DIR_ENTRY_CAP: usize = (MAX_PAYLOAD - DIR_HEADER) / 8;
const LEAF_HEADER: usize = 16;
const LEAF_TARGET_BYTES: usize = MAX_PAYLOAD - 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IntZoneMap {
    pub column: u16,
    pub min: i64,
    pub max: i64,
    pub has_null: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextZoneMap {
    pub column: u16,
    pub has_null: bool,
    pub has_non_null: bool,
    pub min_truncated: bool,
    pub max_is_exclusive: bool,
    pub min: Vec<u8>,
    pub max: Vec<u8>,
}

fn next_byte_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    let pos = prefix.iter().rposition(|&b| b < u8::MAX)?;
    let mut out = prefix[..=pos].to_vec();
    out[pos] += 1;
    Some(out)
}

pub fn compute_text_zone_maps(batch: &ColumnBatch) -> Result<Vec<TextZoneMap>> {
    let mut maps = Vec::new();
    for (col_idx, vector) in batch.columns().iter().enumerate() {
        if vector.data_type() != DataType::Text {
            continue;
        }
        if maps.len() >= MAX_TEXT_ZONE_MAPS {
            break;
        }
        let has_null = vector.null_count() != 0;
        let Some((raw_min, raw_max)) = vector.text_bounds()? else {
            maps.push(TextZoneMap {
                column: col_idx as u16,
                has_null,
                has_non_null: false,
                min_truncated: false,
                max_is_exclusive: false,
                min: Vec::new(),
                max: Vec::new(),
            });
            continue;
        };
        let (min, min_truncated) = if raw_min.len() <= TEXT_ZM_MAX_BYTES {
            (raw_min, false)
        } else {
            (raw_min[..TEXT_ZM_MAX_BYTES].to_vec(), true)
        };
        let (max, max_is_exclusive) = if raw_max.len() <= TEXT_ZM_MAX_BYTES {
            (raw_max, false)
        } else {
            let Some(upper) = next_byte_prefix(&raw_max[..TEXT_ZM_MAX_BYTES]) else {
                continue;
            };
            (upper, true)
        };
        maps.push(TextZoneMap {
            column: col_idx as u16,
            has_null,
            has_non_null: true,
            min_truncated,
            max_is_exclusive,
            min,
            max,
        });
    }
    Ok(maps)
}

pub fn compute_zone_maps(batch: &ColumnBatch) -> Result<Vec<IntZoneMap>> {
    let mut maps = Vec::new();
    for (col_idx, vector) in batch.columns().iter().enumerate() {
        if vector.data_type() != DataType::Integer {
            continue;
        }
        if maps.len() >= MAX_ZONE_MAPS {
            break;
        }
        let has_null = vector.null_count() != 0;
        let bounds = vector.integer_bounds()?;
        let (min, max) = bounds.unwrap_or((i64::MAX, i64::MIN));
        maps.push(IntZoneMap {
            column: col_idx as u16,
            min,
            max,
            has_null,
        });
    }
    Ok(maps)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeletionBitmap {
    pub table_id: u64,
    pub segment_id: u64,
    pub rows: u32,
    pub deleted_count: u32,
    pub bits: Vec<u8>,
}

impl DeletionBitmap {
    pub fn new(table_id: u64, segment_id: u64, rows: u32) -> Result<Self> {
        if table_id == 0
            || segment_id == 0
            || rows == 0
            || rows as usize > MAX_ANALYTICS_SEGMENT_ROWS
        {
            return Err(Error::Invalid("invalid deletion bitmap dimensions".into()));
        }
        Ok(Self {
            table_id,
            segment_id,
            rows,
            deleted_count: 0,
            bits: vec![0; (rows as usize).div_ceil(8)],
        })
    }
    #[inline]
    pub fn is_deleted(&self, row: usize) -> bool {
        if row >= self.rows as usize {
            return true;
        }
        self.bits[row / 8] & (1 << (row % 8)) != 0
    }
    pub fn mark_deleted(&mut self, row: usize) -> Result<bool> {
        if row >= self.rows as usize {
            return Err(Error::Invalid("deletion bitmap row out of bounds".into()));
        }
        let mask = 1u8 << (row % 8);
        let byte = &mut self.bits[row / 8];
        if *byte & mask != 0 {
            return Ok(false);
        }
        *byte |= mask;
        self.deleted_count += 1;
        Ok(true)
    }
    pub fn live_count(&self) -> u32 {
        self.rows - self.deleted_count
    }
    pub fn encode(&self, page_id: PageId) -> Result<Page> {
        let mut payload = Vec::with_capacity(28 + self.bits.len());
        payload.extend_from_slice(b"DEL1");
        payload.extend_from_slice(&self.table_id.to_le_bytes());
        payload.extend_from_slice(&self.segment_id.to_le_bytes());
        payload.extend_from_slice(&self.rows.to_le_bytes());
        payload.extend_from_slice(&self.deleted_count.to_le_bytes());
        payload.extend_from_slice(&self.bits);
        Page::new(page_id, DELETION_VECTOR_KIND, payload)
    }
    pub fn decode(page: &Page, expected_table: u64, expected_segment: u64) -> Result<Self> {
        if page.kind != DELETION_VECTOR_KIND {
            return Err(Error::Corrupt("not a deletion vector page".into()));
        }
        let mut d = Decoder::new(&page.payload);
        if d.take(4)? != b"DEL1" {
            return Err(Error::Corrupt("deletion vector magic".into()));
        }
        let table_id = d.u64()?;
        let segment_id = d.u64()?;
        let rows = d.u32()?;
        let deleted_count = d.u32()?;
        if table_id != expected_table
            || segment_id != expected_segment
            || rows == 0
            || rows as usize > MAX_ANALYTICS_SEGMENT_ROWS
            || deleted_count > rows
        {
            return Err(Error::Corrupt("deletion vector metadata mismatch".into()));
        }
        let byte_len = (rows as usize).div_ceil(8);
        let bits = d.take(byte_len)?.to_vec();
        d.finish()?;
        if !rows.is_multiple_of(8) && bits.last().is_some_and(|b| *b >> (rows % 8) != 0) {
            return Err(Error::Corrupt("nonzero deletion vector padding".into()));
        }
        let ones: u32 = bits.iter().map(|b| b.count_ones()).sum();
        if ones != deleted_count {
            return Err(Error::Corrupt("deletion vector bit count mismatch".into()));
        }
        Ok(Self {
            table_id,
            segment_id,
            rows,
            deleted_count,
            bits,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnalyticsSegmentRef {
    pub segment_id: u64,
    pub segment: ColumnSegment,
    pub rows: u32,
    pub live_rows: u32,
    pub del_page: PageId,
    pub zone_maps: Vec<IntZoneMap>,
    pub text_zone_maps: Vec<TextZoneMap>,
    pub has_text_zone_maps: bool,
}

impl AnalyticsSegmentRef {
    fn encode(&self, out: &mut Vec<u8>, include_text: bool) -> Result<()> {
        if self.zone_maps.len() > MAX_ZONE_MAPS {
            return Err(Error::Invalid("too many zone maps".into()));
        }
        if include_text && self.text_zone_maps.len() > MAX_TEXT_ZONE_MAPS {
            return Err(Error::Invalid("too many text zone maps".into()));
        }
        out.extend_from_slice(&self.segment_id.to_le_bytes());
        out.extend_from_slice(&self.segment.anchor.to_le_bytes());
        out.extend_from_slice(&self.rows.to_le_bytes());
        out.extend_from_slice(&self.live_rows.to_le_bytes());
        out.extend_from_slice(&self.del_page.to_le_bytes());
        out.push(self.zone_maps.len() as u8);
        out.push(0);
        for zm in &self.zone_maps {
            out.extend_from_slice(&zm.column.to_le_bytes());
            out.push(u8::from(zm.has_null));
            out.push(0);
            out.extend_from_slice(&zm.min.to_le_bytes());
            out.extend_from_slice(&zm.max.to_le_bytes());
        }
        if include_text {
            out.push(self.text_zone_maps.len() as u8);
            out.push(0);
            for tzm in &self.text_zone_maps {
                if tzm.min.len() > TEXT_ZM_MAX_BYTES || tzm.max.len() > TEXT_ZM_MAX_BYTES {
                    return Err(Error::Invalid("text zone map bound too long".into()));
                }
                let flags = u8::from(tzm.has_null)
                    | (u8::from(tzm.has_non_null) << 1)
                    | (u8::from(tzm.min_truncated) << 2)
                    | (u8::from(tzm.max_is_exclusive) << 3);
                out.extend_from_slice(&tzm.column.to_le_bytes());
                out.push(flags);
                out.push(tzm.min.len() as u8);
                out.push(tzm.max.len() as u8);
                out.extend_from_slice(&tzm.min);
                out.extend_from_slice(&tzm.max);
            }
        }
        Ok(())
    }
    fn encoded_len(&self) -> usize {
        let base = 34 + self.zone_maps.len() * 20;
        if self.has_text_zone_maps {
            base + 2
                + self
                    .text_zone_maps
                    .iter()
                    .map(|tzm| 5 + tzm.min.len() + tzm.max.len())
                    .sum::<usize>()
        } else {
            base
        }
    }
    fn decode_header(d: &mut Decoder<'_>) -> Result<(u64, PageId, u32, u32, PageId, usize)> {
        let segment_id = d.u64()?;
        let anchor = d.u64()?;
        let rows = d.u32()?;
        let live_rows = d.u32()?;
        let del_page = d.u64()?;
        let zm_count = d.u8()? as usize;
        if d.u8()? != 0
            || segment_id == 0
            || anchor < 2
            || rows == 0
            || rows as usize > MAX_ANALYTICS_SEGMENT_ROWS
            || live_rows == 0
            || live_rows > rows
            || (live_rows == rows) != (del_page == 0)
            || del_page == 1
            || zm_count > MAX_ZONE_MAPS
        {
            return Err(Error::Corrupt("invalid analytics segment reference".into()));
        }
        Ok((segment_id, anchor, rows, live_rows, del_page, zm_count))
    }
    fn decode(d: &mut Decoder<'_>, table_id: u64, with_text: bool) -> Result<Self> {
        let (segment_id, anchor, rows, live_rows, del_page, zm_count) = Self::decode_header(d)?;
        let mut zone_maps = Vec::with_capacity(zm_count);
        for _ in 0..zm_count {
            let column = d.u16()?;
            let has_null = match d.u8()? {
                0 => false,
                1 => true,
                _ => return Err(Error::Corrupt("invalid zone map null flag".into())),
            };
            if d.u8()? != 0 {
                return Err(Error::Corrupt("invalid zone map padding".into()));
            }
            let min = d.u64()? as i64;
            let max = d.u64()? as i64;
            zone_maps.push(IntZoneMap {
                column,
                min,
                max,
                has_null,
            });
        }
        let text_zone_maps = if with_text {
            let tzm_count = d.u8()? as usize;
            if d.u8()? != 0 || tzm_count > MAX_TEXT_ZONE_MAPS {
                return Err(Error::Corrupt("invalid text zone map count".into()));
            }
            let mut out = Vec::with_capacity(tzm_count);
            for _ in 0..tzm_count {
                let column = d.u16()?;
                let flags = d.u8()?;
                let min_len = d.u8()? as usize;
                let max_len = d.u8()? as usize;
                if flags & !0x0F != 0 || min_len > TEXT_ZM_MAX_BYTES || max_len > TEXT_ZM_MAX_BYTES
                {
                    return Err(Error::Corrupt("invalid text zone map metadata".into()));
                }
                let has_null = flags & 1 != 0;
                let has_non_null = flags & 2 != 0;
                let min_truncated = flags & 4 != 0;
                let max_is_exclusive = flags & 8 != 0;
                if !has_non_null
                    && (min_len != 0 || max_len != 0 || min_truncated || max_is_exclusive)
                {
                    return Err(Error::Corrupt("empty text zone map has bounds".into()));
                }
                let min = d.take(min_len)?.to_vec();
                let max = d.take(max_len)?.to_vec();
                out.push(TextZoneMap {
                    column,
                    has_null,
                    has_non_null,
                    min_truncated,
                    max_is_exclusive,
                    min,
                    max,
                });
            }
            out
        } else {
            Vec::new()
        };
        Ok(Self {
            segment_id,
            segment: ColumnSegment { anchor, table_id },
            rows,
            live_rows,
            del_page,
            zone_maps,
            text_zone_maps,
            has_text_zone_maps: with_text,
        })
    }
}

#[derive(Clone, Debug)]
pub struct AnalyticsLeaf {
    pub page_id: PageId,
    pub segments: Vec<AnalyticsSegmentRef>,
    pub dirty: bool,
}

#[derive(Clone, Debug)]
pub struct AnalyticsManifest {
    pub table_id: u64,
    pub root: PageId,
    pub dir_pages: Vec<PageId>,
    pub leaves: Vec<AnalyticsLeaf>,
}

fn decode_dir_page(
    table_id: u64,
    page: &Page,
    seen_leaves: &mut HashSet<PageId>,
) -> Result<(PageId, Vec<PageId>)> {
    if page.kind != ANALYTICS_MANIFEST_KIND {
        return Err(Error::Corrupt("not an analytics manifest directory".into()));
    }
    let mut d = Decoder::new(&page.payload);
    if d.take(4)? != b"ANM1" || d.u64()? != table_id {
        return Err(Error::Corrupt("analytics directory header".into()));
    }
    let next_dir = d.u64()?;
    let count = d.u16()? as usize;
    if d.u16()? != 0 || count > DIR_ENTRY_CAP {
        return Err(Error::Corrupt("analytics directory count".into()));
    }
    let mut leaves = Vec::with_capacity(count);
    for _ in 0..count {
        let leaf_id = d.u64()?;
        if leaf_id < 2 || !seen_leaves.insert(leaf_id) {
            return Err(Error::Corrupt("duplicate or invalid analytics leaf".into()));
        }
        leaves.push(leaf_id);
    }
    d.finish()?;
    Ok((next_dir, leaves))
}

fn decode_leaf_page(
    leaf_id: PageId,
    table_id: u64,
    page: &Page,
    seen_segments: &mut HashSet<u64>,
) -> Result<AnalyticsLeaf> {
    if page.kind != ANALYTICS_MANIFEST_KIND {
        return Err(Error::Corrupt("not an analytics manifest leaf".into()));
    }
    let mut d = Decoder::new(&page.payload);
    let with_text = match d.take(4)? {
        b"ANM2" => false,
        b"ANM3" => true,
        _ => return Err(Error::Corrupt("analytics leaf header".into())),
    };
    if d.u64()? != table_id {
        return Err(Error::Corrupt("analytics leaf header".into()));
    }
    let count = d.u16()? as usize;
    if d.u16()? != 0 {
        return Err(Error::Corrupt("analytics leaf reserved bits".into()));
    }
    let mut segments = Vec::with_capacity(count);
    for _ in 0..count {
        let seg = AnalyticsSegmentRef::decode(&mut d, table_id, with_text)?;
        if !seen_segments.insert(seg.segment_id) {
            return Err(Error::Corrupt("duplicate analytics segment ID".into()));
        }
        segments.push(seg);
    }
    d.finish()?;
    Ok(AnalyticsLeaf {
        page_id: leaf_id,
        segments,
        dirty: false,
    })
}

fn append_segments_to_leaves(
    leaves: &mut Vec<AnalyticsLeaf>,
    new_segments: Vec<AnalyticsSegmentRef>,
) {
    for seg in new_segments {
        let need = seg.encoded_len();
        let fits_last = leaves.last().is_some_and(|leaf| {
            let compatible = leaf
                .segments
                .iter()
                .all(|s| s.has_text_zone_maps == seg.has_text_zone_maps);
            let used: usize = leaf.segments.iter().map(|s| s.encoded_len()).sum();
            compatible && LEAF_HEADER + used + need <= LEAF_TARGET_BYTES
        });
        if fits_last {
            let leaf = leaves.last_mut().expect("checked last");
            leaf.segments.push(seg);
            leaf.dirty = true;
        } else {
            leaves.push(AnalyticsLeaf {
                page_id: 0,
                segments: vec![seg],
                dirty: true,
            });
        }
    }
}

fn encode_leaf_page(table_id: u64, leaf: &AnalyticsLeaf) -> Result<Page> {
    let include_text = leaf.segments.iter().all(|s| s.has_text_zone_maps);
    let body_len: usize = leaf.segments.iter().map(|s| s.encoded_len()).sum();
    let mut payload = Vec::with_capacity(LEAF_HEADER + body_len);
    payload.extend_from_slice(if include_text { b"ANM3" } else { b"ANM2" });
    payload.extend_from_slice(&table_id.to_le_bytes());
    payload.extend_from_slice(&(leaf.segments.len() as u16).to_le_bytes());
    payload.extend_from_slice(&0u16.to_le_bytes());
    for seg in &leaf.segments {
        seg.encode(&mut payload, include_text)?;
    }
    Page::new(leaf.page_id, ANALYTICS_MANIFEST_KIND, payload)
}

fn encode_dir_page(
    table_id: u64,
    dir_id: PageId,
    next_dir: PageId,
    leaf_ids: &[PageId],
) -> Result<Page> {
    let mut payload = Vec::with_capacity(DIR_HEADER + leaf_ids.len() * 8);
    payload.extend_from_slice(b"ANM1");
    payload.extend_from_slice(&table_id.to_le_bytes());
    payload.extend_from_slice(&next_dir.to_le_bytes());
    payload.extend_from_slice(&(leaf_ids.len() as u16).to_le_bytes());
    payload.extend_from_slice(&0u16.to_le_bytes());
    for &leaf_id in leaf_ids {
        payload.extend_from_slice(&leaf_id.to_le_bytes());
    }
    Page::new(dir_id, ANALYTICS_MANIFEST_KIND, payload)
}

impl AnalyticsManifest {
    pub fn empty(table_id: u64) -> Self {
        Self {
            table_id,
            root: 0,
            dir_pages: Vec::new(),
            leaves: Vec::new(),
        }
    }
    pub fn load(store: &mut impl PageStore, root: PageId, table_id: u64) -> Result<Self> {
        if root == 0 {
            return Ok(Self::empty(table_id));
        }
        let mut dir_pages = Vec::new();
        let mut leaf_ids = Vec::new();
        let mut seen_dirs = HashSet::new();
        let mut seen_leaves = HashSet::new();
        let mut seen_segments = HashSet::new();
        let mut cur = root;
        while cur != 0 {
            if !seen_dirs.insert(cur) {
                return Err(Error::Corrupt("analytics directory cycle".into()));
            }
            dir_pages.push(cur);
            let page = store.read_page(cur)?;
            let (next_dir, dir_leaves) = decode_dir_page(table_id, &page, &mut seen_leaves)?;
            leaf_ids.extend(dir_leaves);
            cur = next_dir;
        }
        let mut leaves = Vec::with_capacity(leaf_ids.len());
        for leaf_id in leaf_ids {
            let page = store.read_page(leaf_id)?;
            leaves.push(decode_leaf_page(
                leaf_id,
                table_id,
                &page,
                &mut seen_segments,
            )?);
        }
        Ok(Self {
            table_id,
            root,
            dir_pages,
            leaves,
        })
    }

    pub fn append_segments(&mut self, new_segments: Vec<AnalyticsSegmentRef>) {
        append_segments_to_leaves(&mut self.leaves, new_segments);
    }

    /// Append segments directly to the tail leaf/directory without reloading or
    /// rewriting preceding manifest leaves.
    pub fn append_segments_tail(
        store: &mut impl PageStore,
        root: PageId,
        table_id: u64,
        new_segments: Vec<AnalyticsSegmentRef>,
    ) -> Result<PageId> {
        if new_segments.is_empty() {
            return Ok(root);
        }
        if root == 0 {
            let mut manifest = Self::empty(table_id);
            manifest.append_segments(new_segments);
            let (new_root, _) = manifest.save(store)?;
            return Ok(new_root);
        }
        let mut seen_dirs = HashSet::new();
        let mut seen_leaves = HashSet::new();
        let mut last_dir: Option<(PageId, Vec<PageId>)> = None;
        let mut cur = root;
        while cur != 0 {
            if !seen_dirs.insert(cur) {
                return Err(Error::Corrupt("analytics directory cycle".into()));
            }
            let page = store.read_page(cur)?;
            let (next_dir, dir_leaves) = decode_dir_page(table_id, &page, &mut seen_leaves)?;
            if next_dir == 0 {
                last_dir = Some((cur, dir_leaves));
            }
            cur = next_dir;
        }
        let (last_dir_id, mut last_dir_leaves) =
            last_dir.ok_or_else(|| Error::Corrupt("missing analytics directory tail".into()))?;
        let Some(&tail_leaf_id) = last_dir_leaves.last() else {
            return Err(Error::Corrupt("empty analytics directory".into()));
        };
        let mut seen_segments = HashSet::new();
        let tail_page = store.read_page(tail_leaf_id)?;
        let tail_leaf = decode_leaf_page(tail_leaf_id, table_id, &tail_page, &mut seen_segments)?;
        for seg in &new_segments {
            if !seen_segments.insert(seg.segment_id) {
                return Err(Error::Corrupt("duplicate analytics segment ID".into()));
            }
        }
        let mut tail_leaves = vec![tail_leaf];
        append_segments_to_leaves(&mut tail_leaves, new_segments);

        let mut added_leaf_ids = Vec::new();
        for mut leaf in tail_leaves {
            if leaf.page_id == 0 {
                leaf.page_id = store.allocate_page()?;
                added_leaf_ids.push(leaf.page_id);
            }
            if leaf.dirty {
                store.write_owned_page(encode_leaf_page(table_id, &leaf)?)?;
            }
        }
        if !added_leaf_ids.is_empty() {
            last_dir_leaves.extend(added_leaf_ids);
            let chunk_count = last_dir_leaves.len().div_ceil(DIR_ENTRY_CAP);
            let mut new_dir_ids = Vec::with_capacity(chunk_count.saturating_sub(1));
            for _ in 1..chunk_count {
                new_dir_ids.push(store.allocate_page()?);
            }
            for (i, chunk) in last_dir_leaves.chunks(DIR_ENTRY_CAP).enumerate() {
                let dir_id = if i == 0 {
                    last_dir_id
                } else {
                    new_dir_ids[i - 1]
                };
                let next_dir = new_dir_ids.get(i).copied().unwrap_or(0);
                store.write_owned_page(encode_dir_page(table_id, dir_id, next_dir, chunk)?)?;
            }
        }
        Ok(root)
    }

    /// Save dirty leaf pages and rewrite directory pages if leaf list changed.
    /// Returns `(new_root, obsolete_pages)` so caller can reclaim obsolete pages.
    pub fn save(&mut self, store: &mut impl PageStore) -> Result<(PageId, Vec<PageId>)> {
        let mut obsolete = Vec::new();
        let mut dir_dirty = self.root == 0;
        let mut kept_leaves = Vec::with_capacity(self.leaves.len());
        for mut leaf in std::mem::take(&mut self.leaves) {
            if leaf.segments.is_empty() {
                if leaf.page_id != 0 {
                    obsolete.push(leaf.page_id);
                    dir_dirty = true;
                }
                continue;
            }
            if leaf.dirty || leaf.page_id == 0 {
                if leaf.page_id == 0 {
                    leaf.page_id = store.allocate_page()?;
                    dir_dirty = true;
                }
                store.write_owned_page(encode_leaf_page(self.table_id, &leaf)?)?;
                leaf.dirty = false;
            }
            kept_leaves.push(leaf);
        }
        self.leaves = kept_leaves;
        if self.leaves.is_empty() {
            obsolete.append(&mut self.dir_pages);
            self.root = 0;
            return Ok((0, obsolete));
        }
        if dir_dirty {
            let leaf_ids: Vec<PageId> = self.leaves.iter().map(|l| l.page_id).collect();
            let num_dirs = leaf_ids.len().div_ceil(DIR_ENTRY_CAP);
            let mut new_dirs = Vec::with_capacity(num_dirs);
            for i in 0..num_dirs {
                if let Some(&existing) = self.dir_pages.get(i) {
                    new_dirs.push(existing);
                } else {
                    new_dirs.push(store.allocate_page()?);
                }
            }
            if self.dir_pages.len() > num_dirs {
                obsolete.extend(self.dir_pages.drain(num_dirs..));
            }
            for (i, &dir_id) in new_dirs.iter().enumerate() {
                let start = i * DIR_ENTRY_CAP;
                let end = (start + DIR_ENTRY_CAP).min(leaf_ids.len());
                let next_dir = new_dirs.get(i + 1).copied().unwrap_or(0);
                store.write_owned_page(encode_dir_page(
                    self.table_id,
                    dir_id,
                    next_dir,
                    &leaf_ids[start..end],
                )?)?;
            }
            self.dir_pages = new_dirs;
            self.root = self.dir_pages[0];
        }
        Ok((self.root, obsolete))
    }

    pub fn collect_owned_pages(&self) -> Vec<PageId> {
        let mut out = Vec::with_capacity(self.dir_pages.len() + self.leaves.len());
        out.extend_from_slice(&self.dir_pages);
        for leaf in &self.leaves {
            if leaf.page_id != 0 {
                out.push(leaf.page_id);
            }
        }
        out
    }

    fn locate_segment(&self, segment_id: u64) -> Option<(usize, usize)> {
        let leaf_idx = self.leaves.partition_point(|leaf| {
            leaf.segments
                .last()
                .is_some_and(|seg| seg.segment_id < segment_id)
        });
        if let Some(leaf) = self.leaves.get(leaf_idx)
            && let Ok(seg_idx) = leaf
                .segments
                .binary_search_by_key(&segment_id, |seg| seg.segment_id)
        {
            return Some((leaf_idx, seg_idx));
        }
        for (li, leaf) in self.leaves.iter().enumerate() {
            for (si, seg) in leaf.segments.iter().enumerate() {
                if seg.segment_id == segment_id {
                    return Some((li, si));
                }
            }
        }
        None
    }

    pub fn find_segment_mut(
        &mut self,
        segment_id: u64,
    ) -> Option<(&mut AnalyticsSegmentRef, &mut bool)> {
        let (li, si) = self.locate_segment(segment_id)?;
        let leaf = &mut self.leaves[li];
        Some((&mut leaf.segments[si], &mut leaf.dirty))
    }

    pub fn find_segment(&self, segment_id: u64) -> Option<&AnalyticsSegmentRef> {
        let (li, si) = self.locate_segment(segment_id)?;
        Some(&self.leaves[li].segments[si])
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PointSegmentEntry {
    pub segment_id: u64,
    pub segment: ColumnSegment,
    pub rows: u32,
    pub del_page: PageId,
}

impl PointSegmentEntry {
    fn decode_skipping_maps(d: &mut Decoder<'_>, table_id: u64, with_text: bool) -> Result<Self> {
        let (segment_id, anchor, rows, _live_rows, del_page, zm_count) =
            AnalyticsSegmentRef::decode_header(d)?;
        for _ in 0..zm_count {
            let _column = d.u16()?;
            let has_null = d.u8()?;
            if has_null > 1 {
                return Err(Error::Corrupt("invalid zone map null flag".into()));
            }
            if d.u8()? != 0 {
                return Err(Error::Corrupt("invalid zone map padding".into()));
            }
            let _min = d.u64()?;
            let _max = d.u64()?;
        }
        if with_text {
            let tzm_count = d.u8()? as usize;
            if d.u8()? != 0 || tzm_count > MAX_TEXT_ZONE_MAPS {
                return Err(Error::Corrupt("invalid text zone map count".into()));
            }
            for _ in 0..tzm_count {
                let _column = d.u16()?;
                let flags = d.u8()?;
                let min_len = d.u8()? as usize;
                let max_len = d.u8()? as usize;
                if flags & !0x0F != 0 || min_len > TEXT_ZM_MAX_BYTES || max_len > TEXT_ZM_MAX_BYTES
                {
                    return Err(Error::Corrupt("invalid text zone map metadata".into()));
                }
                let has_non_null = flags & 2 != 0;
                let min_truncated = flags & 4 != 0;
                let max_is_exclusive = flags & 8 != 0;
                if !has_non_null
                    && (min_len != 0 || max_len != 0 || min_truncated || max_is_exclusive)
                {
                    return Err(Error::Corrupt("empty text zone map has bounds".into()));
                }
                let _ = d.take(min_len)?;
                let _ = d.take(max_len)?;
            }
        }
        Ok(Self {
            segment_id,
            segment: ColumnSegment { anchor, table_id },
            rows,
            del_page,
        })
    }
}

#[derive(Clone, Debug)]
pub struct PointSegmentIndex {
    pub table_id: u64,
    pub root: PageId,
    entries: Vec<PointSegmentEntry>,
    sorted_by_id: bool,
}

impl PointSegmentIndex {
    pub fn empty(table_id: u64) -> Self {
        Self {
            table_id,
            root: 0,
            entries: Vec::new(),
            sorted_by_id: true,
        }
    }

    pub fn load(store: &mut impl PageStore, root: PageId, table_id: u64) -> Result<Self> {
        if root == 0 {
            return Ok(Self::empty(table_id));
        }
        let mut leaf_ids = Vec::new();
        let mut seen_dirs = HashSet::new();
        let mut seen_leaves = HashSet::new();
        let mut cur = root;
        while cur != 0 {
            if !seen_dirs.insert(cur) {
                return Err(Error::Corrupt("analytics directory cycle".into()));
            }
            cur = store.with_point_page(cur, |kind, payload| {
                if kind != ANALYTICS_MANIFEST_KIND {
                    return Err(Error::Corrupt("not an analytics manifest directory".into()));
                }
                let mut d = Decoder::new(payload);
                if d.take(4)? != b"ANM1" || d.u64()? != table_id {
                    return Err(Error::Corrupt("analytics directory header".into()));
                }
                let next_dir = d.u64()?;
                let count = d.u16()? as usize;
                if d.u16()? != 0 || count > DIR_ENTRY_CAP {
                    return Err(Error::Corrupt("analytics directory count".into()));
                }
                for _ in 0..count {
                    let leaf_id = d.u64()?;
                    if leaf_id < 2 || !seen_leaves.insert(leaf_id) {
                        return Err(Error::Corrupt("duplicate or invalid analytics leaf".into()));
                    }
                    leaf_ids.push(leaf_id);
                }
                d.finish()?;
                Ok(next_dir)
            })?;
        }
        let mut entries: Vec<PointSegmentEntry> = Vec::new();
        let mut seen_segments = HashSet::new();
        let mut sorted_by_id = true;
        for leaf_id in leaf_ids {
            store.with_point_page(leaf_id, |kind, payload| {
                if kind != ANALYTICS_MANIFEST_KIND {
                    return Err(Error::Corrupt("not an analytics manifest leaf".into()));
                }
                let mut d = Decoder::new(payload);
                let with_text = match d.take(4)? {
                    b"ANM2" => false,
                    b"ANM3" => true,
                    _ => return Err(Error::Corrupt("analytics leaf header".into())),
                };
                if d.u64()? != table_id {
                    return Err(Error::Corrupt("analytics leaf header".into()));
                }
                let count = d.u16()? as usize;
                if d.u16()? != 0 {
                    return Err(Error::Corrupt("analytics leaf reserved bits".into()));
                }
                entries.reserve(count);
                for _ in 0..count {
                    let entry =
                        PointSegmentEntry::decode_skipping_maps(&mut d, table_id, with_text)?;
                    if !seen_segments.insert(entry.segment_id) {
                        return Err(Error::Corrupt("duplicate analytics segment ID".into()));
                    }
                    if sorted_by_id
                        && let Some(prev) = entries.last()
                        && prev.segment_id >= entry.segment_id
                    {
                        sorted_by_id = false;
                    }
                    entries.push(entry);
                }
                d.finish()?;
                Ok(())
            })?;
        }
        Ok(Self {
            table_id,
            root,
            entries,
            sorted_by_id,
        })
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn find_segment(&self, segment_id: u64) -> Option<&PointSegmentEntry> {
        if self.sorted_by_id {
            self.entries
                .binary_search_by_key(&segment_id, |entry| entry.segment_id)
                .ok()
                .map(|idx| &self.entries[idx])
        } else {
            self.entries
                .iter()
                .find(|entry| entry.segment_id == segment_id)
        }
    }
}
