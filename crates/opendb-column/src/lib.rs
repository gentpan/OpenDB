//! Immutable, bounded column segments and analytics manifest/deletion primitives.
pub mod analytics;
mod codec;
mod snapshot;
#[cfg(test)]
mod tests;
pub use analytics::{
    ANALYTICS_MANIFEST_KIND, AnalyticsLeaf, AnalyticsManifest, AnalyticsSegmentRef,
    COLD_RECORD_FLAG, DELETION_VECTOR_KIND, DeletionBitmap, FREELIST_PAGE_KIND, IntZoneMap,
    PointSegmentEntry, PointSegmentIndex, TextZoneMap, compute_text_zone_maps, compute_zone_maps,
};
use codec::RawColumnReader;
pub use codec::{
    AnalyticsColumnStager, ColumnBatch, ColumnVector, IntegerSlice, MAX_ANALYTICS_SEGMENT_ROWS,
    MAX_BATCH_ROWS, MAX_SEGMENT_BYTES, PlainTextView, RowBatchBuilder, TextDictionaryView,
};
use opendb_common::{DataType, Decoder, Error, PageId, Result, Value, crc32c};
use opendb_storage::{MAX_PAYLOAD, Page, PageStore};
pub use snapshot::{ColumnSnapshot, SNAPSHOT_MANIFEST_KIND, SegmentRef, SnapshotCursor};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, TryLockError};

pub const COLUMN_DATA_KIND: u16 = 6;
pub const COLUMN_MANIFEST_KIND: u16 = 7;
const CHUNK_HEADER: usize = 28;
const CHUNK_BYTES: usize = MAX_PAYLOAD - CHUNK_HEADER;
const COMPRESSION_HEADER_BYTES: usize = 16;
const COMPRESSION_VERSION: u16 = 1;
const LZ4_BLOCK_CODEC: u8 = 1;
const CMD3_HEADER_BYTES: usize = 24;
const CMD3_COL_ENTRY_BYTES: usize = 20;
const CMD3_COL_FLAG_RAW: u8 = 0;
const CMD3_COL_FLAG_LZ4: u8 = 1;
const CMD3_COL_FLAG_LZ4_BLOCKS: u8 = 2;
const CMD3_SUBBLOCK_BYTES: usize = 8192;
const CMD3_SUBBLOCK_4K: usize = 4096;
const CMD3_SUBBLOCK_2K: usize = 2048;
const CMD3_SUBBLOCK_1K: usize = 1024;

#[derive(Clone, Copy, Debug)]
struct Cmd3ColumnMeta {
    data_type: DataType,
    flags: u8,
    codec_hint: Option<u8>,
    raw_len: usize,
    stored_len: usize,
    stored_offset: usize,
    crc32c: u32,
}

impl Default for Cmd3ColumnMeta {
    fn default() -> Self {
        Self {
            data_type: DataType::Integer,
            flags: CMD3_COL_FLAG_RAW,
            codec_hint: None,
            raw_len: 0,
            stored_len: 0,
            stored_offset: 0,
            crc32c: 0,
        }
    }
}

/// Reusable scratch workspace for zero-allocation single-row point lookups.
#[derive(Default)]
pub struct PointReadScratch {
    buf0: Vec<u8>,
    active_buf: Vec<u8>,
    cross_buf: Vec<u8>,
    compressed_scratch: Vec<u8>,
    raw_buf: Vec<u8>,
    codec_scratch: Vec<u8>,
    chunk_cache_ids: [usize; 4],
    chunk_cache_lens: [usize; 4],
    chunk_cache_data: [Vec<u8>; 4],
}

impl PointReadScratch {
    fn ensure_ready(&mut self) {
        if self.buf0.len() != CMD3_SUBBLOCK_BYTES {
            self.buf0.resize(CMD3_SUBBLOCK_BYTES, 0);
        }
        if self.active_buf.len() != CMD3_SUBBLOCK_BYTES {
            self.active_buf.resize(CMD3_SUBBLOCK_BYTES, 0);
        }
        if self.cross_buf.len() != MAX_PAYLOAD {
            self.cross_buf.resize(MAX_PAYLOAD, 0);
        }
        self.chunk_cache_ids = [usize::MAX; 4];
    }

    pub fn shrink_if_oversized(&mut self) {
        if self.compressed_scratch.capacity() > 64 * 1024 {
            self.compressed_scratch = Vec::new();
        }
        if self.raw_buf.capacity() > 64 * 1024 {
            self.raw_buf = Vec::new();
        }
        if self.codec_scratch.capacity() > 64 * 1024 {
            self.codec_scratch = Vec::new();
        }
    }
}

#[derive(Clone, Debug)]
pub struct Cmd3Manifest {
    rows: usize,
    total_stored_len: usize,
    columns: Vec<Cmd3ColumnMeta>,
    chunk_pages: Vec<PageId>,
    inline_data: Vec<u8>,
}
impl Cmd3Manifest {
    pub fn chunk_count(&self) -> usize {
        self.chunk_pages.len()
    }
}

struct PreparedCmd3 {
    rows: usize,
    col_metas: Vec<Cmd3ColumnMeta>,
    packed: Vec<u8>,
    chunk_count: usize,
    inline_len: usize,
}

const CMD3_ADAPTIVE_WHOLE_LZ4_MAX_RAW: usize = 32 * 1024;

type Cmd3CompressedPart = (DataType, u8, Option<u8>, usize, Vec<u8>, u32);
type Cmd3Slot = Mutex<Option<Result<(usize, Cmd3CompressedPart)>>>;

struct Cmd3Job {
    batch: Arc<ColumnBatch>,
    next_idx: AtomicUsize,
    aborted: AtomicBool,
    slots: Vec<Cmd3Slot>,
}

struct Cmd3PoolShared {
    job: Option<Arc<Cmd3Job>>,
    generation: u64,
    pending: usize,
}

struct Cmd3PoolInner {
    state: Mutex<Cmd3PoolShared>,
    cvar: Condvar,
}

struct Cmd3WorkerGuard<'a> {
    inner: &'a Cmd3PoolInner,
}

impl Drop for Cmd3WorkerGuard<'_> {
    fn drop(&mut self) {
        let mut shared = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if shared.pending > 0 {
            shared.pending -= 1;
        }
        if std::thread::panicking()
            && let Some(job) = &shared.job
        {
            job.aborted.store(true, Ordering::Relaxed);
        }
        if shared.pending == 0 {
            self.inner.cvar.notify_all();
        }
    }
}

struct Cmd3Pool {
    dispatch_lock: Mutex<()>,
    inner: Arc<Cmd3PoolInner>,
    extra_workers: usize,
}

fn execute_cmd3_job(
    job: &Cmd3Job,
    lz4_table: &mut lz4_flex::block::CompressTable,
    lz4_scratch: &mut [u8],
) {
    let cols = job.batch.columns();
    loop {
        if job.aborted.load(Ordering::Relaxed) {
            break;
        }
        let idx = job.next_idx.fetch_add(1, Ordering::Relaxed);
        let Some(col) = cols.get(idx) else {
            break;
        };
        let res = compress_one_cmd3_col(col, lz4_table, lz4_scratch);
        if res.is_err() {
            job.aborted.store(true, Ordering::Relaxed);
        }
        *job.slots[idx].lock().expect("cmd3 col mutex") = Some(res);
    }
}

impl Cmd3Pool {
    fn new(total_workers: usize) -> Self {
        let workers = total_workers.clamp(2, 8);
        let extra_workers = workers - 1;
        let inner = Arc::new(Cmd3PoolInner {
            state: Mutex::new(Cmd3PoolShared {
                job: None,
                generation: 0,
                pending: 0,
            }),
            cvar: Condvar::new(),
        });
        let max_scratch = lz4_flex::block::get_maximum_output_size(CMD3_ADAPTIVE_WHOLE_LZ4_MAX_RAW);
        let mut spawned = 0usize;
        for worker_idx in 0..extra_workers {
            let worker_inner = inner.clone();
            let spawn_res = std::thread::Builder::new()
                .name(format!("opendb-cmd3-{worker_idx}"))
                .spawn(move || {
                    let mut seen_gen = 0u64;
                    let mut lz4_table = lz4_flex::block::CompressTable::small();
                    let mut lz4_scratch = vec![0u8; max_scratch];
                    loop {
                        let job = {
                            let mut shared =
                                worker_inner.state.lock().unwrap_or_else(|e| e.into_inner());
                            while shared.generation == seen_gen {
                                shared = worker_inner
                                    .cvar
                                    .wait(shared)
                                    .unwrap_or_else(|e| e.into_inner());
                            }
                            seen_gen = shared.generation;
                            shared.job.clone()
                        };
                        let _guard = Cmd3WorkerGuard {
                            inner: &worker_inner,
                        };
                        if let Some(job) = job {
                            execute_cmd3_job(&job, &mut lz4_table, &mut lz4_scratch);
                        }
                    }
                });
            if spawn_res.is_ok() {
                spawned += 1;
            } else {
                break;
            }
        }
        Self {
            dispatch_lock: Mutex::new(()),
            inner,
            extra_workers: spawned,
        }
    }

    fn run(&self, batch: Arc<ColumnBatch>) -> Result<Vec<(usize, Cmd3CompressedPart)>> {
        let col_count = batch.columns().len();
        let job = Arc::new(Cmd3Job {
            batch,
            next_idx: AtomicUsize::new(0),
            aborted: AtomicBool::new(false),
            slots: (0..col_count).map(|_| Mutex::new(None)).collect(),
        });
        let max_scratch = lz4_flex::block::get_maximum_output_size(CMD3_ADAPTIVE_WHOLE_LZ4_MAX_RAW);
        let mut lz4_table = lz4_flex::block::CompressTable::small();
        let mut lz4_scratch = vec![0u8; max_scratch];

        match self.dispatch_lock.try_lock() {
            Ok(_dispatch_guard) => {
                {
                    let mut shared = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                    shared.generation = shared.generation.wrapping_add(1);
                    shared.job = Some(job.clone());
                    shared.pending = 1 + self.extra_workers;
                    self.inner.cvar.notify_all();
                }
                {
                    let _guard = Cmd3WorkerGuard { inner: &self.inner };
                    execute_cmd3_job(&job, &mut lz4_table, &mut lz4_scratch);
                }
                let mut shared = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                while shared.pending > 0 {
                    shared = self
                        .inner
                        .cvar
                        .wait(shared)
                        .unwrap_or_else(|e| e.into_inner());
                }
                shared.job = None;
            }
            Err(TryLockError::WouldBlock) => {
                execute_cmd3_job(&job, &mut lz4_table, &mut lz4_scratch);
            }
            Err(TryLockError::Poisoned(_)) => {
                execute_cmd3_job(&job, &mut lz4_table, &mut lz4_scratch);
            }
        }

        let mut parts = Vec::with_capacity(col_count);
        for slot in &job.slots {
            let item = slot
                .lock()
                .expect("cmd3 col mutex")
                .take()
                .expect("populated column result")?;
            parts.push(item);
        }
        Ok(parts)
    }
}

fn global_cmd3_pool() -> Option<&'static Cmd3Pool> {
    static POOL: OnceLock<Option<Cmd3Pool>> = OnceLock::new();
    POOL.get_or_init(|| {
        let workers = std::thread::available_parallelism()
            .map_or(1, usize::from)
            .min(8);
        (workers >= 2).then(|| Cmd3Pool::new(workers))
    })
    .as_ref()
}

fn compress_one_cmd3_col(
    col: &ColumnVector,
    lz4_table: &mut lz4_flex::block::CompressTable,
    lz4_scratch: &mut [u8],
) -> Result<(usize, Cmd3CompressedPart)> {
    let raw = col.encode_analytics_column_bytes()?;
    let raw_len = raw.len();
    let codec_hint = raw.get(1).copied();
    let crc = crc32c(&raw);
    let (flags, bytes) = if raw_len > CMD3_SUBBLOCK_4K {
        let subblock_bytes = if raw_len > 64 * 1024 && raw_len <= 16_383 * CMD3_SUBBLOCK_1K {
            CMD3_SUBBLOCK_1K
        } else {
            CMD3_SUBBLOCK_4K
        };
        match compress_cmd3_subblocks(&raw, subblock_bytes, lz4_table, lz4_scratch) {
            Some(sb) => {
                if raw_len <= CMD3_ADAPTIVE_WHOLE_LZ4_MAX_RAW && sb.len() > 256 {
                    let whole_len =
                        lz4_flex::block::compress_into_with_table(&raw, lz4_scratch, lz4_table)
                            .ok()
                            .filter(|&clen| {
                                clen > 0 && clen * 100 <= sb.len() * 80 && clen + 16 < raw_len
                            });
                    match whole_len {
                        Some(clen) => (CMD3_COL_FLAG_LZ4, lz4_scratch[..clen].to_vec()),
                        None => (CMD3_COL_FLAG_LZ4_BLOCKS, sb),
                    }
                } else {
                    (CMD3_COL_FLAG_LZ4_BLOCKS, sb)
                }
            }
            None => {
                if col.data_type() == DataType::Text && raw_len <= CMD3_ADAPTIVE_WHOLE_LZ4_MAX_RAW {
                    let whole_len =
                        lz4_flex::block::compress_into_with_table(&raw, lz4_scratch, lz4_table)
                            .ok()
                            .filter(|&clen| clen > 0 && clen + 16 < raw_len);
                    match whole_len {
                        Some(clen) => (CMD3_COL_FLAG_LZ4, lz4_scratch[..clen].to_vec()),
                        None => (CMD3_COL_FLAG_RAW, raw),
                    }
                } else {
                    (CMD3_COL_FLAG_RAW, raw)
                }
            }
        }
    } else {
        let compressed_len = (raw_len >= 128)
            .then(|| lz4_flex::block::compress_into_with_table(&raw, lz4_scratch, lz4_table).ok())
            .flatten();
        let selected = compressed_len.filter(|&clen| clen > 0 && clen + 16 < raw_len);
        match selected {
            Some(clen) => (CMD3_COL_FLAG_LZ4, lz4_scratch[..clen].to_vec()),
            None => (CMD3_COL_FLAG_RAW, raw),
        }
    };
    Ok((
        raw_len,
        (col.data_type(), flags, codec_hint, raw_len, bytes, crc),
    ))
}

fn prepare_cmd3_payload(batch: &ColumnBatch) -> Result<Option<PreparedCmd3>> {
    let cols = batch.columns();
    let rows = batch.row_count();
    if rows > MAX_ANALYTICS_SEGMENT_ROWS || cols.is_empty() || cols.len() > 256 {
        return Ok(None);
    }
    let meta_base = CMD3_HEADER_BYTES + cols.len() * CMD3_COL_ENTRY_BYTES;
    if meta_base > MAX_PAYLOAD {
        return Ok(None);
    }
    if cols.len() >= 4 && rows >= 4096 && global_cmd3_pool().is_some() {
        return prepare_cmd3_payload_arc(Arc::new(batch.clone()));
    }
    prepare_cmd3_parts(cols, rows, None)
}

fn prepare_cmd3_payload_arc(batch: Arc<ColumnBatch>) -> Result<Option<PreparedCmd3>> {
    let col_count = batch.columns().len();
    let rows = batch.row_count();
    if rows > MAX_ANALYTICS_SEGMENT_ROWS || col_count == 0 || col_count > 256 {
        return Ok(None);
    }
    let meta_base = CMD3_HEADER_BYTES + col_count * CMD3_COL_ENTRY_BYTES;
    if meta_base > MAX_PAYLOAD {
        return Ok(None);
    }
    let use_pool = col_count >= 4 && rows >= 4096;
    if use_pool && let Some(pool) = global_cmd3_pool() {
        let items = pool.run(batch)?;
        return finalize_prepared_cmd3(col_count, rows, items);
    }
    prepare_cmd3_parts(batch.columns(), rows, None)
}

fn prepare_cmd3_parts(
    cols: &[ColumnVector],
    rows: usize,
    _unused: Option<()>,
) -> Result<Option<PreparedCmd3>> {
    let mut lz4_table = lz4_flex::block::CompressTable::small();
    let mut lz4_scratch =
        vec![0u8; lz4_flex::block::get_maximum_output_size(CMD3_ADAPTIVE_WHOLE_LZ4_MAX_RAW)];
    let mut items = Vec::with_capacity(cols.len());
    for col in cols {
        items.push(compress_one_cmd3_col(
            col,
            &mut lz4_table,
            &mut lz4_scratch,
        )?);
    }
    finalize_prepared_cmd3(cols.len(), rows, items)
}

fn finalize_prepared_cmd3(
    col_count: usize,
    rows: usize,
    items: Vec<(usize, Cmd3CompressedPart)>,
) -> Result<Option<PreparedCmd3>> {
    let meta_base = CMD3_HEADER_BYTES + col_count * CMD3_COL_ENTRY_BYTES;
    let mut total_raw = 0usize;
    let mut packed_len = 0usize;
    let mut parts = Vec::with_capacity(col_count);
    for (raw_len, part) in items {
        total_raw = total_raw
            .checked_add(raw_len)
            .filter(|n| *n <= MAX_SEGMENT_BYTES)
            .ok_or_else(|| Error::Invalid("segment exceeds 16 MiB".into()))?;
        packed_len = packed_len
            .checked_add(part.4.len())
            .filter(|n| *n <= MAX_SEGMENT_BYTES)
            .ok_or_else(|| Error::Invalid("segment exceeds 16 MiB".into()))?;
        parts.push(part);
    }
    if packed_len == 0 {
        return Ok(None);
    }
    let avail = MAX_PAYLOAD - meta_base;
    let chunk_count = if packed_len <= avail {
        0
    } else {
        (packed_len - avail).div_ceil(CHUNK_BYTES - 8)
    };
    if chunk_count > u16::MAX as usize || chunk_count * 8 > avail {
        return Ok(None);
    }
    let inline_len = if chunk_count == 0 {
        packed_len
    } else {
        avail - chunk_count * 8
    };
    let mut order: Vec<usize> = (0..col_count).collect();
    order.sort_by_key(|&idx| (parts[idx].4.len(), idx));
    let mut packed = Vec::with_capacity(packed_len);
    let mut col_metas: Vec<Option<Cmd3ColumnMeta>> = vec![None; col_count];
    for col_idx in order {
        let (data_type, flags, codec_hint, raw_len, bytes, crc) = &parts[col_idx];
        let stored_offset = packed.len();
        let stored_len = bytes.len();
        packed.extend_from_slice(bytes);
        col_metas[col_idx] = Some(Cmd3ColumnMeta {
            data_type: *data_type,
            flags: *flags,
            codec_hint: *codec_hint,
            raw_len: *raw_len,
            stored_len,
            stored_offset,
            crc32c: *crc,
        });
    }
    Ok(Some(PreparedCmd3 {
        rows,
        col_metas: col_metas
            .into_iter()
            .map(|m| m.expect("populated column meta"))
            .collect(),
        packed,
        chunk_count,
        inline_len,
    }))
}

fn write_prepared_cmd3(
    store: &mut impl PageStore,
    table_id: u64,
    anchor: PageId,
    chunk_ids: &[PageId],
    prepared: &PreparedCmd3,
) -> Result<()> {
    let inline_data = &prepared.packed[..prepared.inline_len];
    let overflow = &prepared.packed[prepared.inline_len..];
    if prepared.chunk_count > 0 {
        for (index, chunk) in overflow.chunks(CHUNK_BYTES).enumerate() {
            let mut payload = Vec::with_capacity(CHUNK_HEADER + chunk.len());
            payload.extend_from_slice(b"CCD1");
            payload.extend_from_slice(&anchor.to_le_bytes());
            payload.extend_from_slice(&(index as u32).to_le_bytes());
            payload
                .extend_from_slice(&chunk_ids.get(index + 1).copied().unwrap_or(0).to_le_bytes());
            payload.extend_from_slice(&(chunk.len() as u16).to_le_bytes());
            payload.extend_from_slice(&0u16.to_le_bytes());
            payload.extend_from_slice(chunk);
            store.write_owned_page(Page::new(chunk_ids[index], COLUMN_DATA_KIND, payload)?)?;
        }
    }
    let manifest_len = CMD3_HEADER_BYTES
        + prepared.col_metas.len() * CMD3_COL_ENTRY_BYTES
        + prepared.chunk_count * 8
        + inline_data.len();
    let mut payload = Vec::with_capacity(manifest_len);
    payload.extend_from_slice(b"CMD3");
    payload.extend_from_slice(&table_id.to_le_bytes());
    payload.extend_from_slice(&(prepared.rows as u32).to_le_bytes());
    payload.extend_from_slice(&(prepared.col_metas.len() as u16).to_le_bytes());
    payload.extend_from_slice(&(prepared.chunk_count as u16).to_le_bytes());
    payload.extend_from_slice(&(prepared.packed.len() as u32).to_le_bytes());
    for meta in &prepared.col_metas {
        payload.push(meta.data_type as u8);
        payload.push(meta.flags);
        let reserved: u16 = meta.codec_hint.map_or(0, |c| 0x0100 | u16::from(c));
        payload.extend_from_slice(&reserved.to_le_bytes());
        payload.extend_from_slice(&(meta.raw_len as u32).to_le_bytes());
        payload.extend_from_slice(&(meta.stored_len as u32).to_le_bytes());
        payload.extend_from_slice(&(meta.stored_offset as u32).to_le_bytes());
        payload.extend_from_slice(&meta.crc32c.to_le_bytes());
    }
    for &id in chunk_ids {
        payload.extend_from_slice(&id.to_le_bytes());
    }
    payload.extend_from_slice(inline_data);
    store.write_owned_page(Page::new(anchor, COLUMN_MANIFEST_KIND, payload)?)
}

#[derive(Clone, Debug)]
pub struct Cmd3ChunkCache {
    pages: Vec<Option<Page>>,
}
impl Cmd3ChunkCache {
    pub fn new(chunk_count: usize) -> Self {
        Self {
            pages: vec![None; chunk_count],
        }
    }
}

#[derive(Clone, Debug)]
pub enum ParsedSegmentManifest {
    Legacy,
    Cmd3(Cmd3Manifest),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColumnSegment {
    pub anchor: PageId,
    pub table_id: u64,
}
impl ColumnSegment {
    /// The caller must provide a transactional PageStore and publish the handle.
    pub fn create(store: &mut impl PageStore, table_id: u64, batch: &ColumnBatch) -> Result<Self> {
        if table_id == 0 {
            return Err(Error::Invalid("zero table ID".into()));
        }
        let raw = batch.encode()?;
        // A one-data-page segment cannot save a physical page, so do not pay
        // the compression allocation or CPU cost for those small batches.
        let compressed = (raw.len() > CHUNK_BYTES).then(|| lz4_flex::block::compress(&raw));
        // CMD2's extra metadata counts against the saving. Both manifests fit
        // one page; require fewer data pages to reduce the actual file footprint.
        let selected = compressed.as_ref().filter(|bytes| {
            bytes.len() + COMPRESSION_HEADER_BYTES < raw.len()
                && bytes.len().div_ceil(CHUNK_BYTES) < raw.len().div_ceil(CHUNK_BYTES)
        });
        let use_compression = selected.is_some();
        let bytes = selected.unwrap_or(&raw);
        let anchor = store.allocate_page()?;
        let mut ids = Vec::new();
        for _ in bytes.chunks(CHUNK_BYTES) {
            ids.push(store.allocate_page()?);
        }
        for (index, chunk) in bytes.chunks(CHUNK_BYTES).enumerate() {
            let mut payload = b"CCD1".to_vec();
            payload.extend_from_slice(&anchor.to_le_bytes());
            payload.extend_from_slice(&(index as u32).to_le_bytes());
            payload.extend_from_slice(&ids.get(index + 1).copied().unwrap_or(0).to_le_bytes());
            payload.extend_from_slice(&(chunk.len() as u16).to_le_bytes());
            payload.extend_from_slice(&0u16.to_le_bytes());
            payload.extend_from_slice(chunk);
            store.write_owned_page(Page::new(ids[index], COLUMN_DATA_KIND, payload)?)?;
        }
        let mut payload = if use_compression { b"CMD2" } else { b"CMD1" }.to_vec();
        payload.extend_from_slice(&table_id.to_le_bytes());
        payload.extend_from_slice(&(batch.row_count() as u32).to_le_bytes());
        payload.extend_from_slice(&(batch.columns().len() as u16).to_le_bytes());
        payload.extend_from_slice(&0u16.to_le_bytes());
        payload.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        payload.extend_from_slice(&ids[0].to_le_bytes());
        if use_compression {
            payload.extend_from_slice(&COMPRESSION_VERSION.to_le_bytes());
            payload.push(LZ4_BLOCK_CODEC);
            payload.push(0);
            payload.extend_from_slice(&(raw.len() as u64).to_le_bytes());
            payload.extend_from_slice(&crc32c(&raw).to_le_bytes());
        }
        store.write_owned_page(Page::new(anchor, COLUMN_MANIFEST_KIND, payload)?)?;
        Ok(Self { anchor, table_id })
    }
    /// Write an analytics segment using CMD3 per-column storage & compression so
    /// projected scans and late materialization read/decompress only needed columns.
    pub fn create_analytics(
        store: &mut impl PageStore,
        table_id: u64,
        batch: &ColumnBatch,
    ) -> Result<Self> {
        if table_id == 0 {
            return Err(Error::Invalid("zero table ID".into()));
        }
        let Some(prepared) = prepare_cmd3_payload(batch)? else {
            return Self::create(store, table_id, batch);
        };
        let anchor = store.allocate_page()?;
        let mut ids = Vec::with_capacity(prepared.chunk_count);
        for _ in 0..prepared.chunk_count {
            ids.push(store.allocate_page()?);
        }
        write_prepared_cmd3(store, table_id, anchor, &ids, &prepared)?;
        Ok(Self { anchor, table_id })
    }
    /// Write a batch of analytics segments, allocating manifest anchors contiguously
    /// before chunk pages so multi-segment cold scans coalesce manifest reads.
    pub fn create_analytics_batch(
        store: &mut impl PageStore,
        table_id: u64,
        batches: &[ColumnBatch],
    ) -> Result<Vec<Self>> {
        if table_id == 0 {
            return Err(Error::Invalid("zero table ID".into()));
        }
        let mut prepared = Vec::with_capacity(batches.len());
        for batch in batches {
            prepared.push(prepare_cmd3_payload(batch)?);
        }
        let mut anchors: Vec<Option<PageId>> = vec![None; batches.len()];
        for (i, item) in prepared.iter().enumerate() {
            if item.is_some() {
                anchors[i] = Some(store.allocate_page()?);
            }
        }
        let mut out = Vec::with_capacity(batches.len());
        for (i, (batch, maybe_prep)) in batches.iter().zip(prepared.iter()).enumerate() {
            if let Some(prep) = maybe_prep {
                let anchor = anchors[i].expect("allocated anchor");
                let mut ids = Vec::with_capacity(prep.chunk_count);
                for _ in 0..prep.chunk_count {
                    ids.push(store.allocate_page()?);
                }
                write_prepared_cmd3(store, table_id, anchor, &ids, prep)?;
                out.push(Self { anchor, table_id });
            } else {
                out.push(Self::create(store, table_id, batch)?);
            }
        }
        Ok(out)
    }
    pub fn create_analytics_batch_owned(
        store: &mut impl PageStore,
        table_id: u64,
        batches: Vec<ColumnBatch>,
    ) -> Result<Vec<Self>> {
        if table_id == 0 {
            return Err(Error::Invalid("zero table ID".into()));
        }
        let arc_batches: Vec<Arc<ColumnBatch>> = batches.into_iter().map(Arc::new).collect();
        let mut prepared = Vec::with_capacity(arc_batches.len());
        for batch in &arc_batches {
            prepared.push(prepare_cmd3_payload_arc(batch.clone())?);
        }
        let mut anchors: Vec<Option<PageId>> = vec![None; arc_batches.len()];
        for (i, item) in prepared.iter().enumerate() {
            if item.is_some() {
                anchors[i] = Some(store.allocate_page()?);
            }
        }
        let mut out = Vec::with_capacity(arc_batches.len());
        for (i, (batch, maybe_prep)) in arc_batches.iter().zip(prepared.iter()).enumerate() {
            if let Some(prep) = maybe_prep {
                let anchor = anchors[i].expect("allocated anchor");
                let mut ids = Vec::with_capacity(prep.chunk_count);
                for _ in 0..prep.chunk_count {
                    ids.push(store.allocate_page()?);
                }
                write_prepared_cmd3(store, table_id, anchor, &ids, prep)?;
                out.push(Self { anchor, table_id });
            } else {
                out.push(Self::create(store, table_id, batch)?);
            }
        }
        Ok(out)
    }
    pub fn parse_manifest_page(&self, manifest: &Page) -> Result<ParsedSegmentManifest> {
        if manifest.kind != COLUMN_MANIFEST_KIND {
            return Err(Error::Corrupt("not a column manifest".into()));
        }
        if manifest.payload.starts_with(b"CMD3") {
            Ok(ParsedSegmentManifest::Cmd3(
                self.parse_cmd3_manifest(&manifest.payload)?,
            ))
        } else if manifest.payload.starts_with(b"CMD1") || manifest.payload.starts_with(b"CMD2") {
            Ok(ParsedSegmentManifest::Legacy)
        } else {
            Err(Error::Corrupt("column manifest magic".into()))
        }
    }
    pub fn read_manifest(&self, store: &mut impl PageStore) -> Result<ParsedSegmentManifest> {
        let manifest = store.read_page(self.anchor)?;
        self.parse_manifest_page(&manifest)
    }
    pub fn read_manifest_zero_copy(
        &self,
        store: &mut impl PageStore,
    ) -> Result<ParsedSegmentManifest> {
        store.with_point_page(self.anchor, |kind, payload| {
            if kind != COLUMN_MANIFEST_KIND {
                return Err(Error::Corrupt("not a column manifest".into()));
            }
            if payload.starts_with(b"CMD3") {
                Ok(ParsedSegmentManifest::Cmd3(
                    self.parse_cmd3_manifest(payload)?,
                ))
            } else if payload.starts_with(b"CMD1") || payload.starts_with(b"CMD2") {
                Ok(ParsedSegmentManifest::Legacy)
            } else {
                Err(Error::Corrupt("column manifest magic".into()))
            }
        })
    }
    pub fn load(&self, store: &mut impl PageStore) -> Result<ColumnBatch> {
        self.load_projected_with_crc(store, &[], false, true)
    }
    pub fn load_projected(
        &self,
        store: &mut impl PageStore,
        retained: &[bool],
    ) -> Result<ColumnBatch> {
        self.load_projected_with_mode(store, retained, false)
    }
    pub fn load_projected_analytics(
        &self,
        store: &mut impl PageStore,
        retained: &[bool],
    ) -> Result<ColumnBatch> {
        self.load_projected_with_mode(store, retained, true)
    }
    pub fn load_projected_analytics_from_page(
        &self,
        store: &mut impl PageStore,
        manifest: &Page,
        retained: &[bool],
    ) -> Result<ColumnBatch> {
        self.load_projected_from_page_with_mode(store, manifest, retained, true)
    }
    pub fn load_projected_analytics_with_manifest(
        &self,
        store: &mut impl PageStore,
        manifest: &ParsedSegmentManifest,
        retained: &[bool],
    ) -> Result<ColumnBatch> {
        self.load_projected_analytics_cached(store, manifest, retained, None)
    }
    pub fn load_projected_analytics_cached(
        &self,
        store: &mut impl PageStore,
        manifest: &ParsedSegmentManifest,
        retained: &[bool],
        chunk_cache: Option<&mut Cmd3ChunkCache>,
    ) -> Result<ColumnBatch> {
        match manifest {
            ParsedSegmentManifest::Legacy => self.load_projected_analytics(store, retained),
            ParsedSegmentManifest::Cmd3(cmd3) => self.load_cmd3_columns_cached(
                store,
                cmd3,
                retained,
                true,
                !store.verifies_page_checksums(),
                chunk_cache,
            ),
        }
    }
    fn load_projected_with_mode(
        &self,
        store: &mut impl PageStore,
        retained: &[bool],
        direct_dictionary: bool,
    ) -> Result<ColumnBatch> {
        let verify_crc = !store.verifies_page_checksums();
        self.load_projected_with_crc(store, retained, direct_dictionary, verify_crc)
    }
    fn load_projected_with_crc(
        &self,
        store: &mut impl PageStore,
        retained: &[bool],
        direct_dictionary: bool,
        verify_crc: bool,
    ) -> Result<ColumnBatch> {
        let manifest = store.read_page(self.anchor)?;
        self.load_projected_from_page_with_crc(
            store,
            &manifest,
            retained,
            direct_dictionary,
            verify_crc,
        )
    }
    fn load_projected_from_page_with_mode(
        &self,
        store: &mut impl PageStore,
        manifest: &Page,
        retained: &[bool],
        direct_dictionary: bool,
    ) -> Result<ColumnBatch> {
        let verify_crc = !store.verifies_page_checksums();
        self.load_projected_from_page_with_crc(
            store,
            manifest,
            retained,
            direct_dictionary,
            verify_crc,
        )
    }
    fn load_projected_from_page_with_crc(
        &self,
        store: &mut impl PageStore,
        manifest: &Page,
        retained: &[bool],
        direct_dictionary: bool,
        verify_crc: bool,
    ) -> Result<ColumnBatch> {
        if manifest.kind != COLUMN_MANIFEST_KIND {
            return Err(Error::Corrupt("not a column manifest".into()));
        }
        if manifest.payload.starts_with(b"CMD3") {
            let cmd3 = self.parse_cmd3_manifest(&manifest.payload)?;
            return self.load_cmd3_columns(store, &cmd3, retained, direct_dictionary, verify_crc);
        }
        let (rows, columns, bytes) = self.load_raw_payload_from_manifest(manifest, store)?;
        let batch = if direct_dictionary {
            ColumnBatch::decode_projected_analytics(&bytes, retained)?
        } else {
            ColumnBatch::decode_projected(&bytes, retained)?
        };
        if batch.row_count() != rows || batch.columns().len() != columns {
            return Err(Error::Corrupt(
                "column manifest disagrees with segment".into(),
            ));
        }
        Ok(batch)
    }
    fn parse_cmd3_manifest(&self, payload: &[u8]) -> Result<Cmd3Manifest> {
        let mut d = Decoder::new(payload);
        if d.take(4)? != b"CMD3" {
            return Err(Error::Corrupt("column manifest magic".into()));
        }
        if d.u64()? != self.table_id || self.table_id == 0 {
            return Err(Error::Corrupt("column manifest ownership or magic".into()));
        }
        let rows = d.u32()? as usize;
        let col_count = d.u16()? as usize;
        let chunk_count = d.u16()? as usize;
        let total_stored_len = d.u32()? as usize;
        if rows > MAX_ANALYTICS_SEGMENT_ROWS
            || col_count == 0
            || col_count > 256
            || total_stored_len == 0
            || total_stored_len > MAX_SEGMENT_BYTES
        {
            return Err(Error::Corrupt("column manifest dimensions".into()));
        }
        let mut columns = Vec::with_capacity(col_count);
        let mut total_raw = 0usize;
        let mut spans = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            let meta = parse_cmd3_col_entry(&mut d, total_stored_len)?;
            total_raw = total_raw
                .checked_add(meta.raw_len)
                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                .ok_or_else(|| Error::Corrupt("CMD3 expanded columns exceed 16 MiB".into()))?;
            spans.push((meta.stored_offset, meta.stored_len));
            columns.push(meta);
        }
        validate_cmd3_spans(&mut spans, total_stored_len)?;
        let mut chunk_pages = vec![0u64; chunk_count];
        parse_cmd3_chunk_pages_into(&mut d, &mut chunk_pages)?;
        let inline_bytes = d.remaining();
        if inline_bytes.len() > total_stored_len {
            return Err(Error::Corrupt(
                "CMD3 inline payload exceeds segment size".into(),
            ));
        }
        let overflow_len = total_stored_len - inline_bytes.len();
        let expected_chunks = overflow_len.div_ceil(CHUNK_BYTES);
        if chunk_count != expected_chunks {
            return Err(Error::Corrupt("column manifest dimensions".into()));
        }
        let inline_data = inline_bytes.to_vec();
        d.take(inline_data.len())?;
        d.finish()?;
        Ok(Cmd3Manifest {
            rows,
            total_stored_len,
            columns,
            chunk_pages,
            inline_data,
        })
    }
    fn load_cmd3_columns(
        &self,
        store: &mut impl PageStore,
        cmd3: &Cmd3Manifest,
        retained: &[bool],
        direct_dictionary: bool,
        verify_crc: bool,
    ) -> Result<ColumnBatch> {
        self.load_cmd3_columns_cached(store, cmd3, retained, direct_dictionary, verify_crc, None)
    }
    pub fn load_single_row_analytics(
        &self,
        store: &mut impl PageStore,
        row_idx: usize,
        retained: Option<&[bool]>,
    ) -> Result<Vec<Value>> {
        let mut scratch = PointReadScratch::default();
        self.load_single_row_analytics_with_scratch(store, row_idx, retained, &mut scratch)
    }

    pub fn load_single_row_analytics_with_scratch(
        &self,
        store: &mut impl PageStore,
        row_idx: usize,
        retained: Option<&[bool]>,
        scratch: &mut PointReadScratch,
    ) -> Result<Vec<Value>> {
        let verify_crc = !store.verifies_page_checksums();
        if !verify_crc {
            let mask = retained.unwrap_or(&[]);
            if mask.len() <= 32 {
                let (need_mask, expected_cols) = if mask.is_empty() {
                    (u32::MAX, None)
                } else {
                    let mut bits = 0u32;
                    for (i, &keep) in mask.iter().enumerate() {
                        if keep {
                            bits |= 1u32 << i;
                        }
                    }
                    (bits, Some(mask.len()))
                };
                if let Some((col_count, mut values)) = self.load_single_row_cmd3_masked(
                    store,
                    row_idx,
                    need_mask,
                    expected_cols,
                    scratch,
                )? {
                    scratch.shrink_if_oversized();
                    let mut out = Vec::with_capacity(col_count);
                    for slot in &mut values[..col_count] {
                        out.push(std::mem::replace(slot, Value::Null));
                    }
                    return Ok(out);
                }
            }
        }
        let parsed_cmd3 = store.with_point_page(self.anchor, |kind, payload| {
            if kind != COLUMN_MANIFEST_KIND {
                return Err(Error::Corrupt("not a column manifest".into()));
            }
            if payload.starts_with(b"CMD3") {
                Ok(Some(self.parse_cmd3_manifest(payload)?))
            } else {
                Ok(None)
            }
        })?;
        let cmd3 = match parsed_cmd3 {
            Some(cmd3) => cmd3,
            None => {
                let manifest = store.read_point_page(self.anchor)?;
                if manifest.kind != COLUMN_MANIFEST_KIND {
                    return Err(Error::Corrupt("not a column manifest".into()));
                }
                let batch = self.load_projected_from_page_with_crc(
                    store,
                    &manifest,
                    retained.unwrap_or(&[]),
                    true,
                    verify_crc,
                )?;
                return batch.row(row_idx);
            }
        };
        if row_idx >= cmd3.rows {
            return Err(Error::Invalid("column row index out of bounds".into()));
        }
        let mask = retained.unwrap_or(&[]);
        let project = !mask.is_empty();
        if project && mask.len() != cmd3.columns.len() {
            return Err(Error::Invalid("projection column mask mismatch".into()));
        }
        if !verify_crc {
            scratch.ensure_ready();
            let inline_len = cmd3.inline_data.len();
            let copy_len = inline_len.min(scratch.cross_buf.len());
            scratch.cross_buf[..copy_len].copy_from_slice(&cmd3.inline_data[..copy_len]);
            let mut source = LazyPointChunkSource::new(
                self.anchor,
                store,
                cmd3.total_stored_len,
                inline_len,
                0,
                &scratch.cross_buf[..copy_len],
                &cmd3.chunk_pages,
                &mut scratch.chunk_cache_ids,
                &mut scratch.chunk_cache_lens,
                &mut scratch.chunk_cache_data,
            );
            let mut values = Vec::with_capacity(cmd3.columns.len());
            for (index, meta) in cmd3.columns.iter().enumerate() {
                if project && !mask[index] {
                    values.push(Value::Null);
                    continue;
                }
                let col_end = meta.stored_offset + meta.stored_len;
                let (col_type, val) = if col_end <= inline_len && meta.flags == CMD3_COL_FLAG_RAW {
                    let hint = meta.codec_hint.map(|c| (meta.data_type, c));
                    ColumnVector::decode_single_value_hinted_with_scratch(
                        &cmd3.inline_data[meta.stored_offset..col_end],
                        cmd3.rows,
                        row_idx,
                        hint,
                        &mut scratch.codec_scratch,
                    )?
                } else {
                    decode_cmd3_column_from_source(
                        &mut source,
                        meta,
                        cmd3.rows,
                        row_idx,
                        &mut scratch.compressed_scratch,
                        &mut scratch.raw_buf,
                        &mut scratch.buf0,
                        &mut scratch.active_buf,
                        &mut scratch.codec_scratch,
                    )?
                };
                if col_type != meta.data_type {
                    return Err(Error::Corrupt("column manifest type mismatch".into()));
                }
                values.push(val);
            }
            scratch.shrink_if_oversized();
            return Ok(values);
        }
        let mut local_pages = vec![None; cmd3.chunk_pages.len()];
        self.fetch_cmd3_chunks(store, &cmd3, mask, &mut local_pages)?;
        let mut scratch_stored = Vec::new();
        let mut raw_buf = Vec::new();
        let mut values = Vec::with_capacity(cmd3.columns.len());
        for (index, meta) in cmd3.columns.iter().enumerate() {
            if project && !mask[index] {
                values.push(Value::Null);
                continue;
            }
            let raw_slice = Self::extract_cmd3_column_raw(
                &cmd3,
                meta,
                &local_pages,
                &mut scratch_stored,
                &mut raw_buf,
                verify_crc,
            )?;
            let (col_type, val) = ColumnVector::decode_single_value(raw_slice, cmd3.rows, row_idx)?;
            if col_type != meta.data_type {
                return Err(Error::Corrupt("column manifest type mismatch".into()));
            }
            values.push(val);
        }
        Ok(values)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn load_single_row_analytics_projected_with_scratch(
        &self,
        store: &mut impl PageStore,
        row_idx: usize,
        pk_col: usize,
        col_count: usize,
        proj_cols: &[usize],
        out_values: &mut [Value],
        scratch: &mut PointReadScratch,
    ) -> Result<Value> {
        if proj_cols.len() != out_values.len() {
            return Err(Error::Invalid("projection output length mismatch".into()));
        }
        if pk_col >= col_count || proj_cols.iter().any(|&c| c >= col_count) {
            return Err(Error::Invalid(
                "projection column index out of bounds".into(),
            ));
        }
        if store.verifies_page_checksums() && col_count <= 32 {
            let mut need_mask = 1u32 << pk_col;
            for &idx in proj_cols {
                need_mask |= 1u32 << idx;
            }
            if let Some((actual_cols, mut slots)) = self.load_single_row_cmd3_masked(
                store,
                row_idx,
                need_mask,
                Some(col_count),
                scratch,
            )? {
                let _ = actual_cols;
                scratch.shrink_if_oversized();
                let pk_kept = proj_cols.contains(&pk_col);
                let pk_val = if pk_kept {
                    slots[pk_col].clone()
                } else {
                    std::mem::replace(&mut slots[pk_col], Value::Null)
                };
                for (pos, &idx) in proj_cols.iter().enumerate() {
                    if proj_cols[pos + 1..].contains(&idx) {
                        out_values[pos] = slots[idx].clone();
                    } else {
                        out_values[pos] = std::mem::replace(&mut slots[idx], Value::Null);
                    }
                }
                return Ok(pk_val);
            }
        }
        let mut need_stack = [false; 64];
        let mut need_heap;
        let need: &mut [bool] = if col_count <= need_stack.len() {
            &mut need_stack[..col_count]
        } else {
            need_heap = vec![false; col_count];
            &mut need_heap
        };
        need[pk_col] = true;
        for &idx in proj_cols {
            need[idx] = true;
        }
        let mut row =
            self.load_single_row_analytics_with_scratch(store, row_idx, Some(need), scratch)?;
        let pk_val = if proj_cols.contains(&pk_col) {
            row[pk_col].clone()
        } else {
            std::mem::replace(&mut row[pk_col], Value::Null)
        };
        for (pos, &idx) in proj_cols.iter().enumerate() {
            if proj_cols[pos + 1..].contains(&idx) {
                out_values[pos] = row[idx].clone();
            } else {
                out_values[pos] = std::mem::replace(&mut row[idx], Value::Null);
            }
        }
        Ok(pk_val)
    }

    fn load_single_row_cmd3_masked(
        &self,
        store: &mut impl PageStore,
        row_idx: usize,
        need_mask: u32,
        expected_cols: Option<usize>,
        scratch: &mut PointReadScratch,
    ) -> Result<Option<(usize, [Value; 32])>> {
        scratch.ensure_ready();
        let mut values: [Value; 32] = std::array::from_fn(|_| Value::Null);
        let mut cols = [Cmd3ColumnMeta::default(); 32];
        let mut chunks = [0u64; 64];

        enum FastParse {
            Fallback,
            Done(usize),
            NeedChunks {
                rows: usize,
                col_count: usize,
                chunk_count: usize,
                total_stored_len: usize,
                inline_len: usize,
                cross_start: usize,
                cross_len: usize,
                decoded_mask: u32,
            },
        }

        let outcome = store.with_point_page(self.anchor, |kind, payload| {
            if kind != COLUMN_MANIFEST_KIND {
                return Err(Error::Corrupt("not a column manifest".into()));
            }
            if !payload.starts_with(b"CMD3") {
                return Ok(FastParse::Fallback);
            }
            let mut d = Decoder::new(payload);
            let _ = d.take(4)?;
            if d.u64()? != self.table_id || self.table_id == 0 {
                return Err(Error::Corrupt("column manifest ownership or magic".into()));
            }
            let rows = d.u32()? as usize;
            let col_count = d.u16()? as usize;
            let chunk_count = d.u16()? as usize;
            let total_stored_len = d.u32()? as usize;
            if rows > MAX_ANALYTICS_SEGMENT_ROWS
                || col_count == 0
                || col_count > 256
                || total_stored_len == 0
                || total_stored_len > MAX_SEGMENT_BYTES
            {
                return Err(Error::Corrupt("column manifest dimensions".into()));
            }
            if let Some(exp) = expected_cols
                && exp != col_count
            {
                return Err(Error::Invalid("projection column mask mismatch".into()));
            }
            if col_count > 32 || chunk_count > 64 {
                return Ok(FastParse::Fallback);
            }
            let mut spans = [(0usize, 0usize); 32];
            let mut total_raw = 0usize;
            for idx in 0..col_count {
                let meta = parse_cmd3_col_entry(&mut d, total_stored_len)?;
                total_raw = total_raw
                    .checked_add(meta.raw_len)
                    .filter(|n| *n <= MAX_SEGMENT_BYTES)
                    .ok_or_else(|| Error::Corrupt("CMD3 expanded columns exceed 16 MiB".into()))?;
                spans[idx] = (meta.stored_offset, meta.stored_len);
                cols[idx] = meta;
            }
            validate_cmd3_spans(&mut spans[..col_count], total_stored_len)?;
            parse_cmd3_chunk_pages_into(&mut d, &mut chunks[..chunk_count])?;
            let inline_bytes = d.remaining();
            if inline_bytes.len() > total_stored_len {
                return Err(Error::Corrupt(
                    "CMD3 inline payload exceeds segment size".into(),
                ));
            }
            let inline_len = inline_bytes.len();
            let overflow_len = total_stored_len - inline_len;
            if chunk_count != overflow_len.div_ceil(CHUNK_BYTES) {
                return Err(Error::Corrupt("column manifest dimensions".into()));
            }
            if row_idx >= rows {
                return Err(Error::Invalid("column row index out of bounds".into()));
            }

            let mut inline_src = InlineSliceSource {
                inline: inline_bytes,
            };
            let mut decoded_mask = 0u32;
            let mut cross_start = usize::MAX;
            for (index, meta) in cols[..col_count].iter().enumerate() {
                if (need_mask & (1u32 << index)) == 0 {
                    decoded_mask |= 1u32 << index;
                    continue;
                }
                let col_end = meta.stored_offset + meta.stored_len;
                if col_end <= inline_len {
                    let (col_type, val) = if meta.flags == CMD3_COL_FLAG_RAW {
                        let hint = meta.codec_hint.map(|c| (meta.data_type, c));
                        ColumnVector::decode_single_value_hinted_with_scratch(
                            &inline_bytes[meta.stored_offset..col_end],
                            rows,
                            row_idx,
                            hint,
                            &mut scratch.codec_scratch,
                        )?
                    } else {
                        decode_cmd3_column_from_source(
                            &mut inline_src,
                            meta,
                            rows,
                            row_idx,
                            &mut scratch.compressed_scratch,
                            &mut scratch.raw_buf,
                            &mut scratch.buf0,
                            &mut scratch.active_buf,
                            &mut scratch.codec_scratch,
                        )?
                    };
                    if col_type != meta.data_type {
                        return Err(Error::Corrupt("column manifest type mismatch".into()));
                    }
                    values[index] = val;
                    decoded_mask |= 1u32 << index;
                } else if meta.stored_offset < inline_len {
                    cross_start = cross_start.min(meta.stored_offset);
                }
            }
            let all_mask = if col_count == 32 {
                u32::MAX
            } else {
                (1u32 << col_count) - 1
            };
            if decoded_mask == all_mask {
                return Ok(FastParse::Done(col_count));
            }
            let (cross_start, cross_len) = if cross_start < inline_len {
                let len = inline_len - cross_start;
                scratch.cross_buf[..len].copy_from_slice(&inline_bytes[cross_start..]);
                (cross_start, len)
            } else {
                (inline_len, 0)
            };
            Ok(FastParse::NeedChunks {
                rows,
                col_count,
                chunk_count,
                total_stored_len,
                inline_len,
                cross_start,
                cross_len,
                decoded_mask,
            })
        })?;

        match outcome {
            FastParse::Fallback => Ok(None),
            FastParse::Done(col_count) => Ok(Some((col_count, values))),
            FastParse::NeedChunks {
                rows,
                col_count,
                chunk_count,
                total_stored_len,
                inline_len,
                cross_start,
                cross_len,
                decoded_mask,
            } => {
                let mut source = LazyPointChunkSource::new(
                    self.anchor,
                    store,
                    total_stored_len,
                    inline_len,
                    cross_start,
                    &scratch.cross_buf[..cross_len],
                    &chunks[..chunk_count],
                    &mut scratch.chunk_cache_ids,
                    &mut scratch.chunk_cache_lens,
                    &mut scratch.chunk_cache_data,
                );
                for (index, meta) in cols[..col_count].iter().enumerate() {
                    if decoded_mask & (1u32 << index) != 0 {
                        continue;
                    }
                    let (col_type, val) = decode_cmd3_column_from_source(
                        &mut source,
                        meta,
                        rows,
                        row_idx,
                        &mut scratch.compressed_scratch,
                        &mut scratch.raw_buf,
                        &mut scratch.buf0,
                        &mut scratch.active_buf,
                        &mut scratch.codec_scratch,
                    )?;
                    if col_type != meta.data_type {
                        return Err(Error::Corrupt("column manifest type mismatch".into()));
                    }
                    values[index] = val;
                }
                Ok(Some((col_count, values)))
            }
        }
    }
    fn fetch_cmd3_chunks(
        &self,
        store: &mut impl PageStore,
        cmd3: &Cmd3Manifest,
        retained: &[bool],
        pages: &mut [Option<Page>],
    ) -> Result<()> {
        let project = !retained.is_empty();
        let inline_len = cmd3.inline_data.len();
        let chunk_count = cmd3.chunk_pages.len();
        if pages.len() != chunk_count {
            return Err(Error::Invalid("CMD3 chunk cache size mismatch".into()));
        }
        let mut chunk_needed = vec![false; chunk_count];
        for (index, meta) in cmd3.columns.iter().enumerate() {
            if project && !retained[index] {
                continue;
            }
            let col_end = meta.stored_offset + meta.stored_len;
            if col_end > inline_len {
                let start_chunk = meta.stored_offset.saturating_sub(inline_len) / CHUNK_BYTES;
                let end_chunk = (col_end - 1 - inline_len) / CHUNK_BYTES;
                for needed in &mut chunk_needed[start_chunk..=end_chunk] {
                    *needed = true;
                }
            }
        }
        let mut missing_indices = Vec::new();
        for chunk_idx in 0..chunk_count {
            if chunk_needed[chunk_idx] && pages[chunk_idx].is_none() {
                missing_indices.push(chunk_idx);
            }
        }
        if !missing_indices.is_empty() {
            fetch_missing_cmd3_chunks(self.anchor, store, cmd3, &missing_indices, pages)?;
        }
        Ok(())
    }
    fn extract_cmd3_column_raw<'a>(
        cmd3: &'a Cmd3Manifest,
        meta: &Cmd3ColumnMeta,
        pages: &'a [Option<Page>],
        scratch_stored: &'a mut Vec<u8>,
        raw_buf: &'a mut Vec<u8>,
        verify_crc: bool,
    ) -> Result<&'a [u8]> {
        let inline_len = cmd3.inline_data.len();
        let col_start = meta.stored_offset;
        let col_end = col_start + meta.stored_len;
        let stored_slice: &[u8] = if col_end <= inline_len {
            &cmd3.inline_data[col_start..col_end]
        } else if col_start >= inline_len
            && (col_start - inline_len) / CHUNK_BYTES == (col_end - 1 - inline_len) / CHUNK_BYTES
        {
            let start_chunk = (col_start - inline_len) / CHUNK_BYTES;
            let in_off = (col_start - inline_len) - start_chunk * CHUNK_BYTES;
            let page = pages[start_chunk].as_ref().expect("loaded chunk");
            &page.payload[CHUNK_HEADER + in_off..CHUNK_HEADER + in_off + meta.stored_len]
        } else {
            scratch_stored.clear();
            scratch_stored.reserve(meta.stored_len);
            if col_start < inline_len {
                let take = col_end.min(inline_len);
                scratch_stored.extend_from_slice(&cmd3.inline_data[col_start..take]);
            }
            let ov_start = col_start.saturating_sub(inline_len);
            let ov_end = col_end - inline_len;
            let start_chunk = ov_start / CHUNK_BYTES;
            let end_chunk = (ov_end - 1) / CHUNK_BYTES;
            for (c_idx, maybe_page) in pages
                .iter()
                .enumerate()
                .take(end_chunk + 1)
                .skip(start_chunk)
            {
                let page = maybe_page.as_ref().expect("loaded chunk");
                let chunk_start = c_idx * CHUNK_BYTES;
                let chunk_data = &page.payload[CHUNK_HEADER..];
                let chunk_end = chunk_start + chunk_data.len();
                let s = ov_start.max(chunk_start) - chunk_start;
                let e = ov_end.min(chunk_end) - chunk_start;
                scratch_stored.extend_from_slice(&chunk_data[s..e]);
            }
            scratch_stored.as_slice()
        };
        let raw_slice: &[u8] = if meta.flags == CMD3_COL_FLAG_LZ4 {
            raw_buf.resize(meta.raw_len, 0);
            let actual = lz4_flex::block::decompress_into(stored_slice, raw_buf)
                .map_err(|_| Error::Corrupt("invalid LZ4 column block".into()))?;
            if actual != meta.raw_len {
                return Err(Error::Corrupt("column expanded length mismatch".into()));
            }
            raw_buf.as_slice()
        } else if meta.flags == CMD3_COL_FLAG_LZ4_BLOCKS {
            decompress_cmd3_subblocks(stored_slice, meta.raw_len, raw_buf)?;
            raw_buf.as_slice()
        } else {
            stored_slice
        };
        if verify_crc && crc32c(raw_slice) != meta.crc32c {
            return Err(Error::Corrupt("column checksum mismatch".into()));
        }
        Ok(raw_slice)
    }
    #[allow(clippy::too_many_arguments)]
    fn with_cmd3_column_raw_zero_copy<R>(
        anchor: PageId,
        store: &mut impl PageStore,
        cmd3: &Cmd3Manifest,
        meta: &Cmd3ColumnMeta,
        scratch_stored: &mut Vec<u8>,
        raw_buf: &mut Vec<u8>,
        verify_crc: bool,
        f: impl FnOnce(&[u8]) -> Result<R>,
    ) -> Result<R> {
        let inline_len = cmd3.inline_data.len();
        let overflow_len = cmd3.total_stored_len - inline_len;
        let chunk_count = cmd3.chunk_pages.len();
        let col_start = meta.stored_offset;
        let col_end = col_start + meta.stored_len;

        let decode_from_stored = |stored_slice: &[u8], raw_buf: &mut Vec<u8>| -> Result<R> {
            let raw_slice: &[u8] = if meta.flags == CMD3_COL_FLAG_LZ4 {
                raw_buf.resize(meta.raw_len, 0);
                let actual = lz4_flex::block::decompress_into(stored_slice, raw_buf)
                    .map_err(|_| Error::Corrupt("invalid LZ4 column block".into()))?;
                if actual != meta.raw_len {
                    return Err(Error::Corrupt("column expanded length mismatch".into()));
                }
                raw_buf.as_slice()
            } else if meta.flags == CMD3_COL_FLAG_LZ4_BLOCKS {
                decompress_cmd3_subblocks(stored_slice, meta.raw_len, raw_buf)?;
                raw_buf.as_slice()
            } else {
                stored_slice
            };
            if verify_crc && crc32c(raw_slice) != meta.crc32c {
                return Err(Error::Corrupt("column checksum mismatch".into()));
            }
            f(raw_slice)
        };

        if col_end <= inline_len {
            return decode_from_stored(&cmd3.inline_data[col_start..col_end], raw_buf);
        }
        if col_start >= inline_len
            && (col_start - inline_len) / CHUNK_BYTES == (col_end - 1 - inline_len) / CHUNK_BYTES
        {
            let c_idx = (col_start - inline_len) / CHUNK_BYTES;
            let in_off = (col_start - inline_len) - c_idx * CHUNK_BYTES;
            let expected_next = cmd3.chunk_pages.get(c_idx + 1).copied().unwrap_or(0);
            let stored_len = meta.stored_len;
            return store.with_point_page(cmd3.chunk_pages[c_idx], |kind, payload| {
                let chunk_data = validate_cmd3_chunk_payload(
                    anchor,
                    c_idx,
                    chunk_count,
                    overflow_len,
                    expected_next,
                    kind,
                    payload,
                )?;
                let end = in_off
                    .checked_add(stored_len)
                    .filter(|&e| e <= chunk_data.len())
                    .ok_or_else(|| Error::Corrupt("CMD3 read out of bounds".into()))?;
                decode_from_stored(&chunk_data[in_off..end], raw_buf)
            });
        }
        scratch_stored.clear();
        scratch_stored.reserve(meta.stored_len);
        if col_start < inline_len {
            let take = col_end.min(inline_len);
            scratch_stored.extend_from_slice(&cmd3.inline_data[col_start..take]);
        }
        let ov_start = col_start.saturating_sub(inline_len);
        let ov_end = col_end - inline_len;
        let start_chunk = ov_start / CHUNK_BYTES;
        let end_chunk = (ov_end - 1) / CHUNK_BYTES;
        for c_idx in start_chunk..=end_chunk {
            let chunk_start = c_idx * CHUNK_BYTES;
            let expected_next = cmd3.chunk_pages.get(c_idx + 1).copied().unwrap_or(0);
            store.with_point_page(cmd3.chunk_pages[c_idx], |kind, payload| {
                let chunk_data = validate_cmd3_chunk_payload(
                    anchor,
                    c_idx,
                    chunk_count,
                    overflow_len,
                    expected_next,
                    kind,
                    payload,
                )?;
                let chunk_end = chunk_start + chunk_data.len();
                let s = ov_start.max(chunk_start) - chunk_start;
                let e = ov_end.min(chunk_end) - chunk_start;
                scratch_stored.extend_from_slice(&chunk_data[s..e]);
                Ok(())
            })?;
        }
        decode_from_stored(scratch_stored.as_slice(), raw_buf)
    }

    pub fn load_selected_rows_cmd3(
        &self,
        store: &mut impl PageStore,
        cmd3: &Cmd3Manifest,
        missing_mask: &[bool],
        selected: &[usize],
        verify_crc: bool,
        mut chunk_cache: Option<&mut Cmd3ChunkCache>,
    ) -> Result<Vec<(usize, ColumnVector)>> {
        if missing_mask.len() != cmd3.columns.len() {
            return Err(Error::Invalid("projection column mask mismatch".into()));
        }
        let col_count = missing_mask.iter().filter(|&&b| b).count();
        let mut out = Vec::with_capacity(col_count);
        if col_count == 0 {
            return Ok(out);
        }
        if selected.is_empty() {
            for (idx, meta) in cmd3.columns.iter().enumerate() {
                if missing_mask[idx] {
                    out.push((idx, ColumnVector::from_values(meta.data_type, &[])?));
                }
            }
            return Ok(out);
        }

        if !verify_crc && selected.len() <= 16 {
            let mut need_raw_or_blocks_point = false;
            let mut need_extract_mask = vec![false; cmd3.columns.len()];
            let mut any_extract = false;
            for (idx, meta) in cmd3.columns.iter().enumerate() {
                if !missing_mask[idx] {
                    continue;
                }
                if meta.flags == CMD3_COL_FLAG_RAW || meta.flags == CMD3_COL_FLAG_LZ4_BLOCKS {
                    need_raw_or_blocks_point = true;
                } else {
                    need_extract_mask[idx] = true;
                    any_extract = true;
                }
            }

            if any_extract {
                let mut scratch_stored = Vec::new();
                let mut raw_buf = Vec::new();
                if let Some(cache) = chunk_cache.as_deref_mut() {
                    self.fetch_cmd3_chunks(store, cmd3, &need_extract_mask, &mut cache.pages)?;
                    for (idx, meta) in cmd3.columns.iter().enumerate() {
                        if need_extract_mask[idx] {
                            let raw_slice = Self::extract_cmd3_column_raw(
                                cmd3,
                                meta,
                                &cache.pages,
                                &mut scratch_stored,
                                &mut raw_buf,
                                false,
                            )?;
                            let col = ColumnVector::decode_selected_from_raw(
                                raw_slice, cmd3.rows, selected,
                            )?;
                            if col.data_type() != meta.data_type {
                                return Err(Error::Corrupt("column manifest type mismatch".into()));
                            }
                            out.push((idx, col));
                        }
                    }
                } else {
                    for (idx, meta) in cmd3.columns.iter().enumerate() {
                        if need_extract_mask[idx] {
                            let col = Self::with_cmd3_column_raw_zero_copy(
                                self.anchor,
                                store,
                                cmd3,
                                meta,
                                &mut scratch_stored,
                                &mut raw_buf,
                                false,
                                |raw_slice| {
                                    ColumnVector::decode_selected_from_raw(
                                        raw_slice, cmd3.rows, selected,
                                    )
                                },
                            )?;
                            if col.data_type() != meta.data_type {
                                return Err(Error::Corrupt("column manifest type mismatch".into()));
                            }
                            out.push((idx, col));
                        }
                    }
                }
            }

            if need_raw_or_blocks_point {
                let mut scratch = PointReadScratch::default();
                let need_subblock_bufs = cmd3.columns.iter().enumerate().any(|(idx, meta)| {
                    missing_mask[idx]
                        && !need_extract_mask[idx]
                        && meta.flags == CMD3_COL_FLAG_LZ4_BLOCKS
                });
                if need_subblock_bufs {
                    scratch.ensure_ready();
                } else {
                    scratch.chunk_cache_ids = [usize::MAX; 4];
                }
                let inline_len = cmd3.inline_data.len();
                let mut vals = Vec::with_capacity(selected.len());
                let mut source = LazyPointChunkSource::new(
                    self.anchor,
                    store,
                    cmd3.total_stored_len,
                    inline_len,
                    0,
                    &cmd3.inline_data,
                    &cmd3.chunk_pages,
                    &mut scratch.chunk_cache_ids,
                    &mut scratch.chunk_cache_lens,
                    &mut scratch.chunk_cache_data,
                );
                for (idx, meta) in cmd3.columns.iter().enumerate() {
                    if !missing_mask[idx] || need_extract_mask[idx] {
                        continue;
                    }
                    vals.clear();
                    let hint = meta.codec_hint.map(|c| (meta.data_type, c));
                    if meta.flags == CMD3_COL_FLAG_LZ4_BLOCKS {
                        let mut reader = Cmd3BlocksColumnReader::new(
                            &mut source,
                            meta,
                            &mut scratch.buf0,
                            &mut scratch.active_buf,
                            &mut scratch.compressed_scratch,
                        )?;
                        for &row in selected {
                            let (dt, v) =
                                ColumnVector::decode_single_value_from_reader_hinted_with_scratch(
                                    &mut reader,
                                    cmd3.rows,
                                    row,
                                    hint,
                                    &mut scratch.codec_scratch,
                                )?;
                            if dt != meta.data_type {
                                return Err(Error::Corrupt("column manifest type mismatch".into()));
                            }
                            vals.push(v);
                        }
                    } else {
                        let mut reader = Cmd3RawColumnReader {
                            source: &mut source,
                            meta,
                        };
                        for &row in selected {
                            let (dt, v) =
                                ColumnVector::decode_single_value_from_reader_hinted_with_scratch(
                                    &mut reader,
                                    cmd3.rows,
                                    row,
                                    hint,
                                    &mut scratch.codec_scratch,
                                )?;
                            if dt != meta.data_type {
                                return Err(Error::Corrupt("column manifest type mismatch".into()));
                            }
                            vals.push(v);
                        }
                    }
                    out.push((idx, ColumnVector::from_values(meta.data_type, &vals)?));
                }
            }
            out.sort_by_key(|&(idx, _)| idx);
            return Ok(out);
        }

        let mut scratch_stored = Vec::new();
        let mut raw_buf = Vec::new();
        if chunk_cache.is_none() && store.verifies_page_checksums() {
            for (idx, meta) in cmd3.columns.iter().enumerate() {
                if !missing_mask[idx] {
                    continue;
                }
                let col = Self::with_cmd3_column_raw_zero_copy(
                    self.anchor,
                    store,
                    cmd3,
                    meta,
                    &mut scratch_stored,
                    &mut raw_buf,
                    verify_crc,
                    |raw_slice| {
                        ColumnVector::decode_selected_from_raw(raw_slice, cmd3.rows, selected)
                    },
                )?;
                if col.data_type() != meta.data_type {
                    return Err(Error::Corrupt("column manifest type mismatch".into()));
                }
                out.push((idx, col));
            }
            return Ok(out);
        }

        let mut local_storage = if chunk_cache.is_none() {
            Some(vec![None; cmd3.chunk_pages.len()])
        } else {
            None
        };
        let pages: &mut Vec<Option<Page>> = match chunk_cache {
            Some(cache) => &mut cache.pages,
            None => local_storage.as_mut().expect("local chunk cache"),
        };
        self.fetch_cmd3_chunks(store, cmd3, missing_mask, pages)?;
        for (idx, meta) in cmd3.columns.iter().enumerate() {
            if !missing_mask[idx] {
                continue;
            }
            let raw_slice = Self::extract_cmd3_column_raw(
                cmd3,
                meta,
                pages,
                &mut scratch_stored,
                &mut raw_buf,
                verify_crc,
            )?;
            let col = ColumnVector::decode_selected_from_raw(raw_slice, cmd3.rows, selected)?;
            if col.data_type() != meta.data_type {
                return Err(Error::Corrupt("column manifest type mismatch".into()));
            }
            out.push((idx, col));
        }
        Ok(out)
    }

    fn load_cmd3_columns_cached(
        &self,
        store: &mut impl PageStore,
        cmd3: &Cmd3Manifest,
        retained: &[bool],
        direct_dictionary: bool,
        verify_crc: bool,
        chunk_cache: Option<&mut Cmd3ChunkCache>,
    ) -> Result<ColumnBatch> {
        let project = !retained.is_empty();
        if project && retained.len() != cmd3.columns.len() {
            return Err(Error::Invalid("projection column mask mismatch".into()));
        }
        if chunk_cache.is_none() && store.verifies_page_checksums() {
            let mut columns = Vec::with_capacity(cmd3.columns.len());
            let mut scratch_stored = Vec::new();
            let mut raw_buf = Vec::new();
            for (index, meta) in cmd3.columns.iter().enumerate() {
                if project && !retained[index] {
                    columns.push(ColumnVector::placeholder(meta.data_type, cmd3.rows));
                    continue;
                }
                let col = Self::with_cmd3_column_raw_zero_copy(
                    self.anchor,
                    store,
                    cmd3,
                    meta,
                    &mut scratch_stored,
                    &mut raw_buf,
                    verify_crc,
                    |raw_slice| {
                        ColumnVector::decode_column_with_mode(
                            raw_slice,
                            cmd3.rows,
                            !direct_dictionary,
                            direct_dictionary,
                        )
                    },
                )?;
                if col.data_type() != meta.data_type {
                    return Err(Error::Corrupt("column manifest type mismatch".into()));
                }
                columns.push(col);
            }
            return ColumnBatch::from_decoded_columns(columns, cmd3.rows);
        }
        let mut local_storage = if chunk_cache.is_none() {
            Some(vec![None; cmd3.chunk_pages.len()])
        } else {
            None
        };
        let pages: &mut Vec<Option<Page>> = match chunk_cache {
            Some(cache) => &mut cache.pages,
            None => local_storage.as_mut().expect("local chunk cache"),
        };
        self.fetch_cmd3_chunks(store, cmd3, retained, pages)?;
        let mut columns = Vec::with_capacity(cmd3.columns.len());
        let mut scratch_stored = Vec::new();
        let mut raw_buf = Vec::new();
        for (index, meta) in cmd3.columns.iter().enumerate() {
            if project && !retained[index] {
                columns.push(ColumnVector::placeholder(meta.data_type, cmd3.rows));
                continue;
            }
            let raw_slice = Self::extract_cmd3_column_raw(
                cmd3,
                meta,
                pages,
                &mut scratch_stored,
                &mut raw_buf,
                verify_crc,
            )?;
            let col = ColumnVector::decode_column_with_mode(
                raw_slice,
                cmd3.rows,
                !direct_dictionary,
                direct_dictionary,
            )?;
            if col.data_type() != meta.data_type {
                return Err(Error::Corrupt("column manifest type mismatch".into()));
            }
            columns.push(col);
        }
        ColumnBatch::from_decoded_columns(columns, cmd3.rows)
    }
    pub fn collect_pages(&self, store: &mut impl PageStore) -> Result<Vec<PageId>> {
        let manifest = store.read_page(self.anchor)?;
        if manifest.kind != COLUMN_MANIFEST_KIND {
            return Err(Error::Corrupt("not a column manifest".into()));
        }
        if manifest.payload.starts_with(b"CMD3") {
            let cmd3 = self.parse_cmd3_manifest(&manifest.payload)?;
            let mut pages = Vec::with_capacity(1 + cmd3.chunk_pages.len());
            pages.push(self.anchor);
            pages.extend_from_slice(&cmd3.chunk_pages);
            return Ok(pages);
        }
        let mut d = Decoder::new(&manifest.payload);
        let magic = d.take(4)?;
        let compressed = match magic {
            b"CMD1" => false,
            b"CMD2" => true,
            _ => return Err(Error::Corrupt("column manifest magic".into())),
        };
        if d.u64()? != self.table_id || self.table_id == 0 {
            return Err(Error::Corrupt("column manifest ownership or magic".into()));
        }
        let _rows = d.u32()? as usize;
        let _columns = d.u16()? as usize;
        if d.u16()? != 0 {
            return Err(Error::Corrupt("column manifest reserved bits".into()));
        }
        let len = d.u64()?;
        let mut id = d.u64()?;
        if compressed {
            let _ = d.take(COMPRESSION_HEADER_BYTES)?;
        }
        d.finish()?;
        let mut pages = vec![self.anchor];
        let mut seen = HashSet::new();
        while id != 0 {
            if !seen.insert(id) || seen.len() > (len as usize).div_ceil(CHUNK_BYTES) {
                return Err(Error::Corrupt("column chunk cycle or length".into()));
            }
            let page = store.read_page(id)?;
            if page.kind != COLUMN_DATA_KIND {
                return Err(Error::Corrupt("not a column data page".into()));
            }
            let mut d = Decoder::new(&page.payload);
            if d.take(4)? != b"CCD1"
                || d.u64()? != self.anchor
                || d.u32()? as usize != seen.len() - 1
            {
                return Err(Error::Corrupt("column chunk identity".into()));
            }
            pages.push(id);
            id = d.u64()?;
        }
        Ok(pages)
    }
    fn load_raw_payload_from_manifest(
        &self,
        manifest: &Page,
        store: &mut impl PageStore,
    ) -> Result<(usize, usize, Vec<u8>)> {
        let mut d = Decoder::new(&manifest.payload);
        let magic = d.take(4)?;
        let compressed = match magic {
            b"CMD1" => false,
            b"CMD2" => true,
            _ => return Err(Error::Corrupt("column manifest magic".into())),
        };
        if d.u64()? != self.table_id || self.table_id == 0 {
            return Err(Error::Corrupt("column manifest ownership or magic".into()));
        }
        let rows = d.u32()? as usize;
        let columns = d.u16()? as usize;
        if d.u16()? != 0 {
            return Err(Error::Corrupt("column manifest reserved bits".into()));
        }
        let len = d.u64()?;
        if len == 0
            || len > MAX_SEGMENT_BYTES as u64
            || rows > MAX_ANALYTICS_SEGMENT_ROWS
            || columns == 0
            || columns > 256
        {
            return Err(Error::Corrupt("column manifest dimensions".into()));
        }
        let mut id = d.u64()?;
        let compression = if compressed {
            if d.u16()? != COMPRESSION_VERSION || d.u8()? != LZ4_BLOCK_CODEC || d.u8()? != 0 {
                return Err(Error::Corrupt("column compression version or codec".into()));
            }
            let expanded_len = d.u64()?;
            let checksum = d.u32()?;
            // Validate before converting to usize, reading chunks or allocating
            // an output buffer. SEG1's header alone occupies ten bytes.
            if expanded_len < 10
                || expanded_len > MAX_SEGMENT_BYTES as u64
                || len + COMPRESSION_HEADER_BYTES as u64 >= expanded_len
            {
                return Err(Error::Corrupt("column decompression length budget".into()));
            }
            Some((expanded_len as usize, checksum))
        } else {
            None
        };
        d.finish()?;
        let mut bytes = Vec::with_capacity(len as usize);
        let mut seen = HashSet::new();
        while id != 0 {
            if !seen.insert(id) || seen.len() > (len as usize).div_ceil(CHUNK_BYTES) {
                return Err(Error::Corrupt("column chunk cycle or length".into()));
            }
            let page = store.read_page(id)?;
            if page.kind != COLUMN_DATA_KIND {
                return Err(Error::Corrupt("not a column data page".into()));
            }
            let mut d = Decoder::new(&page.payload);
            if d.take(4)? != b"CCD1"
                || d.u64()? != self.anchor
                || d.u32()? as usize != seen.len() - 1
            {
                return Err(Error::Corrupt("column chunk identity".into()));
            }
            id = d.u64()?;
            let chunk_len = d.u16()? as usize;
            if d.u16()? != 0
                || chunk_len == 0
                || chunk_len > CHUNK_BYTES
                || (id != 0 && chunk_len != CHUNK_BYTES)
            {
                return Err(Error::Corrupt(
                    "column chunk length or reserved bits".into(),
                ));
            }
            if bytes.len() + chunk_len > len as usize {
                return Err(Error::Corrupt(
                    "column segment exceeds declared length".into(),
                ));
            }
            bytes.extend_from_slice(d.take(chunk_len)?);
            d.finish()?;
        }
        if bytes.len() as u64 != len {
            return Err(Error::Corrupt("truncated column segment".into()));
        }
        let bytes = if let Some((expanded_len, checksum)) = compression {
            let mut expanded = vec![0u8; expanded_len];
            let actual = lz4_flex::block::decompress_into(&bytes, &mut expanded)
                .map_err(|_| Error::Corrupt("invalid LZ4 column block".into()))?;
            if actual != expanded_len || crc32c(&expanded) != checksum {
                return Err(Error::Corrupt("column expanded length or checksum".into()));
            }
            expanded
        } else {
            bytes
        };
        Ok((rows, columns, bytes))
    }
}

#[inline]
fn encode_cmd3_subblock_header(subblock_bytes: usize, block_count: usize) -> Result<u16> {
    let code: u16 = match subblock_bytes {
        CMD3_SUBBLOCK_BYTES => 0,
        CMD3_SUBBLOCK_4K => 1,
        CMD3_SUBBLOCK_2K => 2,
        CMD3_SUBBLOCK_1K => 3,
        _ => return Err(Error::Invalid("unsupported CMD3 subblock size".into())),
    };
    let count = u16::try_from(block_count)
        .ok()
        .filter(|&n| n > 0 && n <= 0x3fff)
        .ok_or_else(|| Error::Invalid("CMD3 subblock count out of bounds".into()))?;
    Ok((code << 14) | count)
}

#[inline]
fn decode_cmd3_subblock_header(hdr: u16, raw_len: usize) -> Result<(usize, usize)> {
    let size_code = hdr >> 14;
    let block_count = usize::from(hdr & 0x3fff);
    let subblock_bytes = match size_code {
        0 => CMD3_SUBBLOCK_BYTES,
        1 => CMD3_SUBBLOCK_4K,
        2 => CMD3_SUBBLOCK_2K,
        _ => CMD3_SUBBLOCK_1K,
    };
    if block_count == 0
        || raw_len <= subblock_bytes
        || block_count != raw_len.div_ceil(subblock_bytes)
    {
        return Err(Error::Corrupt("invalid CMD3 subblock header".into()));
    }
    Ok((subblock_bytes, block_count))
}

fn compress_cmd3_subblocks(
    raw: &[u8],
    subblock_bytes: usize,
    lz4_table: &mut lz4_flex::block::CompressTable,
    lz4_scratch: &mut [u8],
) -> Option<Vec<u8>> {
    let block_count = raw.len().div_ceil(subblock_bytes);
    let header_u16 = encode_cmd3_subblock_header(subblock_bytes, block_count).ok()?;
    let header_len = 2 + block_count * 2;
    let mut out = Vec::with_capacity(raw.len());
    out.resize(header_len, 0);
    out[..2].copy_from_slice(&header_u16.to_le_bytes());
    let mut any_compressed = false;
    for (b, chunk) in raw.chunks(subblock_bytes).enumerate() {
        let compressed_len = (chunk.len() >= 128)
            .then(|| lz4_flex::block::compress_into_with_table(chunk, lz4_scratch, lz4_table).ok())
            .flatten();
        let stored: &[u8] = match compressed_len
            .filter(|&clen| clen > 0 && clen * 100 <= chunk.len() * 88 && clen + 8 < chunk.len())
        {
            Some(clen) => {
                any_compressed = true;
                &lz4_scratch[..clen]
            }
            None => chunk,
        };
        let entry_off = 2 + b * 2;
        out[entry_off..entry_off + 2].copy_from_slice(&(stored.len() as u16).to_le_bytes());
        out.extend_from_slice(stored);
        if out.len() + 16 >= raw.len() {
            return None;
        }
    }
    if any_compressed && out.len() + 16 < raw.len() {
        Some(out)
    } else {
        None
    }
}

fn parse_cmd3_col_entry(d: &mut Decoder<'_>, total_stored_len: usize) -> Result<Cmd3ColumnMeta> {
    let data_type = DataType::from_tag(d.u8()?)?;
    let flags = d.u8()?;
    let reserved = d.u16()?;
    let raw_len = d.u32()? as usize;
    let stored_len = d.u32()? as usize;
    let stored_offset = d.u32()? as usize;
    let crc = d.u32()?;
    let codec_hint = match reserved {
        0 => None,
        v if (v & !0x01ff) == 0 && (v & 0x0100) != 0 && ((v & 0x7f) <= 12) => {
            Some((v & 0xff) as u8)
        }
        _ => return Err(Error::Corrupt("invalid CMD3 column entry".into())),
    };
    if !matches!(
        flags,
        CMD3_COL_FLAG_RAW | CMD3_COL_FLAG_LZ4 | CMD3_COL_FLAG_LZ4_BLOCKS
    ) || !(2..=MAX_SEGMENT_BYTES).contains(&raw_len)
        || stored_len == 0
        || (flags == CMD3_COL_FLAG_RAW && stored_len != raw_len)
        || (flags == CMD3_COL_FLAG_LZ4 && stored_len >= raw_len)
        || (flags == CMD3_COL_FLAG_LZ4_BLOCKS
            && (raw_len <= CMD3_SUBBLOCK_1K || stored_len >= raw_len))
    {
        return Err(Error::Corrupt("invalid CMD3 column entry".into()));
    }
    let _end = stored_offset
        .checked_add(stored_len)
        .filter(|n| *n <= total_stored_len)
        .ok_or_else(|| Error::Corrupt("CMD3 column exceeds segment size".into()))?;
    Ok(Cmd3ColumnMeta {
        data_type,
        flags,
        codec_hint,
        raw_len,
        stored_len,
        stored_offset,
        crc32c: crc,
    })
}

fn validate_cmd3_spans(spans: &mut [(usize, usize)], total_stored_len: usize) -> Result<()> {
    spans.sort_unstable();
    let mut cursor = 0usize;
    for &(offset, len) in spans.iter() {
        if offset != cursor {
            return Err(Error::Corrupt("invalid CMD3 column entry".into()));
        }
        cursor += len;
    }
    if cursor != total_stored_len {
        return Err(Error::Corrupt("CMD3 trailing stored payload".into()));
    }
    Ok(())
}

fn parse_cmd3_chunk_pages_into(d: &mut Decoder<'_>, out: &mut [PageId]) -> Result<()> {
    let chunk_count = out.len();
    let mut monotonic = true;
    let mut prev_id = 1u64;
    for slot in out.iter_mut() {
        let id = d.u64()?;
        if id < 2 {
            return Err(Error::Corrupt(
                "CMD3 duplicate or invalid chunk page".into(),
            ));
        }
        if id <= prev_id {
            monotonic = false;
        }
        prev_id = id;
        *slot = id;
    }
    if !monotonic {
        if chunk_count <= 64 {
            let mut sorted = [0u64; 64];
            sorted[..chunk_count].copy_from_slice(out);
            sorted[..chunk_count].sort_unstable();
            if sorted[..chunk_count].windows(2).any(|w| w[0] == w[1]) {
                return Err(Error::Corrupt(
                    "CMD3 duplicate or invalid chunk page".into(),
                ));
            }
        } else {
            let mut seen = HashSet::with_capacity(chunk_count);
            for &id in out.iter() {
                if !seen.insert(id) {
                    return Err(Error::Corrupt(
                        "CMD3 duplicate or invalid chunk page".into(),
                    ));
                }
            }
        }
    }
    Ok(())
}

#[inline]
fn subblock_expected_raw(
    raw_len: usize,
    block_idx: usize,
    block_count: usize,
    subblock_bytes: usize,
) -> usize {
    if block_idx + 1 < block_count {
        subblock_bytes
    } else {
        raw_len - block_idx * subblock_bytes
    }
}

enum SmallList<T: Copy, const N: usize> {
    Stack { buf: [T; N], len: usize },
    Heap(Vec<T>),
}

impl<T: Copy, const N: usize> std::ops::Deref for SmallList<T, N> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        match self {
            Self::Stack { buf, len } => &buf[..*len],
            Self::Heap(v) => v,
        }
    }
}

fn parse_cmd3_subblock_table_small(
    lens_bytes: &[u8],
    raw_len: usize,
    stored_offset: usize,
    stored_len: usize,
    block_count: usize,
    subblock_bytes: usize,
) -> Result<(SmallList<u32, 256>, SmallList<u16, 256>)> {
    let header_len = 2 + block_count * 2;
    let mut stack_offs = [0u32; 256];
    let mut stack_lens = [0u16; 256];
    let mut heap_offs = if block_count > 256 {
        Vec::with_capacity(block_count)
    } else {
        Vec::new()
    };
    let mut heap_lens = if block_count > 256 {
        Vec::with_capacity(block_count)
    } else {
        Vec::new()
    };
    let mut cursor = header_len;
    for (b, chunk) in lens_bytes.as_chunks::<2>().0.iter().enumerate() {
        let slen = u16::from_le_bytes(*chunk) as usize;
        let expected_raw = subblock_expected_raw(raw_len, b, block_count, subblock_bytes);
        if slen == 0 || slen > expected_raw || cursor + slen > stored_len {
            return Err(Error::Corrupt("invalid CMD3 subblock entry".into()));
        }
        let abs_off = (stored_offset + cursor) as u32;
        if block_count <= 256 {
            stack_offs[b] = abs_off;
            stack_lens[b] = slen as u16;
        } else {
            heap_offs.push(abs_off);
            heap_lens.push(slen as u16);
        }
        cursor += slen;
    }
    if cursor != stored_len {
        return Err(Error::Corrupt("trailing CMD3 subblock bytes".into()));
    }
    if block_count <= 256 {
        Ok((
            SmallList::Stack {
                buf: stack_offs,
                len: block_count,
            },
            SmallList::Stack {
                buf: stack_lens,
                len: block_count,
            },
        ))
    } else {
        Ok((SmallList::Heap(heap_offs), SmallList::Heap(heap_lens)))
    }
}

fn decompress_cmd3_subblocks(
    stored_slice: &[u8],
    raw_len: usize,
    raw_buf: &mut Vec<u8>,
) -> Result<()> {
    if stored_slice.len() < 2 {
        return Err(Error::Corrupt("truncated CMD3 subblock header".into()));
    }
    let header_u16 = u16::from_le_bytes(stored_slice[..2].try_into().expect("2B block_count"));
    let (subblock_bytes, block_count) = decode_cmd3_subblock_header(header_u16, raw_len)?;
    let header_len = 2 + block_count * 2;
    if stored_slice.len() < header_len {
        return Err(Error::Corrupt("truncated CMD3 subblock header".into()));
    }
    let (stored_offsets, stored_lens) = parse_cmd3_subblock_table_small(
        &stored_slice[2..header_len],
        raw_len,
        0,
        stored_slice.len(),
        block_count,
        subblock_bytes,
    )?;
    raw_buf.resize(raw_len, 0);
    let mut dst_off = 0usize;
    for (b, (&src_off, &slen_u16)) in stored_offsets.iter().zip(stored_lens.iter()).enumerate() {
        let src_off = src_off as usize;
        let slen = slen_u16 as usize;
        let expected_raw = subblock_expected_raw(raw_len, b, block_count, subblock_bytes);
        let src = &stored_slice[src_off..src_off + slen];
        let dst = &mut raw_buf[dst_off..dst_off + expected_raw];
        if slen == expected_raw {
            dst.copy_from_slice(src);
        } else {
            let actual = lz4_flex::block::decompress_into(src, dst)
                .map_err(|_| Error::Corrupt("invalid LZ4 column subblock".into()))?;
            if actual != expected_raw {
                return Err(Error::Corrupt(
                    "CMD3 subblock expanded length mismatch".into(),
                ));
            }
        }
        dst_off += expected_raw;
    }
    Ok(())
}

fn validate_cmd3_chunk_payload(
    anchor: PageId,
    chunk_idx: usize,
    chunk_count: usize,
    overflow_len: usize,
    expected_next: PageId,
    kind: u16,
    payload: &[u8],
) -> Result<&[u8]> {
    if kind != COLUMN_DATA_KIND {
        return Err(Error::Corrupt("not a column data page".into()));
    }
    let mut d = Decoder::new(payload);
    if d.take(4)? != b"CCD1" || d.u64()? != anchor || d.u32()? as usize != chunk_idx {
        return Err(Error::Corrupt("column chunk identity".into()));
    }
    if d.u64()? != expected_next {
        return Err(Error::Corrupt("column chunk chain mismatch".into()));
    }
    let chunk_len = d.u16()? as usize;
    let expected_len = if chunk_idx + 1 < chunk_count {
        CHUNK_BYTES
    } else {
        overflow_len - chunk_idx * CHUNK_BYTES
    };
    if d.u16()? != 0 || chunk_len != expected_len {
        return Err(Error::Corrupt(
            "column chunk length or reserved bits".into(),
        ));
    }
    let data = d.take(chunk_len)?;
    d.finish()?;
    Ok(data)
}

fn fetch_missing_cmd3_chunks(
    anchor: PageId,
    store: &mut impl PageStore,
    cmd3: &Cmd3Manifest,
    missing_indices: &[usize],
    pages: &mut [Option<Page>],
) -> Result<()> {
    let inline_len = cmd3.inline_data.len();
    let overflow_len = cmd3.total_stored_len - inline_len;
    let chunk_count = cmd3.chunk_pages.len();
    let missing_ids: Vec<PageId> = missing_indices
        .iter()
        .map(|&idx| cmd3.chunk_pages[idx])
        .collect();
    let fetched = store.read_pages_batch(&missing_ids)?;
    if fetched.len() != missing_indices.len() {
        return Err(Error::Corrupt("short batch chunk read".into()));
    }
    for (&chunk_idx, page) in missing_indices.iter().zip(fetched) {
        let expected_next = cmd3.chunk_pages.get(chunk_idx + 1).copied().unwrap_or(0);
        validate_cmd3_chunk_payload(
            anchor,
            chunk_idx,
            chunk_count,
            overflow_len,
            expected_next,
            page.kind,
            &page.payload,
        )?;
        pages[chunk_idx] = Some(page);
    }
    Ok(())
}

trait StoredRangeSource {
    fn read_stored_range(
        &mut self,
        seg_offset: usize,
        dst: &mut [u8],
        cache_miss: bool,
    ) -> Result<()>;
    fn with_stored_slice<R>(
        &mut self,
        seg_offset: usize,
        len: usize,
        cache_miss: bool,
        scratch: &mut Vec<u8>,
        f: impl FnOnce(&[u8]) -> Result<R>,
    ) -> Result<R>;
}

struct InlineSliceSource<'a> {
    inline: &'a [u8],
}

impl StoredRangeSource for InlineSliceSource<'_> {
    fn read_stored_range(
        &mut self,
        seg_offset: usize,
        dst: &mut [u8],
        _cache_miss: bool,
    ) -> Result<()> {
        let end = seg_offset
            .checked_add(dst.len())
            .filter(|&e| e <= self.inline.len())
            .ok_or_else(|| Error::Corrupt("CMD3 read out of bounds".into()))?;
        dst.copy_from_slice(&self.inline[seg_offset..end]);
        Ok(())
    }
    fn with_stored_slice<R>(
        &mut self,
        seg_offset: usize,
        len: usize,
        _cache_miss: bool,
        _scratch: &mut Vec<u8>,
        f: impl FnOnce(&[u8]) -> Result<R>,
    ) -> Result<R> {
        let end = seg_offset
            .checked_add(len)
            .filter(|&e| e <= self.inline.len())
            .ok_or_else(|| Error::Corrupt("CMD3 read out of bounds".into()))?;
        f(&self.inline[seg_offset..end])
    }
}

struct LazyPointChunkSource<'a, S: PageStore> {
    anchor: PageId,
    store: &'a mut S,
    total_stored_len: usize,
    inline_len: usize,
    cross_start: usize,
    cross_inline: &'a [u8],
    chunk_pages: &'a [PageId],
    cache_ids: &'a mut [usize; 4],
    cache_lens: &'a mut [usize; 4],
    cache_data: &'a mut [Vec<u8>; 4],
    cache_used: u8,
    next_evict: u8,
}

impl<'a, S: PageStore> LazyPointChunkSource<'a, S> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        anchor: PageId,
        store: &'a mut S,
        total_stored_len: usize,
        inline_len: usize,
        cross_start: usize,
        cross_inline: &'a [u8],
        chunk_pages: &'a [PageId],
        cache_ids: &'a mut [usize; 4],
        cache_lens: &'a mut [usize; 4],
        cache_data: &'a mut [Vec<u8>; 4],
    ) -> Self {
        Self {
            anchor,
            store,
            total_stored_len,
            inline_len,
            cross_start,
            cross_inline,
            chunk_pages,
            cache_ids,
            cache_lens,
            cache_data,
            cache_used: 0,
            next_evict: 0,
        }
    }
}

impl<S: PageStore> StoredRangeSource for LazyPointChunkSource<'_, S> {
    fn read_stored_range(
        &mut self,
        seg_offset: usize,
        dst: &mut [u8],
        cache_miss: bool,
    ) -> Result<()> {
        let len = dst.len();
        if len == 0 {
            return Ok(());
        }
        let end = seg_offset
            .checked_add(len)
            .filter(|&e| e <= self.total_stored_len)
            .ok_or_else(|| Error::Corrupt("CMD3 read out of bounds".into()))?;
        let mut written = 0usize;
        if seg_offset < self.inline_len {
            let take_end = end.min(self.inline_len);
            let n = take_end - seg_offset;
            let rel_s = seg_offset
                .checked_sub(self.cross_start)
                .ok_or_else(|| Error::Corrupt("CMD3 inline slice out of bounds".into()))?;
            dst[..n].copy_from_slice(&self.cross_inline[rel_s..rel_s + n]);
            written = n;
        }
        if end > self.inline_len {
            let overflow_len = self.total_stored_len - self.inline_len;
            let chunk_count = self.chunk_pages.len();
            let ov_start = seg_offset.saturating_sub(self.inline_len);
            let ov_end = end - self.inline_len;
            let start_chunk = ov_start / CHUNK_BYTES;
            let end_chunk = (ov_end - 1) / CHUNK_BYTES;
            for c_idx in start_chunk..=end_chunk {
                let chunk_start = c_idx * CHUNK_BYTES;
                let cached_slot =
                    (0..usize::from(self.cache_used)).find(|&slot| self.cache_ids[slot] == c_idx);
                if let Some(slot) = cached_slot {
                    let chunk_len = self.cache_lens[slot];
                    let data = &self.cache_data[slot];
                    let chunk_end = chunk_start + chunk_len;
                    let s = ov_start.max(chunk_start) - chunk_start;
                    let e = ov_end.min(chunk_end) - chunk_start;
                    let n = e - s;
                    dst[written..written + n].copy_from_slice(&data[s..e]);
                    written += n;
                    continue;
                }
                let expected_next = self.chunk_pages.get(c_idx + 1).copied().unwrap_or(0);
                let chunk_page_id = self.chunk_pages[c_idx];
                let cache_slot = if cache_miss {
                    if self.cache_used < 4 {
                        let s = usize::from(self.cache_used);
                        self.cache_used += 1;
                        Some(s)
                    } else {
                        let s = usize::from(self.next_evict);
                        self.next_evict = (self.next_evict + 1) & 3;
                        Some(s)
                    }
                } else {
                    None
                };
                let anchor = self.anchor;
                let dst_slice = &mut dst[written..];
                let cache_ids = &mut *self.cache_ids;
                let cache_lens = &mut *self.cache_lens;
                let cache_data = &mut *self.cache_data;
                let copied = self.store.with_point_page(chunk_page_id, |kind, payload| {
                    let chunk_data = validate_cmd3_chunk_payload(
                        anchor,
                        c_idx,
                        chunk_count,
                        overflow_len,
                        expected_next,
                        kind,
                        payload,
                    )?;
                    let chunk_len = chunk_data.len();
                    let chunk_end = chunk_start + chunk_len;
                    let s = ov_start.max(chunk_start) - chunk_start;
                    let e = ov_end.min(chunk_end) - chunk_start;
                    let n = e - s;
                    dst_slice[..n].copy_from_slice(&chunk_data[s..e]);
                    if let Some(slot) = cache_slot {
                        cache_ids[slot] = c_idx;
                        cache_lens[slot] = chunk_len;
                        if cache_data[slot].len() != CHUNK_BYTES {
                            cache_data[slot].resize(CHUNK_BYTES, 0);
                        }
                        cache_data[slot][..chunk_len].copy_from_slice(chunk_data);
                    }
                    Ok(n)
                })?;
                written += copied;
            }
        }
        debug_assert_eq!(written, len);
        Ok(())
    }
    fn with_stored_slice<R>(
        &mut self,
        seg_offset: usize,
        len: usize,
        cache_miss: bool,
        scratch: &mut Vec<u8>,
        f: impl FnOnce(&[u8]) -> Result<R>,
    ) -> Result<R> {
        if len == 0 {
            return f(&[]);
        }
        let end = seg_offset
            .checked_add(len)
            .filter(|&e| e <= self.total_stored_len)
            .ok_or_else(|| Error::Corrupt("CMD3 read out of bounds".into()))?;
        if end <= self.inline_len {
            let rel_s = seg_offset
                .checked_sub(self.cross_start)
                .ok_or_else(|| Error::Corrupt("CMD3 inline slice out of bounds".into()))?;
            return f(&self.cross_inline[rel_s..rel_s + len]);
        }
        if seg_offset >= self.inline_len {
            let overflow_len = self.total_stored_len - self.inline_len;
            let chunk_count = self.chunk_pages.len();
            let ov_start = seg_offset - self.inline_len;
            let ov_end = end - self.inline_len;
            let start_chunk = ov_start / CHUNK_BYTES;
            let end_chunk = (ov_end - 1) / CHUNK_BYTES;
            if start_chunk == end_chunk {
                let c_idx = start_chunk;
                let chunk_start = c_idx * CHUNK_BYTES;
                let s = ov_start - chunk_start;
                let e = ov_end - chunk_start;
                if let Some(slot) =
                    (0..usize::from(self.cache_used)).find(|&slot| self.cache_ids[slot] == c_idx)
                {
                    if e > self.cache_lens[slot] {
                        return Err(Error::Corrupt("CMD3 read out of bounds".into()));
                    }
                    return f(&self.cache_data[slot][s..e]);
                }
                let expected_next = self.chunk_pages.get(c_idx + 1).copied().unwrap_or(0);
                let chunk_page_id = self.chunk_pages[c_idx];
                let cache_slot = if cache_miss {
                    if self.cache_used < 4 {
                        let slot = usize::from(self.cache_used);
                        self.cache_used += 1;
                        Some(slot)
                    } else {
                        let slot = usize::from(self.next_evict);
                        self.next_evict = (self.next_evict + 1) & 3;
                        Some(slot)
                    }
                } else {
                    None
                };
                let anchor = self.anchor;
                let cache_ids = &mut *self.cache_ids;
                let cache_lens = &mut *self.cache_lens;
                let cache_data = &mut *self.cache_data;
                return self.store.with_point_page(chunk_page_id, |kind, payload| {
                    let chunk_data = validate_cmd3_chunk_payload(
                        anchor,
                        c_idx,
                        chunk_count,
                        overflow_len,
                        expected_next,
                        kind,
                        payload,
                    )?;
                    let chunk_len = chunk_data.len();
                    if e > chunk_len {
                        return Err(Error::Corrupt("CMD3 read out of bounds".into()));
                    }
                    if let Some(slot) = cache_slot {
                        cache_ids[slot] = c_idx;
                        cache_lens[slot] = chunk_len;
                        if cache_data[slot].len() != CHUNK_BYTES {
                            cache_data[slot].resize(CHUNK_BYTES, 0);
                        }
                        cache_data[slot][..chunk_len].copy_from_slice(chunk_data);
                    }
                    f(&chunk_data[s..e])
                });
            }
        }
        scratch.resize(len, 0);
        self.read_stored_range(seg_offset, &mut scratch[..len], cache_miss)?;
        f(&scratch[..len])
    }
}

struct Cmd3RawColumnReader<'s, S: StoredRangeSource> {
    source: &'s mut S,
    meta: &'s Cmd3ColumnMeta,
}

impl<'s, S: StoredRangeSource> RawColumnReader for Cmd3RawColumnReader<'s, S> {
    #[inline]
    fn len(&self) -> usize {
        self.meta.raw_len
    }
    fn read_range(&mut self, offset: usize, dst: &mut [u8]) -> Result<()> {
        if offset
            .checked_add(dst.len())
            .is_none_or(|e| e > self.meta.raw_len)
        {
            return Err(Error::Corrupt("CMD3 column read out of bounds".into()));
        }
        self.source
            .read_stored_range(self.meta.stored_offset + offset, dst, false)
    }
    fn with_range<T>(
        &mut self,
        offset: usize,
        len: usize,
        scratch: &mut Vec<u8>,
        f: impl FnOnce(&[u8]) -> Result<T>,
    ) -> Result<T> {
        if offset
            .checked_add(len)
            .is_none_or(|e| e > self.meta.raw_len)
        {
            return Err(Error::Corrupt("CMD3 column read out of bounds".into()));
        }
        self.source
            .with_stored_slice(self.meta.stored_offset + offset, len, false, scratch, f)
    }
}

struct Cmd3BlocksColumnReader<'s, S: StoredRangeSource> {
    source: &'s mut S,
    raw_len: usize,
    subblock_bytes: usize,
    stored_offsets: SmallList<u32, 256>,
    stored_lens: SmallList<u16, 256>,
    buf0: &'s mut [u8],
    buf0_loaded: bool,
    active_buf: &'s mut [u8],
    active_block: Option<usize>,
    compressed_scratch: &'s mut Vec<u8>,
}

impl<'s, S: StoredRangeSource> Cmd3BlocksColumnReader<'s, S> {
    fn new(
        source: &'s mut S,
        meta: &Cmd3ColumnMeta,
        buf0: &'s mut [u8],
        active_buf: &'s mut [u8],
        compressed_scratch: &'s mut Vec<u8>,
    ) -> Result<Self> {
        let mut hdr_pair = [0u8; 2];
        source.read_stored_range(meta.stored_offset, &mut hdr_pair, true)?;
        let header_u16 = u16::from_le_bytes(hdr_pair);
        let (subblock_bytes, block_count) = decode_cmd3_subblock_header(header_u16, meta.raw_len)?;
        let header_len = 2 + block_count * 2;
        if meta.stored_len < header_len {
            return Err(Error::Corrupt("truncated CMD3 subblock header".into()));
        }
        let mut stack_hdr = [0u8; 256 * 2];
        let mut heap_hdr = Vec::new();
        let table_bytes: &mut [u8] = if block_count <= 256 {
            &mut stack_hdr[..block_count * 2]
        } else {
            heap_hdr.resize(block_count * 2, 0);
            &mut heap_hdr
        };
        source.read_stored_range(meta.stored_offset + 2, table_bytes, true)?;
        let (stored_offsets, stored_lens) = parse_cmd3_subblock_table_small(
            table_bytes,
            meta.raw_len,
            meta.stored_offset,
            meta.stored_len,
            block_count,
            subblock_bytes,
        )?;
        Ok(Self {
            source,
            raw_len: meta.raw_len,
            subblock_bytes,
            stored_offsets,
            stored_lens,
            buf0,
            buf0_loaded: false,
            active_buf,
            active_block: None,
            compressed_scratch,
        })
    }

    fn ensure_subblock_loaded(&mut self, b: usize, expected_raw: usize) -> Result<()> {
        let slen = self.stored_lens[b] as usize;
        if b == 0 {
            if !self.buf0_loaded {
                let buf0 = &mut *self.buf0;
                self.source.with_stored_slice(
                    self.stored_offsets[0] as usize,
                    slen,
                    true,
                    self.compressed_scratch,
                    |src| {
                        let actual =
                            lz4_flex::block::decompress_into(src, &mut buf0[..expected_raw])
                                .map_err(|_| {
                                    Error::Corrupt("invalid LZ4 column subblock".into())
                                })?;
                        if actual != expected_raw {
                            return Err(Error::Corrupt(
                                "CMD3 subblock expanded length mismatch".into(),
                            ));
                        }
                        Ok(())
                    },
                )?;
                self.buf0_loaded = true;
            }
        } else if self.active_block != Some(b) {
            let active_buf = &mut *self.active_buf;
            self.source.with_stored_slice(
                self.stored_offsets[b] as usize,
                slen,
                true,
                self.compressed_scratch,
                |src| {
                    let actual =
                        lz4_flex::block::decompress_into(src, &mut active_buf[..expected_raw])
                            .map_err(|_| Error::Corrupt("invalid LZ4 column subblock".into()))?;
                    if actual != expected_raw {
                        return Err(Error::Corrupt(
                            "CMD3 subblock expanded length mismatch".into(),
                        ));
                    }
                    Ok(())
                },
            )?;
            self.active_block = Some(b);
        }
        Ok(())
    }
}

impl<'s, S: StoredRangeSource> RawColumnReader for Cmd3BlocksColumnReader<'s, S> {
    #[inline]
    fn len(&self) -> usize {
        self.raw_len
    }
    fn read_range(&mut self, offset: usize, dst: &mut [u8]) -> Result<()> {
        if dst.is_empty() {
            return Ok(());
        }
        let end = offset
            .checked_add(dst.len())
            .filter(|&e| e <= self.raw_len)
            .ok_or_else(|| Error::Corrupt("CMD3 subblock read out of bounds".into()))?;
        let block_count = self.stored_lens.len();
        let sb = self.subblock_bytes;
        let start_block = offset / sb;
        let end_block = (end - 1) / sb;
        let mut written = 0usize;
        for b in start_block..=end_block {
            let block_raw_start = b * sb;
            let expected_raw = subblock_expected_raw(self.raw_len, b, block_count, sb);
            let in_start = offset.max(block_raw_start) - block_raw_start;
            let in_end = end.min(block_raw_start + expected_raw) - block_raw_start;
            let n = in_end - in_start;
            let slen = self.stored_lens[b] as usize;
            if slen == expected_raw {
                self.source.read_stored_range(
                    self.stored_offsets[b] as usize + in_start,
                    &mut dst[written..written + n],
                    false,
                )?;
            } else if b == 0 {
                self.ensure_subblock_loaded(0, expected_raw)?;
                dst[written..written + n].copy_from_slice(&self.buf0[in_start..in_end]);
            } else {
                self.ensure_subblock_loaded(b, expected_raw)?;
                dst[written..written + n].copy_from_slice(&self.active_buf[in_start..in_end]);
            }
            written += n;
        }
        debug_assert_eq!(written, dst.len());
        Ok(())
    }
    fn with_range<T>(
        &mut self,
        offset: usize,
        len: usize,
        scratch: &mut Vec<u8>,
        f: impl FnOnce(&[u8]) -> Result<T>,
    ) -> Result<T> {
        if len == 0 {
            return f(&[]);
        }
        let end = offset
            .checked_add(len)
            .filter(|&e| e <= self.raw_len)
            .ok_or_else(|| Error::Corrupt("CMD3 subblock read out of bounds".into()))?;
        let block_count = self.stored_lens.len();
        let sb = self.subblock_bytes;
        let start_block = offset / sb;
        let end_block = (end - 1) / sb;
        if start_block == end_block {
            let expected_raw = subblock_expected_raw(self.raw_len, start_block, block_count, sb);
            let slen = self.stored_lens[start_block] as usize;
            let block_raw_start = start_block * sb;
            let in_start = offset - block_raw_start;
            let in_end = end - block_raw_start;
            if slen == expected_raw {
                return self.source.with_stored_slice(
                    self.stored_offsets[start_block] as usize + in_start,
                    len,
                    false,
                    scratch,
                    f,
                );
            }
            self.ensure_subblock_loaded(start_block, expected_raw)?;
            return if start_block == 0 {
                f(&self.buf0[in_start..in_end])
            } else {
                f(&self.active_buf[in_start..in_end])
            };
        }
        scratch.resize(len, 0);
        self.read_range(offset, scratch)?;
        f(scratch.as_slice())
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_cmd3_column_from_source<S: StoredRangeSource>(
    source: &mut S,
    meta: &Cmd3ColumnMeta,
    rows: usize,
    row_idx: usize,
    compressed_scratch: &mut Vec<u8>,
    raw_buf: &mut Vec<u8>,
    buf0: &mut [u8],
    active_buf: &mut [u8],
    codec_scratch: &mut Vec<u8>,
) -> Result<(DataType, Value)> {
    let hint = meta.codec_hint.map(|c| (meta.data_type, c));
    if meta.flags == CMD3_COL_FLAG_LZ4_BLOCKS {
        let mut reader =
            Cmd3BlocksColumnReader::new(source, meta, buf0, active_buf, compressed_scratch)?;
        ColumnVector::decode_single_value_from_reader_hinted_with_scratch(
            &mut reader,
            rows,
            row_idx,
            hint,
            codec_scratch,
        )
    } else if meta.flags == CMD3_COL_FLAG_RAW {
        let mut reader = Cmd3RawColumnReader { source, meta };
        ColumnVector::decode_single_value_from_reader_hinted_with_scratch(
            &mut reader,
            rows,
            row_idx,
            hint,
            codec_scratch,
        )
    } else {
        raw_buf.resize(meta.raw_len, 0);
        let raw_len = meta.raw_len;
        source.with_stored_slice(
            meta.stored_offset,
            meta.stored_len,
            true,
            compressed_scratch,
            |src| {
                let actual = lz4_flex::block::decompress_into(src, raw_buf)
                    .map_err(|_| Error::Corrupt("invalid LZ4 column block".into()))?;
                if actual != raw_len {
                    return Err(Error::Corrupt("column expanded length mismatch".into()));
                }
                Ok(())
            },
        )?;
        ColumnVector::decode_single_value_hinted_with_scratch(
            &raw_buf[..meta.raw_len],
            rows,
            row_idx,
            hint,
            codec_scratch,
        )
    }
}

/// Raw LZ4 block compression (no size prefix) for Parquet `LZ4_RAW`.
pub fn lz4_raw_compress(input: &[u8]) -> Vec<u8> {
    lz4_flex::block::compress(input)
}

/// Raw LZ4 block decompression (bounded by exact expected uncompressed byte length) for Parquet `LZ4_RAW`.
pub fn lz4_raw_decompress(input: &[u8], expected_len: usize) -> Result<Vec<u8>> {
    let mut out = vec![0u8; expected_len];
    let actual = lz4_flex::block::decompress_into(input, &mut out)
        .map_err(|_| Error::Corrupt("invalid LZ4_RAW block".into()))?;
    if actual != expected_len {
        return Err(Error::Corrupt("LZ4_RAW expanded length mismatch".into()));
    }
    Ok(out)
}
