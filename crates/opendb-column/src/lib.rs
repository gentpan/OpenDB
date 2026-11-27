//! Immutable, bounded column segments. Not an automatic HTAP conversion layer.
mod codec;
mod snapshot;
#[cfg(test)]
mod tests;
pub use codec::{ColumnBatch, ColumnVector, MAX_BATCH_ROWS, MAX_SEGMENT_BYTES, RowBatchBuilder};
use opendb_common::{Decoder, Error, PageId, Result, crc32c};
use opendb_storage::{MAX_PAYLOAD, Page, PageStore};
pub use snapshot::{ColumnSnapshot, SNAPSHOT_MANIFEST_KIND, SegmentRef, SnapshotCursor};
use std::collections::HashSet;

pub const COLUMN_DATA_KIND: u16 = 6;
pub const COLUMN_MANIFEST_KIND: u16 = 7;
const CHUNK_HEADER: usize = 28;
const CHUNK_BYTES: usize = MAX_PAYLOAD - CHUNK_HEADER;
const COMPRESSION_HEADER_BYTES: usize = 16;
const COMPRESSION_VERSION: u16 = 1;
const LZ4_BLOCK_CODEC: u8 = 1;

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
    pub fn load(&self, store: &mut impl PageStore) -> Result<ColumnBatch> {
        let manifest = store.read_page(self.anchor)?;
        if manifest.kind != COLUMN_MANIFEST_KIND {
            return Err(Error::Corrupt("not a column manifest".into()));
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
        let rows = d.u32()? as usize;
        let columns = d.u16()? as usize;
        if d.u16()? != 0 {
            return Err(Error::Corrupt("column manifest reserved bits".into()));
        }
        let len = d.u64()?;
        if len == 0
            || len > MAX_SEGMENT_BYTES as u64
            || rows > MAX_BATCH_ROWS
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
        let batch = ColumnBatch::decode(&bytes)?;
        if batch.row_count() != rows || batch.columns().len() != columns {
            return Err(Error::Corrupt(
                "column manifest disagrees with segment".into(),
            ));
        }
        Ok(batch)
    }
}
