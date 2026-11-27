use super::*;
use opendb_common::{DataType, Value};
use std::collections::BTreeMap;

#[derive(Clone)]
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
    fn manifest(&mut self, segment: ColumnSegment) -> &mut Vec<u8> {
        &mut self.pages.get_mut(&segment.anchor).unwrap().payload
    }
}
impl PageStore for Memory {
    fn allocate_page(&mut self) -> Result<PageId> {
        let id = self.next;
        self.next += 1;
        Ok(id)
    }
    fn read_page(&mut self, id: PageId) -> Result<Page> {
        self.reads += 1;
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
fn blobs(values: Vec<Vec<u8>>) -> ColumnBatch {
    ColumnBatch::from_rows(
        &[DataType::Blob],
        &values
            .into_iter()
            .map(|b| vec![Value::Blob(b)])
            .collect::<Vec<_>>(),
    )
    .unwrap()
}
fn repeated_batch() -> ColumnBatch {
    blobs(vec![vec![42; 256]; 1024])
}
fn random_bytes(len: usize) -> Vec<u8> {
    let mut state = 0x1234_5678_9abc_def0u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}
fn assert_corrupt(result: Result<ColumnBatch>) {
    assert!(matches!(result, Err(Error::Corrupt(_))), "{result:?}");
}
// Construct persisted fixtures independently of create() so CMD1 compatibility
// and malformed SEG1 inside an otherwise valid LZ4 block are exercised.
fn fixture(store: &mut Memory, batch: &ColumnBatch, raw: &[u8], compressed: bool) -> ColumnSegment {
    let bytes = if compressed {
        lz4_flex::block::compress(raw)
    } else {
        raw.to_vec()
    };
    let anchor = store.allocate_page().unwrap();
    let ids = bytes
        .chunks(CHUNK_BYTES)
        .map(|_| store.allocate_page().unwrap())
        .collect::<Vec<_>>();
    for (index, chunk) in bytes.chunks(CHUNK_BYTES).enumerate() {
        let mut p = b"CCD1".to_vec();
        p.extend_from_slice(&anchor.to_le_bytes());
        p.extend_from_slice(&(index as u32).to_le_bytes());
        p.extend_from_slice(&ids.get(index + 1).copied().unwrap_or(0).to_le_bytes());
        p.extend_from_slice(&(chunk.len() as u16).to_le_bytes());
        p.extend_from_slice(&0u16.to_le_bytes());
        p.extend_from_slice(chunk);
        store
            .write_page(&Page::new(ids[index], COLUMN_DATA_KIND, p).unwrap())
            .unwrap();
    }
    let mut p = if compressed { b"CMD2" } else { b"CMD1" }.to_vec();
    p.extend_from_slice(&1u64.to_le_bytes());
    p.extend_from_slice(&(batch.row_count() as u32).to_le_bytes());
    p.extend_from_slice(&(batch.columns().len() as u16).to_le_bytes());
    p.extend_from_slice(&0u16.to_le_bytes());
    p.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    p.extend_from_slice(&ids[0].to_le_bytes());
    if compressed {
        p.extend_from_slice(&1u16.to_le_bytes());
        p.extend_from_slice(&[1, 0]);
        p.extend_from_slice(&(raw.len() as u64).to_le_bytes());
        p.extend_from_slice(&crc32c(raw).to_le_bytes());
    }
    store
        .write_page(&Page::new(anchor, COLUMN_MANIFEST_KIND, p).unwrap())
        .unwrap();
    ColumnSegment {
        anchor,
        table_id: 1,
    }
}

#[test]
fn lz4_reduces_physical_pages_and_roundtrips_all_types() {
    let rows = (0..1024)
        .map(|i| {
            vec![
                Value::Integer(i),
                Value::Boolean(i % 2 == 0),
                Value::Float(i as f64 / 2.0),
                if i % 7 == 0 {
                    Value::Null
                } else {
                    Value::Text("country-US".into())
                },
                Value::Blob(vec![42; 256]),
            ]
        })
        .collect::<Vec<_>>();
    let batch = ColumnBatch::from_rows(
        &[
            DataType::Integer,
            DataType::Boolean,
            DataType::Float,
            DataType::Text,
            DataType::Blob,
        ],
        &rows,
    )
    .unwrap();
    let mut store = Memory::new();
    let segment = ColumnSegment::create(&mut store, 1, &batch).unwrap();
    let manifest = &store.pages[&segment.anchor].payload;
    assert_eq!(&manifest[..4], b"CMD2");
    assert_eq!(manifest.len(), 52);
    assert!(store.pages.len() < 1 + batch.encode().unwrap().len().div_ceil(CHUNK_BYTES));
    assert_eq!(segment.load(&mut store).unwrap(), batch);
}

#[test]
fn incompressible_and_empty_segments_keep_cmd1() {
    for batch in [
        blobs(vec![random_bytes(8192)]),
        blobs(vec![vec![42; 512]]),
        ColumnBatch::from_rows(&[DataType::Integer], &[]).unwrap(),
    ] {
        let mut store = Memory::new();
        let segment = ColumnSegment::create(&mut store, 1, &batch).unwrap();
        assert_eq!(&store.pages[&segment.anchor].payload[..4], b"CMD1");
        assert_eq!(segment.load(&mut store).unwrap(), batch);
    }
}

#[test]
fn old_uncompressed_multichunk_segment_remains_readable() {
    let batch = repeated_batch();
    let mut store = Memory::new();
    let segment = fixture(&mut store, &batch, &batch.encode().unwrap(), false);
    assert!(store.pages.len() > 2);
    assert_eq!(segment.load(&mut store).unwrap(), batch);
}

#[test]
fn compressed_multichunk_segment_preserves_chain_checks() {
    let batch = blobs(vec![random_bytes(8192); 32]);
    let mut store = Memory::new();
    let segment = ColumnSegment::create(&mut store, 1, &batch).unwrap();
    let manifest = &store.pages[&segment.anchor].payload;
    assert_eq!(&manifest[..4], b"CMD2");
    assert!(store.pages.len() > 2);
    assert_eq!(segment.load(&mut store).unwrap(), batch);
    let first = u64::from_le_bytes(manifest_field(&store, segment, 28, 8).try_into().unwrap());
    let second = u64::from_le_bytes(store.pages[&first].payload[16..24].try_into().unwrap());
    let mut damaged = store.clone();
    damaged.pages.get_mut(&second).unwrap().payload[16..24].copy_from_slice(&first.to_le_bytes());
    assert_corrupt(segment.load(&mut damaged));
    let mut damaged = store.clone();
    damaged.pages.get_mut(&second).unwrap().payload[12..16].copy_from_slice(&0u32.to_le_bytes());
    assert_corrupt(segment.load(&mut damaged));
    let mut damaged = store.clone();
    damaged.pages.remove(&second);
    assert_corrupt(segment.load(&mut damaged));
}
fn manifest_field(store: &Memory, segment: ColumnSegment, offset: usize, len: usize) -> &[u8] {
    &store.pages[&segment.anchor].payload[offset..offset + len]
}

#[test]
fn compression_metadata_rejects_bombs_and_unknown_formats_before_chunk_reads() {
    let mut store = Memory::new();
    let segment = ColumnSegment::create(&mut store, 1, &repeated_batch()).unwrap();
    let cases = [
        (36, 2u16.to_le_bytes().to_vec()),
        (38, vec![2]),
        (39, vec![1]),
        (18, vec![1]),
        (20, (MAX_SEGMENT_BYTES as u64 + 1).to_le_bytes().to_vec()),
        (20, 0u64.to_le_bytes().to_vec()),
        (40, (MAX_SEGMENT_BYTES as u64 + 1).to_le_bytes().to_vec()),
        (40, u64::MAX.to_le_bytes().to_vec()),
        (40, 0u64.to_le_bytes().to_vec()),
        (12, (MAX_BATCH_ROWS as u32 + 1).to_le_bytes().to_vec()),
        (16, 0u16.to_le_bytes().to_vec()),
    ];
    for (offset, bytes) in cases {
        let mut damaged = store.clone();
        damaged.manifest(segment)[offset..offset + bytes.len()].copy_from_slice(&bytes);
        assert_corrupt(segment.load(&mut damaged));
        assert_eq!(damaged.reads, 1, "metadata offset {offset}");
    }
}

#[test]
fn invalid_lz4_truncation_lengths_checksum_and_dimensions_are_rejected() {
    let batch = repeated_batch();
    let mut store = Memory::new();
    let segment = ColumnSegment::create(&mut store, 1, &batch).unwrap();
    let first = u64::from_le_bytes(manifest_field(&store, segment, 28, 8).try_into().unwrap());
    let expanded = batch.encode().unwrap().len() as u64;
    for n in [expanded - 1, expanded + 1] {
        let mut damaged = store.clone();
        damaged.manifest(segment)[40..48].copy_from_slice(&n.to_le_bytes());
        assert_corrupt(segment.load(&mut damaged));
    }
    let mut damaged = store.clone();
    damaged.manifest(segment)[48] ^= 1;
    assert_corrupt(segment.load(&mut damaged));
    let mut damaged = store.clone();
    damaged.manifest(segment)[12..16].copy_from_slice(&1u32.to_le_bytes());
    assert_corrupt(segment.load(&mut damaged));
    let mut damaged = store.clone();
    damaged.pages.get_mut(&first).unwrap().payload[CHUNK_HEADER..].fill(0);
    assert_corrupt(segment.load(&mut damaged));
    let mut damaged = store.clone();
    let page = damaged.pages.get_mut(&first).unwrap();
    page.payload.pop();
    assert_corrupt(segment.load(&mut damaged));
    let mut damaged = store.clone();
    damaged.manifest(segment).pop();
    assert_corrupt(segment.load(&mut damaged));
}

#[test]
fn valid_lz4_and_checksum_do_not_bypass_typed_segment_validation() {
    let batch = repeated_batch();
    let mut raw = batch.encode().unwrap();
    raw[14] = 255; // Invalid type in the first SEG1 column.
    let mut store = Memory::new();
    let segment = fixture(&mut store, &batch, &raw, true);
    assert_corrupt(segment.load(&mut store));
}

#[test]
fn lz4_reference_block_uses_standard_literals_matches_and_offsets() {
    // An independently written standard LZ4 block: 4 literals, an 8-byte
    // offset-4 match, then the mandatory five final literal bytes.
    let block = b"\x44abcd\x04\x00\x50efghi";
    let mut output = [0u8; 17];
    assert_eq!(
        lz4_flex::block::decompress_into(block, &mut output).unwrap(),
        17
    );
    assert_eq!(&output, b"abcdabcdabcdefghi");
}
