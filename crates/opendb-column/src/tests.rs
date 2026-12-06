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
        (
            12,
            (MAX_ANALYTICS_SEGMENT_ROWS as u32 + 1)
                .to_le_bytes()
                .to_vec(),
        ),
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

#[test]
fn placeholder_is_zero_cost_and_projected_merge_retains_backing() {
    let rows = (0..64)
        .map(|i| {
            vec![
                Value::Integer(i),
                Value::Text(if i % 2 == 0 { "alpha" } else { "beta" }.into()),
                Value::Text("wide-payload".repeat(8)),
            ]
        })
        .collect::<Vec<_>>();
    let full = ColumnBatch::from_rows(&[DataType::Integer, DataType::Text, DataType::Text], &rows)
        .unwrap();
    let encoded = full.encode().unwrap();

    // Decode only column 0 initially -> columns 1 & 2 are zero-byte placeholders.
    let first = ColumnBatch::decode_projected(&encoded, &[true, false, false]).unwrap();
    assert!(!first.columns()[0].is_placeholder());
    assert!(first.columns()[1].is_placeholder());
    assert!(first.columns()[2].is_placeholder());
    assert_eq!(first.columns()[1].retained_bytes(), 0);
    assert_eq!(first.columns()[1].null_count(), 64);
    assert!(first.columns()[1].is_null(0).unwrap());
    assert_eq!(first.columns()[1].value(0).unwrap(), Value::Null);
    assert!(first.covers(&[true, false, false]));
    assert!(!first.covers(&[true, true, false]));
    assert_eq!(
        first.missing_mask(&[true, true, false]),
        vec![false, true, false]
    );

    // Compact first projected batch, then load missing column 1 and merge without touching col 0.
    let compacted_first = first.cache_compacted().unwrap();
    assert!(compacted_first.columns()[1].is_placeholder());
    let delta = ColumnBatch::decode_projected(
        &encoded,
        &compacted_first.missing_mask(&[true, true, false]),
    )
    .unwrap()
    .cache_compacted()
    .unwrap();
    let merged = compacted_first.merge_projected(&delta).unwrap();
    assert!(merged.covers(&[true, true, false]));
    assert!(!merged.covers(&[true, true, true]));
    assert!(merged.columns()[2].is_placeholder());
    assert_eq!(merged.columns()[0].value(5).unwrap(), Value::Integer(5));
    assert_eq!(
        merged.columns()[1].value(5).unwrap(),
        Value::Text("beta".into())
    );
    let filtered = merged.filter_bitmap(&[0x01]).unwrap();
    assert_eq!(filtered.row_count(), 63);
    assert!(filtered.columns()[2].is_placeholder());
    assert_eq!(filtered.columns()[2].retained_bytes(), 0);
}

#[test]
fn cache_compacted_analytics_packs_narrow_ints_and_keeps_u16_dictionary() {
    use crate::IntegerSlice;
    let rows = (0..128i64)
        .map(|i| {
            vec![
                Value::Integer(100 + i * 3),   // col 0: Sequence
                Value::Integer(-10 + (i % 5)), // col 1: U8 exact span 4
                if i % 11 == 0 {
                    Value::Null
                } else if i == 1 {
                    Value::Integer(-50)
                } else if i == 2 {
                    Value::Integer(-50 + 255)
                } else {
                    Value::Integer(-50 + ((i * 3) % 256)) // col 2: U8 boundary span 255 with NULLs
                },
                Value::Integer(1000 + (i * 2048) % 65536), // col 3: U16 span <= 65535
                Value::Integer(if i == 0 {
                    0
                } else if i == 1 {
                    65536
                } else {
                    i
                }), // col 4: span 65536 (> U16)
                Value::Text(format!("tag-{}", i % 7)),     // col 5: Dictionary
            ]
        })
        .collect::<Vec<_>>();
    let full = ColumnBatch::from_rows(
        &[
            DataType::Integer,
            DataType::Integer,
            DataType::Integer,
            DataType::Integer,
            DataType::Integer,
            DataType::Text,
        ],
        &rows,
    )
    .unwrap();
    let encoded = full.encode().unwrap();
    let decoded = ColumnBatch::decode(&encoded).unwrap();
    let cached = decoded.cache_compacted_analytics().unwrap();
    let base_charge = cached.retained_bytes();

    let reader = cached.clone();
    assert!(matches!(
        reader.columns()[0].integer_slice().unwrap(),
        IntegerSlice::Sequence {
            start: 100,
            step: 3,
            len: 128
        }
    ));
    assert!(matches!(
        reader.columns()[1].integer_slice().unwrap(),
        IntegerSlice::U8 { base: -10, offsets } if offsets.len() == 128
    ));
    assert!(matches!(
        reader.columns()[2].integer_slice().unwrap(),
        IntegerSlice::U8 { base: -50, offsets } if offsets.len() == 128
    ));
    assert!(matches!(
        reader.columns()[3].integer_slice().unwrap(),
        IntegerSlice::U16 { base: _, offsets } if offsets.len() == 128
    ));
    assert!(matches!(
        reader.columns()[4].integer_slice().unwrap(),
        IntegerSlice::I64(vals) if vals.len() == 128
    ));
    let (dict, codes) = reader.columns()[5].text_dictionary_u16().unwrap();
    assert_eq!(dict.len(), 7);
    assert_eq!(codes.len(), 128);

    // Direct reads and comparisons must not mutate or inflate template charge.
    for (idx, expected_row) in rows.iter().enumerate() {
        assert_eq!(reader.row(idx).unwrap(), *expected_row);
    }
    assert_eq!(
        reader.columns()[2]
            .compare_value(0, &Value::Integer(-50), true, false)
            .unwrap(),
        std::cmp::Ordering::Less
    );
    assert_eq!(
        reader.columns()[3]
            .compare_value(1, &Value::Integer(3048), false, false)
            .unwrap(),
        std::cmp::Ordering::Equal
    );
    assert!(
        reader
            .matches_record(5, &opendb_common::encode_record(&rows[5]).unwrap())
            .unwrap()
    );
    assert_eq!(cached.retained_bytes(), base_charge);
    assert_eq!(cached.encode().unwrap(), encoded);
}

#[test]
fn decode_projected_analytics_keeps_dictionary_unexpanded_across_merge_and_rejects_corrupt() {
    let rows = (0..128i64)
        .map(|i| {
            vec![
                Value::Integer(10 + i * 2),
                if i % 7 == 0 {
                    Value::Null
                } else {
                    Value::Text(format!("ref-{}", i % 5))
                },
                Value::Text(format!("url-{}", i % 9)),
            ]
        })
        .collect::<Vec<_>>();
    let full = ColumnBatch::from_rows(&[DataType::Integer, DataType::Text, DataType::Text], &rows)
        .unwrap();
    let encoded = full.encode().unwrap();

    // Decode col 0 + col 1 first directly via decode_projected_analytics.
    let first = ColumnBatch::decode_projected_analytics(&encoded, &[true, true, false]).unwrap();
    assert!(first.columns()[1].text_dictionary_u16().is_some());
    assert!(first.columns()[2].is_placeholder());
    assert!(first.payload_bytes() < full.payload_bytes());

    let compact_first = first.cache_compacted_analytics().unwrap();
    let mask2 = compact_first.missing_mask(&[true, true, true]);
    assert_eq!(mask2, vec![false, false, true]);
    let delta = ColumnBatch::decode_projected_analytics(&encoded, &mask2).unwrap();
    assert!(delta.columns()[2].text_dictionary_u16().is_some());
    let merged = compact_first.merge_projected(&delta).unwrap();
    assert!(merged.columns()[1].text_dictionary_u16().is_some());
    assert!(merged.columns()[2].text_dictionary_u16().is_some());
    assert_eq!(merged.payload_bytes(), full.payload_bytes());
    for (idx, expected) in rows.iter().enumerate() {
        assert_eq!(merged.row(idx).unwrap(), *expected);
    }

    // Corrupt duplicate entry or out-of-bounds code must still fail closed.
    let dup_dict = vec![
        DataType::Text as u8,
        2,    // dictionary codec
        0b11, // 2 valid rows
        2,
        0,
        0,
        0, // dict len = 2
        1,
        0,
        0,
        0,
        b'a',
        1,
        0,
        0,
        0,
        b'a', // duplicate!
        0,
        0,
        0,
        0,
        1,
        0,
        0,
        0,
    ];
    let mut bad_seg = b"SEG1".to_vec();
    bad_seg.extend_from_slice(&2u32.to_le_bytes());
    bad_seg.extend_from_slice(&1u16.to_le_bytes());
    bad_seg.extend_from_slice(&(dup_dict.len() as u32).to_le_bytes());
    bad_seg.extend_from_slice(&dup_dict);
    assert!(ColumnBatch::decode_projected_analytics(&bad_seg, &[true]).is_err());

    let oob_dict = vec![
        DataType::Text as u8,
        2,
        0b1,
        1,
        0,
        0,
        0,
        1,
        0,
        0,
        0,
        b'a',
        2,
        0,
        0,
        0, // out-of-bounds index 2
    ];
    let mut bad_oob = b"SEG1".to_vec();
    bad_oob.extend_from_slice(&1u32.to_le_bytes());
    bad_oob.extend_from_slice(&1u16.to_le_bytes());
    bad_oob.extend_from_slice(&(oob_dict.len() as u32).to_le_bytes());
    bad_oob.extend_from_slice(&oob_dict);
    assert!(ColumnBatch::decode_projected_analytics(&bad_oob, &[true]).is_err());
}

#[test]
fn cmd3_per_column_reads_skip_unused_chunks_and_verify_integrity() {
    let rows = (0..1500i64)
        .map(|i| {
            vec![
                Value::Integer(i % 7),
                Value::Text(format!("tag-{}", i % 5)),
                Value::Integer(10_000_000 + i * 37),
                Value::Text(format!(
                    "wide-payload-{i:06}-{:064x}",
                    (i as u128).wrapping_mul(0x9e3779b97f4a7c15u128)
                )),
            ]
        })
        .collect::<Vec<_>>();
    let batch = ColumnBatch::from_rows(
        &[
            DataType::Integer,
            DataType::Text,
            DataType::Integer,
            DataType::Text,
        ],
        &rows,
    )
    .unwrap();
    let mut store = Memory::new();
    let segment = ColumnSegment::create_analytics(&mut store, 1, &batch).unwrap();
    assert_eq!(&store.manifest(segment)[..4], b"CMD3");

    let all_pages = segment.collect_pages(&mut store).unwrap();
    assert!(all_pages.len() > 3);

    // Projected read of column 0 + 1 skips wide tail chunks holding column 3.
    store.reads = 0;
    let proj = segment
        .load_projected_analytics(&mut store, &[true, true, false, false])
        .unwrap();
    let proj_reads = store.reads;
    assert!(proj_reads < all_pages.len());
    assert!(!proj.columns()[0].is_placeholder());
    assert!(!proj.columns()[1].is_placeholder());
    assert!(proj.columns()[2].is_placeholder());
    assert!(proj.columns()[3].is_placeholder());
    assert!(proj.columns()[1].text_dictionary_u16().is_some());

    // Read using ParsedSegmentManifest avoids re-reading manifest in stage 2.
    store.reads = 0;
    let parsed = segment.read_manifest(&mut store).unwrap();
    let rest = segment
        .load_projected_analytics_with_manifest(&mut store, &parsed, &[false, false, true, true])
        .unwrap();
    let rest_reads = store.reads;
    let merged = proj.merge_projected(&rest).unwrap();
    assert_eq!(merged.row(123).unwrap(), rows[123]);

    // Full load() verifies all chunks and columns match exactly.
    store.reads = 0;
    let full = segment.load(&mut store).unwrap();
    assert_eq!(store.reads, all_pages.len());
    assert!(proj_reads < store.reads);
    assert_eq!(rest_reads, all_pages.len()); // manifest + chunk read count upper bound
    for (idx, expected) in rows.iter().enumerate() {
        assert_eq!(full.row(idx).unwrap(), *expected);
    }

    // Corrupting CRC32C in CMD3 manifest fails closed.
    let mut bad_crc = store.clone();
    bad_crc.manifest(segment)[24 + 16] ^= 1;
    assert!(segment.load(&mut bad_crc).is_err());

    // Corrupting column flags fails closed.
    let mut bad_flags = store.clone();
    bad_flags.manifest(segment)[24 + 1] = 2;
    assert!(segment.load(&mut bad_flags).is_err());

    // Corrupting contiguous stored_offset fails closed.
    let mut bad_off = store.clone();
    bad_off.manifest(segment)[24 + 12] ^= 1;
    assert!(segment.load(&mut bad_off).is_err());

    // Corrupting chunk bytes fails CRC verification.
    let mut bad_chunk = store.clone();
    bad_chunk.pages.get_mut(&all_pages[1]).unwrap().payload[CHUNK_HEADER + 5] ^= 0xFF;
    assert!(segment.load(&mut bad_chunk).is_err());
}

#[test]
fn cmd3_falls_back_to_cmd1_or_cmd2_when_manifest_exceeds_page_budget() {
    let cols = 210usize;
    let types = vec![DataType::Integer; cols];
    let row = vec![Value::Integer(42); cols];
    let batch = ColumnBatch::from_rows(&types, std::slice::from_ref(&row)).unwrap();
    let mut store = Memory::new();
    let segment = ColumnSegment::create_analytics(&mut store, 1, &batch).unwrap();
    assert_ne!(&store.manifest(segment)[..4], b"CMD3");
    let loaded = segment.load(&mut store).unwrap();
    assert_eq!(loaded.row(0).unwrap(), row);
    let proj = segment
        .load_projected_analytics(&mut store, &vec![true; cols])
        .unwrap();
    assert_eq!(proj.row(0).unwrap(), row);
}

#[test]
fn text_zone_map_bounds_truncation_nulls_and_anm2_compat() {
    let long_a = "a".repeat(30);
    let long_m = "m".repeat(30);
    let max_ff = String::from_utf8(vec![0x7Fu8; 20]).unwrap();
    let _ = max_ff;
    // Construct valid UTF-8 whose first 24 bytes are ASCII vs multi-byte edge:
    let rows = vec![
        vec![
            Value::Null,
            Value::Text("".into()),
            Value::Text(long_a.clone()),
        ],
        vec![Value::Null, Value::Null, Value::Text(long_m.clone())],
        vec![Value::Null, Value::Text("zeta".into()), Value::Null],
    ];
    let batch = ColumnBatch::from_rows(&[DataType::Text; 3], &rows).unwrap();
    let maps = compute_text_zone_maps(&batch).unwrap();
    assert_eq!(maps.len(), 3);
    assert_eq!(
        maps[0],
        TextZoneMap {
            column: 0,
            has_null: true,
            has_non_null: false,
            min_truncated: false,
            max_is_exclusive: false,
            min: Vec::new(),
            max: Vec::new(),
        }
    );
    assert_eq!(
        maps[1],
        TextZoneMap {
            column: 1,
            has_null: true,
            has_non_null: true,
            min_truncated: false,
            max_is_exclusive: false,
            min: Vec::new(),
            max: b"zeta".to_vec(),
        }
    );
    assert_eq!(maps[2].column, 2);
    assert!(maps[2].has_null);
    assert!(maps[2].has_non_null);
    assert!(maps[2].min_truncated);
    assert!(maps[2].max_is_exclusive);
    assert_eq!(maps[2].min, b"a".repeat(24));
    let mut expected_upper = b"m".repeat(23);
    expected_upper.push(b'n');
    assert_eq!(maps[2].max, expected_upper);

    // Dictionary-backed column computes identical bounds across only live rows.
    let encoded = batch.encode().unwrap();
    let direct = ColumnBatch::decode_projected_analytics(&encoded, &[]).unwrap();
    assert_eq!(compute_text_zone_maps(&direct).unwrap(), maps);

    // ANM3 round-trip.
    let mut store = Memory::new();
    let seg = ColumnSegment::create_analytics(&mut store, 7, &batch).unwrap();
    let mut manifest = AnalyticsManifest::empty(7);
    manifest.append_segments(vec![AnalyticsSegmentRef {
        segment_id: 1,
        segment: seg,
        rows: 3,
        live_rows: 3,
        del_page: 0,
        zone_maps: Vec::new(),
        text_zone_maps: maps.clone(),
        has_text_zone_maps: true,
    }]);
    let (root, _) = manifest.save(&mut store).unwrap();
    assert_eq!(
        &store.pages[&manifest.leaves[0].page_id].payload[..4],
        b"ANM3"
    );
    let reloaded = AnalyticsManifest::load(&mut store, root, 7).unwrap();
    assert_eq!(reloaded.leaves[0].segments[0].text_zone_maps, maps);
    assert!(reloaded.leaves[0].segments[0].has_text_zone_maps);

    // Legacy ANM2 leaf remains backward-compatible and separate from new ANM3 leaves.
    let legacy_leaf_id = store.allocate_page().unwrap();
    let mut legacy_leaf = b"ANM2".to_vec();
    legacy_leaf.extend_from_slice(&7u64.to_le_bytes());
    legacy_leaf.extend_from_slice(&1u16.to_le_bytes());
    legacy_leaf.extend_from_slice(&0u16.to_le_bytes());
    legacy_leaf.extend_from_slice(&1u64.to_le_bytes());
    legacy_leaf.extend_from_slice(&seg.anchor.to_le_bytes());
    legacy_leaf.extend_from_slice(&3u32.to_le_bytes());
    legacy_leaf.extend_from_slice(&3u32.to_le_bytes());
    legacy_leaf.extend_from_slice(&0u64.to_le_bytes());
    legacy_leaf.push(0);
    legacy_leaf.push(0);
    store
        .write_owned_page(Page::new(legacy_leaf_id, ANALYTICS_MANIFEST_KIND, legacy_leaf).unwrap())
        .unwrap();
    let dir_id = store.allocate_page().unwrap();
    let mut dir = b"ANM1".to_vec();
    dir.extend_from_slice(&7u64.to_le_bytes());
    dir.extend_from_slice(&0u64.to_le_bytes());
    dir.extend_from_slice(&1u16.to_le_bytes());
    dir.extend_from_slice(&0u16.to_le_bytes());
    dir.extend_from_slice(&legacy_leaf_id.to_le_bytes());
    store
        .write_owned_page(Page::new(dir_id, ANALYTICS_MANIFEST_KIND, dir).unwrap())
        .unwrap();

    let mut legacy = AnalyticsManifest::load(&mut store, dir_id, 7).unwrap();
    assert!(!legacy.leaves[0].segments[0].has_text_zone_maps);
    assert!(legacy.leaves[0].segments[0].text_zone_maps.is_empty());
    legacy.leaves[0].dirty = true;
    legacy.append_segments(vec![AnalyticsSegmentRef {
        segment_id: 2,
        segment: seg,
        rows: 3,
        live_rows: 3,
        del_page: 0,
        zone_maps: Vec::new(),
        text_zone_maps: maps,
        has_text_zone_maps: true,
    }]);
    assert_eq!(legacy.leaves.len(), 2);
    let (_, _) = legacy.save(&mut store).unwrap();
    assert_eq!(
        &store.pages[&legacy.leaves[0].page_id].payload[..4],
        b"ANM2"
    );
    assert_eq!(
        &store.pages[&legacy.leaves[1].page_id].payload[..4],
        b"ANM3"
    );
}

#[test]
fn analytics_sequence_packedu8_arena_dict_roundtrip_and_corruption() {
    use crate::{IntegerSlice, TextDictionaryView};

    let rows: Vec<Vec<Value>> = (0..400i64)
        .map(|i| {
            let small_text = match i % 5 {
                0 => "a\0b".to_string(),
                1 => "café-🔥".to_string(),
                2 => format!("tag-{}", i % 11),
                3 => "alpha".to_string(),
                _ => "zeta".to_string(),
            };
            vec![
                Value::Integer(100 + i * 3),
                Value::Integer(10_000 - i * 7),
                Value::Integer(-40 + (i % 20)),
                if i % 9 == 0 {
                    Value::Null
                } else {
                    Value::Integer(50 + (i % 120))
                },
                Value::Text(small_text),
                if i % 15 == 0 {
                    Value::Null
                } else {
                    Value::Text(format!("k-{:03}-é", i % 271))
                },
            ]
        })
        .collect();
    let types = [
        DataType::Integer,
        DataType::Integer,
        DataType::Integer,
        DataType::Integer,
        DataType::Text,
        DataType::Text,
    ];
    let batch = ColumnBatch::from_rows(&types, &rows).unwrap();
    let expected_codecs = [4u8, 4, 5, 5, 4, 5];

    for (col_idx, &expected_codec) in expected_codecs.iter().enumerate() {
        let col = &batch.columns()[col_idx];
        let bytes = col.encode_analytics_column_bytes().unwrap();
        let expected_flag = if col.null_count() == 0 { 0x80 } else { 0 };
        assert_eq!(bytes[0], col.data_type() as u8);
        assert_eq!(
            bytes[1],
            expected_codec | expected_flag,
            "col {col_idx} codec"
        );

        for direct in [true, false] {
            let decoded =
                ColumnVector::decode_column_with_mode(&bytes, 400, false, direct).unwrap();
            assert_eq!(decoded.null_count(), col.null_count());
            for (row, expected_row) in rows.iter().enumerate().take(400) {
                assert_eq!(decoded.value(row).unwrap(), expected_row[col_idx]);
            }
            if direct {
                match col_idx {
                    0 => {
                        assert!(matches!(
                            decoded.integer_slice().unwrap(),
                            IntegerSlice::Sequence {
                                start: 100,
                                step: 3,
                                len: 400
                            }
                        ));
                        assert_eq!(
                            decoded.integer_bounds().unwrap(),
                            Some((100, 100 + 399 * 3))
                        );
                    }
                    1 => {
                        assert!(matches!(
                            decoded.integer_slice().unwrap(),
                            IntegerSlice::Sequence {
                                start: 10_000,
                                step: -7,
                                len: 400
                            }
                        ));
                        assert_eq!(
                            decoded.integer_bounds().unwrap(),
                            Some((10_000 - 399 * 7, 10_000))
                        );
                    }
                    2 => {
                        assert!(matches!(
                            decoded.integer_slice().unwrap(),
                            IntegerSlice::U8 { base: -40, .. }
                        ));
                        assert_eq!(decoded.integer_bounds().unwrap(), Some((-40, -21)));
                    }
                    3 => {
                        assert!(matches!(
                            decoded.integer_slice().unwrap(),
                            IntegerSlice::U8 { base: 50, .. }
                        ));
                        assert_eq!(decoded.integer_bounds().unwrap(), Some((50, 169)));
                    }
                    4 => {
                        let view = decoded.text_dictionary_view().unwrap();
                        assert!(matches!(view, TextDictionaryView::ArenaU8 { .. }));
                        for (row, expected_row) in rows.iter().enumerate().take(400) {
                            assert_eq!(
                                decoded.text_str(row).unwrap(),
                                match &expected_row[4] {
                                    Value::Text(s) => Some(s.as_str()),
                                    _ => None,
                                }
                            );
                        }
                        let (d1, c1) = decoded.text_dictionary_u16().unwrap();
                        let (d2, _c2) = decoded.text_dictionary_u16().unwrap();
                        assert_eq!(d1.len(), d2.len());
                        assert_eq!(c1.len(), 400);
                        assert!(std::ptr::eq(d1.as_ptr(), d2.as_ptr()));
                        for row in 0..400 {
                            assert_eq!(Value::Text(d1[c1[row] as usize].to_string()), rows[row][4]);
                        }
                    }
                    5 => {
                        let view = decoded.text_dictionary_view().unwrap();
                        assert!(matches!(view, TextDictionaryView::ArenaU16 { .. }));
                        for (row, expected_row) in rows.iter().enumerate().take(400) {
                            assert_eq!(
                                decoded.text_str(row).unwrap(),
                                match &expected_row[5] {
                                    Value::Text(s) => Some(s.as_str()),
                                    _ => None,
                                }
                            );
                        }
                        let (dict, codes) = decoded.text_dictionary_u16().unwrap();
                        assert!(dict.len() > 256);
                        for row in 0..400 {
                            if row % 15 != 0 {
                                assert_eq!(
                                    Value::Text(dict[codes[row] as usize].to_string()),
                                    rows[row][5]
                                );
                            }
                        }
                    }
                    _ => unreachable!(),
                }
            }
        }
    }

    // Wire-level corruption tests for (Integer, 4), (Integer, 5), and (Text, 4).
    let mut seq_overflow = vec![DataType::Integer as u8, 4, 0b111];
    seq_overflow.extend_from_slice(&i64::MAX.to_le_bytes());
    seq_overflow.extend_from_slice(&1i64.to_le_bytes());

    let mut seq_null = vec![DataType::Integer as u8, 4, 0b101];
    seq_null.extend_from_slice(&10i64.to_le_bytes());
    seq_null.extend_from_slice(&1i64.to_le_bytes());

    let mut u8_bad_max = vec![DataType::Integer as u8, 5, 0b111];
    u8_bad_max.extend_from_slice(&10i64.to_le_bytes());
    u8_bad_max.extend_from_slice(&[5, 0, 1, 2]);

    let mut u8_bad_min = vec![DataType::Integer as u8, 5, 0b111];
    u8_bad_min.extend_from_slice(&10i64.to_le_bytes());
    u8_bad_min.extend_from_slice(&[5, 1, 2, 5]);

    let mut u8_overflow = vec![DataType::Integer as u8, 5, 0b111];
    u8_overflow.extend_from_slice(&i64::MAX.to_le_bytes());
    u8_overflow.extend_from_slice(&[1, 0, 1, 0]);

    for (rows_n, bad) in [
        (3usize, seq_overflow),
        (3, seq_null),
        (3, u8_bad_max),
        (3, u8_bad_min),
        (3, u8_overflow),
    ] {
        for direct in [true, false] {
            assert!(matches!(
                ColumnVector::decode_column_with_mode(&bad, rows_n, false, direct),
                Err(Error::Corrupt(_))
            ));
        }
    }

    let make_text4 = |dict_len: u32, code_width: u8, lens: &[u8], arena: &[u8], codes: &[u8]| {
        let mut buf = vec![DataType::Text as u8, 4, 0b11];
        buf.extend_from_slice(&dict_len.to_le_bytes());
        buf.push(code_width);
        buf.extend_from_slice(&(arena.len() as u32).to_le_bytes());
        buf.extend_from_slice(lens);
        buf.extend_from_slice(arena);
        buf.extend_from_slice(codes);
        buf
    };
    let text4_unsorted = make_text4(2, 1, &[1, 1], b"ba", &[0, 1]);
    let text4_dup = make_text4(2, 1, &[1, 1], b"aa", &[0, 1]);
    let text4_bad_boundary = make_text4(2, 1, &[1, 1], &[0xC3, 0xA9], &[0, 1]);
    let text4_oob = make_text4(1, 1, &[1], b"a", &[0, 1]);

    for bad in [text4_unsorted, text4_dup, text4_bad_boundary, text4_oob] {
        for direct in [true, false] {
            assert!(matches!(
                ColumnVector::decode_column_with_mode(&bad, 2, false, direct),
                Err(Error::Corrupt(_))
            ));
        }
    }
}

#[test]
fn cmd3_inline_zero_chunk_multichunk_legacy_and_batch_creation() {
    use crate::TextDictionaryView;

    // 1. 0-chunk inline CMD3 fits in a single manifest page.
    let small_rows: Vec<Vec<Value>> = (0..64i64)
        .map(|i| {
            vec![
                Value::Integer(10 + i * 2),
                Value::Integer(i % 7),
                Value::Text(format!("c-{}", i % 4)),
            ]
        })
        .collect();
    let small_batch = ColumnBatch::from_rows(
        &[DataType::Integer, DataType::Integer, DataType::Text],
        &small_rows,
    )
    .unwrap();
    let mut store = Memory::new();
    let seg = ColumnSegment::create_analytics(&mut store, 7, &small_batch).unwrap();
    assert_eq!(store.pages.len(), 1);
    let manifest_payload = &store.pages[&seg.anchor].payload;
    assert_eq!(&manifest_payload[..4], b"CMD3");
    assert_eq!(
        u16::from_le_bytes(manifest_payload[16..18].try_into().unwrap()),
        3
    );
    assert_eq!(
        u16::from_le_bytes(manifest_payload[18..20].try_into().unwrap()),
        0
    );

    store.reads = 0;
    let loaded = seg
        .load_projected_analytics(&mut store, &[true, true, true])
        .unwrap();
    assert_eq!(store.reads, 1);
    assert_eq!(loaded, small_batch);
    assert!(matches!(
        loaded.columns()[2].text_dictionary_view(),
        Some(TextDictionaryView::ArenaU8 { .. })
    ));

    let mut corrupt_store = store.clone();
    let p = corrupt_store.pages.get_mut(&seg.anchor).unwrap();
    let last = p.payload.len() - 1;
    p.payload[last] ^= 0xff;
    assert!(matches!(
        seg.load_projected_analytics(&mut corrupt_store, &[true, true, true]),
        Err(Error::Corrupt(_))
    ));

    // 2. Multi-chunk inline CMD3 packs small columns in the manifest prefix so
    // reading only small columns performs zero CCD1 chunk reads.
    let noise = random_bytes(256 * 64);
    let mixed_rows: Vec<Vec<Value>> = (0..256i64)
        .map(|i| {
            let off = (i as usize) * 64;
            vec![
                Value::Integer(500 + i),
                Value::Integer(i % 12),
                Value::Text(format!("s-{}", i % 5)),
                Value::Blob(noise[off..off + 64].to_vec()),
            ]
        })
        .collect();
    let mixed_batch = ColumnBatch::from_rows(
        &[
            DataType::Integer,
            DataType::Integer,
            DataType::Text,
            DataType::Blob,
        ],
        &mixed_rows,
    )
    .unwrap();
    let mut mixed_store = Memory::new();
    let mixed_seg = ColumnSegment::create_analytics(&mut mixed_store, 8, &mixed_batch).unwrap();
    assert!(mixed_store.pages.len() > 2);

    mixed_store.reads = 0;
    let small_only = mixed_seg
        .load_projected_analytics(&mut mixed_store, &[true, true, true, false])
        .unwrap();
    assert_eq!(mixed_store.reads, 1);
    for (row, expected_row) in mixed_rows.iter().enumerate().take(256) {
        assert_eq!(small_only.columns()[0].value(row).unwrap(), expected_row[0]);
        assert_eq!(small_only.columns()[1].value(row).unwrap(), expected_row[1]);
        assert_eq!(small_only.columns()[2].value(row).unwrap(), expected_row[2]);
    }

    mixed_store.reads = 0;
    let blob_only = mixed_seg
        .load_projected_analytics(&mut mixed_store, &[false, false, false, true])
        .unwrap();
    assert!(mixed_store.reads > 1);
    for (row, expected_row) in mixed_rows.iter().enumerate().take(256) {
        assert_eq!(blob_only.columns()[3].value(row).unwrap(), expected_row[3]);
    }
    assert_eq!(mixed_seg.load(&mut mixed_store).unwrap(), mixed_batch);

    // 3. Legacy non-inline CMD3 (all columns stored only in CCD1 chunks).
    let mut legacy_store = Memory::new();
    let anchor = legacy_store.allocate_page().unwrap();
    let raw_cols: Vec<(DataType, Vec<u8>)> = small_batch
        .columns()
        .iter()
        .map(|c| (c.data_type(), c.encode_analytics_column_bytes().unwrap()))
        .collect();
    let mut packed = Vec::new();
    let mut metas = Vec::new();
    for (dt, bytes) in &raw_cols {
        metas.push((*dt, bytes.len(), packed.len(), opendb_common::crc32c(bytes)));
        packed.extend_from_slice(bytes);
    }
    let chunk_count = packed.len().div_ceil(CHUNK_BYTES);
    let mut chunk_ids = Vec::with_capacity(chunk_count);
    for _ in 0..chunk_count {
        chunk_ids.push(legacy_store.allocate_page().unwrap());
    }
    for (idx, chunk) in packed.chunks(CHUNK_BYTES).enumerate() {
        let mut cpayload = b"CCD1".to_vec();
        cpayload.extend_from_slice(&anchor.to_le_bytes());
        cpayload.extend_from_slice(&(idx as u32).to_le_bytes());
        cpayload.extend_from_slice(&chunk_ids.get(idx + 1).copied().unwrap_or(0).to_le_bytes());
        cpayload.extend_from_slice(&(chunk.len() as u16).to_le_bytes());
        cpayload.extend_from_slice(&0u16.to_le_bytes());
        cpayload.extend_from_slice(chunk);
        legacy_store
            .write_owned_page(Page::new(chunk_ids[idx], COLUMN_DATA_KIND, cpayload).unwrap())
            .unwrap();
    }
    let mut mpayload = b"CMD3".to_vec();
    mpayload.extend_from_slice(&11u64.to_le_bytes());
    mpayload.extend_from_slice(&(small_batch.row_count() as u32).to_le_bytes());
    mpayload.extend_from_slice(&(metas.len() as u16).to_le_bytes());
    mpayload.extend_from_slice(&(chunk_count as u16).to_le_bytes());
    mpayload.extend_from_slice(&(packed.len() as u32).to_le_bytes());
    for (dt, len, off, crc) in metas {
        mpayload.push(dt as u8);
        mpayload.push(CMD3_COL_FLAG_RAW);
        mpayload.extend_from_slice(&0u16.to_le_bytes());
        mpayload.extend_from_slice(&(len as u32).to_le_bytes());
        mpayload.extend_from_slice(&(len as u32).to_le_bytes());
        mpayload.extend_from_slice(&(off as u32).to_le_bytes());
        mpayload.extend_from_slice(&crc.to_le_bytes());
    }
    for id in &chunk_ids {
        mpayload.extend_from_slice(&id.to_le_bytes());
    }
    let manifest_page = Page::new(anchor, COLUMN_MANIFEST_KIND, mpayload).unwrap();
    legacy_store
        .write_owned_page(manifest_page.clone())
        .unwrap();
    let legacy_seg = ColumnSegment {
        anchor,
        table_id: 11,
    };
    let parsed = legacy_seg.parse_manifest_page(&manifest_page).unwrap();
    assert!(matches!(parsed, ParsedSegmentManifest::Cmd3(ref m) if m.inline_data.is_empty()));
    assert_eq!(
        legacy_seg
            .load_projected_analytics(&mut legacy_store, &[])
            .unwrap(),
        small_batch
    );

    // 4. create_analytics_batch allocates contiguous manifest anchors and round-trips.
    let mut batch_store = Memory::new();
    let batches = [
        small_batch.clone(),
        small_batch.clone(),
        small_batch.clone(),
    ];
    let segs = ColumnSegment::create_analytics_batch(&mut batch_store, 9, &batches).unwrap();
    assert_eq!(segs.len(), 3);
    assert_eq!(segs[1].anchor, segs[0].anchor + 1);
    assert_eq!(segs[2].anchor, segs[1].anchor + 1);
    for s in segs {
        assert_eq!(s.load(&mut batch_store).unwrap(), small_batch);
        let page = batch_store.pages[&s.anchor].clone();
        let proj = s
            .load_projected_analytics_from_page(&mut batch_store, &page, &[true, false, true])
            .unwrap();
        for (row, expected_row) in small_rows.iter().enumerate().take(64) {
            assert_eq!(proj.columns()[0].value(row).unwrap(), expected_row[0]);
            assert!(proj.columns()[1].is_placeholder());
            assert_eq!(proj.columns()[2].value(row).unwrap(), expected_row[2]);
        }
    }
}

#[test]
fn analytics_segment_16k_cmd3_and_deletion_bitmap_roundtrip() {
    let n = MAX_ANALYTICS_SEGMENT_ROWS;
    let rows: Vec<Vec<Value>> = (0..n)
        .map(|i| {
            vec![
                Value::Integer(i as i64 + 1),
                Value::Integer((i % 10 + 1) as i64),
                Value::Text(format!("/page/{}", i % 120)),
            ]
        })
        .collect();
    let batch = ColumnBatch::from_rows_analytics(
        &[DataType::Integer, DataType::Integer, DataType::Text],
        &rows,
    )
    .unwrap();
    assert_eq!(batch.row_count(), n);

    let mut store = Memory::new();
    let segs = ColumnSegment::create_analytics_batch(&mut store, 42, std::slice::from_ref(&batch))
        .unwrap();
    let seg = segs[0];
    let seg_ref = AnalyticsSegmentRef {
        segment_id: 1,
        segment: seg,
        rows: n as u32,
        live_rows: n as u32,
        del_page: 0,
        zone_maps: compute_zone_maps(&batch).unwrap(),
        text_zone_maps: compute_text_zone_maps(&batch).unwrap(),
        has_text_zone_maps: true,
    };
    let mut manifest = AnalyticsManifest::empty(42);
    manifest.append_segments(vec![seg_ref]);
    let (root, _) = manifest.save(&mut store).unwrap();
    let loaded_manifest = AnalyticsManifest::load(&mut store, root, 42).unwrap();
    assert_eq!(loaded_manifest.leaves[0].segments[0].rows, n as u32);
    assert_eq!(seg.load(&mut store).unwrap(), batch);

    let mut del = DeletionBitmap::new(42, 1, n as u32).unwrap();
    assert!(del.mark_deleted(0).unwrap());
    assert!(del.mark_deleted(n - 1).unwrap());
    let del_page_id = store.allocate_page().unwrap();
    store
        .write_owned_page(del.encode(del_page_id).unwrap())
        .unwrap();
    let decoded_del =
        DeletionBitmap::decode(&store.read_page(del_page_id).unwrap(), 42, 1).unwrap();
    assert_eq!(decoded_del, del);
}

#[test]
fn analytics_integer_codecs_6_7_8_9_roundtrip_and_corruption() {
    // Codec 6 (PackedU16), 7 (DeltaI16), 8 (PackedU32), 9 (DeltaI32) incl. NULLs.
    let rows_u16: Vec<Value> = (0..64)
        .map(|i| {
            if i == 5 {
                Value::Null
            } else {
                Value::Integer(10_000 + (i * 517) % 60_000)
            }
        })
        .collect();
    let rows_di16: Vec<Value> = (0..64)
        .map(|i| {
            if i == 9 {
                Value::Null
            } else {
                Value::Integer(1_700_000_000_000 + i * 5000 + (i % 7) * 100)
            }
        })
        .collect();
    let rows_u32: Vec<Value> = (0..64)
        .map(|i| {
            if i == 11 {
                Value::Null
            } else {
                Value::Integer(1_000_000 + ((i * 73_129) % 1_500_000))
            }
        })
        .collect();
    let rows_di32: Vec<Value> = (0..64)
        .map(|i| {
            if i == 13 {
                Value::Null
            } else {
                Value::Integer(1_700_000_000_000 + i * 100_000_000 + (i % 5) * 123_456)
            }
        })
        .collect();

    for (vals, expected_codec) in [
        (&rows_u16, 6u8),
        (&rows_di16, 7u8),
        (&rows_u32, 8u8),
        (&rows_di32, 9u8),
    ] {
        let vec = ColumnVector::from_values(DataType::Integer, vals).unwrap();
        let encoded = vec.encode_analytics_column_bytes().unwrap();
        assert_eq!(encoded[1], expected_codec, "unexpected codec tag");
        let decoded = ColumnVector::decode_column_with_mode(&encoded, 64, false, true).unwrap();
        for (idx, expected) in vals.iter().enumerate() {
            assert_eq!(&decoded.value(idx).unwrap(), expected);
        }

        // Non-null variant (exercises Backing::PackedU16 fast path & tight loops).
        let base_val = match &vals[0] {
            Value::Integer(x) => *x,
            _ => unreachable!(),
        };
        let dense_vals: Vec<Value> = vals
            .iter()
            .enumerate()
            .map(|(i, v)| match v {
                Value::Null => Value::Integer(base_val + (i as i64) * 10),
                _ => v.clone(),
            })
            .collect();
        let dvec = ColumnVector::from_values(DataType::Integer, &dense_vals).unwrap();
        let denc = dvec.encode_analytics_column_bytes().unwrap();
        let ddec = ColumnVector::decode_column_with_mode(&denc, 64, false, true).unwrap();
        for (idx, expected) in dense_vals.iter().enumerate() {
            assert_eq!(&ddec.value(idx).unwrap(), expected);
        }
        if denc[1] == 6 {
            assert!(matches!(
                ddec.integer_slice().unwrap(),
                IntegerSlice::U16 { .. }
            ));
        }

        // Corrupt max_off / overflow detection on codec 6 and codec 8.
        if expected_codec == 6 || expected_codec == 8 {
            let mut bad = encoded.clone();
            let off_pos = 2 + 8 + 8; // type(1)+codec(1)+validity(8)+base(8) -> max_off
            bad[off_pos] = 0;
            bad[off_pos + 1] = 0;
            assert!(matches!(
                ColumnVector::decode_column_with_mode(&bad, 64, false, true),
                Err(Error::Corrupt(_))
            ));
        }
        // Corrupt overflow in delta i16 / i32.
        if expected_codec == 7 || expected_codec == 9 {
            let mut bad = denc.clone();
            bad[2..10].copy_from_slice(&(i64::MAX - 1).to_le_bytes());
            assert!(matches!(
                ColumnVector::decode_column_with_mode(&bad, 64, false, true),
                Err(Error::Corrupt(_))
            ));
        }
    }
}

#[test]
fn decode_single_value_and_load_single_row_analytics_match_full_decode() {
    use std::collections::HashSet;

    let rows_n = 300usize;
    // Cover integer codecs 0, 1 (legacy), and 4, 5, 6, 7, 8, 9 (analytics),
    // including NULLs at boundary and interior rows.
    let int_legacy_raw: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i == 150 {
                Value::Null
            } else {
                let mixed = ((i as u64).wrapping_add(1))
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    .rotate_left((i % 31) as u32);
                Value::Integer(mixed as i64)
            }
        })
        .collect();
    let int_legacy_dict: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i == 0 {
                Value::Null
            } else {
                Value::Integer(1_000_000_000_000i64 + ((i % 3) as i64) * 500_000_000_000i64)
            }
        })
        .collect();
    let int_seq: Vec<Value> = (0..rows_n)
        .map(|i| Value::Integer(-500 + (i as i64) * 7))
        .collect();
    let int_u8: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i == 100 {
                Value::Null
            } else {
                Value::Integer(1000 + ((i * 17) % 200) as i64)
            }
        })
        .collect();
    let int_u16_dense: Vec<Value> = (0..rows_n)
        .map(|i| Value::Integer(10_000 + ((i * 20_003) % 40_000) as i64))
        .collect();
    let int_delta16_null: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i % 53 == 0 {
                Value::Null
            } else {
                Value::Integer(20_000 + (i as i64) * 1_000 + ((i % 3) as i64) * 37)
            }
        })
        .collect();
    let int_u32_dense: Vec<Value> = (0..rows_n)
        .map(|i| Value::Integer(500_000 + ((i * 7919) % 2_000_000) as i64))
        .collect();
    let int_delta32_null: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i % 47 == 0 {
                Value::Null
            } else {
                Value::Integer(1_000_000 + (i as i64) * 100_000_000 + ((i % 3) as i64) * 17)
            }
        })
        .collect();

    let mut seen_int_codecs = HashSet::new();
    for (use_analytics, vals) in [
        (false, &int_legacy_raw),
        (false, &int_legacy_dict),
        (true, &int_seq),
        (true, &int_u8),
        (true, &int_u16_dense),
        (true, &int_delta16_null),
        (true, &int_u32_dense),
        (true, &int_delta32_null),
    ] {
        let vec = ColumnVector::from_values(DataType::Integer, vals).unwrap();
        let bytes = if use_analytics {
            vec.encode_analytics_column_bytes().unwrap()
        } else {
            vec.encode_column_bytes().unwrap()
        };
        assert_eq!(bytes[0], DataType::Integer as u8);
        seen_int_codecs.insert(bytes[1] & 0x7f);
        for row_idx in [0usize, 1, 100, rows_n / 2, rows_n - 2, rows_n - 1] {
            let decoded = ColumnVector::decode_single_value(&bytes, rows_n, row_idx).unwrap();
            assert_eq!(decoded, (DataType::Integer, vals[row_idx].clone()));
        }
        assert!(ColumnVector::decode_single_value(&bytes, rows_n, rows_n).is_err());
        let trunc_res = ColumnVector::decode_single_value(
            &bytes[..bytes.len().saturating_sub(1)],
            rows_n,
            rows_n - 1,
        );
        assert!(
            matches!(trunc_res, Err(Error::Corrupt(_))),
            "codec {} last-row truncation returned {:?}",
            bytes[1],
            trunc_res
        );
        assert!(matches!(
            ColumnVector::decode_single_value(&bytes[..2], rows_n, 0),
            Err(Error::Corrupt(_))
        ));
    }
    for expected_codec in [0u8, 1, 4, 5, 6, 7, 8, 9] {
        assert!(
            seen_int_codecs.contains(&expected_codec),
            "missing integer codec {expected_codec}; seen={seen_int_codecs:?}"
        );
    }

    // (Text, 4): 1-byte codes, 2-byte codes, UTF-8, embedded NUL, and NULLs.
    let text_u8_dense: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i == 1 {
                Value::Text("a\0b-中文".to_string())
            } else {
                Value::Text(format!("/path/v1/{}/页", i % 12))
            }
        })
        .collect();
    let text_u16_dense: Vec<Value> = (0..rows_n)
        .map(|i| Value::Text(format!("/unique-{i}/数据-\0-tail")))
        .collect();
    let text_u8_vals: Vec<Value> = (0..rows_n)
        .map(|i| match i {
            0 => Value::Null,
            1 => Value::Text("a\0b-中文".to_string()),
            299 => Value::Null,
            _ => Value::Text(format!("/path/v1/{}/页", i % 12)),
        })
        .collect();
    let text_u16_vals: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i == 150 {
                Value::Null
            } else {
                Value::Text(format!("/unique-{i}/数据-\0-tail"))
            }
        })
        .collect();
    for (vals, expected_code_width, expected_text_codec) in [
        (&text_u8_dense, Some(1u8), 4u8),
        (&text_u16_dense, Some(2u8), 5u8),
        (&text_u8_vals, None, 4u8),
        (&text_u16_vals, None, 5u8),
    ] {
        let vec = ColumnVector::from_values(DataType::Text, vals).unwrap();
        let bytes = vec.encode_analytics_column_bytes().unwrap();
        let expected_flag = if vec.null_count() == 0 { 0x80 } else { 0 };
        assert_eq!(bytes[0], DataType::Text as u8);
        assert_eq!(bytes[1], expected_text_codec | expected_flag);
        if let Some(code_width) = expected_code_width {
            let full = ColumnVector::decode_column_with_mode(&bytes, rows_n, false, true).unwrap();
            match code_width {
                1 => assert!(matches!(
                    full.text_dictionary_view(),
                    Some(crate::TextDictionaryView::ArenaU8 { .. })
                )),
                2 => assert!(matches!(
                    full.text_dictionary_view(),
                    Some(crate::TextDictionaryView::ArenaU16 { .. })
                )),
                _ => unreachable!(),
            }
        }
        for row_idx in [0usize, 1, 150, rows_n / 2, rows_n - 1] {
            let decoded = ColumnVector::decode_single_value(&bytes, rows_n, row_idx).unwrap();
            assert_eq!(decoded, (DataType::Text, vals[row_idx].clone()));
        }
        assert!(matches!(
            ColumnVector::decode_single_value(&bytes[..6], rows_n, 0),
            Err(Error::Corrupt(_))
        ));
    }

    // Float, Boolean, Blob with NULLs across boundary rows.
    let float_vals: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i == 0 {
                Value::Null
            } else {
                Value::Float(i as f64 * 0.25)
            }
        })
        .collect();
    let bool_vals: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i == rows_n - 1 {
                Value::Null
            } else {
                Value::Boolean(i % 2 == 0)
            }
        })
        .collect();
    let blob_vals: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i == 150 {
                Value::Null
            } else {
                Value::Blob(vec![(i % 251) as u8; (i % 7) + 1])
            }
        })
        .collect();
    for (dt, vals) in [
        (DataType::Float, &float_vals),
        (DataType::Boolean, &bool_vals),
        (DataType::Blob, &blob_vals),
    ] {
        let vec = ColumnVector::from_values(dt, vals).unwrap();
        for bytes in [
            vec.encode_column_bytes().unwrap(),
            vec.encode_analytics_column_bytes().unwrap(),
        ] {
            for row_idx in [0usize, 1, 150, rows_n - 1] {
                assert_eq!(
                    ColumnVector::decode_single_value(&bytes, rows_n, row_idx).unwrap(),
                    (dt, vals[row_idx].clone())
                );
            }
        }
    }

    // Segment single-row reads: inline CMD3, multichunk CMD3, non-inline CMD3, CMD1, CMD2.
    let types = [
        DataType::Integer,
        DataType::Integer,
        DataType::Text,
        DataType::Float,
        DataType::Boolean,
        DataType::Blob,
    ];
    let check_segment_rows = |store: &mut Memory, seg: ColumnSegment, batch: &ColumnBatch| {
        let check_indices = [0usize, 1, batch.row_count() / 2, batch.row_count() - 1];
        for row_idx in check_indices {
            let expected = batch.row(row_idx).unwrap();
            assert_eq!(
                seg.load_single_row_analytics(store, row_idx, None).unwrap(),
                expected
            );
            let mask = [true, false, true, false, true, false];
            assert_eq!(
                seg.load_single_row_analytics(store, row_idx, Some(&mask))
                    .unwrap(),
                vec![
                    expected[0].clone(),
                    Value::Null,
                    expected[2].clone(),
                    Value::Null,
                    expected[4].clone(),
                    Value::Null,
                ]
            );
        }
        assert!(
            seg.load_single_row_analytics(store, batch.row_count(), None)
                .is_err()
        );
        assert!(
            seg.load_single_row_analytics(store, 0, Some(&[true]))
                .is_err()
        );
    };

    // 1) Inline 0-chunk CMD3
    let small_rows: Vec<Vec<Value>> = (0..64usize)
        .map(|i| {
            vec![
                Value::Integer(100 + i as i64),
                Value::Integer(if i % 11 == 0 {
                    0
                } else {
                    500_000 + i as i64 * 17
                }),
                Value::Text(if i % 9 == 0 {
                    String::new()
                } else {
                    format!("/page/{}", i % 6)
                }),
                Value::Float(i as f64 * 1.5),
                Value::Boolean(i % 3 == 0),
                Value::Blob(vec![(i % 255) as u8; 8]),
            ]
        })
        .collect();
    let small_batch = ColumnBatch::from_rows_analytics(&types, &small_rows).unwrap();
    let mut store_inline = Memory::new();
    let seg_inline = ColumnSegment::create_analytics(&mut store_inline, 21, &small_batch).unwrap();
    assert_eq!(
        &store_inline.pages[&seg_inline.anchor].payload[..4],
        b"CMD3"
    );
    assert_eq!(store_inline.pages.len(), 1);
    check_segment_rows(&mut store_inline, seg_inline, &small_batch);

    // 2) Multichunk CMD3 (small columns inline + large Blob in CCD1 chunks)
    let noise = random_bytes(256 * 64);
    let multi_rows: Vec<Vec<Value>> = (0..256usize)
        .map(|i| {
            let off = i * 64;
            vec![
                Value::Integer(10_000 + i as i64),
                int_u32_dense[i].clone(),
                text_u16_vals[i].clone(),
                Value::Float(i as f64 + 0.5),
                Value::Boolean(i % 2 == 1),
                Value::Blob(noise[off..off + 64].to_vec()),
            ]
        })
        .collect();
    let multi_batch = ColumnBatch::from_rows_analytics(&types, &multi_rows).unwrap();
    let mut store_multi = Memory::new();
    let seg_multi = ColumnSegment::create_analytics(&mut store_multi, 22, &multi_batch).unwrap();
    assert_eq!(&store_multi.pages[&seg_multi.anchor].payload[..4], b"CMD3");
    assert!(store_multi.pages.len() > 2);
    check_segment_rows(&mut store_multi, seg_multi, &multi_batch);

    let mut corrupt_multi = store_multi.clone();
    let chunk_id = corrupt_multi
        .pages
        .keys()
        .copied()
        .find(|&id| id != seg_multi.anchor)
        .unwrap();
    let p = corrupt_multi.pages.get_mut(&chunk_id).unwrap();
    let last = p.payload.len() - 1;
    p.payload[last] ^= 0xff;
    assert!(matches!(
        seg_multi.load_single_row_analytics(&mut corrupt_multi, 0, None),
        Err(Error::Corrupt(_))
    ));

    // 3) Legacy non-inline CMD3 (all columns in CCD1 chunks)
    let mut store_non_inline = Memory::new();
    let anchor = store_non_inline.allocate_page().unwrap();
    let raw_cols: Vec<(DataType, Vec<u8>)> = small_batch
        .columns()
        .iter()
        .map(|c| (c.data_type(), c.encode_analytics_column_bytes().unwrap()))
        .collect();
    let mut packed = Vec::new();
    let mut metas = Vec::new();
    for (dt, bytes) in &raw_cols {
        metas.push((*dt, bytes.len(), packed.len(), opendb_common::crc32c(bytes)));
        packed.extend_from_slice(bytes);
    }
    let chunk_count = packed.len().div_ceil(CHUNK_BYTES);
    let mut chunk_ids = Vec::with_capacity(chunk_count);
    for _ in 0..chunk_count {
        chunk_ids.push(store_non_inline.allocate_page().unwrap());
    }
    for (idx, chunk) in packed.chunks(CHUNK_BYTES).enumerate() {
        let mut cpayload = b"CCD1".to_vec();
        cpayload.extend_from_slice(&anchor.to_le_bytes());
        cpayload.extend_from_slice(&(idx as u32).to_le_bytes());
        cpayload.extend_from_slice(&chunk_ids.get(idx + 1).copied().unwrap_or(0).to_le_bytes());
        cpayload.extend_from_slice(&(chunk.len() as u16).to_le_bytes());
        cpayload.extend_from_slice(&0u16.to_le_bytes());
        cpayload.extend_from_slice(chunk);
        store_non_inline
            .write_owned_page(Page::new(chunk_ids[idx], COLUMN_DATA_KIND, cpayload).unwrap())
            .unwrap();
    }
    let mut mpayload = b"CMD3".to_vec();
    mpayload.extend_from_slice(&23u64.to_le_bytes());
    mpayload.extend_from_slice(&(small_batch.row_count() as u32).to_le_bytes());
    mpayload.extend_from_slice(&(metas.len() as u16).to_le_bytes());
    mpayload.extend_from_slice(&(chunk_count as u16).to_le_bytes());
    mpayload.extend_from_slice(&(packed.len() as u32).to_le_bytes());
    for (dt, len, off, crc) in metas {
        mpayload.push(dt as u8);
        mpayload.push(CMD3_COL_FLAG_RAW);
        mpayload.extend_from_slice(&0u16.to_le_bytes());
        mpayload.extend_from_slice(&(len as u32).to_le_bytes());
        mpayload.extend_from_slice(&(len as u32).to_le_bytes());
        mpayload.extend_from_slice(&(off as u32).to_le_bytes());
        mpayload.extend_from_slice(&crc.to_le_bytes());
    }
    for id in &chunk_ids {
        mpayload.extend_from_slice(&id.to_le_bytes());
    }
    store_non_inline
        .write_owned_page(Page::new(anchor, COLUMN_MANIFEST_KIND, mpayload).unwrap())
        .unwrap();
    let seg_non_inline = ColumnSegment {
        anchor,
        table_id: 23,
    };
    check_segment_rows(&mut store_non_inline, seg_non_inline, &small_batch);

    // 4) Legacy CMD1 (uncompressed) and CMD2 (LZ4 compressed) fallback
    let legacy_small = ColumnBatch::from_rows(&types, &small_rows).unwrap();
    let mut store_cmd1 = Memory::new();
    let seg_cmd1 = ColumnSegment::create(&mut store_cmd1, 24, &legacy_small).unwrap();
    assert_eq!(&store_cmd1.pages[&seg_cmd1.anchor].payload[..4], b"CMD1");
    check_segment_rows(&mut store_cmd1, seg_cmd1, &legacy_small);

    let comp_rows: Vec<Vec<Value>> = (0..1024usize)
        .map(|i| {
            vec![
                Value::Integer(i as i64),
                Value::Integer((i % 5) as i64),
                Value::Text("/repeated/compressible/url/segment".to_string()),
                Value::Float(1.25),
                Value::Boolean(i % 2 == 0),
                Value::Blob(vec![0xAA; 64]),
            ]
        })
        .collect();
    let legacy_comp = ColumnBatch::from_rows(&types, &comp_rows).unwrap();
    let mut store_cmd2 = Memory::new();
    let seg_cmd2 = ColumnSegment::create(&mut store_cmd2, 25, &legacy_comp).unwrap();
    assert_eq!(&store_cmd2.pages[&seg_cmd2.anchor].payload[..4], b"CMD2");
    check_segment_rows(&mut store_cmd2, seg_cmd2, &legacy_comp);
}

#[test]
fn analytics_integer_codecs_6_to_9_bounds_and_packed_u32() {
    use crate::IntegerSlice;

    let rows_n = 128usize;
    let u16_vals: Vec<Value> = (0..rows_n)
        .map(|i| Value::Integer(1_000 + ((i * 20_003) % 50_000) as i64))
        .collect();
    let delta16_dense: Vec<Value> = (0..rows_n)
        .map(|i| Value::Integer(5_000 + (i as i64) * 1_000 + ((i % 3) as i64) * 37))
        .collect();
    let delta16_vals: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i % 19 == 0 {
                Value::Null
            } else {
                Value::Integer(5_000 + (i as i64) * 1_000 + ((i % 3) as i64) * 37)
            }
        })
        .collect();
    let u32_vals: Vec<Value> = (0..rows_n)
        .map(|i| Value::Integer(-100_000 + ((i * 2_112_347) % 5_000_000) as i64))
        .collect();
    let delta32_vals: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i % 17 == 0 {
                Value::Null
            } else {
                Value::Integer(10_000_000 + (i as i64) * 100_000_000 + ((i % 3) as i64) * 17)
            }
        })
        .collect();

    #[derive(Clone, Copy)]
    enum ExpectedSlice {
        U16,
        U32,
        I64,
    }
    for (vals, expected_codec, expected_slice) in [
        (&u16_vals, 6u8, ExpectedSlice::U16),
        (&delta16_dense, 7u8, ExpectedSlice::U32),
        (&delta16_vals, 7u8, ExpectedSlice::I64),
        (&u32_vals, 8u8, ExpectedSlice::U32),
        (&delta32_vals, 9u8, ExpectedSlice::I64),
    ] {
        let src = ColumnVector::from_values(DataType::Integer, vals).unwrap();
        let bytes = src.encode_analytics_column_bytes().unwrap();
        let expected_flag = if src.null_count() == 0 { 0x80 } else { 0 };
        assert_eq!(bytes[1], expected_codec | expected_flag);

        let dec = ColumnVector::decode_column_with_mode(&bytes, rows_n, false, true).unwrap();
        let expected_min = vals
            .iter()
            .filter_map(|v| match v {
                Value::Integer(x) => Some(*x),
                _ => None,
            })
            .min()
            .unwrap();
        let expected_max = vals
            .iter()
            .filter_map(|v| match v {
                Value::Integer(x) => Some(*x),
                _ => None,
            })
            .max()
            .unwrap();
        assert_eq!(
            dec.integer_bounds().unwrap(),
            Some((expected_min, expected_max))
        );
        match expected_slice {
            ExpectedSlice::U16 => assert!(matches!(
                dec.integer_slice().unwrap(),
                IntegerSlice::U16 { offsets, .. } if offsets.len() == rows_n
            )),
            ExpectedSlice::U32 => assert!(matches!(
                dec.integer_slice().unwrap(),
                IntegerSlice::U32 { offsets, .. } if offsets.len() == rows_n
            )),
            ExpectedSlice::I64 => assert!(matches!(
                dec.integer_slice().unwrap(),
                IntegerSlice::I64(vals) if vals.len() == rows_n
            )),
        }
    }
}

struct CountingSliceReader<'a> {
    bytes: &'a [u8],
    bytes_read: usize,
}

impl<'a> CountingSliceReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            bytes_read: 0,
        }
    }
}

impl RawColumnReader for CountingSliceReader<'_> {
    fn len(&self) -> usize {
        self.bytes.len()
    }
    fn read_range(&mut self, offset: usize, dst: &mut [u8]) -> Result<()> {
        let sub = self
            .bytes
            .get(offset..offset + dst.len())
            .ok_or_else(|| Error::Corrupt("counting reader out of bounds".into()))?;
        self.bytes_read += dst.len();
        dst.copy_from_slice(sub);
        Ok(())
    }
}

struct CheckedMemory {
    inner: Memory,
}

impl CheckedMemory {
    fn new() -> Self {
        Self {
            inner: Memory::new(),
        }
    }
}

impl PageStore for CheckedMemory {
    fn allocate_page(&mut self) -> Result<PageId> {
        self.inner.allocate_page()
    }
    fn read_page(&mut self, id: PageId) -> Result<Page> {
        self.inner.read_page(id)
    }
    fn write_page(&mut self, page: &Page) -> Result<()> {
        self.inner.write_page(page)
    }
    fn sync(&mut self) -> Result<()> {
        self.inner.sync()
    }
    fn verifies_page_checksums(&self) -> bool {
        true
    }
}

#[test]
fn block_delta_codecs_10_11_12_roundtrip_bounds_single_value_and_corruption() {
    // Below threshold (< 1024 valid items) continues emitting codecs 7/9/1.
    let small_rows = 1023usize;
    let small_d16: Vec<Value> = (0..small_rows)
        .map(|i| Value::Integer(10_000 + (i as i64) * 100 + if i % 2 == 0 { 7 } else { -3 }))
        .collect();
    let small_d32: Vec<Value> = (0..small_rows)
        .map(|i| {
            let zig = if i % 2 == 0 {
                1_000_000_000i64
            } else {
                -999_000_000i64
            };
            Value::Integer((i as i64) * 5_000_000 + zig)
        })
        .collect();
    let small_var: Vec<Value> = (0..small_rows)
        .map(|i| Value::Integer(10_000_000_000i64 + ((i * 7919) % 500_000) as i64 * 104_729))
        .collect();
    for (vals, expected_codec) in [(&small_d16, 7u8), (&small_d32, 9u8), (&small_var, 1u8)] {
        let bytes = ColumnVector::from_values(DataType::Integer, vals)
            .unwrap()
            .encode_analytics_column_bytes()
            .unwrap();
        assert_eq!(bytes[1], expected_codec | 0x80);
    }

    // At/above 1024 items (spanning > 4 blocks of 512), both dense and nullable emit codecs 10/11/12.
    let rows_n = 2100usize;
    let d16_dense: Vec<Value> = (0..rows_n)
        .map(|i| Value::Integer(1_000_000 + (i as i64) * 200 + ((i * 13) % 500) as i64))
        .collect();
    let d32_dense: Vec<Value> = (0..rows_n)
        .map(|i| {
            let base = (i as i64) * 3_000_000;
            let osc = if i % 2 == 0 {
                1_000_000_000i64
            } else {
                -1_000_000_000i64
            };
            Value::Integer(base + osc)
        })
        .collect();
    let var_dense: Vec<Value> = (0..rows_n)
        .map(|i| Value::Integer(10_000_000_000i64 + ((i * 7919) % 500_000) as i64 * 104_729))
        .collect();

    let with_nulls = |src: &[Value]| -> Vec<Value> {
        src.iter()
            .enumerate()
            .map(|(i, v)| {
                if matches!(i, 0 | 511 | 512 | 1024 | 1536 | 2099) {
                    Value::Null
                } else {
                    v.clone()
                }
            })
            .collect()
    };

    let d16_null = with_nulls(&d16_dense);
    let d32_null = with_nulls(&d32_dense);
    let var_null = with_nulls(&var_dense);

    for (vals, expected_codec) in [
        (&d16_dense, 10u8),
        (&d16_null, 10u8),
        (&d32_dense, 11u8),
        (&d32_null, 11u8),
        (&var_dense, 12u8),
        (&var_null, 12u8),
    ] {
        let vec_src = ColumnVector::from_values(DataType::Integer, vals).unwrap();
        let bytes = vec_src.encode_analytics_column_bytes().unwrap();
        let expected_flag = if vec_src.null_count() == 0 { 0x80 } else { 0 };
        assert_eq!(
            bytes[1],
            expected_codec | expected_flag,
            "unexpected codec for {expected_codec}"
        );

        let dec = ColumnVector::decode_column_with_mode(&bytes, rows_n, false, true).unwrap();
        for (i, expected) in vals.iter().enumerate() {
            assert_eq!(
                dec.value(i).unwrap(),
                *expected,
                "full decode mismatch row {i}"
            );
        }
        let expected_min = vals
            .iter()
            .filter_map(|v| match v {
                Value::Integer(x) => Some(*x),
                _ => None,
            })
            .min()
            .unwrap();
        let expected_max = vals
            .iter()
            .filter_map(|v| match v {
                Value::Integer(x) => Some(*x),
                _ => None,
            })
            .max()
            .unwrap();
        assert_eq!(
            dec.integer_bounds().unwrap(),
            Some((expected_min, expected_max))
        );

        for row_idx in [0usize, 1, 510, 511, 512, 513, 1023, 1024, 1535, 2048, 2099] {
            let (dt, single) = ColumnVector::decode_single_value(&bytes, rows_n, row_idx).unwrap();
            assert_eq!(dt, DataType::Integer);
            assert_eq!(
                single, vals[row_idx],
                "single value mismatch at row {row_idx}"
            );

            let mut reader = CountingSliceReader::new(&bytes);
            let (rdt, rsingle) =
                ColumnVector::decode_single_value_from_reader(&mut reader, rows_n, row_idx)
                    .unwrap();
            assert_eq!(rdt, DataType::Integer);
            assert_eq!(rsingle, vals[row_idx], "reader mismatch at row {row_idx}");
            if !matches!(vals[row_idx], Value::Null) {
                assert!(
                    reader.bytes_read < bytes.len() / 2 + 256,
                    "reader read too many bytes ({} / {}) for codec {expected_codec}",
                    reader.bytes_read,
                    bytes.len()
                );
            }
        }

        // Reject truncation, trailing byte, and nonzero validity padding on block-delta codecs.
        let mut trunc = bytes.clone();
        trunc.pop();
        assert!(matches!(
            ColumnVector::decode_column_with_mode(&trunc, rows_n, false, true),
            Err(Error::Corrupt(_))
        ));
        assert!(matches!(
            ColumnVector::decode_single_value(&trunc, rows_n, 10),
            Err(Error::Corrupt(_))
        ));
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(matches!(
            ColumnVector::decode_single_value(&trailing, rows_n, 10),
            Err(Error::Corrupt(_))
        ));
        if bytes[1] & 0x80 == 0 {
            let mut bad_pad = bytes.clone();
            bad_pad[2 + rows_n.div_ceil(8) - 1] |= 0x80;
            assert!(matches!(
                ColumnVector::decode_single_value(&bad_pad, rows_n, 10),
                Err(Error::Corrupt(_))
            ));
        }
    }

    // Intra-block arithmetic overflow must be rejected on codec 10, 11, and 12.
    let overflow_10_vals: Vec<Value> = (0..1024)
        .map(|i| {
            if i == 0 {
                Value::Integer(i64::MAX - 1)
            } else {
                Value::Integer(i64::MAX - 1 - (i as i64 % 2))
            }
        })
        .collect();
    let mut c10_overflow = ColumnVector::from_values(DataType::Integer, &overflow_10_vals)
        .unwrap()
        .encode_analytics_column_bytes()
        .unwrap();
    // Set row 0 anchor to i64::MAX and first i16 delta to +1 -> overflow.
    let val_bytes = 2;
    c10_overflow[val_bytes..val_bytes + 8].copy_from_slice(&i64::MAX.to_le_bytes());
    c10_overflow[val_bytes + 8..val_bytes + 10].copy_from_slice(&1i16.to_le_bytes());
    assert!(matches!(
        ColumnVector::decode_column_with_mode(&c10_overflow, 1024, false, false),
        Err(Error::Corrupt(_))
    ));
    assert!(matches!(
        ColumnVector::decode_single_value(&c10_overflow, 1024, 1),
        Err(Error::Corrupt(_))
    ));

    // Codec 12 bad block offset table rejected cleanly.
    let mut c12_bad = ColumnVector::from_values(DataType::Integer, &var_dense)
        .unwrap()
        .encode_analytics_column_bytes()
        .unwrap();
    let vlen = 2;
    c12_bad[vlen..vlen + 4].copy_from_slice(&2u32.to_le_bytes());
    assert!(matches!(
        ColumnVector::decode_column_with_mode(&c12_bad, rows_n, false, true),
        Err(Error::Corrupt(_))
    ));
    assert!(matches!(
        ColumnVector::decode_single_value(&c12_bad, rows_n, 10),
        Err(Error::Corrupt(_))
    ));

    // Reader fast-path on large (Text, 5) blocked dictionary reads only header + block table + 1 block + code.
    let urls: Vec<Value> = (0..4096)
        .map(|i| {
            Value::Text(format!(
                "https://cdn.example.invalid/assets/bucket-{:02}/item-{:04}/bundle.js",
                i % 17,
                i % 2048
            ))
        })
        .collect();
    let url_bytes = ColumnVector::from_values(DataType::Text, &urls)
        .unwrap()
        .encode_analytics_column_bytes()
        .unwrap();
    assert_eq!(url_bytes[1], 5 | 0x80);
    let mut url_reader = CountingSliceReader::new(&url_bytes);
    let (udt, uval) =
        ColumnVector::decode_single_value_from_reader(&mut url_reader, 4096, 3001).unwrap();
    assert_eq!(udt, DataType::Text);
    assert_eq!(uval, urls[3001]);
    assert!(
        url_reader.bytes_read < url_bytes.len() / 8,
        "Text(5) reader read {} bytes out of {}",
        url_reader.bytes_read,
        url_bytes.len()
    );

    // Smaller dict (< 128) retains (Text, 4) and its lazy reader fast-path.
    let small_urls: Vec<Value> = (0..2048)
        .map(|i| {
            Value::Text(format!(
                "https://cdn.example.invalid/v{}/item-{:02}",
                i % 3,
                i % 96
            ))
        })
        .collect();
    let small_url_bytes = ColumnVector::from_values(DataType::Text, &small_urls)
        .unwrap()
        .encode_analytics_column_bytes()
        .unwrap();
    assert_eq!(small_url_bytes[1], 4 | 0x80);
    let mut small_reader = CountingSliceReader::new(&small_url_bytes);
    let (sdt, sval) =
        ColumnVector::decode_single_value_from_reader(&mut small_reader, 2048, 1234).unwrap();
    assert_eq!(sdt, DataType::Text);
    assert_eq!(sval, small_urls[1234]);
    assert!(small_reader.bytes_read < small_url_bytes.len() / 3);
}

#[test]
fn cmd3_lz4_blocks_lazy_single_row_reads_minimal_chunks_and_matches_full_load() {
    let rows_n = 16_384usize;
    let mut table_rows = Vec::with_capacity(rows_n);
    let mut rng = 0x9e37_79b9_7f4a_7c15u64;
    let mut next_rand = || -> u64 {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let mut dur = 10_000i64;
    for i in 0..rows_n {
        let id = (i + 1) as i64;
        let visitor_id = 10_000_000_000i64 + ((i * 7919) % 500_000) as i64 * 104_729;
        let url_str = if i % 4 == 0 {
            // Mix low-entropy URL strings + unique high-entropy suffix tokens so arena + codes span many chunks.
            format!(
                "https://analytics.example.org/region-{:02}/campaign-{:03}/landing-{:04}?token={:016x}",
                i % 12,
                i % 64,
                i % 1500,
                next_rand()
            )
        } else {
            format!(
                "https://analytics.example.org/v2/events/channel-{:02}/page-{:04}.html",
                i % 8,
                i % 1800
            )
        };
        let step = if i < rows_n / 2 {
            200 + ((i % 4) as i64) * 100
        } else {
            (next_rand() % 40_000) as i64 - 20_000
        };
        dur += step;
        table_rows.push(vec![
            Value::Integer(id),
            Value::Integer(visitor_id),
            Value::Text(url_str),
            Value::Integer(dur),
            Value::Text(format!("ref-{}", i % 3)),
        ]);
    }
    let schema = [
        DataType::Integer,
        DataType::Integer,
        DataType::Text,
        DataType::Integer,
        DataType::Text,
    ];
    let batch = ColumnBatch::from_rows_analytics(&schema, &table_rows).unwrap();

    let mut checked = CheckedMemory::new();
    let seg = ColumnSegment::create_analytics(&mut checked, 99, &batch).unwrap();
    let manifest_page = checked.inner.pages.get(&seg.anchor).unwrap().clone();
    assert!(manifest_page.payload.starts_with(b"CMD3"));
    let cmd3 = seg.parse_cmd3_manifest(&manifest_page.payload).unwrap();
    assert!(
        cmd3.chunk_count() >= 6,
        "expected multi-chunk CMD3 segment, got {} chunks",
        cmd3.chunk_count()
    );
    // Column 2 (url-like text) and column 3 (validity-heavy prefix + random i16 deltas) use CMD3_COL_FLAG_LZ4_BLOCKS.
    assert_eq!(cmd3.columns[2].flags, CMD3_COL_FLAG_LZ4_BLOCKS);
    assert_eq!(cmd3.columns[3].flags, CMD3_COL_FLAG_LZ4_BLOCKS);

    // Also verify a pure CMD3_COL_FLAG_RAW multi-chunk overflow column (> 8192 B incompressible payload).
    let raw_rows: Vec<Vec<Value>> = (0..256)
        .map(|i| {
            let mut blob = vec![0u8; 64];
            for chunk in blob.as_chunks_mut::<8>().0 {
                chunk.copy_from_slice(&next_rand().to_le_bytes());
            }
            vec![Value::Integer(i as i64), Value::Blob(blob)]
        })
        .collect();
    let raw_batch =
        ColumnBatch::from_rows(&[DataType::Integer, DataType::Blob], &raw_rows).unwrap();
    let mut raw_checked = CheckedMemory::new();
    let raw_seg = ColumnSegment::create_analytics(&mut raw_checked, 100, &raw_batch).unwrap();
    let raw_manifest = raw_checked
        .inner
        .pages
        .get(&raw_seg.anchor)
        .unwrap()
        .clone();
    let raw_cmd3 = raw_seg.parse_cmd3_manifest(&raw_manifest.payload).unwrap();
    assert_eq!(raw_cmd3.columns[1].flags, CMD3_COL_FLAG_RAW);
    assert!(raw_cmd3.chunk_count() >= 2);
    raw_checked.inner.reads = 0;
    let raw_single = raw_seg
        .load_single_row_analytics(&mut raw_checked, 128, Some(&[true, false]))
        .unwrap();
    assert_eq!(raw_single[0], Value::Integer(128));
    assert_eq!(raw_checked.inner.reads, 1);

    // Verify full scan still matches original batch cleanly.
    let loaded_all = seg.load_projected(&mut checked, &[]).unwrap();
    for &r in &[0usize, 511, 512, 1024, 4095, 4096, 8192, 16_383] {
        assert_eq!(loaded_all.row(r).unwrap(), table_rows[r]);
    }

    // Production lazy path (verifies_page_checksums == true) must read strictly fewer than half the chunks.
    let mask = [true, true, true, true, false];
    for &r in &[0usize, 511, 512, 4095, 4096, 8192, 16_383] {
        checked.inner.reads = 0;
        let single = seg
            .load_single_row_analytics(&mut checked, r, Some(&mask))
            .unwrap();
        assert_eq!(single[0], table_rows[r][0]);
        assert_eq!(single[1], table_rows[r][1]);
        assert_eq!(single[2], table_rows[r][2]);
        assert_eq!(single[3], table_rows[r][3]);
        assert_eq!(single[4], Value::Null);
        assert!(
            checked.inner.reads <= 1 + cmd3.chunk_count() / 2,
            "lazy read at row {r} read {} pages out of {} chunks + 1 manifest",
            checked.inner.reads,
            cmd3.chunk_count()
        );
    }

    // Legacy CRC-verified path (Memory::verifies_page_checksums == false) also matches and detects corruption.
    let single_mem = seg
        .load_single_row_analytics(&mut checked.inner, 8192, Some(&mask))
        .unwrap();
    assert_eq!(single_mem[2], table_rows[8192][2]);
    assert_eq!(single_mem[3], table_rows[8192][3]);

    // Corrupt a chunk page -> verified Memory path rejects via CRC32C.
    let mut corrupted = checked.inner.clone();
    let victim_id = cmd3.chunk_pages[0];
    let victim = corrupted.pages.get_mut(&victim_id).unwrap();
    let last_idx = victim.payload.len() - 1;
    victim.payload[last_idx] ^= 0xff;
    assert!(matches!(
        seg.load_single_row_analytics(&mut corrupted, 10, Some(&mask)),
        Err(Error::Corrupt(_))
    ));

    // Corrupt sub-block header length -> CheckedMemory rejects malformed CMD3_COL_FLAG_LZ4_BLOCKS.
    let mut bad_subblock = CheckedMemory::new();
    bad_subblock.inner = checked.inner.clone();
    let col2 = &cmd3.columns[2];
    if col2.stored_offset >= cmd3.inline_data.len() {
        let first_chunk = (col2.stored_offset - cmd3.inline_data.len()) / CHUNK_BYTES;
        let in_off = (col2.stored_offset - cmd3.inline_data.len()) % CHUNK_BYTES;
        let page = bad_subblock
            .inner
            .pages
            .get_mut(&cmd3.chunk_pages[first_chunk])
            .unwrap();
        page.payload[CHUNK_HEADER + in_off] ^= 0x01;
        assert!(matches!(
            seg.load_single_row_analytics(&mut bad_subblock, 10, Some(&mask)),
            Err(Error::Corrupt(_))
        ));
    }
}

#[test]
fn all_valid_flag_omits_bitmap_and_preserves_nullable_legacy_compat() {
    let rows_n = 16_384usize;
    let non_null_vals: Vec<Value> = (0..rows_n)
        .map(|i| Value::Text(format!("/item/{:03}/asset.js", i % 19)))
        .collect();
    let vec_nn = ColumnVector::from_values(DataType::Text, &non_null_vals).unwrap();
    let analytics_nn = vec_nn.encode_analytics_column_bytes().unwrap();
    let legacy_nn = vec_nn.encode_column_bytes().unwrap();
    assert_eq!(analytics_nn[1], 4 | 0x80);
    // Omitting the 16384/8 = 2048 B validity bitmap makes analytics_nn strictly smaller.
    assert!(analytics_nn.len() + rows_n.div_ceil(8) <= legacy_nn.len() + 64);

    let decoded =
        ColumnVector::decode_column_with_mode(&analytics_nn, rows_n, false, true).unwrap();
    assert_eq!(decoded.null_count(), 0);
    for r in [0usize, 511, 512, 8192, 16_383] {
        assert_eq!(decoded.value(r).unwrap(), non_null_vals[r]);
        let mut reader = CountingSliceReader::new(&analytics_nn);
        let (dt, val) = ColumnVector::decode_single_value_from_reader_hinted(
            &mut reader,
            rows_n,
            r,
            Some((DataType::Text, 4 | 0x80)),
        )
        .unwrap();
        assert_eq!(dt, DataType::Text);
        assert_eq!(val, non_null_vals[r]);
    }

    // Legacy 0x00 non-null encoding remains decodable through both paths.
    let decoded_legacy =
        ColumnVector::decode_column_with_mode(&legacy_nn, rows_n, false, false).unwrap();
    assert_eq!(decoded_legacy.value(100).unwrap(), non_null_vals[100]);
    let mut legacy_reader = CountingSliceReader::new(&legacy_nn);
    let (_, val_legacy) =
        ColumnVector::decode_single_value_from_reader_hinted(&mut legacy_reader, rows_n, 100, None)
            .unwrap();
    assert_eq!(val_legacy, non_null_vals[100]);

    // Nullable analytics columns still retain validity bitmaps without CODEC_ALL_VALID_FLAG.
    let mut nullable_vals = non_null_vals;
    nullable_vals[0] = Value::Null;
    nullable_vals[12_345] = Value::Null;
    let vec_null = ColumnVector::from_values(DataType::Text, &nullable_vals).unwrap();
    let analytics_null = vec_null.encode_analytics_column_bytes().unwrap();
    assert_eq!(analytics_null[1] & 0x80, 0);
    assert_eq!(
        ColumnVector::decode_single_value(&analytics_null, rows_n, 12_345).unwrap(),
        (DataType::Text, Value::Null)
    );
    assert_eq!(
        ColumnVector::decode_single_value(&analytics_null, rows_n, 7).unwrap(),
        (DataType::Text, nullable_vals[7].clone())
    );
}

#[test]
fn cmd3_codec_hint_and_legacy_8192_subblocks_roundtrip_and_reject_corrupt_reserved() {
    let rows_n = 16_384usize;
    let rows: Vec<Vec<Value>> = (0..rows_n)
        .map(|i| {
            vec![
                Value::Integer((i + 1) as i64),
                Value::Text(format!(
                    "https://cdn.example.net/static/v{}/path-{:04}/app.bundle.js",
                    i % 5,
                    i % 1700
                )),
            ]
        })
        .collect();
    let schema = [DataType::Integer, DataType::Text];
    let batch = ColumnBatch::from_rows_analytics(&schema, &rows).unwrap();
    let mut checked = CheckedMemory::new();
    let seg = ColumnSegment::create_analytics(&mut checked, 55, &batch).unwrap();
    let manifest = checked.inner.pages.get(&seg.anchor).unwrap().clone();
    let cmd3 = seg.parse_cmd3_manifest(&manifest.payload).unwrap();
    assert_eq!(cmd3.columns[0].codec_hint, Some(4 | 0x80));
    assert_eq!(cmd3.columns[1].codec_hint, Some(5 | 0x80));
    assert_eq!(cmd3.columns[1].flags, CMD3_COL_FLAG_LZ4_BLOCKS);

    // Crafted legacy CMD3 with reserved == 0 and 8192-byte LZ4 subblocks decodes cleanly.
    let col0_raw = batch.columns()[0].encode_analytics_column_bytes().unwrap();
    let col1_raw = batch.columns()[1].encode_analytics_column_bytes().unwrap();
    let mut legacy_col1 = Vec::new();
    let legacy_blocks = col1_raw.len().div_ceil(8192);
    assert!(legacy_blocks >= 2);
    legacy_col1.extend_from_slice(&(legacy_blocks as u16).to_le_bytes());
    let table_off = legacy_col1.len();
    legacy_col1.resize(table_off + legacy_blocks * 2, 0);
    for (b, chunk) in col1_raw.chunks(8192).enumerate() {
        let comp = lz4_flex::block::compress(chunk);
        let stored: &[u8] = if comp.len() < chunk.len() {
            &comp
        } else {
            chunk
        };
        legacy_col1[table_off + b * 2..table_off + b * 2 + 2]
            .copy_from_slice(&(stored.len() as u16).to_le_bytes());
        legacy_col1.extend_from_slice(stored);
    }
    let mut packed = Vec::new();
    packed.extend_from_slice(&col0_raw);
    let col1_offset = packed.len();
    packed.extend_from_slice(&legacy_col1);
    let chunk_pages: Vec<PageId> =
        (1000..1000 + packed.len().div_ceil(CHUNK_BYTES) as u64).collect();
    let mut legacy_store = CheckedMemory::new();
    let mut legacy_payload = b"CMD3".to_vec();
    legacy_payload.extend_from_slice(&55u64.to_le_bytes());
    legacy_payload.extend_from_slice(&(rows_n as u32).to_le_bytes());
    legacy_payload.extend_from_slice(&2u16.to_le_bytes());
    legacy_payload.extend_from_slice(&(chunk_pages.len() as u16).to_le_bytes());
    legacy_payload.extend_from_slice(&(packed.len() as u32).to_le_bytes());
    for (dt, flag, rlen, slen, soff, rcrc) in [
        (
            DataType::Integer,
            CMD3_COL_FLAG_RAW,
            col0_raw.len(),
            col0_raw.len(),
            0,
            crc32c(&col0_raw),
        ),
        (
            DataType::Text,
            CMD3_COL_FLAG_LZ4_BLOCKS,
            col1_raw.len(),
            legacy_col1.len(),
            col1_offset,
            crc32c(&col1_raw),
        ),
    ] {
        legacy_payload.push(dt as u8);
        legacy_payload.push(flag);
        legacy_payload.extend_from_slice(&0u16.to_le_bytes());
        legacy_payload.extend_from_slice(&(rlen as u32).to_le_bytes());
        legacy_payload.extend_from_slice(&(slen as u32).to_le_bytes());
        legacy_payload.extend_from_slice(&(soff as u32).to_le_bytes());
        legacy_payload.extend_from_slice(&rcrc.to_le_bytes());
    }
    for &id in &chunk_pages {
        legacy_payload.extend_from_slice(&id.to_le_bytes());
    }
    let legacy_anchor = 999u64;
    legacy_store
        .write_owned_page(Page::new(legacy_anchor, COLUMN_MANIFEST_KIND, legacy_payload).unwrap())
        .unwrap();
    for (idx, chunk) in packed.chunks(CHUNK_BYTES).enumerate() {
        let mut cpayload = b"CCD1".to_vec();
        cpayload.extend_from_slice(&legacy_anchor.to_le_bytes());
        cpayload.extend_from_slice(&(idx as u32).to_le_bytes());
        cpayload.extend_from_slice(&chunk_pages.get(idx + 1).copied().unwrap_or(0).to_le_bytes());
        cpayload.extend_from_slice(&(chunk.len() as u16).to_le_bytes());
        cpayload.extend_from_slice(&0u16.to_le_bytes());
        cpayload.extend_from_slice(chunk);
        legacy_store
            .write_owned_page(Page::new(chunk_pages[idx], COLUMN_DATA_KIND, cpayload).unwrap())
            .unwrap();
    }
    let legacy_seg = ColumnSegment {
        anchor: legacy_anchor,
        table_id: 55,
    };
    let legacy_row = legacy_seg
        .load_single_row_analytics(&mut legacy_store, 12_345, None)
        .unwrap();
    assert_eq!(legacy_row, rows[12_345]);

    // Invalid reserved hints must fail closed.
    for bad_reserved in [1u16, 0x0200, 0x010d, 0x01ff] {
        let mut bad_payload = manifest.payload.clone();
        bad_payload[CMD3_HEADER_BYTES + 2..CMD3_HEADER_BYTES + 4]
            .copy_from_slice(&bad_reserved.to_le_bytes());
        assert!(
            matches!(
                seg.parse_cmd3_manifest(&bad_payload),
                Err(Error::Corrupt(_))
            ),
            "bad reserved {bad_reserved:#06x} accepted"
        );
    }

    // Opt10 stores CMD3_SUBBLOCK_BYTES=8192 for compressed columns cleanly.
    assert_eq!(CMD3_SUBBLOCK_BYTES, 8192);
    assert_eq!(cmd3.columns[1].raw_len.div_ceil(8192), legacy_blocks);
    let single_opt10 = seg
        .load_single_row_analytics(&mut checked, 12_345, None)
        .unwrap();
    assert_eq!(single_opt10, rows[12_345]);
}

#[test]
fn point_segment_index_matches_analytics_manifest_and_skips_zone_maps() {
    let mut store = CheckedMemory::new();
    let batch = ColumnBatch::from_rows_analytics(
        &[DataType::Integer, DataType::Text],
        &(0..100)
            .map(|i| vec![Value::Integer(i), Value::Text(format!("tag-{}", i % 7))])
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let zm = compute_zone_maps(&batch).unwrap();
    let tzm = compute_text_zone_maps(&batch).unwrap();

    let mut manifest = AnalyticsManifest::empty(77);
    let refs: Vec<AnalyticsSegmentRef> = (1..=6u64)
        .map(|seg_id| AnalyticsSegmentRef {
            segment_id: seg_id * 10,
            segment: ColumnSegment {
                anchor: 100 + seg_id,
                table_id: 77,
            },
            rows: 100,
            live_rows: if seg_id == 4 { 90 } else { 100 },
            del_page: if seg_id == 4 { 500 } else { 0 },
            zone_maps: zm.clone(),
            text_zone_maps: tzm.clone(),
            has_text_zone_maps: seg_id % 2 == 0,
        })
        .collect();
    manifest.append_segments(refs.clone());
    let (root, _) = manifest.save(&mut store).unwrap();

    let full = AnalyticsManifest::load(&mut store, root, 77).unwrap();
    let point = PointSegmentIndex::load(&mut store, root, 77).unwrap();
    assert_eq!(point.len(), refs.len());
    for expected in &refs {
        let got_full = full.find_segment(expected.segment_id).unwrap();
        let got_point = point.find_segment(expected.segment_id).unwrap();
        assert_eq!(got_point.segment_id, got_full.segment_id);
        assert_eq!(got_point.segment, got_full.segment);
        assert_eq!(got_point.rows, got_full.rows);
        assert_eq!(got_point.del_page, got_full.del_page);
    }
    assert!(point.find_segment(15).is_none());
    assert!(PointSegmentIndex::empty(77).is_empty());

    // Tamper leaf page magic -> fails closed.
    let leaf_id = full.leaves[0].page_id;
    let mut bad_store = store.inner.clone();
    bad_store.pages.get_mut(&leaf_id).unwrap().payload[0] ^= 0xff;
    assert!(matches!(
        PointSegmentIndex::load(&mut bad_store, root, 77),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn point_read_scratch_reuses_buffers_handles_non_monotonic_chunks_and_rejects_corrupt_subblocks() {
    let mut store = CheckedMemory::new();
    let rows_a = (0..MAX_ANALYTICS_SEGMENT_ROWS)
        .map(|i| {
            let u = (i * 97) % 6000;
            vec![
                Value::Integer(i as i64),
                Value::Text(format!(
                    "/p/{u:04}/{:08x}/detail",
                    (u as u64).wrapping_mul(2_654_435_761) & 0xffff_ffff
                )),
            ]
        })
        .collect::<Vec<_>>();
    let batch_a =
        ColumnBatch::from_rows_analytics(&[DataType::Integer, DataType::Text], &rows_a).unwrap();

    // Pre-allocate non-monotonic chunk IDs (> 16 chunks) so !monotonic stack-sort dedup triggers.
    let prepared = prepare_cmd3_payload(&batch_a).unwrap().unwrap();
    assert!(prepared.chunk_count > 16 && prepared.chunk_count <= 64);
    assert_eq!(prepared.col_metas[1].flags, CMD3_COL_FLAG_LZ4_BLOCKS);
    let anchor_a = store.allocate_page().unwrap();
    let mut chunk_ids = Vec::with_capacity(prepared.chunk_count);
    for _ in 0..prepared.chunk_count {
        chunk_ids.push(store.allocate_page().unwrap());
    }
    chunk_ids.swap(0, prepared.chunk_count - 1);
    write_prepared_cmd3(&mut store, 88, anchor_a, &chunk_ids, &prepared).unwrap();
    let seg_a = ColumnSegment {
        anchor: anchor_a,
        table_id: 88,
    };

    // Second segment with fewer rows and distinct chunk data to verify chunk_cache_ids reset.
    let rows_b = (0..5_000)
        .map(|i| {
            vec![
                Value::Integer(100_000 + i as i64),
                Value::Text(format!("other-{i}")),
            ]
        })
        .collect::<Vec<_>>();
    let batch_b =
        ColumnBatch::from_rows_analytics(&[DataType::Integer, DataType::Text], &rows_b).unwrap();
    let seg_b = ColumnSegment::create_analytics(&mut store, 88, &batch_b).unwrap();

    let mut scratch = PointReadScratch::default();
    for &idx in &[0usize, 17, 4096, 12_345, MAX_ANALYTICS_SEGMENT_ROWS - 1] {
        let got_a = seg_a
            .load_single_row_analytics_with_scratch(&mut store, idx, None, &mut scratch)
            .unwrap();
        assert_eq!(got_a, rows_a[idx]);
        let b_idx = idx % rows_b.len();
        let got_b = seg_b
            .load_single_row_analytics_with_scratch(
                &mut store,
                b_idx,
                Some(&[false, true]),
                &mut scratch,
            )
            .unwrap();
        assert_eq!(got_b, vec![Value::Null, rows_b[b_idx][1].clone()]);
    }

    // Corrupt last subblock bytes of seg_a column 1 and ensure failure when read.
    let last_chunk_id = *chunk_ids.last().unwrap();
    let corrupt_page = store.inner.pages.get_mut(&last_chunk_id).unwrap();
    let last_byte = corrupt_page.payload.len() - 1;
    corrupt_page.payload[last_byte] ^= 0xff;
    assert!(matches!(
        seg_a.load_single_row_analytics_with_scratch(
            &mut store,
            MAX_ANALYTICS_SEGMENT_ROWS - 1,
            Some(&[false, true]),
            &mut scratch,
        ),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn text_codec_5_blocked_dictionary_and_projected_point_read_roundtrip_and_reject_corruption() {
    let rows_n = MAX_ANALYTICS_SEGMENT_ROWS;
    let urls: Vec<Value> = (0..rows_n)
        .map(|i| {
            if i == 17 {
                Value::Null
            } else {
                Value::Text(format!(
                    "/item/{:04}/slug-{}",
                    (i * 73) % 3200,
                    if i % 5 == 0 { "中文" } else { "web" }
                ))
            }
        })
        .collect();
    let vec = ColumnVector::from_values(DataType::Text, &urls).unwrap();
    let encoded = vec.encode_analytics_column_bytes().unwrap();
    assert_eq!(encoded[1] & 0x7f, 5);

    // Full decode matches original (both direct_dictionary and materialized) and rejects invalid tables.
    for direct in [true, false] {
        let full = ColumnVector::decode_column_with_mode(&encoded, rows_n, false, direct).unwrap();
        for &r in &[0usize, 17, 31, 32, 33, 511, 8192, rows_n - 1] {
            assert_eq!(full.value(r).unwrap(), urls[r]);
        }
    }
    let mut bad_tbl = encoded.clone();
    // Flip a block_end table entry past header + validity bitmap (16384/8 + 11).
    let tbl_off = 2 + rows_n.div_ceil(8) + 9 + 4;
    bad_tbl[tbl_off..tbl_off + 4].copy_from_slice(&0u32.to_le_bytes());
    assert!(matches!(
        ColumnVector::decode_column_with_mode(&bad_tbl, rows_n, false, true),
        Err(Error::Corrupt(_))
    ));
    assert!(matches!(
        ColumnVector::decode_single_value(&bad_tbl, rows_n, 100),
        Err(Error::Corrupt(_))
    ));

    // Projected single-row CMD3 point read writes directly into projected slots (incl. duplicates & omitted PK)
    // and verifies adaptive 1K / 4K subblocks end-to-end.
    let seg_rows: Vec<Vec<Value>> = (0..rows_n)
        .map(|i| {
            vec![
                Value::Integer((i + 1) as i64),
                Value::Integer(10_000_000_000i64 + ((i * 97) % 12_000) as i64 * 1024),
                urls[i].clone(),
                Value::Integer(1_700_000_000_000i64 + (i as i64) * 3000),
            ]
        })
        .collect();
    let schema = [
        DataType::Integer,
        DataType::Integer,
        DataType::Text,
        DataType::Integer,
    ];
    let batch = ColumnBatch::from_rows_analytics(&schema, &seg_rows).unwrap();
    let mut checked = CheckedMemory::new();
    let seg = ColumnSegment::create_analytics(&mut checked, 91, &batch).unwrap();
    let mut scratch = PointReadScratch::default();

    for &r in &[0usize, 17, 512, 8192, rows_n - 1] {
        // Projection excludes PK (col 0) and duplicates col 2.
        let proj = [2usize, 3, 2, 1];
        let mut out = vec![Value::Null; proj.len()];
        let pk_val = seg
            .load_single_row_analytics_projected_with_scratch(
                &mut checked,
                r,
                0,
                schema.len(),
                &proj,
                &mut out,
                &mut scratch,
            )
            .unwrap();
        assert_eq!(pk_val, seg_rows[r][0]);
        assert_eq!(
            out,
            vec![
                seg_rows[r][2].clone(),
                seg_rows[r][3].clone(),
                seg_rows[r][2].clone(),
                seg_rows[r][1].clone(),
            ]
        );
        // Verified fallback path (verifies_page_checksums == false) must agree identically.
        let mut out_crc = vec![Value::Null; proj.len()];
        let pk_crc = seg
            .load_single_row_analytics_projected_with_scratch(
                &mut checked.inner,
                r,
                0,
                schema.len(),
                &proj,
                &mut out_crc,
                &mut scratch,
            )
            .unwrap();
        assert_eq!(pk_crc, pk_val);
        assert_eq!(out_crc, out);
    }

    let cmd3 = seg
        .parse_cmd3_manifest(&checked.inner.pages[&seg.anchor].payload)
        .unwrap();
    checked
        .inner
        .pages
        .get_mut(&cmd3.chunk_pages[0])
        .unwrap()
        .payload[CHUNK_HEADER] ^= 0xff;
    let err = seg
        .load_single_row_analytics_projected_with_scratch(
            &mut checked.inner,
            0,
            0,
            schema.len(),
            &[2],
            &mut [Value::Null],
            &mut scratch,
        )
        .unwrap_err();
    assert!(matches!(err, Error::Corrupt(_)));
}

#[test]
fn append_segments_tail_matches_full_save_across_directory_overflow() {
    let make_seg = |seg_id: u64| -> AnalyticsSegmentRef {
        let zone_maps = (0..32u16)
            .map(|c| IntZoneMap {
                column: c,
                min: seg_id as i64,
                max: (seg_id + 10) as i64,
                has_null: false,
            })
            .collect();
        let text_zone_maps = (0..16u16)
            .map(|c| TextZoneMap {
                column: c,
                has_null: false,
                has_non_null: true,
                min_truncated: false,
                max_is_exclusive: false,
                min: vec![b'a'; 24],
                max: vec![b'z'; 24],
            })
            .collect();
        AnalyticsSegmentRef {
            segment_id: seg_id,
            segment: ColumnSegment {
                anchor: seg_id + 100,
                table_id: 7,
            },
            rows: 100,
            live_rows: 100,
            del_page: 0,
            zone_maps,
            text_zone_maps,
            has_text_zone_maps: true,
        }
    };

    let mut store_ref = Memory::new();
    let mut store_tail = Memory::new();
    let mut manifest_ref = AnalyticsManifest::empty(7);
    let mut tail_root = 0u64;

    // 1050 heavy segments (~1520B each => 2/leaf => ~525 leaves, crossing DIR_ENTRY_CAP).
    for batch_idx in 0..35u64 {
        let mut batch_ref = Vec::with_capacity(30);
        let mut batch_tail = Vec::with_capacity(30);
        for k in 0..30u64 {
            let seg = make_seg(batch_idx * 30 + k + 1);
            batch_ref.push(seg.clone());
            batch_tail.push(seg);
        }
        manifest_ref.append_segments(batch_ref);
        let (ref_root, _) = manifest_ref.save(&mut store_ref).unwrap();

        let reads_before = store_tail.reads;
        tail_root =
            AnalyticsManifest::append_segments_tail(&mut store_tail, tail_root, 7, batch_tail)
                .unwrap();
        let reads_delta = store_tail.reads - reads_before;
        if batch_idx > 0 {
            // O(dirs) + 1 tail leaf read, never all leaves!
            assert!(
                reads_delta <= 4,
                "batch {batch_idx} did {reads_delta} reads"
            );
        }
        assert!(ref_root >= 2 && tail_root >= 2);
    }

    let loaded_ref = AnalyticsManifest::load(&mut store_ref, manifest_ref.root, 7).unwrap();
    let loaded_tail = AnalyticsManifest::load(&mut store_tail, tail_root, 7).unwrap();
    assert!(loaded_tail.dir_pages.len() >= 2);
    assert_eq!(loaded_tail.leaves.len(), loaded_ref.leaves.len());
    for (a, b) in loaded_ref.leaves.iter().zip(&loaded_tail.leaves) {
        assert_eq!(a.segments, b.segments);
    }
}

#[test]
fn analytics_column_stager_matches_reference_encoding_sorting_and_truncate() {
    use opendb_common::RecordValue;

    let types = [
        DataType::Integer,
        DataType::Text,
        DataType::Text,
        DataType::Float,
        DataType::Boolean,
        DataType::Blob,
    ];
    let nullable = [false, false, true, true, false, true];

    // Include 300 distinct values on col 1 (> 256 to exercise ArenaU16 + blocked dict)
    // and < 20 on col 2 with NULLs (ArenaU8 + validity bitmap).
    let mut rows_vec: Vec<Vec<Value>> = Vec::with_capacity(320);
    for i in 0..320usize {
        let host = format!("host_{:04}", (319 - i) % 300);
        let region = if i % 7 == 0 {
            Value::Null
        } else {
            Value::Text(format!("reg_{}", i % 5))
        };
        let flt = if i % 11 == 0 {
            Value::Null
        } else {
            Value::Float((i as f64) * 1.5)
        };
        let blb = if i % 5 == 0 {
            Value::Null
        } else {
            Value::Blob(vec![(i % 251) as u8; 4])
        };
        rows_vec.push(vec![
            Value::Integer((320 - i) as i64),
            Value::Text(host),
            region,
            flt,
            Value::Boolean(i % 2 == 0),
            blb,
        ]);
    }

    let mut stager = AnalyticsColumnStager::new(&types, &nullable, 400).unwrap();
    let mut buf = Vec::with_capacity(6);
    for (idx, row) in rows_vec.iter().enumerate() {
        buf.clear();
        for v in row {
            buf.push(RecordValue::from(v));
        }
        stager.push_record_values(&buf).unwrap();
        if idx == 100 {
            let saved_rows = stager.len();
            let saved_exp = stager.expanded_bytes();
            let bad_extra = [
                RecordValue::Integer(9999),
                RecordValue::Text("transient_bad_host"),
                RecordValue::Text("transient_reg"),
                RecordValue::Float(1.0),
                RecordValue::Boolean(true),
                RecordValue::Blob(b"bad"),
            ];
            stager.push_record_values(&bad_extra).unwrap();
            assert_eq!(stager.len(), saved_rows + 1);
            stager.truncate(saved_rows, saved_exp);
            assert_eq!(stager.len(), saved_rows);
            assert_eq!(stager.expanded_bytes(), saved_exp);
        }
    }

    assert!(!stager.is_sorted_by_cols(&[1], 0));
    stager.sort_by_cols(&[1], 0);
    assert!(stager.is_sorted_by_cols(&[1], 0));

    let mut sorted_ref = rows_vec.clone();
    sorted_ref.sort_by(|a, b| {
        let Value::Text(sa) = &a[1] else {
            unreachable!()
        };
        let Value::Text(sb) = &b[1] else {
            unreachable!()
        };
        let Value::Integer(ia) = &a[0] else {
            unreachable!()
        };
        let Value::Integer(ib) = &b[0] else {
            unreachable!()
        };
        sa.cmp(sb).then_with(|| ia.cmp(ib))
    });

    // Verify ROW1 encode_row_into matches sorted reference rows.
    let mut row_bytes = Vec::new();
    for (i, expected) in sorted_ref.iter().enumerate() {
        row_bytes.clear();
        stager.encode_row_into(i, &mut row_bytes).unwrap();
        assert_eq!(opendb_common::decode_record(&row_bytes).unwrap(), *expected);
    }

    let ref_batch = ColumnBatch::from_rows_analytics(&types, &sorted_ref).unwrap();
    let staged_batch = stager.into_column_batch().unwrap();
    assert_eq!(staged_batch.row_count(), ref_batch.row_count());

    for (c_ref, c_staged) in ref_batch.columns().iter().zip(staged_batch.columns()) {
        assert_eq!(
            c_staged.encode_analytics_column_bytes().unwrap(),
            c_ref.encode_analytics_column_bytes().unwrap()
        );
        if c_ref.data_type() == DataType::Text {
            assert_eq!(
                c_staged.text_bounds().unwrap(),
                c_ref.text_bounds().unwrap()
            );
        }
    }

    let mut store = Memory::new();
    let seg = ColumnSegment::create_analytics(&mut store, 1, &staged_batch).unwrap();
    let loaded = seg.load_projected_analytics(&mut store, &[]).unwrap();
    assert_eq!(loaded.row_count(), sorted_ref.len());
    for (r, expected) in sorted_ref.iter().enumerate() {
        assert_eq!(loaded.row(r).unwrap(), *expected);
    }
}

#[test]
fn opt14_bitpacked_u8_all_widths_roundtrip_sparse_and_corruption() {
    use crate::IntegerSlice;

    let rows = 600usize;
    for max_off in [1u8, 3, 7, 15, 31, 63, 100, 127] {
        let base = -500_000i64 + i64::from(max_off) * 13;
        let vals: Vec<Value> = (0..rows)
            .map(|r| {
                let off = if r == 0 {
                    0
                } else if r == 1 {
                    max_off
                } else {
                    ((r * 37) % usize::from(max_off + 1)) as u8
                };
                Value::Integer(base + i64::from(off))
            })
            .collect();
        let vec = ColumnVector::from_values(DataType::Integer, &vals).unwrap();
        let raw = vec.encode_analytics_column_bytes().unwrap();
        assert_eq!(raw[0], DataType::Integer as u8);
        assert_eq!(raw[1], 3 | 0x80, "max_off={max_off} must pick BitPackedU8");

        let direct = ColumnVector::decode_column_with_mode(&raw, rows, false, true).unwrap();
        assert!(
            matches!(direct.integer_slice().unwrap(), IntegerSlice::U8 { base: b, .. } if b == base)
        );
        let materialized = ColumnVector::decode_column_with_mode(&raw, rows, false, false).unwrap();
        for (r, expected) in vals.iter().enumerate() {
            assert_eq!(&direct.value(r).unwrap(), expected);
            assert_eq!(&materialized.value(r).unwrap(), expected);
            assert_eq!(
                ColumnVector::decode_single_value(&raw, rows, r).unwrap(),
                (DataType::Integer, expected.clone())
            );
        }

        let picked = [0usize, 1, 7, 63, 255, 599];
        let sparse = ColumnVector::decode_selected_from_raw(&raw, rows, &picked).unwrap();
        for (i, &r) in picked.iter().enumerate() {
            assert_eq!(sparse.value(i).unwrap(), vals[r]);
        }

        // Corrupt bit_width mismatch -> Err(Corrupt)
        let mut bad_bw = raw.clone();
        bad_bw[11] = 8;
        assert!(matches!(
            ColumnVector::decode_column_with_mode(&bad_bw, rows, false, true),
            Err(Error::Corrupt(_))
        ));
        assert!(matches!(
            ColumnVector::decode_single_value(&bad_bw, rows, 0),
            Err(Error::Corrupt(_))
        ));

        // Corrupt nonzero padding bits when (rows * bw) % 8 != 0.
        let bw = (8 - max_off.leading_zeros()) as usize;
        if !(rows * bw).is_multiple_of(8) {
            let mut bad_pad = raw.clone();
            let last = bad_pad.last_mut().unwrap();
            *last |= 0x80;
            assert!(matches!(
                ColumnVector::decode_column_with_mode(&bad_pad, rows, false, true),
                Err(Error::Corrupt(_))
            ));
            assert!(matches!(
                ColumnVector::decode_selected_from_raw(&bad_pad, rows, &picked),
                Err(Error::Corrupt(_))
            ));
        }

        // Corrupt out-of-range offset (> max_off) when max_off < (1 << bw) - 1.
        if usize::from(max_off) + 1 < (1usize << bw) {
            let mut bad_range = raw.clone();
            // Flip bits for row 0 (low `bw` bits of byte 12) to `max_off + 1` or 0x7f.
            bad_range[12] |= (1u8 << bw) - 1;
            assert!(matches!(
                ColumnVector::decode_column_with_mode(&bad_range, rows, false, true),
                Err(Error::Corrupt(_))
            ));
            assert!(matches!(
                ColumnVector::decode_single_value(&bad_range, rows, 0),
                Err(Error::Corrupt(_))
            ));
        }
    }
}

#[test]
fn opt14_text_codec_6_rle_sorted_dict_roundtrip_sparse_and_corruption() {
    let rows = 1024usize;
    let vals_u8: Vec<Value> = (0..rows)
        .map(|r| Value::Text(format!("zone-{:02}", r / 64)))
        .collect();
    let vals_u16: Vec<Value> = (0..rows)
        .map(|r| Value::Text(format!("host-{:03}", r / 3)))
        .collect();

    for (vals, expect_sorted_codes) in [(&vals_u8, true), (&vals_u16, true)] {
        let vec = ColumnVector::from_values(DataType::Text, vals).unwrap();
        let raw = vec.encode_analytics_column_bytes().unwrap();
        assert_eq!(raw[0], DataType::Text as u8);
        assert_eq!(raw[1], 6 | 0x80, "expected Text Codec 6 RleSortedDict");

        let direct = ColumnVector::decode_column_with_mode(&raw, rows, false, true).unwrap();
        assert!(direct.dict_is_sorted());
        assert_eq!(direct.dict_codes_sorted(), expect_sorted_codes);
        assert!(direct.dict_arena().is_some());

        for r in [0usize, 1, 63, 64, 511, 1023] {
            assert_eq!(&direct.value(r).unwrap(), &vals[r]);
            assert_eq!(
                ColumnVector::decode_single_value(&raw, rows, r).unwrap(),
                (DataType::Text, vals[r].clone())
            );
        }

        let picked: Vec<usize> = (0..rows).step_by(29).collect();
        let sparse = ColumnVector::decode_selected_from_raw(&raw, rows, &picked).unwrap();
        assert!(sparse.dict_is_sorted());
        for (i, &r) in picked.iter().enumerate() {
            assert_eq!(sparse.value(i).unwrap(), vals[r]);
        }

        // Corrupt claimed sorted codes flag when unsorted or corrupt checkpoint.
        let mut bad_ckpt = raw.clone();
        // header is 2 bytes + 20 bytes meta => dict starts at 22; corrupt magic length at end.
        bad_ckpt.pop();
        assert!(matches!(
            ColumnVector::decode_column_with_mode(&bad_ckpt, rows, false, true),
            Err(Error::Corrupt(_))
        ));
    }
}

#[test]
fn opt14_vectors_gather_adaptive_lz4_and_sparse_cmd3_load() {
    // 1. Direct vector constructors and ColumnBatch::from_vectors > MAX_ANALYTICS_SEGMENT_ROWS
    let wide_rows = MAX_ANALYTICS_SEGMENT_ROWS + 3_000;
    let ints: Vec<i64> = (0..wide_rows).map(|i| i as i64 * 10).collect();
    let flts: Vec<f64> = (0..wide_rows).map(|i| i as f64 * 0.5).collect();
    let arena: std::sync::Arc<str> = std::sync::Arc::from("alphabeta");
    let offsets = vec![0u32, 5, 9];
    let codes: Vec<u8> = (0..wide_rows).map(|i| (i % 2) as u8).collect();
    let v_int = ColumnVector::from_integers(ints);
    let v_flt = ColumnVector::from_valid_floats(flts);
    let v_txt = ColumnVector::from_arena_dict_u8(arena, offsets, codes, true, false).unwrap();
    let wide_batch = ColumnBatch::from_vectors(vec![v_int, v_flt, v_txt], wide_rows).unwrap();
    assert_eq!(wide_batch.row_count(), wide_rows);
    assert_eq!(
        wide_batch.row(wide_rows - 1).unwrap()[0],
        Value::Integer((wide_rows - 1) as i64 * 10)
    );

    // 2. End-to-end CMD3 adaptive whole-column LZ4 on <= 32 KiB repeating Text + BitPackedU8 + sparse Stage-2
    let seg_rows = 10_000usize;
    let schema = [
        DataType::Integer,
        DataType::Integer,
        DataType::Text,
        DataType::Text,
        DataType::Integer,
    ];
    let table_rows: Vec<Vec<Value>> = (0..seg_rows)
        .map(|r| {
            let h = r % 500;
            vec![
                Value::Integer((r / 500) as i64 * 1000),
                Value::Integer(r as i64),
                Value::Text(format!("host_{h:04}")),
                Value::Text(format!("us-east-{}", h % 4)),
                Value::Integer(((r * 13) % 101) as i64),
            ]
        })
        .collect();
    let batch = ColumnBatch::from_rows_analytics(&schema, &table_rows).unwrap();
    let mut store = CheckedMemory::new();
    let segs =
        ColumnSegment::create_analytics_batch_owned(&mut store, 77, vec![batch.clone()]).unwrap();
    let seg = segs[0];

    let ParsedSegmentManifest::Cmd3(cmd3) = seg.read_manifest_zero_copy(&mut store).unwrap() else {
        panic!("expected CMD3 manifest");
    };
    // Hostname column (~15 KB with 500 repeating hosts) shrinks cleanly via whole-column LZ4!
    assert_eq!(cmd3.columns[2].flags, CMD3_COL_FLAG_LZ4);
    assert_eq!(cmd3.columns[4].codec_hint, Some(3 | 0x80));

    // Zero-copy full projected load
    let loaded = seg
        .load_projected_analytics_with_manifest(
            &mut store,
            &ParsedSegmentManifest::Cmd3(cmd3.clone()),
            &[],
        )
        .unwrap();
    assert_eq!(loaded.row_count(), seg_rows);
    for &r in &[0usize, 1, 499, 500, 9999] {
        assert_eq!(loaded.row(r).unwrap(), table_rows[r]);
    }

    // Sparse load <= 16 rows and 17..=384 rows across RAW, LZ4, and Sequence columns
    let missing = [false, true, true, true, true];
    let small_sel = [3usize, 500, 503, 9998];
    let small_cols = seg
        .load_selected_rows_cmd3(&mut store, &cmd3, &missing, &small_sel, false, None)
        .unwrap();
    assert_eq!(small_cols.len(), 4);
    for (i, &r) in small_sel.iter().enumerate() {
        for (col_idx, vec) in &small_cols {
            assert_eq!(vec.value(i).unwrap(), table_rows[r][*col_idx]);
        }
    }

    let mid_sel: Vec<usize> = (10..seg_rows).step_by(43).collect();
    let mid_cols = seg
        .load_selected_rows_cmd3(&mut store, &cmd3, &missing, &mid_sel, true, None)
        .unwrap();
    for (i, &r) in mid_sel.iter().enumerate() {
        for (col_idx, vec) in &mid_cols {
            assert_eq!(vec.value(i).unwrap(), table_rows[r][*col_idx]);
        }
    }

    // ColumnVector::gather on dictionary & sequence/packed vectors
    let g_host = loaded.columns()[2].gather(&small_sel).unwrap();
    let g_metric = loaded.columns()[4].gather(&small_sel).unwrap();
    assert!(g_host.dict_is_sorted());
    for (i, &r) in small_sel.iter().enumerate() {
        assert_eq!(g_host.value(i).unwrap(), table_rows[r][2]);
        assert_eq!(g_metric.value(i).unwrap(), table_rows[r][4]);
    }
}

#[test]
fn opt14b_codec12_block_delta_varint_sparse_decode_and_corruption() {
    let rows = 1500usize;
    let mut vals = Vec::with_capacity(rows);
    let mut cur = 1_000_000_000i64;
    for i in 0..rows {
        let delta = if i % 256 == 0 {
            10_000_000_000i64
        } else if i % 3 == 0 {
            -17
        } else {
            42 + (i as i64 % 5)
        };
        cur += delta;
        vals.push(cur);
    }
    let vec = ColumnVector::from_integers(vals.clone());
    let raw = vec.encode_analytics_column_bytes().unwrap();
    assert_eq!(raw[1], 12 | 0x80, "expected BlockDeltaVarint codec 12");

    let selected: Vec<usize> = [0, 1, 255, 256, 257, 700, 1024, 1499].into_iter().collect();
    let sparse = ColumnVector::decode_selected_from_raw(&raw, rows, &selected).unwrap();
    assert_eq!(sparse.len(), selected.len());
    for (i, &r) in selected.iter().enumerate() {
        assert_eq!(sparse.value(i).unwrap(), Value::Integer(vals[r]));
    }

    // Corrupt a block end offset and verify rejection.
    let mut bad_hdr = raw.clone();
    bad_hdr[2] = 1;
    assert!(ColumnVector::decode_selected_from_raw(&bad_hdr, rows, &selected).is_err());

    // Corrupt a varint block body by appending trailing byte inside block 0 (adjusting all block ends by +1 fails exact block len).
    let blocks = rows.div_ceil(128);
    let mut bad_block = Vec::with_capacity(raw.len() + 1);
    bad_block.extend_from_slice(&raw[..2]);
    let data_start = 2 + blocks * 4;
    let mut end0 = u32::from_le_bytes(raw[2..6].try_into().unwrap()) + 1;
    for b in 0..blocks {
        let off = 2 + b * 4;
        let orig = u32::from_le_bytes(raw[off..off + 4].try_into().unwrap());
        let bumped = if b == 0 { end0 } else { orig + 1 };
        bad_block.extend_from_slice(&bumped.to_le_bytes());
    }
    let first_end = usize::try_from(end0 - 1).unwrap();
    bad_block.extend_from_slice(&raw[data_start..data_start + first_end]);
    bad_block.push(0);
    bad_block.extend_from_slice(&raw[data_start + first_end..]);
    let _ = &mut end0;
    assert!(ColumnVector::decode_selected_from_raw(&bad_block, rows, &[0, 5]).is_err());
}

#[test]
fn cmd2_fallback_round_trips_max_analytics_segment_rows() {
    fn splitmix64(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    }
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-";
    let n = MAX_ANALYTICS_SEGMENT_ROWS;
    let schema = [DataType::Integer, DataType::Text];
    let table_rows: Vec<Vec<Value>> = (0..n)
        .map(|r| {
            let mut s = splitmix64(r as u64 ^ 0x7777);
            let mut text = String::with_capacity(280);
            for _ in 0..28 {
                s = splitmix64(s);
                let mut w = s;
                for _ in 0..10 {
                    text.push(ALPHABET[(w & 63) as usize] as char);
                    w >>= 6;
                }
            }
            vec![Value::Integer(r as i64), Value::Text(text)]
        })
        .collect();
    let batch = ColumnBatch::from_rows_analytics(&schema, &table_rows).unwrap();
    let mut store = CheckedMemory::new();
    let segs = ColumnSegment::create_analytics_batch_owned(&mut store, 99, vec![batch]).unwrap();
    let seg = segs[0];
    assert!(matches!(
        seg.read_manifest_zero_copy(&mut store).unwrap(),
        ParsedSegmentManifest::Legacy
    ));

    let full = seg.load(&mut store).unwrap();
    assert_eq!(full.row_count(), n);
    assert_eq!(full.row(0).unwrap(), table_rows[0]);
    assert_eq!(full.row(n - 1).unwrap(), table_rows[n - 1]);

    let proj = seg
        .load_projected_analytics(&mut store, &[true, false])
        .unwrap();
    assert_eq!(proj.row_count(), n);
    assert_eq!(proj.row(0).unwrap()[0], Value::Integer(0));
    assert_eq!(proj.row(n - 1).unwrap()[0], Value::Integer((n - 1) as i64));

    let all_a = seg.load_projected_analytics(&mut store, &[]).unwrap();
    assert_eq!(all_a.row_count(), n);
    assert_eq!(all_a.row(n - 1).unwrap(), table_rows[n - 1]);
}
