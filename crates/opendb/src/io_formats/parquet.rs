//! Pure safe Rust Apache Parquet reader and writer (Thrift TCompactProtocol, Snappy/LZ4_RAW/Uncompressed, RLE/Plain/Dict/Delta).
use super::{FormatOptions, ParquetCodec, TableData};
use chrono::{DateTime, Duration, NaiveDate};
use opendb_common::{DataType, Error, Result, Value};
use std::path::Path;

const MAGIC: &[u8; 4] = b"PAR1";
const MAX_PARQUET_FILE_BYTES: usize = 512 * 1024 * 1024;
const MAX_PARQUET_ROWS: usize = 8_000_000;
const MAX_UNCOMPRESSED_PAGE_BYTES: usize = 64 * 1024 * 1024;
const ROW_GROUP_TARGET_ROWS: usize = 65_536;

// Physical types
const TYPE_BOOLEAN: i32 = 0;
const TYPE_INT32: i32 = 1;
const TYPE_INT64: i32 = 2;
const TYPE_INT96: i32 = 3;
const TYPE_FLOAT: i32 = 4;
const TYPE_DOUBLE: i32 = 5;
const TYPE_BYTE_ARRAY: i32 = 6;
const TYPE_FIXED_LEN_BYTE_ARRAY: i32 = 7;

// Converted types
const CONV_UTF8: i32 = 0;
const CONV_DECIMAL: i32 = 5;
const CONV_DATE: i32 = 6;
const CONV_TIMESTAMP_MILLIS: i32 = 9;
const CONV_TIMESTAMP_MICROS: i32 = 10;
const CONV_UINT_8: i32 = 11;
const CONV_UINT_16: i32 = 12;
const CONV_UINT_32: i32 = 13;
const CONV_UINT_64: i32 = 14;
const CONV_INT_8: i32 = 15;
const CONV_INT_16: i32 = 16;
const CONV_INT_32: i32 = 17;
const CONV_INT_64: i32 = 18;

// Repetition types
const REP_OPTIONAL: i32 = 1;

// Encodings
const ENC_PLAIN: i32 = 0;
const ENC_PLAIN_DICTIONARY: i32 = 2;
const ENC_RLE: i32 = 3;
const ENC_DELTA_BINARY_PACKED: i32 = 5;
const ENC_DELTA_LENGTH_BYTE_ARRAY: i32 = 6;
const ENC_DELTA_BYTE_ARRAY: i32 = 7;
const ENC_RLE_DICTIONARY: i32 = 8;
const ENC_BYTE_STREAM_SPLIT: i32 = 9;

// Codecs
const CODEC_UNCOMPRESSED: i32 = 0;
const CODEC_SNAPPY: i32 = 1;
const CODEC_LZ4: i32 = 5;
const CODEC_LZ4_RAW: i32 = 7;

// Page types
const PAGE_DATA: i32 = 0;
const PAGE_DICTIONARY: i32 = 2;
const PAGE_DATA_V2: i32 = 3;

#[derive(Clone, Debug, Default)]
struct SchemaElement {
    phys_type: Option<i32>,
    type_length: Option<i32>,
    repetition_type: Option<i32>,
    name: String,
    num_children: Option<i32>,
    converted_type: Option<i32>,
    scale: Option<i32>,
    logical_string: bool,
    logical_date: bool,
    logical_timestamp: bool,
    logical_timestamp_unit: Option<u8>,
    logical_decimal_scale: Option<i32>,
    logical_int: Option<(i8, bool)>,
}

#[derive(Clone, Debug, Default)]
struct ColumnMetaData {
    phys_type: i32,
    codec: i32,
    num_values: i64,
    data_page_offset: i64,
    dictionary_page_offset: Option<i64>,
    total_compressed_size: i64,
}

#[derive(Clone, Debug, Default)]
struct ColumnChunk {
    meta_data: ColumnMetaData,
}

#[derive(Clone, Debug, Default)]
struct RowGroup {
    columns: Vec<ColumnChunk>,
    num_rows: i64,
}

#[derive(Clone, Debug, Default)]
struct FileMetaData {
    schema: Vec<SchemaElement>,
    num_rows: i64,
    row_groups: Vec<RowGroup>,
}

#[derive(Clone, Debug, Default)]
struct DataPageHeader {
    num_values: i32,
    encoding: i32,
}

#[derive(Clone, Debug, Default)]
struct DictionaryPageHeader {
    num_values: i32,
    encoding: i32,
}

#[derive(Clone, Debug, Default)]
struct DataPageHeaderV2 {
    num_values: i32,
    encoding: i32,
    definition_levels_byte_length: i32,
    repetition_levels_byte_length: i32,
    is_compressed: bool,
}

#[derive(Clone, Debug, Default)]
struct PageHeader {
    page_type: i32,
    uncompressed_page_size: i32,
    compressed_page_size: i32,
    data_page_header: Option<DataPageHeader>,
    dictionary_page_header: Option<DictionaryPageHeader>,
    data_page_header_v2: Option<DataPageHeaderV2>,
}

pub(super) fn read_parquet_file(path: &Path) -> Result<TableData> {
    let bytes = std::fs::read(path)
        .map_err(|e| Error::Invalid(format!("failed to read Parquet '{}': {e}", path.display())))?;
    read_parquet_bytes(&bytes)
}

pub(super) fn read_parquet_bytes(bytes: &[u8]) -> Result<TableData> {
    if bytes.len() < 12 || &bytes[..4] != MAGIC || &bytes[bytes.len() - 4..] != MAGIC {
        return Err(Error::Corrupt(
            "invalid Parquet file magic header/footer".into(),
        ));
    }
    if bytes.len() > MAX_PARQUET_FILE_BYTES {
        return Err(Error::Invalid("Parquet file exceeds memory limit".into()));
    }

    let len_off = bytes.len() - 8;
    let footer_len = u32::from_le_bytes(bytes[len_off..len_off + 4].try_into().unwrap()) as usize;
    if footer_len == 0 || footer_len > len_off - 4 {
        return Err(Error::Corrupt("invalid Parquet footer length".into()));
    }
    let meta_bytes = &bytes[len_off - footer_len..len_off];
    let mut r = ThriftReader::new(meta_bytes);
    let meta = parse_file_metadata(&mut r)?;

    let Some(root) = meta.schema.first() else {
        return Err(Error::Corrupt("Parquet schema is empty".into()));
    };
    let num_cols = usize::try_from(root.num_children.unwrap_or(0))
        .map_err(|_| Error::Corrupt("invalid Parquet schema child count".into()))?;
    if meta.schema.len() != 1 + num_cols {
        return Err(Error::Unsupported(
            "nested/group Parquet columns are not supported yet".into(),
        ));
    }
    let leaf_schemas = &meta.schema[1..];
    for s in leaf_schemas {
        if s.num_children.is_some_and(|c| c > 0) || s.repetition_type == Some(2) {
            return Err(Error::Unsupported(
                "nested/REPEATED Parquet columns are not supported yet".into(),
            ));
        }
    }

    let columns: Vec<(String, DataType)> = leaf_schemas
        .iter()
        .map(|s| Ok((s.name.clone(), map_parquet_type(s)?)))
        .collect::<Result<Vec<_>>>()?;

    let total_rows = usize::try_from(meta.num_rows.max(0))
        .map_err(|_| Error::Invalid("Parquet row count overflow".into()))?;
    if total_rows > MAX_PARQUET_ROWS {
        return Err(Error::Invalid("Parquet row count exceeds limit".into()));
    }

    let mut all_rows: Vec<Vec<Value>> = Vec::with_capacity(total_rows.min(1024));
    for rg in &meta.row_groups {
        if rg.columns.len() != leaf_schemas.len() {
            return Err(Error::Corrupt(
                "Parquet RowGroup column count mismatch".into(),
            ));
        }
        let rg_rows = usize::try_from(rg.num_rows)
            .map_err(|_| Error::Corrupt("invalid Parquet RowGroup row count".into()))?;
        if rg_rows == 0 {
            continue;
        }
        let mut col_vals = Vec::with_capacity(leaf_schemas.len());
        for (c_idx, chunk) in rg.columns.iter().enumerate() {
            let vals = decode_column_chunk(bytes, &leaf_schemas[c_idx], &chunk.meta_data, rg_rows)?;
            if vals.len() != rg_rows {
                return Err(Error::Corrupt(
                    "Parquet column decoded row count mismatch".into(),
                ));
            }
            col_vals.push(vals);
        }
        for r_idx in 0..rg_rows {
            if all_rows.len() >= MAX_PARQUET_ROWS {
                return Err(Error::Invalid("Parquet row count exceeds limit".into()));
            }
            let mut row = Vec::with_capacity(leaf_schemas.len());
            for c_vec in &col_vals {
                row.push(c_vec[r_idx].clone());
            }
            all_rows.push(row);
        }
    }

    Ok(TableData {
        columns,
        rows: all_rows,
    })
}

fn map_parquet_type(s: &SchemaElement) -> Result<DataType> {
    let pt = s
        .phys_type
        .ok_or_else(|| Error::Corrupt("Parquet leaf schema missing physical type".into()))?;
    if s.logical_decimal_scale.is_some() || s.converted_type == Some(CONV_DECIMAL) {
        return Ok(DataType::Float);
    }
    if s.logical_date || s.converted_type == Some(CONV_DATE) {
        return Ok(DataType::Text);
    }
    if s.logical_timestamp
        || matches!(
            s.converted_type,
            Some(CONV_TIMESTAMP_MILLIS | CONV_TIMESTAMP_MICROS)
        )
    {
        return Ok(DataType::Text);
    }
    Ok(match pt {
        TYPE_BOOLEAN => DataType::Boolean,
        TYPE_INT32 | TYPE_INT64 => DataType::Integer,
        TYPE_FLOAT | TYPE_DOUBLE => DataType::Float,
        TYPE_INT96 => DataType::Text,
        TYPE_BYTE_ARRAY | TYPE_FIXED_LEN_BYTE_ARRAY => {
            if s.logical_string || s.converted_type == Some(CONV_UTF8) {
                DataType::Text
            } else {
                DataType::Blob
            }
        }
        _ => return Err(Error::Unsupported("Parquet physical type".into())),
    })
}

fn decode_column_chunk(
    file: &[u8],
    schema: &SchemaElement,
    meta: &ColumnMetaData,
    expected_rows: usize,
) -> Result<Vec<Value>> {
    let start = match meta.dictionary_page_offset {
        Some(d) if d >= 0 => d.min(meta.data_page_offset),
        _ => meta.data_page_offset,
    };
    let start = usize::try_from(start)
        .map_err(|_| Error::Corrupt("negative Parquet column offset".into()))?;
    if start >= file.len().saturating_sub(8) {
        return Err(Error::Corrupt("Parquet column offset out of bounds".into()));
    }
    let chunk_limit = if meta.total_compressed_size > 0 {
        start
            .saturating_add(usize::try_from(meta.total_compressed_size).unwrap_or(usize::MAX))
            .min(file.len() - 8)
    } else {
        file.len() - 8
    };

    let max_def = if schema.repetition_type == Some(REP_OPTIONAL) {
        1u8
    } else {
        0u8
    };
    let phys_type = meta.phys_type;
    let type_len = usize::try_from(schema.type_length.unwrap_or(0)).unwrap_or(0);

    let mut pos = start;
    let mut dictionary: Option<Vec<Value>> = None;
    let mut out = Vec::with_capacity(expected_rows);

    while out.len() < expected_rows && pos < chunk_limit {
        let mut hr = ThriftReader::new(&file[pos..chunk_limit]);
        let hdr = parse_page_header(&mut hr)?;
        let header_len = hr.pos;
        pos += header_len;

        let comp_len = usize::try_from(hdr.compressed_page_size)
            .map_err(|_| Error::Corrupt("invalid Parquet compressed page size".into()))?;
        let uncomp_len = usize::try_from(hdr.uncompressed_page_size)
            .map_err(|_| Error::Corrupt("invalid Parquet uncompressed page size".into()))?;
        if uncomp_len > MAX_UNCOMPRESSED_PAGE_BYTES {
            return Err(Error::Invalid("Parquet page size exceeds limit".into()));
        }
        if pos
            .checked_add(comp_len)
            .is_none_or(|end| end > chunk_limit)
        {
            return Err(Error::Corrupt("truncated Parquet page payload".into()));
        }
        let raw_payload = &file[pos..pos + comp_len];
        pos += comp_len;

        match hdr.page_type {
            PAGE_DICTIONARY => {
                let dh = hdr
                    .dictionary_page_header
                    .ok_or_else(|| Error::Corrupt("missing DictionaryPageHeader".into()))?;
                if !matches!(dh.encoding, ENC_PLAIN | ENC_PLAIN_DICTIONARY) {
                    return Err(Error::Unsupported(
                        "Parquet dictionary page encoding".into(),
                    ));
                }
                let dict_n = usize::try_from(dh.num_values)
                    .map_err(|_| Error::Corrupt("invalid dictionary value count".into()))?;
                let uncompressed = decompress_page(raw_payload, meta.codec, uncomp_len)?;
                let mut vr = uncompressed.as_slice();
                let dict_vals = decode_plain_values(&mut vr, phys_type, type_len, schema, dict_n)?;
                dictionary = Some(dict_vals);
            }
            PAGE_DATA => {
                let dph = hdr
                    .data_page_header
                    .ok_or_else(|| Error::Corrupt("missing DataPageHeader".into()))?;
                let page_vals = usize::try_from(dph.num_values)
                    .map_err(|_| Error::Corrupt("invalid DataPage value count".into()))?;
                if out.len() + page_vals > expected_rows {
                    return Err(Error::Corrupt(
                        "Parquet DataPage exceeds RowGroup size".into(),
                    ));
                }
                let uncompressed = decompress_page(raw_payload, meta.codec, uncomp_len)?;
                let mut cur = uncompressed.as_slice();

                let def_levels = if max_def > 0 {
                    if cur.len() < 4 {
                        return Err(Error::Corrupt("missing V1 def levels length".into()));
                    }
                    let dl_len = u32::from_le_bytes(cur[..4].try_into().unwrap()) as usize;
                    cur = &cur[4..];
                    if dl_len > cur.len() {
                        return Err(Error::Corrupt("truncated V1 def levels".into()));
                    }
                    let dl_bytes = &cur[..dl_len];
                    cur = &cur[dl_len..];
                    decode_rle_bitpacked(dl_bytes, 1, page_vals)?
                } else {
                    vec![0u32; page_vals]
                };
                let non_null_count = if max_def > 0 {
                    def_levels.iter().filter(|&&d| d == 1).count()
                } else {
                    page_vals
                };
                let decoded = decode_page_values(
                    cur,
                    dph.encoding,
                    phys_type,
                    type_len,
                    schema,
                    non_null_count,
                    dictionary.as_deref(),
                    false,
                )?;
                assemble_nullable(&mut out, max_def, &def_levels, &decoded)?;
            }
            PAGE_DATA_V2 => {
                let dph = hdr
                    .data_page_header_v2
                    .ok_or_else(|| Error::Corrupt("missing DataPageHeaderV2".into()))?;
                let page_vals = usize::try_from(dph.num_values)
                    .map_err(|_| Error::Corrupt("invalid DataPageV2 value count".into()))?;
                if out.len() + page_vals > expected_rows {
                    return Err(Error::Corrupt(
                        "Parquet DataPageV2 exceeds RowGroup size".into(),
                    ));
                }
                let rep_len = usize::try_from(dph.repetition_levels_byte_length)
                    .map_err(|_| Error::Corrupt("invalid V2 rep_len".into()))?;
                let def_len = usize::try_from(dph.definition_levels_byte_length)
                    .map_err(|_| Error::Corrupt("invalid V2 def_len".into()))?;
                if rep_len + def_len > raw_payload.len() {
                    return Err(Error::Corrupt("truncated V2 level bytes".into()));
                }
                let def_bytes = &raw_payload[rep_len..rep_len + def_len];
                let def_levels = if max_def > 0 {
                    decode_rle_bitpacked(def_bytes, 1, page_vals)?
                } else {
                    vec![0u32; page_vals]
                };
                let non_null_count = if max_def > 0 {
                    def_levels.iter().filter(|&&d| d == 1).count()
                } else {
                    page_vals
                };
                let compressed_vals = &raw_payload[rep_len + def_len..];
                let uncomp_vals_len = uncomp_len
                    .checked_sub(rep_len + def_len)
                    .ok_or_else(|| Error::Corrupt("invalid V2 uncompressed page size".into()))?;
                let val_buf = if dph.is_compressed {
                    decompress_page(compressed_vals, meta.codec, uncomp_vals_len)?
                } else {
                    if compressed_vals.len() != uncomp_vals_len {
                        return Err(Error::Corrupt("uncompressed V2 size mismatch".into()));
                    }
                    compressed_vals.to_vec()
                };
                let decoded = decode_page_values(
                    &val_buf,
                    dph.encoding,
                    phys_type,
                    type_len,
                    schema,
                    non_null_count,
                    dictionary.as_deref(),
                    true,
                )?;
                assemble_nullable(&mut out, max_def, &def_levels, &decoded)?;
            }
            _ => {
                // Skip unknown metadata/index pages gracefully if encountered
            }
        }
    }

    Ok(out)
}

fn assemble_nullable(
    out: &mut Vec<Value>,
    max_def: u8,
    def_levels: &[u32],
    decoded: &[Value],
) -> Result<()> {
    if max_def == 0 {
        if decoded.len() != def_levels.len() {
            return Err(Error::Corrupt(
                "required column decoded value mismatch".into(),
            ));
        }
        out.extend_from_slice(decoded);
        return Ok(());
    }
    let mut vi = 0usize;
    for &dl in def_levels {
        if dl == 0 {
            out.push(Value::Null);
        } else {
            let Some(v) = decoded.get(vi) else {
                return Err(Error::Corrupt(
                    "optional column missing non-null value".into(),
                ));
            };
            out.push(v.clone());
            vi += 1;
        }
    }
    if vi != decoded.len() {
        return Err(Error::Corrupt(
            "optional column trailing unused values".into(),
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decode_page_values(
    mut buf: &[u8],
    encoding: i32,
    phys_type: i32,
    type_len: usize,
    schema: &SchemaElement,
    non_null_count: usize,
    dictionary: Option<&[Value]>,
    is_v2: bool,
) -> Result<Vec<Value>> {
    if non_null_count == 0 {
        return Ok(Vec::new());
    }
    match encoding {
        ENC_PLAIN => decode_plain_values(&mut buf, phys_type, type_len, schema, non_null_count),
        ENC_RLE_DICTIONARY | ENC_PLAIN_DICTIONARY => {
            let dict = dictionary.ok_or_else(|| {
                Error::Corrupt("dictionary encoding without DictionaryPage".into())
            })?;
            let Some((&bit_width, rest)) = buf.split_first() else {
                return Err(Error::Corrupt("truncated RLE_DICTIONARY bit width".into()));
            };
            if bit_width > 32 {
                return Err(Error::Corrupt("invalid dictionary index bit width".into()));
            }
            let indices = decode_rle_bitpacked(rest, bit_width, non_null_count)?;
            let mut vals = Vec::with_capacity(non_null_count);
            for idx in indices {
                let v = dict.get(idx as usize).ok_or_else(|| {
                    Error::Corrupt("Parquet dictionary index out of bounds".into())
                })?;
                vals.push(v.clone());
            }
            Ok(vals)
        }
        ENC_RLE if phys_type == TYPE_BOOLEAN => {
            let stream = if !is_v2 {
                if buf.len() < 4 {
                    return Err(Error::Corrupt("truncated RLE boolean length".into()));
                }
                let rle_len = u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
                buf.get(4..4 + rle_len)
                    .ok_or_else(|| Error::Corrupt("truncated RLE boolean payload".into()))?
            } else {
                buf
            };
            let bits = decode_rle_bitpacked(stream, 1, non_null_count)?;
            Ok(bits.into_iter().map(|b| Value::Boolean(b != 0)).collect())
        }
        ENC_DELTA_BINARY_PACKED => {
            let ints = decode_delta_binary_packed(&mut buf, non_null_count)?;
            if ints.len() != non_null_count {
                return Err(Error::Corrupt("DELTA_BINARY_PACKED count mismatch".into()));
            }
            ints.into_iter().map(|v| interpret_i64(v, schema)).collect()
        }
        ENC_DELTA_LENGTH_BYTE_ARRAY => {
            let lens = decode_delta_binary_packed(&mut buf, non_null_count)?;
            let mut vals = Vec::with_capacity(non_null_count);
            for l in lens {
                let blen = usize::try_from(l)
                    .map_err(|_| Error::Corrupt("negative DELTA_LENGTH length".into()))?;
                if blen > buf.len() {
                    return Err(Error::Corrupt("truncated DELTA_LENGTH bytes".into()));
                }
                let raw = &buf[..blen];
                buf = &buf[blen..];
                vals.push(interpret_bytes(raw, schema)?);
            }
            Ok(vals)
        }
        ENC_DELTA_BYTE_ARRAY => {
            let prefix_lens = decode_delta_binary_packed(&mut buf, non_null_count)?;
            let suffix_lens = decode_delta_binary_packed(&mut buf, non_null_count)?;
            let mut vals = Vec::with_capacity(non_null_count);
            let mut prev = Vec::new();
            for (plen, slen) in prefix_lens.into_iter().zip(suffix_lens) {
                let p = usize::try_from(plen)
                    .map_err(|_| Error::Corrupt("invalid DELTA_BYTE_ARRAY prefix length".into()))?;
                let s = usize::try_from(slen)
                    .map_err(|_| Error::Corrupt("invalid DELTA_BYTE_ARRAY suffix length".into()))?;
                if p > prev.len() || s > buf.len() {
                    return Err(Error::Corrupt("corrupt DELTA_BYTE_ARRAY lengths".into()));
                }
                let mut cur = prev[..p].to_vec();
                cur.extend_from_slice(&buf[..s]);
                buf = &buf[s..];
                vals.push(interpret_bytes(&cur, schema)?);
                prev = cur;
            }
            Ok(vals)
        }
        ENC_BYTE_STREAM_SPLIT => {
            let width = match phys_type {
                TYPE_FLOAT | TYPE_INT32 => 4,
                TYPE_DOUBLE | TYPE_INT64 => 8,
                TYPE_FIXED_LEN_BYTE_ARRAY if type_len > 0 => type_len,
                _ => {
                    return Err(Error::Unsupported(format!(
                        "Parquet BYTE_STREAM_SPLIT for physical type {phys_type}"
                    )));
                }
            };
            let total = non_null_count
                .checked_mul(width)
                .filter(|&n| n <= MAX_UNCOMPRESSED_PAGE_BYTES)
                .ok_or_else(|| Error::Corrupt("BYTE_STREAM_SPLIT size overflow".into()))?;
            if buf.len() < total {
                return Err(Error::Corrupt("truncated BYTE_STREAM_SPLIT page".into()));
            }
            let mut plain = vec![0u8; total];
            for b in 0..width {
                let stream_base = b * non_null_count;
                for i in 0..non_null_count {
                    plain[i * width + b] = buf[stream_base + i];
                }
            }
            decode_plain_values(
                &mut plain.as_slice(),
                phys_type,
                type_len,
                schema,
                non_null_count,
            )
        }
        _ => Err(Error::Unsupported(format!("Parquet encoding {encoding}"))),
    }
}

fn decode_plain_values(
    buf: &mut &[u8],
    phys_type: i32,
    type_len: usize,
    schema: &SchemaElement,
    count: usize,
) -> Result<Vec<Value>> {
    let mut vals = Vec::with_capacity(count);
    match phys_type {
        TYPE_BOOLEAN => {
            let need = count.div_ceil(8);
            if buf.len() < need {
                return Err(Error::Corrupt("truncated PLAIN booleans".into()));
            }
            for i in 0..count {
                let bit = (buf[i / 8] >> (i % 8)) & 1;
                vals.push(Value::Boolean(bit != 0));
            }
            *buf = &buf[need..];
        }
        TYPE_INT32 => {
            let need = count.saturating_mul(4);
            if buf.len() < need {
                return Err(Error::Corrupt("truncated PLAIN INT32".into()));
            }
            for &chunk in buf[..need].as_chunks::<4>().0 {
                let raw = i32::from_le_bytes(chunk);
                vals.push(interpret_i32(raw, schema)?);
            }
            *buf = &buf[need..];
        }
        TYPE_INT64 => {
            let need = count.saturating_mul(8);
            if buf.len() < need {
                return Err(Error::Corrupt("truncated PLAIN INT64".into()));
            }
            for &chunk in buf[..need].as_chunks::<8>().0 {
                let raw = i64::from_le_bytes(chunk);
                vals.push(interpret_i64(raw, schema)?);
            }
            *buf = &buf[need..];
        }
        TYPE_INT96 => {
            let need = count.saturating_mul(12);
            if buf.len() < need {
                return Err(Error::Corrupt("truncated PLAIN INT96".into()));
            }
            for &chunk in buf[..need].as_chunks::<12>().0 {
                let nanos_of_day = u64::from_le_bytes(chunk[..8].try_into().unwrap());
                let julian_day = u32::from_le_bytes(chunk[8..12].try_into().unwrap()) as i64;
                let unix_days = julian_day - 2_440_588;
                let total_nanos = unix_days
                    .saturating_mul(86_400_000_000_000)
                    .saturating_add(i64::try_from(nanos_of_day).unwrap_or(0));
                vals.push(Value::Text(format_unix_nanos(total_nanos)));
            }
            *buf = &buf[need..];
        }
        TYPE_FLOAT => {
            let need = count.saturating_mul(4);
            if buf.len() < need {
                return Err(Error::Corrupt("truncated PLAIN FLOAT".into()));
            }
            for &chunk in buf[..need].as_chunks::<4>().0 {
                let f = f32::from_le_bytes(chunk) as f64;
                vals.push(Value::Float(if f.is_finite() { f } else { 0.0 }));
            }
            *buf = &buf[need..];
        }
        TYPE_DOUBLE => {
            let need = count.saturating_mul(8);
            if buf.len() < need {
                return Err(Error::Corrupt("truncated PLAIN DOUBLE".into()));
            }
            for &chunk in buf[..need].as_chunks::<8>().0 {
                let f = f64::from_le_bytes(chunk);
                vals.push(Value::Float(if f.is_finite() { f } else { 0.0 }));
            }
            *buf = &buf[need..];
        }
        TYPE_BYTE_ARRAY => {
            for _ in 0..count {
                if buf.len() < 4 {
                    return Err(Error::Corrupt("truncated PLAIN BYTE_ARRAY length".into()));
                }
                let blen = u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
                *buf = &buf[4..];
                if buf.len() < blen {
                    return Err(Error::Corrupt("truncated PLAIN BYTE_ARRAY payload".into()));
                }
                let raw = &buf[..blen];
                *buf = &buf[blen..];
                vals.push(interpret_bytes(raw, schema)?);
            }
        }
        TYPE_FIXED_LEN_BYTE_ARRAY => {
            let need = count.saturating_mul(type_len);
            if buf.len() < need {
                return Err(Error::Corrupt("truncated FIXED_LEN_BYTE_ARRAY".into()));
            }
            for chunk in buf[..need].chunks_exact(type_len.max(1)) {
                let slice = if type_len == 0 { &[] } else { chunk };
                if let Some(scale) = decimal_scale(schema) {
                    let mut signed = if slice.first().is_some_and(|b| b & 0x80 != 0) {
                        -1i128
                    } else {
                        0i128
                    };
                    for &b in slice {
                        signed = (signed << 8) | i128::from(b);
                    }
                    vals.push(Value::Float(signed as f64 / 10f64.powi(scale)));
                } else {
                    vals.push(interpret_bytes(slice, schema)?);
                }
            }
            *buf = &buf[need..];
        }
        _ => return Err(Error::Unsupported("Parquet physical type".into())),
    }
    Ok(vals)
}

fn decimal_scale(s: &SchemaElement) -> Option<i32> {
    if let Some(sc) = s.logical_decimal_scale {
        Some(sc)
    } else if s.converted_type == Some(CONV_DECIMAL) {
        Some(s.scale.unwrap_or(0))
    } else {
        None
    }
}

fn interpret_i32(raw: i32, s: &SchemaElement) -> Result<Value> {
    if let Some(scale) = decimal_scale(s) {
        return Ok(Value::Float(raw as f64 / 10f64.powi(scale)));
    }
    if s.logical_date || s.converted_type == Some(CONV_DATE) {
        let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch");
        let date = epoch
            .checked_add_signed(Duration::days(i64::from(raw)))
            .ok_or_else(|| Error::Corrupt("Parquet DATE out of range".into()))?;
        return Ok(Value::Text(date.format("%Y-%m-%d").to_string()));
    }
    if s.logical_int == Some((32, false)) || s.converted_type == Some(CONV_UINT_32) {
        return Ok(Value::Integer(i64::from(raw as u32)));
    }
    if s.logical_int == Some((8, false)) || s.converted_type == Some(CONV_UINT_8) {
        return Ok(Value::Integer(i64::from((raw as u32) & 0xff)));
    }
    if s.logical_int == Some((16, false)) || s.converted_type == Some(CONV_UINT_16) {
        return Ok(Value::Integer(i64::from((raw as u32) & 0xffff)));
    }
    let _ = (CONV_INT_8, CONV_INT_16, CONV_INT_32);
    Ok(Value::Integer(i64::from(raw)))
}

fn interpret_i64(raw: i64, s: &SchemaElement) -> Result<Value> {
    if let Some(scale) = decimal_scale(s) {
        return Ok(Value::Float(raw as f64 / 10f64.powi(scale)));
    }
    if s.logical_timestamp
        || matches!(
            s.converted_type,
            Some(CONV_TIMESTAMP_MILLIS | CONV_TIMESTAMP_MICROS)
        )
    {
        return Ok(match s.logical_timestamp_unit {
            Some(1) => Value::Text(format_unix_micros(raw.saturating_mul(1000))),
            Some(3) => Value::Text(format_unix_nanos(raw)),
            Some(2) => Value::Text(format_unix_micros(raw)),
            None if s.converted_type == Some(CONV_TIMESTAMP_MILLIS) => {
                Value::Text(format_unix_micros(raw.saturating_mul(1000)))
            }
            _ => Value::Text(format_unix_micros(raw)),
        });
    }
    let _ = (CONV_UINT_64, CONV_INT_64);
    Ok(Value::Integer(raw))
}

fn format_unix_micros(us: i64) -> String {
    let secs = us.div_euclid(1_000_000);
    let rem_us = us.rem_euclid(1_000_000) as u32;
    DateTime::from_timestamp(secs, rem_us * 1000)
        .map(|dt| super::super::relational::functions::format_dt(dt.naive_utc()))
        .unwrap_or_else(|| us.to_string())
}

fn format_unix_nanos(ns: i64) -> String {
    let secs = ns.div_euclid(1_000_000_000);
    let rem_ns = ns.rem_euclid(1_000_000_000) as u32;
    DateTime::from_timestamp(secs, rem_ns)
        .map(|dt| super::super::relational::functions::format_dt(dt.naive_utc()))
        .unwrap_or_else(|| ns.to_string())
}

fn interpret_bytes(raw: &[u8], s: &SchemaElement) -> Result<Value> {
    if s.logical_string || s.converted_type == Some(CONV_UTF8) {
        let text = std::str::from_utf8(raw)
            .map_err(|_| Error::Corrupt("Parquet UTF8 column invalid UTF-8".into()))?;
        Ok(Value::Text(text.to_string()))
    } else {
        Ok(Value::Blob(raw.to_vec()))
    }
}

fn decode_rle_bitpacked(data: &[u8], bit_width: u8, count: usize) -> Result<Vec<u32>> {
    if bit_width == 0 {
        return Ok(vec![0; count]);
    }
    let mut out = Vec::with_capacity(count);
    let mut pos = 0usize;
    let byte_width = (bit_width as usize).div_ceil(8);
    while out.len() < count && pos < data.len() {
        let (header, next_pos) = read_uvarint(&data[pos..])?;
        pos += next_pos;
        if header & 1 == 0 {
            let run_len = usize::try_from(header >> 1)
                .map_err(|_| Error::Corrupt("RLE run count overflow".into()))?;
            if pos + byte_width > data.len() {
                return Err(Error::Corrupt("truncated RLE repeated value".into()));
            }
            let mut val = 0u32;
            for b in 0..byte_width {
                val |= u32::from(data[pos + b]) << (8 * b);
            }
            pos += byte_width;
            let take = run_len.min(count - out.len());
            out.resize(out.len() + take, val);
        } else {
            let groups = usize::try_from(header >> 1)
                .map_err(|_| Error::Corrupt("bit-packed group count overflow".into()))?;
            let byte_need = groups
                .checked_mul(bit_width as usize)
                .ok_or_else(|| Error::Corrupt("bit-packed size overflow".into()))?;
            if pos + byte_need > data.len() {
                return Err(Error::Corrupt("truncated bit-packed run".into()));
            }
            let total_vals = groups.saturating_mul(8);
            let take = total_vals.min(count - out.len());
            unpack_lsb_bits(&data[pos..pos + byte_need], bit_width, take, &mut out);
            pos += byte_need;
        }
    }
    if out.len() != count {
        return Err(Error::Corrupt("RLE/bit-packed stream underflow".into()));
    }
    Ok(out)
}

fn unpack_lsb_bits(bytes: &[u8], bit_width: u8, count: usize, out: &mut Vec<u32>) {
    let bw = bit_width as usize;
    let mask = if bw == 32 {
        u64::from(u32::MAX)
    } else {
        (1u64 << bw) - 1
    };
    for idx in 0..count {
        let bit_pos = idx * bw;
        let byte_idx = bit_pos / 8;
        let bit_off = bit_pos % 8;
        let mut acc = 0u64;
        for b in 0..5 {
            if let Some(&byte) = bytes.get(byte_idx + b) {
                acc |= u64::from(byte) << (b * 8);
            }
        }
        out.push(((acc >> bit_off) & mask) as u32);
    }
}

fn decode_delta_binary_packed(buf: &mut &[u8], expected_count: usize) -> Result<Vec<i64>> {
    let (block_size, c1) = read_uvarint(buf)?;
    *buf = &buf[c1..];
    let (miniblocks, c2) = read_uvarint(buf)?;
    *buf = &buf[c2..];
    let (total_count, c3) = read_uvarint(buf)?;
    *buf = &buf[c3..];
    let (first_zz, c4) = read_uvarint(buf)?;
    *buf = &buf[c4..];

    let total_count = usize::try_from(total_count)
        .map_err(|_| Error::Corrupt("DELTA_BINARY_PACKED count overflow".into()))?;
    if total_count != expected_count {
        return Err(Error::Corrupt(
            "DELTA_BINARY_PACKED value count mismatch".into(),
        ));
    }
    if total_count == 0 {
        return Ok(Vec::new());
    }
    let block_size = usize::try_from(block_size)
        .ok()
        .filter(|&v| v > 0)
        .ok_or_else(|| Error::Corrupt("invalid DELTA_BINARY_PACKED block size".into()))?;
    let miniblocks = usize::try_from(miniblocks)
        .ok()
        .filter(|&v| v > 0 && block_size.is_multiple_of(v))
        .ok_or_else(|| Error::Corrupt("invalid DELTA_BINARY_PACKED miniblock count".into()))?;
    let per_mini = block_size / miniblocks;

    let mut cur = decode_zigzag_i64(first_zz);
    let mut out = Vec::with_capacity(total_count);
    out.push(cur);

    while out.len() < total_count {
        let (min_delta_zz, cl) = read_uvarint(buf)?;
        *buf = &buf[cl..];
        let min_delta = decode_zigzag_i64(min_delta_zz);
        if buf.len() < miniblocks {
            return Err(Error::Corrupt(
                "truncated DELTA_BINARY_PACKED bit widths".into(),
            ));
        }
        let bit_widths = buf[..miniblocks].to_vec();
        *buf = &buf[miniblocks..];

        for bw in bit_widths {
            if bw > 64 {
                return Err(Error::Corrupt(
                    "invalid DELTA_BINARY_PACKED bit width".into(),
                ));
            }
            let byte_len = per_mini
                .checked_mul(bw as usize)
                .map(|b| b / 8)
                .ok_or_else(|| Error::Corrupt("DELTA_BINARY_PACKED size overflow".into()))?;
            if buf.len() < byte_len {
                return Err(Error::Corrupt(
                    "truncated DELTA_BINARY_PACKED miniblock".into(),
                ));
            }
            let mb = &buf[..byte_len];
            *buf = &buf[byte_len..];
            for idx in 0..per_mini {
                if out.len() >= total_count {
                    break;
                }
                let u = read_bits_u64(mb, idx, bw as usize);
                let delta = min_delta.wrapping_add(u as i64);
                cur = cur.wrapping_add(delta);
                out.push(cur);
            }
        }
    }
    Ok(out)
}

fn read_bits_u64(bytes: &[u8], idx: usize, bw: usize) -> u64 {
    if bw == 0 {
        return 0;
    }
    let bit_pos = idx * bw;
    let byte_idx = bit_pos / 8;
    let bit_off = bit_pos % 8;
    let mask = if bw >= 64 { u64::MAX } else { (1u64 << bw) - 1 };
    let mut lo = 0u128;
    for b in 0..9 {
        if let Some(&v) = bytes.get(byte_idx + b) {
            lo |= u128::from(v) << (b * 8);
        }
    }
    ((lo >> bit_off) as u64) & mask
}

fn decompress_page(payload: &[u8], codec: i32, expected_len: usize) -> Result<Vec<u8>> {
    match codec {
        CODEC_UNCOMPRESSED => {
            if payload.len() != expected_len {
                return Err(Error::Corrupt(
                    "Parquet uncompressed page length mismatch".into(),
                ));
            }
            Ok(payload.to_vec())
        }
        CODEC_SNAPPY => snappy_decompress(payload, expected_len),
        CODEC_LZ4_RAW => opendb_column::lz4_raw_decompress(payload, expected_len),
        CODEC_LZ4 => {
            // Try raw LZ4 fallback cleanly if Hadoop frame isn't used
            opendb_column::lz4_raw_decompress(payload, expected_len)
        }
        other => Err(Error::Unsupported(format!("Parquet codec {other}"))),
    }
}

fn compress_page(raw: &[u8], codec: ParquetCodec) -> Result<(i32, Vec<u8>)> {
    Ok(match codec {
        ParquetCodec::Uncompressed => (CODEC_UNCOMPRESSED, raw.to_vec()),
        ParquetCodec::Snappy => (CODEC_SNAPPY, snappy_compress(raw)),
        ParquetCodec::Lz4Raw => (CODEC_LZ4_RAW, opendb_column::lz4_raw_compress(raw)),
    })
}

pub(super) fn write_parquet_file(
    path: &Path,
    data: &TableData,
    opts: &FormatOptions,
) -> Result<u64> {
    let codec = opts.compression.unwrap_or(ParquetCodec::Snappy);
    let bytes = encode_parquet_bytes(data, codec)?;
    super::atomic_write_bytes(path, &bytes)?;
    Ok(data.rows.len() as u64)
}

pub(super) fn encode_parquet_bytes(data: &TableData, codec: ParquetCodec) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(data.rows.len().saturating_mul(48).max(512));
    out.extend_from_slice(MAGIC);

    let mut row_groups_meta = Vec::new();
    let total_rows = data.rows.len();

    let chunks: Vec<&[Vec<Value>]> = if data.rows.is_empty() {
        Vec::new()
    } else {
        data.rows.chunks(ROW_GROUP_TARGET_ROWS).collect()
    };

    for rg_rows in chunks {
        let rg_len = rg_rows.len();
        let mut col_chunks = Vec::with_capacity(data.columns.len());
        let mut rg_uncompressed_bytes = 0i64;
        let mut rg_compressed_bytes = 0i64;

        for (col_idx, (col_name, col_ty)) in data.columns.iter().enumerate() {
            let mut def_bits = Vec::with_capacity(rg_len);
            let mut plain_buf = Vec::new();
            let mut null_count = 0i64;
            let mut bool_acc = 0u8;
            let mut bool_bit = 0usize;

            for row in rg_rows {
                let val = &row[col_idx];
                if *val == Value::Null {
                    def_bits.push(false);
                    null_count += 1;
                    continue;
                }
                def_bits.push(true);
                match col_ty {
                    DataType::Boolean => {
                        let b = matches!(val, Value::Boolean(true) | Value::Integer(1));
                        if b {
                            bool_acc |= 1 << bool_bit;
                        }
                        bool_bit += 1;
                        if bool_bit == 8 {
                            plain_buf.push(bool_acc);
                            bool_acc = 0;
                            bool_bit = 0;
                        }
                    }
                    DataType::Integer => {
                        let v = match val {
                            Value::Integer(i) => *i,
                            Value::Boolean(b) => i64::from(*b),
                            Value::Float(f) => *f as i64,
                            _ => {
                                return Err(Error::Invalid(
                                    "Parquet INTEGER column type mismatch".into(),
                                ));
                            }
                        };
                        plain_buf.extend_from_slice(&v.to_le_bytes());
                    }
                    DataType::Float => {
                        let f = match val {
                            Value::Float(f) => *f,
                            Value::Integer(i) => *i as f64,
                            Value::Boolean(b) => {
                                if *b {
                                    1.0
                                } else {
                                    0.0
                                }
                            }
                            _ => {
                                return Err(Error::Invalid(
                                    "Parquet DOUBLE column type mismatch".into(),
                                ));
                            }
                        };
                        plain_buf.extend_from_slice(&f.to_le_bytes());
                    }
                    DataType::Text => {
                        let s_owned;
                        let s = match val {
                            Value::Text(s) => s.as_str(),
                            other => {
                                s_owned = super::super::relational::expr::text(other);
                                s_owned.as_str()
                            }
                        };
                        let blen = u32::try_from(s.len())
                            .map_err(|_| Error::Invalid("Parquet text value too large".into()))?;
                        plain_buf.extend_from_slice(&blen.to_le_bytes());
                        plain_buf.extend_from_slice(s.as_bytes());
                    }
                    DataType::Blob => {
                        let bytes = match val {
                            Value::Blob(b) => b.as_slice(),
                            Value::Text(s) => s.as_bytes(),
                            _ => {
                                return Err(Error::Invalid(
                                    "Parquet BLOB column type mismatch".into(),
                                ));
                            }
                        };
                        let blen = u32::try_from(bytes.len())
                            .map_err(|_| Error::Invalid("Parquet blob value too large".into()))?;
                        plain_buf.extend_from_slice(&blen.to_le_bytes());
                        plain_buf.extend_from_slice(bytes);
                    }
                }
            }
            if *col_ty == DataType::Boolean && bool_bit > 0 {
                plain_buf.push(bool_acc);
            }

            let def_rle = encode_rle_bit1_v1(&def_bits);
            let mut raw_page = Vec::with_capacity(4 + def_rle.len() + plain_buf.len());
            raw_page.extend_from_slice(&(def_rle.len() as u32).to_le_bytes());
            raw_page.extend_from_slice(&def_rle);
            raw_page.extend_from_slice(&plain_buf);

            let uncompressed_page_size = i32::try_from(raw_page.len())
                .map_err(|_| Error::Invalid("Parquet page size exceeds i32".into()))?;
            let (codec_id, comp_payload) = compress_page(&raw_page, codec)?;
            let compressed_page_size = i32::try_from(comp_payload.len())
                .map_err(|_| Error::Invalid("Parquet compressed size exceeds i32".into()))?;

            let mut page_hdr = ThriftWriter::new();
            write_page_header_v1(
                &mut page_hdr,
                uncompressed_page_size,
                compressed_page_size,
                rg_len as i32,
            );
            let page_hdr_bytes = page_hdr.into_inner();

            let data_page_offset = out.len() as i64;
            out.extend_from_slice(&page_hdr_bytes);
            out.extend_from_slice(&comp_payload);

            let chunk_uncomp = (page_hdr_bytes.len() + raw_page.len()) as i64;
            let chunk_comp = (page_hdr_bytes.len() + comp_payload.len()) as i64;
            rg_uncompressed_bytes += chunk_uncomp;
            rg_compressed_bytes += chunk_comp;

            col_chunks.push(EncodedChunk {
                name: col_name.clone(),
                phys_type: opendb_to_phys_type(*col_ty),
                codec_id,
                num_values: rg_len as i64,
                total_uncompressed_size: chunk_uncomp,
                total_compressed_size: chunk_comp,
                data_page_offset,
                null_count,
            });
        }

        row_groups_meta.push(EncodedRowGroup {
            columns: col_chunks,
            total_byte_size: rg_uncompressed_bytes,
            total_compressed_size: rg_compressed_bytes,
            num_rows: rg_len as i64,
        });
    }

    let mut meta_w = ThriftWriter::new();
    write_file_metadata(
        &mut meta_w,
        &data.columns,
        total_rows as i64,
        &row_groups_meta,
    );
    let meta_bytes = meta_w.into_inner();
    let meta_len = u32::try_from(meta_bytes.len())
        .map_err(|_| Error::Invalid("Parquet metadata exceeds u32".into()))?;
    out.extend_from_slice(&meta_bytes);
    out.extend_from_slice(&meta_len.to_le_bytes());
    out.extend_from_slice(MAGIC);
    Ok(out)
}

fn opendb_to_phys_type(ty: DataType) -> i32 {
    match ty {
        DataType::Boolean => TYPE_BOOLEAN,
        DataType::Integer => TYPE_INT64,
        DataType::Float => TYPE_DOUBLE,
        DataType::Text | DataType::Blob => TYPE_BYTE_ARRAY,
    }
}

fn encode_rle_bit1_v1(bits: &[bool]) -> Vec<u8> {
    let mut out = Vec::new();
    if bits.is_empty() {
        return out;
    }
    let first = bits[0];
    if bits.iter().all(|&b| b == first) {
        write_uvarint(&mut out, (bits.len() as u64) << 1);
        out.push(u8::from(first));
        return out;
    }
    // Emit bit-packed runs of up to 63 bytes (504 values)
    let mut i = 0usize;
    while i < bits.len() {
        let end = (i + 504).min(bits.len());
        let slice = &bits[i..end];
        let groups = slice.len().div_ceil(8);
        write_uvarint(&mut out, ((groups as u64) << 1) | 1);
        let base = out.len();
        out.resize(base + groups, 0);
        for (j, &b) in slice.iter().enumerate() {
            if b {
                out[base + (j / 8)] |= 1 << (j % 8);
            }
        }
        i = end;
    }
    out
}

// ============================================================================
// Pure safe Rust Snappy block compressor & decompressor
// ============================================================================

fn snappy_decompress(input: &[u8], expected_len: usize) -> Result<Vec<u8>> {
    let (u_len, mut pos) = read_uvarint(input)?;
    let u_len = usize::try_from(u_len)
        .map_err(|_| Error::Corrupt("Snappy uncompressed length overflow".into()))?;
    if u_len != expected_len {
        return Err(Error::Corrupt(
            "Snappy length mismatch with PageHeader".into(),
        ));
    }
    let mut out = Vec::with_capacity(u_len.min(1024 * 1024));
    while pos < input.len() {
        let tag = input[pos];
        pos += 1;
        match tag & 0x03 {
            0 => {
                let tag_len = (tag >> 2) as usize;
                let lit_len = match tag_len {
                    0..=59 => tag_len + 1,
                    extra @ 60..=63 => {
                        let byte_count = extra - 59;
                        if pos + byte_count > input.len() {
                            return Err(Error::Corrupt("truncated Snappy literal length".into()));
                        }
                        let mut val = 0usize;
                        for b in 0..byte_count {
                            val |= (input[pos + b] as usize) << (8 * b);
                        }
                        pos += byte_count;
                        val + 1
                    }
                    _ => unreachable!(),
                };
                if pos.checked_add(lit_len).is_none_or(|e| e > input.len()) {
                    return Err(Error::Corrupt("truncated Snappy literal bytes".into()));
                }
                if out.len().saturating_add(lit_len) > u_len {
                    return Err(Error::Corrupt(
                        "Snappy literal overflows declared size".into(),
                    ));
                }
                out.extend_from_slice(&input[pos..pos + lit_len]);
                pos += lit_len;
            }
            1 => {
                let len = (((tag >> 2) & 0x07) as usize) + 4;
                if pos >= input.len() {
                    return Err(Error::Corrupt("truncated Snappy copy-1 offset".into()));
                }
                let offset = (((tag >> 5) as usize) << 8) | (input[pos] as usize);
                pos += 1;
                snappy_copy(&mut out, offset, len, u_len)?;
            }
            2 => {
                let len = ((tag >> 2) as usize) + 1;
                if pos + 2 > input.len() {
                    return Err(Error::Corrupt("truncated Snappy copy-2 offset".into()));
                }
                let offset = u16::from_le_bytes([input[pos], input[pos + 1]]) as usize;
                pos += 2;
                snappy_copy(&mut out, offset, len, u_len)?;
            }
            _ => {
                let len = ((tag >> 2) as usize) + 1;
                if pos + 4 > input.len() {
                    return Err(Error::Corrupt("truncated Snappy copy-4 offset".into()));
                }
                let offset = u32::from_le_bytes(input[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                snappy_copy(&mut out, offset, len, u_len)?;
            }
        }
    }
    if out.len() != u_len {
        return Err(Error::Corrupt("Snappy decoded size mismatch".into()));
    }
    Ok(out)
}

fn snappy_copy(out: &mut Vec<u8>, offset: usize, len: usize, limit: usize) -> Result<()> {
    if offset == 0 || offset > out.len() {
        return Err(Error::Corrupt(
            "invalid Snappy back-reference offset".into(),
        ));
    }
    if out.len().saturating_add(len) > limit {
        return Err(Error::Corrupt("Snappy copy overflows declared size".into()));
    }
    for _ in 0..len {
        let b = out[out.len() - offset];
        out.push(b);
    }
    Ok(())
}

fn snappy_compress(input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len() / 2 + 16);
    write_uvarint(&mut out, input.len() as u64);
    if input.is_empty() {
        return out;
    }
    const HASH_BITS: usize = 14;
    const HASH_SIZE: usize = 1 << HASH_BITS;
    let mut table = vec![u32::MAX; HASH_SIZE];
    let mut next_emit = 0usize;
    let mut ip = 0usize;
    let n = input.len();

    while ip + 4 <= n {
        let seq = u32::from_le_bytes([input[ip], input[ip + 1], input[ip + 2], input[ip + 3]]);
        let h = ((seq.wrapping_mul(0x1e35_a7bd)) >> (32 - HASH_BITS)) as usize;
        let cand = table[h];
        table[h] = ip as u32;

        if cand != u32::MAX {
            let cand_idx = cand as usize;
            let dist = ip - cand_idx;
            if dist > 0 && dist <= 65_535 && input[cand_idx..cand_idx + 4] == input[ip..ip + 4] {
                if ip > next_emit {
                    snappy_emit_literal(&mut out, &input[next_emit..ip]);
                }
                let mut match_len = 4usize;
                while ip + match_len < n && input[cand_idx + match_len] == input[ip + match_len] {
                    match_len += 1;
                }
                snappy_emit_copy(&mut out, dist, match_len);
                ip += match_len;
                next_emit = ip;
                continue;
            }
        }
        ip += 1;
    }

    if next_emit < n {
        snappy_emit_literal(&mut out, &input[next_emit..n]);
    }
    out
}

fn snappy_emit_literal(out: &mut Vec<u8>, lit: &[u8]) {
    let len = lit.len();
    if len == 0 {
        return;
    }
    let l1 = len - 1;
    if l1 < 60 {
        out.push((l1 as u8) << 2);
    } else if l1 <= 0xff {
        out.push(60 << 2);
        out.push(l1 as u8);
    } else if l1 <= 0xffff {
        out.push(61 << 2);
        out.extend_from_slice(&(l1 as u16).to_le_bytes());
    } else if l1 <= 0xff_ffff {
        out.push(62 << 2);
        let b = (l1 as u32).to_le_bytes();
        out.extend_from_slice(&b[..3]);
    } else {
        out.push(63 << 2);
        out.extend_from_slice(&(l1 as u32).to_le_bytes());
    }
    out.extend_from_slice(lit);
}

fn snappy_emit_copy(out: &mut Vec<u8>, dist: usize, mut len: usize) {
    while len > 0 {
        if dist < 2048 && (4..=11).contains(&len) {
            let tag = 1u8 | (((len - 4) as u8) << 2) | (((dist >> 8) as u8) << 5);
            out.push(tag);
            out.push((dist & 0xff) as u8);
            break;
        }
        let chunk = len.min(64);
        let tag = 2u8 | (((chunk - 1) as u8) << 2);
        out.push(tag);
        out.extend_from_slice(&(dist as u16).to_le_bytes());
        len -= chunk;
    }
}

// ============================================================================
// Thrift TCompactProtocol Encoder & Decoder
// ============================================================================

const T_BOOL_TRUE: u8 = 1;
const T_BOOL_FALSE: u8 = 2;
const T_BYTE: u8 = 3;
const T_I16: u8 = 4;
const T_I32: u8 = 5;
const T_I64: u8 = 6;
const T_DOUBLE: u8 = 7;
const T_BINARY: u8 = 8;
const T_LIST: u8 = 9;
const T_SET: u8 = 10;
const T_MAP: u8 = 11;
const T_STRUCT: u8 = 12;

fn encode_zigzag_i32(n: i32) -> u32 {
    ((n as u32) << 1) ^ ((n >> 31) as u32)
}

fn encode_zigzag_i64(n: i64) -> u64 {
    ((n as u64) << 1) ^ ((n >> 63) as u64)
}

fn decode_zigzag_i32(n: u32) -> i32 {
    ((n >> 1) as i32) ^ (-((n & 1) as i32))
}

fn decode_zigzag_i64(n: u64) -> i64 {
    ((n >> 1) as i64) ^ (-((n & 1) as i64))
}

fn write_uvarint(out: &mut Vec<u8>, mut n: u64) {
    loop {
        if (n & !0x7f) == 0 {
            out.push(n as u8);
            break;
        }
        out.push(((n & 0x7f) as u8) | 0x80);
        n >>= 7;
    }
}

fn read_uvarint(buf: &[u8]) -> Result<(u64, usize)> {
    let mut val = 0u64;
    let mut shift = 0u32;
    for (i, &b) in buf.iter().enumerate().take(10) {
        val |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Ok((val, i + 1));
        }
        shift += 7;
    }
    Err(Error::Corrupt("truncated or malformed varint".into()))
}

struct ThriftReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ThriftReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn read_u8(&mut self) -> Result<u8> {
        let &b = self
            .buf
            .get(self.pos)
            .ok_or_else(|| Error::Corrupt("unexpected EOF in Thrift stream".into()))?;
        self.pos += 1;
        Ok(b)
    }

    fn read_varint(&mut self) -> Result<u64> {
        let (v, len) = read_uvarint(&self.buf[self.pos..])?;
        self.pos += len;
        Ok(v)
    }

    fn read_i32(&mut self) -> Result<i32> {
        let v = self.read_varint()?;
        Ok(decode_zigzag_i32(v as u32))
    }

    fn read_i64(&mut self) -> Result<i64> {
        let v = self.read_varint()?;
        Ok(decode_zigzag_i64(v))
    }

    fn read_binary(&mut self) -> Result<Vec<u8>> {
        let len = usize::try_from(self.read_varint()?)
            .map_err(|_| Error::Corrupt("Thrift binary length overflow".into()))?;
        if self.pos.checked_add(len).is_none_or(|e| e > self.buf.len()) {
            return Err(Error::Corrupt("truncated Thrift binary field".into()));
        }
        let s = self.buf[self.pos..self.pos + len].to_vec();
        self.pos += len;
        Ok(s)
    }

    fn read_string(&mut self) -> Result<String> {
        let b = self.read_binary()?;
        String::from_utf8(b).map_err(|_| Error::Corrupt("invalid UTF-8 in Parquet Thrift".into()))
    }

    fn read_list_header(&mut self) -> Result<(u8, usize)> {
        let h = self.read_u8()?;
        let size = (h >> 4) as usize;
        let elem_ty = h & 0x0f;
        let len = if size == 15 {
            usize::try_from(self.read_varint()?)
                .map_err(|_| Error::Corrupt("Thrift list length overflow".into()))?
        } else {
            size
        };
        Ok((elem_ty, len))
    }

    fn next_field(&mut self, last_id: &mut i16) -> Result<Option<(i16, u8)>> {
        let b = self.read_u8()?;
        if b == 0 {
            return Ok(None);
        }
        let ty = b & 0x0f;
        let delta = ((b >> 4) & 0x0f) as i16;
        let id = if delta == 0 {
            decode_zigzag_i32(self.read_varint()? as u32) as i16
        } else {
            *last_id + delta
        };
        *last_id = id;
        Ok(Some((id, ty)))
    }

    fn skip_struct_field(&mut self, ty: u8) -> Result<()> {
        match ty {
            T_BOOL_TRUE | T_BOOL_FALSE => Ok(()),
            _ => self.skip_elem(ty),
        }
    }

    fn skip_elem(&mut self, ty: u8) -> Result<()> {
        match ty {
            T_BOOL_TRUE | T_BOOL_FALSE | T_BYTE => {
                self.read_u8()?;
            }
            T_I16 | T_I32 | T_I64 => {
                self.read_varint()?;
            }
            T_DOUBLE => {
                if self.pos + 8 > self.buf.len() {
                    return Err(Error::Corrupt("truncated Thrift double".into()));
                }
                self.pos += 8;
            }
            T_BINARY => {
                let len = usize::try_from(self.read_varint()?)
                    .map_err(|_| Error::Corrupt("Thrift binary skip overflow".into()))?;
                if self.pos.checked_add(len).is_none_or(|e| e > self.buf.len()) {
                    return Err(Error::Corrupt("truncated Thrift binary skip".into()));
                }
                self.pos += len;
            }
            T_LIST | T_SET => {
                let (et, len) = self.read_list_header()?;
                for _ in 0..len {
                    self.skip_elem(et)?;
                }
            }
            T_MAP => {
                let sz = usize::try_from(self.read_varint()?)
                    .map_err(|_| Error::Corrupt("Thrift map skip overflow".into()))?;
                if sz > 0 {
                    let kv = self.read_u8()?;
                    let kt = (kv >> 4) & 0x0f;
                    let vt = kv & 0x0f;
                    for _ in 0..sz {
                        self.skip_elem(kt)?;
                        self.skip_elem(vt)?;
                    }
                }
            }
            T_STRUCT => {
                let mut last = 0i16;
                while let Some((_, ft)) = self.next_field(&mut last)? {
                    self.skip_struct_field(ft)?;
                }
            }
            _ => return Err(Error::Corrupt("unknown Thrift type".into())),
        }
        Ok(())
    }
}

fn parse_file_metadata(r: &mut ThriftReader<'_>) -> Result<FileMetaData> {
    let mut meta = FileMetaData::default();
    let mut last = 0i16;
    while let Some((id, ty)) = r.next_field(&mut last)? {
        match (id, ty) {
            (1, T_I32) => {
                let _version = r.read_i32()?;
            }
            (2, T_LIST) => {
                let (_, len) = r.read_list_header()?;
                meta.schema.reserve(len.min(1024));
                for _ in 0..len {
                    meta.schema.push(parse_schema_element(r)?);
                }
            }
            (3, T_I64) => meta.num_rows = r.read_i64()?,
            (4, T_LIST) => {
                let (_, len) = r.read_list_header()?;
                meta.row_groups.reserve(len.min(1024));
                for _ in 0..len {
                    meta.row_groups.push(parse_row_group(r)?);
                }
            }
            _ => r.skip_struct_field(ty)?,
        }
    }
    Ok(meta)
}

fn parse_schema_element(r: &mut ThriftReader<'_>) -> Result<SchemaElement> {
    let mut s = SchemaElement::default();
    let mut last = 0i16;
    while let Some((id, ty)) = r.next_field(&mut last)? {
        match (id, ty) {
            (1, T_I32) => s.phys_type = Some(r.read_i32()?),
            (2, T_I32) => s.type_length = Some(r.read_i32()?),
            (3, T_I32) => s.repetition_type = Some(r.read_i32()?),
            (4, T_BINARY) => s.name = r.read_string()?,
            (5, T_I32) => s.num_children = Some(r.read_i32()?),
            (6, T_I32) => s.converted_type = Some(r.read_i32()?),
            (7, T_I32) => s.scale = Some(r.read_i32()?),
            (10, T_STRUCT) => parse_logical_type(r, &mut s)?,
            _ => r.skip_struct_field(ty)?,
        }
    }
    Ok(s)
}

fn parse_logical_type(r: &mut ThriftReader<'_>, s: &mut SchemaElement) -> Result<()> {
    let mut last = 0i16;
    while let Some((id, ty)) = r.next_field(&mut last)? {
        match (id, ty) {
            (1, T_STRUCT) => {
                s.logical_string = true;
                r.skip_struct_field(ty)?;
            }
            (5, T_STRUCT) => {
                let mut dlast = 0i16;
                while let Some((did, dty)) = r.next_field(&mut dlast)? {
                    if did == 1 && dty == T_I32 {
                        s.logical_decimal_scale = Some(r.read_i32()?);
                    } else {
                        r.skip_struct_field(dty)?;
                    }
                }
            }
            (6, T_STRUCT) => {
                s.logical_date = true;
                r.skip_struct_field(ty)?;
            }
            (8, T_STRUCT) => {
                s.logical_timestamp = true;
                let mut tlast = 0i16;
                while let Some((tid, tty)) = r.next_field(&mut tlast)? {
                    if tid == 2 && tty == T_STRUCT {
                        // TimeUnit union: 1=MILLIS, 2=MICROS, 3=NANOS
                        let mut ulast = 0i16;
                        while let Some((uid, uty)) = r.next_field(&mut ulast)? {
                            if (1..=3).contains(&uid) && uty == T_STRUCT {
                                s.logical_timestamp_unit = Some(uid as u8);
                            }
                            r.skip_struct_field(uty)?;
                        }
                    } else {
                        r.skip_struct_field(tty)?;
                    }
                }
            }
            (10, T_STRUCT) => {
                let mut bits = 64i8;
                let mut signed = true;
                let mut ilast = 0i16;
                while let Some((iid, ity)) = r.next_field(&mut ilast)? {
                    match (iid, ity) {
                        (1, T_BYTE) => bits = r.read_u8()? as i8,
                        (2, T_BOOL_TRUE) => signed = true,
                        (2, T_BOOL_FALSE) => signed = false,
                        _ => r.skip_struct_field(ity)?,
                    }
                }
                s.logical_int = Some((bits, signed));
            }
            _ => r.skip_struct_field(ty)?,
        }
    }
    Ok(())
}

fn parse_row_group(r: &mut ThriftReader<'_>) -> Result<RowGroup> {
    let mut rg = RowGroup::default();
    let mut last = 0i16;
    while let Some((id, ty)) = r.next_field(&mut last)? {
        match (id, ty) {
            (1, T_LIST) => {
                let (_, len) = r.read_list_header()?;
                rg.columns.reserve(len.min(1024));
                for _ in 0..len {
                    rg.columns.push(parse_column_chunk(r)?);
                }
            }
            (3, T_I64) => rg.num_rows = r.read_i64()?,
            _ => r.skip_struct_field(ty)?,
        }
    }
    Ok(rg)
}

fn parse_column_chunk(r: &mut ThriftReader<'_>) -> Result<ColumnChunk> {
    let mut chunk = ColumnChunk::default();
    let mut last = 0i16;
    while let Some((id, ty)) = r.next_field(&mut last)? {
        match (id, ty) {
            (3, T_STRUCT) => chunk.meta_data = parse_column_metadata(r)?,
            _ => r.skip_struct_field(ty)?,
        }
    }
    Ok(chunk)
}

fn parse_column_metadata(r: &mut ThriftReader<'_>) -> Result<ColumnMetaData> {
    let mut m = ColumnMetaData::default();
    let mut last = 0i16;
    while let Some((id, ty)) = r.next_field(&mut last)? {
        match (id, ty) {
            (1, T_I32) => m.phys_type = r.read_i32()?,
            (4, T_I32) => m.codec = r.read_i32()?,
            (5, T_I64) => m.num_values = r.read_i64()?,
            (7, T_I64) => m.total_compressed_size = r.read_i64()?,
            (9, T_I64) => m.data_page_offset = r.read_i64()?,
            (11, T_I64) => m.dictionary_page_offset = Some(r.read_i64()?),
            _ => r.skip_struct_field(ty)?,
        }
    }
    Ok(m)
}

fn parse_page_header(r: &mut ThriftReader<'_>) -> Result<PageHeader> {
    let mut hdr = PageHeader::default();
    let mut last = 0i16;
    while let Some((id, ty)) = r.next_field(&mut last)? {
        match (id, ty) {
            (1, T_I32) => hdr.page_type = r.read_i32()?,
            (2, T_I32) => hdr.uncompressed_page_size = r.read_i32()?,
            (3, T_I32) => hdr.compressed_page_size = r.read_i32()?,
            (5, T_STRUCT) => {
                let mut d = DataPageHeader::default();
                let mut dl = 0i16;
                while let Some((did, dty)) = r.next_field(&mut dl)? {
                    match (did, dty) {
                        (1, T_I32) => d.num_values = r.read_i32()?,
                        (2, T_I32) => d.encoding = r.read_i32()?,
                        _ => r.skip_struct_field(dty)?,
                    }
                }
                hdr.data_page_header = Some(d);
            }
            (7, T_STRUCT) => {
                let mut d = DictionaryPageHeader::default();
                let mut dl = 0i16;
                while let Some((did, dty)) = r.next_field(&mut dl)? {
                    match (did, dty) {
                        (1, T_I32) => d.num_values = r.read_i32()?,
                        (2, T_I32) => d.encoding = r.read_i32()?,
                        _ => r.skip_struct_field(dty)?,
                    }
                }
                hdr.dictionary_page_header = Some(d);
            }
            (8, T_STRUCT) => {
                let mut d = DataPageHeaderV2 {
                    is_compressed: true,
                    ..Default::default()
                };
                let mut dl = 0i16;
                while let Some((did, dty)) = r.next_field(&mut dl)? {
                    match (did, dty) {
                        (1, T_I32) => d.num_values = r.read_i32()?,
                        (4, T_I32) => d.encoding = r.read_i32()?,
                        (5, T_I32) => d.definition_levels_byte_length = r.read_i32()?,
                        (6, T_I32) => d.repetition_levels_byte_length = r.read_i32()?,
                        (7, T_BOOL_TRUE) => d.is_compressed = true,
                        (7, T_BOOL_FALSE) => d.is_compressed = false,
                        _ => r.skip_struct_field(dty)?,
                    }
                }
                hdr.data_page_header_v2 = Some(d);
            }
            _ => r.skip_struct_field(ty)?,
        }
    }
    Ok(hdr)
}

// ============================================================================
// Thrift Compact Writer Helpers
// ============================================================================

struct ThriftWriter {
    buf: Vec<u8>,
}

impl ThriftWriter {
    fn new() -> Self {
        Self { buf: Vec::new() }
    }

    fn into_inner(self) -> Vec<u8> {
        self.buf
    }

    fn write_field_header(&mut self, id: i16, ty: u8, last_id: &mut i16) {
        let delta = id - *last_id;
        if delta > 0 && delta <= 15 {
            self.buf.push(((delta as u8) << 4) | ty);
        } else {
            self.buf.push(ty);
            write_uvarint(&mut self.buf, encode_zigzag_i32(i32::from(id)) as u64);
        }
        *last_id = id;
    }

    fn write_stop(&mut self) {
        self.buf.push(0);
    }

    fn write_i32(&mut self, id: i16, v: i32, last_id: &mut i16) {
        self.write_field_header(id, T_I32, last_id);
        write_uvarint(&mut self.buf, encode_zigzag_i32(v) as u64);
    }

    fn write_i64(&mut self, id: i16, v: i64, last_id: &mut i16) {
        self.write_field_header(id, T_I64, last_id);
        write_uvarint(&mut self.buf, encode_zigzag_i64(v));
    }

    fn write_string(&mut self, id: i16, s: &str, last_id: &mut i16) {
        self.write_field_header(id, T_BINARY, last_id);
        write_uvarint(&mut self.buf, s.len() as u64);
        self.buf.extend_from_slice(s.as_bytes());
    }

    fn write_list_header(&mut self, id: i16, elem_ty: u8, len: usize, last_id: &mut i16) {
        self.write_field_header(id, T_LIST, last_id);
        if len < 15 {
            self.buf.push(((len as u8) << 4) | elem_ty);
        } else {
            self.buf.push(0xf0 | elem_ty);
            write_uvarint(&mut self.buf, len as u64);
        }
    }

    fn write_raw_i32(&mut self, v: i32) {
        write_uvarint(&mut self.buf, encode_zigzag_i32(v) as u64);
    }

    fn write_raw_string(&mut self, s: &str) {
        write_uvarint(&mut self.buf, s.len() as u64);
        self.buf.extend_from_slice(s.as_bytes());
    }
}

struct EncodedChunk {
    name: String,
    phys_type: i32,
    codec_id: i32,
    num_values: i64,
    total_uncompressed_size: i64,
    total_compressed_size: i64,
    data_page_offset: i64,
    null_count: i64,
}

struct EncodedRowGroup {
    columns: Vec<EncodedChunk>,
    total_byte_size: i64,
    total_compressed_size: i64,
    num_rows: i64,
}

fn write_page_header_v1(w: &mut ThriftWriter, uncomp: i32, comp: i32, num_values: i32) {
    let mut last = 0i16;
    w.write_i32(1, PAGE_DATA, &mut last);
    w.write_i32(2, uncomp, &mut last);
    w.write_i32(3, comp, &mut last);
    w.write_field_header(5, T_STRUCT, &mut last);
    {
        let mut dl = 0i16;
        w.write_i32(1, num_values, &mut dl);
        w.write_i32(2, ENC_PLAIN, &mut dl);
        w.write_i32(3, ENC_RLE, &mut dl);
        w.write_i32(4, ENC_RLE, &mut dl);
        w.write_stop();
    }
    w.write_stop();
}

fn write_file_metadata(
    w: &mut ThriftWriter,
    cols: &[(String, DataType)],
    num_rows: i64,
    row_groups: &[EncodedRowGroup],
) {
    let mut last = 0i16;
    w.write_i32(1, 1, &mut last); // version 1
    w.write_list_header(2, T_STRUCT, 1 + cols.len(), &mut last);
    // Root schema element
    {
        let mut sl = 0i16;
        w.write_string(4, "opendb_schema", &mut sl);
        w.write_i32(5, cols.len() as i32, &mut sl);
        w.write_stop();
    }
    // Leaf columns
    for (name, ty) in cols {
        let mut sl = 0i16;
        w.write_i32(1, opendb_to_phys_type(*ty), &mut sl);
        w.write_i32(3, REP_OPTIONAL, &mut sl);
        w.write_string(4, name, &mut sl);
        if *ty == DataType::Text {
            w.write_i32(6, CONV_UTF8, &mut sl);
            w.write_field_header(10, T_STRUCT, &mut sl);
            {
                let mut ll = 0i16;
                w.write_field_header(1, T_STRUCT, &mut ll); // LogicalType::STRING
                w.write_stop();
                w.write_stop();
            }
        }
        w.write_stop();
    }
    w.write_i64(3, num_rows, &mut last);
    w.write_list_header(4, T_STRUCT, row_groups.len(), &mut last);
    for rg in row_groups {
        let mut rgl = 0i16;
        w.write_list_header(1, T_STRUCT, rg.columns.len(), &mut rgl);
        for chunk in &rg.columns {
            let mut cl = 0i16;
            w.write_i64(2, chunk.data_page_offset, &mut cl);
            w.write_field_header(3, T_STRUCT, &mut cl);
            {
                let mut ml = 0i16;
                w.write_i32(1, chunk.phys_type, &mut ml);
                w.write_list_header(2, T_I32, 2, &mut ml);
                w.write_raw_i32(ENC_PLAIN);
                w.write_raw_i32(ENC_RLE);
                w.write_list_header(3, T_BINARY, 1, &mut ml);
                w.write_raw_string(&chunk.name);
                w.write_i32(4, chunk.codec_id, &mut ml);
                w.write_i64(5, chunk.num_values, &mut ml);
                w.write_i64(6, chunk.total_uncompressed_size, &mut ml);
                w.write_i64(7, chunk.total_compressed_size, &mut ml);
                w.write_i64(9, chunk.data_page_offset, &mut ml);
                w.write_field_header(12, T_STRUCT, &mut ml);
                {
                    let mut stl = 0i16;
                    w.write_i64(3, chunk.null_count, &mut stl);
                    w.write_stop();
                }
                w.write_stop();
            }
            w.write_stop();
        }
        w.write_i64(2, rg.total_byte_size, &mut rgl);
        w.write_i64(3, rg.num_rows, &mut rgl);
        if let Some(first) = rg.columns.first() {
            w.write_i64(5, first.data_page_offset, &mut rgl);
        }
        w.write_i64(6, rg.total_compressed_size, &mut rgl);
        w.write_stop();
    }
    w.write_string(6, "OpenDB", &mut last);
    w.write_stop();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snappy_block_roundtrip() {
        let input = b"OpenDB HTAP Parquet Snappy compression repeated repeated repeated payload 1234567890!";
        let comp = snappy_compress(input);
        let decomp = snappy_decompress(&comp, input.len()).unwrap();
        assert_eq!(decomp, input);
    }

    #[test]
    fn parquet_roundtrip_all_codecs() {
        let data = TableData {
            columns: vec![
                ("id".into(), DataType::Integer),
                ("score".into(), DataType::Float),
                ("name".into(), DataType::Text),
                ("ok".into(), DataType::Boolean),
                ("raw".into(), DataType::Blob),
            ],
            rows: vec![
                vec![
                    Value::Integer(1),
                    Value::Float(99.5),
                    Value::Text("alice".into()),
                    Value::Boolean(true),
                    Value::Blob(vec![0xde, 0xad, 0xbe, 0xef]),
                ],
                vec![
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ],
                vec![
                    Value::Integer(42),
                    Value::Float(-0.25),
                    Value::Text("bob".into()),
                    Value::Boolean(false),
                    Value::Blob(vec![]),
                ],
            ],
        };
        for codec in [
            ParquetCodec::Uncompressed,
            ParquetCodec::Snappy,
            ParquetCodec::Lz4Raw,
        ] {
            let bytes = encode_parquet_bytes(&data, codec).unwrap();
            let decoded = read_parquet_bytes(&bytes).unwrap();
            assert_eq!(decoded.columns, data.columns);
            assert_eq!(decoded.rows, data.rows);
        }
    }

    #[test]
    fn truncated_or_corrupt_parquet_rejected_cleanly() {
        assert!(read_parquet_bytes(b"NOT_PARQUET").is_err());
        assert!(read_parquet_bytes(b"PAR1\x01\x00\x00\x00PAR1").is_err());
        let data = TableData {
            columns: vec![("x".into(), DataType::Integer)],
            rows: vec![vec![Value::Integer(7)]],
        };
        let mut valid = encode_parquet_bytes(&data, ParquetCodec::Snappy).unwrap();
        valid.pop();
        assert!(read_parquet_bytes(&valid).is_err());
    }
}
