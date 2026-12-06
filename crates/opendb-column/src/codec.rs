use opendb_common::{
    DataType, Decoder, Error, RecordValue, Result, Value, put_bytes, visit_record,
};
use std::sync::{Arc, OnceLock};

pub const MAX_BATCH_ROWS: usize = 2048;
pub const MAX_ANALYTICS_SEGMENT_ROWS: usize = 16_384;
pub const MAX_SEGMENT_BYTES: usize = 16 * 1024 * 1024;
const DELTA_BLOCK_ROWS: usize = 512;
const DELTA_BLOCK_MIN_COUNT: usize = 1024;
const BITPACK_MIN_COUNT: usize = 512;
const RLE_CHECKPOINT_STRIDE: usize = 64;
const RLE_MIN_ROWS: usize = 512;
const CODEC_TEXT_RLE_FLAG_BLOCKED: u8 = 0x01;
const CODEC_TEXT_RLE_FLAG_CODES_SORTED: u8 = 0x02;
const CODEC_ALL_VALID_FLAG: u8 = 0x80;
const DICT_BLOCK_ENTRIES: usize = 32;
const DICT_BLOCK_MIN_ENTRIES: usize = 128;

pub trait RawColumnReader {
    fn len(&self) -> usize;
    fn read_range(&mut self, offset: usize, dst: &mut [u8]) -> Result<()>;
    fn with_range<T>(
        &mut self,
        offset: usize,
        len: usize,
        scratch: &mut Vec<u8>,
        f: impl FnOnce(&[u8]) -> Result<T>,
    ) -> Result<T> {
        if offset.checked_add(len).is_none_or(|end| end > self.len()) {
            return Err(Error::Corrupt("truncated encoded value".into()));
        }
        scratch.resize(len, 0);
        self.read_range(offset, scratch)?;
        f(scratch.as_slice())
    }
}

struct NoopColumnReader;
impl RawColumnReader for NoopColumnReader {
    fn len(&self) -> usize {
        0
    }
    fn read_range(&mut self, _offset: usize, _dst: &mut [u8]) -> Result<()> {
        Err(Error::Corrupt("unexpected column reader read".into()))
    }
}

#[derive(Clone, Copy, Debug)]
pub enum IntegerSlice<'a> {
    I64(&'a [i64]),
    U8 { base: i64, offsets: &'a [u8] },
    U16 { base: i64, offsets: &'a [u16] },
    U32 { base: i64, offsets: &'a [u32] },
    Sequence { start: i64, step: i64, len: usize },
}

#[derive(Clone, Debug, PartialEq)]
enum Data {
    Integers(Vec<i64>),
    Booleans(Vec<bool>),
    Floats(Vec<f64>),
    Text(Vec<Arc<str>>),
    Blobs(Vec<Vec<u8>>),
}

#[derive(Clone, Copy, Debug)]
pub enum TextDictionaryView<'a> {
    ArcsU16 {
        values: &'a [Arc<str>],
        codes: &'a [u16],
    },
    ArenaU8 {
        arena: &'a str,
        offsets: &'a [u32],
        codes: &'a [u8],
    },
    ArenaU16 {
        arena: &'a str,
        offsets: &'a [u32],
        codes: &'a [u16],
    },
}
impl<'a> TextDictionaryView<'a> {
    #[inline]
    pub fn dict_len(&self) -> usize {
        match self {
            Self::ArcsU16 { values, .. } => values.len(),
            Self::ArenaU8 { offsets, .. } | Self::ArenaU16 { offsets, .. } => {
                offsets.len().saturating_sub(1)
            }
        }
    }
    #[inline]
    pub fn dict_str(&self, code: usize) -> &'a str {
        match self {
            Self::ArcsU16 { values, .. } => values[code].as_ref(),
            Self::ArenaU8 { arena, offsets, .. } | Self::ArenaU16 { arena, offsets, .. } => {
                let start = offsets[code] as usize;
                let end = offsets[code + 1] as usize;
                &arena[start..end]
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum PlainTextView<'a> {
    Arena { arena: &'a str, offsets: &'a [u32] },
    Arcs(&'a [Arc<str>]),
}
impl<'a> PlainTextView<'a> {
    #[inline]
    pub fn row_str(&self, row: usize) -> &'a str {
        match self {
            Self::Arena { arena, offsets } => {
                &arena[offsets[row] as usize..offsets[row + 1] as usize]
            }
            Self::Arcs(values) => values[row].as_ref(),
        }
    }
}

#[derive(Clone, Debug)]
enum Validity {
    AllValid,
    Bitmap(Arc<[u8]>),
}
impl Validity {
    fn from_bytes(bytes: &[u8], len: usize, ones: usize) -> Self {
        if ones == len {
            Self::AllValid
        } else {
            Self::Bitmap(Arc::from(bytes))
        }
    }
    #[inline]
    fn is_valid(&self, index: usize) -> bool {
        match self {
            Self::AllValid => true,
            Self::Bitmap(bits) => bits[index / 8] & (1 << (index % 8)) != 0,
        }
    }
    #[inline]
    fn bitmap(&self) -> Option<&[u8]> {
        match self {
            Self::AllValid => None,
            Self::Bitmap(bits) => Some(bits),
        }
    }
    #[inline]
    fn null_count(&self, len: usize) -> usize {
        match self {
            Self::AllValid => 0,
            Self::Bitmap(bits) => len - bits.iter().map(|b| b.count_ones() as usize).sum::<usize>(),
        }
    }
    #[inline]
    fn capacity(&self) -> usize {
        match self {
            Self::AllValid => 0,
            Self::Bitmap(bits) => bits.len(),
        }
    }
    fn eq_for_len(&self, other: &Self, len: usize) -> bool {
        match (self, other) {
            (Self::AllValid, Self::AllValid) => true,
            (Self::Bitmap(a), Self::Bitmap(b)) => a.as_ref() == b.as_ref(),
            _ => (0..len).all(|i| self.is_valid(i) == other.is_valid(i)),
        }
    }
    fn write_into(&self, len: usize, out: &mut Vec<u8>) {
        let byte_len = len.div_ceil(8);
        match self {
            Self::AllValid => {
                if byte_len == 0 {
                    return;
                }
                let rem = len % 8;
                if rem == 0 {
                    out.resize(out.len() + byte_len, 0xff);
                } else {
                    out.resize(out.len() + byte_len - 1, 0xff);
                    out.push((1u8 << rem) - 1);
                }
            }
            Self::Bitmap(bits) => out.extend_from_slice(bits),
        }
    }
    fn to_mut_vec(&self, len: usize) -> Vec<u8> {
        let byte_len = len.div_ceil(8);
        match self {
            Self::AllValid => {
                let mut v = vec![0xffu8; byte_len];
                let rem = len % 8;
                if rem != 0
                    && let Some(last) = v.last_mut()
                {
                    *last = (1u8 << rem) - 1;
                }
                v
            }
            Self::Bitmap(bits) => bits.to_vec(),
        }
    }
}

#[inline]
fn is_all_valid_bytes(bytes: &[u8], len: usize) -> bool {
    if len == 0 {
        return true;
    }
    let full = len / 8;
    if !bytes[..full].iter().all(|&b| b == 0xff) {
        return false;
    }
    let rem = len % 8;
    if rem == 0 {
        true
    } else {
        bytes[full] == (1u8 << rem) - 1
    }
}

#[inline]
fn for_each_valid_bit(bitmap: Option<&[u8]>, len: usize, mut f: impl FnMut(usize)) {
    match bitmap {
        None => {
            for row in 0..len {
                f(row);
            }
        }
        Some(bits) => {
            for (byte_idx, &b) in bits.iter().enumerate() {
                let mut mask = b;
                let base = byte_idx * 8;
                while mask != 0 {
                    let bit = mask.trailing_zeros() as usize;
                    f(base + bit);
                    mask &= mask - 1;
                }
            }
        }
    }
}

#[derive(Debug)]
enum DictStorage {
    Arcs {
        values: Vec<Arc<str>>,
        codes: Vec<u16>,
    },
    ArenaU8 {
        arena: Arc<str>,
        offsets: Vec<u32>,
        codes: Vec<u8>,
    },
    ArenaU16 {
        arena: Arc<str>,
        offsets: Vec<u32>,
        codes: Vec<u16>,
    },
}
impl DictStorage {
    #[inline]
    fn dict_len(&self) -> usize {
        match self {
            Self::Arcs { values, .. } => values.len(),
            Self::ArenaU8 { offsets, .. } | Self::ArenaU16 { offsets, .. } => {
                offsets.len().saturating_sub(1)
            }
        }
    }
    #[inline]
    fn code_at(&self, row: usize) -> usize {
        match self {
            Self::Arcs { codes, .. } | Self::ArenaU16 { codes, .. } => codes[row] as usize,
            Self::ArenaU8 { codes, .. } => codes[row] as usize,
        }
    }
    #[inline]
    fn str_at(&self, dict_idx: usize) -> &str {
        match self {
            Self::Arcs { values, .. } => values[dict_idx].as_ref(),
            Self::ArenaU8 { arena, offsets, .. } | Self::ArenaU16 { arena, offsets, .. } => {
                let start = offsets[dict_idx] as usize;
                let end = offsets[dict_idx + 1] as usize;
                &arena[start..end]
            }
        }
    }
    #[inline]
    fn row_str(&self, row: usize) -> &str {
        self.str_at(self.code_at(row))
    }
    #[inline]
    fn arena_and_offsets(&self) -> Option<(&Arc<str>, &[u32])> {
        match self {
            Self::ArenaU8 { arena, offsets, .. } | Self::ArenaU16 { arena, offsets, .. } => {
                Some((arena, offsets.as_slice()))
            }
            Self::Arcs { .. } => None,
        }
    }
    fn to_arc_vec(&self) -> Vec<Arc<str>> {
        match self {
            Self::Arcs { values, .. } => values.clone(),
            Self::ArenaU8 { arena, offsets, .. } | Self::ArenaU16 { arena, offsets, .. } => {
                let n = offsets.len().saturating_sub(1);
                let mut out = Vec::with_capacity(n);
                for i in 0..n {
                    out.push(Arc::from(
                        &arena[offsets[i] as usize..offsets[i + 1] as usize],
                    ));
                }
                out
            }
        }
    }
    fn to_u32_codes(&self) -> Vec<u32> {
        match self {
            Self::Arcs { codes, .. } | Self::ArenaU16 { codes, .. } => {
                codes.iter().map(|&c| u32::from(c)).collect()
            }
            Self::ArenaU8 { codes, .. } => codes.iter().map(|&c| u32::from(c)).collect(),
        }
    }
}

#[derive(Clone, Copy)]
enum DictSource<'a> {
    Storage(&'a DictStorage),
    Vec {
        dict: &'a [Arc<str>],
        codes: &'a [u32],
    },
}

impl<'a> DictSource<'a> {
    #[inline]
    fn dict_len(self) -> usize {
        match self {
            Self::Storage(s) => s.dict_len(),
            Self::Vec { dict, .. } => dict.len(),
        }
    }

    #[inline]
    fn str_at(self, idx: usize) -> &'a str {
        match self {
            Self::Storage(s) => s.str_at(idx),
            Self::Vec { dict, .. } => dict[idx].as_ref(),
        }
    }

    #[inline]
    fn code_at(self, row: usize) -> usize {
        match self {
            Self::Storage(s) => s.code_at(row),
            Self::Vec { codes, .. } => codes[row] as usize,
        }
    }
}

#[derive(Debug)]
struct DictionaryData {
    storage: DictStorage,
    payload_bytes: usize,
    is_sorted_dict: bool,
    codes_sorted: bool,
}
#[derive(Debug)]
struct DictionaryReader {
    values: Option<Vec<Arc<str>>>,
    codes_u16: Option<Vec<u16>>,
    codes: Vec<u32>,
    expanded: OnceLock<Box<ColumnVector>>,
}
fn string_charge(text: &str) -> usize {
    text.len().saturating_add(7) / 8 * 8 + 32
}
// Cache templates are constructed only from fully validated vectors. The encoded
// bytes are private and immutable; each reader owns its own lazy decode cells.
#[derive(Debug)]
enum Backing {
    Dictionary {
        data: Arc<DictionaryData>,
        reader: OnceLock<Box<DictionaryReader>>,
    },
    Shared(Arc<ColumnVector>),
    PackedU8 {
        base: i64,
        offsets: Arc<[u8]>,
        decoded: OnceLock<Box<ColumnVector>>,
    },
    PackedU16 {
        base: i64,
        offsets: Arc<[u16]>,
        decoded: OnceLock<Box<ColumnVector>>,
    },
    PackedU32 {
        base: i64,
        offsets: Arc<[u32]>,
        decoded: OnceLock<Box<ColumnVector>>,
    },
    Sequence {
        start: i64,
        step: i64,
        decoded: OnceLock<Box<ColumnVector>>,
    },
    TextArena {
        arena: Arc<str>,
        offsets: Arc<[u32]>,
        payload_bytes: usize,
        decoded: OnceLock<Box<ColumnVector>>,
    },
    Encoded {
        bytes: Arc<[u8]>,
        decoded: OnceLock<Box<ColumnVector>>,
    },
    Placeholder,
}
impl Clone for Backing {
    fn clone(&self) -> Self {
        match self {
            Self::Dictionary { data, .. } => Self::Dictionary {
                data: data.clone(),
                reader: OnceLock::new(),
            },
            Self::Shared(vector) => Self::Shared(vector.clone()),
            Self::PackedU8 { base, offsets, .. } => Self::PackedU8 {
                base: *base,
                offsets: offsets.clone(),
                decoded: OnceLock::new(),
            },
            Self::PackedU16 { base, offsets, .. } => Self::PackedU16 {
                base: *base,
                offsets: offsets.clone(),
                decoded: OnceLock::new(),
            },
            Self::PackedU32 { base, offsets, .. } => Self::PackedU32 {
                base: *base,
                offsets: offsets.clone(),
                decoded: OnceLock::new(),
            },
            Self::Sequence { start, step, .. } => Self::Sequence {
                start: *start,
                step: *step,
                decoded: OnceLock::new(),
            },
            Self::TextArena {
                arena,
                offsets,
                payload_bytes,
                ..
            } => Self::TextArena {
                arena: arena.clone(),
                offsets: offsets.clone(),
                payload_bytes: *payload_bytes,
                decoded: OnceLock::new(),
            },
            Self::Encoded { bytes, .. } => Self::Encoded {
                bytes: bytes.clone(),
                decoded: OnceLock::new(),
            },
            Self::Placeholder => Self::Placeholder,
        }
    }
}
#[derive(Clone, Debug)]
pub struct ColumnVector {
    data: Data,
    backing: Option<Backing>,
    // Exact immutable column bytes retained only after the full decoder succeeds.
    validated_encoding: Option<Arc<[u8]>>,
    validity: Validity,
    len: usize,
    dictionary: Option<(Vec<Arc<str>>, Vec<u32>)>,
    bounds: OnceLock<Option<(i64, i64)>>,
}
impl PartialEq for ColumnVector {
    fn eq(&self, other: &Self) -> bool {
        if self.is_placeholder() || other.is_placeholder() {
            return self.is_placeholder() == other.is_placeholder()
                && self.data_type() == other.data_type()
                && self.len == other.len;
        }
        self.len == other.len
            && self.validity.eq_for_len(&other.validity, self.len)
            && self.resolved().data == other.resolved().data
    }
}
impl ColumnVector {
    pub fn is_placeholder(&self) -> bool {
        matches!(self.backing, Some(Backing::Placeholder))
    }
    #[inline]
    pub fn validity_bitmap(&self) -> Option<&[u8]> {
        self.validity.bitmap()
    }
    pub fn has_canonical_backing(&self) -> bool {
        matches!(
            self.backing,
            Some(
                Backing::Dictionary { .. }
                    | Backing::Shared(_)
                    | Backing::PackedU8 { .. }
                    | Backing::PackedU16 { .. }
                    | Backing::PackedU32 { .. }
                    | Backing::Sequence { .. }
                    | Backing::TextArena { .. }
                    | Backing::Encoded { .. }
            )
        )
    }
    fn resolved(&self) -> &Self {
        match &self.backing {
            None | Some(Backing::Placeholder) => self,
            Some(Backing::Dictionary { data, reader }) => {
                let reader = reader.get_or_init(|| {
                    let values = match &data.storage {
                        DictStorage::Arcs { .. } => None,
                        _ => Some(data.storage.to_arc_vec()),
                    };
                    let codes_u16 = match &data.storage {
                        DictStorage::ArenaU8 { codes, .. } => {
                            Some(codes.iter().map(|&c| u16::from(c)).collect())
                        }
                        _ => None,
                    };
                    Box::new(DictionaryReader {
                        values,
                        codes_u16,
                        codes: data.storage.to_u32_codes(),
                        expanded: OnceLock::new(),
                    })
                });
                reader.expanded.get_or_init(|| {
                    let dict_values: Vec<Arc<str>> = match (&data.storage, &reader.values) {
                        (DictStorage::Arcs { values, .. }, _) => values.clone(),
                        (_, Some(values)) => values.clone(),
                        (_, None) => data.storage.to_arc_vec(),
                    };
                    let empty: Arc<str> = Arc::from("");
                    let values = (0..self.len)
                        .map(|row| {
                            if !self.validity.is_valid(row) {
                                empty.clone()
                            } else {
                                dict_values[data.storage.code_at(row)].clone()
                            }
                        })
                        .collect();
                    Box::new(Self {
                        data: Data::Text(values),
                        backing: None,
                        validated_encoding: None,
                        validity: self.validity.clone(),
                        len: self.len,
                        dictionary: Some((dict_values, reader.codes.clone())),
                        bounds: OnceLock::new(),
                    })
                })
            }
            Some(Backing::Shared(vector)) => vector,
            Some(Backing::PackedU8 {
                base,
                offsets,
                decoded,
            }) => decoded.get_or_init(|| {
                let values = offsets
                    .iter()
                    .enumerate()
                    .map(|(row, &off)| {
                        if !self.validity.is_valid(row) {
                            0
                        } else {
                            *base + i64::from(off)
                        }
                    })
                    .collect();
                Box::new(Self {
                    data: Data::Integers(values),
                    backing: None,
                    validated_encoding: None,
                    validity: self.validity.clone(),
                    len: self.len,
                    dictionary: None,
                    bounds: self
                        .bounds
                        .get()
                        .copied()
                        .map_or_else(OnceLock::new, OnceLock::from),
                })
            }),
            Some(Backing::PackedU16 {
                base,
                offsets,
                decoded,
            }) => decoded.get_or_init(|| {
                let values = offsets
                    .iter()
                    .enumerate()
                    .map(|(row, &off)| {
                        if !self.validity.is_valid(row) {
                            0
                        } else {
                            *base + i64::from(off)
                        }
                    })
                    .collect();
                Box::new(Self {
                    data: Data::Integers(values),
                    backing: None,
                    validated_encoding: None,
                    validity: self.validity.clone(),
                    len: self.len,
                    dictionary: None,
                    bounds: self
                        .bounds
                        .get()
                        .copied()
                        .map_or_else(OnceLock::new, OnceLock::from),
                })
            }),
            Some(Backing::PackedU32 {
                base,
                offsets,
                decoded,
            }) => decoded.get_or_init(|| {
                let values = offsets
                    .iter()
                    .enumerate()
                    .map(|(row, &off)| {
                        if !self.validity.is_valid(row) {
                            0
                        } else {
                            *base + i64::from(off)
                        }
                    })
                    .collect();
                Box::new(Self {
                    data: Data::Integers(values),
                    backing: None,
                    validated_encoding: None,
                    validity: self.validity.clone(),
                    len: self.len,
                    dictionary: None,
                    bounds: self
                        .bounds
                        .get()
                        .copied()
                        .map_or_else(OnceLock::new, OnceLock::from),
                })
            }),
            Some(Backing::Sequence {
                start,
                step,
                decoded,
            }) => decoded.get_or_init(|| {
                let mut values = Vec::with_capacity(self.len);
                let mut next = *start;
                for row in 0..self.len {
                    values.push(next);
                    if row + 1 < self.len {
                        next = next.checked_add(*step).expect("private validated sequence");
                    }
                }
                Box::new(Self {
                    data: Data::Integers(values),
                    backing: None,
                    validated_encoding: None,
                    validity: self.validity.clone(),
                    len: self.len,
                    dictionary: None,
                    bounds: OnceLock::new(),
                })
            }),
            Some(Backing::Encoded { bytes, decoded }) => decoded.get_or_init(|| {
                Box::new(
                    Self::decode_inner(bytes, self.len, false)
                        .expect("private validated immutable cache encoding"),
                )
            }),
            Some(Backing::TextArena {
                arena,
                offsets,
                decoded,
                ..
            }) => decoded.get_or_init(|| {
                let empty: Arc<str> = Arc::from("");
                let values = (0..self.len)
                    .map(|row| {
                        if self.validity.is_valid(row) {
                            Arc::from(&arena[offsets[row] as usize..offsets[row + 1] as usize])
                        } else {
                            empty.clone()
                        }
                    })
                    .collect();
                Box::new(Self {
                    data: Data::Text(values),
                    backing: None,
                    validated_encoding: None,
                    validity: self.validity.clone(),
                    len: self.len,
                    dictionary: None,
                    bounds: OnceLock::new(),
                })
            }),
        }
    }
    pub fn from_values(data_type: DataType, values: &[Value]) -> Result<Self> {
        Self::from_refs(data_type, values.len(), values.iter())
    }
    pub fn from_integers(values: Vec<i64>) -> Self {
        let len = values.len();
        Self {
            data: Data::Integers(values),
            backing: None,
            validated_encoding: None,
            validity: Validity::AllValid,
            len,
            dictionary: None,
            bounds: OnceLock::new(),
        }
    }
    pub fn from_valid_floats(values: Vec<f64>) -> Self {
        let len = values.len();
        Self {
            data: Data::Floats(values),
            backing: None,
            validated_encoding: None,
            validity: Validity::AllValid,
            len,
            dictionary: None,
            bounds: OnceLock::new(),
        }
    }
    pub fn from_arena_dict_u8(
        arena: Arc<str>,
        offsets: Vec<u32>,
        codes: Vec<u8>,
        is_sorted_dict: bool,
        codes_sorted: bool,
    ) -> Result<Self> {
        let dict_len = validate_arena_dict_table(&arena, &offsets)?;
        let mut payload_bytes = 0usize;
        for &c in &codes {
            let idx = c as usize;
            if idx >= dict_len {
                return Err(Error::Corrupt("dictionary index out of bounds".into()));
            }
            let slen = (offsets[idx + 1] - offsets[idx]) as usize;
            payload_bytes = payload_bytes
                .checked_add(slen)
                .ok_or_else(|| Error::Corrupt("dictionary payload size overflow".into()))?;
        }
        let len = codes.len();
        Ok(Self {
            data: Data::Text(Vec::new()),
            backing: Some(Backing::Dictionary {
                data: Arc::new(DictionaryData {
                    storage: DictStorage::ArenaU8 {
                        arena,
                        offsets,
                        codes,
                    },
                    payload_bytes,
                    is_sorted_dict,
                    codes_sorted,
                }),
                reader: OnceLock::new(),
            }),
            validated_encoding: None,
            validity: Validity::AllValid,
            len,
            dictionary: None,
            bounds: OnceLock::new(),
        })
    }
    pub fn from_arena_dict_u16(
        arena: Arc<str>,
        offsets: Vec<u32>,
        codes: Vec<u16>,
        is_sorted_dict: bool,
        codes_sorted: bool,
    ) -> Result<Self> {
        let dict_len = validate_arena_dict_table(&arena, &offsets)?;
        let mut payload_bytes = 0usize;
        for &c in &codes {
            let idx = c as usize;
            if idx >= dict_len {
                return Err(Error::Corrupt("dictionary index out of bounds".into()));
            }
            let slen = (offsets[idx + 1] - offsets[idx]) as usize;
            payload_bytes = payload_bytes
                .checked_add(slen)
                .ok_or_else(|| Error::Corrupt("dictionary payload size overflow".into()))?;
        }
        let len = codes.len();
        Ok(Self {
            data: Data::Text(Vec::new()),
            backing: Some(Backing::Dictionary {
                data: Arc::new(DictionaryData {
                    storage: DictStorage::ArenaU16 {
                        arena,
                        offsets,
                        codes,
                    },
                    payload_bytes,
                    is_sorted_dict,
                    codes_sorted,
                }),
                reader: OnceLock::new(),
            }),
            validated_encoding: None,
            validity: Validity::AllValid,
            len,
            dictionary: None,
            bounds: OnceLock::new(),
        })
    }
    pub fn gather(&self, selected: &[usize]) -> Result<Self> {
        if self.is_placeholder() {
            return Err(Error::Invalid("placeholder column accessed".into()));
        }
        for &row in selected {
            if row >= self.len {
                return Err(Error::Invalid("column row index out of bounds".into()));
            }
        }
        let gather_len = selected.len();
        let validity = match self.validity.bitmap() {
            None => Validity::AllValid,
            Some(src_bits) => {
                let mut dst_bits = vec![0u8; gather_len.div_ceil(8)];
                let mut ones = 0usize;
                for (i, &row) in selected.iter().enumerate() {
                    if (src_bits[row >> 3] & (1u8 << (row & 7))) != 0 {
                        dst_bits[i >> 3] |= 1u8 << (i & 7);
                        ones += 1;
                    }
                }
                Validity::from_bytes(&dst_bits, gather_len, ones)
            }
        };
        let is_monotonic = selected.windows(2).all(|w| w[0] <= w[1]);
        match &self.backing {
            Some(Backing::Shared(inner)) => return inner.gather(selected),
            Some(Backing::Dictionary { data, .. }) => {
                let mut payload_bytes = 0usize;
                let storage = match &data.storage {
                    DictStorage::ArenaU8 {
                        arena,
                        offsets,
                        codes,
                    } => {
                        let mut out_codes = Vec::with_capacity(gather_len);
                        for (i, &row) in selected.iter().enumerate() {
                            if validity.is_valid(i) {
                                let c = codes[row];
                                let idx = c as usize;
                                payload_bytes += (offsets[idx + 1] - offsets[idx]) as usize;
                                out_codes.push(c);
                            } else {
                                out_codes.push(0);
                            }
                        }
                        DictStorage::ArenaU8 {
                            arena: arena.clone(),
                            offsets: offsets.clone(),
                            codes: out_codes,
                        }
                    }
                    DictStorage::ArenaU16 {
                        arena,
                        offsets,
                        codes,
                    } => {
                        let mut out_codes = Vec::with_capacity(gather_len);
                        for (i, &row) in selected.iter().enumerate() {
                            if validity.is_valid(i) {
                                let c = codes[row];
                                let idx = c as usize;
                                payload_bytes += (offsets[idx + 1] - offsets[idx]) as usize;
                                out_codes.push(c);
                            } else {
                                out_codes.push(0);
                            }
                        }
                        DictStorage::ArenaU16 {
                            arena: arena.clone(),
                            offsets: offsets.clone(),
                            codes: out_codes,
                        }
                    }
                    DictStorage::Arcs { values, codes } => {
                        let mut out_codes = Vec::with_capacity(gather_len);
                        for (i, &row) in selected.iter().enumerate() {
                            if validity.is_valid(i) {
                                let c = codes[row];
                                payload_bytes += values[c as usize].len();
                                out_codes.push(c);
                            } else {
                                out_codes.push(0);
                            }
                        }
                        DictStorage::Arcs {
                            values: values.clone(),
                            codes: out_codes,
                        }
                    }
                };
                return Ok(Self {
                    data: Data::Text(Vec::new()),
                    backing: Some(Backing::Dictionary {
                        data: Arc::new(DictionaryData {
                            storage,
                            payload_bytes,
                            is_sorted_dict: data.is_sorted_dict,
                            codes_sorted: validity.bitmap().is_none()
                                && data.codes_sorted
                                && is_monotonic,
                        }),
                        reader: OnceLock::new(),
                    }),
                    validated_encoding: None,
                    validity,
                    len: gather_len,
                    dictionary: None,
                    bounds: OnceLock::new(),
                });
            }
            Some(Backing::PackedU8 { base, offsets, .. }) => {
                let values: Vec<i64> = selected
                    .iter()
                    .enumerate()
                    .map(|(i, &row)| {
                        if validity.is_valid(i) {
                            *base + i64::from(offsets[row])
                        } else {
                            0
                        }
                    })
                    .collect();
                return Ok(Self {
                    data: Data::Integers(values),
                    backing: None,
                    validated_encoding: None,
                    validity,
                    len: gather_len,
                    dictionary: None,
                    bounds: OnceLock::new(),
                });
            }
            Some(Backing::PackedU16 { base, offsets, .. }) => {
                let values: Vec<i64> = selected
                    .iter()
                    .enumerate()
                    .map(|(i, &row)| {
                        if validity.is_valid(i) {
                            *base + i64::from(offsets[row])
                        } else {
                            0
                        }
                    })
                    .collect();
                return Ok(Self {
                    data: Data::Integers(values),
                    backing: None,
                    validated_encoding: None,
                    validity,
                    len: gather_len,
                    dictionary: None,
                    bounds: OnceLock::new(),
                });
            }
            Some(Backing::PackedU32 { base, offsets, .. }) => {
                let values: Vec<i64> = selected
                    .iter()
                    .enumerate()
                    .map(|(i, &row)| {
                        if validity.is_valid(i) {
                            *base + i64::from(offsets[row])
                        } else {
                            0
                        }
                    })
                    .collect();
                return Ok(Self {
                    data: Data::Integers(values),
                    backing: None,
                    validated_encoding: None,
                    validity,
                    len: gather_len,
                    dictionary: None,
                    bounds: OnceLock::new(),
                });
            }
            Some(Backing::Sequence { start, step, .. }) => {
                let values: Vec<i64> = selected
                    .iter()
                    .enumerate()
                    .map(|(i, &row)| {
                        if validity.is_valid(i) {
                            (*start as i128 + *step as i128 * row as i128) as i64
                        } else {
                            0
                        }
                    })
                    .collect();
                return Ok(Self {
                    data: Data::Integers(values),
                    backing: None,
                    validated_encoding: None,
                    validity,
                    len: gather_len,
                    dictionary: None,
                    bounds: OnceLock::new(),
                });
            }
            Some(Backing::TextArena { arena, offsets, .. }) => {
                let empty: Arc<str> = Arc::from("");
                let texts: Vec<Arc<str>> = selected
                    .iter()
                    .enumerate()
                    .map(|(i, &row)| {
                        if validity.is_valid(i) {
                            Arc::from(&arena[offsets[row] as usize..offsets[row + 1] as usize])
                        } else {
                            empty.clone()
                        }
                    })
                    .collect();
                return Ok(Self {
                    data: Data::Text(texts),
                    backing: None,
                    validated_encoding: None,
                    validity,
                    len: gather_len,
                    dictionary: None,
                    bounds: OnceLock::new(),
                });
            }
            Some(Backing::Encoded { .. }) => return self.resolved().gather(selected),
            Some(Backing::Placeholder) | None => {}
        }
        let data = match &self.data {
            Data::Integers(v) => Data::Integers(
                selected
                    .iter()
                    .enumerate()
                    .map(|(i, &row)| if validity.is_valid(i) { v[row] } else { 0 })
                    .collect(),
            ),
            Data::Booleans(v) => Data::Booleans(
                selected
                    .iter()
                    .enumerate()
                    .map(|(i, &row)| validity.is_valid(i) && v[row])
                    .collect(),
            ),
            Data::Floats(v) => Data::Floats(
                selected
                    .iter()
                    .enumerate()
                    .map(|(i, &row)| if validity.is_valid(i) { v[row] } else { 0.0 })
                    .collect(),
            ),
            Data::Text(v) => {
                let empty: Arc<str> = Arc::from("");
                Data::Text(
                    selected
                        .iter()
                        .enumerate()
                        .map(|(i, &row)| {
                            if validity.is_valid(i) {
                                v[row].clone()
                            } else {
                                empty.clone()
                            }
                        })
                        .collect(),
                )
            }
            Data::Blobs(v) => Data::Blobs(
                selected
                    .iter()
                    .enumerate()
                    .map(|(i, &row)| {
                        if validity.is_valid(i) {
                            v[row].clone()
                        } else {
                            Vec::new()
                        }
                    })
                    .collect(),
            ),
        };
        Ok(Self {
            data,
            backing: None,
            validated_encoding: None,
            validity,
            len: gather_len,
            dictionary: None,
            bounds: OnceLock::new(),
        })
    }
    pub fn decode_selected_from_raw(
        raw: &[u8],
        expected_rows: usize,
        selected: &[usize],
    ) -> Result<Self> {
        decode_selected_column_from_raw(raw, expected_rows, selected)
    }
    fn from_refs<'a>(
        data_type: DataType,
        len: usize,
        values: impl Iterator<Item = &'a Value> + Clone,
    ) -> Result<Self> {
        if len > MAX_ANALYTICS_SEGMENT_ROWS {
            return Err(Error::Invalid("column batch exceeds 16384 rows".into()));
        }
        let mut expanded = 0usize;
        for value in values.clone() {
            expanded = expanded
                .checked_add(value_bytes(value))
                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                .ok_or_else(|| Error::Invalid("expanded column exceeds 16 MiB".into()))?;
        }
        let mut validity_bits = vec![0u8; len.div_ceil(8)];
        let mut ones = 0usize;
        for (i, value) in values.clone().enumerate() {
            if let Some(ty) = value.data_type() {
                if ty != data_type {
                    return Err(Error::Invalid("column vector type mismatch".into()));
                }
                validity_bits[i / 8] |= 1 << (i % 8);
                ones += 1;
            }
        }
        let validity = Validity::from_bytes(&validity_bits, len, ones);
        let data = match data_type {
            DataType::Integer => Data::Integers(
                values
                    .clone()
                    .map(|v| if let Value::Integer(x) = v { *x } else { 0 })
                    .collect(),
            ),
            DataType::Boolean => Data::Booleans(
                values
                    .clone()
                    .map(|v| matches!(v, Value::Boolean(true)))
                    .collect(),
            ),
            DataType::Float => Data::Floats(
                values
                    .clone()
                    .map(|v| if let Value::Float(x) = v { *x } else { 0.0 })
                    .collect(),
            ),
            DataType::Text => {
                let empty: Arc<str> = Arc::from("");
                Data::Text(
                    values
                        .clone()
                        .map(|v| {
                            if let Value::Text(x) = v {
                                Arc::from(x.as_str())
                            } else {
                                empty.clone()
                            }
                        })
                        .collect(),
                )
            }
            DataType::Blob => Data::Blobs(
                values
                    .clone()
                    .map(|v| {
                        if let Value::Blob(x) = v {
                            x.clone()
                        } else {
                            Vec::new()
                        }
                    })
                    .collect(),
            ),
        };
        Ok(Self {
            data,
            backing: None,
            validated_encoding: None,
            validity,
            len,
            dictionary: None,
            bounds: OnceLock::new(),
        })
    }
    fn expanded_bytes(&self) -> usize {
        if self.is_placeholder() {
            return 0;
        }
        if let Some(Backing::Dictionary { data, .. }) = &self.backing {
            return data.payload_bytes;
        }
        if let Some(Backing::TextArena { payload_bytes, .. }) = &self.backing {
            return *payload_bytes;
        }
        if matches!(
            &self.backing,
            Some(
                Backing::Sequence { .. }
                    | Backing::PackedU8 { .. }
                    | Backing::PackedU16 { .. }
                    | Backing::PackedU32 { .. }
            )
        ) {
            return self.len * 8;
        }
        if self.backing.is_some() {
            return self.resolved().expanded_bytes();
        }
        match &self.data {
            Data::Integers(v) => v.len() * 8,
            Data::Booleans(v) => v.len(),
            Data::Floats(v) => v.len() * 8,
            Data::Text(v) => v.iter().map(|text| text.len()).sum(),
            Data::Blobs(v) => v.iter().map(Vec::len).sum(),
        }
    }
    /// Conservative retained-allocation charge for a decoded immutable vector.
    /// Shared strings are charged once per allocation within this vector.
    pub fn retained_bytes(&self) -> usize {
        let encoding_charge = self
            .validated_encoding
            .as_ref()
            .map_or(0, |bytes| bytes.len() + 32);

        if let Some(backing) = &self.backing {
            return self.validity.capacity()
                + match backing {
                    Backing::Dictionary { data, reader } => {
                        let storage_charge = match &data.storage {
                            DictStorage::Arcs { values, codes } => {
                                64 + values.capacity() * std::mem::size_of::<Arc<str>>()
                                    + codes.capacity() * 2
                                    + values.iter().map(|v| string_charge(v)).sum::<usize>()
                            }
                            DictStorage::ArenaU8 {
                                arena,
                                offsets,
                                codes,
                            } => {
                                64 + string_charge(arena)
                                    + offsets.capacity() * 4
                                    + codes.capacity()
                            }
                            DictStorage::ArenaU16 {
                                arena,
                                offsets,
                                codes,
                            } => {
                                64 + string_charge(arena)
                                    + offsets.capacity() * 4
                                    + codes.capacity() * 2
                            }
                        };
                        storage_charge
                            + reader.get().map_or(0, |reader| {
                                64 + reader.codes.capacity() * 4
                                    + reader.codes_u16.as_ref().map_or(0, |c| c.capacity() * 2)
                                    + reader.values.as_ref().map_or(0, |v| {
                                        v.capacity() * std::mem::size_of::<Arc<str>>()
                                            + v.iter().map(|s| string_charge(s)).sum::<usize>()
                                    })
                                    + reader.expanded.get().map_or(0, |vector| {
                                        std::mem::size_of::<ColumnVector>()
                                            + vector.retained_bytes()
                                    })
                            })
                    }
                    Backing::Shared(vector) => {
                        std::mem::size_of::<ColumnVector>() + 32 + vector.retained_bytes()
                    }
                    Backing::PackedU8 {
                        offsets, decoded, ..
                    } => {
                        offsets.len()
                            + 32
                            + decoded.get().map_or(0, |vector| {
                                std::mem::size_of::<ColumnVector>() + vector.retained_bytes()
                            })
                    }
                    Backing::PackedU16 {
                        offsets, decoded, ..
                    } => {
                        offsets.len() * 2
                            + 32
                            + decoded.get().map_or(0, |vector| {
                                std::mem::size_of::<ColumnVector>() + vector.retained_bytes()
                            })
                    }
                    Backing::PackedU32 {
                        offsets, decoded, ..
                    } => {
                        offsets.len() * 4
                            + 32
                            + decoded.get().map_or(0, |vector| {
                                std::mem::size_of::<ColumnVector>() + vector.retained_bytes()
                            })
                    }
                    Backing::Sequence { decoded, .. } => decoded.get().map_or(0, |vector| {
                        std::mem::size_of::<ColumnVector>() + vector.retained_bytes()
                    }),
                    Backing::TextArena {
                        arena,
                        offsets,
                        decoded,
                        ..
                    } => {
                        64 + string_charge(arena)
                            + offsets.len() * 4
                            + decoded.get().map_or(0, |vector| {
                                std::mem::size_of::<ColumnVector>() + vector.retained_bytes()
                            })
                    }
                    Backing::Encoded { bytes, decoded } => {
                        bytes.len()
                            + 32
                            + decoded.get().map_or(0, |vector| {
                                std::mem::size_of::<ColumnVector>() + vector.retained_bytes()
                            })
                    }
                    Backing::Placeholder => 0,
                };
        }

        encoding_charge
            + self.dictionary.as_ref().map_or(0, |(values, codes)| {
                values.capacity() * std::mem::size_of::<Arc<str>>() + codes.capacity() * 4
            })
            + self.validity.capacity()
            + match &self.data {
                Data::Integers(v) => v.capacity() * std::mem::size_of::<i64>(),
                Data::Booleans(v) => v.capacity().div_ceil(8),
                Data::Floats(v) => v.capacity() * std::mem::size_of::<f64>(),
                Data::Text(v) => {
                    let allocations = if let Some((dictionary, _)) = &self.dictionary {
                        // Valid rows share dictionary allocations. NULL patches
                        // may own additional empty Arcs; account those separately.
                        let mut nulls = std::collections::HashSet::new();
                        dictionary
                            .iter()
                            .map(|value| string_charge(value))
                            .sum::<usize>()
                            + v.iter()
                                .enumerate()
                                .filter(|(row, _)| !self.validity.is_valid(*row))
                                .filter(|(_, value)| {
                                    nulls.insert(Arc::as_ptr(value) as *const () as usize)
                                })
                                .map(|(_, value)| string_charge(value))
                                .sum::<usize>()
                    } else {
                        let mut seen = std::collections::HashSet::new();
                        v.iter()
                            .filter(|value| seen.insert(Arc::as_ptr(value) as *const () as usize))
                            .map(|value| string_charge(value))
                            .sum::<usize>()
                    };
                    v.capacity() * std::mem::size_of::<Arc<str>>() + allocations
                }
                Data::Blobs(v) => {
                    v.capacity() * std::mem::size_of::<Vec<u8>>()
                        + v.iter().map(Vec::capacity).sum::<usize>()
                }
            }
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn placeholder(data_type: DataType, len: usize) -> Self {
        let data = match data_type {
            DataType::Integer => Data::Integers(Vec::new()),
            DataType::Boolean => Data::Booleans(Vec::new()),
            DataType::Float => Data::Floats(Vec::new()),
            DataType::Text => Data::Text(Vec::new()),
            DataType::Blob => Data::Blobs(Vec::new()),
        };
        Self {
            data,
            backing: Some(Backing::Placeholder),
            validated_encoding: None,
            validity: Validity::Bitmap(Arc::from([])),
            len,
            dictionary: None,
            bounds: OnceLock::new(),
        }
    }
    pub fn filter_rows(&self, indices: &[usize]) -> Result<Self> {
        if self.is_placeholder() {
            for &row in indices {
                if row >= self.len {
                    return Err(Error::Invalid("filter row index out of bounds".into()));
                }
            }
            return Ok(Self::placeholder(self.data_type(), indices.len()));
        }
        if self.backing.is_some() {
            return self.resolved().filter_rows(indices);
        }
        let new_len = indices.len();
        let mut validity_bits = vec![0u8; new_len.div_ceil(8)];
        let mut ones = 0usize;
        for (out_idx, &row) in indices.iter().enumerate() {
            if row >= self.len {
                return Err(Error::Invalid("filter row index out of bounds".into()));
            }
            if self.validity.is_valid(row) {
                validity_bits[out_idx / 8] |= 1 << (out_idx % 8);
                ones += 1;
            }
        }
        let validity = Validity::from_bytes(&validity_bits, new_len, ones);
        let data = match &self.data {
            Data::Integers(v) => Data::Integers(indices.iter().map(|&r| v[r]).collect()),
            Data::Booleans(v) => Data::Booleans(indices.iter().map(|&r| v[r]).collect()),
            Data::Floats(v) => Data::Floats(indices.iter().map(|&r| v[r]).collect()),
            Data::Text(v) => Data::Text(indices.iter().map(|&r| v[r].clone()).collect()),
            Data::Blobs(v) => Data::Blobs(indices.iter().map(|&r| v[r].clone()).collect()),
        };
        Ok(Self {
            data,
            backing: None,
            validated_encoding: None,
            validity,
            len: new_len,
            dictionary: None,
            bounds: OnceLock::new(),
        })
    }
    pub fn null_count(&self) -> usize {
        if self.is_placeholder() {
            return self.len;
        }
        self.validity.null_count(self.len)
    }
    /// Raw typed values; consult validity before using a row's value.
    pub fn integer_values(&self) -> Result<&[i64]> {
        if self.is_placeholder() {
            return Err(Error::Invalid("placeholder column accessed".into()));
        }
        if self.backing.is_some() {
            return self.resolved().integer_values();
        }
        let Data::Integers(values) = &self.data else {
            return Err(Error::Invalid(
                "integer accessor needs an integer column".into(),
            ));
        };
        Ok(values)
    }
    pub fn integer_slice(&self) -> Result<IntegerSlice<'_>> {
        if self.is_placeholder() {
            return Err(Error::Invalid("placeholder column accessed".into()));
        }
        if self.data_type() != DataType::Integer {
            return Err(Error::Invalid(
                "integer accessor needs an integer column".into(),
            ));
        }
        match &self.backing {
            Some(Backing::PackedU8 { base, offsets, .. }) => Ok(IntegerSlice::U8 {
                base: *base,
                offsets,
            }),
            Some(Backing::PackedU16 { base, offsets, .. }) => Ok(IntegerSlice::U16 {
                base: *base,
                offsets,
            }),
            Some(Backing::PackedU32 { base, offsets, .. }) => Ok(IntegerSlice::U32 {
                base: *base,
                offsets,
            }),
            Some(Backing::Sequence { start, step, .. }) => Ok(IntegerSlice::Sequence {
                start: *start,
                step: *step,
                len: self.len,
            }),
            _ => Ok(IntegerSlice::I64(self.integer_values()?)),
        }
    }
    /// Raw boolean values; consult validity before using a row's value.
    pub fn boolean_values(&self) -> Result<&[bool]> {
        if self.is_placeholder() {
            return Err(Error::Invalid("placeholder column accessed".into()));
        }
        if self.backing.is_some() {
            return self.resolved().boolean_values();
        }
        let Data::Booleans(values) = &self.data else {
            return Err(Error::Invalid(
                "boolean accessor needs a boolean column".into(),
            ));
        };
        Ok(values)
    }
    /// Raw float values; consult validity before using a row's value.
    pub fn float_values(&self) -> Result<&[f64]> {
        if self.is_placeholder() {
            return Err(Error::Invalid("placeholder column accessed".into()));
        }
        if self.backing.is_some() {
            return self.resolved().float_values();
        }
        let Data::Floats(values) = &self.data else {
            return Err(Error::Invalid("float accessor needs a float column".into()));
        };
        Ok(values)
    }
    /// Borrows immutable blob bytes without cloning. NULL returns None.
    #[inline]
    pub fn blob_value(&self, index: usize) -> Result<Option<&[u8]>> {
        if self.is_placeholder() {
            if self.data_type() != DataType::Blob {
                return Err(Error::Invalid("blob accessor needs a blob column".into()));
            }
            self.is_null(index)?;
            return Ok(None);
        }
        if self.backing.is_some() {
            return self.resolved().blob_value(index);
        }
        let Data::Blobs(values) = &self.data else {
            return Err(Error::Invalid("blob accessor needs a blob column".into()));
        };
        if self.is_null(index)? {
            Ok(None)
        } else {
            Ok(Some(&values[index]))
        }
    }
    pub fn integer_bounds(&self) -> Result<Option<(i64, i64)>> {
        if self.is_placeholder() {
            return Err(Error::Invalid("placeholder column accessed".into()));
        }
        if let Some(bounds) = self.bounds.get() {
            return Ok(*bounds);
        }
        if self.backing.is_some() {
            return self.resolved().integer_bounds();
        }
        let values = self.integer_values()?;
        Ok(*self.bounds.get_or_init(|| {
            let mut bounds = None;
            for row in self.valid_indices() {
                let value = values[row];
                bounds = Some(bounds.map_or((value, value), |(low, high): (i64, i64)| {
                    (low.min(value), high.max(value))
                }));
            }
            bounds
        }))
    }
    /// Exact lexicographical byte bounds across all non-NULL rows in a Text column.
    pub fn text_bounds(&self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        if self.is_placeholder() {
            return Err(Error::Invalid("placeholder column accessed".into()));
        }
        if self.data_type() != DataType::Text {
            return Err(Error::Invalid("text bounds needs a text column".into()));
        }
        fn update<'a>(bounds: &mut Option<(&'a [u8], &'a [u8])>, value: &'a [u8]) {
            *bounds = Some(match *bounds {
                None => (value, value),
                Some((low, high)) => (
                    if value < low { value } else { low },
                    if value > high { value } else { high },
                ),
            });
        }
        let mut bounds: Option<(&[u8], &[u8])> = None;
        if let Some(source) = self.dict_source() {
            let dict_len = source.dict_len();
            if dict_len > 0 {
                let mut seen = vec![false; dict_len];
                match (self.validity.bitmap(), source) {
                    (None, DictSource::Storage(DictStorage::ArenaU8 { codes, .. })) => {
                        for &c in codes {
                            seen[c as usize] = true;
                        }
                    }
                    (
                        None,
                        DictSource::Storage(
                            DictStorage::Arcs { codes, .. } | DictStorage::ArenaU16 { codes, .. },
                        ),
                    ) => {
                        for &c in codes {
                            seen[c as usize] = true;
                        }
                    }
                    (None, DictSource::Vec { codes, .. }) => {
                        for &c in codes {
                            if let Some(slot) = seen.get_mut(c as usize) {
                                *slot = true;
                            }
                        }
                    }
                    (Some(_), _) => {
                        for row in self.valid_indices() {
                            let c = source.code_at(row);
                            if let Some(slot) = seen.get_mut(c) {
                                *slot = true;
                            }
                        }
                    }
                }
                for (idx, used) in seen.into_iter().enumerate() {
                    if used {
                        update(&mut bounds, source.str_at(idx).as_bytes());
                    }
                }
            }
            return Ok(bounds.map(|(lo, hi)| (lo.to_vec(), hi.to_vec())));
        }
        if let Some(Backing::TextArena { arena, offsets, .. }) = &self.backing {
            for row in self.valid_indices() {
                let value = arena[offsets[row] as usize..offsets[row + 1] as usize].as_bytes();
                update(&mut bounds, value);
            }
            return Ok(bounds.map(|(lo, hi)| (lo.to_vec(), hi.to_vec())));
        }
        if self.backing.is_some() {
            return self.resolved().text_bounds();
        }
        let Data::Text(values) = &self.data else {
            unreachable!("checked text column");
        };
        for row in self.valid_indices() {
            update(&mut bounds, values[row].as_bytes());
        }
        Ok(bounds.map(|(lo, hi)| (lo.to_vec(), hi.to_vec())))
    }
    /// Inspects an already validated dictionary without materializing a reader.
    pub fn has_text_dictionary(&self) -> bool {
        self.dictionary.is_some() || matches!(&self.backing, Some(Backing::Dictionary { .. }))
    }
    fn exact_sequence(&self) -> Option<(i64, i64)> {
        let Data::Integers(values) = &self.data else {
            return None;
        };
        if self.null_count() != 0 || values.is_empty() || values.len() != self.len {
            return None;
        }
        let start = values[0];
        let step = if values.len() > 1 {
            values[1].checked_sub(start)?
        } else {
            0
        };
        values
            .windows(2)
            .all(|pair| pair[0].checked_add(step) == Some(pair[1]))
            .then_some((start, step))
    }
    /// A cached, non-null arithmetic sequence whose complete vector was
    /// checked when constructing the cache representation.
    pub fn cached_integer_sequence(&self) -> Option<(i64, i64)> {
        match &self.backing {
            Some(Backing::Sequence { start, step, .. }) => Some((*start, *step)),
            _ => None,
        }
    }
    /// Borrow zero-copy UTF-8 dictionary arena and offsets when arena-backed.
    #[inline]
    pub fn dict_arena(&self) -> Option<(&Arc<str>, &[u32])> {
        if self.is_placeholder() {
            return None;
        }
        if let Some(Backing::Dictionary { data, .. }) = &self.backing {
            return data.storage.arena_and_offsets();
        }
        None
    }
    /// True when the segment dictionary strings are strictly sorted lexicographically.
    #[inline]
    pub fn dict_is_sorted(&self) -> bool {
        !self.is_placeholder()
            && matches!(&self.backing, Some(Backing::Dictionary { data, .. }) if data.is_sorted_dict)
    }
    /// True when non-null segment dictionary codes are monotonically non-decreasing across rows.
    #[inline]
    pub fn dict_codes_sorted(&self) -> bool {
        !self.is_placeholder()
            && self.validity.bitmap().is_none()
            && matches!(&self.backing, Some(Backing::Dictionary { data, .. }) if data.codes_sorted)
    }
    /// Borrow zero-copy dictionary storage (`Arc<str>` slices or single UTF-8 arena)
    /// without materializing a `DictionaryReader`.
    pub fn text_dictionary_view(&self) -> Option<TextDictionaryView<'_>> {
        if self.is_placeholder() {
            return None;
        }
        if let Some(Backing::Dictionary { data, .. }) = &self.backing {
            return Some(match &data.storage {
                DictStorage::Arcs { values, codes } => {
                    TextDictionaryView::ArcsU16 { values, codes }
                }
                DictStorage::ArenaU8 {
                    arena,
                    offsets,
                    codes,
                } => TextDictionaryView::ArenaU8 {
                    arena,
                    offsets,
                    codes,
                },
                DictStorage::ArenaU16 {
                    arena,
                    offsets,
                    codes,
                } => TextDictionaryView::ArenaU16 {
                    arena,
                    offsets,
                    codes,
                },
            });
        }
        None
    }
    /// Borrow non-null plain UTF-8 text rows without cloning `Arc<str>` or
    /// materializing `Value::Text`. Returns `None` for placeholders, nullable
    /// columns, dictionary-encoded columns, or non-text vectors.
    #[inline]
    pub fn plain_text_view(&self) -> Option<PlainTextView<'_>> {
        if self.is_placeholder() || self.null_count() != 0 || self.data_type() != DataType::Text {
            return None;
        }
        match &self.backing {
            None => match &self.data {
                Data::Text(values) => Some(PlainTextView::Arcs(values)),
                _ => None,
            },
            Some(Backing::TextArena { arena, offsets, .. }) => {
                Some(PlainTextView::Arena { arena, offsets })
            }
            Some(Backing::Shared(inner)) => inner.plain_text_view(),
            Some(Backing::Encoded { .. }) => self.resolved().plain_text_view(),
            _ => None,
        }
    }
    /// Segment-local codes. Codes in NULL rows are unspecified; codes from
    /// different vectors must be mapped through their own dictionary values.
    pub fn text_dictionary(&self) -> Option<(&[Arc<str>], &[u32])> {
        if self.is_placeholder() {
            return None;
        }
        if let Some(Backing::Dictionary { data, reader }) = &self.backing {
            let reader = reader.get_or_init(|| {
                let values = match &data.storage {
                    DictStorage::Arcs { .. } => None,
                    _ => Some(data.storage.to_arc_vec()),
                };
                let codes_u16 = match &data.storage {
                    DictStorage::ArenaU8 { codes, .. } => {
                        Some(codes.iter().map(|&c| u16::from(c)).collect())
                    }
                    _ => None,
                };
                Box::new(DictionaryReader {
                    values,
                    codes_u16,
                    codes: data.storage.to_u32_codes(),
                    expanded: OnceLock::new(),
                })
            });
            let values: &[Arc<str>] = match (&data.storage, &reader.values) {
                (DictStorage::Arcs { values, .. }, _) => values.as_slice(),
                (_, Some(values)) => values.as_slice(),
                (_, None) => return None,
            };
            return Some((values, &reader.codes));
        }
        if self.backing.is_some() {
            return self.resolved().text_dictionary();
        }
        self.dictionary
            .as_ref()
            .map(|(dictionary, codes)| (dictionary.as_slice(), codes.as_slice()))
    }
    /// Zero-copy dictionary values and 16-bit codes without materializing a
    /// `DictionaryReader` for `DictStorage::Arcs`.
    pub fn text_dictionary_u16(&self) -> Option<(&[Arc<str>], &[u16])> {
        if self.is_placeholder() {
            return None;
        }
        if let Some(Backing::Dictionary { data, reader }) = &self.backing {
            match &data.storage {
                DictStorage::Arcs { values, codes } => return Some((values, codes)),
                DictStorage::ArenaU16 { codes, .. } => {
                    let reader = reader.get_or_init(|| {
                        Box::new(DictionaryReader {
                            values: Some(data.storage.to_arc_vec()),
                            codes_u16: None,
                            codes: data.storage.to_u32_codes(),
                            expanded: OnceLock::new(),
                        })
                    });
                    return reader
                        .values
                        .as_deref()
                        .map(|values| (values, codes.as_slice()));
                }
                DictStorage::ArenaU8 { codes, .. } => {
                    let reader = reader.get_or_init(|| {
                        Box::new(DictionaryReader {
                            values: Some(data.storage.to_arc_vec()),
                            codes_u16: Some(codes.iter().map(|&c| u16::from(c)).collect()),
                            codes: data.storage.to_u32_codes(),
                            expanded: OnceLock::new(),
                        })
                    });
                    if let (Some(values), Some(codes_u16)) =
                        (reader.values.as_deref(), reader.codes_u16.as_deref())
                    {
                        return Some((values, codes_u16));
                    }
                    return None;
                }
            }
        }
        None
    }
    #[inline]
    pub fn data_type(&self) -> DataType {
        match self.data {
            Data::Integers(_) => DataType::Integer,
            Data::Booleans(_) => DataType::Boolean,
            Data::Floats(_) => DataType::Float,
            Data::Text(_) => DataType::Text,
            Data::Blobs(_) => DataType::Blob,
        }
    }
    #[inline]
    pub fn is_null(&self, index: usize) -> Result<bool> {
        if index >= self.len {
            return Err(Error::Invalid("column row index out of bounds".into()));
        }
        if self.is_placeholder() {
            return Ok(true);
        }
        Ok(!self.validity.is_valid(index))
    }
    #[inline]
    pub fn value(&self, index: usize) -> Result<Value> {
        if self.is_placeholder() {
            self.is_null(index)?;
            return Ok(Value::Null);
        }
        if let Some(Backing::Sequence { start, step, .. }) = &self.backing {
            self.is_null(index)?;
            return Ok(Value::Integer(
                (*start as i128 + *step as i128 * index as i128) as i64,
            ));
        }
        if let Some(Backing::PackedU8 { base, offsets, .. }) = &self.backing {
            return if self.is_null(index)? {
                Ok(Value::Null)
            } else {
                Ok(Value::Integer(*base + i64::from(offsets[index])))
            };
        }
        if let Some(Backing::PackedU16 { base, offsets, .. }) = &self.backing {
            return if self.is_null(index)? {
                Ok(Value::Null)
            } else {
                Ok(Value::Integer(*base + i64::from(offsets[index])))
            };
        }
        if let Some(Backing::PackedU32 { base, offsets, .. }) = &self.backing {
            return if self.is_null(index)? {
                Ok(Value::Null)
            } else {
                Ok(Value::Integer(*base + i64::from(offsets[index])))
            };
        }
        if let Some(Backing::Dictionary { data, .. }) = &self.backing {
            return Ok(if self.is_null(index)? {
                Value::Null
            } else {
                Value::Text(data.storage.row_str(index).to_string())
            });
        }
        if let Some(Backing::TextArena { arena, offsets, .. }) = &self.backing {
            return Ok(if self.is_null(index)? {
                Value::Null
            } else {
                Value::Text(arena[offsets[index] as usize..offsets[index + 1] as usize].to_string())
            });
        }
        if self.backing.is_some() {
            return self.resolved().value(index);
        }
        if self.is_null(index)? {
            return Ok(Value::Null);
        }
        Ok(match &self.data {
            Data::Integers(v) => Value::Integer(v[index]),
            Data::Booleans(v) => Value::Boolean(v[index]),
            Data::Floats(v) => Value::Float(v[index]),
            Data::Text(v) => Value::Text(v[index].to_string()),
            Data::Blobs(v) => Value::Blob(v[index].clone()),
        })
    }
    /// Compare a borrowed cell with a retained ORDER BY value. NULL placement
    /// is independent of direction; nonfinite floats always fail validation.
    #[inline]
    pub fn compare_value(
        &self,
        row: usize,
        expected: &Value,
        nulls_first: bool,
        descending: bool,
    ) -> Result<std::cmp::Ordering> {
        if self.is_placeholder() {
            return Err(Error::Invalid("placeholder column accessed".into()));
        }
        if let (Some(Backing::Dictionary { data, .. }), Value::Text(expected)) =
            (&self.backing, expected)
            && !self.is_null(row)?
        {
            let order = data.storage.row_str(row).cmp(expected.as_str());
            return Ok(if descending { order.reverse() } else { order });
        }
        if let (Some(Backing::TextArena { arena, offsets, .. }), Value::Text(expected)) =
            (&self.backing, expected)
            && !self.is_null(row)?
        {
            let order =
                arena[offsets[row] as usize..offsets[row + 1] as usize].cmp(expected.as_str());
            return Ok(if descending { order.reverse() } else { order });
        }
        if let Some(packed_val) = match &self.backing {
            Some(Backing::PackedU8 { base, offsets, .. }) => Some(*base + i64::from(offsets[row])),
            Some(Backing::PackedU16 { base, offsets, .. }) => Some(*base + i64::from(offsets[row])),
            Some(Backing::PackedU32 { base, offsets, .. }) => Some(*base + i64::from(offsets[row])),
            _ => None,
        } {
            use std::cmp::Ordering;
            if matches!(expected, Value::Float(value) if !value.is_finite()) {
                return Err(Error::Unsupported(
                    "nonfinite float ORDER BY semantics".into(),
                ));
            }
            let null = self.is_null(row)?;
            match (null, matches!(expected, Value::Null)) {
                (true, true) => return Ok(Ordering::Equal),
                (true, false) => {
                    return Ok(if nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    });
                }
                (false, true) => {
                    return Ok(if nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    });
                }
                _ => {}
            }
            let Value::Integer(value) = expected else {
                return Err(Error::Invalid("ORDER BY comparison type mismatch".into()));
            };
            let order = packed_val.cmp(value);
            return Ok(if descending { order.reverse() } else { order });
        }
        if self.backing.is_some() {
            return self
                .resolved()
                .compare_value(row, expected, nulls_first, descending);
        }
        use std::cmp::Ordering;
        let null = self.is_null(row)?;
        if !null && matches!(&self.data, Data::Floats(values) if !values[row].is_finite())
            || matches!(expected, Value::Float(value) if !value.is_finite())
        {
            return Err(Error::Unsupported(
                "nonfinite float ORDER BY semantics".into(),
            ));
        }
        match (null, matches!(expected, Value::Null)) {
            (true, true) => return Ok(Ordering::Equal),
            (true, false) => {
                return Ok(if nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                });
            }
            (false, true) => {
                return Ok(if nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                });
            }
            _ => {}
        }
        let order = match (&self.data, expected) {
            (Data::Integers(values), Value::Integer(value)) => values[row].cmp(value),
            (Data::Booleans(values), Value::Boolean(value)) => values[row].cmp(value),
            (Data::Floats(values), Value::Float(value)) => values[row]
                .partial_cmp(value)
                .expect("finite floats validated"),
            (Data::Text(values), Value::Text(value)) => values[row].as_ref().cmp(value.as_str()),
            (Data::Blobs(values), Value::Blob(value)) => values[row].cmp(value),
            _ => return Err(Error::Invalid("ORDER BY comparison type mismatch".into())),
        };
        Ok(if descending { order.reverse() } else { order })
    }
    /// Borrows the UTF-8 string slice without allocating or populating `DictionaryReader`.
    #[inline]
    pub fn text_str(&self, index: usize) -> Result<Option<&str>> {
        if self.is_placeholder() {
            if self.data_type() != DataType::Text {
                return Err(Error::Invalid("text accessor needs a text column".into()));
            }
            self.is_null(index)?;
            return Ok(None);
        }
        if let Some(Backing::Dictionary { data, .. }) = &self.backing {
            return if self.is_null(index)? {
                Ok(None)
            } else {
                Ok(Some(data.storage.row_str(index)))
            };
        }
        if let Some(Backing::TextArena { arena, offsets, .. }) = &self.backing {
            return if self.is_null(index)? {
                Ok(None)
            } else {
                Ok(Some(
                    &arena[offsets[index] as usize..offsets[index + 1] as usize],
                ))
            };
        }
        if self.backing.is_some() {
            return self.resolved().text_str(index);
        }
        let Data::Text(values) = &self.data else {
            return Err(Error::Invalid("text accessor needs a text column".into()));
        };
        if self.is_null(index)? {
            Ok(None)
        } else {
            Ok(Some(values[index].as_ref()))
        }
    }
    /// Borrows the immutable shared text without allocating an owned Value.
    /// Typed execution may clone its Arc to retain a dictionary entry across
    /// batches. NULL returns None; a non-text vector or invalid index is an error.
    #[inline]
    pub fn text_value(&self, index: usize) -> Result<Option<&Arc<str>>> {
        if self.is_placeholder() {
            if self.data_type() != DataType::Text {
                return Err(Error::Invalid("text accessor needs a text column".into()));
            }
            self.is_null(index)?;
            return Ok(None);
        }
        if let Some(Backing::Dictionary { data, reader }) = &self.backing {
            return if self.is_null(index)? {
                Ok(None)
            } else {
                match &data.storage {
                    DictStorage::Arcs { values, codes } => Ok(Some(&values[codes[index] as usize])),
                    _ => {
                        let reader = reader.get_or_init(|| {
                            let codes_u16 = match &data.storage {
                                DictStorage::ArenaU8 { codes, .. } => {
                                    Some(codes.iter().map(|&c| u16::from(c)).collect())
                                }
                                _ => None,
                            };
                            Box::new(DictionaryReader {
                                values: Some(data.storage.to_arc_vec()),
                                codes_u16,
                                codes: data.storage.to_u32_codes(),
                                expanded: OnceLock::new(),
                            })
                        });
                        let values = reader
                            .values
                            .as_ref()
                            .expect("arena reader materializes Arc<str> values");
                        Ok(Some(&values[data.storage.code_at(index)]))
                    }
                }
            };
        }
        if self.backing.is_some() {
            return self.resolved().text_value(index);
        }
        let Data::Text(values) = &self.data else {
            return Err(Error::Invalid("text accessor needs a text column".into()));
        };
        if self.is_null(index)? {
            Ok(None)
        } else {
            Ok(Some(&values[index]))
        }
    }
    fn replace(&mut self, row: usize, value: &Value) -> Result<()> {
        // Replacements must never reuse bytes belonging to an older row value.
        self.validated_encoding = None;

        if self.backing.is_some() {
            *self = self.resolved().clone();
            self.validated_encoding = None;
        }

        if row >= self.len || value.data_type().is_some_and(|ty| ty != self.data_type()) {
            return Err(Error::Invalid(
                "column replacement index or type mismatch".into(),
            ));
        }
        let was_null = self.is_null(row)?;
        match (&mut self.data, value) {
            (Data::Integers(values), Value::Integer(value)) => {
                values[row] = *value;
                self.bounds = OnceLock::new();
            }
            (Data::Booleans(values), Value::Boolean(value)) => values[row] = *value,
            (Data::Floats(values), Value::Float(value)) => values[row] = *value,
            (Data::Text(values), Value::Text(value)) => {
                if was_null || values[row].as_ref() != value {
                    values[row] = Arc::from(value.as_str());
                    self.dictionary = None;
                }
            }
            (Data::Blobs(values), Value::Blob(value)) => values[row] = value.clone(),
            (data, Value::Null) => match data {
                Data::Integers(values) => {
                    values[row] = 0;
                    self.bounds = OnceLock::new();
                }
                Data::Booleans(values) => values[row] = false,
                Data::Floats(values) => values[row] = 0.0,
                Data::Text(values) => values[row] = Arc::from(""),
                Data::Blobs(values) => values[row].clear(),
            },
            _ => unreachable!("replacement type validated"),
        }
        let mut bits = self.validity.to_mut_vec(self.len);
        let bit = 1 << (row % 8);
        if matches!(value, Value::Null) {
            bits[row / 8] &= !bit;
        } else {
            bits[row / 8] |= bit;
        }
        let ones: usize = bits.iter().map(|b| b.count_ones() as usize).sum();
        self.validity = Validity::from_bytes(&bits, self.len, ones);
        Ok(())
    }
    // Compare without allocating strings or expanding a dictionary. Floating
    // point bit equality preserves signed zero and NaN payloads on updates.
    #[inline]
    fn cell_matches(&self, row: usize, value: RecordValue<'_>) -> Result<bool> {
        if self.is_null(row)? {
            return Ok(matches!(value, RecordValue::Null));
        }
        if let RecordValue::Text(value) = value {
            return Ok(self.text_str(row)?.is_some_and(|old| old == value));
        }
        if let (Some(Backing::Sequence { .. }), RecordValue::Integer(value)) =
            (&self.backing, value)
        {
            return Ok(self.value(row)? == Value::Integer(value));
        }
        if let (Some(Backing::PackedU8 { base, offsets, .. }), RecordValue::Integer(value)) =
            (&self.backing, value)
        {
            return Ok(*base + i64::from(offsets[row]) == value);
        }
        if let (Some(Backing::PackedU16 { base, offsets, .. }), RecordValue::Integer(value)) =
            (&self.backing, value)
        {
            return Ok(*base + i64::from(offsets[row]) == value);
        }
        if let (Some(Backing::PackedU32 { base, offsets, .. }), RecordValue::Integer(value)) =
            (&self.backing, value)
        {
            return Ok(*base + i64::from(offsets[row]) == value);
        }
        let data = &self.resolved().data;
        Ok(match (data, value) {
            (Data::Integers(v), RecordValue::Integer(value)) => v[row] == value,
            (Data::Booleans(v), RecordValue::Boolean(value)) => v[row] == value,
            (Data::Floats(v), RecordValue::Float(value)) => v[row].to_bits() == value.to_bits(),
            (Data::Blobs(v), RecordValue::Blob(value)) => v[row].as_slice() == value,
            _ => false,
        })
    }
    fn cell_payload_bytes(&self, row: usize) -> Result<usize> {
        if self.is_null(row)? {
            return Ok(0);
        }
        Ok(match self.data_type() {
            DataType::Integer | DataType::Float => 8,
            DataType::Boolean => 1,
            DataType::Text => self.text_str(row)?.expect("nonnull text").len(),
            DataType::Blob => match &self.resolved().data {
                Data::Blobs(values) => values[row].len(),
                _ => unreachable!("blob type"),
            },
        })
    }
    fn value_payload_bytes(&self) -> usize {
        if self.is_placeholder() {
            return 0;
        }
        if let Some(Backing::Dictionary { data, .. }) = &self.backing {
            return data.payload_bytes;
        }
        if let Some(Backing::TextArena { payload_bytes, .. }) = &self.backing {
            return *payload_bytes;
        }
        if matches!(
            &self.backing,
            Some(
                Backing::Sequence { .. }
                    | Backing::PackedU8 { .. }
                    | Backing::PackedU16 { .. }
                    | Backing::PackedU32 { .. }
            )
        ) {
            return (self.len - self.null_count()) * 8;
        }
        if self.backing.is_some() {
            return self.resolved().value_payload_bytes();
        }
        match &self.data {
            Data::Integers(_) | Data::Floats(_) => (self.len - self.null_count()) * 8,
            Data::Booleans(_) => self.len - self.null_count(),
            Data::Text(values) => self.valid_indices().map(|row| values[row].len()).sum(),
            Data::Blobs(values) => self.valid_indices().map(|row| values[row].len()).sum(),
        }
    }
    fn valid_indices(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.len).filter(|i| self.validity.is_valid(*i))
    }
    #[cfg(test)]
    pub(crate) fn encode_column_bytes(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.encode_into(&mut bytes)?;
        Ok(bytes)
    }
    #[inline]
    fn dict_source(&self) -> Option<DictSource<'_>> {
        match &self.backing {
            Some(Backing::Dictionary { data, .. }) => Some(DictSource::Storage(&data.storage)),
            None => match &self.dictionary {
                Some((dict, codes)) if codes.len() == self.len => {
                    Some(DictSource::Vec { dict, codes })
                }
                _ => None,
            },
            _ => None,
        }
    }

    fn encode_analytics_dict_from_source(&self, source: DictSource<'_>) -> Result<Option<Vec<u8>>> {
        let nulls = self.null_count();
        let count = self.len - nulls;
        if count == 0 {
            return Ok(None);
        }
        let dict_len_raw = source.dict_len();
        if dict_len_raw == 0 {
            return Ok(None);
        }
        let mut freq = vec![0u32; dict_len_raw];
        match (self.validity.bitmap(), source) {
            (None, DictSource::Storage(DictStorage::ArenaU8 { codes, .. })) => {
                for &c in codes {
                    freq[c as usize] += 1;
                }
            }
            (
                None,
                DictSource::Storage(
                    DictStorage::Arcs { codes, .. } | DictStorage::ArenaU16 { codes, .. },
                ),
            ) => {
                for &c in codes {
                    let idx = c as usize;
                    if idx >= dict_len_raw {
                        return Ok(None);
                    }
                    freq[idx] += 1;
                }
            }
            (None, DictSource::Vec { codes, .. }) => {
                for &c in codes {
                    let idx = c as usize;
                    if idx >= dict_len_raw {
                        return Ok(None);
                    }
                    freq[idx] += 1;
                }
            }
            _ => {
                for row in self.valid_indices() {
                    let idx = source.code_at(row);
                    if idx >= dict_len_raw {
                        return Ok(None);
                    }
                    freq[idx] += 1;
                }
            }
        }

        let mut plain_len = 0usize;
        let mut used: Vec<(usize, &str)> = Vec::with_capacity(dict_len_raw.min(256));
        for (idx, &f) in freq.iter().enumerate() {
            if f > 0 {
                let s = source.str_at(idx);
                plain_len += (f as usize) * (4 + s.len());
                used.push((idx, s));
            }
        }
        let dict_len = used.len();
        if dict_len == 0 || dict_len > usize::from(u16::MAX) {
            return Ok(None);
        }
        used.sort_unstable_by_key(|&(_, s)| s);
        let mut remap = vec![0u16; dict_len_raw];
        let mut arena_len = 0usize;
        for (new_idx, &(old_idx, s)) in used.iter().enumerate() {
            remap[old_idx] = new_idx as u16;
            arena_len += s.len();
        }
        let Ok(arena_u32) = u32::try_from(arena_len) else {
            return Ok(None);
        };
        let code_width: u8 = if dict_len <= 256 { 1 } else { 2 };
        let use_blocked = dict_len >= DICT_BLOCK_MIN_ENTRIES;
        let dict_blocks = if use_blocked {
            dict_len.div_ceil(DICT_BLOCK_ENTRIES)
        } else {
            0
        };
        let est = 9 + dict_blocks * 4 + dict_len * 2 + arena_len + count * usize::from(code_width);
        let mut payload = Vec::with_capacity(est);
        payload.extend_from_slice(&(dict_len as u32).to_le_bytes());
        payload.push(code_width);
        payload.extend_from_slice(&arena_u32.to_le_bytes());
        if use_blocked {
            let table_start = payload.len();
            payload.resize(table_start + dict_blocks * 4, 0);
            let data_start = payload.len();
            for (b, chunk) in used.chunks(DICT_BLOCK_ENTRIES).enumerate() {
                for &(_, s) in chunk {
                    put_varint(&mut payload, s.len() as u64);
                }
                for &(_, s) in chunk {
                    payload.extend_from_slice(s.as_bytes());
                }
                let end = u32::try_from(payload.len() - data_start)
                    .map_err(|_| Error::Invalid("dictionary block exceeds u32".into()))?;
                payload[table_start + b * 4..table_start + b * 4 + 4]
                    .copy_from_slice(&end.to_le_bytes());
            }
        } else {
            for &(_, s) in &used {
                put_varint(&mut payload, s.len() as u64);
            }
            for &(_, s) in &used {
                payload.extend_from_slice(s.as_bytes());
            }
        }

        let dict_end = payload.len();

        let mut prev_old: Option<usize> = None;
        let mut prev_new: u16 = 0;
        let emit_u8 =
            |payload: &mut Vec<u8>, old_code: usize, p_old: &mut Option<usize>, p_new: &mut u16| {
                let mapped = if *p_old == Some(old_code) {
                    *p_new
                } else {
                    let m = remap[old_code];
                    *p_old = Some(old_code);
                    *p_new = m;
                    m
                };
                payload.push(mapped as u8);
            };
        let emit_u16 =
            |payload: &mut Vec<u8>, old_code: usize, p_old: &mut Option<usize>, p_new: &mut u16| {
                let mapped = if *p_old == Some(old_code) {
                    *p_new
                } else {
                    let m = remap[old_code];
                    *p_old = Some(old_code);
                    *p_new = m;
                    m
                };
                payload.extend_from_slice(&mapped.to_le_bytes());
            };

        if code_width == 1 {
            match (self.validity.bitmap(), source) {
                (None, DictSource::Storage(DictStorage::ArenaU8 { codes, .. })) => {
                    for &c in codes {
                        emit_u8(&mut payload, c as usize, &mut prev_old, &mut prev_new);
                    }
                }
                (
                    None,
                    DictSource::Storage(
                        DictStorage::Arcs { codes, .. } | DictStorage::ArenaU16 { codes, .. },
                    ),
                ) => {
                    for &c in codes {
                        emit_u8(&mut payload, c as usize, &mut prev_old, &mut prev_new);
                    }
                }
                (None, DictSource::Vec { codes, .. }) => {
                    for &c in codes {
                        emit_u8(&mut payload, c as usize, &mut prev_old, &mut prev_new);
                    }
                }
                _ => {
                    for row in self.valid_indices() {
                        emit_u8(
                            &mut payload,
                            source.code_at(row),
                            &mut prev_old,
                            &mut prev_new,
                        );
                    }
                }
            }
        } else {
            match (self.validity.bitmap(), source) {
                (None, DictSource::Storage(DictStorage::ArenaU8 { codes, .. })) => {
                    for &c in codes {
                        emit_u16(&mut payload, c as usize, &mut prev_old, &mut prev_new);
                    }
                }
                (
                    None,
                    DictSource::Storage(
                        DictStorage::Arcs { codes, .. } | DictStorage::ArenaU16 { codes, .. },
                    ),
                ) => {
                    for &c in codes {
                        emit_u16(&mut payload, c as usize, &mut prev_old, &mut prev_new);
                    }
                }
                (None, DictSource::Vec { codes, .. }) => {
                    for &c in codes {
                        emit_u16(&mut payload, c as usize, &mut prev_old, &mut prev_new);
                    }
                }
                _ => {
                    for row in self.valid_indices() {
                        emit_u16(
                            &mut payload,
                            source.code_at(row),
                            &mut prev_old,
                            &mut prev_new,
                        );
                    }
                }
            }
        }

        if nulls == 0
            && count >= RLE_MIN_ROWS
            && let Some(rle_payload) = maybe_build_rle_dict_payload(
                dict_len,
                code_width,
                arena_u32,
                use_blocked,
                &payload[9..dict_end],
                &payload[dict_end..],
                count,
                plain_len,
            )?
        {
            let mut out = Vec::new();
            self.encoded_analytics_payload(6, &rle_payload, &mut out)?;
            return Ok(Some(out));
        }

        if payload.len() >= plain_len {
            return Ok(None);
        }
        let codec = if use_blocked { 5 } else { 4 };
        let mut out = Vec::new();
        self.encoded_analytics_payload(codec, &payload, &mut out)?;
        Ok(Some(out))
    }

    pub(crate) fn encode_analytics_column_bytes(&self) -> Result<Vec<u8>> {
        if self.is_placeholder() {
            return Err(Error::Invalid("cannot encode placeholder column".into()));
        }
        if self.data_type() == DataType::Text
            && let Some(source) = self.dict_source()
        {
            return match self.encode_analytics_dict_from_source(source)? {
                Some(encoded) => Ok(encoded),
                None => self.encode_analytics_fallback_bytes(),
            };
        }
        if let Some(Backing::Sequence { start, step, .. }) = &self.backing
            && self.len >= 3
            && self.validity.null_count(self.len) == 0
        {
            let mut payload = [0u8; 16];
            payload[..8].copy_from_slice(&start.to_le_bytes());
            payload[8..].copy_from_slice(&step.to_le_bytes());
            let mut out = Vec::new();
            self.encoded_analytics_payload(4, &payload, &mut out)?;
            return Ok(out);
        }
        if self.backing.is_some() {
            return self.resolved().encode_analytics_column_bytes();
        }
        if let Data::Integers(values) = &self.data {
            let nulls = self.null_count();
            let count = self.len - nulls;
            if nulls == 0
                && self.len >= 3
                && let Some((start, step)) = self.exact_sequence()
            {
                let mut payload = [0u8; 16];
                payload[..8].copy_from_slice(&start.to_le_bytes());
                payload[8..].copy_from_slice(&step.to_le_bytes());
                let mut out = Vec::new();
                self.encoded_analytics_payload(4, &payload, &mut out)?;
                return Ok(out);
            }
            if count >= 2 {
                let mut min_v = i64::MAX;
                let mut max_v = i64::MIN;
                if nulls == 0 {
                    for &v in values {
                        if v < min_v {
                            min_v = v;
                        }
                        if v > max_v {
                            max_v = v;
                        }
                    }
                } else {
                    for_each_valid_bit(self.validity.bitmap(), self.len, |row| {
                        let v = values[row];
                        if v < min_v {
                            min_v = v;
                        }
                        if v > max_v {
                            max_v = v;
                        }
                    });
                }
                if let Some(span) = max_v.checked_sub(min_v)
                    && span <= i64::from(u8::MAX)
                {
                    let max_off = span as u8;
                    if nulls == 0 && count >= BITPACK_MIN_COUNT && (1..=127).contains(&max_off) {
                        let payload = encode_bitpacked_u8(values, min_v, max_off);
                        let mut out = Vec::new();
                        self.encoded_analytics_payload(3, &payload, &mut out)?;
                        return Ok(out);
                    }
                    let mut payload = Vec::with_capacity(9 + count);
                    payload.extend_from_slice(&min_v.to_le_bytes());
                    payload.push(max_off);
                    if nulls == 0 {
                        for &v in values {
                            payload.push((v - min_v) as u8);
                        }
                    } else {
                        for_each_valid_bit(self.validity.bitmap(), self.len, |row| {
                            payload.push((values[row] - min_v) as u8);
                        });
                    }
                    let mut out = Vec::new();
                    self.encoded_analytics_payload(5, &payload, &mut out)?;
                    return Ok(out);
                }
                if let Some(span) = max_v.checked_sub(min_v)
                    && span <= i64::from(u16::MAX)
                {
                    let max_off = span as u16;
                    let mut payload = Vec::with_capacity(10 + count * 2);
                    payload.extend_from_slice(&min_v.to_le_bytes());
                    payload.extend_from_slice(&max_off.to_le_bytes());
                    if nulls == 0 {
                        for &v in values {
                            payload.extend_from_slice(&((v - min_v) as u16).to_le_bytes());
                        }
                    } else {
                        for_each_valid_bit(self.validity.bitmap(), self.len, |row| {
                            payload
                                .extend_from_slice(&((values[row] - min_v) as u16).to_le_bytes());
                        });
                    }
                    let mut out = Vec::new();
                    self.encoded_analytics_payload(6, &payload, &mut out)?;
                    return Ok(out);
                }
                let mut fits_i16 = true;
                let mut fits_i32 = true;
                let mut prev: Option<i64> = None;
                let mut first = 0i64;
                if nulls == 0 {
                    first = values[0];
                    let mut p = first;
                    for &v in &values[1..] {
                        let Some(d) = v.checked_sub(p) else {
                            fits_i16 = false;
                            fits_i32 = false;
                            break;
                        };
                        if i16::try_from(d).is_err() {
                            fits_i16 = false;
                        }
                        if i32::try_from(d).is_err() {
                            fits_i32 = false;
                            break;
                        }
                        p = v;
                    }
                } else {
                    for_each_valid_bit(self.validity.bitmap(), self.len, |row| {
                        if !fits_i32 {
                            return;
                        }
                        let v = values[row];
                        match prev {
                            None => first = v,
                            Some(p) => {
                                let Some(d) = v.checked_sub(p) else {
                                    fits_i16 = false;
                                    fits_i32 = false;
                                    return;
                                };
                                if i16::try_from(d).is_err() {
                                    fits_i16 = false;
                                }
                                if i32::try_from(d).is_err() {
                                    fits_i32 = false;
                                }
                            }
                        }
                        prev = Some(v);
                    });
                }
                if fits_i16 {
                    if count >= DELTA_BLOCK_MIN_COUNT {
                        let payload = encode_block_delta_fixed(
                            values,
                            self.validity.bitmap(),
                            self.len,
                            count,
                            2,
                        );
                        let mut out = Vec::new();
                        self.encoded_analytics_payload(10, &payload, &mut out)?;
                        return Ok(out);
                    }
                    let mut payload = Vec::with_capacity(8 + (count - 1) * 2);
                    payload.extend_from_slice(&first.to_le_bytes());
                    if nulls == 0 {
                        let mut p = first;
                        for &v in &values[1..] {
                            payload.extend_from_slice(&((v - p) as i16).to_le_bytes());
                            p = v;
                        }
                    } else {
                        let mut p = None;
                        for_each_valid_bit(self.validity.bitmap(), self.len, |row| {
                            let v = values[row];
                            if let Some(prev) = p {
                                payload.extend_from_slice(&((v - prev) as i16).to_le_bytes());
                            }
                            p = Some(v);
                        });
                    }
                    let mut out = Vec::new();
                    self.encoded_analytics_payload(7, &payload, &mut out)?;
                    return Ok(out);
                }
                if let Some(span) = max_v.checked_sub(min_v)
                    && span <= i64::from(u32::MAX)
                {
                    let max_off = span as u32;
                    let mut payload = Vec::with_capacity(12 + count * 4);
                    payload.extend_from_slice(&min_v.to_le_bytes());
                    payload.extend_from_slice(&max_off.to_le_bytes());
                    if nulls == 0 {
                        for &v in values {
                            payload.extend_from_slice(&((v - min_v) as u32).to_le_bytes());
                        }
                    } else {
                        for_each_valid_bit(self.validity.bitmap(), self.len, |row| {
                            payload
                                .extend_from_slice(&((values[row] - min_v) as u32).to_le_bytes());
                        });
                    }
                    let mut out = Vec::new();
                    self.encoded_analytics_payload(8, &payload, &mut out)?;
                    return Ok(out);
                }
                if fits_i32 {
                    if count >= DELTA_BLOCK_MIN_COUNT {
                        let payload = encode_block_delta_fixed(
                            values,
                            self.validity.bitmap(),
                            self.len,
                            count,
                            4,
                        );
                        let mut out = Vec::new();
                        self.encoded_analytics_payload(11, &payload, &mut out)?;
                        return Ok(out);
                    }
                    let mut payload = Vec::with_capacity(8 + (count - 1) * 4);
                    payload.extend_from_slice(&first.to_le_bytes());
                    if nulls == 0 {
                        let mut p = first;
                        for &v in &values[1..] {
                            payload.extend_from_slice(&((v - p) as i32).to_le_bytes());
                            p = v;
                        }
                    } else {
                        let mut p = None;
                        for_each_valid_bit(self.validity.bitmap(), self.len, |row| {
                            let v = values[row];
                            if let Some(prev) = p {
                                payload.extend_from_slice(&((v - prev) as i32).to_le_bytes());
                            }
                            p = Some(v);
                        });
                    }
                    let mut out = Vec::new();
                    self.encoded_analytics_payload(9, &payload, &mut out)?;
                    return Ok(out);
                }
                if count >= DELTA_BLOCK_MIN_COUNT {
                    let bitmap_bytes = if nulls == 0 { 0 } else { self.len.div_ceil(8) };
                    let max_payload_bytes = MAX_SEGMENT_BYTES
                        .saturating_sub(2 + bitmap_bytes)
                        .min((count * 8).saturating_sub(1));
                    if let Some(payload) = encode_block_delta_varint(
                        values,
                        self.validity.bitmap(),
                        self.len,
                        count,
                        max_payload_bytes,
                    ) {
                        let mut out = Vec::new();
                        self.encoded_analytics_payload(12, &payload, &mut out)?;
                        return Ok(out);
                    }
                }
            }
            return self.encode_analytics_fallback_bytes();
        }
        if let Data::Text(values) = &self.data {
            let nulls = self.null_count();
            let count = self.len - nulls;
            if count > 0 {
                let mut seen: std::collections::HashSet<&str, FastStrBuildHasher> =
                    std::collections::HashSet::with_capacity_and_hasher(
                        count.min(256),
                        FastStrBuildHasher,
                    );
                let mut plain_len = 0usize;
                let mut last: Option<&str> = None;
                for row in self.valid_indices() {
                    let s = values[row].as_ref();
                    plain_len += 4 + s.len();
                    if last != Some(s) {
                        seen.insert(s);
                        last = Some(s);
                    }
                }
                let dict_len = seen.len();
                if dict_len <= usize::from(u16::MAX) {
                    let mut unique: Vec<&str> = seen.into_iter().collect();
                    unique.sort_unstable();
                    let code_width: u8 = if dict_len <= 256 { 1 } else { 2 };
                    let arena_len: usize = unique.iter().map(|s| s.len()).sum();
                    if let Ok(arena_u32) = u32::try_from(arena_len) {
                        let use_blocked = dict_len >= DICT_BLOCK_MIN_ENTRIES;
                        let dict_blocks = if use_blocked {
                            dict_len.div_ceil(DICT_BLOCK_ENTRIES)
                        } else {
                            0
                        };
                        let est = 9
                            + dict_blocks * 4
                            + dict_len * 2
                            + arena_len
                            + count * usize::from(code_width);
                        let mut payload = Vec::with_capacity(est);
                        payload.extend_from_slice(&(dict_len as u32).to_le_bytes());
                        payload.push(code_width);
                        payload.extend_from_slice(&arena_u32.to_le_bytes());
                        if use_blocked {
                            let table_start = payload.len();
                            payload.resize(table_start + dict_blocks * 4, 0);
                            let data_start = payload.len();
                            for (b, chunk) in unique.chunks(DICT_BLOCK_ENTRIES).enumerate() {
                                for &s in chunk {
                                    put_varint(&mut payload, s.len() as u64);
                                }
                                for &s in chunk {
                                    payload.extend_from_slice(s.as_bytes());
                                }
                                let end =
                                    u32::try_from(payload.len() - data_start).map_err(|_| {
                                        Error::Invalid("dictionary block exceeds u32".into())
                                    })?;
                                payload[table_start + b * 4..table_start + b * 4 + 4]
                                    .copy_from_slice(&end.to_le_bytes());
                            }
                        } else {
                            for &s in &unique {
                                put_varint(&mut payload, s.len() as u64);
                            }
                            for &s in &unique {
                                payload.extend_from_slice(s.as_bytes());
                            }
                        }
                        let dict_end = payload.len();
                        if dict_len <= 16 {
                            let mut prev_idx: Option<(&str, u8)> = None;
                            for row in self.valid_indices() {
                                let s = values[row].as_ref();
                                let idx = match prev_idx {
                                    Some((ps, pi)) if ps == s => pi,
                                    _ => {
                                        let pi = unique
                                            .iter()
                                            .position(|&u| u == s)
                                            .expect("unique dictionary entry")
                                            as u8;
                                        prev_idx = Some((s, pi));
                                        pi
                                    }
                                };
                                payload.push(idx);
                            }
                        } else {
                            let mut map: std::collections::HashMap<&str, u16, FastStrBuildHasher> =
                                std::collections::HashMap::with_capacity_and_hasher(
                                    dict_len,
                                    FastStrBuildHasher,
                                );
                            for (idx, &s) in unique.iter().enumerate() {
                                map.insert(s, idx as u16);
                            }
                            let mut prev_idx: Option<(&str, u16)> = None;
                            if code_width == 1 {
                                for row in self.valid_indices() {
                                    let s = values[row].as_ref();
                                    let idx = match prev_idx {
                                        Some((ps, pi)) if ps == s => pi,
                                        _ => {
                                            let pi = map[s];
                                            prev_idx = Some((s, pi));
                                            pi
                                        }
                                    };
                                    payload.push(idx as u8);
                                }
                            } else {
                                for row in self.valid_indices() {
                                    let s = values[row].as_ref();
                                    let idx = match prev_idx {
                                        Some((ps, pi)) if ps == s => pi,
                                        _ => {
                                            let pi = map[s];
                                            prev_idx = Some((s, pi));
                                            pi
                                        }
                                    };
                                    payload.extend_from_slice(&idx.to_le_bytes());
                                }
                            }
                        }
                        if nulls == 0
                            && count >= RLE_MIN_ROWS
                            && let Some(rle_payload) = maybe_build_rle_dict_payload(
                                dict_len,
                                code_width,
                                arena_u32,
                                use_blocked,
                                &payload[9..dict_end],
                                &payload[dict_end..],
                                count,
                                plain_len,
                            )?
                        {
                            let mut out = Vec::new();
                            self.encoded_analytics_payload(6, &rle_payload, &mut out)?;
                            return Ok(out);
                        }
                        if payload.len() < plain_len {
                            let codec = if use_blocked { 5 } else { 4 };
                            let mut out = Vec::new();
                            self.encoded_analytics_payload(codec, &payload, &mut out)?;
                            return Ok(out);
                        }
                    }
                }
            }
        }
        self.encode_analytics_fallback_bytes()
    }
    fn encode_analytics_fallback_bytes(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.encode_into_with_mode(&mut bytes, true)?;
        Ok(bytes)
    }
    #[cfg(test)]
    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        self.encode_column_bytes()
    }
    fn encode_into(&self, output: &mut Vec<u8>) -> Result<()> {
        self.encode_into_with_mode(output, false)
    }
    fn encode_into_with_mode(&self, output: &mut Vec<u8>, allow_all_valid: bool) -> Result<()> {
        if self.is_placeholder() {
            return Err(Error::Invalid("cannot encode placeholder column".into()));
        }
        // Exact immutable bytes have already passed the complete decoder.
        // A replacement always clears this field before changing a cell.
        // Reusing them also leaves deferred, unrelated columns undecoded.
        if let Some(bytes) = &self.validated_encoding {
            if allow_all_valid
                && self.null_count() == 0
                && bytes.len() >= 2
                && (bytes[1] & CODEC_ALL_VALID_FLAG) == 0
            {
                let bitmap_len = self.len.div_ceil(8);
                if bytes.len() >= 2 + bitmap_len {
                    output.reserve(bytes.len() - bitmap_len);
                    output.push(bytes[0]);
                    output.push(bytes[1] | CODEC_ALL_VALID_FLAG);
                    output.extend_from_slice(&bytes[2 + bitmap_len..]);
                    return Ok(());
                }
            }
            output.extend_from_slice(bytes);
            return Ok(());
        }
        if let Some(Backing::Encoded { bytes, .. }) = &self.backing {
            if allow_all_valid
                && self.null_count() == 0
                && bytes.len() >= 2
                && (bytes[1] & CODEC_ALL_VALID_FLAG) == 0
            {
                let bitmap_len = self.len.div_ceil(8);
                if bytes.len() >= 2 + bitmap_len {
                    output.reserve(bytes.len() - bitmap_len);
                    output.push(bytes[0]);
                    output.push(bytes[1] | CODEC_ALL_VALID_FLAG);
                    output.extend_from_slice(&bytes[2 + bitmap_len..]);
                    return Ok(());
                }
            }
            output.extend_from_slice(bytes);
            return Ok(());
        }
        if self.backing.is_some() {
            return self
                .resolved()
                .encode_into_with_mode(output, allow_all_valid);
        }
        if let Data::Integers(values) = &self.data {
            let count = self.len - self.null_count();
            let mut delta = Vec::with_capacity(count.saturating_add(8));
            let mut previous = None;
            let mut fits = true;
            for row in self.valid_indices() {
                let value = values[row];
                if let Some(prior) = previous {
                    if let Some(diff) = value.checked_sub(prior) {
                        put_varint(&mut delta, ((diff << 1) ^ (diff >> 63)) as u64);
                    } else {
                        fits = false;
                        break;
                    }
                } else {
                    delta.extend_from_slice(&value.to_le_bytes());
                }
                previous = Some(value);
            }
            if fits && delta.len() < count * 8 {
                return self.encoded_payload_with_mode(1, &delta, allow_all_valid, output);
            }
            let mut plain = Vec::with_capacity(count * 8);
            for row in self.valid_indices() {
                plain.extend_from_slice(&values[row].to_le_bytes());
            }
            return self.encoded_payload_with_mode(0, &plain, allow_all_valid, output);
        }
        // Builders/decoders retain an exact dictionary. Reuse it only if its
        // codes are in first-occurrence order with no unused entries, which is
        // the legacy encoder's canonical ordering (NULL-only patches may differ).
        if let Data::Text(values) = &self.data
            && let Some((dictionary, codes)) = &self.dictionary
            && codes.len() == self.len
        {
            let mut next = 0usize;
            let mut canonical = true;
            for row in self.valid_indices() {
                let code = codes[row] as usize;
                if code > next || code >= dictionary.len() {
                    canonical = false;
                    break;
                }
                if code == next {
                    next += 1;
                }
            }
            if canonical && next == dictionary.len() {
                let count = self.len - self.null_count();
                let encoded_len =
                    4 + dictionary.iter().map(|v| 4 + v.len()).sum::<usize>() + count * 4;
                let plain_len = self
                    .valid_indices()
                    .map(|row| 4 + values[row].len())
                    .sum::<usize>();
                if encoded_len < plain_len {
                    let mut payload = Vec::with_capacity(encoded_len);
                    payload.extend_from_slice(&(dictionary.len() as u32).to_le_bytes());
                    for text in dictionary {
                        put_bytes(&mut payload, text.as_bytes())?;
                    }
                    for row in self.valid_indices() {
                        payload.extend_from_slice(&codes[row].to_le_bytes());
                    }
                    return self.encoded_payload_with_mode(2, &payload, allow_all_valid, output);
                }
            }
        }
        let mut plain = Vec::new();
        for i in self.valid_indices() {
            match &self.data {
                Data::Integers(v) => plain.extend_from_slice(&v[i].to_le_bytes()),
                Data::Booleans(_) => {} // Always bit-pack booleans below.
                Data::Floats(v) => plain.extend_from_slice(&v[i].to_le_bytes()),
                Data::Text(v) => put_bytes(&mut plain, v[i].as_bytes())?,
                Data::Blobs(v) => put_bytes(&mut plain, &v[i])?,
            }
        }
        let (codec, encoded) = match &self.data {
            Data::Integers(_) => unreachable!("integer encoding handled above"),
            Data::Text(v) => {
                let mut ids = std::collections::BTreeMap::new();
                let mut dictionary: Vec<&str> = Vec::new();
                let mut indices = Vec::new();
                for i in self.valid_indices() {
                    let next = dictionary.len() as u32;
                    let index = *ids.entry(v[i].as_ref()).or_insert_with(|| {
                        dictionary.push(v[i].as_ref());
                        next
                    });
                    indices.push(index);
                }
                let mut bytes = Vec::new();
                bytes.extend_from_slice(&(dictionary.len() as u32).to_le_bytes());
                for text in dictionary {
                    put_bytes(&mut bytes, text.as_bytes())?;
                }
                for index in indices {
                    bytes.extend_from_slice(&index.to_le_bytes());
                }
                if bytes.len() < plain.len() {
                    (2, bytes)
                } else {
                    (0, plain)
                }
            }
            Data::Booleans(v) => {
                let mut bytes = vec![0; self.valid_indices().count().div_ceil(8)];
                for (index, i) in self.valid_indices().enumerate() {
                    if v[i] {
                        bytes[index / 8] |= 1 << (index % 8);
                    }
                }
                (3, bytes)
            }
            _ => (0, plain),
        };
        self.encoded_payload_with_mode(codec, &encoded, allow_all_valid, output)
    }
    fn encoded_payload_with_mode(
        &self,
        codec: u8,
        payload: &[u8],
        allow_all_valid: bool,
        bytes: &mut Vec<u8>,
    ) -> Result<()> {
        if allow_all_valid {
            self.encoded_analytics_payload(codec, payload, bytes)
        } else {
            self.encoded_payload(codec, payload, bytes)
        }
    }
    fn encoded_analytics_payload(
        &self,
        codec: u8,
        payload: &[u8],
        bytes: &mut Vec<u8>,
    ) -> Result<()> {
        if self.null_count() == 0 {
            let len = 2usize
                .checked_add(payload.len())
                .filter(|len| *len <= MAX_SEGMENT_BYTES)
                .ok_or_else(|| Error::Invalid("column exceeds segment budget".into()))?;
            bytes.reserve(len);
            bytes.extend_from_slice(&[self.data_type() as u8, codec | CODEC_ALL_VALID_FLAG]);
            bytes.extend_from_slice(payload);
            Ok(())
        } else {
            self.encoded_payload(codec, payload, bytes)
        }
    }
    fn encoded_payload(&self, codec: u8, payload: &[u8], bytes: &mut Vec<u8>) -> Result<()> {
        let len = 2usize
            .checked_add(self.len.div_ceil(8))
            .and_then(|n| n.checked_add(payload.len()))
            .filter(|len| *len <= MAX_SEGMENT_BYTES)
            .ok_or_else(|| Error::Invalid("column exceeds segment budget".into()))?;
        bytes.reserve(len);
        bytes.extend_from_slice(&[self.data_type() as u8, codec]);
        self.validity.write_into(self.len, bytes);
        bytes.extend_from_slice(payload);
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn decode(bytes: &[u8], rows: usize) -> Result<Self> {
        Self::decode_inner(bytes, rows, true)
    }
    fn decode_inner(bytes: &[u8], rows: usize, retain_encoding: bool) -> Result<Self> {
        Self::decode_inner_with_mode(bytes, rows, retain_encoding, false)
    }
    pub(crate) fn decode_column_with_mode(
        bytes: &[u8],
        rows: usize,
        retain_encoding: bool,
        direct_dictionary: bool,
    ) -> Result<Self> {
        Self::decode_inner_with_mode(bytes, rows, retain_encoding, direct_dictionary)
    }
    fn decode_inner_with_mode(
        bytes: &[u8],
        rows: usize,
        retain_encoding: bool,
        direct_dictionary: bool,
    ) -> Result<Self> {
        if rows > MAX_ANALYTICS_SEGMENT_ROWS {
            return Err(Error::Corrupt("oversized column batch".into()));
        }
        let mut d = Decoder::new(bytes);
        let data_type = DataType::from_tag(d.u8()?)?;
        let raw_codec = d.u8()?;
        let all_valid = (raw_codec & CODEC_ALL_VALID_FLAG) != 0;
        let codec = raw_codec & !CODEC_ALL_VALID_FLAG;
        let (raw_validity, count, validity) = if all_valid {
            (&[][..], rows, Validity::AllValid)
        } else {
            let raw_validity = d.take(rows.div_ceil(8))?;
            if !rows.is_multiple_of(8) && raw_validity.last().is_some_and(|b| *b >> (rows % 8) != 0)
            {
                return Err(Error::Corrupt("nonzero validity padding".into()));
            }
            let count: usize = raw_validity.iter().map(|b| b.count_ones() as usize).sum();
            let validity = Validity::from_bytes(raw_validity, rows, count);
            (raw_validity, count, validity)
        };
        let valid = || (0..rows).filter(|i| all_valid || raw_validity[i / 8] & (1 << (i % 8)) != 0);
        // Decode directly into typed arrays. Avoid the former Value -> nullable
        // Value -> from_values conversion, which rescanned and copied each column.
        let mut dictionary_state = None;
        let mut analytics_int_meta: Option<(i64, i64, Option<i64>, bool, bool)> = None;
        let mut decoded_bounds: Option<(i64, i64)> = None;
        let data = match (data_type, codec) {
            (DataType::Integer, 6) => {
                if count < 2 {
                    return Err(Error::Corrupt("packed u16 integer column too short".into()));
                }
                let base = i64::from_le_bytes(
                    d.take(8)?
                        .try_into()
                        .map_err(|_| Error::Corrupt("packed u16 integer base".into()))?,
                );
                let max_off = d.u16()?;
                if base.checked_add(i64::from(max_off)).is_none() {
                    return Err(Error::Corrupt("packed u16 integer base overflow".into()));
                }
                let raw = d.take(count * 2)?;
                let chunks = raw.as_chunks::<2>().0;
                if count == rows {
                    let mut offsets = Vec::with_capacity(rows);
                    let mut min_seen = u16::MAX;
                    let mut max_seen = 0u16;
                    for chunk in chunks {
                        let off = u16::from_le_bytes(*chunk);
                        min_seen = min_seen.min(off);
                        max_seen = max_seen.max(off);
                        offsets.push(off);
                    }
                    if max_seen > max_off {
                        return Err(Error::Corrupt("packed u16 integer out of bounds".into()));
                    }
                    d.finish()?;
                    return Ok(Self {
                        data: Data::Integers(Vec::new()),
                        backing: Some(Backing::PackedU16 {
                            base,
                            offsets: Arc::from(offsets),
                            decoded: OnceLock::new(),
                        }),
                        validated_encoding: None,
                        validity,
                        len: rows,
                        dictionary: None,
                        bounds: OnceLock::from(Some((
                            base + i64::from(min_seen),
                            base + i64::from(max_seen),
                        ))),
                    });
                }
                let mut values = vec![0i64; rows];
                let mut min_seen = u16::MAX;
                let mut max_seen = 0u16;
                let mut src = chunks.iter();
                for row in valid() {
                    let off = u16::from_le_bytes(*src.next().expect("matching count"));
                    min_seen = min_seen.min(off);
                    max_seen = max_seen.max(off);
                    values[row] = base.wrapping_add(i64::from(off));
                }
                if max_seen > max_off {
                    return Err(Error::Corrupt("packed u16 integer out of bounds".into()));
                }
                decoded_bounds = Some((base + i64::from(min_seen), base + i64::from(max_seen)));
                Data::Integers(values)
            }
            (DataType::Integer, 7) => {
                if count < 2 {
                    return Err(Error::Corrupt("delta i16 integer column too short".into()));
                }
                let first = i64::from_le_bytes(
                    d.take(8)?
                        .try_into()
                        .map_err(|_| Error::Corrupt("delta i16 first value".into()))?,
                );
                let raw = d.take((count - 1) * 2)?;
                let chunks = raw.as_chunks::<2>().0;
                let mut min_v = first;
                let mut max_v = first;
                let data = if count == rows {
                    let mut values = Vec::with_capacity(rows);
                    let mut acc = first;
                    values.push(acc);
                    for chunk in chunks {
                        acc = acc
                            .checked_add(i64::from(i16::from_le_bytes(*chunk)))
                            .ok_or_else(|| Error::Corrupt("delta i16 integer overflow".into()))?;
                        min_v = min_v.min(acc);
                        max_v = max_v.max(acc);
                        values.push(acc);
                    }
                    Data::Integers(values)
                } else {
                    let mut values = vec![0i64; rows];
                    let mut acc = first;
                    let mut is_first = true;
                    let mut src = chunks.iter();
                    for row in valid() {
                        if is_first {
                            is_first = false;
                        } else {
                            let delta = i16::from_le_bytes(*src.next().expect("matching count"));
                            acc = acc.checked_add(i64::from(delta)).ok_or_else(|| {
                                Error::Corrupt("delta i16 integer overflow".into())
                            })?;
                            min_v = min_v.min(acc);
                            max_v = max_v.max(acc);
                        }
                        values[row] = acc;
                    }
                    Data::Integers(values)
                };
                decoded_bounds = Some((min_v, max_v));
                if direct_dictionary {
                    analytics_int_meta = Some((min_v, max_v, None, false, true));
                }
                data
            }
            (DataType::Integer, 8) => {
                if count < 2 {
                    return Err(Error::Corrupt("packed u32 integer column too short".into()));
                }
                let base = i64::from_le_bytes(
                    d.take(8)?
                        .try_into()
                        .map_err(|_| Error::Corrupt("packed u32 integer base".into()))?,
                );
                let max_off = d.u32()?;
                if base.checked_add(i64::from(max_off)).is_none() {
                    return Err(Error::Corrupt("packed u32 integer base overflow".into()));
                }
                let raw = d.take(count * 4)?;
                let chunks = raw.as_chunks::<4>().0;
                if count == rows {
                    if direct_dictionary {
                        let mut offsets = Vec::with_capacity(rows);
                        let mut min_seen = u32::MAX;
                        let mut max_seen = 0u32;
                        for chunk in chunks {
                            let off = u32::from_le_bytes(*chunk);
                            min_seen = min_seen.min(off);
                            max_seen = max_seen.max(off);
                            offsets.push(off);
                        }
                        if max_seen > max_off {
                            return Err(Error::Corrupt("packed u32 integer out of bounds".into()));
                        }
                        d.finish()?;
                        return Ok(Self {
                            data: Data::Integers(Vec::new()),
                            backing: Some(Backing::PackedU32 {
                                base,
                                offsets: Arc::from(offsets),
                                decoded: OnceLock::new(),
                            }),
                            validated_encoding: None,
                            validity,
                            len: rows,
                            dictionary: None,
                            bounds: OnceLock::from(Some((
                                base + i64::from(min_seen),
                                base + i64::from(max_seen),
                            ))),
                        });
                    }
                    let mut values = Vec::with_capacity(rows);
                    let mut min_seen = u32::MAX;
                    let mut max_seen = 0u32;
                    for chunk in chunks {
                        let off = u32::from_le_bytes(*chunk);
                        min_seen = min_seen.min(off);
                        max_seen = max_seen.max(off);
                        values.push(base.wrapping_add(i64::from(off)));
                    }
                    if max_seen > max_off {
                        return Err(Error::Corrupt("packed u32 integer out of bounds".into()));
                    }
                    decoded_bounds = Some((base + i64::from(min_seen), base + i64::from(max_seen)));
                    Data::Integers(values)
                } else {
                    let mut values = vec![0i64; rows];
                    let mut min_seen = u32::MAX;
                    let mut max_seen = 0u32;
                    let mut src = chunks.iter();
                    for row in valid() {
                        let off = u32::from_le_bytes(*src.next().expect("matching count"));
                        min_seen = min_seen.min(off);
                        max_seen = max_seen.max(off);
                        values[row] = base.wrapping_add(i64::from(off));
                    }
                    if max_seen > max_off {
                        return Err(Error::Corrupt("packed u32 integer out of bounds".into()));
                    }
                    decoded_bounds = Some((base + i64::from(min_seen), base + i64::from(max_seen)));
                    Data::Integers(values)
                }
            }
            (DataType::Integer, 9) => {
                if count < 2 {
                    return Err(Error::Corrupt("delta i32 integer column too short".into()));
                }
                let first = i64::from_le_bytes(
                    d.take(8)?
                        .try_into()
                        .map_err(|_| Error::Corrupt("delta i32 first value".into()))?,
                );
                let raw = d.take((count - 1) * 4)?;
                let chunks = raw.as_chunks::<4>().0;
                let mut min_v = first;
                let mut max_v = first;
                let data = if count == rows {
                    let mut values = Vec::with_capacity(rows);
                    let mut acc = first;
                    values.push(acc);
                    for chunk in chunks {
                        acc = acc
                            .checked_add(i64::from(i32::from_le_bytes(*chunk)))
                            .ok_or_else(|| Error::Corrupt("delta i32 integer overflow".into()))?;
                        min_v = min_v.min(acc);
                        max_v = max_v.max(acc);
                        values.push(acc);
                    }
                    Data::Integers(values)
                } else {
                    let mut values = vec![0i64; rows];
                    let mut acc = first;
                    let mut is_first = true;
                    let mut src = chunks.iter();
                    for row in valid() {
                        if is_first {
                            is_first = false;
                        } else {
                            let delta = i32::from_le_bytes(*src.next().expect("matching count"));
                            acc = acc.checked_add(i64::from(delta)).ok_or_else(|| {
                                Error::Corrupt("delta i32 integer overflow".into())
                            })?;
                            min_v = min_v.min(acc);
                            max_v = max_v.max(acc);
                        }
                        values[row] = acc;
                    }
                    Data::Integers(values)
                };
                decoded_bounds = Some((min_v, max_v));
                if direct_dictionary {
                    analytics_int_meta = Some((min_v, max_v, None, false, true));
                }
                data
            }
            (DataType::Integer, 10) => {
                let (data, min_v, max_v) = decode_block_delta_fixed(
                    &mut d,
                    count,
                    rows,
                    validity.bitmap(),
                    2,
                    "block delta i16 integer overflow",
                    "block delta i16 integer column too short",
                )?;
                decoded_bounds = Some((min_v, max_v));
                if direct_dictionary {
                    analytics_int_meta = Some((min_v, max_v, None, false, true));
                }
                data
            }
            (DataType::Integer, 11) => {
                let (data, min_v, max_v) = decode_block_delta_fixed(
                    &mut d,
                    count,
                    rows,
                    validity.bitmap(),
                    4,
                    "block delta i32 integer overflow",
                    "block delta i32 integer column too short",
                )?;
                decoded_bounds = Some((min_v, max_v));
                if direct_dictionary {
                    analytics_int_meta = Some((min_v, max_v, None, false, true));
                }
                data
            }
            (DataType::Integer, 12) => {
                let (data, min_v, max_v, seq_step, is_seq) = decode_block_delta_varint(
                    &mut d,
                    count,
                    rows,
                    validity.bitmap(),
                    direct_dictionary,
                )?;
                decoded_bounds = Some((min_v, max_v));
                if direct_dictionary && count > 0 {
                    analytics_int_meta = Some((min_v, max_v, seq_step, is_seq, false));
                }
                data
            }
            (DataType::Integer, 4) => {
                if count != rows || rows == 0 {
                    return Err(Error::Corrupt(
                        "invalid sequence column nulls or empty".into(),
                    ));
                }
                let start = i64::from_le_bytes(d.take(8)?.try_into().expect("checked length"));
                let step = i64::from_le_bytes(d.take(8)?.try_into().expect("checked length"));
                let end128 = start as i128 + step as i128 * (rows - 1) as i128;
                let end = i64::try_from(end128)
                    .map_err(|_| Error::Corrupt("sequence column arithmetic overflow".into()))?;
                let min_v = start.min(end);
                let max_v = start.max(end);
                if direct_dictionary {
                    d.finish()?;
                    let vector = Self {
                        data: Data::Integers(Vec::new()),
                        backing: Some(Backing::Sequence {
                            start,
                            step,
                            decoded: OnceLock::new(),
                        }),
                        validated_encoding: None,
                        validity,
                        len: rows,
                        dictionary: None,
                        bounds: OnceLock::from(Some((min_v, max_v))),
                    };
                    if vector.expanded_bytes() > MAX_SEGMENT_BYTES {
                        return Err(Error::Corrupt("expanded column exceeds 16 MiB".into()));
                    }
                    return Ok(vector);
                }
                let mut values = Vec::with_capacity(rows);
                let mut cur = start as i128;
                let step128 = step as i128;
                for _ in 0..rows {
                    values.push(cur as i64);
                    cur += step128;
                }
                Data::Integers(values)
            }
            (DataType::Integer, 3) => {
                if count != rows || count == 0 {
                    return Err(Error::Corrupt("invalid bitpacked u8 column".into()));
                }
                let (base, max_off, raw_offsets) = decode_bitpacked_u8_full(&mut d, rows)?;
                let high = base + i64::from(max_off);
                if direct_dictionary {
                    d.finish()?;
                    let vector = Self {
                        data: Data::Integers(Vec::new()),
                        backing: Some(Backing::PackedU8 {
                            base,
                            offsets: Arc::from(raw_offsets),
                            decoded: OnceLock::new(),
                        }),
                        validated_encoding: None,
                        validity,
                        len: rows,
                        dictionary: None,
                        bounds: OnceLock::from(Some((base, high))),
                    };
                    if vector.expanded_bytes() > MAX_SEGMENT_BYTES {
                        return Err(Error::Corrupt("expanded column exceeds 16 MiB".into()));
                    }
                    return Ok(vector);
                }
                Data::Integers(
                    raw_offsets
                        .into_iter()
                        .map(|off| base + i64::from(off))
                        .collect(),
                )
            }
            (DataType::Integer, 5) => {
                if count == 0 {
                    return Err(Error::Corrupt("empty packed integer column".into()));
                }
                let base = i64::from_le_bytes(d.take(8)?.try_into().expect("checked length"));
                let max_off = d.u8()?;
                let high = base
                    .checked_add(i64::from(max_off))
                    .ok_or_else(|| Error::Corrupt("packed integer domain overflow".into()))?;
                let raw_offsets = d.take(count)?;
                let mut obs_min = u8::MAX;
                let mut obs_max = 0u8;
                for &off in raw_offsets {
                    if off < obs_min {
                        obs_min = off;
                    }
                    if off > obs_max {
                        obs_max = off;
                    }
                }
                if obs_min != 0 || obs_max != max_off {
                    return Err(Error::Corrupt("packed integer bounds mismatch".into()));
                }
                if direct_dictionary {
                    d.finish()?;
                    let offsets: Arc<[u8]> = if count == rows {
                        Arc::from(raw_offsets)
                    } else {
                        let mut full = vec![0u8; rows];
                        let mut src = raw_offsets.iter().copied();
                        for_each_valid_bit(validity.bitmap(), rows, |row| {
                            full[row] = src.next().expect("matching count");
                        });
                        Arc::from(full)
                    };
                    let vector = Self {
                        data: Data::Integers(Vec::new()),
                        backing: Some(Backing::PackedU8 {
                            base,
                            offsets,
                            decoded: OnceLock::new(),
                        }),
                        validated_encoding: None,
                        validity,
                        len: rows,
                        dictionary: None,
                        bounds: OnceLock::from(Some((base, high))),
                    };
                    if vector.expanded_bytes() > MAX_SEGMENT_BYTES {
                        return Err(Error::Corrupt("expanded column exceeds 16 MiB".into()));
                    }
                    return Ok(vector);
                }
                let values = if count == rows {
                    raw_offsets
                        .iter()
                        .map(|&off| base + i64::from(off))
                        .collect()
                } else {
                    let mut values = vec![0i64; rows];
                    let mut src = raw_offsets.iter().copied();
                    for_each_valid_bit(validity.bitmap(), rows, |row| {
                        values[row] = base + i64::from(src.next().expect("matching count"));
                    });
                    values
                };
                Data::Integers(values)
            }
            (DataType::Integer, 1) => {
                let mut values = if count == rows {
                    vec![0i64; rows]
                } else {
                    Vec::new()
                };
                let mut min_v = i64::MAX;
                let mut max_v = i64::MIN;
                let mut seq_step: Option<i64> = None;
                let mut is_seq = direct_dictionary && count == rows && rows >= 1;
                if count == rows {
                    if rows > 0 {
                        let rest = d.remaining();
                        if rest.len() < 8 {
                            return Err(Error::Corrupt("truncated encoded value".into()));
                        }
                        let mut previous =
                            i64::from_le_bytes(rest[..8].try_into().expect("checked length"));
                        values[0] = previous;
                        min_v = previous;
                        max_v = previous;
                        let mut pos = 8usize;
                        if direct_dictionary {
                            for slot in &mut values[1..] {
                                let raw = decode_varint_fast(rest, &mut pos)?;
                                let diff = ((raw >> 1) as i64) ^ -((raw & 1) as i64);
                                previous = i64::checked_add(previous, diff).ok_or_else(|| {
                                    Error::Corrupt("delta integer overflow".into())
                                })?;
                                if previous < min_v {
                                    min_v = previous;
                                }
                                if previous > max_v {
                                    max_v = previous;
                                }
                                if is_seq {
                                    match seq_step {
                                        None => seq_step = Some(diff),
                                        Some(step) if diff != step => is_seq = false,
                                        _ => {}
                                    }
                                }
                                *slot = previous;
                            }
                        } else {
                            for slot in &mut values[1..] {
                                let raw = decode_varint_fast(rest, &mut pos)?;
                                let diff = ((raw >> 1) as i64) ^ -((raw & 1) as i64);
                                previous = i64::checked_add(previous, diff).ok_or_else(|| {
                                    Error::Corrupt("delta integer overflow".into())
                                })?;
                                *slot = previous;
                            }
                        }
                        d.take(pos)?;
                    }
                } else {
                    values.resize(rows, 0);
                    let mut previous = None;
                    for row in valid() {
                        let value = if let Some(previous) = previous {
                            let value = read_varint(&mut d)?;
                            let diff = ((value >> 1) as i64) ^ -((value & 1) as i64);
                            i64::checked_add(previous, diff)
                                .ok_or_else(|| Error::Corrupt("delta integer overflow".into()))?
                        } else {
                            i64::from_le_bytes(d.take(8)?.try_into().expect("checked length"))
                        };
                        previous = Some(value);
                        if direct_dictionary {
                            if value < min_v {
                                min_v = value;
                            }
                            if value > max_v {
                                max_v = value;
                            }
                        }
                        values[row] = value;
                    }
                }
                if direct_dictionary && count > 0 {
                    analytics_int_meta = Some((min_v, max_v, seq_step, is_seq, false));
                    decoded_bounds = Some((min_v, max_v));
                }
                Data::Integers(values)
            }
            (DataType::Text, 4 | 5) => {
                let blocked = codec == 5;
                let dictionary_len = d.u32()? as usize;
                let code_width = d.u8()?;
                let arena_len = d.u32()? as usize;
                if dictionary_len > count
                    || (count > 0 && dictionary_len == 0)
                    || !matches!(code_width, 1 | 2)
                    || (code_width == 1 && dictionary_len > 256)
                    || (code_width == 2 && dictionary_len > 65_536)
                    || arena_len > MAX_SEGMENT_BYTES
                {
                    return Err(Error::Corrupt("invalid sorted dictionary header".into()));
                }
                let codes_len = count
                    .checked_mul(usize::from(code_width))
                    .ok_or_else(|| Error::Corrupt("invalid sorted dictionary header".into()))?;
                let dict_section_len = d
                    .remaining()
                    .len()
                    .checked_sub(codes_len)
                    .ok_or_else(|| Error::Corrupt("truncated sorted dictionary".into()))?;
                let dict_slice = d.take(dict_section_len)?;
                let (offsets, arena, max_entry_len) = decode_sorted_dict_table_and_arena(
                    dict_slice,
                    dictionary_len,
                    arena_len,
                    blocked,
                )?;
                let bounded_expansion = count
                    .checked_mul(max_entry_len)
                    .is_some_and(|n| n <= MAX_SEGMENT_BYTES);
                let mut expanded = 0usize;
                let mut codes_sorted = count == rows;
                let storage = if code_width == 1 {
                    let code_bytes = d.take(count)?;
                    let mut max_code = 0u8;
                    let mut prev = 0u8;
                    for &c in code_bytes {
                        max_code = max_code.max(c);
                        if c < prev {
                            codes_sorted = false;
                        }
                        prev = c;
                    }
                    if (max_code as usize) >= dictionary_len {
                        return Err(Error::Corrupt("dictionary index out of bounds".into()));
                    }
                    if bounded_expansion {
                        for &c in code_bytes {
                            let idx = c as usize;
                            expanded += (offsets[idx + 1] - offsets[idx]) as usize;
                        }
                    } else {
                        for &c in code_bytes {
                            let idx = c as usize;
                            let len = (offsets[idx + 1] - offsets[idx]) as usize;
                            expanded = expanded
                                .checked_add(len)
                                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                                .ok_or_else(|| {
                                    Error::Corrupt("expanded dictionary exceeds 16 MiB".into())
                                })?;
                        }
                    }
                    let codes = if count == rows {
                        code_bytes.to_vec()
                    } else {
                        let mut full = vec![0u8; rows];
                        let mut src = code_bytes.iter().copied();
                        for_each_valid_bit(validity.bitmap(), rows, |row| {
                            full[row] = src.next().expect("matching count");
                        });
                        full
                    };
                    DictStorage::ArenaU8 {
                        arena,
                        offsets,
                        codes,
                    }
                } else {
                    let code_bytes = d.take(count * 2)?;
                    let chunks = code_bytes.as_chunks::<2>().0;
                    let codes = if count == rows {
                        let mut codes = Vec::with_capacity(rows);
                        let mut max_code = 0u16;
                        let mut prev = 0u16;
                        for chunk in chunks {
                            let c = u16::from_le_bytes(*chunk);
                            max_code = max_code.max(c);
                            if c < prev {
                                codes_sorted = false;
                            }
                            prev = c;
                            codes.push(c);
                        }
                        if (max_code as usize) >= dictionary_len {
                            return Err(Error::Corrupt("dictionary index out of bounds".into()));
                        }
                        if bounded_expansion {
                            for &c in &codes {
                                let idx = c as usize;
                                expanded += (offsets[idx + 1] - offsets[idx]) as usize;
                            }
                        } else {
                            for &c in &codes {
                                let idx = c as usize;
                                let len = (offsets[idx + 1] - offsets[idx]) as usize;
                                expanded = expanded
                                    .checked_add(len)
                                    .filter(|n| *n <= MAX_SEGMENT_BYTES)
                                    .ok_or_else(|| {
                                        Error::Corrupt("expanded dictionary exceeds 16 MiB".into())
                                    })?;
                            }
                        }
                        codes
                    } else {
                        let mut full = vec![0u16; rows];
                        let mut src = chunks.iter();
                        for row in valid() {
                            let idx =
                                u16::from_le_bytes(*src.next().expect("matching count")) as usize;
                            if idx >= dictionary_len {
                                return Err(Error::Corrupt(
                                    "dictionary index out of bounds".into(),
                                ));
                            }
                            let len = (offsets[idx + 1] - offsets[idx]) as usize;
                            expanded = expanded
                                .checked_add(len)
                                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                                .ok_or_else(|| {
                                    Error::Corrupt("expanded dictionary exceeds 16 MiB".into())
                                })?;
                            full[row] = idx as u16;
                        }
                        full
                    };
                    DictStorage::ArenaU16 {
                        arena,
                        offsets,
                        codes,
                    }
                };
                if direct_dictionary {
                    d.finish()?;
                    return Ok(Self {
                        data: Data::Text(Vec::new()),
                        backing: Some(Backing::Dictionary {
                            data: Arc::new(DictionaryData {
                                storage,
                                payload_bytes: expanded,
                                is_sorted_dict: true,
                                codes_sorted,
                            }),
                            reader: OnceLock::new(),
                        }),
                        validated_encoding: None,
                        validity,
                        len: rows,
                        dictionary: None,
                        bounds: OnceLock::new(),
                    });
                }
                let dict_arcs = storage.to_arc_vec();
                let u32_codes = storage.to_u32_codes();
                let empty: Arc<str> = Arc::from("");
                let texts = (0..rows)
                    .map(|row| {
                        if !validity.is_valid(row) {
                            empty.clone()
                        } else {
                            dict_arcs[u32_codes[row] as usize].clone()
                        }
                    })
                    .collect();
                dictionary_state = Some((dict_arcs, u32_codes));
                Data::Text(texts)
            }
            (DataType::Text, 6) => {
                if count != rows || count == 0 {
                    return Err(Error::Corrupt(
                        "invalid RLE sorted dictionary column".into(),
                    ));
                }
                let (storage, expanded, codes_sorted) = decode_rle_sorted_dict(&mut d, rows)?;
                if direct_dictionary {
                    d.finish()?;
                    return Ok(Self {
                        data: Data::Text(Vec::new()),
                        backing: Some(Backing::Dictionary {
                            data: Arc::new(DictionaryData {
                                storage,
                                payload_bytes: expanded,
                                is_sorted_dict: true,
                                codes_sorted,
                            }),
                            reader: OnceLock::new(),
                        }),
                        validated_encoding: None,
                        validity,
                        len: rows,
                        dictionary: None,
                        bounds: OnceLock::new(),
                    });
                }
                let dict_arcs = storage.to_arc_vec();
                let u32_codes = storage.to_u32_codes();
                let texts = u32_codes
                    .iter()
                    .map(|&code| dict_arcs[code as usize].clone())
                    .collect();
                dictionary_state = Some((dict_arcs, u32_codes));
                Data::Text(texts)
            }
            (DataType::Text, 2) => {
                let dictionary_len = d.u32()? as usize;
                if dictionary_len > count {
                    return Err(Error::Corrupt("oversized string dictionary".into()));
                }
                let mut dictionary: Vec<Arc<str>> = Vec::with_capacity(dictionary_len);
                if direct_dictionary {
                    if dictionary_len <= 16 {
                        for _ in 0..dictionary_len {
                            let raw = std::str::from_utf8(d.bytes()?)
                                .map_err(|_| Error::Corrupt("invalid UTF-8".into()))?;
                            if dictionary.iter().any(|existing| existing.as_ref() == raw) {
                                return Err(Error::Corrupt("duplicate dictionary value".into()));
                            }
                            dictionary.push(Arc::from(raw));
                        }
                    } else {
                        let mut seen: std::collections::HashSet<&str, FastStrBuildHasher> =
                            std::collections::HashSet::with_capacity_and_hasher(
                                dictionary_len,
                                FastStrBuildHasher,
                            );
                        for _ in 0..dictionary_len {
                            let raw = std::str::from_utf8(d.bytes()?)
                                .map_err(|_| Error::Corrupt("invalid UTF-8".into()))?;
                            if !seen.insert(raw) {
                                return Err(Error::Corrupt("duplicate dictionary value".into()));
                            }
                            dictionary.push(Arc::from(raw));
                        }
                    }
                    let mut expanded = 0usize;
                    let code_bytes = d.take(count * 4)?;
                    let code_chunks = code_bytes.as_chunks::<4>().0;
                    let codes = if count == rows {
                        let mut codes = Vec::with_capacity(rows);
                        for chunk in code_chunks {
                            let index = u32::from_le_bytes(*chunk) as usize;
                            let text = dictionary.get(index).ok_or_else(|| {
                                Error::Corrupt("dictionary index out of bounds".into())
                            })?;
                            expanded = expanded
                                .checked_add(text.len())
                                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                                .ok_or_else(|| {
                                    Error::Corrupt("expanded dictionary exceeds 16 MiB".into())
                                })?;
                            codes.push(index as u16);
                        }
                        codes
                    } else {
                        let mut codes = vec![0u16; rows];
                        let mut chunk_iter = code_chunks.iter();
                        for row in valid() {
                            let chunk = chunk_iter.next().expect("matching valid count");
                            let index = u32::from_le_bytes(*chunk) as usize;
                            let text = dictionary.get(index).ok_or_else(|| {
                                Error::Corrupt("dictionary index out of bounds".into())
                            })?;
                            expanded = expanded
                                .checked_add(text.len())
                                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                                .ok_or_else(|| {
                                    Error::Corrupt("expanded dictionary exceeds 16 MiB".into())
                                })?;
                            codes[row] = index as u16;
                        }
                        codes
                    };
                    d.finish()?;
                    return Ok(Self {
                        data: Data::Text(Vec::new()),
                        backing: Some(Backing::Dictionary {
                            data: Arc::new(DictionaryData {
                                storage: DictStorage::Arcs {
                                    values: dictionary,
                                    codes,
                                },
                                payload_bytes: expanded,
                                is_sorted_dict: false,
                                codes_sorted: false,
                            }),
                            reader: OnceLock::new(),
                        }),
                        validated_encoding: None,
                        validity,
                        len: rows,
                        dictionary: None,
                        bounds: OnceLock::new(),
                    });
                }
                let mut seen = std::collections::HashSet::new();
                for _ in 0..dictionary_len {
                    let text: Arc<str> = Arc::from(
                        std::str::from_utf8(d.bytes()?)
                            .map_err(|_| Error::Corrupt("invalid UTF-8".into()))?,
                    );
                    if !seen.insert(text.clone()) {
                        return Err(Error::Corrupt("duplicate dictionary value".into()));
                    }
                    dictionary.push(text);
                }
                let mut expanded = 0usize;
                let empty: Arc<str> = Arc::from("");
                let mut texts = vec![empty; rows];
                let mut codes = vec![0; rows];
                for row in valid() {
                    let index = d.u32()? as usize;
                    let text = dictionary
                        .get(index)
                        .ok_or_else(|| Error::Corrupt("dictionary index out of bounds".into()))?;
                    expanded = expanded
                        .checked_add(text.len())
                        .filter(|n| *n <= MAX_SEGMENT_BYTES)
                        .ok_or_else(|| {
                            Error::Corrupt("expanded dictionary exceeds 16 MiB".into())
                        })?;
                    texts[row] = text.clone();
                    codes[row] = index as u32;
                }
                dictionary_state = Some((dictionary, codes));
                Data::Text(texts)
            }
            (DataType::Boolean, 3) => {
                let bits = d.take(count.div_ceil(8))?;
                if !count.is_multiple_of(8) && bits.last().is_some_and(|b| *b >> (count % 8) != 0) {
                    return Err(Error::Corrupt("boolean padding".into()));
                }
                let mut values = vec![false; rows];
                for (index, row) in valid().enumerate() {
                    values[row] = bits[index / 8] & (1 << (index % 8)) != 0;
                }
                Data::Booleans(values)
            }
            (DataType::Integer, 0) => {
                let mut min_v = i64::MAX;
                let mut max_v = i64::MIN;
                let mut seq_step: Option<i64> = None;
                let mut is_seq = direct_dictionary && count == rows && rows >= 1;
                let values = if count == rows {
                    let mut values = Vec::with_capacity(rows);
                    let raw = d.take(rows * 8)?;
                    for chunk in raw.as_chunks::<8>().0 {
                        let val = i64::from_le_bytes(*chunk);
                        if direct_dictionary {
                            if val < min_v {
                                min_v = val;
                            }
                            if val > max_v {
                                max_v = val;
                            }
                            if is_seq && let Some(&prev) = values.last() {
                                if let Some(diff) = val.checked_sub(prev) {
                                    match seq_step {
                                        None => seq_step = Some(diff),
                                        Some(step) => {
                                            if diff != step {
                                                is_seq = false;
                                            }
                                        }
                                    }
                                } else {
                                    is_seq = false;
                                }
                            }
                        }
                        values.push(val);
                    }
                    values
                } else {
                    let mut values = vec![0; rows];
                    let raw = d.take(count * 8)?;
                    let mut chunks = raw.as_chunks::<8>().0.iter();
                    for row in valid() {
                        let val = i64::from_le_bytes(*chunks.next().expect("matching count"));
                        if direct_dictionary {
                            if val < min_v {
                                min_v = val;
                            }
                            if val > max_v {
                                max_v = val;
                            }
                        }
                        values[row] = val;
                    }
                    values
                };
                if direct_dictionary && count > 0 {
                    analytics_int_meta = Some((min_v, max_v, seq_step, is_seq, false));
                    decoded_bounds = Some((min_v, max_v));
                }
                Data::Integers(values)
            }
            (DataType::Float, 0) => {
                let mut values = vec![0.0; rows];
                for row in valid() {
                    values[row] =
                        f64::from_le_bytes(d.take(8)?.try_into().expect("checked length"));
                }
                Data::Floats(values)
            }
            (DataType::Text, 0) => {
                if direct_dictionary {
                    let mut arena = String::new();
                    let mut offsets = Vec::with_capacity(rows + 1);
                    offsets.push(0u32);
                    for row in 0..rows {
                        if validity.is_valid(row) {
                            let s = std::str::from_utf8(d.bytes()?)
                                .map_err(|_| Error::Corrupt("invalid UTF-8".into()))?;
                            arena.push_str(s);
                            if arena.len() > MAX_SEGMENT_BYTES {
                                return Err(Error::Corrupt(
                                    "expanded text column exceeds 16 MiB".into(),
                                ));
                            }
                        }
                        offsets.push(arena.len() as u32);
                    }
                    d.finish()?;
                    let payload_bytes = arena.len();
                    return Ok(Self {
                        data: Data::Text(Vec::new()),
                        backing: Some(Backing::TextArena {
                            arena: Arc::from(arena),
                            offsets: Arc::from(offsets),
                            payload_bytes,
                            decoded: OnceLock::new(),
                        }),
                        validated_encoding: None,
                        validity,
                        len: rows,
                        dictionary: None,
                        bounds: OnceLock::new(),
                    });
                }
                let empty: Arc<str> = Arc::from("");
                let mut values = vec![empty; rows];
                for row in valid() {
                    values[row] = Arc::from(
                        std::str::from_utf8(d.bytes()?)
                            .map_err(|_| Error::Corrupt("invalid UTF-8".into()))?,
                    );
                }
                Data::Text(values)
            }
            (DataType::Blob, 0) => {
                let mut values = vec![Vec::new(); rows];
                for row in valid() {
                    values[row] = d.bytes()?.to_vec();
                }
                Data::Blobs(values)
            }
            _ => {
                return Err(Error::Corrupt(
                    "unsupported column codec/type combination".into(),
                ));
            }
        };
        d.finish()?;
        if let Some((min_v, max_v, seq_step, is_seq, allow_u32)) = analytics_int_meta
            && let Data::Integers(values) = &data
        {
            let compact_backing = if is_seq && count == rows && !values.is_empty() {
                Some(Backing::Sequence {
                    start: values[0],
                    step: seq_step.unwrap_or(0),
                    decoded: OnceLock::new(),
                })
            } else if let Some(span) = max_v.checked_sub(min_v)
                && (span <= i64::from(u16::MAX)
                    || (allow_u32 && count == rows && span <= i64::from(u32::MAX)))
            {
                if span <= i64::from(u8::MAX) {
                    let offsets: Arc<[u8]> = values
                        .iter()
                        .enumerate()
                        .map(|(row, &v)| {
                            if !validity.is_valid(row) {
                                0
                            } else {
                                (v - min_v) as u8
                            }
                        })
                        .collect::<Vec<_>>()
                        .into();
                    Some(Backing::PackedU8 {
                        base: min_v,
                        offsets,
                        decoded: OnceLock::new(),
                    })
                } else if span <= i64::from(u16::MAX) {
                    let offsets: Arc<[u16]> = values
                        .iter()
                        .enumerate()
                        .map(|(row, &v)| {
                            if !validity.is_valid(row) {
                                0
                            } else {
                                (v - min_v) as u16
                            }
                        })
                        .collect::<Vec<_>>()
                        .into();
                    Some(Backing::PackedU16 {
                        base: min_v,
                        offsets,
                        decoded: OnceLock::new(),
                    })
                } else {
                    let offsets: Arc<[u32]> = values
                        .iter()
                        .map(|&v| (v - min_v) as u32)
                        .collect::<Vec<_>>()
                        .into();
                    Some(Backing::PackedU32 {
                        base: min_v,
                        offsets,
                        decoded: OnceLock::new(),
                    })
                }
            } else {
                None
            };
            if let Some(backing) = compact_backing {
                let vector = Self {
                    data: Data::Integers(Vec::new()),
                    backing: Some(backing),
                    validated_encoding: None,
                    validity,
                    len: rows,
                    dictionary: None,
                    bounds: OnceLock::from(Some((min_v, max_v))),
                };
                if vector.expanded_bytes() > MAX_SEGMENT_BYTES {
                    return Err(Error::Corrupt("expanded column exceeds 16 MiB".into()));
                }
                return Ok(vector);
            }
        }
        let bounds = decoded_bounds
            .or_else(|| analytics_int_meta.map(|(min_v, max_v, ..)| (min_v, max_v)))
            .map_or_else(OnceLock::new, |b| OnceLock::from(Some(b)));
        let mut vector = Self {
            data,
            backing: None,
            validated_encoding: None,
            validity,
            len: rows,
            dictionary: dictionary_state,
            bounds,
        };
        if vector.expanded_bytes() > MAX_SEGMENT_BYTES {
            return Err(Error::Corrupt("expanded column exceeds 16 MiB".into()));
        }
        if retain_encoding {
            vector.validated_encoding = Some(Arc::from(bytes));
        }
        Ok(vector)
    }
    /// Decodes a single cell from serialized column bytes without allocating
    /// full-column vectors for packed, delta, sequence, plain-i64, or arena-dict codecs.
    pub fn decode_single_value(
        bytes: &[u8],
        expected_rows: usize,
        row_idx: usize,
    ) -> Result<(DataType, Value)> {
        Self::decode_single_value_hinted(bytes, expected_rows, row_idx, None)
    }

    pub fn decode_single_value_hinted(
        bytes: &[u8],
        expected_rows: usize,
        row_idx: usize,
        header_hint: Option<(DataType, u8)>,
    ) -> Result<(DataType, Value)> {
        let mut scratch = Vec::new();
        Self::decode_single_value_hinted_with_scratch(
            bytes,
            expected_rows,
            row_idx,
            header_hint,
            &mut scratch,
        )
    }

    pub fn decode_single_value_hinted_with_scratch(
        bytes: &[u8],
        expected_rows: usize,
        row_idx: usize,
        header_hint: Option<(DataType, u8)>,
        scratch: &mut Vec<u8>,
    ) -> Result<(DataType, Value)> {
        Self::decode_single_value_core(
            Some(bytes),
            &mut NoopColumnReader,
            bytes.len(),
            expected_rows,
            row_idx,
            header_hint,
            scratch,
        )
    }

    pub fn decode_single_value_from_reader<R: RawColumnReader + ?Sized>(
        reader: &mut R,
        expected_rows: usize,
        row_idx: usize,
    ) -> Result<(DataType, Value)> {
        Self::decode_single_value_from_reader_hinted(reader, expected_rows, row_idx, None)
    }

    pub fn decode_single_value_from_reader_hinted<R: RawColumnReader + ?Sized>(
        reader: &mut R,
        expected_rows: usize,
        row_idx: usize,
        header_hint: Option<(DataType, u8)>,
    ) -> Result<(DataType, Value)> {
        let mut scratch = Vec::new();
        Self::decode_single_value_from_reader_hinted_with_scratch(
            reader,
            expected_rows,
            row_idx,
            header_hint,
            &mut scratch,
        )
    }

    pub fn decode_single_value_from_reader_hinted_with_scratch<R: RawColumnReader + ?Sized>(
        reader: &mut R,
        expected_rows: usize,
        row_idx: usize,
        header_hint: Option<(DataType, u8)>,
        scratch: &mut Vec<u8>,
    ) -> Result<(DataType, Value)> {
        let total_len = reader.len();
        Self::decode_single_value_core(
            None,
            reader,
            total_len,
            expected_rows,
            row_idx,
            header_hint,
            scratch,
        )
    }

    fn decode_single_value_core<R: RawColumnReader + ?Sized>(
        slice: Option<&[u8]>,
        reader: &mut R,
        total_len: usize,
        expected_rows: usize,
        row_idx: usize,
        header_hint: Option<(DataType, u8)>,
        scratch: &mut Vec<u8>,
    ) -> Result<(DataType, Value)> {
        if expected_rows > MAX_ANALYTICS_SEGMENT_ROWS {
            return Err(Error::Corrupt("oversized column batch".into()));
        }
        if row_idx >= expected_rows {
            return Err(Error::Invalid("column row index out of bounds".into()));
        }
        let (data_type, raw_codec) = match header_hint {
            Some((dt, rc)) => {
                if total_len < 2 {
                    return Err(Error::Corrupt("truncated encoded value".into()));
                }
                (dt, rc)
            }
            None => {
                let header = read_fixed::<2, R>(slice, reader, total_len, 0)?;
                (DataType::from_tag(header[0])?, header[1])
            }
        };
        let all_valid = (raw_codec & CODEC_ALL_VALID_FLAG) != 0;
        let codec = raw_codec & !CODEC_ALL_VALID_FLAG;
        let (pos, count, valid_rank) = if all_valid {
            (2, expected_rows, row_idx)
        } else {
            let validity_len = expected_rows.div_ceil(8);
            let pos = 2 + validity_len;
            let mut validity_stack = [0u8; MAX_ANALYTICS_SEGMENT_ROWS.div_ceil(8)];
            let raw_validity = if let Some(bytes) = slice {
                bytes
                    .get(2..pos)
                    .ok_or_else(|| Error::Corrupt("truncated encoded value".into()))?
            } else {
                if pos > total_len {
                    return Err(Error::Corrupt("truncated encoded value".into()));
                }
                let buf = &mut validity_stack[..validity_len];
                reader.read_range(2, buf)?;
                buf
            };
            if !expected_rows.is_multiple_of(8)
                && raw_validity
                    .last()
                    .is_some_and(|b| *b >> (expected_rows % 8) != 0)
            {
                return Err(Error::Corrupt("nonzero validity padding".into()));
            }
            if (raw_validity[row_idx / 8] & (1 << (row_idx % 8))) == 0 {
                return Ok((data_type, Value::Null));
            }
            let (count, valid_rank) = if is_all_valid_bytes(raw_validity, expected_rows) {
                (expected_rows, row_idx)
            } else {
                let byte_idx = row_idx / 8;
                let bit_mask = (1u8 << (row_idx % 8)) - 1;
                let prefix_ones: usize = raw_validity[..byte_idx]
                    .iter()
                    .map(|b| b.count_ones() as usize)
                    .sum();
                let valid_rank =
                    prefix_ones + (raw_validity[byte_idx] & bit_mask).count_ones() as usize;
                let tail_ones: usize = raw_validity[byte_idx..]
                    .iter()
                    .map(|b| b.count_ones() as usize)
                    .sum();
                (prefix_ones + tail_ones, valid_rank)
            };
            (pos, count, valid_rank)
        };

        let value = match (data_type, codec) {
            (DataType::Integer, 0) => {
                if total_len != pos + count * 8 {
                    return Err(Error::Corrupt(
                        "truncated or trailing plain integer column".into(),
                    ));
                }
                let buf = read_fixed::<8, R>(slice, reader, total_len, pos + valid_rank * 8)?;
                Value::Integer(i64::from_le_bytes(buf))
            }
            (DataType::Integer, 4) => {
                if count != expected_rows || expected_rows == 0 {
                    return Err(Error::Corrupt(
                        "invalid sequence column nulls or empty".into(),
                    ));
                }
                if total_len != pos + 16 {
                    return Err(Error::Corrupt("invalid sequence column length".into()));
                }
                let buf = read_fixed::<16, R>(slice, reader, total_len, pos)?;
                let start = i64::from_le_bytes(buf[..8].try_into().expect("8B start"));
                let step = i64::from_le_bytes(buf[8..].try_into().expect("8B step"));
                let end128 = start as i128 + step as i128 * (expected_rows - 1) as i128;
                i64::try_from(end128)
                    .map_err(|_| Error::Corrupt("sequence column arithmetic overflow".into()))?;
                Value::Integer((start as i128 + step as i128 * row_idx as i128) as i64)
            }
            (DataType::Integer, 3) => decode_single_bitpacked_u8(
                slice,
                reader,
                total_len,
                pos,
                count,
                expected_rows,
                valid_rank,
                scratch,
            )?,
            (DataType::Integer, 5) => {
                if count == 0 {
                    return Err(Error::Corrupt("empty packed integer column".into()));
                }
                if total_len != pos + 9 + count {
                    return Err(Error::Corrupt(
                        "packed integer column length mismatch".into(),
                    ));
                }
                let hdr = read_fixed::<9, R>(slice, reader, total_len, pos)?;
                let base = i64::from_le_bytes(hdr[..8].try_into().expect("8B base"));
                let max_off = hdr[8];
                if base.checked_add(i64::from(max_off)).is_none() {
                    return Err(Error::Corrupt("packed integer domain overflow".into()));
                }
                let off = read_fixed::<1, R>(slice, reader, total_len, pos + 9 + valid_rank)?[0];
                if off > max_off {
                    return Err(Error::Corrupt("packed integer bounds mismatch".into()));
                }
                Value::Integer(base + i64::from(off))
            }
            (DataType::Integer, 6) => {
                if count < 2 {
                    return Err(Error::Corrupt("packed u16 integer column too short".into()));
                }
                if total_len != pos + 10 + count * 2 {
                    return Err(Error::Corrupt("packed u16 column length mismatch".into()));
                }
                let hdr = read_fixed::<10, R>(slice, reader, total_len, pos)?;
                let base = i64::from_le_bytes(hdr[..8].try_into().expect("8B base"));
                let max_off = u16::from_le_bytes(hdr[8..10].try_into().expect("2B max_off"));
                if base.checked_add(i64::from(max_off)).is_none() {
                    return Err(Error::Corrupt("packed u16 integer base overflow".into()));
                }
                let off_buf =
                    read_fixed::<2, R>(slice, reader, total_len, pos + 10 + valid_rank * 2)?;
                let off = u16::from_le_bytes(off_buf);
                if off > max_off {
                    return Err(Error::Corrupt("packed u16 integer out of bounds".into()));
                }
                Value::Integer(base + i64::from(off))
            }
            (DataType::Integer, 8) => {
                if count < 2 {
                    return Err(Error::Corrupt("packed u32 integer column too short".into()));
                }
                if total_len != pos + 12 + count * 4 {
                    return Err(Error::Corrupt("packed u32 column length mismatch".into()));
                }
                let hdr = read_fixed::<12, R>(slice, reader, total_len, pos)?;
                let base = i64::from_le_bytes(hdr[..8].try_into().expect("8B base"));
                let max_off = u32::from_le_bytes(hdr[8..12].try_into().expect("4B max_off"));
                if base.checked_add(i64::from(max_off)).is_none() {
                    return Err(Error::Corrupt("packed u32 integer base overflow".into()));
                }
                let off_buf =
                    read_fixed::<4, R>(slice, reader, total_len, pos + 12 + valid_rank * 4)?;
                let off = u32::from_le_bytes(off_buf);
                if off > max_off {
                    return Err(Error::Corrupt("packed u32 integer out of bounds".into()));
                }
                Value::Integer(base + i64::from(off))
            }
            (DataType::Integer, 7) => {
                if count < 2 {
                    return Err(Error::Corrupt("delta i16 integer column too short".into()));
                }
                if total_len != pos + 8 + (count - 1) * 2 {
                    return Err(Error::Corrupt("delta i16 integer length mismatch".into()));
                }
                let raw = read_range_cow(slice, reader, pos, 8 + valid_rank * 2, scratch)?;
                let first = i64::from_le_bytes(raw[..8].try_into().expect("8B first"));
                let mut acc = first;
                for chunk in raw[8..].as_chunks::<2>().0 {
                    acc = acc
                        .checked_add(i64::from(i16::from_le_bytes(*chunk)))
                        .ok_or_else(|| Error::Corrupt("delta i16 integer overflow".into()))?;
                }
                Value::Integer(acc)
            }
            (DataType::Integer, 9) => {
                if count < 2 {
                    return Err(Error::Corrupt("delta i32 integer column too short".into()));
                }
                if total_len != pos + 8 + (count - 1) * 4 {
                    return Err(Error::Corrupt("delta i32 integer length mismatch".into()));
                }
                let raw = read_range_cow(slice, reader, pos, 8 + valid_rank * 4, scratch)?;
                let first = i64::from_le_bytes(raw[..8].try_into().expect("8B first"));
                let mut acc = first;
                for chunk in raw[8..].as_chunks::<4>().0 {
                    acc = acc
                        .checked_add(i64::from(i32::from_le_bytes(*chunk)))
                        .ok_or_else(|| Error::Corrupt("delta i32 integer overflow".into()))?;
                }
                Value::Integer(acc)
            }
            (DataType::Integer, 10) => decode_single_block_delta_fixed(
                slice,
                reader,
                total_len,
                pos,
                count,
                valid_rank,
                2,
                "block delta i16 integer column too short",
                "block delta i16 integer overflow",
                scratch,
            )?,
            (DataType::Integer, 11) => decode_single_block_delta_fixed(
                slice,
                reader,
                total_len,
                pos,
                count,
                valid_rank,
                4,
                "block delta i32 integer column too short",
                "block delta i32 integer overflow",
                scratch,
            )?,
            (DataType::Integer, 12) => {
                if count < 2 {
                    return Err(Error::Corrupt(
                        "block delta varint integer column too short".into(),
                    ));
                }
                let blocks = count.div_ceil(DELTA_BLOCK_ROWS);
                let data_start = pos + blocks * 4;
                if data_start >= total_len {
                    return Err(Error::Corrupt("truncated block delta varint table".into()));
                }
                let block_idx = valid_rank / DELTA_BLOCK_ROWS;
                let local_idx = valid_rank % DELTA_BLOCK_ROWS;
                let block_len = (count - block_idx * DELTA_BLOCK_ROWS).min(DELTA_BLOCK_ROWS);
                let (block_start, block_end) =
                    with_range_cow(slice, reader, pos, blocks * 4, scratch, |table_bytes| {
                        let mut prev_end = 0usize;
                        for chunk in table_bytes.as_chunks::<4>().0 {
                            let end = u32::from_le_bytes(*chunk) as usize;
                            if end < prev_end + 8 || data_start + end > total_len {
                                return Err(Error::Corrupt(
                                    "invalid block delta varint block offset".into(),
                                ));
                            }
                            prev_end = end;
                        }
                        if data_start + prev_end != total_len {
                            return Err(Error::Corrupt(
                                "block delta varint length mismatch".into(),
                            ));
                        }
                        let block_start = if block_idx == 0 {
                            0
                        } else {
                            u32::from_le_bytes(
                                table_bytes[(block_idx - 1) * 4..block_idx * 4]
                                    .try_into()
                                    .expect("4B start"),
                            ) as usize
                        };
                        let block_end = u32::from_le_bytes(
                            table_bytes[block_idx * 4..(block_idx + 1) * 4]
                                .try_into()
                                .expect("4B end"),
                        ) as usize;
                        Ok((block_start, block_end))
                    })?;
                with_range_cow(
                    slice,
                    reader,
                    data_start + block_start,
                    block_end - block_start,
                    scratch,
                    |block_bytes| {
                        let mut acc =
                            i64::from_le_bytes(block_bytes[..8].try_into().expect("8B anchor"));
                        let mut bpos = 8usize;
                        for _ in 0..local_idx {
                            let raw = decode_varint_fast(block_bytes, &mut bpos)?;
                            let diff = ((raw >> 1) as i64) ^ -((raw & 1) as i64);
                            acc = acc.checked_add(diff).ok_or_else(|| {
                                Error::Corrupt("block delta varint overflow".into())
                            })?;
                        }
                        if local_idx + 1 == block_len && bpos != block_bytes.len() {
                            return Err(Error::Corrupt(
                                "block delta varint block length mismatch".into(),
                            ));
                        }
                        Ok(Value::Integer(acc))
                    },
                )?
            }
            (DataType::Integer, 1) => {
                let rest = read_range_cow(slice, reader, pos, total_len - pos, scratch)?;
                if rest.len() < 8 {
                    return Err(Error::Corrupt("truncated encoded value".into()));
                }
                let mut acc = i64::from_le_bytes(rest[..8].try_into().expect("8B first"));
                let mut vpos = 8usize;
                let mut target = acc;
                for i in 1..count {
                    let raw = decode_varint_fast(rest, &mut vpos)?;
                    let diff = ((raw >> 1) as i64) ^ -((raw & 1) as i64);
                    acc = acc
                        .checked_add(diff)
                        .ok_or_else(|| Error::Corrupt("delta integer overflow".into()))?;
                    if i == valid_rank {
                        target = acc;
                    }
                }
                if vpos != rest.len() {
                    return Err(Error::Corrupt("trailing encoded value bytes".into()));
                }
                Value::Integer(target)
            }
            (DataType::Text, 4) => {
                let hdr = read_fixed::<9, R>(slice, reader, total_len, pos)?;
                let dictionary_len =
                    u32::from_le_bytes(hdr[..4].try_into().expect("4B dict_len")) as usize;
                let code_width = hdr[4];
                let arena_len =
                    u32::from_le_bytes(hdr[5..9].try_into().expect("4B arena_len")) as usize;
                if dictionary_len > count
                    || (count > 0 && dictionary_len == 0)
                    || !matches!(code_width, 1 | 2)
                    || (code_width == 1 && dictionary_len > 256)
                    || (code_width == 2 && dictionary_len > 65_536)
                    || arena_len > MAX_SEGMENT_BYTES
                {
                    return Err(Error::Corrupt("invalid sorted dictionary header".into()));
                }
                let codes_len = count
                    .checked_mul(usize::from(code_width))
                    .ok_or_else(|| Error::Corrupt("invalid sorted dictionary header".into()))?;
                let codes_start = total_len
                    .checked_sub(codes_len)
                    .ok_or_else(|| Error::Corrupt("truncated sorted dictionary".into()))?;
                let arena_start = codes_start
                    .checked_sub(arena_len)
                    .ok_or_else(|| Error::Corrupt("truncated sorted dictionary".into()))?;
                let varint_start = pos + 9;
                if arena_start < varint_start || arena_start - varint_start < dictionary_len {
                    return Err(Error::Corrupt("truncated sorted dictionary".into()));
                }
                let code_offset = codes_start + valid_rank * usize::from(code_width);
                let target_code = if code_width == 1 {
                    read_fixed::<1, R>(slice, reader, total_len, code_offset)?[0] as usize
                } else {
                    u16::from_le_bytes(read_fixed::<2, R>(slice, reader, total_len, code_offset)?)
                        as usize
                };
                if target_code >= dictionary_len {
                    return Err(Error::Corrupt("dictionary index out of bounds".into()));
                }
                decode_single_unblocked_dict_entry(
                    slice,
                    reader,
                    total_len,
                    varint_start,
                    arena_start,
                    dictionary_len,
                    arena_len,
                    target_code,
                    scratch,
                )?
            }
            (DataType::Text, 5) => {
                let hdr = read_fixed::<9, R>(slice, reader, total_len, pos)?;
                let dictionary_len =
                    u32::from_le_bytes(hdr[..4].try_into().expect("4B dict_len")) as usize;
                let code_width = hdr[4];
                let arena_len =
                    u32::from_le_bytes(hdr[5..9].try_into().expect("4B arena_len")) as usize;
                if dictionary_len > count
                    || (count > 0 && dictionary_len == 0)
                    || !matches!(code_width, 1 | 2)
                    || (code_width == 1 && dictionary_len > 256)
                    || (code_width == 2 && dictionary_len > 65_536)
                    || arena_len > MAX_SEGMENT_BYTES
                {
                    return Err(Error::Corrupt("invalid sorted dictionary header".into()));
                }
                let codes_len = count
                    .checked_mul(usize::from(code_width))
                    .ok_or_else(|| Error::Corrupt("invalid sorted dictionary header".into()))?;
                let codes_start = total_len
                    .checked_sub(codes_len)
                    .ok_or_else(|| Error::Corrupt("truncated sorted dictionary".into()))?;
                let dict_blocks = dictionary_len.div_ceil(DICT_BLOCK_ENTRIES);
                let table_start = pos + 9;
                let data_start = table_start
                    .checked_add(dict_blocks * 4)
                    .filter(|&d| d <= codes_start)
                    .ok_or_else(|| Error::Corrupt("truncated blocked dictionary".into()))?;
                let total_blocks_bytes = codes_start - data_start;
                if total_blocks_bytes < dictionary_len || total_blocks_bytes < arena_len {
                    return Err(Error::Corrupt("truncated blocked dictionary".into()));
                }
                let code_offset = codes_start + valid_rank * usize::from(code_width);
                let target_code = if code_width == 1 {
                    read_fixed::<1, R>(slice, reader, total_len, code_offset)?[0] as usize
                } else {
                    u16::from_le_bytes(read_fixed::<2, R>(slice, reader, total_len, code_offset)?)
                        as usize
                };
                if target_code >= dictionary_len {
                    return Err(Error::Corrupt("dictionary index out of bounds".into()));
                }
                decode_single_blocked_dict_entry(
                    slice,
                    reader,
                    total_len,
                    table_start,
                    data_start,
                    total_blocks_bytes,
                    dictionary_len,
                    arena_len,
                    target_code,
                    scratch,
                )?
            }
            (DataType::Text, 6) => decode_single_rle_dict(
                slice,
                reader,
                total_len,
                pos,
                count,
                expected_rows,
                valid_rank,
                scratch,
            )?,
            _ => {
                let full_bytes = read_range_cow(slice, reader, 0, total_len, scratch)?;
                let col = Self::decode_column_with_mode(full_bytes, expected_rows, false, false)?;
                return Ok((col.data_type(), col.value(row_idx)?));
            }
        };
        Ok((data_type, value))
    }
}

fn validate_arena_dict_table(arena: &Arc<str>, offsets: &[u32]) -> Result<usize> {
    if offsets.is_empty() || offsets[0] != 0 {
        return Err(Error::Corrupt("invalid arena dictionary offsets".into()));
    }
    let last = *offsets.last().expect("nonempty offsets") as usize;
    if last > arena.len() {
        return Err(Error::Corrupt(
            "arena dictionary offset exceeds arena".into(),
        ));
    }
    let ascii = arena.is_ascii();
    for pair in offsets.windows(2) {
        if pair[1] < pair[0] {
            return Err(Error::Corrupt(
                "non-monotonic arena dictionary offsets".into(),
            ));
        }
        if !ascii && !arena.is_char_boundary(pair[1] as usize) {
            return Err(Error::Corrupt(
                "invalid UTF-8 boundary in arena dictionary".into(),
            ));
        }
    }
    Ok(offsets.len() - 1)
}

fn encode_bitpacked_u8(values: &[i64], min_v: i64, max_off: u8) -> Vec<u8> {
    debug_assert!((1..=127).contains(&max_off));
    let bit_width = 8 - max_off.leading_zeros() as u8;
    let bw = usize::from(bit_width);
    let packed_len = (values.len() * bw).div_ceil(8);
    let mut payload = Vec::with_capacity(10 + packed_len);
    payload.extend_from_slice(&min_v.to_le_bytes());
    payload.push(max_off);
    payload.push(bit_width);
    if bit_width == 7 {
        let (chunks, rem) = values.as_chunks::<8>();
        for chunk in chunks {
            let word = ((chunk[0] - min_v) as u64)
                | (((chunk[1] - min_v) as u64) << 7)
                | (((chunk[2] - min_v) as u64) << 14)
                | (((chunk[3] - min_v) as u64) << 21)
                | (((chunk[4] - min_v) as u64) << 28)
                | (((chunk[5] - min_v) as u64) << 35)
                | (((chunk[6] - min_v) as u64) << 42)
                | (((chunk[7] - min_v) as u64) << 49);
            payload.extend_from_slice(&word.to_le_bytes()[..7]);
        }
        if !rem.is_empty() {
            let mut acc = 0u64;
            let mut shift = 0u32;
            for &v in rem {
                acc |= ((v - min_v) as u64) << shift;
                shift += 7;
            }
            let tail_bytes = (rem.len() * 7).div_ceil(8);
            payload.extend_from_slice(&acc.to_le_bytes()[..tail_bytes]);
        }
        return payload;
    }
    let mut acc = 0u64;
    let mut bits = 0usize;
    for &v in values {
        acc |= ((v - min_v) as u64) << bits;
        bits += bw;
        if bits >= 56 {
            let flush = bits >> 3;
            payload.extend_from_slice(&acc.to_le_bytes()[..flush]);
            acc >>= flush * 8;
            bits -= flush * 8;
        }
    }
    if bits > 0 {
        payload.extend_from_slice(&acc.to_le_bytes()[..bits.div_ceil(8)]);
    }
    payload
}

fn parse_bitpacked_u8_header(hdr: &[u8; 10], rows: usize) -> Result<(i64, u8, u8, usize)> {
    let base = i64::from_le_bytes(hdr[..8].try_into().expect("8B base"));
    let max_off = hdr[8];
    let bit_width = hdr[9];
    if !(1..=127).contains(&max_off)
        || base.checked_add(i64::from(max_off)).is_none()
        || bit_width != 8 - max_off.leading_zeros() as u8
    {
        return Err(Error::Corrupt("invalid bitpacked u8 header".into()));
    }
    let packed_len = rows
        .checked_mul(usize::from(bit_width))
        .ok_or_else(|| Error::Corrupt("bitpacked u8 length overflow".into()))?
        .div_ceil(8);
    Ok((base, max_off, bit_width, packed_len))
}

fn decode_bitpacked_u8_full(d: &mut Decoder<'_>, rows: usize) -> Result<(i64, u8, Vec<u8>)> {
    let hdr_slice = d.take(10)?;
    let hdr: [u8; 10] = hdr_slice.try_into().expect("10B bitpacked hdr");
    let (base, max_off, bit_width, packed_len) = parse_bitpacked_u8_header(&hdr, rows)?;
    let packed = d.take(packed_len)?;
    let bw = usize::from(bit_width);
    let rem_bits = (rows * bw) % 8;
    if rem_bits != 0 && (packed[packed_len - 1] >> rem_bits) != 0 {
        return Err(Error::Corrupt("nonzero bitpacked u8 padding".into()));
    }
    let mut offsets = vec![0u8; rows];
    let mut obs_min = u8::MAX;
    let mut obs_max = 0u8;
    if bit_width == 7 {
        let full_groups = rows / 8;
        let full_bytes = full_groups * 7;
        let mut min_lanes = [u8::MAX; 8];
        let mut max_lanes = [0u8; 8];
        for (src, dst) in packed[..full_bytes]
            .as_chunks::<7>()
            .0
            .iter()
            .zip(offsets[..full_groups * 8].as_chunks_mut::<8>().0.iter_mut())
        {
            let word =
                u64::from_le_bytes([src[0], src[1], src[2], src[3], src[4], src[5], src[6], 0]);
            let group = [
                (word & 0x7f) as u8,
                ((word >> 7) & 0x7f) as u8,
                ((word >> 14) & 0x7f) as u8,
                ((word >> 21) & 0x7f) as u8,
                ((word >> 28) & 0x7f) as u8,
                ((word >> 35) & 0x7f) as u8,
                ((word >> 42) & 0x7f) as u8,
                ((word >> 49) & 0x7f) as u8,
            ];
            *dst = group;
            for k in 0..8 {
                min_lanes[k] = min_lanes[k].min(group[k]);
                max_lanes[k] = max_lanes[k].max(group[k]);
            }
        }
        for k in 0..8 {
            obs_min = obs_min.min(min_lanes[k]);
            obs_max = obs_max.max(max_lanes[k]);
        }
        let rem = rows - full_groups * 8;
        if rem > 0 {
            let mut tail_buf = [0u8; 8];
            let rem_slice = &packed[full_bytes..];
            tail_buf[..rem_slice.len()].copy_from_slice(rem_slice);
            let word = u64::from_le_bytes(tail_buf);
            for i in 0..rem {
                let v = ((word >> (i * 7)) & 0x7f) as u8;
                obs_min = obs_min.min(v);
                obs_max = obs_max.max(v);
                offsets[full_groups * 8 + i] = v;
            }
        }
    } else {
        let mask = (1u16 << bw) - 1;
        for (i, slot) in offsets.iter_mut().enumerate() {
            let bit_pos = i * bw;
            let byte_pos = bit_pos >> 3;
            let shift = bit_pos & 7;
            let raw = if shift + bw <= 8 {
                u16::from(packed[byte_pos])
            } else {
                u16::from_le_bytes([packed[byte_pos], packed[byte_pos + 1]])
            };
            let v = ((raw >> shift) & mask) as u8;
            obs_min = obs_min.min(v);
            obs_max = obs_max.max(v);
            *slot = v;
        }
    }
    if obs_min != 0 || obs_max != max_off {
        return Err(Error::Corrupt("packed integer bounds mismatch".into()));
    }
    Ok((base, max_off, offsets))
}

#[allow(clippy::too_many_arguments)]
fn decode_single_bitpacked_u8<R: RawColumnReader + ?Sized>(
    slice: Option<&[u8]>,
    reader: &mut R,
    total_len: usize,
    pos: usize,
    count: usize,
    expected_rows: usize,
    valid_rank: usize,
    _scratch: &mut Vec<u8>,
) -> Result<Value> {
    if count != expected_rows || count == 0 {
        return Err(Error::Corrupt("invalid bitpacked u8 column".into()));
    }
    let hdr = read_fixed::<10, R>(slice, reader, total_len, pos)?;
    let (base, max_off, bit_width, packed_len) = parse_bitpacked_u8_header(&hdr, expected_rows)?;
    if total_len != pos + 10 + packed_len {
        return Err(Error::Corrupt("bitpacked u8 column length mismatch".into()));
    }
    let bw = usize::from(bit_width);
    let bit_off = valid_rank * bw;
    let byte_off = pos + 10 + (bit_off >> 3);
    let shift = bit_off & 7;
    let raw = if shift + bw <= 8 {
        u16::from(read_fixed::<1, R>(slice, reader, total_len, byte_off)?[0])
    } else {
        u16::from_le_bytes(read_fixed::<2, R>(slice, reader, total_len, byte_off)?)
    };
    let off = ((raw >> shift) & ((1u16 << bw) - 1)) as u8;
    if off > max_off {
        return Err(Error::Corrupt("packed integer bounds mismatch".into()));
    }
    Ok(Value::Integer(base + i64::from(off)))
}

fn decode_selected_column_from_raw(
    raw: &[u8],
    expected_rows: usize,
    selected: &[usize],
) -> Result<ColumnVector> {
    if expected_rows > MAX_ANALYTICS_SEGMENT_ROWS {
        return Err(Error::Corrupt("oversized column batch".into()));
    }
    for &row in selected {
        if row >= expected_rows {
            return Err(Error::Invalid("column row index out of bounds".into()));
        }
    }
    if raw.len() < 2 {
        return Err(Error::Corrupt("truncated encoded value".into()));
    }
    let data_type = DataType::from_tag(raw[0])?;
    let raw_codec = raw[1];
    let all_valid = (raw_codec & CODEC_ALL_VALID_FLAG) != 0;
    let codec = raw_codec & !CODEC_ALL_VALID_FLAG;

    if all_valid {
        let rest = &raw[2..];
        match (data_type, codec) {
            (DataType::Integer, 0) => {
                if rest.len() != expected_rows * 8 {
                    return Err(Error::Corrupt(
                        "truncated or trailing plain integer column".into(),
                    ));
                }
                let mut out = Vec::with_capacity(selected.len());
                for &row in selected {
                    let b = row * 8;
                    out.push(i64::from_le_bytes(
                        rest[b..b + 8].try_into().expect("8B int"),
                    ));
                }
                return Ok(ColumnVector::from_integers(out));
            }
            (DataType::Integer, 4) => {
                if expected_rows == 0 || rest.len() != 16 {
                    return Err(Error::Corrupt("invalid sequence column length".into()));
                }
                let start = i64::from_le_bytes(rest[..8].try_into().expect("8B start"));
                let step = i64::from_le_bytes(rest[8..16].try_into().expect("8B step"));
                let end128 = start as i128 + step as i128 * (expected_rows - 1) as i128;
                i64::try_from(end128)
                    .map_err(|_| Error::Corrupt("sequence column arithmetic overflow".into()))?;
                let out: Vec<i64> = selected
                    .iter()
                    .map(|&row| (start as i128 + step as i128 * row as i128) as i64)
                    .collect();
                return Ok(ColumnVector::from_integers(out));
            }
            (DataType::Integer, 3) => {
                if expected_rows == 0 || rest.len() < 10 {
                    return Err(Error::Corrupt("invalid bitpacked u8 column".into()));
                }
                let hdr: [u8; 10] = rest[..10].try_into().expect("10B bitpacked hdr");
                let (base, max_off, bit_width, packed_len) =
                    parse_bitpacked_u8_header(&hdr, expected_rows)?;
                if rest.len() != 10 + packed_len {
                    return Err(Error::Corrupt("bitpacked u8 column length mismatch".into()));
                }
                let packed = &rest[10..];
                let bw = usize::from(bit_width);
                let rem_bits = (expected_rows * bw) % 8;
                if rem_bits != 0 && (packed[packed_len - 1] >> rem_bits) != 0 {
                    return Err(Error::Corrupt("nonzero bitpacked u8 padding".into()));
                }
                let mask = (1u16 << bw) - 1;
                let mut out = Vec::with_capacity(selected.len());
                for &row in selected {
                    let bit_off = row * bw;
                    let byte_pos = bit_off >> 3;
                    let shift = bit_off & 7;
                    let raw16 = if shift + bw <= 8 {
                        u16::from(packed[byte_pos])
                    } else {
                        u16::from_le_bytes([packed[byte_pos], packed[byte_pos + 1]])
                    };
                    let off = ((raw16 >> shift) & mask) as u8;
                    if off > max_off {
                        return Err(Error::Corrupt("packed integer bounds mismatch".into()));
                    }
                    out.push(base + i64::from(off));
                }
                return Ok(ColumnVector::from_integers(out));
            }
            (DataType::Integer, 5) => {
                if expected_rows == 0 || rest.len() != 9 + expected_rows {
                    return Err(Error::Corrupt(
                        "packed integer column length mismatch".into(),
                    ));
                }
                let base = i64::from_le_bytes(rest[..8].try_into().expect("8B base"));
                let max_off = rest[8];
                if base.checked_add(i64::from(max_off)).is_none() {
                    return Err(Error::Corrupt("packed integer domain overflow".into()));
                }
                let offs = &rest[9..];
                let mut out = Vec::with_capacity(selected.len());
                for &row in selected {
                    let off = offs[row];
                    if off > max_off {
                        return Err(Error::Corrupt("packed integer bounds mismatch".into()));
                    }
                    out.push(base + i64::from(off));
                }
                return Ok(ColumnVector::from_integers(out));
            }
            (DataType::Integer, 6) => {
                if expected_rows < 2 || rest.len() != 10 + expected_rows * 2 {
                    return Err(Error::Corrupt("packed u16 column length mismatch".into()));
                }
                let base = i64::from_le_bytes(rest[..8].try_into().expect("8B base"));
                let max_off = u16::from_le_bytes(rest[8..10].try_into().expect("2B max_off"));
                if base.checked_add(i64::from(max_off)).is_none() {
                    return Err(Error::Corrupt("packed u16 integer base overflow".into()));
                }
                let offs = &rest[10..];
                let mut out = Vec::with_capacity(selected.len());
                for &row in selected {
                    let b = row * 2;
                    let off = u16::from_le_bytes(offs[b..b + 2].try_into().expect("2B off"));
                    if off > max_off {
                        return Err(Error::Corrupt("packed u16 integer out of bounds".into()));
                    }
                    out.push(base + i64::from(off));
                }
                return Ok(ColumnVector::from_integers(out));
            }
            (DataType::Integer, 8) => {
                if expected_rows < 2 || rest.len() != 12 + expected_rows * 4 {
                    return Err(Error::Corrupt("packed u32 column length mismatch".into()));
                }
                let base = i64::from_le_bytes(rest[..8].try_into().expect("8B base"));
                let max_off = u32::from_le_bytes(rest[8..12].try_into().expect("4B max_off"));
                if base.checked_add(i64::from(max_off)).is_none() {
                    return Err(Error::Corrupt("packed u32 integer base overflow".into()));
                }
                let offs = &rest[12..];
                let mut out = Vec::with_capacity(selected.len());
                for &row in selected {
                    let b = row * 4;
                    let off = u32::from_le_bytes(offs[b..b + 4].try_into().expect("4B off"));
                    if off > max_off {
                        return Err(Error::Corrupt("packed u32 integer out of bounds".into()));
                    }
                    out.push(base + i64::from(off));
                }
                return Ok(ColumnVector::from_integers(out));
            }
            (DataType::Integer, 10 | 11) if selected.windows(2).all(|w| w[0] <= w[1]) => {
                let width = if codec == 10 { 2 } else { 4 };
                if expected_rows < 2 {
                    return Err(Error::Corrupt(
                        "block delta integer column too short".into(),
                    ));
                }
                let blocks = expected_rows.div_ceil(DELTA_BLOCK_ROWS);
                let expected_len = expected_rows * width + blocks * (8 - width);
                if rest.len() != expected_len {
                    return Err(Error::Corrupt("block delta integer length mismatch".into()));
                }
                let block_stride = 8 + (DELTA_BLOCK_ROWS - 1) * width;
                let mut block_buf = [0i64; DELTA_BLOCK_ROWS];
                let mut cur_block = usize::MAX;
                let mut out = Vec::with_capacity(selected.len());
                for &row in selected {
                    let b = row / DELTA_BLOCK_ROWS;
                    if b != cur_block {
                        let k = (expected_rows - b * DELTA_BLOCK_ROWS).min(DELTA_BLOCK_ROWS);
                        let b_off = b * block_stride;
                        let mut acc = i64::from_le_bytes(
                            rest[b_off..b_off + 8].try_into().expect("8B anchor"),
                        );
                        block_buf[0] = acc;
                        let mut pos = b_off + 8;
                        for slot in &mut block_buf[1..k] {
                            let d = if width == 2 {
                                i64::from(i16::from_le_bytes(
                                    rest[pos..pos + 2].try_into().expect("2B delta"),
                                ))
                            } else {
                                i64::from(i32::from_le_bytes(
                                    rest[pos..pos + 4].try_into().expect("4B delta"),
                                ))
                            };
                            pos += width;
                            acc = acc.checked_add(d).ok_or_else(|| {
                                Error::Corrupt("block delta integer overflow".into())
                            })?;
                            *slot = acc;
                        }
                        cur_block = b;
                    }
                    out.push(block_buf[row % DELTA_BLOCK_ROWS]);
                }
                return Ok(ColumnVector::from_integers(out));
            }
            (DataType::Integer, 12) if selected.windows(2).all(|w| w[0] <= w[1]) => {
                if expected_rows < 2 {
                    return Err(Error::Corrupt(
                        "block delta varint integer column too short".into(),
                    ));
                }
                let blocks = expected_rows.div_ceil(DELTA_BLOCK_ROWS);
                let header_len = blocks
                    .checked_mul(4)
                    .filter(|&h| h <= rest.len())
                    .ok_or_else(|| {
                        Error::Corrupt("block delta varint integer column too short".into())
                    })?;
                let table_bytes = &rest[..header_len];
                let data_bytes = &rest[header_len..];
                let mut prev_end = 0usize;
                for chunk in table_bytes.as_chunks::<4>().0 {
                    let end = u32::from_le_bytes(*chunk) as usize;
                    if end < prev_end + 8 || end > data_bytes.len() {
                        return Err(Error::Corrupt(
                            "invalid block delta varint block offset".into(),
                        ));
                    }
                    prev_end = end;
                }
                if prev_end != data_bytes.len() {
                    return Err(Error::Corrupt(
                        "invalid block delta varint block offset".into(),
                    ));
                }
                let mut block_buf = [0i64; DELTA_BLOCK_ROWS];
                let mut cur_block = usize::MAX;
                let mut out = Vec::with_capacity(selected.len());
                for &row in selected {
                    let b = row / DELTA_BLOCK_ROWS;
                    if b != cur_block {
                        let block_start = if b == 0 {
                            0usize
                        } else {
                            let s = (b - 1) * 4;
                            u32::from_le_bytes(
                                table_bytes[s..s + 4].try_into().expect("4B prev end"),
                            ) as usize
                        };
                        let block_end = u32::from_le_bytes(
                            table_bytes[b * 4..b * 4 + 4]
                                .try_into()
                                .expect("4B block end"),
                        ) as usize;
                        let block_slice = &data_bytes[block_start..block_end];
                        let block_len =
                            (expected_rows - b * DELTA_BLOCK_ROWS).min(DELTA_BLOCK_ROWS);
                        let mut acc =
                            i64::from_le_bytes(block_slice[..8].try_into().expect("8B anchor"));
                        block_buf[0] = acc;
                        let mut pos = 8usize;
                        for slot in &mut block_buf[1..block_len] {
                            let raw_v = decode_varint_fast(block_slice, &mut pos)?;
                            let diff = ((raw_v >> 1) as i64) ^ -((raw_v & 1) as i64);
                            acc = acc.checked_add(diff).ok_or_else(|| {
                                Error::Corrupt("block delta varint overflow".into())
                            })?;
                            *slot = acc;
                        }
                        if pos != block_slice.len() {
                            return Err(Error::Corrupt(
                                "block delta varint block length mismatch".into(),
                            ));
                        }
                        cur_block = b;
                    }
                    out.push(block_buf[row % DELTA_BLOCK_ROWS]);
                }
                return Ok(ColumnVector::from_integers(out));
            }
            (DataType::Text, 4 | 5) if selected.len() <= 16 => {
                let mut vals = Vec::with_capacity(selected.len());
                let mut scratch = Vec::new();
                for &row in selected {
                    let (_, val) = ColumnVector::decode_single_value_hinted_with_scratch(
                        raw,
                        expected_rows,
                        row,
                        Some((data_type, raw_codec)),
                        &mut scratch,
                    )?;
                    vals.push(val);
                }
                return ColumnVector::from_values(DataType::Text, &vals);
            }
            (DataType::Text, 4 | 5) => {
                if rest.len() < 9 {
                    return Err(Error::Corrupt("truncated sorted dictionary".into()));
                }
                let dict_len =
                    u32::from_le_bytes(rest[..4].try_into().expect("4B dict_len")) as usize;
                let code_width = rest[4];
                let arena_len =
                    u32::from_le_bytes(rest[5..9].try_into().expect("4B arena_len")) as usize;
                if dict_len > expected_rows
                    || (expected_rows > 0 && dict_len == 0)
                    || !matches!(code_width, 1 | 2)
                    || (code_width == 1 && dict_len > 256)
                    || (code_width == 2 && dict_len > 65_536)
                    || arena_len > MAX_SEGMENT_BYTES
                {
                    return Err(Error::Corrupt("invalid sorted dictionary header".into()));
                }
                let codes_len = expected_rows * usize::from(code_width);
                let codes_start = rest
                    .len()
                    .checked_sub(codes_len)
                    .filter(|&c| c >= 9)
                    .ok_or_else(|| Error::Corrupt("truncated sorted dictionary".into()))?;
                let (offsets, arena, _) = decode_sorted_dict_table_and_arena(
                    &rest[9..codes_start],
                    dict_len,
                    arena_len,
                    codec == 5,
                )?;
                let code_bytes = &rest[codes_start..];
                if code_width == 1 {
                    let mut out_codes = Vec::with_capacity(selected.len());
                    for &row in selected {
                        let c = code_bytes[row];
                        if usize::from(c) >= dict_len {
                            return Err(Error::Corrupt("dictionary index out of bounds".into()));
                        }
                        out_codes.push(c);
                    }
                    return ColumnVector::from_arena_dict_u8(
                        arena, offsets, out_codes, true, false,
                    );
                } else {
                    let mut out_codes = Vec::with_capacity(selected.len());
                    for &row in selected {
                        let b = row * 2;
                        let c = u16::from_le_bytes([code_bytes[b], code_bytes[b + 1]]);
                        if usize::from(c) >= dict_len {
                            return Err(Error::Corrupt("dictionary index out of bounds".into()));
                        }
                        out_codes.push(c);
                    }
                    return ColumnVector::from_arena_dict_u16(
                        arena, offsets, out_codes, true, false,
                    );
                }
            }
            (DataType::Text, 6) if selected.len() <= 16 => {
                let mut vals = Vec::with_capacity(selected.len());
                let mut scratch = Vec::new();
                for &row in selected {
                    let (_, val) = ColumnVector::decode_single_value_hinted_with_scratch(
                        raw,
                        expected_rows,
                        row,
                        Some((data_type, raw_codec)),
                        &mut scratch,
                    )?;
                    vals.push(val);
                }
                return ColumnVector::from_values(DataType::Text, &vals);
            }
            (DataType::Text, 6)
                if expected_rows > 0 && selected.windows(2).all(|w| w[0] <= w[1]) =>
            {
                if rest.len() < 20 {
                    return Err(Error::Corrupt("truncated RLE sorted dictionary".into()));
                }
                let dict_len =
                    u32::from_le_bytes(rest[..4].try_into().expect("4B dict_len")) as usize;
                let code_width = rest[4];
                let arena_len =
                    u32::from_le_bytes(rest[5..9].try_into().expect("4B arena_len")) as usize;
                let rle_flags = rest[9];
                let dict_payload_len =
                    u32::from_le_bytes(rest[10..14].try_into().expect("4B dict_len")) as usize;
                let run_count =
                    u32::from_le_bytes(rest[14..18].try_into().expect("4B run_count")) as usize;
                let ckpt_count =
                    u16::from_le_bytes(rest[18..20].try_into().expect("2B ckpt_count")) as usize;
                if dict_len > expected_rows
                    || dict_len == 0
                    || !matches!(code_width, 1 | 2)
                    || (code_width == 1 && dict_len > 256)
                    || (code_width == 2 && dict_len > 65_536)
                    || arena_len > MAX_SEGMENT_BYTES
                    || (rle_flags
                        & !(CODEC_TEXT_RLE_FLAG_BLOCKED | CODEC_TEXT_RLE_FLAG_CODES_SORTED))
                        != 0
                    || run_count == 0
                    || run_count > expected_rows
                    || ckpt_count != run_count.div_ceil(RLE_CHECKPOINT_STRIDE)
                {
                    return Err(Error::Corrupt(
                        "invalid RLE sorted dictionary header".into(),
                    ));
                }
                let dict_end = 20usize
                    .checked_add(dict_payload_len)
                    .filter(|&d| d <= rest.len())
                    .ok_or_else(|| Error::Corrupt("truncated RLE sorted dictionary".into()))?;
                let ckpt_end = dict_end
                    .checked_add(ckpt_count * 8)
                    .filter(|&r| r < rest.len())
                    .ok_or_else(|| Error::Corrupt("truncated RLE sorted dictionary".into()))?;
                let (offsets, arena, _) = decode_sorted_dict_table_and_arena(
                    &rest[20..dict_end],
                    dict_len,
                    arena_len,
                    (rle_flags & CODEC_TEXT_RLE_FLAG_BLOCKED) != 0,
                )?;
                let ckpt_bytes = &rest[dict_end..ckpt_end];
                let runs_bytes = &rest[ckpt_end..];
                let mut ckpts = Vec::with_capacity(ckpt_count);
                let mut prev_row = 0usize;
                let mut prev_off = 0usize;
                for (c, chunk) in ckpt_bytes.as_chunks::<8>().0.iter().enumerate() {
                    let sr = u32::from_le_bytes(chunk[..4].try_into().expect("4B sr")) as usize;
                    let off = u32::from_le_bytes(chunk[4..8].try_into().expect("4B off")) as usize;
                    if (c == 0 && (sr != 0 || off != 0))
                        || (c > 0 && (sr <= prev_row || off <= prev_off))
                        || sr >= expected_rows
                        || off >= runs_bytes.len()
                    {
                        return Err(Error::Corrupt("invalid RLE dictionary checkpoint".into()));
                    }
                    ckpts.push((sr, off));
                    prev_row = sr;
                    prev_off = off;
                }
                let mut cur_run_row = 0usize;
                let mut cur_run_end = 0usize;
                let mut cur_code = 0usize;
                let mut rpos = 0usize;
                let mut ckpt_idx = 0usize;
                if code_width == 1 {
                    let mut out_codes = Vec::with_capacity(selected.len());
                    for &row in selected {
                        if row >= cur_run_end {
                            while ckpt_idx + 1 < ckpts.len() && ckpts[ckpt_idx + 1].0 <= row {
                                ckpt_idx += 1;
                            }
                            if ckpts[ckpt_idx].0 > cur_run_end || cur_run_end == 0 {
                                cur_run_row = ckpts[ckpt_idx].0;
                                rpos = ckpts[ckpt_idx].1;
                                cur_run_end = cur_run_row;
                            }
                            while row >= cur_run_end {
                                let c = *runs_bytes.get(rpos).ok_or_else(|| {
                                    Error::Corrupt("truncated RLE dictionary runs".into())
                                })? as usize;
                                rpos += 1;
                                if c >= dict_len {
                                    return Err(Error::Corrupt(
                                        "dictionary index out of bounds".into(),
                                    ));
                                }
                                let run_len =
                                    usize::try_from(decode_varint_fast(runs_bytes, &mut rpos)?)
                                        .map_err(|_| {
                                            Error::Corrupt("RLE dictionary run overflow".into())
                                        })?;
                                if run_len == 0 || cur_run_end + run_len > expected_rows {
                                    return Err(Error::Corrupt(
                                        "RLE dictionary run out of bounds".into(),
                                    ));
                                }
                                cur_run_row = cur_run_end;
                                cur_run_end += run_len;
                                cur_code = c;
                            }
                        }
                        debug_assert!(row >= cur_run_row);
                        out_codes.push(cur_code as u8);
                    }
                    let codes_sorted = out_codes.windows(2).all(|w| w[0] <= w[1]);
                    return ColumnVector::from_arena_dict_u8(
                        arena,
                        offsets,
                        out_codes,
                        true,
                        codes_sorted,
                    );
                } else {
                    let mut out_codes = Vec::with_capacity(selected.len());
                    for &row in selected {
                        if row >= cur_run_end {
                            while ckpt_idx + 1 < ckpts.len() && ckpts[ckpt_idx + 1].0 <= row {
                                ckpt_idx += 1;
                            }
                            if ckpts[ckpt_idx].0 > cur_run_end || cur_run_end == 0 {
                                cur_run_row = ckpts[ckpt_idx].0;
                                rpos = ckpts[ckpt_idx].1;
                                cur_run_end = cur_run_row;
                            }
                            while row >= cur_run_end {
                                let cb = runs_bytes.get(rpos..rpos + 2).ok_or_else(|| {
                                    Error::Corrupt("truncated RLE dictionary runs".into())
                                })?;
                                rpos += 2;
                                let c = u16::from_le_bytes(cb.try_into().expect("2B run code"))
                                    as usize;
                                if c >= dict_len {
                                    return Err(Error::Corrupt(
                                        "dictionary index out of bounds".into(),
                                    ));
                                }
                                let run_len =
                                    usize::try_from(decode_varint_fast(runs_bytes, &mut rpos)?)
                                        .map_err(|_| {
                                            Error::Corrupt("RLE dictionary run overflow".into())
                                        })?;
                                if run_len == 0 || cur_run_end + run_len > expected_rows {
                                    return Err(Error::Corrupt(
                                        "RLE dictionary run out of bounds".into(),
                                    ));
                                }
                                cur_run_row = cur_run_end;
                                cur_run_end += run_len;
                                cur_code = c;
                            }
                        }
                        debug_assert!(row >= cur_run_row);
                        out_codes.push(cur_code as u16);
                    }
                    let codes_sorted = out_codes.windows(2).all(|w| w[0] <= w[1]);
                    return ColumnVector::from_arena_dict_u16(
                        arena,
                        offsets,
                        out_codes,
                        true,
                        codes_sorted,
                    );
                }
            }
            _ => {}
        }
    }

    if selected.len() <= 16
        && (matches!(codec, 0 | 2 | 3 | 4 | 5 | 6 | 8)
            || (data_type == DataType::Text && matches!(codec, 4..=6)))
    {
        let mut vals = Vec::with_capacity(selected.len());
        let mut scratch = Vec::new();
        for &row in selected {
            let (_, val) = ColumnVector::decode_single_value_hinted_with_scratch(
                raw,
                expected_rows,
                row,
                Some((data_type, raw_codec)),
                &mut scratch,
            )?;
            vals.push(val);
        }
        return ColumnVector::from_values(data_type, &vals);
    }

    let full = ColumnVector::decode_column_with_mode(raw, expected_rows, false, true)?;
    full.gather(selected)
}

#[inline]
fn varint_encoded_len(mut value: u64) -> usize {
    let mut n = 1usize;
    while value >= 128 {
        n += 1;
        value >>= 7;
    }
    n
}

#[allow(clippy::too_many_arguments)]
fn maybe_build_rle_dict_payload(
    dict_len: usize,
    code_width: u8,
    arena_u32: u32,
    use_blocked: bool,
    dict_bytes: &[u8],
    code_bytes: &[u8],
    count: usize,
    plain_len: usize,
) -> Result<Option<Vec<u8>>> {
    let flat_bytes = count * usize::from(code_width);
    if count < RLE_MIN_ROWS || flat_bytes == 0 {
        return Ok(None);
    }
    let mut run_count = 0usize;
    let mut stream_len = 0usize;
    let mut codes_sorted = true;
    let code_bytes_per_run = usize::from(code_width);
    let max_stream_len = flat_bytes * 75 / 100;
    if code_width == 1 {
        let mut i = 0usize;
        let mut prev_code = 0u8;
        while i < count {
            let c = code_bytes[i];
            if run_count > 0 && c < prev_code {
                codes_sorted = false;
            }
            prev_code = c;
            let mut j = i + 1;
            while j < count && code_bytes[j] == c {
                j += 1;
            }
            run_count += 1;
            stream_len += code_bytes_per_run + varint_encoded_len((j - i) as u64);
            if stream_len > max_stream_len {
                return Ok(None);
            }
            i = j;
        }
    } else {
        let chunks = code_bytes.as_chunks::<2>().0;
        let mut i = 0usize;
        let mut prev_code = 0u16;
        while i < count {
            let c = u16::from_le_bytes(chunks[i]);
            if run_count > 0 && c < prev_code {
                codes_sorted = false;
            }
            prev_code = c;
            let mut j = i + 1;
            while j < count && u16::from_le_bytes(chunks[j]) == c {
                j += 1;
            }
            run_count += 1;
            stream_len += code_bytes_per_run + varint_encoded_len((j - i) as u64);
            if stream_len > max_stream_len {
                return Ok(None);
            }
            i = j;
        }
    }
    let ckpt_count = run_count.div_ceil(RLE_CHECKPOINT_STRIDE);
    let rle_tail_bytes = 11 + ckpt_count * 8 + stream_len;
    if rle_tail_bytes * 100 > flat_bytes * 75 {
        return Ok(None);
    }
    let dict_payload_u32 = u32::try_from(dict_bytes.len())
        .map_err(|_| Error::Invalid("dictionary section exceeds u32".into()))?;
    let total_est = 20 + dict_bytes.len() + ckpt_count * 8 + stream_len;
    if total_est >= plain_len {
        return Ok(None);
    }
    let mut rle_flags = 0u8;
    if use_blocked {
        rle_flags |= CODEC_TEXT_RLE_FLAG_BLOCKED;
    }
    if codes_sorted {
        rle_flags |= CODEC_TEXT_RLE_FLAG_CODES_SORTED;
    }
    let mut out = Vec::with_capacity(total_est);
    out.extend_from_slice(&(dict_len as u32).to_le_bytes());
    out.push(code_width);
    out.extend_from_slice(&arena_u32.to_le_bytes());
    out.push(rle_flags);
    out.extend_from_slice(&dict_payload_u32.to_le_bytes());
    out.extend_from_slice(&(run_count as u32).to_le_bytes());
    out.extend_from_slice(&(ckpt_count as u16).to_le_bytes());
    out.extend_from_slice(dict_bytes);
    let ckpt_start = out.len();
    out.resize(ckpt_start + ckpt_count * 8, 0);
    let runs_start = out.len();
    let mut r_idx = 0usize;
    let mut row_acc = 0usize;
    if code_width == 1 {
        let mut i = 0usize;
        while i < count {
            let c = code_bytes[i];
            let mut j = i + 1;
            while j < count && code_bytes[j] == c {
                j += 1;
            }
            if r_idx.is_multiple_of(RLE_CHECKPOINT_STRIDE) {
                let c_idx = r_idx / RLE_CHECKPOINT_STRIDE;
                let off = out.len() - runs_start;
                let dst = &mut out[ckpt_start + c_idx * 8..ckpt_start + (c_idx + 1) * 8];
                dst[..4].copy_from_slice(&(row_acc as u32).to_le_bytes());
                dst[4..8].copy_from_slice(&(off as u32).to_le_bytes());
            }
            out.push(c);
            put_varint(&mut out, (j - i) as u64);
            row_acc += j - i;
            r_idx += 1;
            i = j;
        }
    } else {
        let chunks = code_bytes.as_chunks::<2>().0;
        let mut i = 0usize;
        while i < count {
            let c = u16::from_le_bytes(chunks[i]);
            let mut j = i + 1;
            while j < count && u16::from_le_bytes(chunks[j]) == c {
                j += 1;
            }
            if r_idx.is_multiple_of(RLE_CHECKPOINT_STRIDE) {
                let c_idx = r_idx / RLE_CHECKPOINT_STRIDE;
                let off = out.len() - runs_start;
                let dst = &mut out[ckpt_start + c_idx * 8..ckpt_start + (c_idx + 1) * 8];
                dst[..4].copy_from_slice(&(row_acc as u32).to_le_bytes());
                dst[4..8].copy_from_slice(&(off as u32).to_le_bytes());
            }
            out.extend_from_slice(&c.to_le_bytes());
            put_varint(&mut out, (j - i) as u64);
            row_acc += j - i;
            r_idx += 1;
            i = j;
        }
    }
    debug_assert_eq!(row_acc, count);
    debug_assert_eq!(r_idx, run_count);
    Ok(Some(out))
}

fn decode_sorted_dict_table_and_arena(
    dict_slice: &[u8],
    dictionary_len: usize,
    arena_len: usize,
    blocked: bool,
) -> Result<(Vec<u32>, Arc<str>, usize)> {
    let mut d = Decoder::new(dict_slice);
    let mut offsets = Vec::with_capacity(dictionary_len + 1);
    offsets.push(0u32);
    let mut cur = 0usize;
    let mut max_entry_len = 0usize;
    let mut owned_arena = Vec::new();
    let arena_bytes: &[u8] = if !blocked {
        for _ in 0..dictionary_len {
            let seg_len = usize::try_from(read_varint(&mut d)?)
                .map_err(|_| Error::Corrupt("dictionary entry overflow".into()))?;
            max_entry_len = max_entry_len.max(seg_len);
            cur = cur
                .checked_add(seg_len)
                .filter(|n| *n <= arena_len)
                .ok_or_else(|| Error::Corrupt("dictionary arena overflow".into()))?;
            offsets.push(cur as u32);
        }
        if cur != arena_len {
            return Err(Error::Corrupt("dictionary arena length mismatch".into()));
        }
        let bytes = d.take(arena_len)?;
        d.finish()?;
        bytes
    } else {
        let dict_blocks = dictionary_len.div_ceil(DICT_BLOCK_ENTRIES);
        let table_bytes = d.take(dict_blocks * 4)?;
        let total_blocks_bytes = d.remaining().len();
        owned_arena.reserve(arena_len.min(total_blocks_bytes));
        let mut prev_end = 0usize;
        let mut lens_buf = [0usize; DICT_BLOCK_ENTRIES];
        for (b, end_chunk) in table_bytes.as_chunks::<4>().0.iter().enumerate() {
            let k = (dictionary_len - b * DICT_BLOCK_ENTRIES).min(DICT_BLOCK_ENTRIES);
            let end = u32::from_le_bytes(*end_chunk) as usize;
            if end < prev_end + k || end > total_blocks_bytes {
                return Err(Error::Corrupt("invalid dictionary block offset".into()));
            }
            let block_bytes = d.take(end - prev_end)?;
            prev_end = end;
            let mut bpos = 0usize;
            let mut str_sum = 0usize;
            for slot in &mut lens_buf[..k] {
                let seg_len = usize::try_from(decode_varint_fast(block_bytes, &mut bpos)?)
                    .map_err(|_| Error::Corrupt("dictionary entry overflow".into()))?;
                max_entry_len = max_entry_len.max(seg_len);
                *slot = seg_len;
                str_sum = str_sum
                    .checked_add(seg_len)
                    .ok_or_else(|| Error::Corrupt("dictionary arena overflow".into()))?;
            }
            if bpos.checked_add(str_sum) != Some(block_bytes.len()) {
                return Err(Error::Corrupt("dictionary block length mismatch".into()));
            }
            for &seg_len in &lens_buf[..k] {
                cur = cur
                    .checked_add(seg_len)
                    .filter(|n| *n <= arena_len)
                    .ok_or_else(|| Error::Corrupt("dictionary arena overflow".into()))?;
                offsets.push(cur as u32);
            }
            owned_arena.extend_from_slice(&block_bytes[bpos..]);
        }
        d.finish()?;
        if prev_end != total_blocks_bytes || cur != arena_len {
            return Err(Error::Corrupt("dictionary arena length mismatch".into()));
        }
        owned_arena.as_slice()
    };
    let arena_str =
        std::str::from_utf8(arena_bytes).map_err(|_| Error::Corrupt("invalid UTF-8".into()))?;
    let ascii = arena_str.is_ascii();
    let mut prev_entry: Option<&str> = None;
    for i in 0..dictionary_len {
        let start = offsets[i] as usize;
        let end = offsets[i + 1] as usize;
        if !ascii && !arena_str.is_char_boundary(end) {
            return Err(Error::Corrupt("invalid dictionary boundary".into()));
        }
        let entry = &arena_str[start..end];
        if let Some(prev) = prev_entry
            && entry <= prev
        {
            return Err(Error::Corrupt(
                "unsorted or duplicate dictionary value".into(),
            ));
        }
        prev_entry = Some(entry);
    }
    Ok((offsets, Arc::from(arena_str), max_entry_len))
}

fn decode_rle_sorted_dict(d: &mut Decoder<'_>, rows: usize) -> Result<(DictStorage, usize, bool)> {
    let dictionary_len = d.u32()? as usize;
    let code_width = d.u8()?;
    let arena_len = d.u32()? as usize;
    let rle_flags = d.u8()?;
    let dict_payload_len = d.u32()? as usize;
    let run_count = d.u32()? as usize;
    let ckpt_count = d.u16()? as usize;
    if dictionary_len > rows
        || dictionary_len == 0
        || !matches!(code_width, 1 | 2)
        || (code_width == 1 && dictionary_len > 256)
        || (code_width == 2 && dictionary_len > 65_536)
        || arena_len > MAX_SEGMENT_BYTES
        || (rle_flags & !(CODEC_TEXT_RLE_FLAG_BLOCKED | CODEC_TEXT_RLE_FLAG_CODES_SORTED)) != 0
        || run_count == 0
        || run_count > rows
        || ckpt_count != run_count.div_ceil(RLE_CHECKPOINT_STRIDE)
    {
        return Err(Error::Corrupt(
            "invalid RLE sorted dictionary header".into(),
        ));
    }
    let blocked = (rle_flags & CODEC_TEXT_RLE_FLAG_BLOCKED) != 0;
    let claim_codes_sorted = (rle_flags & CODEC_TEXT_RLE_FLAG_CODES_SORTED) != 0;
    let dict_slice = d.take(dict_payload_len)?;
    let (offsets, arena, _) =
        decode_sorted_dict_table_and_arena(dict_slice, dictionary_len, arena_len, blocked)?;
    let ckpt_bytes = d.take(ckpt_count * 8)?;
    let runs_bytes = d.take(d.remaining().len())?;
    let mut ckpts = Vec::with_capacity(ckpt_count);
    for (c, chunk) in ckpt_bytes.as_chunks::<8>().0.iter().enumerate() {
        let start_row = u32::from_le_bytes(chunk[..4].try_into().expect("4B start_row")) as usize;
        let byte_off = u32::from_le_bytes(chunk[4..8].try_into().expect("4B byte_off")) as usize;
        if (c == 0 && (start_row != 0 || byte_off != 0))
            || start_row >= rows
            || byte_off >= runs_bytes.len()
        {
            return Err(Error::Corrupt("invalid RLE dictionary checkpoint".into()));
        }
        ckpts.push((start_row, byte_off));
    }

    let mut rpos = 0usize;
    let mut row_acc = 0usize;
    let mut expanded = 0usize;
    let mut codes_sorted = true;
    let storage = if code_width == 1 {
        let mut codes = Vec::with_capacity(rows);
        let mut prev_code = 0u8;
        for r_idx in 0..run_count {
            if r_idx.is_multiple_of(RLE_CHECKPOINT_STRIDE) {
                let c_idx = r_idx / RLE_CHECKPOINT_STRIDE;
                if ckpts[c_idx] != (row_acc, rpos) {
                    return Err(Error::Corrupt("RLE dictionary checkpoint mismatch".into()));
                }
            }
            let c = *runs_bytes
                .get(rpos)
                .ok_or_else(|| Error::Corrupt("truncated RLE dictionary runs".into()))?;
            rpos += 1;
            let idx = c as usize;
            if idx >= dictionary_len {
                return Err(Error::Corrupt("dictionary index out of bounds".into()));
            }
            if r_idx > 0 && c < prev_code {
                codes_sorted = false;
            }
            prev_code = c;
            let run_len = usize::try_from(decode_varint_fast(runs_bytes, &mut rpos)?)
                .map_err(|_| Error::Corrupt("RLE dictionary run overflow".into()))?;
            if run_len == 0 || row_acc + run_len > rows {
                return Err(Error::Corrupt("RLE dictionary run out of bounds".into()));
            }
            let slen = (offsets[idx + 1] - offsets[idx]) as usize;
            let add_bytes = slen
                .checked_mul(run_len)
                .ok_or_else(|| Error::Corrupt("expanded dictionary exceeds 16 MiB".into()))?;
            expanded = expanded
                .checked_add(add_bytes)
                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                .ok_or_else(|| Error::Corrupt("expanded dictionary exceeds 16 MiB".into()))?;
            codes.resize(row_acc + run_len, c);
            row_acc += run_len;
        }
        DictStorage::ArenaU8 {
            arena,
            offsets,
            codes,
        }
    } else {
        let mut codes = Vec::with_capacity(rows);
        let mut prev_code = 0u16;
        for r_idx in 0..run_count {
            if r_idx.is_multiple_of(RLE_CHECKPOINT_STRIDE) {
                let c_idx = r_idx / RLE_CHECKPOINT_STRIDE;
                if ckpts[c_idx] != (row_acc, rpos) {
                    return Err(Error::Corrupt("RLE dictionary checkpoint mismatch".into()));
                }
            }
            let cb = runs_bytes
                .get(rpos..rpos + 2)
                .ok_or_else(|| Error::Corrupt("truncated RLE dictionary runs".into()))?;
            rpos += 2;
            let c = u16::from_le_bytes(cb.try_into().expect("2B run code"));
            let idx = c as usize;
            if idx >= dictionary_len {
                return Err(Error::Corrupt("dictionary index out of bounds".into()));
            }
            if r_idx > 0 && c < prev_code {
                codes_sorted = false;
            }
            prev_code = c;
            let run_len = usize::try_from(decode_varint_fast(runs_bytes, &mut rpos)?)
                .map_err(|_| Error::Corrupt("RLE dictionary run overflow".into()))?;
            if run_len == 0 || row_acc + run_len > rows {
                return Err(Error::Corrupt("RLE dictionary run out of bounds".into()));
            }
            let slen = (offsets[idx + 1] - offsets[idx]) as usize;
            let add_bytes = slen
                .checked_mul(run_len)
                .ok_or_else(|| Error::Corrupt("expanded dictionary exceeds 16 MiB".into()))?;
            expanded = expanded
                .checked_add(add_bytes)
                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                .ok_or_else(|| Error::Corrupt("expanded dictionary exceeds 16 MiB".into()))?;
            codes.resize(row_acc + run_len, c);
            row_acc += run_len;
        }
        DictStorage::ArenaU16 {
            arena,
            offsets,
            codes,
        }
    };
    if row_acc != rows || rpos != runs_bytes.len() {
        return Err(Error::Corrupt("RLE dictionary run length mismatch".into()));
    }
    if claim_codes_sorted && !codes_sorted {
        return Err(Error::Corrupt(
            "RLE dictionary claimed sorted codes inaccurately".into(),
        ));
    }
    Ok((storage, expanded, codes_sorted))
}

#[allow(clippy::too_many_arguments)]
fn decode_single_unblocked_dict_entry<R: RawColumnReader + ?Sized>(
    slice: Option<&[u8]>,
    reader: &mut R,
    _total_len: usize,
    varint_start: usize,
    arena_start: usize,
    dictionary_len: usize,
    arena_len: usize,
    target_code: usize,
    scratch: &mut Vec<u8>,
) -> Result<Value> {
    let varints_len = arena_start - varint_start;
    let (start, seg_len) = with_range_cow(
        slice,
        reader,
        varint_start,
        varints_len,
        scratch,
        |varints| {
            if varints.len() == dictionary_len {
                let mut or_bits = 0u8;
                let mut start = 0usize;
                for &b in &varints[..target_code] {
                    or_bits |= b;
                    start += usize::from(b);
                }
                let mut rest = 0usize;
                for &b in &varints[target_code..] {
                    or_bits |= b;
                    rest += usize::from(b);
                }
                if or_bits >= 0x80 {
                    return Err(Error::Corrupt("truncated sorted dictionary".into()));
                }
                if start + rest != arena_len {
                    return Err(Error::Corrupt("dictionary arena length mismatch".into()));
                }
                Ok((start, usize::from(varints[target_code])))
            } else {
                let mut cur = 0usize;
                let mut vpos = 0usize;
                let mut found = (0usize, 0usize);
                for i in 0..dictionary_len {
                    let seg_len = usize::try_from(decode_varint_fast(varints, &mut vpos)?)
                        .map_err(|_| Error::Corrupt("dictionary entry overflow".into()))?;
                    if i == target_code {
                        found = (cur, seg_len);
                    }
                    cur = cur
                        .checked_add(seg_len)
                        .filter(|n| *n <= arena_len)
                        .ok_or_else(|| Error::Corrupt("dictionary arena overflow".into()))?;
                }
                if cur != arena_len || vpos != varints.len() {
                    return Err(Error::Corrupt("dictionary arena length mismatch".into()));
                }
                Ok(found)
            }
        },
    )?;
    with_range_cow(
        slice,
        reader,
        arena_start + start,
        seg_len,
        scratch,
        |entry_bytes| {
            let s = std::str::from_utf8(entry_bytes)
                .map_err(|_| Error::Corrupt("invalid UTF-8".into()))?;
            Ok(Value::Text(s.to_owned()))
        },
    )
}

#[allow(clippy::too_many_arguments)]
fn decode_single_blocked_dict_entry<R: RawColumnReader + ?Sized>(
    slice: Option<&[u8]>,
    reader: &mut R,
    _total_len: usize,
    table_start: usize,
    data_start: usize,
    total_blocks_bytes: usize,
    dictionary_len: usize,
    arena_len: usize,
    target_code: usize,
    scratch: &mut Vec<u8>,
) -> Result<Value> {
    let dict_blocks = dictionary_len.div_ceil(DICT_BLOCK_ENTRIES);
    let block_idx = target_code / DICT_BLOCK_ENTRIES;
    let local_idx = target_code % DICT_BLOCK_ENTRIES;
    let block_k = (dictionary_len - block_idx * DICT_BLOCK_ENTRIES).min(DICT_BLOCK_ENTRIES);
    let (b_start, b_end) = with_range_cow(
        slice,
        reader,
        table_start,
        dict_blocks * 4,
        scratch,
        |table_bytes| {
            let mut prev_end = 0usize;
            for (b, chunk) in table_bytes.as_chunks::<4>().0.iter().enumerate() {
                let k = (dictionary_len - b * DICT_BLOCK_ENTRIES).min(DICT_BLOCK_ENTRIES);
                let end = u32::from_le_bytes(*chunk) as usize;
                if end < prev_end + k || end > total_blocks_bytes {
                    return Err(Error::Corrupt("invalid dictionary block offset".into()));
                }
                prev_end = end;
            }
            if prev_end != total_blocks_bytes {
                return Err(Error::Corrupt("dictionary arena length mismatch".into()));
            }
            let b_start = if block_idx == 0 {
                0
            } else {
                u32::from_le_bytes(
                    table_bytes[(block_idx - 1) * 4..block_idx * 4]
                        .try_into()
                        .expect("4B block start"),
                ) as usize
            };
            let b_end = u32::from_le_bytes(
                table_bytes[block_idx * 4..(block_idx + 1) * 4]
                    .try_into()
                    .expect("4B block end"),
            ) as usize;
            Ok((b_start, b_end))
        },
    )?;
    with_range_cow(
        slice,
        reader,
        data_start + b_start,
        b_end - b_start,
        scratch,
        |block_bytes| {
            let mut bpos = 0usize;
            let mut str_sum = 0usize;
            let mut found = (0usize, 0usize);
            for i in 0..block_k {
                let seg_len = usize::try_from(decode_varint_fast(block_bytes, &mut bpos)?)
                    .map_err(|_| Error::Corrupt("dictionary entry overflow".into()))?;
                if i == local_idx {
                    found = (str_sum, seg_len);
                }
                str_sum = str_sum
                    .checked_add(seg_len)
                    .filter(|n| *n <= arena_len)
                    .ok_or_else(|| Error::Corrupt("dictionary arena overflow".into()))?;
            }
            if bpos.checked_add(str_sum) != Some(block_bytes.len()) {
                return Err(Error::Corrupt("dictionary block length mismatch".into()));
            }
            let s_start = bpos + found.0;
            let s_end = s_start + found.1;
            let s = std::str::from_utf8(&block_bytes[s_start..s_end])
                .map_err(|_| Error::Corrupt("invalid UTF-8".into()))?;
            Ok(Value::Text(s.to_owned()))
        },
    )
}

#[allow(clippy::too_many_arguments)]
fn decode_single_rle_dict<R: RawColumnReader + ?Sized>(
    slice: Option<&[u8]>,
    reader: &mut R,
    total_len: usize,
    pos: usize,
    count: usize,
    expected_rows: usize,
    valid_rank: usize,
    scratch: &mut Vec<u8>,
) -> Result<Value> {
    if count != expected_rows || count == 0 {
        return Err(Error::Corrupt(
            "invalid RLE sorted dictionary column".into(),
        ));
    }
    let hdr = read_fixed::<20, R>(slice, reader, total_len, pos)?;
    let dictionary_len = u32::from_le_bytes(hdr[..4].try_into().expect("4B dict_len")) as usize;
    let code_width = hdr[4];
    let arena_len = u32::from_le_bytes(hdr[5..9].try_into().expect("4B arena_len")) as usize;
    let rle_flags = hdr[9];
    let dict_payload_len =
        u32::from_le_bytes(hdr[10..14].try_into().expect("4B dict_len")) as usize;
    let run_count = u32::from_le_bytes(hdr[14..18].try_into().expect("4B run_count")) as usize;
    let ckpt_count = u16::from_le_bytes(hdr[18..20].try_into().expect("2B ckpt_count")) as usize;
    if dictionary_len > expected_rows
        || dictionary_len == 0
        || !matches!(code_width, 1 | 2)
        || (code_width == 1 && dictionary_len > 256)
        || (code_width == 2 && dictionary_len > 65_536)
        || arena_len > MAX_SEGMENT_BYTES
        || (rle_flags & !(CODEC_TEXT_RLE_FLAG_BLOCKED | CODEC_TEXT_RLE_FLAG_CODES_SORTED)) != 0
        || run_count == 0
        || run_count > expected_rows
        || ckpt_count != run_count.div_ceil(RLE_CHECKPOINT_STRIDE)
    {
        return Err(Error::Corrupt(
            "invalid RLE sorted dictionary header".into(),
        ));
    }
    let dict_start = pos + 20;
    let ckpt_start = dict_start
        .checked_add(dict_payload_len)
        .ok_or_else(|| Error::Corrupt("truncated RLE sorted dictionary".into()))?;
    let runs_start = ckpt_start
        .checked_add(ckpt_count * 8)
        .filter(|&r| r < total_len)
        .ok_or_else(|| Error::Corrupt("truncated RLE sorted dictionary".into()))?;
    let runs_total_len = total_len - runs_start;
    let (seg_start_row, seg_off, seg_end_off, seg_runs) = with_range_cow(
        slice,
        reader,
        ckpt_start,
        ckpt_count * 8,
        scratch,
        |ckpt_bytes| {
            let mut target_ckpt = 0usize;
            let mut prev_row = 0usize;
            let mut prev_off = 0usize;
            for (c, chunk) in ckpt_bytes.as_chunks::<8>().0.iter().enumerate() {
                let sr = u32::from_le_bytes(chunk[..4].try_into().expect("4B start_row")) as usize;
                let off = u32::from_le_bytes(chunk[4..8].try_into().expect("4B off")) as usize;
                if (c == 0 && (sr != 0 || off != 0))
                    || (c > 0 && (sr <= prev_row || off <= prev_off))
                    || sr >= expected_rows
                    || off >= runs_total_len
                {
                    return Err(Error::Corrupt("invalid RLE dictionary checkpoint".into()));
                }
                if sr <= valid_rank {
                    target_ckpt = c;
                }
                prev_row = sr;
                prev_off = off;
            }
            let c0 = &ckpt_bytes[target_ckpt * 8..(target_ckpt + 1) * 8];
            let seg_start_row = u32::from_le_bytes(c0[..4].try_into().expect("4B sr")) as usize;
            let seg_off = u32::from_le_bytes(c0[4..8].try_into().expect("4B off")) as usize;
            let seg_end_off = if target_ckpt + 1 < ckpt_count {
                let c1 = &ckpt_bytes[(target_ckpt + 1) * 8..(target_ckpt + 2) * 8];
                u32::from_le_bytes(c1[4..8].try_into().expect("4B off")) as usize
            } else {
                runs_total_len
            };
            let seg_runs =
                (run_count - target_ckpt * RLE_CHECKPOINT_STRIDE).min(RLE_CHECKPOINT_STRIDE);
            Ok((seg_start_row, seg_off, seg_end_off, seg_runs))
        },
    )?;
    let target_code = with_range_cow(
        slice,
        reader,
        runs_start + seg_off,
        seg_end_off - seg_off,
        scratch,
        |seg_bytes| {
            let mut rpos = 0usize;
            let mut row_acc = seg_start_row;
            for _ in 0..seg_runs {
                let c = if code_width == 1 {
                    let b = *seg_bytes
                        .get(rpos)
                        .ok_or_else(|| Error::Corrupt("truncated RLE dictionary runs".into()))?;
                    rpos += 1;
                    b as usize
                } else {
                    let cb = seg_bytes
                        .get(rpos..rpos + 2)
                        .ok_or_else(|| Error::Corrupt("truncated RLE dictionary runs".into()))?;
                    rpos += 2;
                    u16::from_le_bytes(cb.try_into().expect("2B run code")) as usize
                };
                if c >= dictionary_len {
                    return Err(Error::Corrupt("dictionary index out of bounds".into()));
                }
                let run_len = usize::try_from(decode_varint_fast(seg_bytes, &mut rpos)?)
                    .map_err(|_| Error::Corrupt("RLE dictionary run overflow".into()))?;
                if run_len == 0 || row_acc + run_len > expected_rows {
                    return Err(Error::Corrupt("RLE dictionary run out of bounds".into()));
                }
                if valid_rank < row_acc + run_len {
                    return Ok(c);
                }
                row_acc += run_len;
            }
            Err(Error::Corrupt(
                "RLE dictionary checkpoint span exceeded".into(),
            ))
        },
    )?;
    let blocked = (rle_flags & CODEC_TEXT_RLE_FLAG_BLOCKED) != 0;
    if blocked {
        let dict_blocks = dictionary_len.div_ceil(DICT_BLOCK_ENTRIES);
        let data_start = dict_start
            .checked_add(dict_blocks * 4)
            .filter(|&d| d <= ckpt_start)
            .ok_or_else(|| Error::Corrupt("truncated blocked dictionary".into()))?;
        let total_blocks_bytes = ckpt_start - data_start;
        decode_single_blocked_dict_entry(
            slice,
            reader,
            total_len,
            dict_start,
            data_start,
            total_blocks_bytes,
            dictionary_len,
            arena_len,
            target_code,
            scratch,
        )
    } else {
        let arena_start = ckpt_start
            .checked_sub(arena_len)
            .filter(|&a| a >= dict_start + dictionary_len)
            .ok_or_else(|| Error::Corrupt("truncated sorted dictionary".into()))?;
        decode_single_unblocked_dict_entry(
            slice,
            reader,
            total_len,
            dict_start,
            arena_start,
            dictionary_len,
            arena_len,
            target_code,
            scratch,
        )
    }
}

fn encode_block_delta_fixed(
    values: &[i64],
    bitmap: Option<&[u8]>,
    len: usize,
    count: usize,
    width: usize,
) -> Vec<u8> {
    let blocks = count.div_ceil(DELTA_BLOCK_ROWS);
    let mut payload = Vec::with_capacity(blocks * 8 + (count - blocks) * width);
    if bitmap.is_none() {
        for chunk in values.chunks(DELTA_BLOCK_ROWS) {
            let mut prev = chunk[0];
            payload.extend_from_slice(&prev.to_le_bytes());
            if width == 2 {
                for &v in &chunk[1..] {
                    payload.extend_from_slice(&((v - prev) as i16).to_le_bytes());
                    prev = v;
                }
            } else {
                for &v in &chunk[1..] {
                    payload.extend_from_slice(&((v - prev) as i32).to_le_bytes());
                    prev = v;
                }
            }
        }
    } else {
        let mut in_block = 0usize;
        let mut prev = 0i64;
        for_each_valid_bit(bitmap, len, |row| {
            let v = values[row];
            if in_block == 0 {
                payload.extend_from_slice(&v.to_le_bytes());
            } else if width == 2 {
                payload.extend_from_slice(&((v - prev) as i16).to_le_bytes());
            } else {
                payload.extend_from_slice(&((v - prev) as i32).to_le_bytes());
            }
            prev = v;
            in_block += 1;
            if in_block == DELTA_BLOCK_ROWS {
                in_block = 0;
            }
        });
    }
    payload
}

fn encode_block_delta_varint(
    values: &[i64],
    bitmap: Option<&[u8]>,
    len: usize,
    count: usize,
    max_payload_bytes: usize,
) -> Option<Vec<u8>> {
    let blocks = count.div_ceil(DELTA_BLOCK_ROWS);
    let header_len = blocks * 4;
    if header_len >= max_payload_bytes || header_len >= count * 8 {
        return None;
    }
    let mut payload =
        Vec::with_capacity(header_len + (blocks * 8 + count * 2).min(max_payload_bytes));
    payload.resize(header_len, 0);
    if bitmap.is_none() {
        for (b, chunk) in values.chunks(DELTA_BLOCK_ROWS).enumerate() {
            let mut prev = chunk[0];
            payload.extend_from_slice(&prev.to_le_bytes());
            for &v in &chunk[1..] {
                let diff = v.checked_sub(prev)?;
                put_varint(&mut payload, ((diff << 1) ^ (diff >> 63)) as u64);
                if payload.len() > max_payload_bytes {
                    return None;
                }
                prev = v;
            }
            let end = u32::try_from(payload.len() - header_len).ok()?;
            payload[b * 4..b * 4 + 4].copy_from_slice(&end.to_le_bytes());
        }
        return Some(payload);
    }
    let mut ok = true;
    let mut b = 0usize;
    let mut in_block = 0usize;
    let mut prev = 0i64;
    for_each_valid_bit(bitmap, len, |row| {
        if !ok {
            return;
        }
        let v = values[row];
        if in_block == 0 {
            payload.extend_from_slice(&v.to_le_bytes());
            if payload.len() > max_payload_bytes {
                ok = false;
                return;
            }
        } else {
            let Some(diff) = v.checked_sub(prev) else {
                ok = false;
                return;
            };
            put_varint(&mut payload, ((diff << 1) ^ (diff >> 63)) as u64);
            if payload.len() > max_payload_bytes {
                ok = false;
                return;
            }
        }
        prev = v;
        in_block += 1;
        if in_block == DELTA_BLOCK_ROWS {
            let Some(end) = u32::try_from(payload.len() - header_len).ok() else {
                ok = false;
                return;
            };
            payload[b * 4..b * 4 + 4].copy_from_slice(&end.to_le_bytes());
            b += 1;
            in_block = 0;
        }
    });
    if !ok {
        return None;
    }
    if in_block > 0 {
        let end = u32::try_from(payload.len() - header_len).ok()?;
        payload[b * 4..b * 4 + 4].copy_from_slice(&end.to_le_bytes());
    }
    Some(payload)
}

fn decode_block_delta_fixed(
    d: &mut Decoder<'_>,
    count: usize,
    rows: usize,
    bitmap: Option<&[u8]>,
    width: usize,
    overflow_msg: &'static str,
    short_msg: &'static str,
) -> Result<(Data, i64, i64)> {
    if count < 2 {
        return Err(Error::Corrupt(short_msg.into()));
    }
    let blocks = count.div_ceil(DELTA_BLOCK_ROWS);
    let payload_len = blocks * 8 + (count - blocks) * width;
    let raw = d.take(payload_len)?;
    let mut min_v = i64::MAX;
    let mut max_v = i64::MIN;
    let data = if count == rows {
        let mut values = Vec::with_capacity(rows);
        let mut pos = 0usize;
        for b in 0..blocks {
            let block_len = (count - b * DELTA_BLOCK_ROWS).min(DELTA_BLOCK_ROWS);
            let mut acc = i64::from_le_bytes(raw[pos..pos + 8].try_into().expect("8B anchor"));
            pos += 8;
            min_v = min_v.min(acc);
            max_v = max_v.max(acc);
            values.push(acc);
            let delta_bytes = (block_len - 1) * width;
            if width == 2 {
                for chunk in raw[pos..pos + delta_bytes].as_chunks::<2>().0 {
                    acc = acc
                        .checked_add(i64::from(i16::from_le_bytes(*chunk)))
                        .ok_or_else(|| Error::Corrupt(overflow_msg.into()))?;
                    min_v = min_v.min(acc);
                    max_v = max_v.max(acc);
                    values.push(acc);
                }
            } else {
                for chunk in raw[pos..pos + delta_bytes].as_chunks::<4>().0 {
                    acc = acc
                        .checked_add(i64::from(i32::from_le_bytes(*chunk)))
                        .ok_or_else(|| Error::Corrupt(overflow_msg.into()))?;
                    min_v = min_v.min(acc);
                    max_v = max_v.max(acc);
                    values.push(acc);
                }
            }
            pos += delta_bytes;
        }
        Data::Integers(values)
    } else {
        let mut values = vec![0i64; rows];
        let mut pos = 0usize;
        let mut in_block = 0usize;
        let mut acc = 0i64;
        let mut err: Option<Error> = None;
        for_each_valid_bit(bitmap, rows, |row| {
            if err.is_some() {
                return;
            }
            if in_block == 0 {
                acc = i64::from_le_bytes(raw[pos..pos + 8].try_into().expect("8B anchor"));
                pos += 8;
            } else if width == 2 {
                let d16 = i16::from_le_bytes(raw[pos..pos + 2].try_into().expect("2B delta"));
                pos += 2;
                match acc.checked_add(i64::from(d16)) {
                    Some(v) => acc = v,
                    None => {
                        err = Some(Error::Corrupt(overflow_msg.into()));
                        return;
                    }
                }
            } else {
                let d32 = i32::from_le_bytes(raw[pos..pos + 4].try_into().expect("4B delta"));
                pos += 4;
                match acc.checked_add(i64::from(d32)) {
                    Some(v) => acc = v,
                    None => {
                        err = Some(Error::Corrupt(overflow_msg.into()));
                        return;
                    }
                }
            }
            min_v = min_v.min(acc);
            max_v = max_v.max(acc);
            values[row] = acc;
            in_block += 1;
            if in_block == DELTA_BLOCK_ROWS {
                in_block = 0;
            }
        });
        if let Some(e) = err {
            return Err(e);
        }
        Data::Integers(values)
    };
    Ok((data, min_v, max_v))
}

fn decode_block_delta_varint(
    d: &mut Decoder<'_>,
    count: usize,
    rows: usize,
    bitmap: Option<&[u8]>,
    direct_dictionary: bool,
) -> Result<(Data, i64, i64, Option<i64>, bool)> {
    if count < 2 {
        return Err(Error::Corrupt(
            "block delta varint integer column too short".into(),
        ));
    }
    let blocks = count.div_ceil(DELTA_BLOCK_ROWS);
    let table_bytes = d.take(blocks * 4)?;
    let rest = d.remaining();
    let mut ends = Vec::with_capacity(blocks);
    let mut prev_end = 0usize;
    for chunk in table_bytes.as_chunks::<4>().0 {
        let end = u32::from_le_bytes(*chunk) as usize;
        if end < prev_end + 8 || end > rest.len() {
            return Err(Error::Corrupt(
                "invalid block delta varint block offset".into(),
            ));
        }
        ends.push(end);
        prev_end = end;
    }
    let data_bytes = d.take(prev_end)?;
    let mut values = vec![0i64; rows];
    let mut min_v = i64::MAX;
    let mut max_v = i64::MIN;
    let mut seq_step: Option<i64> = None;
    let mut is_seq = direct_dictionary && count == rows && rows >= 1;
    let mut prev_global: Option<i64> = None;

    let mut update_stats = |v: i64| {
        if v < min_v {
            min_v = v;
        }
        if v > max_v {
            max_v = v;
        }
        if is_seq {
            if let Some(p) = prev_global {
                if let Some(diff) = v.checked_sub(p) {
                    match seq_step {
                        None => seq_step = Some(diff),
                        Some(step) if diff != step => is_seq = false,
                        _ => {}
                    }
                } else {
                    is_seq = false;
                }
            }
            prev_global = Some(v);
        }
    };

    if count == rows {
        let mut out_idx = 0usize;
        let mut start = 0usize;
        for (b, &end) in ends.iter().enumerate() {
            let block_len = (count - b * DELTA_BLOCK_ROWS).min(DELTA_BLOCK_ROWS);
            let block_slice = &data_bytes[start..end];
            let mut acc = i64::from_le_bytes(block_slice[..8].try_into().expect("8B anchor"));
            let mut pos = 8usize;
            update_stats(acc);
            values[out_idx] = acc;
            out_idx += 1;
            for _ in 1..block_len {
                let raw = decode_varint_fast(block_slice, &mut pos)?;
                let diff = ((raw >> 1) as i64) ^ -((raw & 1) as i64);
                acc = acc
                    .checked_add(diff)
                    .ok_or_else(|| Error::Corrupt("block delta varint overflow".into()))?;
                update_stats(acc);
                values[out_idx] = acc;
                out_idx += 1;
            }
            if pos != block_slice.len() {
                return Err(Error::Corrupt(
                    "block delta varint block length mismatch".into(),
                ));
            }
            start = end;
        }
    } else {
        let mut b = 0usize;
        let mut in_block = 0usize;
        let mut block_start = 0usize;
        let mut block_slice: &[u8] = &[];
        let mut pos = 0usize;
        let mut acc = 0i64;
        let mut err: Option<Error> = None;
        for_each_valid_bit(bitmap, rows, |row| {
            if err.is_some() {
                return;
            }
            if in_block == 0 {
                let end = ends[b];
                block_slice = &data_bytes[block_start..end];
                block_start = end;
                acc = i64::from_le_bytes(block_slice[..8].try_into().expect("8B anchor"));
                pos = 8;
            } else {
                let raw = match decode_varint_fast(block_slice, &mut pos) {
                    Ok(v) => v,
                    Err(e) => {
                        err = Some(e);
                        return;
                    }
                };
                let diff = ((raw >> 1) as i64) ^ -((raw & 1) as i64);
                match acc.checked_add(diff) {
                    Some(v) => acc = v,
                    None => {
                        err = Some(Error::Corrupt("block delta varint overflow".into()));
                        return;
                    }
                }
            }
            update_stats(acc);
            values[row] = acc;
            in_block += 1;
            let expected_block_len = (count - b * DELTA_BLOCK_ROWS).min(DELTA_BLOCK_ROWS);
            if in_block == expected_block_len {
                if pos != block_slice.len() {
                    err = Some(Error::Corrupt(
                        "block delta varint block length mismatch".into(),
                    ));
                    return;
                }
                b += 1;
                in_block = 0;
            }
        });
        if let Some(e) = err {
            return Err(e);
        }
    }
    Ok((Data::Integers(values), min_v, max_v, seq_step, is_seq))
}

#[allow(clippy::too_many_arguments)]
fn decode_single_block_delta_fixed<R: RawColumnReader + ?Sized>(
    slice: Option<&[u8]>,
    reader: &mut R,
    total_len: usize,
    pos: usize,
    count: usize,
    valid_rank: usize,
    width: usize,
    short_msg: &'static str,
    overflow_msg: &'static str,
    scratch: &mut Vec<u8>,
) -> Result<Value> {
    if count < 2 {
        return Err(Error::Corrupt(short_msg.into()));
    }
    let blocks = count.div_ceil(DELTA_BLOCK_ROWS);
    if total_len != pos + blocks * 8 + (count - blocks) * width {
        return Err(Error::Corrupt("block delta integer length mismatch".into()));
    }
    let block_idx = valid_rank / DELTA_BLOCK_ROWS;
    let local_idx = valid_rank % DELTA_BLOCK_ROWS;
    let block_offset = pos + block_idx * (8 + (DELTA_BLOCK_ROWS - 1) * width);
    with_range_cow(
        slice,
        reader,
        block_offset,
        8 + local_idx * width,
        scratch,
        |raw| {
            let mut acc = i64::from_le_bytes(raw[..8].try_into().expect("8B anchor"));
            if width == 2 {
                for chunk in raw[8..].as_chunks::<2>().0 {
                    acc = acc
                        .checked_add(i64::from(i16::from_le_bytes(*chunk)))
                        .ok_or_else(|| Error::Corrupt(overflow_msg.into()))?;
                }
            } else {
                for chunk in raw[8..].as_chunks::<4>().0 {
                    acc = acc
                        .checked_add(i64::from(i32::from_le_bytes(*chunk)))
                        .ok_or_else(|| Error::Corrupt(overflow_msg.into()))?;
                }
            }
            Ok(Value::Integer(acc))
        },
    )
}

#[inline]
fn with_range_cow<R: RawColumnReader + ?Sized, T>(
    slice: Option<&[u8]>,
    reader: &mut R,
    offset: usize,
    len: usize,
    scratch: &mut Vec<u8>,
    f: impl FnOnce(&[u8]) -> Result<T>,
) -> Result<T> {
    if let Some(bytes) = slice {
        let sub = bytes
            .get(offset..offset + len)
            .ok_or_else(|| Error::Corrupt("truncated encoded value".into()))?;
        f(sub)
    } else {
        reader.with_range(offset, len, scratch, f)
    }
}

#[inline]
fn read_fixed<const N: usize, R: RawColumnReader + ?Sized>(
    slice: Option<&[u8]>,
    reader: &mut R,
    total_len: usize,
    offset: usize,
) -> Result<[u8; N]> {
    let mut buf = [0u8; N];
    if let Some(bytes) = slice {
        let sub = bytes
            .get(offset..offset + N)
            .ok_or_else(|| Error::Corrupt("truncated encoded value".into()))?;
        buf.copy_from_slice(sub);
    } else {
        if offset.checked_add(N).is_none_or(|end| end > total_len) {
            return Err(Error::Corrupt("truncated encoded value".into()));
        }
        reader.read_range(offset, &mut buf)?;
    }
    Ok(buf)
}

#[inline]
fn read_range_cow<'a, R: RawColumnReader + ?Sized>(
    slice: Option<&'a [u8]>,
    reader: &mut R,
    offset: usize,
    len: usize,
    scratch: &'a mut Vec<u8>,
) -> Result<&'a [u8]> {
    if let Some(bytes) = slice {
        bytes
            .get(offset..offset + len)
            .ok_or_else(|| Error::Corrupt("truncated encoded value".into()))
    } else {
        if offset
            .checked_add(len)
            .is_none_or(|end| end > total_len_guard(reader))
        {
            return Err(Error::Corrupt("truncated encoded value".into()));
        }
        scratch.resize(len, 0);
        reader.read_range(offset, scratch)?;
        Ok(scratch.as_slice())
    }
}

#[inline]
fn total_len_guard<R: RawColumnReader + ?Sized>(reader: &R) -> usize {
    reader.len()
}

#[derive(Clone, Copy, Default)]
struct FastStrBuildHasher;
struct FastStrHasher(u64);
impl std::hash::BuildHasher for FastStrBuildHasher {
    type Hasher = FastStrHasher;
    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FastStrHasher(0xcbf2_9ce4_8422_2325)
    }
}
impl std::hash::Hasher for FastStrHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut h = self.0;
        for &b in bytes {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x1000_0000_01b3);
        }
        self.0 = h;
    }
}

#[inline(always)]
fn decode_varint_fast(buf: &[u8], pos: &mut usize) -> Result<u64> {
    let p = *pos;
    if p + 10 <= buf.len() {
        let b0 = buf[p];
        if b0 < 0x80 {
            *pos = p + 1;
            return Ok(u64::from(b0));
        }
        let b1 = buf[p + 1];
        if b1 < 0x80 {
            if b1 == 0 {
                return Err(Error::Corrupt("noncanonical varint".into()));
            }
            *pos = p + 2;
            return Ok(u64::from(b0 & 0x7f) | (u64::from(b1) << 7));
        }
        let b2 = buf[p + 2];
        if b2 < 0x80 {
            if b2 == 0 {
                return Err(Error::Corrupt("noncanonical varint".into()));
            }
            *pos = p + 3;
            return Ok(u64::from(b0 & 0x7f) | (u64::from(b1 & 0x7f) << 7) | (u64::from(b2) << 14));
        }
        let b3 = buf[p + 3];
        if b3 < 0x80 {
            if b3 == 0 {
                return Err(Error::Corrupt("noncanonical varint".into()));
            }
            *pos = p + 4;
            return Ok(u64::from(b0 & 0x7f)
                | (u64::from(b1 & 0x7f) << 7)
                | (u64::from(b2 & 0x7f) << 14)
                | (u64::from(b3) << 21));
        }
    }
    decode_varint_slice(buf, pos)
}

#[inline]
fn decode_varint_slice(buf: &[u8], pos: &mut usize) -> Result<u64> {
    let p = *pos;
    let first = *buf
        .get(p)
        .ok_or_else(|| Error::Corrupt("truncated encoded value".into()))?;
    if first < 0x80 {
        *pos = p + 1;
        return Ok(u64::from(first));
    }
    let mut value = u64::from(first & 0x7f);
    for index in 1..10usize {
        let byte = *buf
            .get(p + index)
            .ok_or_else(|| Error::Corrupt("truncated encoded value".into()))?;
        if index == 9 && byte > 1 {
            return Err(Error::Corrupt("varint overflow".into()));
        }
        value |= u64::from(byte & 0x7f) << (index * 7);
        if byte & 0x80 == 0 {
            if byte == 0 {
                return Err(Error::Corrupt("noncanonical varint".into()));
            }
            *pos = p + index + 1;
            return Ok(value);
        }
    }
    Err(Error::Corrupt("unterminated varint".into()))
}

fn put_varint(bytes: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        bytes.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}
fn read_varint(d: &mut Decoder<'_>) -> Result<u64> {
    let mut value = 0u64;
    for index in 0..10 {
        let byte = d.u8()?;
        if index == 9 && byte > 1 {
            return Err(Error::Corrupt("varint overflow".into()));
        }
        value |= u64::from(byte & 0x7f) << (index * 7);
        if byte & 0x80 == 0 {
            if index > 0 && byte == 0 {
                return Err(Error::Corrupt("noncanonical varint".into()));
            }
            return Ok(value);
        }
    }
    Err(Error::Corrupt("unterminated varint".into()))
}

/// Bounded ROW1-to-column decoder. Does not retain borrowed record slices or
/// allocate intermediate Value/record arrays. A failed builder cannot finish.
pub struct RowBatchBuilder {
    columns: Vec<ColumnVector>,
    validity_builders: Vec<Vec<u8>>,
    nullable: Vec<bool>,
    capacity: usize,
    rows: usize,
    expanded: usize,
    empty_text: Arc<str>,
    text_intern: Vec<std::collections::HashMap<Arc<str>, u32>>,
    last_text_code: Vec<Option<u32>>,
    failed: bool,
    retained: Vec<bool>,
}
impl RowBatchBuilder {
    pub fn new(types: &[DataType], nullable: &[bool], capacity: usize) -> Result<Self> {
        Self::new_with_cap(types, nullable, capacity, MAX_BATCH_ROWS)
    }
    pub fn new_analytics(types: &[DataType], nullable: &[bool], capacity: usize) -> Result<Self> {
        Self::new_with_cap(types, nullable, capacity, MAX_ANALYTICS_SEGMENT_ROWS)
    }
    fn new_with_cap(
        types: &[DataType],
        nullable: &[bool],
        capacity: usize,
        max_capacity: usize,
    ) -> Result<Self> {
        if types.is_empty()
            || types.len() > 256
            || nullable.len() != types.len()
            || capacity > max_capacity
        {
            return Err(Error::Invalid("encoded row batch dimensions".into()));
        }
        let columns = types
            .iter()
            .map(|ty| ColumnVector {
                backing: None,
                validated_encoding: None,
                data: match ty {
                    DataType::Integer => Data::Integers(Vec::with_capacity(capacity)),
                    DataType::Boolean => Data::Booleans(Vec::with_capacity(capacity)),
                    DataType::Float => Data::Floats(Vec::with_capacity(capacity)),
                    DataType::Text => Data::Text(Vec::with_capacity(capacity)),
                    DataType::Blob => Data::Blobs(Vec::with_capacity(capacity)),
                },
                validity: Validity::AllValid,
                len: 0,
                dictionary: (*ty == DataType::Text)
                    .then(|| (Vec::new(), Vec::with_capacity(capacity))),
                bounds: OnceLock::new(),
            })
            .collect();
        let validity_builders = (0..types.len())
            .map(|_| vec![0; capacity.div_ceil(8)])
            .collect();
        Ok(Self {
            columns,
            validity_builders,
            nullable: nullable.to_vec(),
            capacity,
            rows: 0,
            expanded: 0,
            empty_text: Arc::from(""),
            text_intern: (0..types.len())
                .map(|_| std::collections::HashMap::new())
                .collect(),
            last_text_code: vec![None; types.len()],
            failed: false,
            retained: vec![true; types.len()],
        })
    }
    /// Validate every encoded field, retaining only the requested vectors.
    /// Unrequested columns are represented by typed NULL vectors. This sparse
    /// input is for a bound execution plan, not a canonical persisted row copy.
    pub fn new_sparse(
        types: &[DataType],
        nullable: &[bool],
        capacity: usize,
        retained: &[bool],
    ) -> Result<Self> {
        if retained.len() != types.len() {
            return Err(Error::Invalid("sparse row batch dimensions".into()));
        }
        let mut builder = Self::new(types, nullable, capacity)?;
        builder.retained.copy_from_slice(retained);
        Ok(builder)
    }
    pub fn push_record(&mut self, bytes: &[u8]) -> Result<()> {
        if self.failed {
            return Err(Error::Invalid(
                "encoded row builder previously failed".into(),
            ));
        }
        let result = self.push_inner(bytes);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn push_inner(&mut self, bytes: &[u8]) -> Result<()> {
        if self.rows == self.capacity {
            return Err(Error::Invalid("encoded row batch is full".into()));
        }
        let mut decoder = Decoder::new(bytes);
        if decoder.take(4)? != b"ROW1" || usize::from(decoder.u16()?) != self.columns.len() {
            return Err(Error::Corrupt(
                "record magic or schema width mismatch".into(),
            ));
        }
        for (column_index, (column, nullable)) in
            self.columns.iter_mut().zip(&self.nullable).enumerate()
        {
            let tag = decoder.u8()?;
            let present = tag != 0;
            if present && tag != column.data_type() as u8 || !present && !nullable {
                return Err(Error::Corrupt(
                    "record type or NOT NULL schema mismatch".into(),
                ));
            }
            let charge = |total: &mut usize, bytes| -> Result<()> {
                *total = total
                    .checked_add(bytes)
                    .filter(|n| *n <= MAX_SEGMENT_BYTES)
                    .ok_or_else(|| Error::Corrupt("expanded row batch exceeds 16 MiB".into()))?;
                Ok(())
            };
            if !self.retained[column_index] {
                if present {
                    match column.data_type() {
                        DataType::Integer | DataType::Float => {
                            decoder.take(8)?;
                            charge(&mut self.expanded, 8)?;
                        }
                        DataType::Boolean => {
                            if decoder.u8()? > 1 {
                                return Err(Error::Corrupt("invalid boolean".into()));
                            }
                            charge(&mut self.expanded, 1)?;
                        }
                        DataType::Text | DataType::Blob => {
                            let raw = decoder.bytes()?;
                            charge(&mut self.expanded, raw.len())?;
                            if column.data_type() == DataType::Text {
                                std::str::from_utf8(raw)
                                    .map_err(|_| Error::Corrupt("invalid UTF-8".into()))?;
                            }
                        }
                    }
                }
                continue;
            }
            match &mut column.data {
                Data::Integers(values) => {
                    let value = if present {
                        charge(&mut self.expanded, 8)?;
                        i64::from_le_bytes(decoder.take(8)?.try_into().expect("checked length"))
                    } else {
                        0
                    };
                    values.push(value);
                }
                Data::Booleans(values) => {
                    let value = if present {
                        charge(&mut self.expanded, 1)?;
                        match decoder.u8()? {
                            0 => false,
                            1 => true,
                            _ => return Err(Error::Corrupt("invalid boolean".into())),
                        }
                    } else {
                        false
                    };
                    values.push(value);
                }
                Data::Floats(values) => {
                    let value = if present {
                        charge(&mut self.expanded, 8)?;
                        f64::from_le_bytes(decoder.take(8)?.try_into().expect("checked length"))
                    } else {
                        0.0
                    };
                    values.push(value);
                }
                Data::Text(values) => {
                    let value = if present {
                        let raw = decoder.bytes()?;
                        charge(&mut self.expanded, raw.len())?;
                        let text = std::str::from_utf8(raw)
                            .map_err(|_| Error::Corrupt("invalid UTF-8".into()))?;
                        let (dictionary, codes) =
                            column.dictionary.as_mut().expect("text dictionary");
                        let recent = self.last_text_code[column_index]
                            .filter(|code| dictionary[*code as usize].as_ref() == text);
                        let (value, code) = if let Some(code) = recent {
                            (dictionary[code as usize].clone(), code)
                        } else if let Some((shared, code)) =
                            self.text_intern[column_index].get_key_value(text)
                        {
                            (shared.clone(), *code)
                        } else {
                            let value: Arc<str> = Arc::from(text);
                            let code = dictionary.len() as u32;
                            dictionary.push(value.clone());
                            self.text_intern[column_index].insert(value.clone(), code);
                            (value, code)
                        };
                        self.last_text_code[column_index] = Some(code);
                        codes.push(code);
                        value
                    } else {
                        column
                            .dictionary
                            .as_mut()
                            .expect("text dictionary")
                            .1
                            .push(0);
                        self.empty_text.clone()
                    };
                    values.push(value);
                }
                Data::Blobs(values) => {
                    let value = if present {
                        let raw = decoder.bytes()?;
                        charge(&mut self.expanded, raw.len())?;
                        raw.to_vec()
                    } else {
                        Vec::new()
                    };
                    values.push(value);
                }
            }
            if present {
                self.validity_builders[column_index][self.rows / 8] |= 1 << (self.rows % 8);
            }
        }
        decoder.finish()?;
        self.rows += 1;
        Ok(())
    }
    #[inline]
    pub fn len(&self) -> usize {
        self.rows
    }
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }
    #[inline]
    pub fn expanded_bytes(&self) -> usize {
        self.expanded
    }
    fn finish_sparse_columns(&mut self) {
        for (i, column) in self.columns.iter_mut().enumerate() {
            if self.retained[i] {
                continue;
            }
            match &mut column.data {
                Data::Integers(v) => v.resize(self.rows, 0),
                Data::Booleans(v) => v.resize(self.rows, false),
                Data::Floats(v) => v.resize(self.rows, 0.0),
                Data::Text(v) => v.resize(self.rows, self.empty_text.clone()),
                Data::Blobs(v) => v.resize_with(self.rows, Vec::new),
            }
            if let Some((_, codes)) = &mut column.dictionary {
                codes.resize(self.rows, 0);
            }
        }
    }
    /// Visit one complete batch, then reuse its owned buffers. Failure poisons
    /// the builder, including a panic caught by the caller.
    pub fn with_batch<R>(&mut self, visitor: impl FnOnce(&ColumnBatch) -> Result<R>) -> Result<R> {
        if self.failed {
            return Err(Error::Invalid(
                "cannot finish failed encoded row builder".into(),
            ));
        }
        self.failed = true;
        self.finish_sparse_columns();
        let nbytes = self.rows.div_ceil(8);
        for (i, column) in self.columns.iter_mut().enumerate() {
            column.len = self.rows;
            let bits = &self.validity_builders[i][..nbytes];
            column.validity = if is_all_valid_bytes(bits, self.rows) {
                Validity::AllValid
            } else {
                Validity::Bitmap(Arc::from(bits))
            };
        }
        let batch = ColumnBatch {
            columns: std::mem::take(&mut self.columns),
            rows: self.rows,
            payload_bytes: self.expanded,
        };
        let result = visitor(&batch);
        self.columns = batch.columns;
        let result = result?;
        for (i, column) in self.columns.iter_mut().enumerate() {
            match &mut column.data {
                Data::Integers(v) => v.clear(),
                Data::Booleans(v) => v.clear(),
                Data::Floats(v) => v.clear(),
                Data::Text(v) => v.clear(),
                Data::Blobs(v) => v.clear(),
            }
            column.len = 0;
            column.validity = Validity::AllValid;
            self.validity_builders[i].fill(0);
            column.validated_encoding = None;
            column.bounds = OnceLock::new();
            if let Some((values, codes)) = &mut column.dictionary {
                values.clear();
                codes.clear();
            }
        }
        for intern in &mut self.text_intern {
            intern.clear();
        }
        self.last_text_code.fill(None);
        self.rows = 0;
        self.expanded = 0;
        self.failed = false;
        Ok(result)
    }
    pub fn finish(mut self) -> Result<ColumnBatch> {
        if self.failed {
            return Err(Error::Invalid(
                "cannot finish failed encoded row builder".into(),
            ));
        }
        self.finish_sparse_columns();
        let nbytes = self.rows.div_ceil(8);
        for (i, column) in self.columns.iter_mut().enumerate() {
            column.len = self.rows;
            let bits = &self.validity_builders[i][..nbytes];
            column.validity = if is_all_valid_bytes(bits, self.rows) {
                Validity::AllValid
            } else {
                Validity::Bitmap(Arc::from(bits))
            };
        }
        Ok(ColumnBatch {
            columns: self.columns,
            rows: self.rows,
            payload_bytes: self.expanded,
        })
    }
}

#[inline]
fn fast_hash_str_bytes(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    let (chunks, rem) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let w = u64::from_le_bytes(*chunk);
        h = (h ^ w).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
    let mut tail = 0u64;
    for (i, &b) in rem.iter().enumerate() {
        tail |= u64::from(b) << (i * 8);
    }
    if !rem.is_empty() {
        h = (h ^ tail).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
    h ^ (h >> 32)
}

enum StagedColData {
    Integers(Vec<i64>),
    Booleans(Vec<bool>),
    Floats(Vec<f64>),
    Text {
        arena: String,
        offsets: Vec<u32>,
        codes: Vec<u32>,
        table: Vec<u32>,
        last_code: Option<u32>,
        payload_bytes: usize,
    },
    Blobs(Vec<Vec<u8>>),
}

impl StagedColData {
    fn intern_text(
        arena: &mut String,
        offsets: &mut Vec<u32>,
        codes: &mut Vec<u32>,
        table: &mut Vec<u32>,
        last_code: &mut Option<u32>,
        payload_bytes: &mut usize,
        s: &str,
    ) -> Result<()> {
        if let Some(code) = *last_code {
            let idx = code as usize;
            if &arena[offsets[idx] as usize..offsets[idx + 1] as usize] == s {
                codes.push(code);
                *payload_bytes += s.len();
                return Ok(());
            }
        }
        let dict_len = offsets.len() - 1;
        let mask = table.len() - 1;
        let hash = fast_hash_str_bytes(s.as_bytes()) as usize;
        let mut slot_pos = hash & mask;
        loop {
            let entry = table[slot_pos];
            if entry == 0 {
                break;
            }
            let idx = (entry - 1) as usize;
            if &arena[offsets[idx] as usize..offsets[idx + 1] as usize] == s {
                let code = idx as u32;
                *last_code = Some(code);
                codes.push(code);
                *payload_bytes += s.len();
                return Ok(());
            }
            slot_pos = (slot_pos + 1) & mask;
        }
        if dict_len >= usize::from(u16::MAX) {
            return Err(Error::Invalid(
                "text dictionary exceeds u16 capacity".into(),
            ));
        }
        if (dict_len + 1) * 2 > table.len() {
            let new_cap = table.len() * 2;
            let mut new_table = vec![0u32; new_cap];
            let new_mask = new_cap - 1;
            for i in 0..dict_len {
                let h = fast_hash_str_bytes(
                    &arena.as_bytes()[offsets[i] as usize..offsets[i + 1] as usize],
                ) as usize;
                let mut pos = h & new_mask;
                while new_table[pos] != 0 {
                    pos = (pos + 1) & new_mask;
                }
                new_table[pos] = (i as u32) + 1;
            }
            *table = new_table;
            slot_pos = hash & new_mask;
            while table[slot_pos] != 0 {
                slot_pos = (slot_pos + 1) & new_mask;
            }
        }
        let new_code = dict_len as u32;
        arena.push_str(s);
        let new_end = u32::try_from(arena.len())
            .map_err(|_| Error::Invalid("text dictionary exceeds u32".into()))?;
        offsets.push(new_end);
        table[slot_pos] = new_code + 1;
        *last_code = Some(new_code);
        codes.push(new_code);
        *payload_bytes += s.len();
        Ok(())
    }

    #[inline]
    fn data_type(&self) -> DataType {
        match self {
            Self::Integers(_) => DataType::Integer,
            Self::Booleans(_) => DataType::Boolean,
            Self::Floats(_) => DataType::Float,
            Self::Text { .. } => DataType::Text,
            Self::Blobs(_) => DataType::Blob,
        }
    }
}

/// Columnar staging buffer for direct transaction-level analytics accumulation
/// without intermediate ROW1/heap/BTree materialization.
pub struct AnalyticsColumnStager {
    cols: Vec<StagedColData>,
    validity_builders: Vec<Option<Vec<u8>>>,
    nullable: Vec<bool>,
    capacity: usize,
    rows: usize,
    expanded: usize,
}

impl AnalyticsColumnStager {
    pub fn new(types: &[DataType], nullable: &[bool], capacity: usize) -> Result<Self> {
        Self::new_with_initial(types, nullable, capacity, capacity)
    }

    pub fn new_with_initial(
        types: &[DataType],
        nullable: &[bool],
        max_capacity: usize,
        initial_capacity: usize,
    ) -> Result<Self> {
        if types.is_empty()
            || types.len() > 256
            || nullable.len() != types.len()
            || max_capacity > MAX_ANALYTICS_SEGMENT_ROWS
        {
            return Err(Error::Invalid("analytics column stager dimensions".into()));
        }
        let prealloc = initial_capacity.min(max_capacity);
        let cols = types
            .iter()
            .map(|ty| match ty {
                DataType::Integer => StagedColData::Integers(Vec::with_capacity(prealloc)),
                DataType::Boolean => StagedColData::Booleans(Vec::with_capacity(prealloc)),
                DataType::Float => StagedColData::Floats(Vec::with_capacity(prealloc)),
                DataType::Text => StagedColData::Text {
                    arena: String::with_capacity(1024),
                    offsets: vec![0],
                    codes: Vec::with_capacity(prealloc),
                    table: vec![0; 64],
                    last_code: None,
                    payload_bytes: 0,
                },
                DataType::Blob => StagedColData::Blobs(Vec::with_capacity(prealloc)),
            })
            .collect();
        let validity_builders = nullable
            .iter()
            .map(|&is_null| is_null.then(|| vec![0u8; max_capacity.div_ceil(8)]))
            .collect();
        Ok(Self {
            cols,
            validity_builders,
            nullable: nullable.to_vec(),
            capacity: max_capacity,
            rows: 0,
            expanded: 0,
        })
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.rows
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    #[inline]
    pub fn expanded_bytes(&self) -> usize {
        self.expanded
    }

    #[inline]
    pub fn pk_slice(&self, pk_col: usize) -> Result<&[i64]> {
        match self.cols.get(pk_col) {
            Some(StagedColData::Integers(values)) => Ok(values.as_slice()),
            _ => Err(Error::Corrupt("primary key column is not integer".into())),
        }
    }

    pub fn push_record_values(&mut self, row: &[RecordValue<'_>]) -> Result<()> {
        if row.len() != self.cols.len() {
            return Err(Error::Invalid("INSERT value count".into()));
        }
        if self.rows >= self.capacity {
            return Err(Error::Invalid("analytics column stager is full".into()));
        }
        let prev_rows = self.rows;
        let prev_expanded = self.expanded;
        if let Err(err) = self.push_row_unchecked(row) {
            self.truncate(prev_rows, prev_expanded);
            return Err(err);
        }
        Ok(())
    }

    fn push_row_unchecked(&mut self, row: &[RecordValue<'_>]) -> Result<()> {
        let row_idx = self.rows;
        let charge = |total: &mut usize, bytes: usize| -> Result<()> {
            *total = total
                .checked_add(bytes)
                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                .ok_or_else(|| Error::Invalid("expanded row batch exceeds 16 MiB".into()))?;
            Ok(())
        };
        for (col_idx, (col, &val)) in self.cols.iter_mut().zip(row.iter()).enumerate() {
            let nullable = self.nullable[col_idx];
            match (col, val) {
                (col, RecordValue::Null) => {
                    if !nullable {
                        return Err(Error::Invalid("NULL value for NOT NULL column".into()));
                    }
                    match col {
                        StagedColData::Integers(v) => v.push(0),
                        StagedColData::Booleans(v) => v.push(false),
                        StagedColData::Floats(v) => v.push(0.0),
                        StagedColData::Text { codes, .. } => codes.push(0),
                        StagedColData::Blobs(v) => v.push(Vec::new()),
                    }
                    continue;
                }
                (StagedColData::Integers(v), RecordValue::Integer(n)) => {
                    charge(&mut self.expanded, 8)?;
                    v.push(n);
                }
                (StagedColData::Booleans(v), RecordValue::Boolean(b)) => {
                    charge(&mut self.expanded, 1)?;
                    v.push(b);
                }
                (StagedColData::Floats(v), RecordValue::Float(f)) => {
                    charge(&mut self.expanded, 8)?;
                    v.push(f);
                }
                (
                    StagedColData::Text {
                        arena,
                        offsets,
                        codes,
                        table,
                        last_code,
                        payload_bytes,
                    },
                    RecordValue::Text(s),
                ) => {
                    charge(&mut self.expanded, s.len())?;
                    StagedColData::intern_text(
                        arena,
                        offsets,
                        codes,
                        table,
                        last_code,
                        payload_bytes,
                        s,
                    )?;
                }
                (StagedColData::Blobs(v), RecordValue::Blob(b)) => {
                    charge(&mut self.expanded, b.len())?;
                    v.push(b.to_vec());
                }
                (col, _) => {
                    return Err(Error::Invalid(format!(
                        "column {} type mismatch ({:?})",
                        col_idx,
                        col.data_type()
                    )));
                }
            }
            if let Some(bits) = &mut self.validity_builders[col_idx] {
                if row_idx / 8 >= bits.len() {
                    bits.resize(row_idx / 8 + 1, 0);
                }
                bits[row_idx / 8] |= 1 << (row_idx % 8);
            }
        }
        self.rows += 1;
        Ok(())
    }

    pub fn truncate(&mut self, target_rows: usize, target_expanded: usize) {
        if target_rows >= self.rows {
            return;
        }
        for (col_idx, col) in self.cols.iter_mut().enumerate() {
            if let Some(bits) = &mut self.validity_builders[col_idx] {
                let tail_byte = target_rows / 8;
                if tail_byte < bits.len() {
                    let keep_bits = target_rows % 8;
                    if keep_bits == 0 {
                        bits[tail_byte..].fill(0);
                    } else {
                        bits[tail_byte] &= (1u8 << keep_bits) - 1;
                        if tail_byte + 1 < bits.len() {
                            bits[tail_byte + 1..].fill(0);
                        }
                    }
                }
            }
            match col {
                StagedColData::Integers(v) => v.truncate(target_rows),
                StagedColData::Booleans(v) => v.truncate(target_rows),
                StagedColData::Floats(v) => v.truncate(target_rows),
                StagedColData::Blobs(v) => v.truncate(target_rows),
                StagedColData::Text {
                    arena,
                    offsets,
                    codes,
                    table,
                    last_code,
                    payload_bytes,
                } => {
                    codes.truncate(target_rows);
                    *last_code = None;
                    let bits = self.validity_builders[col_idx].as_deref();
                    let mut used_limit = 0usize;
                    let mut bytes = 0usize;
                    for (r, &c) in codes.iter().enumerate() {
                        let valid = bits.is_none_or(|b| (b[r / 8] >> (r % 8)) & 1 != 0);
                        if valid {
                            let idx = c as usize;
                            used_limit = used_limit.max(idx + 1);
                            bytes += (offsets[idx + 1] - offsets[idx]) as usize;
                        }
                    }
                    *payload_bytes = bytes;
                    if used_limit < offsets.len() - 1 {
                        arena.truncate(offsets[used_limit] as usize);
                        offsets.truncate(used_limit + 1);
                        table.fill(0);
                        let mask = table.len() - 1;
                        for i in 0..used_limit {
                            let h = fast_hash_str_bytes(
                                &arena.as_bytes()[offsets[i] as usize..offsets[i + 1] as usize],
                            ) as usize;
                            let mut pos = h & mask;
                            while table[pos] != 0 {
                                pos = (pos + 1) & mask;
                            }
                            table[pos] = (i as u32) + 1;
                        }
                    }
                }
            }
        }
        self.rows = target_rows;
        self.expanded = target_expanded;
    }

    #[inline]
    fn is_valid_cell(&self, col: usize, row: usize) -> bool {
        self.validity_builders[col]
            .as_deref()
            .is_none_or(|bits| (bits[row / 8] >> (row % 8)) & 1 != 0)
    }

    fn compare_cell(&self, col: usize, a: usize, b: usize) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        let va = self.is_valid_cell(col, a);
        let vb = self.is_valid_cell(col, b);
        match (va, vb) {
            (false, false) => return Ordering::Equal,
            (false, true) => return Ordering::Less,
            (true, false) => return Ordering::Greater,
            (true, true) => {}
        }
        match &self.cols[col] {
            StagedColData::Integers(v) => v[a].cmp(&v[b]),
            StagedColData::Booleans(v) => v[a].cmp(&v[b]),
            StagedColData::Floats(v) => v[a].total_cmp(&v[b]),
            StagedColData::Text {
                arena,
                offsets,
                codes,
                ..
            } => {
                let ca = codes[a] as usize;
                let cb = codes[b] as usize;
                let sa = &arena[offsets[ca] as usize..offsets[ca + 1] as usize];
                let sb = &arena[offsets[cb] as usize..offsets[cb + 1] as usize];
                sa.cmp(sb)
            }
            StagedColData::Blobs(v) => v[a].cmp(&v[b]),
        }
    }

    fn compare_rows(
        &self,
        a: usize,
        b: usize,
        cluster_cols: &[usize],
        pk_col: usize,
    ) -> std::cmp::Ordering {
        for &col in cluster_cols {
            let ord = self.compare_cell(col, a, b);
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        self.compare_cell(pk_col, a, b)
    }

    pub fn is_sorted_by_cols(&self, cluster_cols: &[usize], pk_col: usize) -> bool {
        if self.rows < 2 {
            return true;
        }
        if let [c0] = cluster_cols
            && self.validity_builders[*c0].is_none()
            && self.validity_builders[pk_col].is_none()
            && let (StagedColData::Integers(k0), StagedColData::Integers(pks)) =
                (&self.cols[*c0], &self.cols[pk_col])
        {
            return (0..self.rows - 1).all(|i| (k0[i], pks[i]) <= (k0[i + 1], pks[i + 1]));
        }
        if cluster_cols.is_empty()
            && self.validity_builders[pk_col].is_none()
            && let StagedColData::Integers(pks) = &self.cols[pk_col]
        {
            return pks.windows(2).all(|w| w[0] <= w[1]);
        }
        (0..self.rows - 1).all(|i| {
            self.compare_rows(i, i + 1, cluster_cols, pk_col) != std::cmp::Ordering::Greater
        })
    }

    pub fn sort_by_cols(&mut self, cluster_cols: &[usize], pk_col: usize) {
        if self.rows < 2 || self.is_sorted_by_cols(cluster_cols, pk_col) {
            return;
        }
        let mut order: Vec<usize> = (0..self.rows).collect();
        order.sort_by(|&a, &b| self.compare_rows(a, b, cluster_cols, pk_col));
        for (col_idx, col) in self.cols.iter_mut().enumerate() {
            if let Some(bits) = &mut self.validity_builders[col_idx] {
                let mut new_bits = vec![0u8; bits.len()];
                for (new_r, &old_r) in order.iter().enumerate() {
                    if (bits[old_r / 8] >> (old_r % 8)) & 1 != 0 {
                        new_bits[new_r / 8] |= 1 << (new_r % 8);
                    }
                }
                *bits = new_bits;
            }
            match col {
                StagedColData::Integers(v) => {
                    *v = order.iter().map(|&r| v[r]).collect();
                }
                StagedColData::Booleans(v) => {
                    *v = order.iter().map(|&r| v[r]).collect();
                }
                StagedColData::Floats(v) => {
                    *v = order.iter().map(|&r| v[r]).collect();
                }
                StagedColData::Text {
                    codes, last_code, ..
                } => {
                    *codes = order.iter().map(|&r| codes[r]).collect();
                    *last_code = None;
                }
                StagedColData::Blobs(v) => {
                    let mut old = std::mem::take(v);
                    let mut permuted = Vec::with_capacity(old.len());
                    for &r in &order {
                        permuted.push(std::mem::take(&mut old[r]));
                    }
                    *v = permuted;
                }
            }
        }
    }

    pub fn encode_row_into(&self, row_idx: usize, out: &mut Vec<u8>) -> Result<()> {
        if row_idx >= self.rows {
            return Err(Error::Invalid("row index out of bounds".into()));
        }
        out.extend_from_slice(b"ROW1");
        out.extend_from_slice(&(self.cols.len() as u16).to_le_bytes());
        for (col_idx, col) in self.cols.iter().enumerate() {
            if !self.is_valid_cell(col_idx, row_idx) {
                out.push(0);
                continue;
            }
            out.push(col.data_type() as u8);
            match col {
                StagedColData::Integers(v) => out.extend_from_slice(&v[row_idx].to_le_bytes()),
                StagedColData::Booleans(v) => out.push(u8::from(v[row_idx])),
                StagedColData::Floats(v) => out.extend_from_slice(&v[row_idx].to_le_bytes()),
                StagedColData::Text {
                    arena,
                    offsets,
                    codes,
                    ..
                } => {
                    let c = codes[row_idx] as usize;
                    put_bytes(
                        out,
                        &arena.as_bytes()[offsets[c] as usize..offsets[c + 1] as usize],
                    )?;
                }
                StagedColData::Blobs(v) => put_bytes(out, &v[row_idx])?,
            }
        }
        Ok(())
    }

    pub fn into_column_batch(self) -> Result<ColumnBatch> {
        let rows = self.rows;
        let expanded = self.expanded;
        let nbytes = rows.div_ceil(8);
        let mut columns = Vec::with_capacity(self.cols.len());
        let empty_text: Arc<str> = Arc::from("");
        for (col, val_bits) in self.cols.into_iter().zip(self.validity_builders) {
            let validity = match val_bits {
                None => Validity::AllValid,
                Some(bits) => {
                    let slice = &bits[..nbytes];
                    if is_all_valid_bytes(slice, rows) {
                        Validity::AllValid
                    } else {
                        Validity::Bitmap(Arc::from(slice))
                    }
                }
            };
            let vector = match col {
                StagedColData::Integers(v) => ColumnVector {
                    backing: None,
                    validated_encoding: None,
                    data: Data::Integers(v),
                    validity,
                    len: rows,
                    dictionary: None,
                    bounds: OnceLock::new(),
                },
                StagedColData::Booleans(v) => ColumnVector {
                    backing: None,
                    validated_encoding: None,
                    data: Data::Booleans(v),
                    validity,
                    len: rows,
                    dictionary: None,
                    bounds: OnceLock::new(),
                },
                StagedColData::Floats(v) => ColumnVector {
                    backing: None,
                    validated_encoding: None,
                    data: Data::Floats(v),
                    validity,
                    len: rows,
                    dictionary: None,
                    bounds: OnceLock::new(),
                },
                StagedColData::Blobs(v) => ColumnVector {
                    backing: None,
                    validated_encoding: None,
                    data: Data::Blobs(v),
                    validity,
                    len: rows,
                    dictionary: None,
                    bounds: OnceLock::new(),
                },
                StagedColData::Text {
                    arena,
                    offsets,
                    codes,
                    payload_bytes,
                    ..
                } => {
                    let dict_len = offsets.len() - 1;
                    if dict_len == 0 {
                        ColumnVector {
                            backing: None,
                            validated_encoding: None,
                            data: Data::Text(vec![empty_text.clone(); rows]),
                            validity,
                            len: rows,
                            dictionary: None,
                            bounds: OnceLock::new(),
                        }
                    } else {
                        let arena_arc: Arc<str> = Arc::from(arena);
                        let is_sorted_dict = dict_len < 2
                            || (0..dict_len - 1).all(|i| {
                                let a = &arena_arc[offsets[i] as usize..offsets[i + 1] as usize];
                                let b =
                                    &arena_arc[offsets[i + 1] as usize..offsets[i + 2] as usize];
                                a < b
                            });
                        let codes_sorted =
                            validity.bitmap().is_none() && codes.windows(2).all(|w| w[0] <= w[1]);
                        let storage = if dict_len <= 256 {
                            DictStorage::ArenaU8 {
                                arena: arena_arc,
                                offsets,
                                codes: codes.into_iter().map(|c| c as u8).collect(),
                            }
                        } else {
                            DictStorage::ArenaU16 {
                                arena: arena_arc,
                                offsets,
                                codes: codes.into_iter().map(|c| c as u16).collect(),
                            }
                        };
                        ColumnVector {
                            backing: Some(Backing::Dictionary {
                                data: Arc::new(DictionaryData {
                                    storage,
                                    payload_bytes,
                                    is_sorted_dict,
                                    codes_sorted,
                                }),
                                reader: OnceLock::new(),
                            }),
                            validated_encoding: None,
                            data: Data::Text(Vec::new()),
                            validity,
                            len: rows,
                            dictionary: None,
                            bounds: OnceLock::new(),
                        }
                    }
                }
            };
            columns.push(vector);
        }
        Ok(ColumnBatch {
            columns,
            rows,
            payload_bytes: expanded,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ColumnBatch {
    columns: Vec<ColumnVector>,
    rows: usize,
    // Exact logical payload charge established by checked builders/decoders.
    // Immutable cache readers carry it without decoding unrelated columns.
    payload_bytes: usize,
}
impl ColumnBatch {
    pub fn from_rows(types: &[DataType], rows: &[Vec<Value>]) -> Result<Self> {
        Self::from_rows_with_cap(types, rows, MAX_BATCH_ROWS)
    }
    pub fn from_rows_analytics(types: &[DataType], rows: &[Vec<Value>]) -> Result<Self> {
        Self::from_rows_with_cap(types, rows, MAX_ANALYTICS_SEGMENT_ROWS)
    }
    fn from_rows_with_cap(
        types: &[DataType],
        rows: &[Vec<Value>],
        max_rows: usize,
    ) -> Result<Self> {
        let mut expanded = 0usize;
        for value in rows.iter().flatten() {
            expanded = expanded
                .checked_add(value_bytes(value))
                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                .ok_or_else(|| Error::Invalid("expanded batch exceeds 16 MiB".into()))?;
        }
        if types.is_empty() || types.len() > 256 || rows.len() > max_rows {
            return Err(Error::Invalid("column batch dimensions".into()));
        }
        if rows.iter().any(|row| row.len() != types.len()) {
            return Err(Error::Invalid("column batch row width mismatch".into()));
        }
        let mut columns = Vec::new();
        for (index, ty) in types.iter().enumerate() {
            columns.push(ColumnVector::from_refs(
                *ty,
                rows.len(),
                rows.iter().map(|row| &row[index]),
            )?);
        }
        Ok(Self {
            columns,
            rows: rows.len(),
            payload_bytes: expanded,
        })
    }
    /// Add owned computed vectors while sharing existing text/dictionary values.
    pub fn with_appended_columns(&self, added: Vec<ColumnVector>) -> Result<Self> {
        if self.columns.len() + added.len() > 256 || added.iter().any(|c| c.len != self.rows) {
            return Err(Error::Invalid("appended column dimensions".into()));
        }
        let mut bytes = self.payload_bytes;
        for c in &added {
            bytes = bytes
                .checked_add(c.value_payload_bytes())
                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                .ok_or_else(|| Error::Invalid("expanded batch exceeds 16 MiB".into()))?;
        }
        let mut columns = self.columns.clone();
        columns.extend(added);
        Ok(Self {
            columns,
            rows: self.rows,
            payload_bytes: bytes,
        })
    }
    /// Copy typed buffers and replace a sparse set of rows in place. Unchanged
    /// text values retain the segment-local dictionary; changed text drops it.
    /// Original vectors and cached bounds remain immutable for other readers.
    pub fn with_replaced_rows(&self, replacements: &[(usize, Vec<Value>)]) -> Result<Self> {
        let mut previous = None;
        let mut replacement_bytes = 0usize;
        for (row, values) in replacements {
            if *row >= self.rows
                || values.len() != self.columns.len()
                || previous.is_some_and(|before| before >= *row)
            {
                return Err(Error::Invalid(
                    "replacement rows must be ordered, unique and in bounds".into(),
                ));
            }
            previous = Some(*row);
            // All replacement values survive in the result. Reject an oversized
            // input before cloning it; the final combined budget is checked below.
            for (column, value) in self.columns.iter().zip(values) {
                if value.data_type().is_some_and(|ty| ty != column.data_type()) {
                    return Err(Error::Invalid(
                        "column replacement index or type mismatch".into(),
                    ));
                }
                replacement_bytes = replacement_bytes
                    .checked_add(value_bytes(value))
                    .filter(|bytes| *bytes <= MAX_SEGMENT_BYTES)
                    .ok_or_else(|| Error::Invalid("expanded batch exceeds 16 MiB".into()))?;
            }
        }
        let mut batch = self.clone();
        let mut expanded = self.payload_bytes;
        for (row, values) in replacements {
            for (column, value) in batch.columns.iter_mut().zip(values) {
                if !column.cell_matches(*row, value.into())? {
                    expanded = expanded
                        .checked_sub(column.cell_payload_bytes(*row)?)
                        .and_then(|bytes| bytes.checked_add(value_bytes(value)))
                        .ok_or_else(|| {
                            Error::Invalid("replacement payload size overflow".into())
                        })?;
                    column.replace(*row, value)?;
                }
            }
        }
        if expanded > MAX_SEGMENT_BYTES {
            return Err(Error::Invalid("expanded batch exceeds 16 MiB".into()));
        }
        batch.payload_bytes = expanded;
        Ok(batch)
    }
    /// Immutable cache template: share at most three integer vectors and defer
    /// other payloads. Full input validation is required before construction;
    /// canonical encodings are checked once here, never accepted from callers.
    /// Cloning the template resets lazy cells, bounding retained cache memory.
    pub fn cache_compacted(&self) -> Result<Self> {
        self.cache_compacted_inner(false)
    }
    /// Analytics cache template: packs narrow integer domains (`<= 16`-bit span)
    /// into zero-decode shared `u8`/`u16` offset slices alongside wide shared IDs.
    pub fn cache_compacted_analytics(&self) -> Result<Self> {
        self.cache_compacted_inner(true)
    }
    /// Owned variant of `cache_compacted_analytics` that moves wide `Data::Integers`
    /// vectors into `Backing::Shared` without cloning.
    pub fn into_cache_compacted_analytics(self) -> Result<Self> {
        let mut hot = self
            .columns
            .iter()
            .filter(|c| matches!(c.backing, Some(Backing::Shared(_))))
            .count();
        let rows = self.rows;
        let payload_bytes = self.payload_bytes;
        let mut columns = Vec::with_capacity(self.columns.len());
        for mut column in self.columns {
            if column.backing.is_some() {
                columns.push(column);
                continue;
            }
            let cached_bounds = if column.data_type() == DataType::Integer {
                Some(column.integer_bounds()?)
            } else {
                None
            };
            if let Some(backing) =
                Self::compact_unbacked_nonshared(&column, rows, true, cached_bounds)?
            {
                columns.push(ColumnVector {
                    data: empty_data(column.data_type()),
                    backing: Some(backing),
                    validated_encoding: None,
                    validity: column.validity,
                    len: column.len,
                    dictionary: None,
                    bounds: cached_bounds.map_or_else(OnceLock::new, OnceLock::from),
                });
            } else if column.data_type() == DataType::Integer
                && hot < 3
                && column
                    .validated_encoding
                    .as_ref()
                    .is_none_or(|bytes| bytes.len() >= column.len * 4)
            {
                hot += 1;
                column.validated_encoding = None;
                let validity = column.validity.clone();
                let len = column.len;
                let data_type = column.data_type();
                columns.push(ColumnVector {
                    data: empty_data(data_type),
                    backing: Some(Backing::Shared(Arc::new(column))),
                    validated_encoding: None,
                    validity,
                    len,
                    dictionary: None,
                    bounds: cached_bounds.map_or_else(OnceLock::new, OnceLock::from),
                });
            } else {
                let backing = Self::compact_unbacked_tail(&column, rows)?;
                columns.push(ColumnVector {
                    data: empty_data(column.data_type()),
                    backing: Some(backing),
                    validated_encoding: None,
                    validity: column.validity,
                    len: column.len,
                    dictionary: None,
                    bounds: cached_bounds.map_or_else(OnceLock::new, OnceLock::from),
                });
            }
        }
        Ok(Self {
            columns,
            rows,
            payload_bytes,
        })
    }
    fn compact_unbacked_nonshared(
        column: &ColumnVector,
        _rows: usize,
        pack_small_ints: bool,
        cached_bounds: Option<Option<(i64, i64)>>,
    ) -> Result<Option<Backing>> {
        if let Some((start, step)) = column.exact_sequence() {
            return Ok(Some(Backing::Sequence {
                start,
                step,
                decoded: OnceLock::new(),
            }));
        }
        if pack_small_ints
            && column.data_type() == DataType::Integer
            && let Some((low, high)) = cached_bounds.flatten()
            && let Some(span) = high.checked_sub(low)
            && span <= i64::from(u16::MAX)
            && let Data::Integers(values) = &column.data
        {
            let backing = if span <= i64::from(u8::MAX) {
                let offsets: Arc<[u8]> = values
                    .iter()
                    .enumerate()
                    .map(|(row, &v)| {
                        if !column.validity.is_valid(row) {
                            0
                        } else {
                            (v - low) as u8
                        }
                    })
                    .collect::<Vec<_>>()
                    .into();
                Backing::PackedU8 {
                    base: low,
                    offsets,
                    decoded: OnceLock::new(),
                }
            } else {
                let offsets: Arc<[u16]> = values
                    .iter()
                    .enumerate()
                    .map(|(row, &v)| {
                        if !column.validity.is_valid(row) {
                            0
                        } else {
                            (v - low) as u16
                        }
                    })
                    .collect::<Vec<_>>()
                    .into();
                Backing::PackedU16 {
                    base: low,
                    offsets,
                    decoded: OnceLock::new(),
                }
            };
            return Ok(Some(backing));
        }
        Ok(None)
    }
    fn compact_unbacked_tail(column: &ColumnVector, rows: usize) -> Result<Backing> {
        if let Some((values, codes)) = &column.dictionary {
            let mut payload_bytes = 0usize;
            let packed = codes
                .iter()
                .enumerate()
                .map(|(row, code)| {
                    if column.is_null(row)? {
                        Ok(0)
                    } else if (*code as usize) >= values.len() {
                        Err(Error::Corrupt(
                            "cached dictionary index out of bounds".into(),
                        ))
                    } else {
                        payload_bytes += values[*code as usize].len();
                        u16::try_from(*code).map_err(|_| {
                            Error::Corrupt("cached dictionary code exceeds 16 bits".into())
                        })
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            return Ok(Backing::Dictionary {
                data: Arc::new(DictionaryData {
                    storage: DictStorage::Arcs {
                        values: values.clone(),
                        codes: packed,
                    },
                    payload_bytes,
                    is_sorted_dict: values.windows(2).all(|w| w[0] < w[1]),
                    codes_sorted: column.validity.bitmap().is_none()
                        && codes.windows(2).all(|w| w[0] <= w[1]),
                }),
                reader: OnceLock::new(),
            });
        }
        let bytes = if let Some(bytes) = &column.validated_encoding {
            bytes.clone()
        } else {
            let mut bytes = Vec::new();
            column.encode_into(&mut bytes)?;
            ColumnVector::decode_inner(&bytes, rows, false)?;
            Arc::from(bytes)
        };
        Ok(Backing::Encoded {
            bytes,
            decoded: OnceLock::new(),
        })
    }
    fn cache_compacted_inner(&self, pack_small_ints: bool) -> Result<Self> {
        let mut hot = self
            .columns
            .iter()
            .filter(|c| matches!(c.backing, Some(Backing::Shared(_))))
            .count();
        let mut columns = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            if column.backing.is_some() {
                columns.push(column.clone());
                continue;
            }
            let column = column.resolved();
            let cached_bounds = if column.data_type() == DataType::Integer {
                Some(column.integer_bounds()?)
            } else {
                None
            };
            let backing = if let Some(backing) =
                Self::compact_unbacked_nonshared(column, self.rows, pack_small_ints, cached_bounds)?
            {
                backing
            } else if column.data_type() == DataType::Integer
                && hot < 3
                && column
                    .validated_encoding
                    .as_ref()
                    .is_none_or(|bytes| bytes.len() >= column.len * 4)
            {
                hot += 1;
                let mut shared = column.clone();
                shared.validated_encoding = None;
                Backing::Shared(Arc::new(shared))
            } else {
                Self::compact_unbacked_tail(column, self.rows)?
            };
            columns.push(ColumnVector {
                data: empty_data(column.data_type()),
                backing: Some(backing),
                validated_encoding: None,
                validity: column.validity.clone(),
                len: column.len,
                dictionary: None,
                bounds: cached_bounds.map_or_else(OnceLock::new, OnceLock::from),
            });
        }
        Ok(Self {
            columns,
            rows: self.rows,
            payload_bytes: self.payload_bytes,
        })
    }
    pub(crate) fn from_decoded_columns(columns: Vec<ColumnVector>, rows: usize) -> Result<Self> {
        if rows > MAX_ANALYTICS_SEGMENT_ROWS || columns.is_empty() || columns.len() > 256 {
            return Err(Error::Corrupt("column segment dimensions".into()));
        }
        let mut expanded = 0usize;
        for col in &columns {
            if col.len != rows {
                return Err(Error::Corrupt("column batch row count mismatch".into()));
            }
            expanded = expanded
                .checked_add(col.expanded_bytes())
                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                .ok_or_else(|| Error::Corrupt("expanded batch exceeds 16 MiB".into()))?;
        }
        let payload_bytes = columns.iter().map(ColumnVector::value_payload_bytes).sum();
        Ok(Self {
            columns,
            rows,
            payload_bytes,
        })
    }
    pub fn from_vectors(columns: Vec<ColumnVector>, rows: usize) -> Result<Self> {
        if columns.is_empty() || columns.len() > 256 {
            return Err(Error::Corrupt("column batch dimensions".into()));
        }
        let mut payload_bytes = 0usize;
        for col in &columns {
            if col.len != rows {
                return Err(Error::Corrupt("column batch row count mismatch".into()));
            }
            payload_bytes = payload_bytes
                .checked_add(col.value_payload_bytes())
                .ok_or_else(|| Error::Corrupt("column batch payload size overflow".into()))?;
        }
        Ok(Self {
            columns,
            rows,
            payload_bytes,
        })
    }
    pub fn row_count(&self) -> usize {
        self.rows
    }
    pub fn payload_bytes(&self) -> usize {
        self.payload_bytes
    }
    pub fn columns(&self) -> &[ColumnVector] {
        &self.columns
    }
    /// Allocation accounting for bounded decoded-data caches, not process RSS.
    pub fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.columns.capacity() * std::mem::size_of::<ColumnVector>()
            + self
                .columns
                .iter()
                .map(ColumnVector::retained_bytes)
                .sum::<usize>()
    }
    pub fn row(&self, index: usize) -> Result<Vec<Value>> {
        self.columns
            .iter()
            .map(|column| column.value(index))
            .collect()
    }
    /// Check a row against its canonical ROW1 representation without
    /// materializing owned values or re-encoding the column row.
    pub fn matches_record(&self, row: usize, bytes: &[u8]) -> Result<bool> {
        if row >= self.rows {
            return Err(Error::Invalid("column row index out of bounds".into()));
        }
        let mut matches = true;
        let count = visit_record(bytes, |index, value| {
            match self.columns.get(index) {
                Some(column) if value.data_type().is_none_or(|ty| ty == column.data_type()) => {
                    matches &= column.cell_matches(row, value)?;
                }
                _ => matches = false,
            }
            Ok(())
        })?;
        Ok(matches && count == self.columns.len())
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = b"SEG1".to_vec();
        bytes.extend_from_slice(&(self.rows as u32).to_le_bytes());
        bytes.extend_from_slice(&(self.columns.len() as u16).to_le_bytes());
        for column in &self.columns {
            let start = bytes.len();
            bytes.extend_from_slice(&0u32.to_le_bytes());
            column.encode_into(&mut bytes)?;
            let len = (bytes.len() - start - 4) as u32;
            bytes[start..start + 4].copy_from_slice(&len.to_le_bytes());
            if bytes.len() > MAX_SEGMENT_BYTES {
                return Err(Error::Invalid("segment exceeds 16 MiB".into()));
            }
        }
        Ok(bytes)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_projected(bytes, &[])
    }
    pub fn decode_projected(bytes: &[u8], retained: &[bool]) -> Result<Self> {
        Self::decode_projected_inner(bytes, retained, false)
    }
    pub fn decode_projected_analytics(bytes: &[u8], retained: &[bool]) -> Result<Self> {
        Self::decode_projected_inner(bytes, retained, true)
    }
    fn decode_projected_inner(
        bytes: &[u8],
        retained: &[bool],
        direct_dictionary: bool,
    ) -> Result<Self> {
        if bytes.len() > MAX_SEGMENT_BYTES {
            return Err(Error::Corrupt("oversized column segment".into()));
        }
        let mut d = Decoder::new(bytes);
        if d.take(4)? != b"SEG1" {
            return Err(Error::Corrupt("column segment magic".into()));
        }
        let rows = d.u32()? as usize;
        let count = d.u16()? as usize;
        if rows > MAX_ANALYTICS_SEGMENT_ROWS || count == 0 || count > 256 {
            return Err(Error::Corrupt("column segment dimensions".into()));
        }
        let project = !retained.is_empty();
        if project && retained.len() != count {
            return Err(Error::Invalid("projection column mask mismatch".into()));
        }
        let mut columns = Vec::with_capacity(count);
        let mut expanded = 0usize;
        let mut need_iter = retained.iter().copied();
        for _ in 0..count {
            let payload = d.bytes()?;
            let need = !project || need_iter.next().unwrap_or(false);
            let column = if need {
                ColumnVector::decode_inner_with_mode(payload, rows, true, direct_dictionary)?
            } else {
                let mut cd = Decoder::new(payload);
                let data_type = DataType::from_tag(cd.u8()?)?;
                ColumnVector::placeholder(data_type, rows)
            };
            expanded = expanded
                .checked_add(column.expanded_bytes())
                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                .ok_or_else(|| Error::Corrupt("expanded batch exceeds 16 MiB".into()))?;
            columns.push(column);
        }
        d.finish()?;
        let payload_bytes = columns.iter().map(ColumnVector::value_payload_bytes).sum();
        Ok(Self {
            columns,
            rows,
            payload_bytes,
        })
    }
    /// Materialize a live-only batch by excluding rows whose bit is set in `deleted_bits`.
    pub fn filter_bitmap(&self, deleted_bits: &[u8]) -> Result<Self> {
        let mut live_indices = Vec::with_capacity(self.rows);
        for row in 0..self.rows {
            let byte = deleted_bits.get(row / 8).copied().unwrap_or(0);
            if byte & (1 << (row % 8)) == 0 {
                live_indices.push(row);
            }
        }
        if live_indices.len() == self.rows {
            return Ok(self.clone());
        }
        let columns = self
            .columns
            .iter()
            .map(|col| col.filter_rows(&live_indices))
            .collect::<Result<Vec<_>>>()?;
        let payload_bytes = columns.iter().map(ColumnVector::value_payload_bytes).sum();
        Ok(Self {
            columns,
            rows: live_indices.len(),
            payload_bytes,
        })
    }
    pub fn covers(&self, retained: &[bool]) -> bool {
        if retained.is_empty() {
            return self.columns.iter().all(|c| !c.is_placeholder());
        }
        retained.len() == self.columns.len()
            && retained
                .iter()
                .enumerate()
                .all(|(i, &need)| !need || !self.columns[i].is_placeholder())
    }
    pub fn missing_mask(&self, retained: &[bool]) -> Vec<bool> {
        if retained.is_empty() {
            return self
                .columns
                .iter()
                .map(ColumnVector::is_placeholder)
                .collect();
        }
        self.columns
            .iter()
            .enumerate()
            .map(|(i, col)| retained.get(i).copied().unwrap_or(false) && col.is_placeholder())
            .collect()
    }
    pub fn has_canonical_backing(&self) -> bool {
        self.columns.iter().any(ColumnVector::has_canonical_backing)
    }
    pub fn merge_projected(&self, other: &Self) -> Result<Self> {
        if self.rows != other.rows || self.columns.len() != other.columns.len() {
            return Err(Error::Invalid(
                "projected column batch shape mismatch".into(),
            ));
        }
        let columns: Vec<ColumnVector> = self
            .columns
            .iter()
            .zip(&other.columns)
            .map(|(a, b)| {
                if !a.is_placeholder() {
                    a.clone()
                } else {
                    b.clone()
                }
            })
            .collect();
        let payload_bytes = columns.iter().map(ColumnVector::value_payload_bytes).sum();
        Ok(Self {
            columns,
            rows: self.rows,
            payload_bytes,
        })
    }
}

fn empty_data(data_type: DataType) -> Data {
    match data_type {
        DataType::Integer => Data::Integers(Vec::new()),
        DataType::Boolean => Data::Booleans(Vec::new()),
        DataType::Float => Data::Floats(Vec::new()),
        DataType::Text => Data::Text(Vec::new()),
        DataType::Blob => Data::Blobs(Vec::new()),
    }
}

fn value_bytes(value: &Value) -> usize {
    match value {
        Value::Null => 0,
        Value::Integer(_) | Value::Float(_) => 8,
        Value::Boolean(_) => 1,
        Value::Text(v) => v.len(),
        Value::Blob(v) => v.len(),
    }
}

#[cfg(test)]
mod sharing_tests {
    use super::*;
    use opendb_common::{decode_record, encode_record};
    #[test]
    fn sparse_rows_preserve_selected_values_reuse_and_validate_omitted_fields() {
        let types = [
            DataType::Integer,
            DataType::Boolean,
            DataType::Float,
            DataType::Text,
            DataType::Blob,
        ];
        let row = vec![
            Value::Integer(77),
            Value::Boolean(true),
            Value::Float(-0.0),
            Value::Text("中文😀".into()),
            Value::Blob(vec![0, 255, 8]),
        ];
        let encoded = encode_record(&row).unwrap();
        for mask in 0..32 {
            let selected = (0..5).map(|i| mask & (1 << i) != 0).collect::<Vec<_>>();
            let mut builder =
                RowBatchBuilder::new_sparse(&types, &[true; 5], 8, &selected).unwrap();
            for count in [3, 0, 7] {
                for _ in 0..count {
                    builder.push_record(&encoded).unwrap();
                }
                let batch = builder.with_batch(|batch| Ok(batch.clone())).unwrap();
                for i in 0..count {
                    let expected = row
                        .iter()
                        .enumerate()
                        .map(|(c, v)| if selected[c] { v.clone() } else { Value::Null })
                        .collect::<Vec<_>>();
                    assert_eq!(batch.row(i).unwrap(), expected);
                }
            }
        }
        for bytes in [
            {
                let mut b = encode_record(&[Value::Boolean(true)]).unwrap();
                *b.last_mut().unwrap() = 2;
                b
            },
            {
                let mut b = encode_record(&[Value::Boolean(true)]).unwrap();
                b.push(0);
                b
            },
        ] {
            let mut builder =
                RowBatchBuilder::new_sparse(&[DataType::Boolean], &[false], 1, &[false]).unwrap();
            assert!(builder.push_record(&bytes).is_err());
            assert!(builder.finish().is_err());
        }
        let mut bad_text = encode_record(&[Value::Text("x".into())]).unwrap();
        *bad_text.last_mut().unwrap() = 255;
        for bytes in [
            bad_text,
            encode_record(&[Value::Null]).unwrap(),
            encoded[..encoded.len() - 1].to_vec(),
        ] {
            let mut builder =
                RowBatchBuilder::new_sparse(&[DataType::Text], &[false], 1, &[false]).unwrap();
            assert!(builder.push_record(&bytes).is_err());
        }
        assert!(RowBatchBuilder::new_sparse(&types, &[true; 5], 1, &[false]).is_err());
        // Omitting a field does not relax the existing decoded-batch byte cap.
        let large = encode_record(&[Value::Text("x".repeat(1024 * 1024))]).unwrap();
        let mut builder =
            RowBatchBuilder::new_sparse(&[DataType::Text], &[false], 17, &[false]).unwrap();
        for _ in 0..16 {
            builder.push_record(&large).unwrap();
        }
        assert!(builder.push_record(&large).is_err());
        assert!(builder.finish().is_err());
    }
    #[test]
    fn reusable_builder_preserves_batches_and_poisoning() {
        let types = [DataType::Integer, DataType::Text, DataType::Blob];
        let mut builder = RowBatchBuilder::new(&types, &[true; 3], 17).unwrap();
        let mut saved = Vec::new();
        for n in [17, 1, 9, 0, 17] {
            let mut reference = RowBatchBuilder::new(&types, &[true; 3], 17).unwrap();
            for i in 0..n {
                let row = if i % 3 == 0 {
                    vec![Value::Null; 3]
                } else {
                    vec![
                        Value::Integer(i64::MAX - i),
                        Value::Text(format!("网站{}", i % 2)),
                        Value::Blob(vec![i as u8; 5]),
                    ]
                };
                let bytes = opendb_common::encode_record(&row).unwrap();
                builder.push_record(&bytes).unwrap();
                reference.push_record(&bytes).unwrap();
            }
            let expected = reference.finish().unwrap();
            let actual = builder.with_batch(|batch| Ok(batch.clone())).unwrap();
            assert_eq!(actual, expected);
            saved.push(actual);
        }
        assert_eq!(saved[0].row_count(), 17);
        assert!(builder.with_batch::<()>(|_| Err(Error::Cancelled)).is_err());
        assert!(builder.finish().is_err());
        let mut builder = RowBatchBuilder::new(&types, &[true; 3], 17).unwrap();
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = builder.with_batch::<()>(|_| panic!("visitor"));
        }));
        assert!(panic.is_err());
        assert!(builder.finish().is_err());
    }
    #[test]
    fn encoded_rows_match_scalar_decoder_and_canonical_bytes_at_batch_boundaries() {
        let types = [
            DataType::Integer,
            DataType::Boolean,
            DataType::Float,
            DataType::Text,
            DataType::Blob,
        ];
        for count in [0, 1, 7, 1024, 2048] {
            let mut builder = RowBatchBuilder::new(&types, &[true; 5], MAX_BATCH_ROWS).unwrap();
            let mut rows = Vec::new();
            let mut records = Vec::new();
            for row in 0..count {
                let values = if row % 7 == 0 {
                    vec![Value::Null; 5]
                } else {
                    vec![
                        Value::Integer(if row % 2 == 0 { i64::MIN } else { i64::MAX }),
                        Value::Boolean(row % 2 == 0),
                        Value::Float(if row % 3 == 0 { -0.0 } else { 1.25 }),
                        Value::Text("Unicode 中文\0😀".into()),
                        Value::Blob(vec![0, 255, row as u8]),
                    ]
                };
                let bytes = encode_record(&values).unwrap();
                builder.push_record(&bytes).unwrap();
                rows.push(decode_record(&bytes).unwrap());
                records.push(bytes);
            }
            let batch = builder.finish().unwrap();
            assert_eq!(batch, ColumnBatch::from_rows(&types, &rows).unwrap());
            for (row, bytes) in records.iter().enumerate() {
                assert_eq!(encode_record(&batch.row(row).unwrap()).unwrap(), *bytes);
            }
        }
    }
    #[test]
    fn encoded_builder_rejects_truncation_types_utf8_and_trailing_data_without_partial_results() {
        let correct = encode_record(&[Value::Text("valid".into())]).unwrap();
        let mut bad = (0..correct.len())
            .map(|end| correct[..end].to_vec())
            .collect::<Vec<_>>();
        let mut magic = correct.clone();
        magic[0] ^= 1;
        bad.push(magic);
        let mut utf8 = correct.clone();
        utf8[11] = 255;
        bad.push(utf8);
        let mut trailing = correct.clone();
        trailing.push(0);
        bad.push(trailing);
        bad.push(encode_record(&[Value::Integer(1)]).unwrap());
        bad.push(encode_record(&[Value::Text("a".into()), Value::Text("b".into())]).unwrap());
        for bytes in bad {
            let mut builder = RowBatchBuilder::new(&[DataType::Text], &[true], 3).unwrap();
            builder.push_record(&correct).unwrap();
            assert!(builder.push_record(&bytes).is_err());
            assert!(builder.push_record(&correct).is_err());
            assert!(builder.finish().is_err());
        }
        let mut boolean = encode_record(&[Value::Boolean(true)]).unwrap();
        boolean[7] = 2;
        let mut builder = RowBatchBuilder::new(&[DataType::Boolean], &[true], 1).unwrap();
        assert!(builder.push_record(&boolean).is_err());
        assert!(builder.finish().is_err());
        let mut builder = RowBatchBuilder::new(&[DataType::Text], &[false], 1).unwrap();
        assert!(
            builder
                .push_record(&encode_record(&[Value::Null]).unwrap())
                .is_err()
        );
        assert!(builder.finish().is_err());
    }
    #[test]
    fn encoded_builder_enforces_capacity_and_expanded_budget() {
        let bytes = encode_record(&[Value::Text("x".repeat(9000))]).unwrap();
        let mut builder = RowBatchBuilder::new(&[DataType::Text], &[true], MAX_BATCH_ROWS).unwrap();
        assert!((0..MAX_BATCH_ROWS).any(|_| builder.push_record(&bytes).is_err()));
        assert!(builder.finish().is_err());
        let mut builder = RowBatchBuilder::new(&[DataType::Text], &[true], 0).unwrap();
        assert!(builder.push_record(&bytes).is_err());
        assert!(builder.finish().is_err());
    }
    #[test]
    fn dictionary_strings_are_shared_but_returned_values_remain_owned() {
        let text = "a repeated dictionary value 中文";
        let values = (0..100)
            .map(|row| {
                if row % 7 == 0 {
                    Value::Null
                } else {
                    Value::Text(text.into())
                }
            })
            .collect::<Vec<_>>();
        let original = ColumnVector::from_values(DataType::Text, &values).unwrap();
        let encoded = original.encode().unwrap();
        assert_eq!(encoded[1], 2);
        let decoded = ColumnVector::decode(&encoded, values.len()).unwrap();
        assert_eq!(decoded, original);
        let Data::Text(strings) = &decoded.data else {
            panic!("text vector")
        };
        assert!(Arc::ptr_eq(&strings[1], &strings[2]));
        let Value::Text(mut owned) = decoded.value(1).unwrap() else {
            panic!("text value")
        };
        owned.clear();
        assert_eq!(decoded.value(1).unwrap(), Value::Text(text.into()));
        assert!(decoded.text_value(0).unwrap().is_none());
        assert_eq!(decoded.text_value(1).unwrap().unwrap().as_ref(), text);
        assert!(decoded.text_value(values.len()).is_err());
        assert!(
            ColumnVector::from_values(DataType::Integer, &[Value::Null])
                .unwrap()
                .text_value(0)
                .is_err()
        );
        assert_eq!(decoded.encode().unwrap(), encoded);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn encodings_round_trip_nulls_all_types_and_integer_extremes() {
        let types = [
            DataType::Integer,
            DataType::Boolean,
            DataType::Float,
            DataType::Text,
            DataType::Blob,
        ];
        let rows: Vec<_> = (0..512)
            .map(|i| {
                vec![
                    if i % 9 == 0 {
                        Value::Null
                    } else {
                        Value::Integer(i)
                    },
                    if i % 7 == 0 {
                        Value::Null
                    } else {
                        Value::Boolean(i % 2 == 0)
                    },
                    Value::Float(i as f64 / 7.0),
                    Value::Text(["US", "CN", "UZ"][i as usize % 3].into()),
                    Value::Blob(vec![i as u8, 0, 255]),
                ]
            })
            .collect();
        let batch = ColumnBatch::from_rows(&types, &rows).unwrap();
        let bytes = batch.encode().unwrap();
        let decoded = ColumnBatch::decode(&bytes).unwrap();
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(&decoded.row(i).unwrap(), row);
        }
        assert_eq!(batch.columns[0].encode().unwrap()[1], 1); // Delta.
        assert_eq!(batch.columns[3].encode().unwrap()[1], 2); // Dictionary.
        assert_eq!(batch.columns[1].encode().unwrap()[1], 3); // Bit packing.
        let extremes = ColumnVector::from_values(
            DataType::Integer,
            &[Value::Integer(i64::MIN), Value::Integer(i64::MAX)],
        )
        .unwrap();
        assert_eq!(extremes.encode().unwrap()[1], 0); // Overflow-safe fallback.
        assert_eq!(
            ColumnVector::decode(&extremes.encode().unwrap(), 2).unwrap(),
            extremes
        );
    }
    #[test]
    fn null_empty_and_boundary_batches() {
        for ty in [
            DataType::Integer,
            DataType::Boolean,
            DataType::Float,
            DataType::Text,
            DataType::Blob,
        ] {
            for rows in [0, 1, 7, 8, 9, MAX_BATCH_ROWS] {
                let vector = ColumnVector::from_values(ty, &vec![Value::Null; rows]).unwrap();
                assert_eq!(
                    ColumnVector::decode(&vector.encode().unwrap(), rows).unwrap(),
                    vector
                );
            }
        }
    }
    #[test]
    fn truncations_and_corrupt_validity_are_rejected() {
        let batch = ColumnBatch::from_rows(&[DataType::Text], &[vec![Value::Text("Peter".into())]])
            .unwrap();
        let bytes = batch.encode().unwrap();
        for len in 0..bytes.len() {
            assert!(ColumnBatch::decode(&bytes[..len]).is_err());
        }
        let vector = ColumnVector::from_values(DataType::Integer, &[Value::Integer(1)]).unwrap();
        let mut bytes = vector.encode().unwrap();
        bytes[2] |= 0x80;
        assert!(ColumnVector::decode(&bytes, 1).is_err());
    }

    #[test]
    fn dictionary_expansion_budget_rejects_compression_bombs() {
        // A 9 KiB dictionary string repeated 2048 times exceeds expanded-value budget.
        let mut bytes = vec![DataType::Text as u8, 2];
        bytes.extend_from_slice(&[255; MAX_BATCH_ROWS / 8]);
        bytes.extend_from_slice(&1u32.to_le_bytes());
        put_bytes(&mut bytes, &vec![b'x'; 9 * 1024]).unwrap();
        for _ in 0..MAX_BATCH_ROWS {
            bytes.extend_from_slice(&0u32.to_le_bytes());
        }
        assert!(ColumnVector::decode(&bytes, MAX_BATCH_ROWS).is_err());
    }
}

#[cfg(test)]
mod replacement_tests {
    use super::*;

    #[test]
    fn borrowed_record_comparison_keeps_exact_row1_semantics() {
        use opendb_common::encode_record;
        let nan = f64::from_bits(0x7ff8_0000_0000_0042);
        let values = vec![
            Value::Integer(i64::MIN),
            Value::Boolean(true),
            Value::Float(-0.0),
            Value::Float(nan),
            Value::Text("你好".into()),
            Value::Blob(vec![0, 255]),
            Value::Null,
        ];
        let types = [
            DataType::Integer,
            DataType::Boolean,
            DataType::Float,
            DataType::Float,
            DataType::Text,
            DataType::Blob,
            DataType::Text,
        ];
        let batch = ColumnBatch::from_rows(&types, std::slice::from_ref(&values)).unwrap();
        let bytes = encode_record(&values).unwrap();
        assert!(batch.matches_record(0, &bytes).unwrap());
        let mut changed = values;
        changed[2] = Value::Float(0.0);
        assert!(
            !batch
                .matches_record(0, &encode_record(&changed).unwrap())
                .unwrap()
        );
        changed[2] = Value::Float(-0.0);
        changed[3] = Value::Float(f64::from_bits(nan.to_bits() + 1));
        assert!(
            !batch
                .matches_record(0, &encode_record(&changed).unwrap())
                .unwrap()
        );
        assert!(
            !batch
                .matches_record(0, &encode_record(&changed[..6]).unwrap())
                .unwrap()
        );
        let mut garbage = bytes.clone();
        garbage.push(1);
        assert!(batch.matches_record(0, &garbage).is_err());
        garbage = bytes;
        let text = garbage
            .windows("你好".len())
            .position(|bytes| bytes == "你好".as_bytes())
            .unwrap();
        garbage[text] = 255;
        assert!(batch.matches_record(0, &garbage).is_err());
    }
    #[test]
    fn sparse_replacements_preserve_dictionary_immutability_bounds_and_float_bits() {
        let types = [
            DataType::Integer,
            DataType::Text,
            DataType::Float,
            DataType::Blob,
        ];
        let mut rows = (0..128)
            .map(|id| {
                vec![
                    Value::Integer(id),
                    Value::Text("country".into()),
                    Value::Float(0.0),
                    Value::Blob(vec![1]),
                ]
            })
            .collect::<Vec<_>>();
        let original = ColumnBatch::decode(
            &ColumnBatch::from_rows(&types, &rows)
                .unwrap()
                .encode()
                .unwrap(),
        )
        .unwrap();
        assert!(original.columns()[1].text_dictionary().is_some());
        assert_eq!(
            original.columns()[0].integer_bounds().unwrap(),
            Some((0, 127))
        );
        let before = original.encode().unwrap();
        rows[0] = vec![
            Value::Integer(500),
            Value::Text("country".into()),
            Value::Float(-0.0),
            Value::Blob(vec![7]),
        ];
        rows[1] = vec![
            Value::Integer(1),
            Value::Null,
            Value::Float(f64::from_bits(0x7ff8000000000001)),
            Value::Null,
        ];
        let patched = original
            .with_replaced_rows(&[(0, rows[0].clone()), (1, rows[1].clone())])
            .unwrap();
        assert!(patched.columns()[1].text_dictionary().is_some());
        assert_eq!(
            patched.columns()[0].integer_bounds().unwrap(),
            Some((1, 500))
        );
        assert_eq!(
            original.columns()[0].integer_bounds().unwrap(),
            Some((0, 127))
        );
        assert_eq!(original.encode().unwrap(), before);
        assert_eq!(
            patched.encode().unwrap(),
            ColumnBatch::from_rows(&types, &rows)
                .unwrap()
                .encode()
                .unwrap()
        );
        rows[1][1] = Value::Text("新值😀".into());
        let changed = patched.with_replaced_rows(&[(1, rows[1].clone())]).unwrap();
        assert!(changed.columns()[1].text_dictionary().is_none());
        assert_eq!(
            changed.encode().unwrap(),
            ColumnBatch::from_rows(&types, &rows)
                .unwrap()
                .encode()
                .unwrap()
        );
        assert!(
            original
                .with_replaced_rows(&[(0, rows[0].clone()), (0, rows[0].clone())])
                .is_err()
        );
        assert!(
            original
                .with_replaced_rows(&[(128, rows[0].clone())])
                .is_err()
        );
        let mut invalid = rows[0].clone();
        invalid[0] = Value::Boolean(true);
        assert!(original.with_replaced_rows(&[(0, invalid)]).is_err());
    }
    #[test]
    fn nulled_dictionary_rows_still_charge_retained_dictionary_strings() {
        let text = "x".repeat(4096);
        let rows = vec![vec![Value::Text(text.clone())]; 128];
        let original = ColumnBatch::decode(
            &ColumnBatch::from_rows(&[DataType::Text], &rows)
                .unwrap()
                .encode()
                .unwrap(),
        )
        .unwrap();
        assert!(original.columns()[0].text_dictionary().is_some());
        let patched = original
            .with_replaced_rows(
                &(0..128)
                    .map(|row| (row, vec![Value::Null]))
                    .collect::<Vec<_>>(),
            )
            .unwrap();
        let mut without_dictionary = patched.clone();
        without_dictionary.columns[0].dictionary = None;
        assert!(patched.retained_bytes() >= without_dictionary.retained_bytes() + text.len() + 32);
    }
    #[test]
    fn replacement_enforces_expanded_batch_budget() {
        let batch = ColumnBatch::from_rows(&[DataType::Blob], &[vec![Value::Null]]).unwrap();
        assert!(
            batch
                .with_replaced_rows(&[(0, vec![Value::Blob(vec![0; MAX_SEGMENT_BYTES + 1])])])
                .is_err()
        );
        assert_eq!(batch.row(0).unwrap(), vec![Value::Null]);
    }
}

#[cfg(test)]
mod interned_builder_tests {
    use super::*;
    use opendb_common::encode_record;
    #[test]
    fn builder_dictionary_keeps_null_empty_unicode_and_canonical_encoding() {
        let rows = (0..64)
            .map(|id| {
                vec![
                    Value::Integer(id),
                    match id % 5 {
                        0 => Value::Null,
                        1 => Value::Text("".into()),
                        2 => Value::Text("中文😀".into()),
                        _ => Value::Text("shared".into()),
                    },
                ]
            })
            .collect::<Vec<_>>();
        let mut builder =
            RowBatchBuilder::new(&[DataType::Integer, DataType::Text], &[false, true], 64).unwrap();
        for row in &rows {
            builder.push_record(&encode_record(row).unwrap()).unwrap();
        }
        let actual = builder.finish().unwrap();
        let expected = ColumnBatch::from_rows(&[DataType::Integer, DataType::Text], &rows).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(actual.encode().unwrap(), expected.encode().unwrap());
        let (dictionary, codes) = actual.columns()[1].text_dictionary().unwrap();
        assert_eq!(dictionary.len(), 3);
        assert_eq!(codes.len(), 64);
        for (row, values) in rows.iter().enumerate() {
            assert_eq!(actual.row(row).unwrap(), *values);
        }
    }
    #[test]
    fn interning_does_not_discount_logical_expansion_budget() {
        let record = encode_record(&[Value::Text("x".repeat(9 * 1024))]).unwrap();
        let mut builder = RowBatchBuilder::new(&[DataType::Text], &[true], MAX_BATCH_ROWS).unwrap();
        let mut failed = false;
        for _ in 0..MAX_BATCH_ROWS {
            if builder.push_record(&record).is_err() {
                failed = true;
                break;
            }
        }
        assert!(failed);
        assert!(builder.finish().is_err());
    }
}

#[cfg(test)]
impl ColumnVector {
    pub(crate) fn legacy_encode(&self) -> Result<Vec<u8>> {
        if let Data::Integers(values) = &self.data {
            let count = self.len - self.null_count();
            let mut delta = Vec::with_capacity(count.saturating_add(8));
            let mut previous = None;
            let mut fits = true;
            for row in self.valid_indices() {
                let value = values[row];
                if let Some(prior) = previous {
                    if let Some(diff) = value.checked_sub(prior) {
                        put_varint(&mut delta, ((diff << 1) ^ (diff >> 63)) as u64);
                    } else {
                        fits = false;
                        break;
                    }
                } else {
                    delta.extend_from_slice(&value.to_le_bytes());
                }
                previous = Some(value);
            }
            if fits && delta.len() < count * 8 {
                return self.legacy_encoded_payload(1, &delta);
            }
            let mut plain = Vec::with_capacity(count * 8);
            for row in self.valid_indices() {
                plain.extend_from_slice(&values[row].to_le_bytes());
            }
            return self.legacy_encoded_payload(0, &plain);
        }
        let mut plain = Vec::new();
        for i in self.valid_indices() {
            match &self.data {
                Data::Integers(v) => plain.extend_from_slice(&v[i].to_le_bytes()),
                Data::Booleans(_) => {} // Always bit-pack booleans below.
                Data::Floats(v) => plain.extend_from_slice(&v[i].to_le_bytes()),
                Data::Text(v) => put_bytes(&mut plain, v[i].as_bytes())?,
                Data::Blobs(v) => put_bytes(&mut plain, &v[i])?,
            }
        }
        let (codec, encoded) = match &self.data {
            Data::Integers(_) => unreachable!("integer encoding handled above"),
            Data::Text(v) => {
                let mut ids = std::collections::BTreeMap::new();
                let mut dictionary: Vec<&str> = Vec::new();
                let mut indices = Vec::new();
                for i in self.valid_indices() {
                    let next = dictionary.len() as u32;
                    let index = *ids.entry(v[i].as_ref()).or_insert_with(|| {
                        dictionary.push(v[i].as_ref());
                        next
                    });
                    indices.push(index);
                }
                let mut bytes = Vec::new();
                bytes.extend_from_slice(&(dictionary.len() as u32).to_le_bytes());
                for text in dictionary {
                    put_bytes(&mut bytes, text.as_bytes())?;
                }
                for index in indices {
                    bytes.extend_from_slice(&index.to_le_bytes());
                }
                if bytes.len() < plain.len() {
                    (2, bytes)
                } else {
                    (0, plain)
                }
            }
            Data::Booleans(v) => {
                let mut bytes = vec![0; self.valid_indices().count().div_ceil(8)];
                for (index, i) in self.valid_indices().enumerate() {
                    if v[i] {
                        bytes[index / 8] |= 1 << (index % 8);
                    }
                }
                (3, bytes)
            }
            _ => (0, plain),
        };
        self.legacy_encoded_payload(codec, &encoded)
    }
    fn legacy_encoded_payload(&self, codec: u8, payload: &[u8]) -> Result<Vec<u8>> {
        let len = 2usize
            .checked_add(self.len.div_ceil(8))
            .and_then(|n| n.checked_add(payload.len()))
            .filter(|len| *len <= MAX_SEGMENT_BYTES)
            .ok_or_else(|| Error::Invalid("column exceeds segment budget".into()))?;
        let mut bytes = Vec::with_capacity(len);
        bytes.extend_from_slice(&[self.data_type() as u8, codec]);
        self.validity.write_into(self.len, &mut bytes);
        bytes.extend_from_slice(payload);
        Ok(bytes)
    }
}

#[cfg(test)]
mod append_encoding_tests {
    use super::*;
    #[test]
    fn appended_columns_match_legacy_bytes_for_nulls_codecs_and_integer_fallbacks() {
        let types = [
            DataType::Integer,
            DataType::Boolean,
            DataType::Float,
            DataType::Text,
            DataType::Blob,
        ];
        for count in [0, 1, 7, 1024, 2048] {
            let rows = (0..count)
                .map(|i| {
                    if i % 11 == 0 {
                        vec![Value::Null; 5]
                    } else {
                        vec![
                            Value::Integer(if i % 7 == 0 { i64::MIN } else { i as i64 }),
                            Value::Boolean(i % 2 == 0),
                            Value::Float(if i % 3 == 0 { -0.0 } else { 1.25 }),
                            Value::Text(format!("text {}", i % 5)),
                            Value::Blob(vec![i as u8; i % 9]),
                        ]
                    }
                })
                .collect::<Vec<_>>();
            let batch = ColumnBatch::from_rows(&types, &rows).unwrap();
            let mut reference = b"SEG1".to_vec();
            reference.extend_from_slice(&(count as u32).to_le_bytes());
            reference.extend_from_slice(&(types.len() as u16).to_le_bytes());
            for column in &batch.columns {
                put_bytes(&mut reference, &column.legacy_encode().unwrap()).unwrap();
            }
            assert_eq!(batch.encode().unwrap(), reference);
            assert_eq!(ColumnBatch::decode(&reference).unwrap(), batch);
        }
    }
}

#[cfg(test)]
mod reuse_dictionary_tests {
    use super::*;
    #[test]
    fn reused_dictionary_is_byte_identical_after_decode_null_patches_and_unused_entries() {
        let mut builder = RowBatchBuilder::new(&[DataType::Text], &[true], 1024).unwrap();
        for row in 0..1024 {
            let value = if row % 11 == 0 {
                Value::Null
            } else {
                Value::Text(["US", "CN", "", "unicode \u{4e2d}"][row % 4].into())
            };
            builder
                .push_record(&opendb_common::encode_record(&[value]).unwrap())
                .unwrap();
        }
        let batch = builder.finish().unwrap();
        let patched = batch
            .with_replaced_rows(&[(1, vec![Value::Null]), (2, vec![Value::Null])])
            .unwrap();
        let removed = batch
            .with_replaced_rows(
                &(0..1024)
                    .filter(|row| row % 4 == 1)
                    .map(|row| (row, vec![Value::Null]))
                    .collect::<Vec<_>>(),
            )
            .unwrap();
        for b in [
            batch.clone(),
            patched,
            removed,
            ColumnBatch::decode(&batch.encode().unwrap()).unwrap(),
        ] {
            let vector = &b.columns()[0];
            assert_eq!(vector.encode().unwrap(), vector.legacy_encode().unwrap());
        }
    }
}

#[cfg(test)]
mod deferred_cache_tests {
    use super::*;
    #[test]
    fn cache_readers_defer_unreferenced_columns_and_share_only_bounded_hot_vectors() {
        let types = [
            DataType::Integer,
            DataType::Integer,
            DataType::Integer,
            DataType::Integer,
            DataType::Text,
            DataType::Boolean,
            DataType::Float,
            DataType::Blob,
        ];
        let rows = (0..1024)
            .map(|i| {
                vec![
                    Value::Integer(i),
                    Value::Integer(i * 3),
                    Value::Integer(i * 5),
                    Value::Integer(-i),
                    if i % 3 == 0 {
                        Value::Null
                    } else {
                        Value::Text("中文 😀".into())
                    },
                    Value::Boolean(i % 2 == 0),
                    Value::Float(i as f64 / 3.0),
                    Value::Blob(vec![0, 255]),
                ]
            })
            .collect::<Vec<_>>();
        let original = ColumnBatch::from_rows(&types, &rows).unwrap();
        let encoded = original.encode().unwrap();
        let cache = original.cache_compacted().unwrap();
        let charge = cache.retained_bytes();
        let reader = cache.clone();
        assert_eq!(reader.columns()[2].integer_values().unwrap()[12], 60);
        assert!(
            matches!(&reader.columns[4].backing, Some(Backing::Encoded { decoded, .. }) if decoded.get().is_none())
        );
        assert_eq!(
            reader.columns[4].text_value(1).unwrap().unwrap().as_ref(),
            "中文 😀"
        );
        assert!(
            matches!(&reader.columns[4].backing, Some(Backing::Encoded { decoded, .. }) if decoded.get().is_some())
        );
        // The cache template is not decoded by its readers, nor by reader clones.
        assert_eq!(cache.retained_bytes(), charge);
        let other = reader.clone();
        assert!(
            matches!(&other.columns[4].backing, Some(Backing::Encoded { decoded, .. }) if decoded.get().is_none())
        );
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(&reader.row(i).unwrap(), row);
        }
        assert_eq!(reader.encode().unwrap(), encoded);
        let changed = reader.with_replaced_rows(&[(1, rows[2].clone())]).unwrap();
        assert_eq!(changed.row(1).unwrap(), rows[2]);
        assert_eq!(cache.row(1).unwrap(), rows[1]);
    }
}

#[cfg(test)]
mod validated_encoding_tests {
    use super::*;
    #[test]
    fn exact_validated_bytes_are_shared_and_replacements_cannot_reuse_stale_encoding() {
        let rows = vec![
            vec![Value::Text("old".into())],
            vec![Value::Null],
            vec![Value::Text("old".into())],
        ];
        let original = ColumnBatch::decode(
            &ColumnBatch::from_rows(&[DataType::Text], &rows)
                .unwrap()
                .encode()
                .unwrap(),
        )
        .unwrap();
        let source = original.columns[0].validated_encoding.as_ref().unwrap();
        let cached = original.cache_compacted().unwrap();
        let Some(Backing::Encoded { bytes, .. }) = &cached.columns[0].backing else {
            panic!("encoded text expected")
        };
        assert!(Arc::ptr_eq(source, bytes));
        for batch in [&original, &cached] {
            let patched = batch
                .with_replaced_rows(&[(0, vec![Value::Text("new 中文".into())])])
                .unwrap();
            assert!(patched.columns[0].validated_encoding.is_none());
            let again = patched.cache_compacted().unwrap();
            assert_eq!(again.row(0).unwrap(), vec![Value::Text("new 中文".into())]);
            assert_eq!(batch.row(0).unwrap(), rows[0]);
            assert_eq!(again.encode().unwrap(), patched.encode().unwrap());
        }
        let mut bad = original.encode().unwrap();
        bad.push(0);
        assert!(ColumnBatch::decode(&bad).is_err());
    }
}

#[cfg(test)]
mod cached_bounds_tests {
    use super::*;
    #[test]
    fn metadata_bounds_do_not_decode_deferred_payloads_and_replacements_clear_them() {
        let rows = (0..1024)
            .map(|i| vec![Value::Integer(i * i); 4])
            .collect::<Vec<_>>();
        let batch = ColumnBatch::from_rows(&[DataType::Integer; 4], &rows)
            .unwrap()
            .cache_compacted()
            .unwrap();
        let reader = batch.clone();
        let vector = &reader.columns[3];
        assert_eq!(vector.integer_bounds().unwrap(), Some((0, 1_046_529)));
        assert!(
            matches!(&vector.backing,Some(Backing::Encoded{decoded,..}) if decoded.get().is_none())
        );
        let patched = reader
            .with_replaced_rows(&[(0, vec![Value::Integer(-9000); 4])])
            .unwrap();
        assert_eq!(
            patched.columns[3].integer_bounds().unwrap(),
            Some((-9000, 1_046_529))
        );
        assert_eq!(
            batch.columns[3].integer_bounds().unwrap(),
            Some((0, 1_046_529))
        );
    }
}

#[cfg(test)]
mod compact_dictionary_tests {
    use super::*;
    fn fixture() -> ColumnBatch {
        let rows = (0..1024)
            .map(|i| {
                vec![match i % 4 {
                    0 => Value::Text("US".into()),
                    1 => Value::Text("中文 😀".into()),
                    2 => Value::Text("".into()),
                    _ => Value::Null,
                }]
            })
            .collect::<Vec<_>>();
        ColumnBatch::decode(
            &ColumnBatch::from_rows(&[DataType::Text], &rows)
                .unwrap()
                .encode()
                .unwrap(),
        )
        .unwrap()
    }
    #[test]
    fn dictionary_cache_serves_typed_reads_without_row_arc_expansion_and_preserves_bytes() {
        let source = fixture();
        let bytes = source.encode().unwrap();
        let cached = source.cache_compacted().unwrap();
        let charge = cached.retained_bytes();
        assert!(charge < source.retained_bytes());
        let reader = cached.clone();
        for row in 0..1024 {
            assert_eq!(reader.row(row).unwrap(), source.row(row).unwrap());
            assert_eq!(
                reader.columns[0].text_value(row).unwrap(),
                source.columns[0].text_value(row).unwrap()
            );
        }
        assert!(reader.columns[0].text_dictionary().is_some());
        assert!(
            matches!(&reader.columns[0].backing,Some(Backing::Dictionary{reader,..}) if reader.get().is_none_or(|reader|reader.expanded.get().is_none()))
        );
        for value in [Value::Null, Value::Text("CN".into())] {
            for nulls in [false, true] {
                for descending in [false, true] {
                    for row in 0..4 {
                        assert_eq!(
                            reader.columns[0]
                                .compare_value(row, &value, nulls, descending)
                                .unwrap(),
                            source.columns[0]
                                .compare_value(row, &value, nulls, descending)
                                .unwrap()
                        );
                    }
                }
            }
        }
        assert_eq!(reader.encode().unwrap(), bytes);
        assert_eq!(cached.retained_bytes(), charge);
        assert!(
            matches!(&reader.clone().columns[0].backing,Some(Backing::Dictionary{reader,..}) if reader.get().is_none_or(|reader|reader.expanded.get().is_none()))
        );
        assert!(reader.columns[0].text_value(1024).is_err());
    }
    #[test]
    fn dictionary_replacements_and_null_allocations_remain_immutable_and_conservatively_charged() {
        let source = fixture();
        let cached = source.cache_compacted().unwrap();
        let patched = cached
            .with_replaced_rows(&[(0, vec![Value::Text("new".into())]), (1, vec![Value::Null])])
            .unwrap();
        assert_eq!(cached.row(0).unwrap(), source.row(0).unwrap());
        assert_eq!(patched.row(0).unwrap(), vec![Value::Text("new".into())]);
        assert_eq!(
            ColumnBatch::decode(&patched.encode().unwrap()).unwrap(),
            patched
        );
        let nulled = source
            .with_replaced_rows(
                &(0..1024)
                    .map(|row| (row, vec![Value::Null]))
                    .collect::<Vec<_>>(),
            )
            .unwrap();
        let vector = &nulled.columns[0];
        let Data::Text(texts) = &vector.data else {
            unreachable!()
        };
        let mut seen = std::collections::HashSet::new();
        let (values, codes) = vector.dictionary.as_ref().unwrap();
        let reference = vector.validity.capacity()
            + texts.capacity() * std::mem::size_of::<Arc<str>>()
            + values.capacity() * std::mem::size_of::<Arc<str>>()
            + codes.capacity() * 4
            + texts
                .iter()
                .chain(values)
                .filter(|text| seen.insert(Arc::as_ptr(text) as *const () as usize))
                .map(|text| string_charge(text))
                .sum::<usize>();
        assert!(vector.retained_bytes() >= reference);
        assert_eq!(
            nulled.cache_compacted().unwrap().row(0).unwrap(),
            vec![Value::Null]
        );
    }
}

#[cfg(test)]
mod recent_text_tests {
    use super::*;
    #[test]
    fn recent_text_interning_matches_canonical_bytes_and_checks_repeated_values() {
        let rows = [
            Some("a"),
            Some("a"),
            None,
            Some("a"),
            Some("b"),
            Some("b"),
            Some("a"),
            Some(""),
        ]
        .into_iter()
        .map(|v| vec![v.map_or(Value::Null, |v| Value::Text(v.into()))])
        .collect::<Vec<_>>();
        let mut builder = RowBatchBuilder::new(&[DataType::Text], &[true], rows.len()).unwrap();
        for row in &rows {
            builder
                .push_record(&opendb_common::encode_record(row).unwrap())
                .unwrap();
        }
        let batch = builder.finish().unwrap();
        let reference = ColumnBatch::from_rows(&[DataType::Text], &rows).unwrap();
        assert_eq!(batch.encode().unwrap(), reference.encode().unwrap());
        assert_eq!(
            ColumnBatch::decode(&batch.encode().unwrap()).unwrap(),
            reference
        );
        let mut builder = RowBatchBuilder::new(&[DataType::Text], &[true], 2).unwrap();
        builder
            .push_record(&opendb_common::encode_record(&rows[0]).unwrap())
            .unwrap();
        let mut bad = opendb_common::encode_record(&rows[0]).unwrap();
        *bad.last_mut().unwrap() = 0xff;
        assert!(builder.push_record(&bad).is_err());
        assert!(builder.finish().is_err());
    }
}

#[cfg(test)]
mod sequence_cache_tests {
    use super::*;
    #[test]
    fn exact_sequences_are_lossless_bounded_and_reader_local_with_overflow_null_fallbacks() {
        for values in [
            vec![],
            vec![i64::MIN],
            vec![i64::MAX],
            vec![0, 0, 0],
            vec![10, 7, 4, 1, -2],
            vec![i64::MIN, i64::MIN + 1, i64::MIN + 2],
            vec![
                -8_000_000_000_000_000_000,
                -4_000_000_000_000_000_000,
                0,
                4_000_000_000_000_000_000,
                8_000_000_000_000_000_000,
            ],
            vec![i64::MIN, i64::MAX],
            vec![1, 2, 4],
        ] {
            let rows = values
                .iter()
                .map(|v| vec![Value::Integer(*v)])
                .collect::<Vec<_>>();
            let source = ColumnBatch::from_rows(&[DataType::Integer], &rows).unwrap();
            let cached = source.cache_compacted().unwrap();
            let before = cached.retained_bytes();
            let reader = cached.clone();
            for (i, row) in rows.iter().enumerate() {
                assert_eq!(reader.row(i).unwrap(), *row);
            }
            assert_eq!(cached.retained_bytes(), before);
            if let Some(Backing::Sequence { decoded, .. }) = &reader.columns[0].backing {
                assert!(decoded.get().is_none());
                assert_eq!(reader.columns[0].integer_values().unwrap(), values);
                assert!(decoded.get().is_some());
                let clone = reader.clone();
                assert!(
                    matches!(&clone.columns[0].backing,Some(Backing::Sequence {decoded,..}) if decoded.get().is_none())
                );
            }
            assert_eq!(reader.encode().unwrap(), source.encode().unwrap());
            if !rows.is_empty() {
                let changed = reader
                    .with_replaced_rows(&[(0, vec![Value::Null])])
                    .unwrap();
                assert_eq!(changed.row(0).unwrap(), vec![Value::Null]);
                assert_eq!(cached.row(0).unwrap(), rows[0]);
            }
        }
        let rows = vec![
            vec![Value::Integer(0)],
            vec![Value::Null],
            vec![Value::Integer(2)],
        ];
        let cached = ColumnBatch::from_rows(&[DataType::Integer], &rows)
            .unwrap()
            .cache_compacted()
            .unwrap();
        assert!(!matches!(
            &cached.columns[0].backing,
            Some(Backing::Sequence { .. })
        ));
        let source = ColumnBatch::decode(
            &ColumnBatch::from_rows(
                &[DataType::Text],
                &vec![vec![Value::Text("same".into())]; 1024],
            )
            .unwrap()
            .encode()
            .unwrap(),
        )
        .unwrap();
        let cached = source.cache_compacted().unwrap();
        let charge = cached.retained_bytes();
        assert!(cached.columns[0].has_text_dictionary());
        assert_eq!(cached.retained_bytes(), charge);
        assert!(
            matches!(&cached.columns[0].backing,Some(Backing::Dictionary {reader,..}) if reader.get().is_none())
        );
    }
}

#[cfg(test)]
mod compact_integer_working_set_tests {
    use super::*;

    #[test]
    fn compact_integers_leave_shared_slots_for_wide_random_ids() {
        let types = vec![DataType::Integer; 6];
        let rows = (0..2048u64)
            .map(|i| {
                vec![
                    Value::Integer((i % 5) as i64),
                    Value::Integer((i % 3) as i64),
                    Value::Integer((i % 7) as i64),
                    Value::Integer(i.wrapping_mul(0x9e3779b97f4a7c15) as i64),
                    Value::Integer(i.wrapping_mul(0xd6e8feb86659fd93) as i64),
                    Value::Integer(i.wrapping_mul(0xa0761d6478bd642f) as i64),
                ]
            })
            .collect::<Vec<_>>();
        let bytes = ColumnBatch::from_rows(&types, &rows)
            .unwrap()
            .encode()
            .unwrap();
        let decoded = ColumnBatch::decode(&bytes).unwrap();
        let cache = decoded.cache_compacted().unwrap();
        for vector in &cache.columns[..3] {
            assert!(
                matches!(&vector.backing, Some(Backing::Encoded { decoded, .. }) if decoded.get().is_none())
            );
        }
        for vector in &cache.columns[3..] {
            assert!(matches!(&vector.backing, Some(Backing::Shared(_))));
        }
        assert!(cache.retained_bytes() < decoded.retained_bytes() * 3 / 4);
        assert_eq!(cache.encode().unwrap(), bytes);
        // Encoding unchanged data must not populate deferred reader cells.
        for vector in &cache.columns[..3] {
            assert!(
                matches!(&vector.backing, Some(Backing::Encoded { decoded, .. }) if decoded.get().is_none())
            );
        }
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(cache.row(i).unwrap(), *row);
        }
    }

    #[test]
    fn exact_byte_reuse_preserves_nulls_extremes_and_invalidates_changed_cells() {
        let types = [
            DataType::Integer,
            DataType::Text,
            DataType::Blob,
            DataType::Float,
        ];
        let rows = vec![
            vec![
                Value::Integer(i64::MIN),
                Value::Text("中文\0😀".into()),
                Value::Blob(vec![0, 255]),
                Value::Float(-0.0),
            ],
            vec![
                Value::Integer(i64::MAX),
                Value::Null,
                Value::Null,
                Value::Float(1.25),
            ],
        ];
        let bytes = ColumnBatch::from_rows(&types, &rows)
            .unwrap()
            .encode()
            .unwrap();
        let decoded = ColumnBatch::decode(&bytes).unwrap();
        let cache = decoded.cache_compacted().unwrap();
        assert_eq!(decoded.encode().unwrap(), bytes);
        assert_eq!(cache.encode().unwrap(), bytes);
        let replacement = vec![
            Value::Integer(42),
            Value::Text("changed".into()),
            Value::Blob(vec![9]),
            Value::Null,
        ];
        let patched = cache
            .with_replaced_rows(&[(0, replacement.clone())])
            .unwrap();
        let roundtrip = ColumnBatch::decode(&patched.encode().unwrap()).unwrap();
        assert_eq!(roundtrip.row(0).unwrap(), replacement);
        assert_eq!(roundtrip.row(1).unwrap(), rows[1]);
        assert_eq!(cache.encode().unwrap(), bytes);
        assert!(ColumnBatch::decode(&bytes[..bytes.len() - 1]).is_err());
    }
}

#[cfg(test)]
mod sparse_payload_tests {
    use super::*;
    #[test]
    fn sparse_numeric_patch_keeps_text_dictionary_deferred_and_exact_budget() {
        let types = [
            DataType::Integer,
            DataType::Text,
            DataType::Integer,
            DataType::Float,
        ];
        let mut rows = (0..128)
            .map(|i| {
                vec![
                    Value::Integer(i),
                    Value::Text(if i % 2 == 0 { "中文\0😀" } else { "same" }.into()),
                    Value::Integer(i * 13),
                    Value::Float(-0.0),
                ]
            })
            .collect::<Vec<_>>();
        let source = ColumnBatch::decode(
            &ColumnBatch::from_rows(&types, &rows)
                .unwrap()
                .encode()
                .unwrap(),
        )
        .unwrap();
        let cached = source.cache_compacted().unwrap();
        rows[7][2] = Value::Null;
        rows[8][2] = Value::Integer(i64::MAX);
        rows[8][3] = Value::Float(0.0);
        let patched = cached
            .with_replaced_rows(&[(7, rows[7].clone()), (8, rows[8].clone())])
            .unwrap();
        assert!(
            matches!(&patched.columns[1].backing,Some(Backing::Dictionary{reader,..}) if reader.get().is_none())
        );
        let expected = ColumnBatch::from_rows(&types, &rows).unwrap();
        assert_eq!(patched.payload_bytes, expected.payload_bytes);
        assert_eq!(patched.encode().unwrap(), expected.encode().unwrap());
        assert_eq!(patched.columns[3].value(8).unwrap(), Value::Float(0.0));
        assert_eq!(patched.columns[3].value(7).unwrap(), Value::Float(-0.0));
        assert_eq!(cached.columns[3].value(8).unwrap(), Value::Float(-0.0));
        let mut builder = RowBatchBuilder::new(&types, &[false, false, true, false], 128).unwrap();
        for row in &rows {
            builder
                .push_record(&opendb_common::encode_record(row).unwrap())
                .unwrap();
        }
        builder
            .with_batch(|batch| {
                assert_eq!(batch.payload_bytes, expected.payload_bytes);
                Ok(())
            })
            .unwrap();
        builder
            .push_record(&opendb_common::encode_record(&rows[7]).unwrap())
            .unwrap();
        let one = builder.finish().unwrap();
        assert_eq!(
            one.payload_bytes,
            rows[7].iter().map(value_bytes).sum::<usize>()
        );
    }
}

#[cfg(test)]
mod shared_wide_id_tests {
    use super::*;
    #[test]
    fn repeated_wide_ids_share_decoded_values_without_expanding_narrow_filters() {
        let rows = (0..2048u64)
            .map(|i| {
                vec![
                    Value::Integer((i % 5) as i64),
                    Value::Integer(
                        ((i / 2).wrapping_mul(0x9e3779b97f4a7c15) & i64::MAX as u64) as i64,
                    ),
                ]
            })
            .collect::<Vec<_>>();
        let bytes = ColumnBatch::from_rows(&[DataType::Integer; 2], &rows)
            .unwrap()
            .encode()
            .unwrap();
        let decoded = ColumnBatch::decode(&bytes).unwrap();
        let len = decoded.columns[1]
            .validated_encoding
            .as_ref()
            .unwrap()
            .len();
        assert!((2048 * 4..2048 * 6).contains(&len));
        let cached = decoded.cache_compacted().unwrap();
        assert!(
            matches!(&cached.columns[0].backing,Some(Backing::Encoded {decoded,..}) if decoded.get().is_none())
        );
        assert!(matches!(
            &cached.columns[1].backing,
            Some(Backing::Shared(_))
        ));
        assert_eq!(cached.encode().unwrap(), bytes);
        let charge = cached.retained_bytes();
        let reader = cached.clone();
        assert_eq!(
            reader.columns[1].integer_values().unwrap()[17],
            match rows[17][1] {
                Value::Integer(v) => v,
                _ => unreachable!(),
            }
        );
        assert_eq!(cached.retained_bytes(), charge);
    }
}
