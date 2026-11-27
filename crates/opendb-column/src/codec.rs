use opendb_common::{
    DataType, Decoder, Error, RecordValue, Result, Value, put_bytes, visit_record,
};
use std::sync::{Arc, OnceLock};

pub const MAX_BATCH_ROWS: usize = 2048;
pub const MAX_SEGMENT_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq)]
enum Data {
    Integers(Vec<i64>),
    Booleans(Vec<bool>),
    Floats(Vec<f64>),
    Text(Vec<Arc<str>>),
    Blobs(Vec<Vec<u8>>),
}

#[derive(Debug)]
struct DictionaryData {
    values: Vec<Arc<str>>,
    codes: Vec<u16>,
}
#[derive(Debug)]
struct DictionaryReader {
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
    Sequence {
        start: i64,
        step: i64,
        decoded: OnceLock<Box<ColumnVector>>,
    },
    Encoded {
        bytes: Arc<[u8]>,
        decoded: OnceLock<Box<ColumnVector>>,
    },
}
impl Clone for Backing {
    fn clone(&self) -> Self {
        match self {
            Self::Dictionary { data, .. } => Self::Dictionary {
                data: data.clone(),
                reader: OnceLock::new(),
            },
            Self::Shared(vector) => Self::Shared(vector.clone()),
            Self::Sequence { start, step, .. } => Self::Sequence {
                start: *start,
                step: *step,
                decoded: OnceLock::new(),
            },
            Self::Encoded { bytes, .. } => Self::Encoded {
                bytes: bytes.clone(),
                decoded: OnceLock::new(),
            },
        }
    }
}
#[derive(Clone, Debug)]
pub struct ColumnVector {
    data: Data,
    backing: Option<Backing>,
    // Exact immutable column bytes retained only after the full decoder succeeds.
    validated_encoding: Option<Arc<[u8]>>,
    validity: Vec<u8>,
    len: usize,
    dictionary: Option<(Vec<Arc<str>>, Vec<u32>)>,
    bounds: OnceLock<Option<(i64, i64)>>,
}
impl PartialEq for ColumnVector {
    fn eq(&self, other: &Self) -> bool {
        self.resolved().data == other.resolved().data
            && self.validity == other.validity
            && self.len == other.len
    }
}
impl ColumnVector {
    fn resolved(&self) -> &Self {
        match &self.backing {
            None => self,
            Some(Backing::Dictionary { data, reader }) => {
                let reader = reader.get_or_init(|| {
                    Box::new(DictionaryReader {
                        codes: data.codes.iter().map(|code| u32::from(*code)).collect(),
                        expanded: OnceLock::new(),
                    })
                });
                reader.expanded.get_or_init(|| {
                    let empty: Arc<str> = Arc::from("");
                    let values = (0..self.len)
                        .map(|row| {
                            if self.validity[row / 8] & (1 << (row % 8)) == 0 {
                                empty.clone()
                            } else {
                                data.values[data.codes[row] as usize].clone()
                            }
                        })
                        .collect();
                    Box::new(Self {
                        data: Data::Text(values),
                        backing: None,
                        validated_encoding: None,
                        validity: self.validity.clone(),
                        len: self.len,
                        dictionary: Some((data.values.clone(), reader.codes.clone())),
                        bounds: OnceLock::new(),
                    })
                })
            }
            Some(Backing::Shared(vector)) => vector,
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
        }
    }
    pub fn from_values(data_type: DataType, values: &[Value]) -> Result<Self> {
        Self::from_refs(data_type, values.len(), values.iter())
    }
    fn from_refs<'a>(
        data_type: DataType,
        len: usize,
        values: impl Iterator<Item = &'a Value> + Clone,
    ) -> Result<Self> {
        if len > MAX_BATCH_ROWS {
            return Err(Error::Invalid("column batch exceeds 2048 rows".into()));
        }
        let mut expanded = 0usize;
        for value in values.clone() {
            expanded = expanded
                .checked_add(value_bytes(value))
                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                .ok_or_else(|| Error::Invalid("expanded column exceeds 16 MiB".into()))?;
        }
        let mut validity = vec![0; len.div_ceil(8)];
        for (i, value) in values.clone().enumerate() {
            if let Some(ty) = value.data_type() {
                if ty != data_type {
                    return Err(Error::Invalid("column vector type mismatch".into()));
                }
                validity[i / 8] |= 1 << (i % 8);
            }
        }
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
                        64 + data.values.capacity() * std::mem::size_of::<Arc<str>>()
                            + data.codes.capacity() * 2
                            + data
                                .values
                                .iter()
                                .map(|value| string_charge(value))
                                .sum::<usize>()
                            + reader.get().map_or(0, |reader| {
                                64 + reader.codes.capacity() * 4
                                    + reader.expanded.get().map_or(0, |vector| {
                                        std::mem::size_of::<ColumnVector>()
                                            + vector.retained_bytes()
                                    })
                            })
                    }
                    Backing::Shared(vector) => {
                        std::mem::size_of::<ColumnVector>() + 32 + vector.retained_bytes()
                    }
                    Backing::Sequence { decoded, .. } => decoded.get().map_or(0, |vector| {
                        std::mem::size_of::<ColumnVector>() + vector.retained_bytes()
                    }),
                    Backing::Encoded { bytes, decoded } => {
                        bytes.len()
                            + 32
                            + decoded.get().map_or(0, |vector| {
                                std::mem::size_of::<ColumnVector>() + vector.retained_bytes()
                            })
                    }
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
                                .filter(|(row, _)| self.validity[*row / 8] & (1 << (*row % 8)) == 0)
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
    pub fn null_count(&self) -> usize {
        self.len
            - self
                .validity
                .iter()
                .map(|b| b.count_ones() as usize)
                .sum::<usize>()
    }
    /// Raw typed values; consult validity before using a row's value.
    pub fn integer_values(&self) -> Result<&[i64]> {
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
    pub fn integer_bounds(&self) -> Result<Option<(i64, i64)>> {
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
    /// Segment-local codes. Codes in NULL rows are unspecified; codes from
    /// different vectors must be mapped through their own dictionary values.
    pub fn text_dictionary(&self) -> Option<(&[Arc<str>], &[u32])> {
        if let Some(Backing::Dictionary { data, reader }) = &self.backing {
            let reader = reader.get_or_init(|| {
                Box::new(DictionaryReader {
                    codes: data.codes.iter().map(|code| u32::from(*code)).collect(),
                    expanded: OnceLock::new(),
                })
            });
            return Some((&data.values, &reader.codes));
        }
        if self.backing.is_some() {
            return self.resolved().text_dictionary();
        }
        self.dictionary
            .as_ref()
            .map(|(dictionary, codes)| (dictionary.as_slice(), codes.as_slice()))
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
        Ok(self.validity[index / 8] & (1 << (index % 8)) == 0)
    }
    #[inline]
    pub fn value(&self, index: usize) -> Result<Value> {
        if let Some(Backing::Sequence { start, step, .. }) = &self.backing {
            self.is_null(index)?;
            return Ok(Value::Integer(
                (*start as i128 + *step as i128 * index as i128) as i64,
            ));
        }
        if matches!(&self.backing, Some(Backing::Dictionary { .. })) {
            return Ok(self
                .text_value(index)?
                .map_or(Value::Null, |value| Value::Text(value.to_string())));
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
        if let (Some(Backing::Dictionary { data, .. }), Value::Text(expected)) =
            (&self.backing, expected)
            && !self.is_null(row)?
        {
            let order = data.values[data.codes[row] as usize]
                .as_ref()
                .cmp(expected.as_str());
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
    /// Borrows the immutable shared text without allocating an owned Value.
    /// Typed execution may clone its Arc to retain a dictionary entry across
    /// batches. NULL returns None; a non-text vector or invalid index is an error.
    #[inline]
    pub fn text_value(&self, index: usize) -> Result<Option<&Arc<str>>> {
        if let Some(Backing::Dictionary { data, .. }) = &self.backing {
            return if self.is_null(index)? {
                Ok(None)
            } else {
                Ok(Some(&data.values[data.codes[index] as usize]))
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
        let bit = 1 << (row % 8);
        if matches!(value, Value::Null) {
            self.validity[row / 8] &= !bit;
        } else {
            self.validity[row / 8] |= bit;
        }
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
            return Ok(self
                .text_value(row)?
                .is_some_and(|old| old.as_ref() == value));
        }
        if let (Some(Backing::Sequence { .. }), RecordValue::Integer(value)) =
            (&self.backing, value)
        {
            return Ok(self.value(row)? == Value::Integer(value));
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
            DataType::Text => self.text_value(row)?.expect("nonnull text").len(),
            DataType::Blob => match &self.resolved().data {
                Data::Blobs(values) => values[row].len(),
                _ => unreachable!("blob type"),
            },
        })
    }
    fn value_payload_bytes(&self) -> usize {
        if matches!(&self.backing, Some(Backing::Sequence { .. })) {
            return self.len * 8;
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
        (0..self.len).filter(|i| self.validity[i / 8] & (1 << (i % 8)) != 0)
    }
    #[cfg(test)]
    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.encode_into(&mut bytes)?;
        Ok(bytes)
    }
    fn encode_into(&self, output: &mut Vec<u8>) -> Result<()> {
        // Exact immutable bytes have already passed the complete decoder.
        // A replacement always clears this field before changing a cell.
        // Reusing them also leaves deferred, unrelated columns undecoded.
        if let Some(bytes) = &self.validated_encoding {
            output.extend_from_slice(bytes);
            return Ok(());
        }
        if let Some(Backing::Encoded { bytes, .. }) = &self.backing {
            output.extend_from_slice(bytes);
            return Ok(());
        }
        if self.backing.is_some() {
            return self.resolved().encode_into(output);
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
                return self.encoded_payload(1, &delta, output);
            }
            let mut plain = Vec::with_capacity(count * 8);
            for row in self.valid_indices() {
                plain.extend_from_slice(&values[row].to_le_bytes());
            }
            return self.encoded_payload(0, &plain, output);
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
                    return self.encoded_payload(2, &payload, output);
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
        self.encoded_payload(codec, &encoded, output)
    }
    fn encoded_payload(&self, codec: u8, payload: &[u8], bytes: &mut Vec<u8>) -> Result<()> {
        let len = 2usize
            .checked_add(self.validity.len())
            .and_then(|n| n.checked_add(payload.len()))
            .filter(|len| *len <= MAX_SEGMENT_BYTES)
            .ok_or_else(|| Error::Invalid("column exceeds segment budget".into()))?;
        bytes.reserve(len);
        bytes.extend_from_slice(&[self.data_type() as u8, codec]);
        bytes.extend_from_slice(&self.validity);
        bytes.extend_from_slice(payload);
        Ok(())
    }
    pub(crate) fn decode(bytes: &[u8], rows: usize) -> Result<Self> {
        Self::decode_inner(bytes, rows, true)
    }
    fn decode_inner(bytes: &[u8], rows: usize, retain_encoding: bool) -> Result<Self> {
        if rows > MAX_BATCH_ROWS {
            return Err(Error::Corrupt("oversized column batch".into()));
        }
        let mut d = Decoder::new(bytes);
        let data_type = DataType::from_tag(d.u8()?)?;
        let codec = d.u8()?;
        let validity = d.take(rows.div_ceil(8))?.to_vec();
        if !rows.is_multiple_of(8) && validity.last().is_some_and(|b| *b >> (rows % 8) != 0) {
            return Err(Error::Corrupt("nonzero validity padding".into()));
        }
        let count: usize = validity.iter().map(|b| b.count_ones() as usize).sum();
        let valid = || (0..rows).filter(|i| validity[i / 8] & (1 << (i % 8)) != 0);
        // Decode directly into typed arrays. Avoid the former Value -> nullable
        // Value -> from_values conversion, which rescanned and copied each column.
        let mut dictionary_state = None;
        let data = match (data_type, codec) {
            (DataType::Integer, 1) => {
                let mut values = vec![0; rows];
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
                    values[row] = value;
                }
                Data::Integers(values)
            }
            (DataType::Text, 2) => {
                let dictionary_len = d.u32()? as usize;
                if dictionary_len > count {
                    return Err(Error::Corrupt("oversized string dictionary".into()));
                }
                let mut dictionary: Vec<Arc<str>> = Vec::with_capacity(dictionary_len);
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
                let mut values = vec![0; rows];
                for row in valid() {
                    values[row] =
                        i64::from_le_bytes(d.take(8)?.try_into().expect("checked length"));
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
        let mut vector = Self {
            data,
            backing: None,
            validated_encoding: None,
            validity,
            len: rows,
            dictionary: dictionary_state,
            bounds: OnceLock::new(),
        };
        if vector.expanded_bytes() > MAX_SEGMENT_BYTES {
            return Err(Error::Corrupt("expanded column exceeds 16 MiB".into()));
        }
        if retain_encoding {
            vector.validated_encoding = Some(Arc::from(bytes));
        }
        Ok(vector)
    }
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
    nullable: Vec<bool>,
    capacity: usize,
    rows: usize,
    expanded: usize,
    empty_text: Arc<str>,
    text_intern: Vec<std::collections::HashMap<Arc<str>, u32>>,
    last_text_code: Vec<Option<u32>>,
    failed: bool,
}
impl RowBatchBuilder {
    pub fn new(types: &[DataType], nullable: &[bool], capacity: usize) -> Result<Self> {
        if types.is_empty()
            || types.len() > 256
            || nullable.len() != types.len()
            || capacity > MAX_BATCH_ROWS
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
                validity: vec![0; capacity.div_ceil(8)],
                len: 0,
                dictionary: (*ty == DataType::Text)
                    .then(|| (Vec::new(), Vec::with_capacity(capacity))),
                bounds: OnceLock::new(),
            })
            .collect();
        Ok(Self {
            columns,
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
        })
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
                column.validity[self.rows / 8] |= 1 << (self.rows % 8);
            }
        }
        decoder.finish()?;
        self.rows += 1;
        Ok(())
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
        for column in &mut self.columns {
            column.len = self.rows;
            column.validity.truncate(self.rows.div_ceil(8));
        }
        let batch = ColumnBatch {
            columns: std::mem::take(&mut self.columns),
            rows: self.rows,
            payload_bytes: self.expanded,
        };
        let result = visitor(&batch);
        self.columns = batch.columns;
        let result = result?;
        for column in &mut self.columns {
            match &mut column.data {
                Data::Integers(v) => v.clear(),
                Data::Booleans(v) => v.clear(),
                Data::Floats(v) => v.clear(),
                Data::Text(v) => v.clear(),
                Data::Blobs(v) => v.clear(),
            }
            column.len = 0;
            column.validity.resize(self.capacity.div_ceil(8), 0);
            column.validity.fill(0);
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
        for column in &mut self.columns {
            column.len = self.rows;
            column.validity.truncate(self.rows.div_ceil(8));
        }
        Ok(ColumnBatch {
            columns: self.columns,
            rows: self.rows,
            payload_bytes: self.expanded,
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
        let mut expanded = 0usize;
        for value in rows.iter().flatten() {
            expanded = expanded
                .checked_add(value_bytes(value))
                .filter(|n| *n <= MAX_SEGMENT_BYTES)
                .ok_or_else(|| Error::Invalid("expanded batch exceeds 16 MiB".into()))?;
        }
        if types.is_empty() || types.len() > 256 || rows.len() > MAX_BATCH_ROWS {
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
        let mut hot = 0;
        let mut columns = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            let column = column.resolved();
            let cached_bounds = if column.data_type() == DataType::Integer {
                Some(column.integer_bounds()?)
            } else {
                None
            };
            let backing = if let Some((start, step)) = column.exact_sequence() {
                Backing::Sequence {
                    start,
                    step,
                    decoded: OnceLock::new(),
                }
            } else if column.data_type() == DataType::Integer
                && hot < 3
                // Low-domain integers can occupy one byte per row on disk.
                // Keeping them expanded just because they precede a wide ID
                // wastes the bounded cache and causes sequential-scan churn.
                // Wide IDs still benefit from sharing when their delta bytes
                // cost at least half the decoded vector. Narrow filter fields
                // remain compact so the full scan working set stays bounded.
                && column
                    .validated_encoding
                    .as_ref()
                    .is_none_or(|bytes| bytes.len() >= column.len * 4)
            {
                hot += 1;
                let mut shared = column.clone();
                // The decoded shared vector no longer needs the duplicate bytes.
                shared.validated_encoding = None;
                Backing::Shared(Arc::new(shared))
            } else if let Some((values, codes)) = &column.dictionary {
                // Private immutable dictionary, fully checked by the original
                // decoder/builder; keep codes rather than a per-row Arc vector.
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
                            u16::try_from(*code).map_err(|_| {
                                Error::Corrupt("cached dictionary code exceeds 16 bits".into())
                            })
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                Backing::Dictionary {
                    data: Arc::new(DictionaryData {
                        values: values.clone(),
                        codes: packed,
                    }),
                    reader: OnceLock::new(),
                }
            } else {
                let bytes = if let Some(bytes) = &column.validated_encoding {
                    // These exact bytes already passed all decoding checks. No
                    // encode/decode round trip or weaker unchecked reader needed.
                    bytes.clone()
                } else {
                    let mut bytes = Vec::new();
                    column.encode_into(&mut bytes)?;
                    ColumnVector::decode_inner(&bytes, self.rows, false)?;
                    Arc::from(bytes)
                };
                Backing::Encoded {
                    bytes,
                    decoded: OnceLock::new(),
                }
            };
            let data = match column.data_type() {
                DataType::Integer => Data::Integers(Vec::new()),
                DataType::Boolean => Data::Booleans(Vec::new()),
                DataType::Float => Data::Floats(Vec::new()),
                DataType::Text => Data::Text(Vec::new()),
                DataType::Blob => Data::Blobs(Vec::new()),
            };
            columns.push(ColumnVector {
                data,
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
    pub fn row_count(&self) -> usize {
        self.rows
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
        if bytes.len() > MAX_SEGMENT_BYTES {
            return Err(Error::Corrupt("oversized column segment".into()));
        }
        let mut d = Decoder::new(bytes);
        if d.take(4)? != b"SEG1" {
            return Err(Error::Corrupt("column segment magic".into()));
        }
        let rows = d.u32()? as usize;
        let count = d.u16()? as usize;
        if rows > MAX_BATCH_ROWS || count == 0 || count > 256 {
            return Err(Error::Corrupt("column segment dimensions".into()));
        }
        let mut columns = Vec::new();
        let mut expanded = 0usize;
        for _ in 0..count {
            let column = ColumnVector::decode(d.bytes()?, rows)?;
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
            .checked_add(self.validity.len())
            .and_then(|n| n.checked_add(payload.len()))
            .filter(|len| *len <= MAX_SEGMENT_BYTES)
            .ok_or_else(|| Error::Invalid("column exceeds segment budget".into()))?;
        let mut bytes = Vec::with_capacity(len);
        bytes.extend_from_slice(&[self.data_type() as u8, codec]);
        bytes.extend_from_slice(&self.validity);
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
