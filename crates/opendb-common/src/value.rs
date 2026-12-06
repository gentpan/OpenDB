use crate::{Error, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum DataType {
    Integer = 1,
    Boolean = 2,
    Float = 3,
    Text = 4,
    Blob = 5,
}

impl DataType {
    pub fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            1 => Ok(Self::Integer),
            2 => Ok(Self::Boolean),
            3 => Ok(Self::Float),
            4 => Ok(Self::Text),
            5 => Ok(Self::Blob),
            _ => Err(Error::Corrupt(format!("unknown type tag {tag}"))),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Integer(i64),
    Boolean(bool),
    Float(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl Value {
    pub fn data_type(&self) -> Option<DataType> {
        match self {
            Self::Null => None,
            Self::Integer(_) => Some(DataType::Integer),
            Self::Boolean(_) => Some(DataType::Boolean),
            Self::Float(_) => Some(DataType::Float),
            Self::Text(_) => Some(DataType::Text),
            Self::Blob(_) => Some(DataType::Blob),
        }
    }
}

pub fn put_bytes(output: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| Error::Invalid("value exceeds u32 length".into()))?;
    output.extend_from_slice(&len.to_le_bytes());
    output.extend_from_slice(bytes);
    Ok(())
}

pub fn encode_record(values: &[Value]) -> Result<Vec<u8>> {
    encode_fields(values.iter().map(RecordValue::from))
}
/// Encodes borrowed fields without cloning owned text/blob values.
pub fn encode_record_refs(values: &[&Value]) -> Result<Vec<u8>> {
    encode_fields(values.iter().copied().map(RecordValue::from))
}
/// Encodes borrowed FFI/SQL record values directly without heap-allocated `Value`s.
pub fn encode_record_values(values: &[RecordValue<'_>]) -> Result<Vec<u8>> {
    encode_fields(values.iter().copied())
}
fn encode_fields<'a>(
    values: impl ExactSizeIterator<Item = RecordValue<'a>> + Clone,
) -> Result<Vec<u8>> {
    if values.len() > 256 {
        return Err(Error::Invalid("maximum 256 columns".into()));
    }
    let count = values.len();
    let mut capacity = 6usize + count;
    for value in values.clone() {
        let payload = match value {
            RecordValue::Null => 0,
            RecordValue::Integer(_) | RecordValue::Float(_) => 8,
            RecordValue::Boolean(_) => 1,
            RecordValue::Text(value) => {
                u32::try_from(value.len())
                    .map_err(|_| Error::Invalid("value exceeds u32 length".into()))?;
                4 + value.len()
            }
            RecordValue::Blob(value) => {
                u32::try_from(value.len())
                    .map_err(|_| Error::Invalid("value exceeds u32 length".into()))?;
                4 + value.len()
            }
        };
        capacity = capacity
            .checked_add(payload)
            .ok_or_else(|| Error::Invalid("record length overflow".into()))?;
    }
    let mut bytes = Vec::with_capacity(capacity);
    bytes.extend_from_slice(b"ROW1");
    bytes.extend_from_slice(&(count as u16).to_le_bytes());
    for value in values {
        bytes.push(value.data_type().map_or(0, |t| t as u8));
        match value {
            RecordValue::Null => {}
            RecordValue::Integer(v) => bytes.extend_from_slice(&v.to_le_bytes()),
            RecordValue::Boolean(v) => bytes.push(u8::from(v)),
            RecordValue::Float(v) => bytes.extend_from_slice(&v.to_le_bytes()),
            RecordValue::Text(v) => put_bytes(&mut bytes, v.as_bytes())?,
            RecordValue::Blob(v) => put_bytes(&mut bytes, v)?,
        }
    }
    Ok(bytes)
}

pub fn decode_record(bytes: &[u8]) -> Result<Vec<Value>> {
    let mut d = Decoder::new(bytes);
    if d.take(4)? != b"ROW1" {
        return Err(Error::Corrupt("record magic".into()));
    }
    let count = d.u16()?;
    if count > 256 {
        return Err(Error::Corrupt("record column count".into()));
    }
    let mut values = Vec::with_capacity(count as usize);
    for _ in 0..count {
        values.push(match d.u8()? {
            0 => Value::Null,
            1 => Value::Integer(i64::from_le_bytes(
                d.take(8)?.try_into().expect("length checked"),
            )),
            2 => match d.u8()? {
                0 => Value::Boolean(false),
                1 => Value::Boolean(true),
                _ => return Err(Error::Corrupt("invalid boolean".into())),
            },
            3 => Value::Float(f64::from_le_bytes(
                d.take(8)?.try_into().expect("length checked"),
            )),
            4 => Value::Text(d.string()?),
            5 => Value::Blob(d.bytes()?.to_vec()),
            tag => return Err(Error::Corrupt(format!("unknown value tag {tag}"))),
        });
    }
    d.finish()?;
    Ok(values)
}

/// A validated record field borrowed only during its visitor callback.
#[derive(Clone, Copy, Debug)]
pub enum RecordValue<'a> {
    Null,
    Integer(i64),
    Boolean(bool),
    Float(f64),
    Text(&'a str),
    Blob(&'a [u8]),
}
impl<'a> From<&'a Value> for RecordValue<'a> {
    fn from(value: &'a Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Integer(value) => Self::Integer(*value),
            Value::Boolean(value) => Self::Boolean(*value),
            Value::Float(value) => Self::Float(*value),
            Value::Text(value) => Self::Text(value),
            Value::Blob(value) => Self::Blob(value),
        }
    }
}

impl RecordValue<'_> {
    #[inline]
    pub fn data_type(self) -> Option<DataType> {
        match self {
            Self::Null => None,
            Self::Integer(_) => Some(DataType::Integer),
            Self::Boolean(_) => Some(DataType::Boolean),
            Self::Float(_) => Some(DataType::Float),
            Self::Text(_) => Some(DataType::Text),
            Self::Blob(_) => Some(DataType::Blob),
        }
    }
    #[inline]
    pub fn into_owned(self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Integer(v) => Value::Integer(v),
            Self::Boolean(v) => Value::Boolean(v),
            Self::Float(v) => Value::Float(v),
            Self::Text(v) => Value::Text(v.to_owned()),
            Self::Blob(v) => Value::Blob(v.to_vec()),
        }
    }
}
/// Validate every field, including UTF-8 in unprojected text, and trailing bytes.
/// Callers must not publish results until this function succeeds.
pub fn visit_record<'a>(
    bytes: &'a [u8],
    mut visitor: impl FnMut(usize, RecordValue<'a>) -> Result<()>,
) -> Result<usize> {
    let mut d = Decoder::new(bytes);
    if d.take(4)? != b"ROW1" {
        return Err(Error::Corrupt("record magic".into()));
    }
    let count = d.u16()? as usize;
    if count > 256 {
        return Err(Error::Corrupt("record column count".into()));
    }
    for index in 0..count {
        let value = match d.u8()? {
            0 => RecordValue::Null,
            1 => RecordValue::Integer(i64::from_le_bytes(
                d.take(8)?.try_into().expect("length checked"),
            )),
            2 => match d.u8()? {
                0 => RecordValue::Boolean(false),
                1 => RecordValue::Boolean(true),
                _ => return Err(Error::Corrupt("invalid boolean".into())),
            },
            3 => RecordValue::Float(f64::from_le_bytes(
                d.take(8)?.try_into().expect("length checked"),
            )),
            4 => RecordValue::Text(
                std::str::from_utf8(d.bytes()?)
                    .map_err(|_| Error::Corrupt("invalid UTF-8".into()))?,
            ),
            5 => RecordValue::Blob(d.bytes()?),
            tag => return Err(Error::Corrupt(format!("unknown value tag {tag}"))),
        };
        visitor(index, value)?;
    }
    d.finish()?;
    Ok(count)
}

/// Bounds-checked decoder. Persistent lengths never drive unchecked slicing.
pub struct Decoder<'a> {
    bytes: &'a [u8],
    offset: usize,
}
impl<'a> Decoder<'a> {
    #[inline]
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }
    #[inline]
    pub fn remaining(&self) -> &'a [u8] {
        &self.bytes[self.offset..]
    }
    #[inline]
    pub fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(len)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| Error::Corrupt("truncated encoded value".into()))?;
        let value = &self.bytes[self.offset..end];
        self.offset = end;
        Ok(value)
    }
    #[inline]
    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    #[inline]
    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().expect("length checked"),
        ))
    }
    #[inline]
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().expect("length checked"),
        ))
    }
    #[inline]
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("length checked"),
        ))
    }
    #[inline]
    pub fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = self.u32()? as usize;
        self.take(len)
    }
    pub fn string(&mut self) -> Result<String> {
        String::from_utf8(self.bytes()?.to_vec())
            .map_err(|_| Error::Corrupt("invalid UTF-8".into()))
    }
    #[inline]
    pub fn finish(self) -> Result<()> {
        if self.offset != self.bytes.len() {
            Err(Error::Corrupt("trailing encoded bytes".into()))
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn borrowed_encoder_preserves_all_bytes_limits_and_owned_inputs() {
        let row = vec![
            Value::Null,
            Value::Integer(i64::MIN),
            Value::Boolean(true),
            Value::Float(-0.0),
            Value::Text("网站\0abc".repeat(37)),
            Value::Blob(vec![0, 255, 1]),
        ];
        let original = row.clone();
        assert_eq!(
            encode_record(&row).unwrap(),
            encode_record_refs(&row.iter().collect::<Vec<_>>()).unwrap()
        );
        assert_eq!(row, original);
        for n in [0, 1, 256, 257] {
            let row = vec![Value::Null; n];
            let refs = row.iter().collect::<Vec<_>>();
            assert_eq!(
                encode_record(&row).is_ok(),
                encode_record_refs(&refs).is_ok()
            );
            if n <= 256 {
                assert_eq!(
                    encode_record(&row).unwrap(),
                    encode_record_refs(&refs).unwrap()
                );
            }
        }
    }
    #[test]
    fn borrowed_record_matches_owned_and_rejects_every_single_byte_corruption() {
        let values = vec![
            Value::Null,
            Value::Integer(i64::MIN),
            Value::Boolean(true),
            Value::Float(-0.0),
            Value::Text("网站\0".into()),
            Value::Blob(vec![0, 255]),
        ];
        let bytes = encode_record(&values).unwrap();
        let parse = |b: &[u8]| {
            let mut out = Vec::new();
            visit_record(b, |_, v| {
                out.push(v.into_owned());
                Ok(())
            })
            .map(|_| out)
        };
        assert_eq!(parse(&bytes).unwrap(), values);
        for n in 0..bytes.len() {
            assert!(parse(&bytes[..n]).is_err());
        }
        for i in 0..bytes.len() {
            for byte in [0, 1, 2, 127, 255] {
                let mut b = bytes.clone();
                b[i] = byte;
                let a = decode_record(&b);
                let c = parse(&b);
                assert_eq!(a.is_ok(), c.is_ok(), "offset {i}, byte {byte}");
                if let (Ok(a), Ok(c)) = (a, c) {
                    assert_eq!(encode_record(&a).unwrap(), encode_record(&c).unwrap());
                }
            }
        }
        let mut b = bytes;
        b.push(0);
        assert!(parse(&b).is_err());
    }
    #[test]
    fn typed_record_round_trip_and_every_truncation() {
        let values = vec![
            Value::Null,
            Value::Integer(i64::MIN),
            Value::Integer(i64::MAX),
            Value::Boolean(true),
            Value::Float(-0.125),
            Value::Text("网鱼\0OpenDB".into()),
            Value::Blob(vec![0, 255, 1]),
        ];
        let bytes = encode_record(&values).unwrap();
        assert_eq!(decode_record(&bytes).unwrap(), values);
        for len in 0..bytes.len() {
            assert!(decode_record(&bytes[..len]).is_err());
        }
        let mut trailing = bytes;
        trailing.push(0);
        assert!(decode_record(&trailing).is_err());
    }
    #[test]
    fn known_integer_wire_format() {
        assert_eq!(
            encode_record(&[Value::Integer(42), Value::Null]).unwrap(),
            vec![82, 79, 87, 49, 2, 0, 1, 42, 0, 0, 0, 0, 0, 0, 0, 0]
        );
    }
    #[test]
    fn malformed_boolean_and_untrusted_lengths() {
        assert!(decode_record(b"ROW1\x01\x00\x02\x02").is_err());
        assert!(decode_record(b"ROW1\x01\x00\x04\xff\xff\xff\xff").is_err());
        assert!(decode_record(b"ROW1\xff\xff").is_err());
    }
    #[test]
    fn encode_record_values_matches_encode_record_byte_for_byte() {
        let blob = [0u8, 1, 2, 255];
        let owned = vec![
            Value::Null,
            Value::Integer(-42),
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Float(3.5),
            Value::Text("host_0".into()),
            Value::Blob(blob.to_vec()),
        ];
        let borrowed: Vec<RecordValue<'_>> = vec![
            RecordValue::Null,
            RecordValue::Integer(-42),
            RecordValue::Boolean(false),
            RecordValue::Boolean(true),
            RecordValue::Float(3.5),
            RecordValue::Text("host_0"),
            RecordValue::Blob(&blob),
        ];
        assert_eq!(
            encode_record(&owned).unwrap(),
            encode_record_values(&borrowed).unwrap()
        );
    }
}
