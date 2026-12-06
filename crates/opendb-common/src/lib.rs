#![deny(unsafe_code)]
//! Shared identifiers, errors and hardware-accelerated / portable CRC32C.

use std::{fmt, io};

mod control;
mod crc;
mod value;
pub use control::{CancellationToken, sort_with_cancellation};
pub use crc::{crc32c, crc32c_append, crc32c_page_masked};
pub use value::{
    DataType, Decoder, RecordValue, Value, decode_record, encode_record, encode_record_refs,
    encode_record_values, put_bytes, visit_record,
};

pub type PageId = u64;
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Locked,
    Cancelled,
    Corrupt(String),
    Unsupported(String),
    Invalid(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Locked => write!(f, "database is already locked"),
            Self::Cancelled => write!(f, "query cancelled"),
            Self::Corrupt(s) => write!(f, "corrupt database: {s}"),
            Self::Unsupported(s) => write!(f, "unsupported: {s}"),
            Self::Invalid(s) => write!(f, "invalid argument: {s}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}
