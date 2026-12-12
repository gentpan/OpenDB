//! Owned overflow chains. Logical bytes are checked in addition to page CRCs.
use super::*;
use std::borrow::Cow;
pub const OVERFLOW_PAGE_KIND: u16 = 12;
pub const MAX_LOGICAL_RECORD: usize = 8 * 1024 * 1024;
const MAGIC: &[u8; 4] = b"OVR1";
const CHUNK: usize = MAX_PAYLOAD - 28;
pub(super) fn stored_len(value: &[u8]) -> usize {
    if value.len() > MAX_RECORD_SIZE || value.starts_with(MAGIC) {
        32
    } else {
        value.len()
    }
}
pub(super) fn store_value<'a>(
    store: &mut impl PageStore,
    table: u64,
    value: &'a [u8],
) -> Result<Cow<'a, [u8]>> {
    if value.len() > MAX_LOGICAL_RECORD {
        return Err(Error::Invalid("record exceeds 8 MiB logical limit".into()));
    }
    if value.len() <= MAX_RECORD_SIZE && !value.starts_with(MAGIC) {
        return Ok(Cow::Borrowed(value));
    }
    let count = value.len().max(1).div_ceil(CHUNK);
    let ids = (0..count)
        .map(|_| store.allocate_page())
        .collect::<Result<Vec<_>>>()?;
    for (i, id) in ids.iter().enumerate() {
        let mut payload = Vec::with_capacity(28 + CHUNK.min(value.len() - i * CHUNK));
        payload.extend_from_slice(b"OVP1");
        payload.extend_from_slice(&table.to_le_bytes());
        payload.extend_from_slice(&ids[0].to_le_bytes());
        payload.extend_from_slice(&ids.get(i + 1).copied().unwrap_or(0).to_le_bytes());
        payload.extend_from_slice(&value[i * CHUNK..value.len().min((i + 1) * CHUNK)]);
        store.write_owned_page(Page {
            id: *id,
            kind: OVERFLOW_PAGE_KIND,
            payload,
        })?;
    }
    let mut stub = Vec::with_capacity(32);
    stub.extend_from_slice(MAGIC);
    stub.extend_from_slice(&table.to_le_bytes());
    stub.extend_from_slice(&(value.len() as u64).to_le_bytes());
    stub.extend_from_slice(&ids[0].to_le_bytes());
    stub.extend_from_slice(&opendb_common::crc32c(value).to_le_bytes());
    Ok(Cow::Owned(stub))
}
pub(super) fn load_value<'a>(
    store: &mut impl PageStore,
    table: u64,
    bytes: &'a [u8],
) -> Result<Cow<'a, [u8]>> {
    if !bytes.starts_with(MAGIC) {
        return Ok(Cow::Borrowed(bytes));
    }
    if bytes.len() != 32 {
        return Err(Error::Corrupt("invalid overflow stub".into()));
    }
    let mut d = Decoder::new(&bytes[4..]);
    if d.u64()? != table {
        return Err(Error::Corrupt("overflow owner mismatch".into()));
    }
    let length = d.u64()?;
    if length > MAX_LOGICAL_RECORD as u64 {
        return Err(Error::Corrupt("overflow record length".into()));
    }
    let first = d.u64()?;
    let checksum = d.u32()?;
    let mut out = Vec::with_capacity(length as usize);
    let mut id = first;
    let count = (length as usize).max(1).div_ceil(CHUNK);
    let mut visited = HashSet::new();
    for i in 0..count {
        if id < 2 || !visited.insert(id) {
            return Err(Error::Corrupt("overflow chain cycle or truncation".into()));
        }
        let page = store.read_page(id)?;
        if page.kind != OVERFLOW_PAGE_KIND || page.payload.len() < 28 {
            return Err(Error::Corrupt("invalid overflow page".into()));
        }
        let mut d = Decoder::new(&page.payload);
        if d.take(4)? != b"OVP1" || d.u64()? != table || d.u64()? != first {
            return Err(Error::Corrupt("overflow chain identity".into()));
        }
        id = d.u64()?;
        let chunk = &page.payload[28..];
        if chunk.len() != (length as usize - out.len()).min(CHUNK) || (i + 1 == count) != (id == 0)
        {
            return Err(Error::Corrupt("overflow chain length".into()));
        }
        out.extend_from_slice(chunk);
    }
    if opendb_common::crc32c(&out) != checksum {
        return Err(Error::Corrupt("overflow record checksum".into()));
    }
    Ok(Cow::Owned(out))
}

pub(super) fn collect_pages(
    store: &mut impl PageStore,
    table: u64,
    bytes: &[u8],
    out: &mut Vec<PageId>,
) -> Result<()> {
    if !bytes.starts_with(MAGIC) {
        return Ok(());
    }
    if bytes.len() != 32 {
        return Err(Error::Corrupt("invalid overflow stub".into()));
    }
    let mut d = Decoder::new(&bytes[4..]);
    if d.u64()? != table {
        return Err(Error::Corrupt("overflow owner mismatch".into()));
    }
    let length = d.u64()?;
    if length > MAX_LOGICAL_RECORD as u64 {
        return Err(Error::Corrupt("overflow record length".into()));
    }
    let first = d.u64()?;
    let _checksum = d.u32()?;
    let mut id = first;
    let count = (length as usize).max(1).div_ceil(CHUNK);
    let mut visited = HashSet::new();
    for i in 0..count {
        if id < 2 || !visited.insert(id) {
            return Err(Error::Corrupt("overflow chain cycle or truncation".into()));
        }
        let page = store.read_page(id)?;
        if page.kind != OVERFLOW_PAGE_KIND || page.payload.len() < 28 {
            return Err(Error::Corrupt("invalid overflow page".into()));
        }
        let mut d = Decoder::new(&page.payload);
        if d.take(4)? != b"OVP1" || d.u64()? != table || d.u64()? != first {
            return Err(Error::Corrupt("overflow chain identity".into()));
        }
        out.push(id);
        id = d.u64()?;
        if (i + 1 == count) != (id == 0) {
            return Err(Error::Corrupt("overflow chain length".into()));
        }
    }
    Ok(())
}
