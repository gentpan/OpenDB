//! Bounded full-page redo frames and a checksummed multi-commit WAL stream.
use opendb_common::{Decoder, Error, PageId, Result, crc32c};

pub const IMAGE_SIZE: usize = 4096;
pub const MAX_WAL_BYTES: usize = 64 * 1024 * 1024;
const PREFIX_SIZE: usize = 80;
const FOOTER_SIZE: usize = 12;
const MAGIC: &[u8; 8] = b"ODBWAL01";
const COMMIT: &[u8; 8] = b"COMMIT01";
pub const STREAM_MAGIC: &[u8; 8] = b"ODBWAL02";
pub const STREAM_HEADER_SIZE: usize = 16 + IMAGE_SIZE + 4;
pub const ENVELOPE_SIZE: usize = 28;
pub const PAGE_IMAGES_OFFSET: usize = PREFIX_SIZE + IMAGE_SIZE;
const ENVELOPE_MAGIC: &[u8; 8] = b"ODBTXN02";

pub struct Stream {
    pub base_header: [u8; IMAGE_SIZE],
    pub batches: Vec<Batch>,
    /// Exclusive end of the last complete transaction (or the stream header).
    pub committed_bytes: usize,
}

pub fn encode_stream_header(base_header: &[u8; IMAGE_SIZE]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(STREAM_HEADER_SIZE);
    bytes.extend_from_slice(STREAM_MAGIC);
    bytes.extend_from_slice(&2u32.to_le_bytes());
    bytes.extend_from_slice(&(IMAGE_SIZE as u32).to_le_bytes());
    bytes.extend_from_slice(base_header);
    bytes.extend_from_slice(&crc32c(&bytes).to_le_bytes());
    bytes
}

/// Protect the length separately: a damaged length must not turn an acknowledged
/// complete transaction into an apparently incomplete, discardable tail.
pub fn wrap_frame(frame: &[u8]) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(envelope_size(frame.len())?);
    write_envelope(&mut bytes, frame.len());
    bytes.extend_from_slice(frame);
    Ok(bytes)
}
fn envelope_size(frame_len: usize) -> Result<usize> {
    ENVELOPE_SIZE
        .checked_add(frame_len)
        .filter(|n| *n <= MAX_WAL_BYTES - STREAM_HEADER_SIZE)
        .ok_or_else(|| Error::Invalid("transaction exceeds WAL stream budget".into()))
}
fn write_envelope(bytes: &mut Vec<u8>, frame_len: usize) {
    bytes.extend_from_slice(ENVELOPE_MAGIC);
    let len = frame_len as u64;
    bytes.extend_from_slice(&len.to_le_bytes());
    bytes.extend_from_slice(&(!len).to_le_bytes());
    let crc = crc32c(bytes);
    bytes.extend_from_slice(&crc.to_le_bytes());
}

/// Decode every complete frame before replay. Only a physically incomplete final
/// envelope/payload may be ignored. Complete corrupt frames fail closed.
pub fn decode_stream(bytes: &[u8]) -> Result<Option<Stream>> {
    if bytes.len() > MAX_WAL_BYTES {
        return Err(Error::Corrupt("oversized WAL stream".into()));
    }
    if bytes.len() < STREAM_HEADER_SIZE {
        return Ok(None);
    }
    if &bytes[..8] != STREAM_MAGIC {
        return Err(Error::Corrupt("WAL stream magic".into()));
    }
    let mut d = Decoder::new(&bytes[8..16]);
    if d.u32()? != 2 || d.u32()? != IMAGE_SIZE as u32 {
        return Err(Error::Unsupported("WAL stream version or page size".into()));
    }
    let crc_at = STREAM_HEADER_SIZE - 4;
    if crc32c(&bytes[..crc_at])
        != u32::from_le_bytes(
            bytes[crc_at..STREAM_HEADER_SIZE]
                .try_into()
                .expect("length"),
        )
    {
        return Err(Error::Corrupt("WAL stream header checksum".into()));
    }
    let mut base_header = [0; IMAGE_SIZE];
    base_header.copy_from_slice(&bytes[16..crc_at]);
    let mut stream = Stream {
        base_header,
        batches: Vec::new(),
        committed_bytes: STREAM_HEADER_SIZE,
    };
    let mut offset = STREAM_HEADER_SIZE;
    while offset < bytes.len() {
        let tail = &bytes[offset..];
        if tail.len() < ENVELOPE_SIZE {
            break;
        }
        if &tail[..8] != ENVELOPE_MAGIC
            || crc32c(&tail[..24]) != u32::from_le_bytes(tail[24..28].try_into().expect("length"))
        {
            return Err(Error::Corrupt(
                "WAL frame envelope checksum or magic".into(),
            ));
        }
        let len = u64::from_le_bytes(tail[8..16].try_into().expect("length"));
        let complement = u64::from_le_bytes(tail[16..24].try_into().expect("length"));
        if complement != !len
            || len < (PREFIX_SIZE + IMAGE_SIZE + FOOTER_SIZE) as u64
            || len > (MAX_WAL_BYTES - STREAM_HEADER_SIZE - ENVELOPE_SIZE) as u64
        {
            return Err(Error::Corrupt("WAL frame envelope length".into()));
        }
        let end = offset
            .checked_add(ENVELOPE_SIZE + len as usize)
            .filter(|n| *n <= MAX_WAL_BYTES)
            .ok_or_else(|| Error::Corrupt("WAL stream extent".into()))?;
        if end > bytes.len() {
            break;
        }
        let batch = decode(&bytes[offset + ENVELOPE_SIZE..end])?
            .ok_or_else(|| Error::Corrupt("complete envelope contains incomplete frame".into()))?;
        stream.batches.push(batch);
        stream.committed_bytes = end;
        offset = end;
    }
    Ok(Some(stream))
}

#[derive(Clone, Debug)]
pub struct Batch {
    pub uuid: [u8; 16],
    pub base_generation: u64,
    pub target_generation: u64,
    pub page_count: u64,
    pub catalog_root: PageId,
    pub header_slot: u64,
    pub header: [u8; IMAGE_SIZE],
    pub pages: Vec<(PageId, [u8; IMAGE_SIZE])>,
}

pub fn encode(batch: &Batch) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(frame_size(batch.pages.len())?);
    write_frame(batch, &mut bytes);
    Ok(bytes)
}
/// Same canonical frame and independent envelope checksum, one allocation and
/// no complete-frame copy. Decoders and durability protocol are unchanged.
pub fn encode_wrapped(batch: &Batch) -> Result<Vec<u8>> {
    let frame_len = frame_size(batch.pages.len())?;
    let mut bytes = Vec::with_capacity(envelope_size(frame_len)?);
    write_envelope(&mut bytes, frame_len);
    write_frame(batch, &mut bytes);
    Ok(bytes)
}
fn write_frame(batch: &Batch, bytes: &mut Vec<u8>) {
    let start = bytes.len();
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&1u32.to_le_bytes());
    bytes.extend_from_slice(&(IMAGE_SIZE as u32).to_le_bytes());
    bytes.extend_from_slice(&batch.uuid);
    for n in [
        batch.base_generation,
        batch.target_generation,
        batch.page_count,
        batch.catalog_root,
        batch.header_slot,
    ] {
        bytes.extend_from_slice(&n.to_le_bytes());
    }
    bytes.extend_from_slice(&(batch.pages.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&batch.header);
    for (id, page) in &batch.pages {
        bytes.extend_from_slice(&id.to_le_bytes());
        bytes.extend_from_slice(page);
    }
    bytes.extend_from_slice(COMMIT);
    let crc = crc32c(&bytes[start..]);
    bytes.extend_from_slice(&crc.to_le_bytes());
}

fn frame_size(pages: usize) -> Result<usize> {
    pages
        .checked_mul(8 + IMAGE_SIZE)
        .and_then(|n| n.checked_add(PREFIX_SIZE + IMAGE_SIZE + FOOTER_SIZE))
        .filter(|n| *n <= MAX_WAL_BYTES)
        .ok_or_else(|| Error::Invalid("transaction WAL limit is 64 MiB".into()))
}

/// None means an empty or incomplete, uncommitted tail. Complete corrupt frames fail closed.
pub fn decode(bytes: &[u8]) -> Result<Option<Batch>> {
    if bytes.len() > MAX_WAL_BYTES {
        return Err(Error::Corrupt("oversized WAL".into()));
    }
    if bytes.len() < PREFIX_SIZE {
        return Ok(None);
    }
    let mut d = Decoder::new(bytes);
    if d.take(8)? != MAGIC {
        return Err(Error::Corrupt("WAL magic".into()));
    }
    if d.u32()? != 1 || d.u32()? != IMAGE_SIZE as u32 {
        return Err(Error::Unsupported("WAL version or page size".into()));
    }
    let mut uuid = [0; 16];
    uuid.copy_from_slice(d.take(16)?);
    let base_generation = d.u64()?;
    let target_generation = d.u64()?;
    let page_count = d.u64()?;
    let catalog_root = d.u64()?;
    let header_slot = d.u64()?;
    let count = d.u32()? as usize;
    if d.u32()? != 0 || header_slot > 1 || base_generation.checked_add(1) != Some(target_generation)
    {
        return Err(Error::Corrupt("invalid WAL header".into()));
    }
    let expected =
        frame_size(count).map_err(|_| Error::Corrupt("invalid WAL frame length".into()))?;
    if bytes.len() < expected {
        return Ok(None);
    }
    if bytes.len() != expected || &bytes[expected - 12..expected - 4] != COMMIT {
        return Err(Error::Corrupt("WAL commit marker or trailing bytes".into()));
    }
    let stored = u32::from_le_bytes(bytes[expected - 4..].try_into().expect("length checked"));
    if crc32c(&bytes[..expected - 4]) != stored {
        return Err(Error::Corrupt("WAL checksum".into()));
    }
    let mut header = [0; IMAGE_SIZE];
    header.copy_from_slice(d.take(IMAGE_SIZE)?);
    // The frame extent and CRC are validated before allocating by this count.
    let mut pages = Vec::with_capacity(count);
    for _ in 0..count {
        let id = d.u64()?;
        let mut image = [0; IMAGE_SIZE];
        image.copy_from_slice(d.take(IMAGE_SIZE)?);
        pages.push((id, image));
    }
    Ok(Some(Batch {
        uuid,
        base_generation,
        target_generation,
        page_count,
        catalog_root,
        header_slot,
        header,
        pages,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn sample() -> Batch {
        Batch {
            uuid: [7; 16],
            base_generation: 1,
            target_generation: 2,
            page_count: 3,
            catalog_root: 0,
            header_slot: 1,
            header: [0; IMAGE_SIZE],
            pages: vec![(2, [1; IMAGE_SIZE])],
        }
    }
    #[test]
    fn frame_round_trip_and_truncated_tails() {
        let bytes = encode(&sample()).unwrap();
        let batch = decode(&bytes).unwrap().unwrap();
        assert_eq!(batch.pages, sample().pages);
        for len in [0, 1, 79, 80, 90, 4096, bytes.len() - 1] {
            assert!(decode(&bytes[..len]).unwrap().is_none());
        }
    }
    #[test]
    fn complete_frame_corruption_fails_closed() {
        let bytes = encode(&sample()).unwrap();
        for offset in [0, 100, bytes.len() - 12, bytes.len() - 1] {
            let mut damaged = bytes.clone();
            damaged[offset] ^= 1;
            assert!(decode(&damaged).is_err());
        }
    }
    #[test]
    fn malicious_count_is_bounded_before_allocation() {
        let mut bytes = encode(&sample()).unwrap();
        bytes[72..76].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode(&bytes).is_err());
    }

    #[test]
    fn stream_keeps_complete_prefix_at_every_truncation_of_final_transaction() {
        let mut bytes = encode_stream_header(&[0; IMAGE_SIZE]);
        let first = wrap_frame(&encode(&sample()).unwrap()).unwrap();
        bytes.extend_from_slice(&first);
        let boundary = bytes.len();
        let mut second = sample();
        second.base_generation = 2;
        second.target_generation = 3;
        let last = wrap_frame(&encode(&second).unwrap()).unwrap();
        bytes.extend_from_slice(&last);
        for len in 0..last.len() {
            let stream = decode_stream(&bytes[..boundary + len]).unwrap().unwrap();
            assert_eq!(stream.batches.len(), 1, "tail length {len}");
            assert_eq!(stream.committed_bytes, boundary);
        }
        assert_eq!(decode_stream(&bytes).unwrap().unwrap().batches.len(), 2);
        for len in [0, 7, 16, STREAM_HEADER_SIZE - 1] {
            assert!(decode_stream(&bytes[..len]).unwrap().is_none());
        }
        // Legacy readers must reject a live new stream, not clear its commits.
        assert!(decode(&bytes).is_err());
    }

    #[test]
    fn stream_corruption_cannot_disguise_a_complete_commit_as_a_short_tail() {
        let mut bytes = encode_stream_header(&[0; IMAGE_SIZE]);
        bytes.extend_from_slice(&wrap_frame(&encode(&sample()).unwrap()).unwrap());
        for offset in (0..ENVELOPE_SIZE).map(|i| STREAM_HEADER_SIZE + i).chain([
            0,
            8,
            16,
            STREAM_HEADER_SIZE - 1,
            STREAM_HEADER_SIZE + ENVELOPE_SIZE + 72,
            bytes.len() - 1,
        ]) {
            let mut damaged = bytes.clone();
            damaged[offset] ^= 1;
            assert!(decode_stream(&damaged).is_err(), "offset {offset}");
        }
        let start = STREAM_HEADER_SIZE;
        bytes[start + 8..start + 16].copy_from_slice(&u64::MAX.to_le_bytes());
        bytes[start + 16..start + 24].copy_from_slice(&0u64.to_le_bytes());
        let crc = crc32c(&bytes[start..start + 24]);
        bytes[start + 24..start + 28].copy_from_slice(&crc.to_le_bytes());
        assert!(decode_stream(&bytes).is_err());
    }
    #[test]
    fn one_buffer_encoding_is_byte_identical_and_keeps_both_checksums() {
        for count in [0, 1, 17, 128] {
            let mut batch = sample();
            batch.page_count = count as u64 + 3;
            batch.pages = (0..count)
                .map(|n| (n as u64 + 2, [n as u8; IMAGE_SIZE]))
                .collect();
            let legacy = wrap_frame(&encode(&batch).unwrap()).unwrap();
            let encoded = encode_wrapped(&batch).unwrap();
            assert_eq!(encoded, legacy);
            let mut stream = encode_stream_header(&[0; IMAGE_SIZE]);
            stream.extend_from_slice(&encoded);
            let decoded = decode_stream(&stream).unwrap().unwrap();
            assert_eq!(decoded.batches.len(), 1);
            assert_eq!(decoded.batches[0].pages, batch.pages);
            for offset in [0, 8, 16, 24, ENVELOPE_SIZE, encoded.len() - 1] {
                let mut bad = stream.clone();
                bad[STREAM_HEADER_SIZE + offset] ^= 1;
                assert!(decode_stream(&bad).is_err());
            }
            for missing in [1, 7, 12, ENVELOPE_SIZE] {
                let decoded = decode_stream(&stream[..stream.len() - missing])
                    .unwrap()
                    .unwrap();
                assert!(decoded.batches.is_empty());
            }
        }
        assert!(envelope_size(usize::MAX).is_err());
        assert!(envelope_size(MAX_WAL_BYTES).is_err());
    }
}
