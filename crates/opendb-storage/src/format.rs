use opendb_common::{Error, PageId, Result, crc32c, crc32c_page_masked};

pub const PAGE_SIZE: usize = 4096;
pub const PAGE_HEADER_SIZE: usize = 32;
pub const MAX_PAYLOAD: usize = PAGE_SIZE - PAGE_HEADER_SIZE;
pub const FORMAT_VERSION: u32 = 1;
pub(crate) const FEATURE_ENCRYPTED: u64 = 2048;
pub(crate) const KNOWN_FEATURES: u64 = 8191;
const HEADER_MAGIC: &[u8; 8] = b"OPENDB01";
const PAGE_MAGIC: &[u8; 8] = b"ODBPAGE1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    pub id: PageId,
    pub kind: u16,
    pub payload: Vec<u8>,
}

impl Page {
    pub fn new(id: PageId, kind: u16, payload: Vec<u8>) -> Result<Self> {
        if id < 2 || payload.len() > MAX_PAYLOAD {
            return Err(Error::Invalid(
                "reserved page ID or oversized payload".into(),
            ));
        }
        Ok(Self { id, kind, payload })
    }

    #[cfg(test)]
    pub(crate) fn encode(&self) -> Result<[u8; PAGE_SIZE]> {
        let mut bytes = [0; PAGE_SIZE];
        self.encode_into(&mut bytes)?;
        Ok(bytes)
    }

    pub(crate) fn encode_into(&self, bytes: &mut [u8; PAGE_SIZE]) -> Result<()> {
        if self.id < 2 || self.payload.len() > MAX_PAYLOAD {
            return Err(Error::Invalid(
                "reserved page ID or oversized payload".into(),
            ));
        }
        bytes[..8].copy_from_slice(PAGE_MAGIC);
        bytes[8..16].copy_from_slice(&self.id.to_le_bytes());
        bytes[16..18].copy_from_slice(&self.kind.to_le_bytes());
        bytes[18..20].fill(0);
        bytes[20..24].copy_from_slice(&(self.payload.len() as u32).to_le_bytes());
        bytes[24..32].fill(0);
        let end = 32 + self.payload.len();
        bytes[32..end].copy_from_slice(&self.payload);
        if end < PAGE_SIZE {
            bytes[end..].fill(0);
        }
        let crc = crc32c(bytes);
        bytes[28..32].copy_from_slice(&crc.to_le_bytes());
        Ok(())
    }

    #[inline]
    pub(crate) fn validated_header(
        bytes: &[u8; PAGE_SIZE],
        expected: PageId,
    ) -> Result<(u16, usize)> {
        if &bytes[..8] != PAGE_MAGIC || u64_at(bytes, 8) != expected {
            return Err(Error::Corrupt(format!(
                "page {expected}: checksum, magic or ID mismatch"
            )));
        }
        let len = u32_at(bytes, 20) as usize;
        if len > MAX_PAYLOAD || expected < 2 {
            return Err(Error::Corrupt(format!(
                "page {expected}: invalid length or padding"
            )));
        }
        Ok((u16::from_le_bytes([bytes[16], bytes[17]]), len))
    }
    pub(crate) fn validate_slice(
        bytes: &[u8; PAGE_SIZE],
        expected: PageId,
    ) -> Result<(u16, usize)> {
        let checksum = u32_at(bytes, 28);
        if crc32c_page_masked(bytes) != checksum
            || &bytes[..8] != PAGE_MAGIC
            || u64_at(bytes, 8) != expected
        {
            return Err(Error::Corrupt(format!(
                "page {expected}: checksum, magic or ID mismatch"
            )));
        }
        if bytes[18..20] != [0; 2] || bytes[24..28] != [0; 4] {
            return Err(Error::Unsupported("page flags or reserved fields".into()));
        }
        let len = u32_at(bytes, 20) as usize;
        if len > MAX_PAYLOAD || !is_all_zero(&bytes[32 + len..]) {
            return Err(Error::Corrupt(format!(
                "page {expected}: invalid length or padding"
            )));
        }
        if expected < 2 {
            return Err(Error::Invalid(
                "reserved page ID or oversized payload".into(),
            ));
        }
        Ok((u16::from_le_bytes([bytes[16], bytes[17]]), len))
    }
    /// Validate the complete canonical image without materializing a payload Vec.
    pub(crate) fn validate_image(bytes: [u8; PAGE_SIZE], expected: PageId) -> Result<()> {
        Self::validate_slice(&bytes, expected).map(|_| ())
    }
    pub(crate) fn decode_from_slice(bytes: &[u8; PAGE_SIZE], expected: PageId) -> Result<Self> {
        let (kind, len) = Self::validate_slice(bytes, expected)?;
        Self::new(expected, kind, bytes[32..32 + len].to_vec())
    }
    pub(crate) fn decode(bytes: [u8; PAGE_SIZE], expected: PageId) -> Result<Self> {
        Self::decode_from_slice(&bytes, expected)
    }
}

pub(crate) fn encode_page(
    cipher: Option<&crate::crypto::PageCipher>,
    page: &Page,
) -> Result<[u8; PAGE_SIZE]> {
    let mut bytes = [0; PAGE_SIZE];
    encode_page_into(cipher, page, &mut bytes)?;
    Ok(bytes)
}

pub(crate) fn encode_page_into(
    cipher: Option<&crate::crypto::PageCipher>,
    page: &Page,
    bytes: &mut [u8; PAGE_SIZE],
) -> Result<()> {
    if let Some(cipher) = cipher {
        cipher.encrypt_page_into(page.id, page.kind, &page.payload, bytes)
    } else {
        page.encode_into(bytes)
    }
}

pub(crate) fn decode_page(
    cipher: Option<&crate::crypto::PageCipher>,
    bytes: [u8; PAGE_SIZE],
    expected: PageId,
) -> Result<Page> {
    if let Some(cipher) = cipher {
        let (kind, payload) = cipher.decrypt_page(&bytes, expected)?;
        Page::new(expected, kind, payload)
    } else {
        Page::decode(bytes, expected)
    }
}

pub(crate) fn validate_page_image(
    cipher: Option<&crate::crypto::PageCipher>,
    bytes: [u8; PAGE_SIZE],
    expected: PageId,
) -> Result<()> {
    if let Some(cipher) = cipher {
        cipher.validate_page(&bytes, expected)
    } else {
        Page::validate_image(bytes, expected)
    }
}

#[inline]
pub(crate) fn is_all_zero(bytes: &[u8]) -> bool {
    let (chunks, remainder) = bytes.as_chunks::<8>();
    let mut acc = 0u64;
    for chunk in chunks {
        acc |= u64::from_ne_bytes(*chunk);
    }
    let mut tail = 0u8;
    for &b in remainder {
        tail |= b;
    }
    acc == 0 && tail == 0
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Header {
    pub uuid: [u8; 16],
    pub features: u64,
    pub catalog_root: u64,
    pub generation: u64,
    pub page_count: u64,
    pub key_check: [u8; 16],
}

impl Header {
    pub fn encode(&self) -> [u8; PAGE_SIZE] {
        let mut bytes = [0; PAGE_SIZE];
        bytes[..8].copy_from_slice(HEADER_MAGIC);
        bytes[8..12].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        bytes[12..16].copy_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
        bytes[16..32].copy_from_slice(&self.uuid);
        let flags = self.features | u64::from(self.catalog_root != 0);
        bytes[32..40].copy_from_slice(&flags.to_le_bytes());
        if self.catalog_root != 0 {
            bytes[40..48].copy_from_slice(&self.catalog_root.to_le_bytes());
        }
        if flags & FEATURE_ENCRYPTED != 0 {
            bytes[48..64].copy_from_slice(&self.key_check);
        }
        bytes[64..72].copy_from_slice(&self.generation.to_le_bytes());
        bytes[72..80].copy_from_slice(&self.page_count.to_le_bytes());
        let crc = crc32c(&bytes[..PAGE_SIZE - 4]);
        bytes[PAGE_SIZE - 4..].copy_from_slice(&crc.to_le_bytes());
        bytes
    }

    pub fn decode(bytes: &[u8; PAGE_SIZE]) -> Result<Self> {
        if &bytes[..8] != HEADER_MAGIC
            || crc32c(&bytes[..PAGE_SIZE - 4]) != u32_at(bytes, PAGE_SIZE - 4)
        {
            return Err(Error::Corrupt(
                "superblock checksum or magic mismatch".into(),
            ));
        }
        if u32_at(bytes, 8) != FORMAT_VERSION || u32_at(bytes, 12) != PAGE_SIZE as u32 {
            return Err(Error::Unsupported("file version or page size".into()));
        }
        let flags = u64_at(bytes, 32);
        let catalog_root = u64_at(bytes, 40);
        if flags & !KNOWN_FEATURES != 0
            || (flags & 1 == 0) != (catalog_root == 0)
            || (flags & FEATURE_ENCRYPTED == 0 && !is_all_zero(&bytes[48..64]))
            || !is_all_zero(&bytes[80..PAGE_SIZE - 4])
        {
            return Err(Error::Unsupported(
                "superblock flags or reserved fields".into(),
            ));
        }
        let page_count = u64_at(bytes, 72);
        if page_count < 2 || page_count.checked_mul(PAGE_SIZE as u64).is_none() {
            return Err(Error::Corrupt("invalid page count".into()));
        }
        if catalog_root != 0 && (catalog_root < 2 || catalog_root >= page_count) {
            return Err(Error::Corrupt(
                "catalog root outside allocated range".into(),
            ));
        }
        let mut uuid = [0; 16];
        uuid.copy_from_slice(&bytes[16..32]);
        let mut key_check = [0; 16];
        if flags & FEATURE_ENCRYPTED != 0 {
            key_check.copy_from_slice(&bytes[48..64]);
        }
        Ok(Self {
            uuid,
            features: flags & !1,
            catalog_root,
            generation: u64_at(bytes, 64),
            page_count,
            key_check,
        })
    }
}

fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().expect("fixed layout"))
}

fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().expect("fixed layout"))
}

#[cfg(test)]
mod image_validation_tests {
    use super::*;
    fn decode_reference(mut bytes: [u8; PAGE_SIZE], expected: PageId) -> Result<Page> {
        let checksum = u32_at(&bytes, 28);
        bytes[28..32].fill(0);
        if crc32c(&bytes) != checksum || &bytes[..8] != PAGE_MAGIC || u64_at(&bytes, 8) != expected
        {
            return Err(Error::Corrupt(format!(
                "page {expected}: checksum, magic or ID mismatch"
            )));
        }
        if bytes[18..20] != [0; 2] || bytes[24..28] != [0; 4] {
            return Err(Error::Unsupported("page flags or reserved fields".into()));
        }
        let len = u32_at(&bytes, 20) as usize;
        if len > MAX_PAYLOAD || bytes[32 + len..].iter().any(|b| *b != 0) {
            return Err(Error::Corrupt(format!(
                "page {expected}: invalid length or padding"
            )));
        }
        Page::new(
            expected,
            u16::from_le_bytes([bytes[16], bytes[17]]),
            bytes[32..32 + len].to_vec(),
        )
    }
    #[test]
    fn image_validation_matches_original_decoder_for_corruption_and_canonical_boundaries() {
        for len in [0, 1, 31, 32, 1024, MAX_PAYLOAD] {
            let image = Page::new(7, 6, vec![0x93; len]).unwrap().encode().unwrap();
            assert!(Page::validate_image(image, 7).is_ok());
            for offset in 0..PAGE_SIZE {
                let mut bad = image;
                bad[offset] ^= 1;
                assert_eq!(
                    Page::validate_image(bad, 7).map_err(|e| e.to_string()),
                    decode_reference(bad, 7)
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                );
                // Valid CRC with semantically invalid metadata or padding must still fail.
                bad[28..32].fill(0);
                let crc = crc32c(&bad);
                bad[28..32].copy_from_slice(&crc.to_le_bytes());
                assert_eq!(
                    Page::validate_image(bad, 7).map_err(|e| e.to_string()),
                    decode_reference(bad, 7)
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                );
            }
            for id in [0, 1, 2, 7, u64::MAX] {
                assert_eq!(
                    Page::validate_image(image, id).map_err(|e| e.to_string()),
                    decode_reference(image, id)
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                );
            }
            assert_eq!(
                Page::decode_from_slice(&image, 7).unwrap(),
                Page::decode(image, 7).unwrap()
            );
        }
    }
}
