//! Pure safe-Rust cryptographic primitives and page-level AEAD encryption.
//!
//! Implements FIPS 180-4 SHA-256, RFC 2104 HMAC-SHA256, RFC 2898 PBKDF2-HMAC-SHA256,
//! and RFC 8439 ChaCha20-Poly1305 AEAD for encrypting database pages at rest.

use crate::format::{MAX_PAYLOAD, PAGE_SIZE};
use opendb_common::{Error, PageId, Result};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

const PBKDF2_ITERATIONS: u32 = 100_000;
const ENCRYPTED_AAD_MAGIC: &[u8; 8] = b"ODBE0001";
const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;
const SEALED_LEN: usize = 4 + MAX_PAYLOAD; // kind (2B) + len (2B) + body (4064B)

static NONCE_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Secret key material used to open or create an encrypted OpenDB file.
#[derive(Clone, PartialEq, Eq)]
pub enum EncryptionKey {
    /// Human-readable passphrase stretched via PBKDF2-HMAC-SHA256 with the DB UUID as salt.
    Passphrase(String),
    /// Direct 256-bit key bound via HMAC-SHA256 to the database UUID.
    Raw([u8; 32]),
}

impl fmt::Debug for EncryptionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EncryptionKey(***)")
    }
}

impl Drop for EncryptionKey {
    fn drop(&mut self) {
        match self {
            Self::Passphrase(s) => {
                // SAFETY-FREE zeroization: overwrite allocated string bytes in place.
                let bytes = std::mem::take(s).into_bytes();
                wipe_vec(bytes);
            }
            Self::Raw(key) => wipe_bytes(key),
        }
    }
}

fn wipe_bytes(buf: &mut [u8]) {
    buf.fill(0);
    std::hint::black_box(buf);
}

fn wipe_vec(mut buf: Vec<u8>) {
    wipe_bytes(&mut buf);
}

pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

// ---------------------------------------------------------------------------
// SHA-256 (FIPS 180-4) & HMAC-SHA256 (RFC 2104) & PBKDF2-HMAC-SHA256
// ---------------------------------------------------------------------------

const SHA256_IV: [u32; 8] = [
    0x6a09_e667,
    0xbb67_ae85,
    0x3c6e_f372,
    0xa54f_f53a,
    0x510e_527f,
    0x9b05_688c,
    0x1f83_d9ab,
    0x5be0_cd19,
];

const SHA256_K: [u32; 64] = [
    0x428a_2f98,
    0x7137_4491,
    0xb5c0_fbcf,
    0xe9b5_dba5,
    0x3956_c25b,
    0x59f1_11f1,
    0x923f_82a4,
    0xab1c_5ed5,
    0xd807_aa98,
    0x1283_5b01,
    0x2431_85be,
    0x550c_7dc3,
    0x72be_5d74,
    0x80de_b1fe,
    0x9bdc_06a7,
    0xc19b_f174,
    0xe49b_69c1,
    0xefbe_4786,
    0x0fc1_9dc6,
    0x240c_a1cc,
    0x2de9_2c6f,
    0x4a74_84aa,
    0x5cb0_a9dc,
    0x76f9_88da,
    0x983e_5152,
    0xa831_c66d,
    0xb003_27c8,
    0xbf59_7fc7,
    0xc6e0_0bf3,
    0xd5a7_9147,
    0x06ca_6351,
    0x1429_2967,
    0x27b7_0a85,
    0x2e1b_2138,
    0x4d2c_6dfc,
    0x5338_0d13,
    0x650a_7354,
    0x766a_0abb,
    0x81c2_c92e,
    0x9272_2c85,
    0xa2bf_e8a1,
    0xa81a_664b,
    0xc24b_8b70,
    0xc76c_51a3,
    0xd192_e819,
    0xd699_0624,
    0xf40e_3585,
    0x106a_a070,
    0x19a4_c116,
    0x1e37_6c08,
    0x2748_774c,
    0x34b0_bcb5,
    0x391c_0cb3,
    0x4ed8_aa4a,
    0x5b9c_ca4f,
    0x682e_6ff3,
    0x748f_82ee,
    0x78a5_636f,
    0x84c8_7814,
    0x8cc7_0208,
    0x90be_fffa,
    0xa450_6ceb,
    0xbef9_a3f7,
    0xc671_78f2,
];

#[derive(Clone)]
struct Sha256 {
    state: [u32; 8],
    len_bits: u64,
    buf: [u8; 64],
    buf_len: usize,
}

impl Sha256 {
    fn new() -> Self {
        Self {
            state: SHA256_IV,
            len_bits: 0,
            buf: [0; 64],
            buf_len: 0,
        }
    }

    fn compress(state: &mut [u32; 8], block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
        state[4] = state[4].wrapping_add(e);
        state[5] = state[5].wrapping_add(f);
        state[6] = state[6].wrapping_add(g);
        state[7] = state[7].wrapping_add(h);
    }

    fn update(&mut self, mut data: &[u8]) {
        self.len_bits = self.len_bits.wrapping_add((data.len() as u64) * 8);
        if self.buf_len > 0 {
            let take = (64 - self.buf_len).min(data.len());
            self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&data[..take]);
            self.buf_len += take;
            data = &data[take..];
            if self.buf_len == 64 {
                let block = self.buf;
                Self::compress(&mut self.state, &block);
                self.buf_len = 0;
            }
        }
        while data.len() >= 64 {
            let block: &[u8; 64] = data[..64].try_into().expect("64-byte chunk");
            Self::compress(&mut self.state, block);
            data = &data[64..];
        }
        if !data.is_empty() {
            self.buf[..data.len()].copy_from_slice(data);
            self.buf_len = data.len();
        }
    }

    fn finalize(mut self) -> [u8; 32] {
        self.buf[self.buf_len] = 0x80;
        self.buf_len += 1;
        if self.buf_len > 56 {
            self.buf[self.buf_len..64].fill(0);
            let block = self.buf;
            Self::compress(&mut self.state, &block);
            self.buf_len = 0;
        }
        self.buf[self.buf_len..56].fill(0);
        self.buf[56..64].copy_from_slice(&self.len_bits.to_be_bytes());
        let block = self.buf;
        Self::compress(&mut self.state, &block);

        let mut out = [0u8; 32];
        for (i, word) in self.state.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }
}

pub(crate) fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(data);
    h.finalize()
}

struct HmacSha256 {
    inner: Sha256,
    outer: Sha256,
}

impl HmacSha256 {
    fn new(key: &[u8]) -> Self {
        let mut block = [0u8; 64];
        if key.len() > 64 {
            let hashed = sha256(key);
            block[..32].copy_from_slice(&hashed);
        } else {
            block[..key.len()].copy_from_slice(key);
        }
        let mut ipad = [0x36u8; 64];
        let mut opad = [0x5cu8; 64];
        for i in 0..64 {
            ipad[i] ^= block[i];
            opad[i] ^= block[i];
        }
        wipe_bytes(&mut block);

        let mut inner = Sha256::new();
        inner.update(&ipad);
        let mut outer = Sha256::new();
        outer.update(&opad);
        wipe_bytes(&mut ipad);
        wipe_bytes(&mut opad);
        Self { inner, outer }
    }

    fn mac(&self, data: &[u8]) -> [u8; 32] {
        let mut inner = self.inner.clone();
        inner.update(data);
        let digest = inner.finalize();
        let mut outer = self.outer.clone();
        outer.update(&digest);
        outer.finalize()
    }
}

pub(crate) fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    HmacSha256::new(key).mac(data)
}

pub(crate) fn pbkdf2_hmac_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let hmac = HmacSha256::new(password);
    let mut init = Vec::with_capacity(salt.len() + 4);
    init.extend_from_slice(salt);
    init.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac.mac(&init);
    let mut out = u;
    for _ in 1..iterations {
        u = hmac.mac(&u);
        for i in 0..32 {
            out[i] ^= u[i];
        }
    }
    wipe_bytes(&mut u);
    out
}

// ---------------------------------------------------------------------------
// ChaCha20-Poly1305 AEAD (RFC 8439)
// ---------------------------------------------------------------------------

#[inline]
fn quarter_round(state: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
    state[a] = state[a].wrapping_add(state[b]);
    state[d] ^= state[a];
    state[d] = state[d].rotate_left(16);

    state[c] = state[c].wrapping_add(state[d]);
    state[b] ^= state[c];
    state[b] = state[b].rotate_left(12);

    state[a] = state[a].wrapping_add(state[b]);
    state[d] ^= state[a];
    state[d] = state[d].rotate_left(8);

    state[c] = state[c].wrapping_add(state[d]);
    state[b] ^= state[c];
    state[b] = state[b].rotate_left(7);
}

fn chacha20_block(key: &[u8; 32], counter: u32, nonce: &[u8; 12]) -> [u8; 64] {
    let mut initial = [0u32; 16];
    initial[0] = 0x6170_7865;
    initial[1] = 0x3320_646e;
    initial[2] = 0x7962_2d32;
    initial[3] = 0x6b20_6574;
    for i in 0..8 {
        initial[4 + i] =
            u32::from_le_bytes(key[i * 4..i * 4 + 4].try_into().expect("4-byte key word"));
    }
    initial[12] = counter;
    for i in 0..3 {
        initial[13 + i] = u32::from_le_bytes(
            nonce[i * 4..i * 4 + 4]
                .try_into()
                .expect("4-byte nonce word"),
        );
    }

    let mut working = initial;
    for _ in 0..10 {
        quarter_round(&mut working, 0, 4, 8, 12);
        quarter_round(&mut working, 1, 5, 9, 13);
        quarter_round(&mut working, 2, 6, 10, 14);
        quarter_round(&mut working, 3, 7, 11, 15);
        quarter_round(&mut working, 0, 5, 10, 15);
        quarter_round(&mut working, 1, 6, 11, 12);
        quarter_round(&mut working, 2, 7, 8, 13);
        quarter_round(&mut working, 3, 4, 9, 14);
    }

    let mut out = [0u8; 64];
    for i in 0..16 {
        let word = working[i].wrapping_add(initial[i]);
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_le_bytes());
    }
    out
}

fn chacha20_xor(key: &[u8; 32], mut counter: u32, nonce: &[u8; 12], mut data: &mut [u8]) {
    while !data.is_empty() {
        let block = chacha20_block(key, counter, nonce);
        let take = data.len().min(64);
        for i in 0..take {
            data[i] ^= block[i];
        }
        data = &mut data[take..];
        counter = counter.wrapping_add(1);
    }
}

struct Poly1305 {
    r0: u64,
    r1: u64,
    r2: u64,
    r3: u64,
    r4: u64,
    s1: u64,
    s2: u64,
    s3: u64,
    s4: u64,
    h0: u64,
    h1: u64,
    h2: u64,
    h3: u64,
    h4: u64,
    pad: u128,
}

impl Poly1305 {
    fn new(one_time_key: &[u8; 32]) -> Self {
        let mut r = [0u8; 16];
        r.copy_from_slice(&one_time_key[..16]);
        r[3] &= 15;
        r[7] &= 15;
        r[11] &= 15;
        r[15] &= 15;
        r[4] &= 252;
        r[8] &= 252;
        r[12] &= 252;
        let rv = u128::from_le_bytes(r);
        let r0 = (rv & 0x03ff_ffff) as u64;
        let r1 = ((rv >> 26) & 0x03ff_ffff) as u64;
        let r2 = ((rv >> 52) & 0x03ff_ffff) as u64;
        let r3 = ((rv >> 78) & 0x03ff_ffff) as u64;
        let r4 = ((rv >> 104) & 0x03ff_ffff) as u64;
        let pad = u128::from_le_bytes(one_time_key[16..32].try_into().expect("16-byte pad"));
        Self {
            r0,
            r1,
            r2,
            r3,
            r4,
            s1: r1 * 5,
            s2: r2 * 5,
            s3: r3 * 5,
            s4: r4 * 5,
            h0: 0,
            h1: 0,
            h2: 0,
            h3: 0,
            h4: 0,
            pad,
        }
    }

    fn update_padded(&mut self, data: &[u8]) {
        for chunk in data.chunks(16) {
            let mut block = [0u8; 17];
            block[..chunk.len()].copy_from_slice(chunk);
            block[16] = 1;
            let lo = u128::from_le_bytes(block[..16].try_into().expect("16-byte block"));
            let hibit = u64::from(block[16]) << 24;

            self.h0 += (lo & 0x03ff_ffff) as u64;
            self.h1 += ((lo >> 26) & 0x03ff_ffff) as u64;
            self.h2 += ((lo >> 52) & 0x03ff_ffff) as u64;
            self.h3 += ((lo >> 78) & 0x03ff_ffff) as u64;
            self.h4 += ((lo >> 104) as u64) | hibit;

            let d0 = self.h0 * self.r0
                + self.h1 * self.s4
                + self.h2 * self.s3
                + self.h3 * self.s2
                + self.h4 * self.s1;
            let d1 = self.h0 * self.r1
                + self.h1 * self.r0
                + self.h2 * self.s4
                + self.h3 * self.s3
                + self.h4 * self.s2;
            let d2 = self.h0 * self.r2
                + self.h1 * self.r1
                + self.h2 * self.r0
                + self.h3 * self.s4
                + self.h4 * self.s3;
            let d3 = self.h0 * self.r3
                + self.h1 * self.r2
                + self.h2 * self.r1
                + self.h3 * self.r0
                + self.h4 * self.s4;
            let d4 = self.h0 * self.r4
                + self.h1 * self.r3
                + self.h2 * self.r2
                + self.h3 * self.r1
                + self.h4 * self.r0;

            let mut c = d0 >> 26;
            self.h0 = d0 & 0x03ff_ffff;
            let d1 = d1 + c;
            c = d1 >> 26;
            self.h1 = d1 & 0x03ff_ffff;
            let d2 = d2 + c;
            c = d2 >> 26;
            self.h2 = d2 & 0x03ff_ffff;
            let d3 = d3 + c;
            c = d3 >> 26;
            self.h3 = d3 & 0x03ff_ffff;
            let d4 = d4 + c;
            c = d4 >> 26;
            self.h4 = d4 & 0x03ff_ffff;
            self.h0 += c * 5;
            c = self.h0 >> 26;
            self.h0 &= 0x03ff_ffff;
            self.h1 += c;
        }
    }

    fn finalize(mut self) -> [u8; 16] {
        let mut c = self.h1 >> 26;
        self.h1 &= 0x03ff_ffff;
        self.h2 += c;
        c = self.h2 >> 26;
        self.h2 &= 0x03ff_ffff;
        self.h3 += c;
        c = self.h3 >> 26;
        self.h3 &= 0x03ff_ffff;
        self.h4 += c;
        c = self.h4 >> 26;
        self.h4 &= 0x03ff_ffff;
        self.h0 += c * 5;
        c = self.h0 >> 26;
        self.h0 &= 0x03ff_ffff;
        self.h1 += c;

        let g0 = self.h0 + 5;
        c = g0 >> 26;
        let g0 = g0 & 0x03ff_ffff;
        let g1 = self.h1 + c;
        c = g1 >> 26;
        let g1 = g1 & 0x03ff_ffff;
        let g2 = self.h2 + c;
        c = g2 >> 26;
        let g2 = g2 & 0x03ff_ffff;
        let g3 = self.h3 + c;
        c = g3 >> 26;
        let g3 = g3 & 0x03ff_ffff;
        let g4 = self.h4.wrapping_add(c).wrapping_sub(1u64 << 26);

        let mask = (g4 >> 63).wrapping_sub(1);
        self.h0 = (self.h0 & !mask) | (g0 & mask);
        self.h1 = (self.h1 & !mask) | (g1 & mask);
        self.h2 = (self.h2 & !mask) | (g2 & mask);
        self.h3 = (self.h3 & !mask) | (g3 & mask);
        self.h4 = (self.h4 & !mask) | (g4 & mask);

        let h = u128::from(self.h0)
            | (u128::from(self.h1) << 26)
            | (u128::from(self.h2) << 52)
            | (u128::from(self.h3) << 78)
            | (u128::from(self.h4) << 104);
        h.wrapping_add(self.pad).to_le_bytes()
    }
}

fn poly1305_aead_tag(otk: &[u8; 32], aad: &[u8], ciphertext: &[u8]) -> [u8; 16] {
    let mut mac = Poly1305::new(otk);
    mac.update_padded(aad);
    mac.update_padded(ciphertext);
    let mut lens = [0u8; 16];
    lens[..8].copy_from_slice(&(aad.len() as u64).to_le_bytes());
    lens[8..].copy_from_slice(&(ciphertext.len() as u64).to_le_bytes());
    mac.update_padded(&lens);
    mac.finalize()
}

pub(crate) fn aead_seal(
    key: &[u8; 32],
    nonce: &[u8; 12],
    aad: &[u8],
    plaintext: &mut [u8],
) -> [u8; 16] {
    let mut otk_block = chacha20_block(key, 0, nonce);
    let otk: [u8; 32] = otk_block[..32].try_into().expect("32-byte otk");
    wipe_bytes(&mut otk_block);
    chacha20_xor(key, 1, nonce, plaintext);
    poly1305_aead_tag(&otk, aad, plaintext)
}

pub(crate) fn aead_open(
    key: &[u8; 32],
    nonce: &[u8; 12],
    aad: &[u8],
    ciphertext: &mut [u8],
    tag: &[u8; 16],
) -> Result<()> {
    let mut otk_block = chacha20_block(key, 0, nonce);
    let otk: [u8; 32] = otk_block[..32].try_into().expect("32-byte otk");
    wipe_bytes(&mut otk_block);
    let expected_tag = poly1305_aead_tag(&otk, aad, ciphertext);
    if !constant_time_eq(&expected_tag, tag) {
        return Err(Error::Corrupt(
            "encrypted page authentication failed".into(),
        ));
    }
    chacha20_xor(key, 1, nonce, ciphertext);
    Ok(())
}

// ---------------------------------------------------------------------------
// Page-level Cipher & Nonce Generation
// ---------------------------------------------------------------------------

pub(crate) struct PageCipher {
    uuid: [u8; 16],
    page_key: [u8; 32],
    nonce_key: [u8; 32],
    key_check: [u8; 16],
}

impl Drop for PageCipher {
    fn drop(&mut self) {
        wipe_bytes(&mut self.page_key);
        wipe_bytes(&mut self.nonce_key);
        wipe_bytes(&mut self.key_check);
    }
}

impl PageCipher {
    pub(crate) fn from_key(key: &EncryptionKey, uuid: [u8; 16]) -> Self {
        let mut master = match key {
            EncryptionKey::Passphrase(passphrase) => {
                pbkdf2_hmac_sha256(passphrase.as_bytes(), &uuid, PBKDF2_ITERATIONS)
            }
            EncryptionKey::Raw(raw) => {
                let mut ctx = Vec::with_capacity(20 + uuid.len());
                ctx.extend_from_slice(b"opendb-raw-master-v1");
                ctx.extend_from_slice(&uuid);
                hmac_sha256(raw, &ctx)
            }
        };
        let page_key = hmac_sha256(&master, b"opendb-chacha20-poly1305-page-key-v1");
        let nonce_key = hmac_sha256(&master, b"opendb-nonce-prng-v1");
        let mut check_full = hmac_sha256(&master, b"opendb-header-key-check-v1");
        wipe_bytes(&mut master);

        let mut key_check = [0u8; 16];
        key_check.copy_from_slice(&check_full[..16]);
        wipe_bytes(&mut check_full);

        Self {
            uuid,
            page_key,
            nonce_key,
            key_check,
        }
    }

    pub(crate) fn key_check(&self) -> [u8; 16] {
        self.key_check
    }

    pub(crate) fn verify_key_check(&self, expected: &[u8; 16]) -> bool {
        constant_time_eq(&self.key_check, expected)
    }

    fn aad(&self, page_id: PageId) -> [u8; 32] {
        let mut aad = [0u8; 32];
        aad[..8].copy_from_slice(ENCRYPTED_AAD_MAGIC);
        aad[8..24].copy_from_slice(&self.uuid);
        aad[24..32].copy_from_slice(&page_id.to_le_bytes());
        aad
    }

    fn next_nonce(&self, page_id: PageId) -> Result<[u8; NONCE_LEN]> {
        let seq = NONCE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let entropy = crate::new_uuid()?;
        let mut input = [0u8; 32];
        input[..16].copy_from_slice(&entropy);
        input[16..24].copy_from_slice(&page_id.to_le_bytes());
        input[24..32].copy_from_slice(&seq.to_le_bytes());
        let digest = hmac_sha256(&self.nonce_key, &input);
        let mut nonce = [0u8; NONCE_LEN];
        nonce.copy_from_slice(&digest[..NONCE_LEN]);
        Ok(nonce)
    }

    /// Encrypts a plaintext page `(id, kind, payload)` into a 4096-byte slot:
    /// `[nonce (12B)][enc_meta (4B)][poly1305_tag (16B)][enc_body (4064B)]`.
    pub(crate) fn encrypt_page_into(
        &self,
        id: PageId,
        kind: u16,
        payload: &[u8],
        out: &mut [u8; PAGE_SIZE],
    ) -> Result<()> {
        if id < 2 || payload.len() > MAX_PAYLOAD {
            return Err(Error::Invalid(
                "reserved page ID or oversized payload".into(),
            ));
        }
        let mut buf = [0u8; SEALED_LEN];
        buf[..2].copy_from_slice(&kind.to_le_bytes());
        buf[2..4].copy_from_slice(&(payload.len() as u16).to_le_bytes());
        buf[4..4 + payload.len()].copy_from_slice(payload);

        let nonce = self.next_nonce(id)?;
        let aad = self.aad(id);
        let tag = aead_seal(&self.page_key, &nonce, &aad, &mut buf);

        out[..NONCE_LEN].copy_from_slice(&nonce);
        out[NONCE_LEN..NONCE_LEN + 4].copy_from_slice(&buf[..4]);
        out[NONCE_LEN + 4..NONCE_LEN + 4 + TAG_LEN].copy_from_slice(&tag);
        out[32..PAGE_SIZE].copy_from_slice(&buf[4..]);
        Ok(())
    }

    /// Decrypts and authenticates an encrypted 4096-byte page slot.
    pub(crate) fn decrypt_page(
        &self,
        bytes: &[u8; PAGE_SIZE],
        expected: PageId,
    ) -> Result<(u16, Vec<u8>)> {
        let mut buf = [0u8; SEALED_LEN];
        let mut nonce = [0u8; NONCE_LEN];
        let mut tag = [0u8; TAG_LEN];
        nonce.copy_from_slice(&bytes[..NONCE_LEN]);
        buf[..4].copy_from_slice(&bytes[NONCE_LEN..NONCE_LEN + 4]);
        tag.copy_from_slice(&bytes[NONCE_LEN + 4..NONCE_LEN + 4 + TAG_LEN]);
        buf[4..].copy_from_slice(&bytes[32..PAGE_SIZE]);

        let aad = self.aad(expected);
        aead_open(&self.page_key, &nonce, &aad, &mut buf, &tag)?;

        if expected < 2 {
            return Err(Error::Invalid(
                "reserved page ID or oversized payload".into(),
            ));
        }
        let kind = u16::from_le_bytes([buf[0], buf[1]]);
        let len = u16::from_le_bytes([buf[2], buf[3]]) as usize;
        if len > MAX_PAYLOAD || !crate::format::is_all_zero(&buf[4 + len..]) {
            return Err(Error::Corrupt(format!(
                "page {expected}: invalid encrypted length or padding"
            )));
        }
        let payload = buf[4..4 + len].to_vec();
        wipe_bytes(&mut buf);
        Ok((kind, payload))
    }

    /// Verifies AEAD authentication and structural padding without retaining payload.
    pub(crate) fn validate_page(&self, bytes: &[u8; PAGE_SIZE], expected: PageId) -> Result<()> {
        self.decrypt_page(bytes, expected).map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn sha256_matches_nist_vectors() {
        assert_eq!(
            hex(&sha256(b"")),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            hex(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn hmac_sha256_matches_rfc4231_vectors() {
        // RFC 4231 Test Case 1
        assert_eq!(
            hex(&hmac_sha256(&[0x0b; 20], b"Hi There")),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
        // RFC 4231 Test Case 2
        assert_eq!(
            hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn pbkdf2_matches_rfc6070_adapted_sha256_vector() {
        // Known RFC 7914 / PBKDF2-HMAC-SHA256 vector ("password", "salt", 4096)
        assert_eq!(
            hex(&pbkdf2_hmac_sha256(b"password", b"salt", 4096)),
            "c5e478d59288c841aa530db6845c4c8d962893a001ce4e11a4963873aa98134a"
        );
    }

    #[test]
    fn chacha20_poly1305_matches_rfc8439_section_2_8_2() {
        let key: [u8; 32] = [
            0x80, 0x81, 0x82, 0x83, 0x84, 0x85, 0x86, 0x87, 0x88, 0x89, 0x8a, 0x8b, 0x8c, 0x8d,
            0x8e, 0x8f, 0x90, 0x91, 0x92, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99, 0x9a, 0x9b,
            0x9c, 0x9d, 0x9e, 0x9f,
        ];
        let nonce: [u8; 12] = [
            0x07, 0x00, 0x00, 0x00, 0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47,
        ];
        let aad = [
            0x50, 0x51, 0x52, 0x53, 0xc0, 0xc1, 0xc2, 0xc3, 0xc4, 0xc5, 0xc6, 0xc7,
        ];
        let plaintext = b"Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it.";
        let expected_ct = [
            0xd3, 0x1a, 0x8d, 0x34, 0x64, 0x8e, 0x60, 0xdb, 0x7b, 0x86, 0xaf, 0xbc, 0x53, 0xef,
            0x7e, 0xc2, 0xa4, 0xad, 0xed, 0x51, 0x29, 0x6e, 0x08, 0xfe, 0xa9, 0xe2, 0xb5, 0xa7,
            0x36, 0xee, 0x62, 0xd6, 0x3d, 0xbe, 0xa4, 0x5e, 0x8c, 0xa9, 0x67, 0x12, 0x82, 0xfa,
            0xfb, 0x69, 0xda, 0x92, 0x72, 0x8b, 0x1a, 0x71, 0xde, 0x0a, 0x9e, 0x06, 0x0b, 0x29,
            0x05, 0xd6, 0xa5, 0xb6, 0x7e, 0xcd, 0x3b, 0x36, 0x92, 0xdd, 0xbd, 0x7f, 0x2d, 0x77,
            0x8b, 0x8c, 0x98, 0x03, 0xae, 0xe3, 0x28, 0x09, 0x1b, 0x58, 0xfa, 0xb3, 0x24, 0xe4,
            0xfa, 0xd6, 0x75, 0x94, 0x55, 0x85, 0x80, 0x8b, 0x48, 0x31, 0xd7, 0xbc, 0x3f, 0xf4,
            0xde, 0xf0, 0x8e, 0x4b, 0x7a, 0x9d, 0xe5, 0x76, 0xd2, 0x65, 0x86, 0xce, 0xc6, 0x4b,
            0x61, 0x16,
        ];
        let expected_tag = [
            0x1a, 0xe1, 0x0b, 0x59, 0x4f, 0x09, 0xe2, 0x6a, 0x7e, 0x90, 0x2e, 0xcb, 0xd0, 0x60,
            0x06, 0x91,
        ];

        let mut buf = plaintext.to_vec();
        let tag = aead_seal(&key, &nonce, &aad, &mut buf);
        assert_eq!(buf, expected_ct);
        assert_eq!(tag, expected_tag);

        aead_open(&key, &nonce, &aad, &mut buf, &tag).unwrap();
        assert_eq!(buf, plaintext);

        let mut tampered = expected_ct.to_vec();
        tampered[0] ^= 1;
        assert!(aead_open(&key, &nonce, &aad, &mut tampered, &tag).is_err());
    }

    #[test]
    fn page_cipher_round_trip_tamper_and_page_swap() {
        let key = EncryptionKey::Raw([0x42; 32]);
        let cipher = PageCipher::from_key(&key, [0xAA; 16]);
        let wrong = PageCipher::from_key(&EncryptionKey::Raw([0x43; 32]), [0xAA; 16]);
        let other_db = PageCipher::from_key(&key, [0xBB; 16]);

        for len in [0usize, 1, 31, 1024, MAX_PAYLOAD] {
            let payload: Vec<u8> = (0..len).map(|i| (i.wrapping_mul(37)) as u8).collect();
            let mut slot = [0u8; PAGE_SIZE];
            cipher.encrypt_page_into(7, 9, &payload, &mut slot).unwrap();
            if !payload.is_empty() && len >= 16 {
                assert!(!slot.windows(16).any(|w| w == &payload[..16]));
            }

            let (kind, decoded) = cipher.decrypt_page(&slot, 7).unwrap();
            assert_eq!(kind, 9);
            assert_eq!(decoded, payload);
            assert!(cipher.validate_page(&slot, 7).is_ok());

            // Wrong key fails authentication
            assert!(wrong.decrypt_page(&slot, 7).is_err());
            // Page swap fails authentication (bound via AAD)
            assert!(cipher.decrypt_page(&slot, 8).is_err());
            // Different DB UUID fails authentication (key binding + AAD)
            assert!(other_db.decrypt_page(&slot, 7).is_err());

            // Single-bit tamper in nonce, encrypted metadata, tag, or ciphertext fails
            for offset in [0, 12, 16, 32, PAGE_SIZE - 1] {
                let mut corrupted = slot;
                corrupted[offset] ^= 0x01;
                assert!(cipher.decrypt_page(&corrupted, 7).is_err());
            }
        }
    }
}
