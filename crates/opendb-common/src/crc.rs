// Portable 8-lane slicing-by-4 CRC32C with compile-time GF(2) shift LUTs,
// safe Rust only, no alignment or CPU feature requirements.

const POLYNOMIAL: u32 = 0x82f6_3b78;

const fn make_tables() -> [[u32; 256]; 8] {
    let mut tables = [[0u32; 256]; 8];
    let mut byte = 0;
    while byte < 256 {
        let mut crc = byte as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ (POLYNOMIAL & 0u32.wrapping_sub(crc & 1));
            bit += 1;
        }
        tables[0][byte] = crc;
        byte += 1;
    }
    let mut lane = 1;
    while lane < 8 {
        byte = 0;
        while byte < 256 {
            let previous = tables[lane - 1][byte];
            tables[lane][byte] = (previous >> 8) ^ tables[0][(previous & 0xff) as usize];
            byte += 1;
        }
        lane += 1;
    }
    tables
}

const fn gf2_matrix_times(mat: &[u32; 32], mut vec: u32) -> u32 {
    let mut sum = 0u32;
    let mut i = 0;
    while vec != 0 {
        if (vec & 1) != 0 {
            sum ^= mat[i];
        }
        vec >>= 1;
        i += 1;
    }
    sum
}

const fn gf2_matrix_square(mat: &[u32; 32]) -> [u32; 32] {
    let mut out = [0u32; 32];
    let mut i = 0;
    while i < 32 {
        out[i] = gf2_matrix_times(mat, mat[i]);
        i += 1;
    }
    out
}

const fn shift_matrix_for_bytes(mut len: usize) -> [u32; 32] {
    let mut odd = [0u32; 32];
    odd[0] = POLYNOMIAL;
    let mut row = 1u32;
    let mut i = 1;
    while i < 32 {
        odd[i] = row;
        row <<= 1;
        i += 1;
    }
    let mut even = gf2_matrix_square(&odd); // 2 bits
    odd = gf2_matrix_square(&even); // 4 bits
    even = gf2_matrix_square(&odd); // 8 bits = 1 byte
    let mut res = [0u32; 32];
    let mut k = 0;
    while k < 32 {
        res[k] = 1u32 << k;
        k += 1;
    }
    let mut cur = even;
    while len != 0 {
        if (len & 1) != 0 {
            let mut next = [0u32; 32];
            let mut j = 0;
            while j < 32 {
                next[j] = gf2_matrix_times(&cur, res[j]);
                j += 1;
            }
            res = next;
        }
        cur = gf2_matrix_square(&cur);
        len >>= 1;
    }
    res
}

const fn make_shift_lut(len: usize) -> [[u32; 256]; 4] {
    let mat = shift_matrix_for_bytes(len);
    let mut lut = [[0u32; 256]; 4];
    let mut byte_idx = 0;
    while byte_idx < 4 {
        let mut v = 0;
        while v < 256 {
            lut[byte_idx][v] = gf2_matrix_times(&mat, (v as u32) << (byte_idx * 8));
            v += 1;
        }
        byte_idx += 1;
    }
    lut
}

// Compile-time tables: 8 KiB byte-step tables + four 4 KiB GF(2) shift LUTs.
static TABLES: [[u32; 256]; 8] = make_tables();
static SHIFT_64: [[u32; 256]; 4] = make_shift_lut(64);
static SHIFT_128: [[u32; 256]; 4] = make_shift_lut(128);
static SHIFT_512: [[u32; 256]; 4] = make_shift_lut(512);
static SHIFT_2048: [[u32; 256]; 4] = make_shift_lut(2048);

#[inline(always)]
fn shift_lut(crc: u32, lut: &[[u32; 256]; 4]) -> u32 {
    lut[0][(crc & 0xff) as usize]
        ^ lut[1][((crc >> 8) & 0xff) as usize]
        ^ lut[2][((crc >> 16) & 0xff) as usize]
        ^ lut[3][((crc >> 24) & 0xff) as usize]
}

#[inline(always)]
fn step4(crc: u32, block: &[u8; 4]) -> u32 {
    let w = u32::from_le_bytes(*block) ^ crc;
    TABLES[3][(w & 0xff) as usize]
        ^ TABLES[2][((w >> 8) & 0xff) as usize]
        ^ TABLES[1][((w >> 16) & 0xff) as usize]
        ^ TABLES[0][((w >> 24) & 0xff) as usize]
}

#[inline(always)]
fn step8(crc: u32, block: &[u8; 8]) -> u32 {
    let w = u64::from_le_bytes(*block) ^ u64::from(crc);
    TABLES[7][(w & 0xff) as usize]
        ^ TABLES[6][((w >> 8) & 0xff) as usize]
        ^ TABLES[5][((w >> 16) & 0xff) as usize]
        ^ TABLES[4][((w >> 24) & 0xff) as usize]
        ^ TABLES[3][((w >> 32) & 0xff) as usize]
        ^ TABLES[2][((w >> 40) & 0xff) as usize]
        ^ TABLES[1][((w >> 48) & 0xff) as usize]
        ^ TABLES[0][((w >> 56) & 0xff) as usize]
}

/// Castagnoli CRC32C, reflected polynomial 0x82f63b78, initial/final XOR 0xffffffff.
/// The result and on-disk checksum bytes match the canonical bitwise algorithm.
pub fn crc32c(bytes: &[u8]) -> u32 {
    crc32c_append(0, bytes)
}

/// Extends an existing CRC32C digest (`prev`) with `bytes`.
pub fn crc32c_append(prev: u32, bytes: &[u8]) -> u32 {
    #[cfg(target_arch = "aarch64")]
    if std::arch::is_aarch64_feature_detected!("crc") {
        return !hw_aarch64::crc32c_raw(!prev, bytes);
    }
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("sse4.2") {
        return !hw_x86_64::crc32c_raw(!prev, bytes);
    }
    crc32c_append_sw(prev, bytes)
}

/// Computes the page-header-masked Castagnoli CRC32C over a 4096-byte page slice
/// with bytes `28..32` treated as zeroes, without copying the page.
pub fn crc32c_page_masked(page: &[u8; 4096]) -> u32 {
    #[cfg(target_arch = "aarch64")]
    if std::arch::is_aarch64_feature_detected!("crc") {
        return !hw_aarch64::crc32c_page_masked_raw(page);
    }
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("sse4.2") {
        return !hw_x86_64::crc32c_page_masked_raw(page);
    }
    crc32c_page_masked_sw(page)
}

fn crc32c_page_masked_sw(page: &[u8; 4096]) -> u32 {
    let c = crc32c_append_sw(0, &page[..28]);
    let c = crc32c_append_sw(c, &[0u8; 4]);
    crc32c_append_sw(c, &page[32..])
}

#[cfg(target_arch = "aarch64")]
mod hw_aarch64 {
    use super::{SHIFT_64, SHIFT_128, SHIFT_512, SHIFT_2048, shift_lut};
    use core::arch::aarch64::{__crc32cb, __crc32cd, __crc32ch, __crc32cw};

    pub(super) fn crc32c_raw(crc: u32, bytes: &[u8]) -> u32 {
        // SAFETY: guarded by `std::arch::is_aarch64_feature_detected!("crc")`.
        #[allow(unsafe_code)]
        unsafe {
            crc32c_raw_inner(crc, bytes)
        }
    }

    pub(super) fn crc32c_page_masked_raw(page: &[u8; 4096]) -> u32 {
        // SAFETY: guarded by `std::arch::is_aarch64_feature_detected!("crc")`.
        #[allow(unsafe_code)]
        unsafe {
            crc32c_page_masked_inner(page)
        }
    }

    #[target_feature(enable = "crc")]
    fn crc32c_page_masked_inner(page: &[u8; 4096]) -> u32 {
        crc32c_block_4096::<true>(!0u32, page)
    }

    #[target_feature(enable = "crc")]
    #[inline]
    fn crc32c_block_4096<const MASK_PAGE_CHECKSUM: bool>(crc: u32, chunk: &[u8]) -> u32 {
        let c0 = chunk[0..512].as_chunks::<8>().0;
        let c1 = chunk[512..1024].as_chunks::<8>().0;
        let c2 = chunk[1024..1536].as_chunks::<8>().0;
        let c3 = chunk[1536..2048].as_chunks::<8>().0;
        let c4 = chunk[2048..2560].as_chunks::<8>().0;
        let c5 = chunk[2560..3072].as_chunks::<8>().0;
        let c6 = chunk[3072..3584].as_chunks::<8>().0;
        let c7 = chunk[3584..4096].as_chunks::<8>().0;
        let mut r0 = crc;
        let mut r1 = 0u32;
        let mut r2 = 0u32;
        let mut r3 = 0u32;
        let mut r4 = 0u32;
        let mut r5 = 0u32;
        let mut r6 = 0u32;
        let mut r7 = 0u32;
        for i in 0..64 {
            let mut w0 = u64::from_le_bytes(c0[i]);
            if MASK_PAGE_CHECKSUM && i == 3 {
                // Bytes 28..32 store the page checksum and are hashed as zero.
                w0 &= 0x0000_0000_FFFF_FFFF;
            }
            r0 = __crc32cd(r0, w0);
            r1 = __crc32cd(r1, u64::from_le_bytes(c1[i]));
            r2 = __crc32cd(r2, u64::from_le_bytes(c2[i]));
            r3 = __crc32cd(r3, u64::from_le_bytes(c3[i]));
            r4 = __crc32cd(r4, u64::from_le_bytes(c4[i]));
            r5 = __crc32cd(r5, u64::from_le_bytes(c5[i]));
            r6 = __crc32cd(r6, u64::from_le_bytes(c6[i]));
            r7 = __crc32cd(r7, u64::from_le_bytes(c7[i]));
        }
        let a = shift_lut(
            shift_lut(shift_lut(r0, &SHIFT_512) ^ r1, &SHIFT_512) ^ r2,
            &SHIFT_512,
        ) ^ r3;
        let b = shift_lut(
            shift_lut(shift_lut(r4, &SHIFT_512) ^ r5, &SHIFT_512) ^ r6,
            &SHIFT_512,
        ) ^ r7;
        shift_lut(a, &SHIFT_2048) ^ b
    }

    #[target_feature(enable = "crc")]
    fn crc32c_raw_inner(mut crc: u32, mut rest: &[u8]) -> u32 {
        while rest.len() >= 4096 {
            let (chunk, next) = rest.split_at(4096);
            crc = crc32c_block_4096::<false>(crc, chunk);
            rest = next;
        }
        while rest.len() >= 1024 {
            let (chunk, next) = rest.split_at(1024);
            let c0 = chunk[0..128].as_chunks::<8>().0;
            let c1 = chunk[128..256].as_chunks::<8>().0;
            let c2 = chunk[256..384].as_chunks::<8>().0;
            let c3 = chunk[384..512].as_chunks::<8>().0;
            let c4 = chunk[512..640].as_chunks::<8>().0;
            let c5 = chunk[640..768].as_chunks::<8>().0;
            let c6 = chunk[768..896].as_chunks::<8>().0;
            let c7 = chunk[896..1024].as_chunks::<8>().0;
            let mut r0 = crc;
            let mut r1 = 0u32;
            let mut r2 = 0u32;
            let mut r3 = 0u32;
            let mut r4 = 0u32;
            let mut r5 = 0u32;
            let mut r6 = 0u32;
            let mut r7 = 0u32;
            for i in 0..16 {
                r0 = __crc32cd(r0, u64::from_le_bytes(c0[i]));
                r1 = __crc32cd(r1, u64::from_le_bytes(c1[i]));
                r2 = __crc32cd(r2, u64::from_le_bytes(c2[i]));
                r3 = __crc32cd(r3, u64::from_le_bytes(c3[i]));
                r4 = __crc32cd(r4, u64::from_le_bytes(c4[i]));
                r5 = __crc32cd(r5, u64::from_le_bytes(c5[i]));
                r6 = __crc32cd(r6, u64::from_le_bytes(c6[i]));
                r7 = __crc32cd(r7, u64::from_le_bytes(c7[i]));
            }
            let a = shift_lut(
                shift_lut(shift_lut(r0, &SHIFT_128) ^ r1, &SHIFT_128) ^ r2,
                &SHIFT_128,
            ) ^ r3;
            let b = shift_lut(
                shift_lut(shift_lut(r4, &SHIFT_128) ^ r5, &SHIFT_128) ^ r6,
                &SHIFT_128,
            ) ^ r7;
            crc = shift_lut(a, &SHIFT_512) ^ b;
            rest = next;
        }
        while rest.len() >= 256 {
            let (chunk, next) = rest.split_at(256);
            let c0 = chunk[0..64].as_chunks::<8>().0;
            let c1 = chunk[64..128].as_chunks::<8>().0;
            let c2 = chunk[128..192].as_chunks::<8>().0;
            let c3 = chunk[192..256].as_chunks::<8>().0;
            let mut r0 = crc;
            let mut r1 = 0u32;
            let mut r2 = 0u32;
            let mut r3 = 0u32;
            for i in 0..8 {
                r0 = __crc32cd(r0, u64::from_le_bytes(c0[i]));
                r1 = __crc32cd(r1, u64::from_le_bytes(c1[i]));
                r2 = __crc32cd(r2, u64::from_le_bytes(c2[i]));
                r3 = __crc32cd(r3, u64::from_le_bytes(c3[i]));
            }
            crc = shift_lut(
                shift_lut(shift_lut(r0, &SHIFT_64) ^ r1, &SHIFT_64) ^ r2,
                &SHIFT_64,
            ) ^ r3;
            rest = next;
        }
        let (blocks, mut tail) = rest.as_chunks::<8>();
        for block in blocks {
            crc = __crc32cd(crc, u64::from_le_bytes(*block));
        }
        if tail.len() >= 4 {
            let (w, next) = tail.split_at(4);
            crc = __crc32cw(crc, u32::from_le_bytes([w[0], w[1], w[2], w[3]]));
            tail = next;
        }
        if tail.len() >= 2 {
            let (h, next) = tail.split_at(2);
            crc = __crc32ch(crc, u16::from_le_bytes([h[0], h[1]]));
            tail = next;
        }
        if let Some(&b) = tail.first() {
            crc = __crc32cb(crc, b);
        }
        crc
    }
}

#[cfg(target_arch = "x86_64")]
mod hw_x86_64 {
    use super::{SHIFT_64, SHIFT_128, SHIFT_512, SHIFT_2048, shift_lut};
    use core::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u16, _mm_crc32_u32, _mm_crc32_u64};

    pub(super) fn crc32c_raw(crc: u32, bytes: &[u8]) -> u32 {
        // SAFETY: guarded by `std::arch::is_x86_feature_detected!("sse4.2")`.
        #[allow(unsafe_code)]
        unsafe {
            crc32c_raw_inner(crc, bytes)
        }
    }

    pub(super) fn crc32c_page_masked_raw(page: &[u8; 4096]) -> u32 {
        // SAFETY: guarded by `std::arch::is_x86_feature_detected!("sse4.2")`.
        #[allow(unsafe_code)]
        unsafe {
            crc32c_page_masked_inner(page)
        }
    }

    #[target_feature(enable = "sse4.2")]
    fn crc32c_page_masked_inner(page: &[u8; 4096]) -> u32 {
        crc32c_block_4096::<true>(!0u32, page)
    }

    #[target_feature(enable = "sse4.2")]
    #[inline]
    fn crc32c_block_4096<const MASK_PAGE_CHECKSUM: bool>(crc: u32, chunk: &[u8]) -> u32 {
        let c0 = chunk[0..512].as_chunks::<8>().0;
        let c1 = chunk[512..1024].as_chunks::<8>().0;
        let c2 = chunk[1024..1536].as_chunks::<8>().0;
        let c3 = chunk[1536..2048].as_chunks::<8>().0;
        let c4 = chunk[2048..2560].as_chunks::<8>().0;
        let c5 = chunk[2560..3072].as_chunks::<8>().0;
        let c6 = chunk[3072..3584].as_chunks::<8>().0;
        let c7 = chunk[3584..4096].as_chunks::<8>().0;
        let mut r0 = u64::from(crc);
        let mut r1 = 0u64;
        let mut r2 = 0u64;
        let mut r3 = 0u64;
        let mut r4 = 0u64;
        let mut r5 = 0u64;
        let mut r6 = 0u64;
        let mut r7 = 0u64;
        for i in 0..64 {
            let mut w0 = u64::from_le_bytes(c0[i]);
            if MASK_PAGE_CHECKSUM && i == 3 {
                // Bytes 28..32 store the page checksum and are hashed as zero.
                w0 &= 0x0000_0000_FFFF_FFFF;
            }
            r0 = _mm_crc32_u64(r0, w0);
            r1 = _mm_crc32_u64(r1, u64::from_le_bytes(c1[i]));
            r2 = _mm_crc32_u64(r2, u64::from_le_bytes(c2[i]));
            r3 = _mm_crc32_u64(r3, u64::from_le_bytes(c3[i]));
            r4 = _mm_crc32_u64(r4, u64::from_le_bytes(c4[i]));
            r5 = _mm_crc32_u64(r5, u64::from_le_bytes(c5[i]));
            r6 = _mm_crc32_u64(r6, u64::from_le_bytes(c6[i]));
            r7 = _mm_crc32_u64(r7, u64::from_le_bytes(c7[i]));
        }
        let a = shift_lut(
            shift_lut(shift_lut(r0 as u32, &SHIFT_512) ^ (r1 as u32), &SHIFT_512) ^ (r2 as u32),
            &SHIFT_512,
        ) ^ (r3 as u32);
        let b = shift_lut(
            shift_lut(shift_lut(r4 as u32, &SHIFT_512) ^ (r5 as u32), &SHIFT_512) ^ (r6 as u32),
            &SHIFT_512,
        ) ^ (r7 as u32);
        shift_lut(a, &SHIFT_2048) ^ b
    }

    #[target_feature(enable = "sse4.2")]
    fn crc32c_raw_inner(mut crc: u32, mut rest: &[u8]) -> u32 {
        while rest.len() >= 4096 {
            let (chunk, next) = rest.split_at(4096);
            crc = crc32c_block_4096::<false>(crc, chunk);
            rest = next;
        }
        while rest.len() >= 1024 {
            let (chunk, next) = rest.split_at(1024);
            let c0 = chunk[0..128].as_chunks::<8>().0;
            let c1 = chunk[128..256].as_chunks::<8>().0;
            let c2 = chunk[256..384].as_chunks::<8>().0;
            let c3 = chunk[384..512].as_chunks::<8>().0;
            let c4 = chunk[512..640].as_chunks::<8>().0;
            let c5 = chunk[640..768].as_chunks::<8>().0;
            let c6 = chunk[768..896].as_chunks::<8>().0;
            let c7 = chunk[896..1024].as_chunks::<8>().0;
            let mut r0 = u64::from(crc);
            let mut r1 = 0u64;
            let mut r2 = 0u64;
            let mut r3 = 0u64;
            let mut r4 = 0u64;
            let mut r5 = 0u64;
            let mut r6 = 0u64;
            let mut r7 = 0u64;
            for i in 0..16 {
                r0 = _mm_crc32_u64(r0, u64::from_le_bytes(c0[i]));
                r1 = _mm_crc32_u64(r1, u64::from_le_bytes(c1[i]));
                r2 = _mm_crc32_u64(r2, u64::from_le_bytes(c2[i]));
                r3 = _mm_crc32_u64(r3, u64::from_le_bytes(c3[i]));
                r4 = _mm_crc32_u64(r4, u64::from_le_bytes(c4[i]));
                r5 = _mm_crc32_u64(r5, u64::from_le_bytes(c5[i]));
                r6 = _mm_crc32_u64(r6, u64::from_le_bytes(c6[i]));
                r7 = _mm_crc32_u64(r7, u64::from_le_bytes(c7[i]));
            }
            let a = shift_lut(
                shift_lut(shift_lut(r0 as u32, &SHIFT_128) ^ (r1 as u32), &SHIFT_128) ^ (r2 as u32),
                &SHIFT_128,
            ) ^ (r3 as u32);
            let b = shift_lut(
                shift_lut(shift_lut(r4 as u32, &SHIFT_128) ^ (r5 as u32), &SHIFT_128) ^ (r6 as u32),
                &SHIFT_128,
            ) ^ (r7 as u32);
            crc = shift_lut(a, &SHIFT_512) ^ b;
            rest = next;
        }
        while rest.len() >= 256 {
            let (chunk, next) = rest.split_at(256);
            let c0 = chunk[0..64].as_chunks::<8>().0;
            let c1 = chunk[64..128].as_chunks::<8>().0;
            let c2 = chunk[128..192].as_chunks::<8>().0;
            let c3 = chunk[192..256].as_chunks::<8>().0;
            let mut r0 = u64::from(crc);
            let mut r1 = 0u64;
            let mut r2 = 0u64;
            let mut r3 = 0u64;
            for i in 0..8 {
                r0 = _mm_crc32_u64(r0, u64::from_le_bytes(c0[i]));
                r1 = _mm_crc32_u64(r1, u64::from_le_bytes(c1[i]));
                r2 = _mm_crc32_u64(r2, u64::from_le_bytes(c2[i]));
                r3 = _mm_crc32_u64(r3, u64::from_le_bytes(c3[i]));
            }
            crc = shift_lut(
                shift_lut(shift_lut(r0 as u32, &SHIFT_64) ^ (r1 as u32), &SHIFT_64) ^ (r2 as u32),
                &SHIFT_64,
            ) ^ (r3 as u32);
            rest = next;
        }
        let (blocks, mut tail) = rest.as_chunks::<8>();
        let mut crc64 = u64::from(crc);
        for block in blocks {
            crc64 = _mm_crc32_u64(crc64, u64::from_le_bytes(*block));
        }
        crc = crc64 as u32;
        if tail.len() >= 4 {
            let (w, next) = tail.split_at(4);
            crc = _mm_crc32_u32(crc, u32::from_le_bytes([w[0], w[1], w[2], w[3]]));
            tail = next;
        }
        if tail.len() >= 2 {
            let (h, next) = tail.split_at(2);
            crc = _mm_crc32_u16(crc, u16::from_le_bytes([h[0], h[1]]));
            tail = next;
        }
        if let Some(&b) = tail.first() {
            crc = _mm_crc32_u8(crc, b);
        }
        crc
    }
}

fn crc32c_append_sw(prev: u32, bytes: &[u8]) -> u32 {
    let mut crc = !prev;
    let mut rest = bytes;
    while rest.len() >= 4096 {
        let (chunk, next) = rest.split_at(4096);
        let c0 = chunk[0..512].as_chunks::<4>().0;
        let c1 = chunk[512..1024].as_chunks::<4>().0;
        let c2 = chunk[1024..1536].as_chunks::<4>().0;
        let c3 = chunk[1536..2048].as_chunks::<4>().0;
        let c4 = chunk[2048..2560].as_chunks::<4>().0;
        let c5 = chunk[2560..3072].as_chunks::<4>().0;
        let c6 = chunk[3072..3584].as_chunks::<4>().0;
        let c7 = chunk[3584..4096].as_chunks::<4>().0;
        let mut r0 = crc;
        let mut r1 = 0u32;
        let mut r2 = 0u32;
        let mut r3 = 0u32;
        let mut r4 = 0u32;
        let mut r5 = 0u32;
        let mut r6 = 0u32;
        let mut r7 = 0u32;
        for i in 0..128 {
            r0 = step4(r0, &c0[i]);
            r1 = step4(r1, &c1[i]);
            r2 = step4(r2, &c2[i]);
            r3 = step4(r3, &c3[i]);
            r4 = step4(r4, &c4[i]);
            r5 = step4(r5, &c5[i]);
            r6 = step4(r6, &c6[i]);
            r7 = step4(r7, &c7[i]);
        }
        let a = shift_lut(
            shift_lut(shift_lut(r0, &SHIFT_512) ^ r1, &SHIFT_512) ^ r2,
            &SHIFT_512,
        ) ^ r3;
        let b = shift_lut(
            shift_lut(shift_lut(r4, &SHIFT_512) ^ r5, &SHIFT_512) ^ r6,
            &SHIFT_512,
        ) ^ r7;
        crc = shift_lut(a, &SHIFT_2048) ^ b;
        rest = next;
    }
    while rest.len() >= 1024 {
        let (chunk, next) = rest.split_at(1024);
        let c0 = chunk[0..128].as_chunks::<4>().0;
        let c1 = chunk[128..256].as_chunks::<4>().0;
        let c2 = chunk[256..384].as_chunks::<4>().0;
        let c3 = chunk[384..512].as_chunks::<4>().0;
        let c4 = chunk[512..640].as_chunks::<4>().0;
        let c5 = chunk[640..768].as_chunks::<4>().0;
        let c6 = chunk[768..896].as_chunks::<4>().0;
        let c7 = chunk[896..1024].as_chunks::<4>().0;
        let mut r0 = crc;
        let mut r1 = 0u32;
        let mut r2 = 0u32;
        let mut r3 = 0u32;
        let mut r4 = 0u32;
        let mut r5 = 0u32;
        let mut r6 = 0u32;
        let mut r7 = 0u32;
        for i in 0..32 {
            r0 = step4(r0, &c0[i]);
            r1 = step4(r1, &c1[i]);
            r2 = step4(r2, &c2[i]);
            r3 = step4(r3, &c3[i]);
            r4 = step4(r4, &c4[i]);
            r5 = step4(r5, &c5[i]);
            r6 = step4(r6, &c6[i]);
            r7 = step4(r7, &c7[i]);
        }
        let a = shift_lut(
            shift_lut(shift_lut(r0, &SHIFT_128) ^ r1, &SHIFT_128) ^ r2,
            &SHIFT_128,
        ) ^ r3;
        let b = shift_lut(
            shift_lut(shift_lut(r4, &SHIFT_128) ^ r5, &SHIFT_128) ^ r6,
            &SHIFT_128,
        ) ^ r7;
        crc = shift_lut(a, &SHIFT_512) ^ b;
        rest = next;
    }
    while rest.len() >= 256 {
        let (chunk, next) = rest.split_at(256);
        let c0 = chunk[0..64].as_chunks::<4>().0;
        let c1 = chunk[64..128].as_chunks::<4>().0;
        let c2 = chunk[128..192].as_chunks::<4>().0;
        let c3 = chunk[192..256].as_chunks::<4>().0;
        let mut r0 = crc;
        let mut r1 = 0u32;
        let mut r2 = 0u32;
        let mut r3 = 0u32;
        for i in 0..16 {
            r0 = step4(r0, &c0[i]);
            r1 = step4(r1, &c1[i]);
            r2 = step4(r2, &c2[i]);
            r3 = step4(r3, &c3[i]);
        }
        crc = shift_lut(
            shift_lut(shift_lut(r0, &SHIFT_64) ^ r1, &SHIFT_64) ^ r2,
            &SHIFT_64,
        ) ^ r3;
        rest = next;
    }
    crc32c_tail(crc, rest)
}

fn crc32c_tail(mut crc: u32, bytes: &[u8]) -> u32 {
    let (blocks, tail) = bytes.as_chunks::<8>();
    for block in blocks {
        crc = step8(crc, block);
    }
    for byte in tail {
        crc = (crc >> 8) ^ TABLES[0][((crc ^ u32::from(*byte)) & 0xff) as usize];
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::crc32c;

    // Preserve the previous implementation as an independent, slow test oracle.
    // Production builds contain neither this function nor its per-bit loop.
    fn bitwise_reference(bytes: &[u8]) -> u32 {
        let mut crc = !0u32;
        for byte in bytes {
            crc ^= u32::from(*byte);
            for _ in 0..8 {
                crc = (crc >> 1) ^ (0x82f6_3b78 & 0u32.wrapping_sub(crc & 1));
            }
        }
        !crc
    }

    fn random_bytes(length: usize, mut seed: u64) -> Vec<u8> {
        (0..length)
            .map(|_| {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                (seed >> 32) as u8
            })
            .collect()
    }

    #[test]
    fn standard_and_rfc3720_golden_vectors() {
        assert_eq!(crc32c(b""), 0);
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        // RFC 3720 Appendix B.4 gives digest bytes in little-endian order:
        // https://www.rfc-editor.org/rfc/rfc3720#appendix-B.4
        assert_eq!(crc32c(&[0; 32]), 0x8a91_36aa);
        assert_eq!(crc32c(&[0xff; 32]), 0x62a8_ab43);
        let ascending = (0..32u8).collect::<Vec<_>>();
        let descending = (0..32u8).rev().collect::<Vec<_>>();
        assert_eq!(crc32c(&ascending), 0x46dd_794e);
        assert_eq!(crc32c(&descending), 0x113f_db5c);
        let mut read_pdu = [0; 48];
        read_pdu[0] = 0x01;
        read_pdu[1] = 0xc0;
        read_pdu[16] = 0x14;
        read_pdu[22] = 0x04;
        read_pdu[27] = 0x14;
        read_pdu[31] = 0x18;
        read_pdu[32] = 0x28;
        read_pdu[40] = 0x02;
        assert_eq!(crc32c(&read_pdu), 0xd996_3a56);
    }

    #[test]
    fn all_byte_values_and_individual_input_bits_match_original() {
        for byte in 0..=u8::MAX {
            assert_eq!(crc32c(&[byte]), bitwise_reference(&[byte]));
        }
        for fill in [0, 0xff, 0x55, 0xaa] {
            let mut input = [fill; 64];
            assert_eq!(crc32c(&input), bitwise_reference(&input));
            for bit in 0..input.len() * 8 {
                input[bit / 8] ^= 1 << (bit % 8);
                assert_eq!(
                    crc32c(&input),
                    bitwise_reference(&input),
                    "fill {fill}, bit {bit}"
                );
                input[bit / 8] ^= 1 << (bit % 8);
            }
        }
    }

    #[test]
    fn all_short_lengths_and_unaligned_offsets_match_original() {
        for seed in [0, 1, u64::MAX, 0x0123_4567_89ab_cdef] {
            let input = random_bytes(257 + 15, seed);
            for offset in 0..16 {
                for length in 0..=257 {
                    let slice = &input[offset..offset + length];
                    assert_eq!(
                        crc32c(slice),
                        bitwise_reference(slice),
                        "seed {seed}, offset {offset}, length {length}"
                    );
                }
            }
        }
    }

    #[test]
    fn page_and_wal_frame_boundaries_match_original() {
        // Includes the 4092-byte superblock checksum span, 4096-byte pages,
        // 64 KiB, the 80-byte WAL prefix and complete zero/one-image frames.
        let lengths = [
            511, 512, 513, 1023, 1024, 1025, 4091, 4092, 4093, 4095, 4096, 4097, 65535, 65536,
            65537, 8191, 8192, 8193, 79, 80, 81, 4187, 4188, 4189, 8291, 8292, 8293,
        ];
        for seed in [0, 1, u64::MAX, 0xfedc_ba98_7654_3210] {
            let input = random_bytes(65537 + 15, seed);
            for offset in 0..16 {
                for length in lengths {
                    let slice = &input[offset..offset + length];
                    assert_eq!(
                        crc32c(slice),
                        bitwise_reference(slice),
                        "seed {seed}, offset {offset}, length {length}"
                    );
                }
            }
        }
    }

    #[test]
    fn incremental_crc32c_append_matches_single_pass_across_splits() {
        use super::{crc32c_append, crc32c_append_sw, crc32c_page_masked};
        let data = random_bytes(40_000, 0xfeed_cafe_1234_5678);
        let whole = crc32c(&data);
        for chunk_size in [1, 7, 15, 31, 32, 128, 4096, 8191, 8192, 8193, 16384] {
            let mut acc = 0u32;
            let mut acc_sw = 0u32;
            acc = crc32c_append(acc, &[]);
            acc_sw = crc32c_append_sw(acc_sw, &[]);
            for chunk in data.chunks(chunk_size) {
                acc = crc32c_append(acc, chunk);
                acc = crc32c_append(acc, &[]);
                acc_sw = crc32c_append_sw(acc_sw, chunk);
                assert_eq!(acc, acc_sw, "hw/sw mismatch at chunk_size={chunk_size}");
            }
            assert_eq!(acc, whole, "chunk_size={chunk_size}");
        }
        for len in [
            0, 1, 15, 28, 32, 64, 255, 256, 257, 1024, 4092, 4096, 8192, 16385,
        ] {
            let slice = &data[..len];
            assert_eq!(crc32c(slice), crc32c_append_sw(0, slice), "len={len}");
        }
        for offset in [0usize, 1, 7, 500] {
            let mut page: [u8; 4096] = data[offset..offset + 4096].try_into().unwrap();
            let got = crc32c_page_masked(&page);
            for idx in [0usize, 24, 27, 28, 31, 32, 511, 512, 2048, 4095] {
                let mut flipped = page;
                flipped[idx] ^= 0x80;
                if (28..32).contains(&idx) {
                    assert_eq!(crc32c_page_masked(&flipped), got, "mask byte {idx}");
                } else {
                    assert_ne!(crc32c_page_masked(&flipped), got, "payload byte {idx}");
                }
            }
            page[28..32].fill(0);
            assert_eq!(got, crc32c_append_sw(0, &page), "offset={offset}");
        }
    }
}
