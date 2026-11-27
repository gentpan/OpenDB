// Portable slicing-by-32 CRC32C, with no alignment or CPU feature requirements.

const POLYNOMIAL: u32 = 0x82f6_3b78;

const fn make_tables() -> [[u32; 256]; 32] {
    let mut tables = [[0u32; 256]; 32];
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
    while lane < 32 {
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

// Generated at compile time; shared read-only storage occupies 32 KiB.
static TABLES: [[u32; 256]; 32] = make_tables();

/// Castagnoli CRC32C, reflected polynomial 0x82f63b78, initial/final XOR 0xffffffff.
/// Uses slicing-by-16 for page-sized input and slicing-by-32 for bulk WAL input.
/// The result and on-disk checksum bytes match the original bitwise algorithm.
pub fn crc32c(bytes: &[u8]) -> u32 {
    if bytes.len() < 8192 {
        return crc32c_page(bytes);
    }
    let mut crc = !0u32;
    let (blocks, tail) = bytes.as_chunks::<32>();
    for block in blocks {
        let first = u32::from_le_bytes(block[..4].try_into().unwrap()) ^ crc;
        crc = TABLES[31][(first & 0xff) as usize]
            ^ TABLES[30][((first >> 8) & 0xff) as usize]
            ^ TABLES[29][((first >> 16) & 0xff) as usize]
            ^ TABLES[28][((first >> 24) & 0xff) as usize]
            ^ TABLES[27][block[4] as usize]
            ^ TABLES[26][block[5] as usize]
            ^ TABLES[25][block[6] as usize]
            ^ TABLES[24][block[7] as usize]
            ^ TABLES[23][block[8] as usize]
            ^ TABLES[22][block[9] as usize]
            ^ TABLES[21][block[10] as usize]
            ^ TABLES[20][block[11] as usize]
            ^ TABLES[19][block[12] as usize]
            ^ TABLES[18][block[13] as usize]
            ^ TABLES[17][block[14] as usize]
            ^ TABLES[16][block[15] as usize]
            ^ TABLES[15][block[16] as usize]
            ^ TABLES[14][block[17] as usize]
            ^ TABLES[13][block[18] as usize]
            ^ TABLES[12][block[19] as usize]
            ^ TABLES[11][block[20] as usize]
            ^ TABLES[10][block[21] as usize]
            ^ TABLES[9][block[22] as usize]
            ^ TABLES[8][block[23] as usize]
            ^ TABLES[7][block[24] as usize]
            ^ TABLES[6][block[25] as usize]
            ^ TABLES[5][block[26] as usize]
            ^ TABLES[4][block[27] as usize]
            ^ TABLES[3][block[28] as usize]
            ^ TABLES[2][block[29] as usize]
            ^ TABLES[1][block[30] as usize]
            ^ TABLES[0][block[31] as usize];
    }
    crc32c_tail(crc, tail)
}
fn crc32c_page(bytes: &[u8]) -> u32 {
    crc32c_tail(!0u32, bytes)
}
fn crc32c_tail(mut crc: u32, bytes: &[u8]) -> u32 {
    let (blocks, tail) = bytes.as_chunks::<16>();
    for block in blocks {
        let word = u64::from_le_bytes(block[..8].try_into().unwrap()) ^ u64::from(crc);
        let second = u64::from_le_bytes(block[8..].try_into().unwrap());
        crc = TABLES[15][(word & 0xff) as usize]
            ^ TABLES[14][((word >> 8) & 0xff) as usize]
            ^ TABLES[13][((word >> 16) & 0xff) as usize]
            ^ TABLES[12][((word >> 24) & 0xff) as usize]
            ^ TABLES[11][((word >> 32) & 0xff) as usize]
            ^ TABLES[10][((word >> 40) & 0xff) as usize]
            ^ TABLES[9][((word >> 48) & 0xff) as usize]
            ^ TABLES[8][((word >> 56) & 0xff) as usize]
            ^ TABLES[7][(second & 0xff) as usize]
            ^ TABLES[6][((second >> 8) & 0xff) as usize]
            ^ TABLES[5][((second >> 16) & 0xff) as usize]
            ^ TABLES[4][((second >> 24) & 0xff) as usize]
            ^ TABLES[3][((second >> 32) & 0xff) as usize]
            ^ TABLES[2][((second >> 40) & 0xff) as usize]
            ^ TABLES[1][((second >> 48) & 0xff) as usize]
            ^ TABLES[0][((second >> 56) & 0xff) as usize];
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
}
