//! Table-driven IEEE CRC-32 (slicing-by-8).

pub(crate) const fn crc_tables() -> [[u32; 256]; 8] {
    let mut t = [[0; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut j = 0;
        while j < 8 {
            c = (c >> 1) ^ (0xedb88320 & 0u32.wrapping_sub(c & 1));
            j += 1;
        }
        t[0][i] = c;
        i += 1;
    }
    let mut k = 1;
    while k < 8 {
        let mut i = 0;
        while i < 256 {
            let c = t[k - 1][i];
            t[k][i] = (c >> 8) ^ t[0][(c & 255) as usize];
            i += 1;
        }
        k += 1;
    }
    t
}
pub(crate) static CRC_TABLES: [[u32; 256]; 8] = crc_tables();
pub(crate) fn crc(b: &[u8]) -> u32 {
    let t = &CRC_TABLES;
    let mut c = !0u32;
    let mut chunks = b.chunks_exact(8);
    for x in &mut chunks {
        let a = c ^ u32::from_le_bytes(x[..4].try_into().unwrap());
        c = t[7][(a & 255) as usize]
            ^ t[6][((a >> 8) & 255) as usize]
            ^ t[5][((a >> 16) & 255) as usize]
            ^ t[4][(a >> 24) as usize]
            ^ t[3][x[4] as usize]
            ^ t[2][x[5] as usize]
            ^ t[1][x[6] as usize]
            ^ t[0][x[7] as usize];
    }
    for &v in chunks.remainder() {
        c = (c >> 8) ^ t[0][((c ^ v as u32) & 255) as usize];
    }
    !c
}
