//! Little-endian byte helpers and CRC32C, shared by the WAL, the catalog log and segment sidecars.

use trk_core::{Error, Result};

#[derive(Default)]
pub struct Put(pub Vec<u8>);

impl Put {
    pub fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    pub fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn i32(&mut self, v: i32) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn i64(&mut self, v: i64) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn f64(&mut self, v: f64) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn bytes(&mut self, v: &[u8]) {
        self.0.extend_from_slice(v);
    }
}

/// Bounds-checked reader: damaged input is `Corrupt`, never a panic.
pub struct Get<'a>(pub &'a [u8]);

macro_rules! get {
    ($($name:ident: $ty:ty),*) => {$(
        pub fn $name(&mut self) -> Result<$ty> {
            Ok(<$ty>::from_le_bytes(self.array()?))
        }
    )*};
}

impl<'a> Get<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if n > self.0.len() {
            return Err(Error::Corrupt("record is shorter than its header says".into()));
        }
        let (head, tail) = self.0.split_at(n);
        self.0 = tail;
        Ok(head)
    }
    pub fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut out = [0; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }
    /// A count of items at least `size` bytes each, checked against what is left to read.
    pub fn count(&mut self, size: usize) -> Result<usize> {
        let n = self.u32()? as usize;
        if n.saturating_mul(size) > self.0.len() {
            return Err(Error::Corrupt("record count exceeds its data".into()));
        }
        Ok(n)
    }
    get! { u8: u8, u32: u32, i32: i32, u64: u64, i64: i64, f64: f64 }
}

const TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 1 { (crc >> 1) ^ 0x82F6_3B78 } else { crc >> 1 };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

fn crc_table(mut crc: u32, data: &[u8]) -> u32 {
    for b in data {
        crc = (crc >> 8) ^ TABLE[((crc ^ u32::from(*b)) & 0xff) as usize];
    }
    crc
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
fn crc_sse42(crc: u32, data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};
    let (words, rest) = data.as_chunks::<8>();
    let wide = words.iter().fold(u64::from(crc), |crc, w| _mm_crc32_u64(crc, u64::from_le_bytes(*w)));
    rest.iter().fold(wide as u32, |crc, b| _mm_crc32_u8(crc, *b))
}

/// CRC32C (Castagnoli). Start with `0`; feed the result back in to continue over more data.
pub fn crc32c(crc: u32, data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("sse4.2") {
        // SAFETY: the feature was just detected.
        return !unsafe { crc_sse42(!crc, data) };
    }
    !crc_table(!crc, data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc_matches_the_published_check_value() {
        assert_eq!(crc32c(0, b"123456789"), 0xE306_9283);
        assert_eq!(!crc_table(!0, b"123456789"), 0xE306_9283);
        let data: Vec<u8> = (0..1000).map(|i| (i * 7) as u8).collect();
        assert_eq!(crc32c(crc32c(0, &data[..333]), &data[333..]), !crc_table(!0, &data));
    }

    #[test]
    fn short_reads_are_corrupt() {
        assert!(matches!(Get(&[1, 2]).u32(), Err(Error::Corrupt(_))));
        assert!(matches!(Get(&[255, 255, 255, 255, 0]).count(1), Err(Error::Corrupt(_))));
    }
}
