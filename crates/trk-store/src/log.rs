//! CRC32C-framed append-only files. The metric WAL and the Mode 1 catalog journal both use them.
//!
//! Frame: `magic:[u8;4] version:u16 kind:u16 len:u32 crc32c:u32 payload`. The CRC covers everything
//! but itself.
//!
//! A crash can only leave the last write unfinished: a frame that ends early, or whose last pages
//! never reached the disk. Such a torn tail was never acknowledged, and the newest file may be cut
//! back to it. A bad frame with anything written behind it is damage to data that was acknowledged.
//! Then reading stops with an error, because cutting there would drop the records that follow.

use crate::{io_err, wire::crc32c};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};
use trk_core::{Error, Result};

pub const VERSION: u16 = 1;
const HEADER: usize = 16;

pub fn push_frame(out: &mut Vec<u8>, magic: [u8; 4], kind: u16, payload: &[&[u8]]) {
    let len: usize = payload.iter().map(|p| p.len()).sum();
    let mut head = [0; 12];
    head[..4].copy_from_slice(&magic);
    head[4..6].copy_from_slice(&VERSION.to_le_bytes());
    head[6..8].copy_from_slice(&kind.to_le_bytes());
    head[8..12].copy_from_slice(&(len as u32).to_le_bytes());
    let crc = payload.iter().fold(crc32c(0, &head), |crc, p| crc32c(crc, p));
    out.reserve(HEADER + len);
    out.extend_from_slice(&head);
    out.extend_from_slice(&crc.to_le_bytes());
    payload.iter().for_each(|p| out.extend_from_slice(p));
}

/// How much of a log could be read.
#[derive(Debug, PartialEq, Eq)]
pub struct Extent {
    pub valid: u64,
    pub total: u64,
}

impl Extent {
    pub fn is_torn(&self) -> bool {
        self.valid < self.total
    }
}

/// A frame whose length fits into the data, and whether its checksum holds.
struct Found<'a> {
    version: u16,
    kind: u16,
    payload: &'a [u8],
    end: usize,
    intact: bool,
}

fn frame_at(data: &[u8], at: usize, magic: [u8; 4]) -> Option<Found<'_>> {
    let body = at + HEADER;
    let head = data.get(at..body).filter(|h| h[..4] == magic)?;
    let word = |i: usize| u32::from_le_bytes([head[i], head[i + 1], head[i + 2], head[i + 3]]);
    let end = body.saturating_add(word(8) as usize);
    let payload = data.get(body..end)?;
    Some(Found {
        version: u16::from_le_bytes([head[4], head[5]]),
        kind: u16::from_le_bytes([head[6], head[7]]),
        payload,
        end,
        intact: crc32c(crc32c(0, &head[..12]), payload) == word(12),
    })
}

/// Why the bytes from a bad frame at `at` cannot be what a crash leaves of the last write.
fn damage(data: &[u8], at: usize, magic: [u8; 4]) -> Option<String> {
    // The length of the bad frame may be what is damaged, so look for the next one everywhere.
    let starts = (at + 1..data.len()).filter(|i| data[*i..].starts_with(&magic));
    if let Some(next) = starts.into_iter().find(|i| frame_at(data, *i, magic).is_some_and(|f| f.intact)) {
        return Some(format!("an intact record follows at byte {next}"));
    }
    let end = frame_at(data, at, magic)?.end;
    data[end..].iter().any(|b| *b != 0).then(|| format!("more was written after it, from byte {end}"))
}

/// Calls `f(kind, payload)` for every intact frame, in order. Changes nothing on disk.
pub fn read(path: &Path, magic: [u8; 4], f: impl FnMut(u16, &[u8]) -> Result<()>) -> Result<Extent> {
    read_from(path, 0, magic, f)
}

/// Calls `f(kind, payload)` for every intact frame starting at byte `offset`. Changes nothing on disk.
pub fn read_from(
    path: &Path,
    offset: u64,
    magic: [u8; 4],
    mut f: impl FnMut(u16, &[u8]) -> Result<()>,
) -> Result<Extent> {
    let mut file = File::open(path).map_err(io_err("read log"))?;
    let total = file.metadata().map_err(io_err("stat log"))?.len();
    if total <= offset {
        return Ok(Extent { valid: offset.min(total), total });
    }
    file.seek(SeekFrom::Start(offset)).map_err(io_err("seek log"))?;
    let mut data = Vec::with_capacity((total - offset) as usize);
    file.read_to_end(&mut data).map_err(io_err("read log"))?;
    let mut at = 0;
    while let Some(frame) = frame_at(&data, at, magic).filter(|f| f.intact) {
        if frame.version != VERSION {
            return Err(Error::Unsupported(format!("log version {} in {}", frame.version, path.display())));
        }
        f(frame.kind, frame.payload)?;
        at = frame.end;
    }
    if let Some(why) = damage(&data, at, magic) {
        return Err(Error::Corrupt(format!(
            "{} is damaged at byte {at}, and {why}; nothing was changed, restore the store from a backup",
            path.display()
        )));
    }
    Ok(Extent { valid: offset + at as u64, total: offset + data.len() as u64 })
}

pub struct Writer {
    file: File,
    pub len: u64,
    /// A failed append may have left bytes after `len`.
    half_written: bool,
}

impl Writer {
    /// Opens for appending after `valid` bytes, discarding anything past them.
    pub fn open(path: &Path, valid: u64) -> Result<Self> {
        let open = || -> std::io::Result<File> {
            let file = OpenOptions::new().create(true).append(true).open(path)?;
            if file.metadata()?.len() > valid {
                file.set_len(valid)?;
                file.sync_all()?;
            }
            Ok(file)
        };
        Ok(Self { file: open().map_err(io_err("open log"))?, len: valid, half_written: false })
    }

    /// Appends whole frames and waits for the disk. On failure the file is cut back, so a half
    /// written group cannot sit in front of later frames. Nothing is appended until that worked.
    pub fn append(&mut self, frames: &[u8]) -> Result<()> {
        if self.half_written {
            self.cut_back().map_err(io_err("undo a failed log append"))?;
        }
        if let Err(e) = self.file.write_all(frames).and_then(|()| self.file.sync_data()) {
            self.half_written = true;
            if let Err(undo) = self.cut_back() {
                tracing::error!("could not undo a failed log append, will retry before the next one: {undo}");
            }
            return Err(io_err("append to log")(e));
        }
        self.len += frames.len() as u64;
        Ok(())
    }

    fn cut_back(&mut self) -> std::io::Result<()> {
        self.file.set_len(self.len)?;
        self.file.sync_data()?;
        self.half_written = false;
        Ok(())
    }
}

/// Makes a create, rename or delete inside `dir` durable.
pub fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir).and_then(|d| d.sync_all()).map_err(io_err("sync directory"))
}

/// Replaces `path` atomically: temporary file, fsync, rename, fsync of the directory.
pub fn replace(path: &Path, data: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let write = || {
        let mut f = File::create(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)
    };
    write().map_err(io_err("replace file"))?;
    path.parent().map_or(Ok(()), sync_dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAGIC: [u8; 4] = *b"TEST";

    fn frames(path: &Path) -> (Vec<Vec<u8>>, Extent) {
        let mut out = vec![];
        let extent = read(path, MAGIC, |_, p| {
            out.push(p.to_vec());
            Ok(())
        });
        (out, extent.unwrap())
    }

    #[test]
    fn a_torn_tail_is_cut_and_appends_continue() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let mut bytes = vec![];
        push_frame(&mut bytes, MAGIC, 1, &[b"hello ", b"world"]);
        let first = bytes.len();
        push_frame(&mut bytes, MAGIC, 2, &[b"second"]);
        for cut in first..bytes.len() {
            std::fs::write(&path, &bytes[..cut]).unwrap();
            let (got, extent) = frames(&path);
            assert_eq!(got, [b"hello world".to_vec()]);
            assert_eq!((extent.valid, extent.is_torn()), (first as u64, cut > first));

            let mut w = Writer::open(&path, extent.valid).unwrap();
            let mut next = vec![];
            push_frame(&mut next, MAGIC, 3, &[b"third"]);
            w.append(&next).unwrap();
            assert_eq!(frames(&path).0, [b"hello world".to_vec(), b"third".to_vec()]);
        }
    }

    fn failure(path: &Path) -> String {
        let before = std::fs::read(path).unwrap();
        let e = read(path, MAGIC, |_, _| Ok(())).unwrap_err();
        assert!(matches!(e, trk_core::Error::Corrupt(_)), "{e}");
        assert_eq!(std::fs::read(path).unwrap(), before);
        e.to_string()
    }

    #[test]
    fn a_flipped_bit_is_never_read_as_data() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let mut bytes = vec![];
        push_frame(&mut bytes, MAGIC, 1, &[b"payload"]);
        for i in 0..bytes.len() {
            let mut bad = bytes.clone();
            bad[i] ^= 4;
            std::fs::write(&path, &bad).unwrap();
            // A length that became shorter leaves bytes behind the frame, which no crash does.
            if i == 8 {
                failure(&path);
            } else {
                let (got, extent) = frames(&path);
                assert_eq!((got.len(), extent.valid), (0, 0), "byte {i}");
            }
        }
    }

    #[test]
    fn damage_before_an_intact_frame_is_not_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let mut bytes = vec![];
        let mut starts = vec![];
        for payload in [b"first ", b"second", b"third "] {
            starts.push(bytes.len());
            push_frame(&mut bytes, MAGIC, 1, &[payload]);
        }
        // Every byte of the first two frames, the length field included.
        for i in 0..starts[2] {
            for bit in [1, 0x80] {
                let mut bad = bytes.clone();
                bad[i] ^= bit;
                std::fs::write(&path, &bad).unwrap();
                let (at, next) = if i < starts[1] { (0, starts[1]) } else { (starts[1], starts[2]) };
                let e = failure(&path);
                assert!(e.contains(&format!("byte {at},")) && e.contains(&format!("byte {next}")), "byte {i}: {e}");
            }
        }
        // The third frame is itself cut short, so nothing intact follows the damage in the second.
        let mut bad = bytes[..bytes.len() - 2].to_vec();
        bad[starts[1] + HEADER] ^= 1;
        std::fs::write(&path, &bad).unwrap();
        assert!(failure(&path).contains(&format!("byte {},", starts[1])));
    }

    #[test]
    fn pages_that_never_landed_are_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let mut bytes = vec![];
        push_frame(&mut bytes, MAGIC, 1, &[b"kept"]);
        let first = bytes.len();
        push_frame(&mut bytes, MAGIC, 1, &[&[7; 9000]]);
        // The file grew to its full length, but only part of the last frame reached the disk.
        for (from, to) in [(first, bytes.len()), (first + 4, bytes.len()), (4096, 8192), (8192, bytes.len())] {
            let mut torn = bytes.clone();
            torn[from..to].fill(0);
            for zeros in [0, 4096] {
                torn.resize(bytes.len() + zeros, 0);
                std::fs::write(&path, &torn).unwrap();
                let (got, extent) = frames(&path);
                assert_eq!((got, extent.valid), (vec![b"kept".to_vec()], first as u64), "{from}..{to}");
                assert!(extent.is_torn());
            }
        }
    }

    #[test]
    fn a_half_written_group_is_cut_before_the_next_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let mut frame = vec![];
        push_frame(&mut frame, MAGIC, 1, &[b"whole"]);
        let mut w = Writer::open(&path, 0).unwrap();
        w.append(&frame).unwrap();
        // What a failed write leaves when cutting the file back failed too.
        w.file.write_all(&frame[..9]).unwrap();
        w.half_written = true;
        w.append(&frame).unwrap();
        let (got, extent) = frames(&path);
        assert_eq!((got.len(), extent.is_torn(), extent.valid), (2, false, w.len));
    }
}
