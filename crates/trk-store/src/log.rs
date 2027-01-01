//! CRC32C-framed append-only files. The metric WAL and the Mode 1 catalog journal both use them.
//!
//! Frame: `magic:[u8;4] version:u16 kind:u16 len:u32 crc32c:u32 payload`. The CRC covers everything
//! but itself. A frame that fails its check ends the readable log: at the tail of the newest file
//! that is a torn write and is cut off; anywhere else it is corruption and startup stops.

use crate::{io_err, wire::crc32c};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};
use trk_core::Result;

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

/// Calls `f(kind, payload)` for every intact frame, in order.
pub fn read(path: &Path, magic: [u8; 4], f: impl FnMut(u16, &[u8]) -> Result<()>) -> Result<Extent> {
    read_from(path, 0, magic, f)
}

/// Calls `f(kind, payload)` for every intact frame starting at byte `offset`.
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
    while let Some(head) = data.get(at..at + HEADER) {
        let word = |i: usize| u32::from_le_bytes([head[i], head[i + 1], head[i + 2], head[i + 3]]);
        let body = at + HEADER;
        let Some(payload) = data.get(body..body.saturating_add(word(8) as usize)) else { break };
        let version = u16::from_le_bytes([head[4], head[5]]);
        if head[..4] != magic || crc32c(crc32c(0, &head[..12]), payload) != word(12) {
            break;
        }
        if version != VERSION {
            return Err(trk_core::Error::Unsupported(format!("log version {version} in {}", path.display())));
        }
        f(u16::from_le_bytes([head[6], head[7]]), payload)?;
        at = body + payload.len();
    }
    Ok(Extent { valid: offset + at as u64, total: offset + data.len() as u64 })
}

pub struct Writer {
    file: File,
    pub len: u64,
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
        Ok(Self { file: open().map_err(io_err("open log"))?, len: valid })
    }

    /// Appends whole frames and waits for the disk. On failure the file is cut back, so a half
    /// written group cannot sit in front of later frames.
    pub fn append(&mut self, frames: &[u8]) -> Result<()> {
        let result = self.file.write_all(frames).and_then(|()| self.file.sync_data());
        match result {
            Ok(()) => {
                self.len += frames.len() as u64;
                Ok(())
            }
            Err(e) => {
                let undo = self.file.set_len(self.len).and_then(|()| self.file.sync_data());
                if let Err(undo) = undo {
                    tracing::error!("could not undo a failed log append: {undo}");
                }
                Err(io_err("append to log")(e))
            }
        }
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

    #[test]
    fn a_flipped_bit_ends_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let mut bytes = vec![];
        push_frame(&mut bytes, MAGIC, 1, &[b"payload"]);
        for i in 0..bytes.len() {
            let mut bad = bytes.clone();
            bad[i] ^= 4;
            std::fs::write(&path, &bad).unwrap();
            assert_eq!(frames(&path).0.len(), 0, "byte {i}");
        }
    }
}
