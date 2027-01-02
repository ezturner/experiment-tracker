//! Byte-range access to immutable segment files.

use crate::io_err;
use bytes::Bytes;
use parquet::file::reader::{ChunkReader, Length};
use rayon::prelude::*;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::{
    fs::File,
    io::Write,
    ops::Range,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};
use trk_core::Result;

/// Where segments live. Modes 1 and 2 use the local disk; Mode 3 plugs in object storage here.
pub trait SegmentIo: Send + Sync {
    /// Reads several ranges, coalescing neighbours into one request each.
    fn get_ranges(&self, path: &str, ranges: &[Range<u64>]) -> Result<Vec<Bytes>>;
    fn size(&self, path: &str) -> Result<u64>;
    /// Local file to stream a large object into. [`SegmentIo::publish`] makes it visible.
    fn staging(&self, path: &str) -> Result<PathBuf>;
    /// Moves a finished object into place; readers never see it half written.
    fn publish(&self, staged: &Path, path: &str) -> Result<()>;
    fn put(&self, path: &str, data: &[u8]) -> Result<()>;
    /// Returns once these published objects would survive a power cut. Call before committing them
    /// to the manifest.
    fn sync(&self, paths: &[&str]) -> Result<()>;
    /// Deletes objects the manifest no longer mentions. Missing ones are fine.
    fn remove(&self, paths: &[String]) -> Result<()>;
    /// Every object below `prefix` with its size and modification time.
    fn list(&self, prefix: &str) -> Result<Vec<(String, u64, i64)>>;
    /// `(requests, bytes)` so far.
    fn counters(&self) -> (u64, u64);
}

/// Removes an unpublished staging file on drop so failed writes never accumulate temp files.
pub(crate) struct StagedFile(Option<PathBuf>);

impl StagedFile {
    pub fn new(path: PathBuf) -> Self {
        Self(Some(path))
    }
    pub fn path(&self) -> &Path {
        self.0.as_deref().expect("staged file already consumed")
    }
    pub fn published(mut self) {
        self.0 = None;
    }
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Ranges closer than this are fetched together: a skipped gap costs less than a round trip.
const GAP: u64 = 64 << 10;

pub struct LocalIo {
    root: PathBuf,
    requests: AtomicU64,
    bytes: AtomicU64,
}

impl LocalIo {
    pub fn new(root: PathBuf) -> Self {
        Self { root, requests: AtomicU64::new(0), bytes: AtomicU64::new(0) }
    }
}

impl SegmentIo for LocalIo {
    fn get_ranges(&self, path: &str, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let file = File::open(self.root.join(path)).map_err(io_err("open segment"))?;
        let mut order: Vec<usize> = (0..ranges.len()).collect();
        order.sort_by_key(|i| ranges[*i].start);
        let mut out = vec![Bytes::new(); ranges.len()];
        let mut i = 0;
        while i < order.len() {
            let start = ranges[order[i]].start;
            let (mut end, mut j) = (ranges[order[i]].end, i + 1);
            while j < order.len() && ranges[order[j]].start <= end + GAP {
                end = end.max(ranges[order[j]].end);
                j += 1;
            }
            let mut buf = vec![0; end.saturating_sub(start) as usize];
            file.read_exact_at(&mut buf, start).map_err(io_err("read segment"))?;
            self.requests.fetch_add(1, Relaxed);
            self.bytes.fetch_add(buf.len() as u64, Relaxed);
            let block = Bytes::from(buf);
            for k in &order[i..j] {
                let r = &ranges[*k];
                out[*k] = block.slice((r.start - start) as usize..(r.end.max(r.start) - start) as usize);
            }
            i = j;
        }
        Ok(out)
    }

    fn size(&self, path: &str) -> Result<u64> {
        std::fs::metadata(self.root.join(path)).map(|m| m.len()).map_err(io_err("find segment"))
    }

    fn put(&self, path: &str, data: &[u8]) -> Result<()> {
        let staged = StagedFile::new(self.staging(path)?);
        File::create(staged.path()).and_then(|mut f| f.write_all(data)).map_err(io_err("write segment"))?;
        self.publish(staged.path(), path)?;
        staged.published();
        Ok(())
    }

    fn sync(&self, paths: &[&str]) -> Result<()> {
        // Many small files: one filesystem-wide flush beats thousands of individual ones.
        #[cfg(target_os = "linux")]
        if paths.len() > 256 {
            let root = File::open(&self.root).map_err(io_err("open data directory"))?;
            // SAFETY: the descriptor is open for the duration of the call.
            return match unsafe { libc::syncfs(root.as_raw_fd()) } {
                0 => Ok(()),
                _ => Err(io_err("sync segments")(std::io::Error::last_os_error())),
            };
        }
        let sync = |path: &std::path::Path| File::open(path)?.sync_all();
        paths.par_iter().try_for_each(|p| sync(&self.root.join(p))).map_err(io_err("sync segments"))?;
        // The files' names live in their directories, up to the data directory itself.
        let mut dirs: Vec<PathBuf> = vec![];
        for p in paths {
            dirs.extend(
                self.root.join(p).ancestors().skip(1).take_while(|d| d.starts_with(&self.root)).map(PathBuf::from),
            );
        }
        dirs.sort_unstable();
        dirs.dedup();
        dirs.par_iter().try_for_each(|d| sync(d)).map_err(io_err("sync segment directories"))
    }

    fn list(&self, prefix: &str) -> Result<Vec<(String, u64, i64)>> {
        let mut out = vec![];
        let mut dirs = vec![self.root.join(prefix)];
        while let Some(dir) = dirs.pop() {
            if !dir.exists() {
                continue;
            }
            for entry in std::fs::read_dir(&dir).map_err(io_err("list segments"))? {
                let entry = entry.map_err(io_err("list segments"))?;
                let meta = entry.metadata().map_err(io_err("list segments"))?;
                if meta.is_dir() {
                    dirs.push(entry.path());
                } else if let Ok(path) = entry.path().strip_prefix(&self.root) {
                    let modified = meta.modified().ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok());
                    out.push((
                        path.to_string_lossy().into_owned(),
                        meta.len(),
                        modified.map_or(0, |d| d.as_millis() as i64),
                    ));
                }
            }
        }
        Ok(out)
    }

    fn remove(&self, paths: &[String]) -> Result<()> {
        paths.par_iter().try_for_each(|p| match std::fs::remove_file(self.root.join(p)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(io_err("delete segment")(e)),
            _ => Ok(()),
        })?;
        let mut dirs: Vec<PathBuf> = paths.iter().filter_map(|p| self.root.join(p).parent().map(Into::into)).collect();
        dirs.sort_unstable();
        dirs.dedup();
        // Only empty ones go: whatever else lies in there is not ours to delete.
        dirs.par_iter().for_each(|d| drop(std::fs::remove_dir(d)));
        Ok(())
    }

    fn staging(&self, path: &str) -> Result<PathBuf> {
        static SERIAL: AtomicU64 = AtomicU64::new(0);
        let id = SERIAL.fetch_add(1, Relaxed);
        let mut full = self.root.join(path).into_os_string();
        full.push(format!(".{}.{id:x}.tmp", std::process::id()));
        let full = PathBuf::from(full);
        if let Some(dir) = full.parent() {
            std::fs::create_dir_all(dir).map_err(io_err("create segment directory"))?;
        }
        Ok(full)
    }

    fn publish(&self, staged: &Path, path: &str) -> Result<()> {
        std::fs::rename(staged, self.root.join(path)).map_err(io_err("publish segment"))
    }

    fn counters(&self) -> (u64, u64) {
        (self.requests.load(Relaxed), self.bytes.load(Relaxed))
    }
}

/// Bytes already fetched, served to the Parquet reader at their file offsets.
#[derive(Clone)]
pub struct Fetched {
    pub len: u64,
    /// Sorted by offset.
    pub blocks: std::sync::Arc<Vec<(u64, Bytes)>>,
}

impl Fetched {
    fn find(&self, start: u64, len: usize) -> parquet::errors::Result<Bytes> {
        let i = self.blocks.partition_point(|(at, _)| *at <= start);
        let hit = i.checked_sub(1).map(|i| &self.blocks[i]).and_then(|(at, b)| {
            let from = (start - at) as usize;
            (from + len <= b.len()).then(|| b.slice(from..from + len))
        });
        hit.ok_or_else(|| parquet::errors::ParquetError::EOF(format!("range {start}+{len} was not fetched")))
    }
}

impl Length for Fetched {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for Fetched {
    type T = bytes::buf::Reader<Bytes>;
    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        use bytes::Buf;
        let i = self.blocks.partition_point(|(at, _)| *at <= start);
        let left =
            i.checked_sub(1).map(|i| &self.blocks[i]).map_or(0, |(at, b)| (at + b.len() as u64).saturating_sub(start));
        Ok(self.find(start, left as usize)?.reader())
    }
    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.find(start, length)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn near_ranges_share_a_request_and_come_back_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let io = LocalIo::new(dir.path().to_owned());
        let data: Vec<u8> = (0..1_000_000u32).map(|i| (i % 251) as u8).collect();
        io.put("a/b", &data).unwrap();
        let ranges = [900_000..900_010, 5..10, 20..30, 7..25];
        let got = io.get_ranges("a/b", &ranges).unwrap();
        for (r, g) in ranges.iter().zip(&got) {
            assert_eq!(&g[..], &data[r.start as usize..r.end as usize]);
        }
        assert_eq!(io.counters().0, 2);
        assert!(io.get_ranges("a/b", &[999_999..1_000_001]).is_err());
        assert!(io.get_ranges("missing", &[0..1]).is_err());
    }

    #[test]
    fn staged_file_cleans_up_on_drop_unless_published() {
        let dir = tempfile::tempdir().unwrap();
        let io = LocalIo::new(dir.path().to_owned());
        let p1 = io.staging("segments/1/a.parquet").unwrap();
        {
            let guard = StagedFile::new(p1.clone());
            std::fs::write(guard.path(), b"partial").unwrap();
            assert!(p1.exists());
        }
        assert!(!p1.exists(), "dropping an unpublished StagedFile must remove it");

        let p2 = io.staging("segments/1/b.parquet").unwrap();
        {
            let guard = StagedFile::new(p2.clone());
            std::fs::write(guard.path(), b"complete").unwrap();
            io.publish(guard.path(), "segments/1/b.parquet").unwrap();
            guard.published();
        }
        assert!(!p2.exists());
        assert_eq!(std::fs::read(dir.path().join("segments/1/b.parquet")).unwrap(), b"complete");
    }
}
