//! Persistent local disk (NVMe) block cache wrapping any remote [`BlobStore`].
//!
//! Remote objects in `trk` (segments, sidecars, table files) are immutable once published.
//! Caching 256 KiB aligned blocks on local NVMe cuts cold-restart S3/GCS/Azure tail latency
//! while keeping memory usage small and bounding disk consumption via an $O(1)$ LRU.
//!
//! Cache files are namespaced by `<path_hash32hex>_<block>.blk` so `open()` reconstructs the
//! per-path invalidation index from disk and `invalidate()` removes pre-existing blocks
//! accurately across restarts.

use crate::{io_err, traits::BlobStore};
use bytes::Bytes;
use parking_lot::Mutex;
use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::Write,
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{
            AtomicU64,
            Ordering::{AcqRel, Acquire, Relaxed},
        },
    },
};
use trk_core::{Error, Result};

const BLOCK: u64 = 256 << 10;
/// Bulk sequential reads (such as compaction merges) bypass the cache so they never evict hot tiles.
const BULK: u64 = 8 << 20;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NvmeCacheConfig {
    pub dir: PathBuf,
    pub max_bytes: u64,
}

struct Node {
    key: String,
    path_hash: String,
    disk_path: PathBuf,
    bytes: u64,
    prev: Option<usize>,
    next: Option<usize>,
}

/// Intrusive $O(1)$ doubly-linked LRU + path-hash index for persistent cache blocks.
struct Index {
    nodes: Vec<Option<Node>>,
    free: Vec<usize>,
    by_key: HashMap<String, usize>,
    by_path_hash: HashMap<String, HashSet<String>>,
    /// Most-recently-used at `tail`, least-recently-used at `head`.
    head: Option<usize>,
    tail: Option<usize>,
    total_bytes: u64,
}

impl Index {
    fn empty() -> Self {
        Self {
            nodes: vec![],
            free: vec![],
            by_key: HashMap::new(),
            by_path_hash: HashMap::new(),
            head: None,
            tail: None,
            total_bytes: 0,
        }
    }

    fn load(root: &Path, cap: u64) -> Result<Self> {
        std::fs::create_dir_all(root).map_err(io_err("create NVMe cache directory"))?;
        let mut idx = Self::empty();
        let mut found: Vec<(std::time::SystemTime, String, String, PathBuf, u64)> = vec![];
        for entry in std::fs::read_dir(root).map_err(io_err("scan NVMe cache directory"))? {
            let entry = entry.map_err(io_err("scan NVMe cache directory"))?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|n| n.to_str()).map(str::to_owned) else {
                continue;
            };
            if name.ends_with(".tmp") {
                let _ = std::fs::remove_file(&path);
                continue;
            }
            let Some((path_hash, rest)) = name.split_once('_') else {
                // Legacy/unknown file; remove so it cannot silently linger unindexed.
                let _ = std::fs::remove_file(&path);
                continue;
            };
            if !rest.ends_with(".blk") || path_hash.len() != 32 {
                let _ = std::fs::remove_file(&path);
                continue;
            }
            if let Ok(meta) = entry.metadata() {
                let len = meta.len();
                if len == 0 || len > BLOCK {
                    let _ = std::fs::remove_file(&path);
                    continue;
                }
                let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                let hash = path_hash.to_owned();
                found.push((mtime, name, hash, path, len));
            }
        }
        // Oldest mtime first so eviction drops least-recently-written entries first.
        found.sort_by_key(|f| f.0);
        for (_, key, path_hash, disk_path, bytes) in found {
            idx.insert(key, path_hash, disk_path, bytes, cap);
        }
        Ok(idx)
    }

    fn unlink(&mut self, id: usize) {
        let (prev, next) = {
            let n = self.nodes[id].as_mut().expect("valid node");
            (n.prev.take(), n.next.take())
        };
        match prev {
            Some(p) => self.nodes[p].as_mut().expect("valid prev").next = next,
            None => self.head = next,
        }
        match next {
            Some(nx) => self.nodes[nx].as_mut().expect("valid next").prev = prev,
            None => self.tail = prev,
        }
    }

    fn push_tail(&mut self, id: usize) {
        let old_tail = self.tail;
        {
            let n = self.nodes[id].as_mut().expect("valid node");
            n.prev = old_tail;
            n.next = None;
        }
        match old_tail {
            Some(t) => self.nodes[t].as_mut().expect("valid tail").next = Some(id),
            None => self.head = Some(id),
        }
        self.tail = Some(id);
    }

    fn touch(&mut self, key: &str) -> Option<PathBuf> {
        let id = *self.by_key.get(key)?;
        let disk_path = self.nodes[id].as_ref()?.disk_path.clone();
        if self.tail != Some(id) {
            self.unlink(id);
            self.push_tail(id);
        }
        Some(disk_path)
    }

    fn remove_node(&mut self, id: usize, delete_file: bool) {
        self.unlink(id);
        if let Some(node) = self.nodes[id].take() {
            self.free.push(id);
            self.by_key.remove(&node.key);
            self.total_bytes = self.total_bytes.saturating_sub(node.bytes);
            if let Some(set) = self.by_path_hash.get_mut(&node.path_hash) {
                set.remove(&node.key);
                if set.is_empty() {
                    self.by_path_hash.remove(&node.path_hash);
                }
            }
            if delete_file {
                let _ = std::fs::remove_file(node.disk_path);
            }
        }
    }

    fn insert(&mut self, key: String, path_hash: String, disk_path: PathBuf, bytes: u64, cap: u64) {
        if let Some(&old_id) = self.by_key.get(&key) {
            self.remove_node(old_id, false);
        }
        let node = Node { key: key.clone(), path_hash: path_hash.clone(), disk_path, bytes, prev: None, next: None };
        let id = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = Some(node);
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(Some(node));
            slot
        };
        self.by_key.insert(key.clone(), id);
        self.by_path_hash.entry(path_hash).or_default().insert(key);
        self.push_tail(id);
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        while self.total_bytes > cap && self.by_key.len() > 1 {
            let Some(oldest) = self.head else { break };
            self.remove_node(oldest, true);
        }
    }

    fn invalidate_path_hash(&mut self, path_hash: &str) {
        let Some(keys) = self.by_path_hash.remove(path_hash) else { return };
        for k in keys {
            if let Some(&id) = self.by_key.get(&k) {
                self.remove_node(id, true);
            }
        }
    }
}

/// Wraps an inner [`BlobStore`] with a bounded persistent disk cache for range reads.
pub struct CachedBlobStore {
    inner: Arc<dyn BlobStore>,
    root: PathBuf,
    max_bytes: u64,
    index: Mutex<Index>,
    /// Cached object sizes to avoid an extra HEAD RTT on every cold range miss.
    sizes: Mutex<HashMap<String, u64>>,
    hits: AtomicU64,
    misses: AtomicU64,
    serial: AtomicU64,
    /// Monotonic invalidation epoch to prevent stale in-flight misses from resurrecting old bytes.
    epoch: AtomicU64,
}

impl CachedBlobStore {
    pub fn open(inner: Arc<dyn BlobStore>, cfg: &NvmeCacheConfig) -> Result<Self> {
        let cap = cfg.max_bytes.max(BLOCK);
        let index = Index::load(&cfg.dir, cap)?;
        Ok(Self {
            inner,
            root: cfg.dir.clone(),
            max_bytes: cap,
            index: Mutex::new(index),
            sizes: Mutex::default(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            serial: AtomicU64::new(0),
            epoch: AtomicU64::new(0),
        })
    }

    pub fn cache_stats(&self) -> (u64, u64) {
        (self.hits.load(Relaxed), self.misses.load(Relaxed))
    }

    fn path_hash(path: &str) -> String {
        blake3::hash(path.as_bytes()).to_hex()[..32].to_owned()
    }

    fn block_key(path_hash: &str, block: u64) -> String {
        format!("{path_hash}_{block}.blk")
    }

    fn read_cached(&self, key: &str) -> Option<Bytes> {
        let disk_path = self.index.lock().touch(key)?;
        match std::fs::read(&disk_path) {
            Ok(bytes) if !bytes.is_empty() && bytes.len() as u64 <= BLOCK => Some(Bytes::from(bytes)),
            _ => {
                // File vanished or became corrupt/empty externally; remove stale entry from index.
                let mut idx = self.index.lock();
                if let Some(&id) = idx.by_key.get(key) {
                    idx.remove_node(id, true);
                }
                None
            }
        }
    }

    fn store_cached(&self, path_hash: &str, key: String, data: &[u8], expected_epoch: u64) {
        if data.is_empty() || data.len() as u64 > BLOCK || self.epoch.load(Acquire) != expected_epoch {
            return;
        }
        let dst = self.root.join(&key);
        let tmp = self.root.join(format!("{}.{}.tmp", std::process::id(), self.serial.fetch_add(1, Relaxed)));
        let wrote = File::create(&tmp)
            .and_then(|mut f| {
                f.write_all(data)?;
                f.sync_data()
            })
            .and_then(|()| {
                if self.epoch.load(Acquire) != expected_epoch {
                    return Err(std::io::Error::other("stale cache epoch"));
                }
                std::fs::rename(&tmp, &dst)
            });
        if wrote.is_err() {
            let _ = std::fs::remove_file(&tmp);
            return;
        }
        let mut idx = self.index.lock();
        if self.epoch.load(Acquire) != expected_epoch {
            let _ = std::fs::remove_file(&dst);
            return;
        }
        idx.insert(key, path_hash.to_owned(), dst, data.len() as u64, self.max_bytes);
    }

    fn invalidate(&self, paths: &[&str]) {
        self.epoch.fetch_add(1, AcqRel);
        {
            let mut sizes = self.sizes.lock();
            for p in paths {
                sizes.remove(*p);
            }
        }
        let mut idx = self.index.lock();
        for p in paths {
            let hash = Self::path_hash(p);
            idx.invalidate_path_hash(&hash);
        }
    }

    fn cached_size(&self, path: &str) -> Result<u64> {
        if let Some(&sz) = self.sizes.lock().get(path) {
            return Ok(sz);
        }
        let snap_epoch = self.epoch.load(Acquire);
        let sz = self.inner.size(path)?;
        let mut sizes = self.sizes.lock();
        if self.epoch.load(Acquire) == snap_epoch {
            if sizes.len() >= 16_384 {
                sizes.clear();
            }
            sizes.insert(path.to_owned(), sz);
        }
        Ok(sz)
    }
}

fn cut(blocks: &[Bytes], first: u64, r: &Range<u64>) -> Option<Bytes> {
    let from = (r.start - first * BLOCK) as usize;
    let len = (r.end - r.start) as usize;
    match blocks {
        [one] => (from + len <= one.len()).then(|| one.slice(from..from + len)),
        _ => {
            let mut out = Vec::with_capacity(len);
            let mut skip = from;
            let mut need = len;
            for b in blocks {
                if need == 0 {
                    break;
                }
                if skip >= b.len() {
                    skip -= b.len();
                    continue;
                }
                let take = (b.len() - skip).min(need);
                out.extend_from_slice(&b[skip..skip + take]);
                skip = 0;
                need -= take;
            }
            (need == 0).then(|| out.into())
        }
    }
}

impl BlobStore for CachedBlobStore {
    fn get_ranges(&self, path: &str, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let total: u64 = ranges.iter().map(|r| r.end.saturating_sub(r.start)).sum();
        if total == 0 || total > BULK {
            return self.inner.get_ranges(path, ranges);
        }
        let span = |r: &Range<u64>| r.start / BLOCK..=(r.end - 1) / BLOCK;
        let mut numbers: Vec<u64> = ranges.iter().filter(|r| !r.is_empty()).flat_map(span).collect();
        numbers.sort_unstable();
        numbers.dedup();

        let p_hash = Self::path_hash(path);
        let snap_epoch = self.epoch.load(Acquire);
        let mut blocks: Vec<Option<Bytes>> = Vec::with_capacity(numbers.len());
        let mut missing_idx = vec![];
        let mut missing_ranges = vec![];
        let mut file_size: Option<u64> = None;
        let mut had_hit = false;

        for (i, &n) in numbers.iter().enumerate() {
            let key = Self::block_key(&p_hash, n);
            if let Some(data) = self.read_cached(&key) {
                self.hits.fetch_add(1, Relaxed);
                had_hit = true;
                blocks.push(Some(data));
            } else {
                self.misses.fetch_add(1, Relaxed);
                let sz = match file_size {
                    Some(s) => s,
                    None => {
                        let s = self.cached_size(path)?;
                        file_size = Some(s);
                        s
                    }
                };
                let start = n * BLOCK;
                if start >= sz {
                    blocks.push(Some(Bytes::new()));
                    continue;
                }
                let end = ((n + 1) * BLOCK).min(sz);
                blocks.push(None);
                missing_idx.push((i, key));
                missing_ranges.push(start..end);
            }
        }

        if !missing_ranges.is_empty() {
            let fetched = self.inner.get_ranges(path, &missing_ranges)?;
            for ((i, key), data) in missing_idx.into_iter().zip(fetched) {
                self.store_cached(&p_hash, key, &data, snap_epoch);
                blocks[i] = Some(data);
            }
        }

        let blocks: Vec<Bytes> = blocks.into_iter().flatten().collect();
        let mut out = Vec::with_capacity(ranges.len());
        for r in ranges {
            if r.is_empty() {
                out.push(Bytes::new());
                continue;
            }
            let (first, last) = span(r).into_inner();
            let at = numbers.partition_point(|n| *n < first);
            match cut(&blocks[at..=at + (last - first) as usize], first, r) {
                Some(b) => out.push(b),
                None if had_hit => {
                    // A cached block was corrupt or stale relative to the remote object; evict and fall back.
                    self.invalidate(&[path]);
                    return self.inner.get_ranges(path, ranges);
                }
                None => return Err(Error::Unavailable("cached blob read returned short data".into())),
            }
        }
        Ok(out)
    }

    fn size(&self, path: &str) -> Result<u64> {
        self.cached_size(path)
    }

    fn exists(&self, path: &str) -> Result<bool> {
        self.inner.exists(path)
    }

    fn staging(&self, path: &str) -> Result<PathBuf> {
        self.inner.staging(path)
    }

    fn publish(&self, staged: &Path, path: &str) -> Result<()> {
        let r = self.inner.publish(staged, path);
        self.invalidate(&[path]);
        r
    }

    fn put(&self, path: &str, data: &[u8]) -> Result<()> {
        let r = self.inner.put(path, data);
        self.invalidate(&[path]);
        r
    }

    fn sync(&self, paths: &[&str]) -> Result<()> {
        self.inner.sync(paths)
    }

    fn remove(&self, paths: &[String]) -> Result<()> {
        let r = self.inner.remove(paths);
        let refs: Vec<&str> = paths.iter().map(String::as_str).collect();
        self.invalidate(&refs);
        r
    }

    fn list(&self, prefix: &str) -> Result<Vec<(String, u64, i64)>> {
        self.inner.list(prefix)
    }

    fn counters(&self) -> (u64, u64) {
        self.inner.counters()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::io::LocalIo;

    #[test]
    fn disk_cache_serves_warm_reads_across_reopen_and_evicts() {
        let backing = tempfile::tempdir().unwrap();
        let cache_dir = tempfile::tempdir().unwrap();
        let inner = Arc::new(LocalIo::new(backing.path().to_owned()));
        let data: Vec<u8> = (0..(BLOCK as usize * 3 + 123)).map(|i| (i % 251) as u8).collect();
        inner.put("seg/a.parquet", &data).unwrap();

        let cfg = NvmeCacheConfig { dir: cache_dir.path().to_owned(), max_bytes: BLOCK * 2 };
        let cached = CachedBlobStore::open(inner.clone(), &cfg).unwrap();
        let got = cached.get_ranges("seg/a.parquet", &[10..50, BLOCK + 5..BLOCK + 105]).unwrap();
        assert_eq!(&got[0][..], &data[10..50]);
        assert_eq!(&got[1][..], &data[BLOCK as usize + 5..BLOCK as usize + 105]);
        let reqs_after_cold = inner.counters().0;
        assert!(reqs_after_cold >= 1);

        // Reopen cache from disk: serves warm reads without touching inner store.
        let reopened = CachedBlobStore::open(inner.clone(), &cfg).unwrap();
        let got2 = reopened.get_ranges("seg/a.parquet", &[10..50]).unwrap();
        assert_eq!(&got2[0][..], &data[10..50]);
        assert_eq!(inner.counters().0, reqs_after_cold);
        assert_eq!(reopened.cache_stats().0, 1);

        // Overwrite after reopen invalidates pre-existing cached blocks on disk!
        let mut updated = data.clone();
        updated[10..50].fill(42);
        reopened.put("seg/a.parquet", &updated).unwrap();
        let got3 = reopened.get_ranges("seg/a.parquet", &[10..50]).unwrap();
        assert_eq!(&got3[0][..], &[42; 40]);

        // Eviction respects max_bytes (2 blocks) and cleans up by_path_hash when a 3rd block arrives.
        let _ = reopened.get_ranges("seg/a.parquet", &[BLOCK + 1..BLOCK + 20]).unwrap();
        let _ = reopened.get_ranges("seg/a.parquet", &[BLOCK * 2 + 1..BLOCK * 2 + 20]).unwrap();
        {
            let idx = reopened.index.lock();
            assert!(idx.total_bytes <= BLOCK * 2, "total_bytes {} > cap", idx.total_bytes);
            assert!(idx.by_key.len() <= 2);
            let indexed_in_paths: usize = idx.by_path_hash.values().map(HashSet::len).sum();
            assert_eq!(indexed_in_paths, idx.by_key.len());
        }

        // Out-of-bounds range beyond EOF does not panic and returns clean error.
        let oob = reopened.get_ranges("seg/a.parquet", &[data.len() as u64 + 10..data.len() as u64 + 20]);
        assert!(oob.is_err());

        // Zero-byte corrupt `.blk` on disk is cleaned up on open and never bricks reads.
        let zero_blk = cache_dir.path().join(format!("{}_0.blk", CachedBlobStore::path_hash("seg/a.parquet")));
        std::fs::write(&zero_blk, b"").unwrap();
        let recovered = CachedBlobStore::open(inner.clone(), &cfg).unwrap();
        let got4 = recovered.get_ranges("seg/a.parquet", &[10..50]).unwrap();
        assert_eq!(&got4[0][..], &[42; 40]);

        // Externally truncated `.blk` at runtime evicts and falls back to inner store.
        std::fs::write(&zero_blk, b"short").unwrap();
        let got5 = recovered.get_ranges("seg/a.parquet", &[10..50]).unwrap();
        assert_eq!(&got5[0][..], &[42; 40]);
    }
}
