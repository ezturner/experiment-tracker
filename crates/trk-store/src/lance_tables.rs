//! Random-access columnar v2 [`TableStoreV4`] rollout backend over [`BlobStore`] (`feature = "lance"`).
//!
//! ## Wire format & upstream note
//! Upstream `lance-file 15.0` currently pins `arrow-array 59.2` and `object_store 0.12` (whereas
//! this workspace uses `arrow-array 60.3` and `object_store 0.13`) and requires `protoc` at build
//! time. Rather than introducing duplicate Arrow/object_store stacks into the workspace, this
//! backend implements a self-contained pure-Rust random-access columnar v2 layout (`.lance`)
//! directly over [`BlobStore`] with O(1) offset-directory random row [`LanceTableStore::take_rows`]
//! and coalesced `get_ranges` reads:
//!
//! ```text
//! [ row 0 payload (zstd) ][ row 1 payload (zstd) ] ... [ row N-1 payload (zstd) ]
//! [ row directory: N * (offset: u64, len: u64) little-endian ]
//! [ compact metadata header (zstd JSON: step, max_tokens, N metadata rows) ]
//! [ 40-byte footer: meta_off, meta_len, dir_off, dir_len, crc32c, version=2, b"TRKLANC2" ]
//! ```
//!
//! - Metadata scans (`rollout_steps`, `rollout_index`, `rollouts(fields=meta)`, `healthy_rollout`
//!   candidate search) read ONLY the 40-byte footer + compact metadata header (cached in memory)
//!   without fetching a single transcript byte.
//! - Random row hydration (`healthy_rollout` winning row, paginated `rollouts(limit=K)`) reads
//!   ONLY the selected rows' 16-byte directory entries and exact payload byte ranges in one
//!   coalesced [`BlobStore::get_ranges`] call.

use crate::{
    blocking, now_ms,
    tables::{Rollouts, build_rollout_page, encode_rows, outline, pick, table_at, table_files},
    traits::{BlobStore, RunStoreV4, TableFile, TableKind, TableStoreV4},
    wire::crc32c,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};
use trk_core::{
    Error, Result, RunId,
    rollout::{Episode, Healthy, Rollout, RolloutInfo, RolloutPage, RolloutQuery, RolloutUpload, Status, StatusCounts},
};

const MAGIC: [u8; 8] = *b"TRKLANC2";
const VERSION: u32 = 2;
const TRAILER_LEN: u64 = 48;

#[derive(Clone, Serialize, Deserialize)]
struct LanceMeta {
    step: i64,
    max_tokens: Option<i64>,
    rows: Vec<Rollout>,
}

#[derive(Serialize, Deserialize)]
struct RowPayload {
    prompt: String,
    completion: String,
    verifier_output: String,
    token_kl: Vec<f32>,
    token_at: Vec<u32>,
}

#[derive(Clone, Copy)]
struct Footer {
    meta_off: u64,
    meta_len: u64,
    dir_off: u64,
    dir_len: u64,
}

#[derive(Clone)]
struct CachedMeta {
    footer: Footer,
    meta: Arc<LanceMeta>,
}

fn lance_path(run: RunId, step: i64) -> String {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let n = SEQ.fetch_add(1, Relaxed);
    format!("tables/{run}/rollouts-{step}-{:x}-{:x}-{n}.lance", now_ms(), std::process::id())
}

fn encode_lance(up: RolloutUpload) -> Result<(Vec<u8>, i64, serde_json::Value)> {
    let up = up.finish()?;
    let step = up.step;
    let max_tokens = up.max_tokens;
    let mut counts = StatusCounts::default();
    let mut out = Vec::with_capacity(up.episodes.len() * 256);
    let mut dir: Vec<(u64, u64)> = Vec::with_capacity(up.episodes.len());
    let mut meta_rows: Vec<Rollout> = Vec::with_capacity(up.episodes.len());

    for r in &up.episodes {
        counts.add(r.status.unwrap_or_default());
        let payload = RowPayload {
            prompt: r.prompt.clone(),
            completion: r.completion.clone(),
            verifier_output: r.verifier_output.clone(),
            token_kl: r.token_kl.clone(),
            token_at: r.token_at.clone(),
        };
        let raw = serde_json::to_vec(&payload).map_err(|e| Error::Unavailable(e.to_string()))?;
        let comp = zstd::bulk::compress(&raw, 1).map_err(|e| Error::Unavailable(e.to_string()))?;
        let off = out.len() as u64;
        let len = comp.len() as u64;
        out.extend_from_slice(&comp);
        dir.push((off, len));
        meta_rows.push(outline(r));
    }

    let dir_off = out.len() as u64;
    for (off, len) in &dir {
        out.extend_from_slice(&off.to_le_bytes());
        out.extend_from_slice(&len.to_le_bytes());
    }
    let dir_len = out.len() as u64 - dir_off;

    let meta = LanceMeta { step, max_tokens, rows: meta_rows };
    let meta_json = serde_json::to_vec(&meta).map_err(|e| Error::Unavailable(e.to_string()))?;
    let meta_comp = zstd::bulk::compress(&meta_json, 1).map_err(|e| Error::Unavailable(e.to_string()))?;
    let meta_off = out.len() as u64;
    let meta_len = meta_comp.len() as u64;
    out.extend_from_slice(&meta_comp);

    let mut header_bytes = [0u8; 32];
    header_bytes[0..8].copy_from_slice(&meta_off.to_le_bytes());
    header_bytes[8..16].copy_from_slice(&meta_len.to_le_bytes());
    header_bytes[16..24].copy_from_slice(&dir_off.to_le_bytes());
    header_bytes[24..32].copy_from_slice(&dir_len.to_le_bytes());
    let sum = crc32c(0, &header_bytes);

    out.extend_from_slice(&header_bytes);
    out.extend_from_slice(&sum.to_le_bytes());
    out.extend_from_slice(&VERSION.to_le_bytes());
    out.extend_from_slice(&MAGIC);

    let info = RolloutInfo { step, run: String::new(), counts };
    let facts = serde_json::to_value(&info).map_err(|e| Error::Unavailable(e.to_string()))?;
    Ok((out, up.episodes.len() as i64, facts))
}

fn read_footer_checked(buf: &[u8]) -> Result<Footer> {
    if buf.len() != TRAILER_LEN as usize {
        return Err(Error::Corrupt("truncated Lance v2 footer".into()));
    }
    if buf[40..48] != MAGIC {
        return Err(Error::Corrupt("invalid Lance v2 magic".into()));
    }
    let ver = u32::from_le_bytes(buf[36..40].try_into().unwrap());
    if ver != VERSION {
        return Err(Error::Corrupt(format!("unsupported Lance v2 version {ver}")));
    }
    let expected_crc = u32::from_le_bytes(buf[32..36].try_into().unwrap());
    let actual_crc = crc32c(0, &buf[0..32]);
    if expected_crc != actual_crc {
        return Err(Error::Corrupt("corrupt Lance v2 footer checksum".into()));
    }
    Ok(Footer {
        meta_off: u64::from_le_bytes(buf[0..8].try_into().unwrap()),
        meta_len: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
        dir_off: u64::from_le_bytes(buf[16..24].try_into().unwrap()),
        dir_len: u64::from_le_bytes(buf[24..32].try_into().unwrap()),
    })
}

fn load_meta_sync(blobs: &dyn BlobStore, file: &TableFile) -> Result<CachedMeta> {
    let size = if file.bytes > 0 { file.bytes as u64 } else { blobs.size(&file.path)? };
    if size < TRAILER_LEN {
        return Err(Error::Corrupt("Lance v2 file too small".into()));
    }
    let tail = blobs.get_ranges(&file.path, &[size - TRAILER_LEN..size])?;
    let footer = read_footer_checked(&tail[0])?;
    if footer.meta_off + footer.meta_len > size - TRAILER_LEN || footer.dir_off + footer.dir_len > footer.meta_off {
        return Err(Error::Corrupt("Lance v2 footer offsets out of bounds".into()));
    }
    let meta_bytes = blobs.get_ranges(&file.path, &[footer.meta_off..footer.meta_off + footer.meta_len])?;
    let raw = zstd::bulk::decompress(&meta_bytes[0], 64 << 20)
        .map_err(|e| Error::Corrupt(format!("corrupt Lance v2 metadata: {e}")))?;
    let meta: LanceMeta =
        serde_json::from_slice(&raw).map_err(|e| Error::Corrupt(format!("corrupt Lance v2 metadata JSON: {e}")))?;
    Ok(CachedMeta { footer, meta: Arc::new(meta) })
}

fn take_rows_sync(
    blobs: &dyn BlobStore,
    file: &TableFile,
    cached: &CachedMeta,
    indices: &[usize],
) -> Result<Vec<Rollout>> {
    if indices.is_empty() {
        return Ok(vec![]);
    }
    let n_rows = cached.meta.rows.len();
    for &idx in indices {
        if idx >= n_rows {
            return Err(Error::Invalid(format!("row index {idx} out of range (len {n_rows})")));
        }
    }
    // 1. Read ONLY the 16-byte directory entries for the requested row indices in one coalesced call.
    let dir_ranges: Vec<Range<u64>> = indices
        .iter()
        .map(|&i| {
            let start = cached.footer.dir_off + (i as u64) * 16;
            start..start + 16
        })
        .collect();
    let dir_chunks = blobs.get_ranges(&file.path, &dir_ranges)?;
    let mut payload_ranges: Vec<Range<u64>> = Vec::with_capacity(indices.len());
    for chunk in &dir_chunks {
        if chunk.len() != 16 {
            return Err(Error::Corrupt("truncated Lance v2 row directory entry".into()));
        }
        let off = u64::from_le_bytes(chunk[0..8].try_into().unwrap());
        let len = u64::from_le_bytes(chunk[8..16].try_into().unwrap());
        payload_ranges.push(off..off + len);
    }

    // 2. Read ONLY the selected rows' compressed payloads in one coalesced get_ranges call!
    let payloads = blobs.get_ranges(&file.path, &payload_ranges)?;
    let mut out = Vec::with_capacity(indices.len());
    for (&idx, bytes) in indices.iter().zip(payloads) {
        let raw = zstd::bulk::decompress(&bytes, 64 << 20)
            .map_err(|e| Error::Corrupt(format!("corrupt Lance v2 row payload: {e}")))?;
        let p: RowPayload =
            serde_json::from_slice(&raw).map_err(|e| Error::Corrupt(format!("corrupt Lance v2 row JSON: {e}")))?;
        let mut r = cached.meta.rows[idx].clone();
        r.prompt = p.prompt;
        r.completion = p.completion;
        r.verifier_output = p.verifier_output;
        r.token_kl = p.token_kl;
        r.token_at = p.token_at;
        out.push(r);
    }
    Ok(out)
}

/// Random-access columnar v2 [`TableStoreV4`] over [`BlobStore`].
pub struct LanceTableStore {
    runs: Arc<dyn RunStoreV4>,
    blobs: Arc<dyn BlobStore>,
    meta_cache: moka::sync::Cache<String, CachedMeta>,
    read_only: bool,
}

impl LanceTableStore {
    pub fn new(runs: Arc<dyn RunStoreV4>, blobs: Arc<dyn BlobStore>, read_only: bool) -> Self {
        Self { runs, blobs, meta_cache: moka::sync::Cache::new(1024), read_only }
    }

    async fn load_meta(&self, file: &TableFile) -> Result<CachedMeta> {
        if let Some(m) = self.meta_cache.get(&file.path) {
            return Ok(m);
        }
        let io = self.blobs.clone();
        let f = file.clone();
        let loaded = blocking(move || load_meta_sync(&*io, &f)).await?;
        self.meta_cache.insert(file.path.clone(), loaded.clone());
        Ok(loaded)
    }

    /// O(1) random row take: fetches ONLY the requested row indices via coalesced `BlobStore::get_ranges`.
    pub async fn take_rows(&self, file: &TableFile, row_indices: &[usize]) -> Result<Vec<Rollout>> {
        let cached = self.load_meta(file).await?;
        let io = self.blobs.clone();
        let f = file.clone();
        let idxs = row_indices.to_vec();
        blocking(move || take_rows_sync(&*io, &f, &cached, &idxs)).await
    }
}

#[async_trait]
impl TableStoreV4 for LanceTableStore {
    async fn put_rollouts(&self, run: RunId, up: RolloutUpload) -> Result<usize> {
        if self.read_only {
            return Err(Error::Unsupported("the store is open read-only".into()));
        }
        self.runs.get_run_by_id(run).await?;
        let step = up.step;
        let (data, rows, facts) = blocking(move || encode_lance(up)).await?;
        let path = lance_path(run, step);
        let file = TableFile {
            path: path.clone(),
            run,
            kind: TableKind::Rollouts,
            step,
            rows,
            bytes: data.len() as i64,
            facts,
            created_at: now_ms(),
            retired_at: None,
        };
        let io = self.blobs.clone();
        blocking(move || {
            io.put(&path, &data)?;
            io.sync(&[&path])
        })
        .await?;
        self.runs.put_table(&file).await?;
        Ok(rows as usize)
    }

    async fn rollout_steps(&self, run: RunId) -> Result<Vec<RolloutInfo>> {
        let files = table_files(&*self.runs, run, TableKind::Rollouts).await?;
        files
            .into_iter()
            .map(|f| {
                let info: RolloutInfo =
                    serde_json::from_value(f.file.facts).map_err(|_| Error::Corrupt("rollout facts".into()))?;
                Ok(RolloutInfo { run: f.run, ..info })
            })
            .collect()
    }

    async fn rollouts(&self, run: RunId, q: &RolloutQuery) -> Result<RolloutPage> {
        let f = q.filter()?;
        let files = table_files(&*self.runs, run, TableKind::Rollouts).await?;
        let steps: Vec<i64> = files.iter().map(|x| x.file.step).collect();
        if files.is_empty() {
            return Ok(RolloutPage::default());
        }
        let chosen = table_at(&*self.runs, run, TableKind::Rollouts, q.step).await?;
        let meta_only = match q.fields.as_deref() {
            None | Some("" | "all") => false,
            Some("meta") => true,
            Some(x) => return Err(Error::Invalid(format!("fields is 'all' or 'meta', not '{x}'"))),
        };
        let cached = self.load_meta(&chosen.file).await?;
        let meta_rollouts = Rollouts {
            step: cached.meta.step,
            max_tokens: cached.meta.max_tokens,
            rows: cached.meta.rows.clone(),
            bytes: chosen.file.bytes as usize,
        };

        // Fast O(1) random take when no free-text needle requires scanning transcripts!
        if f.needle.is_empty() {
            let mut page = build_rollout_page(chosen.run, steps, &meta_rollouts, &f, true, q.limit);
            if !meta_only && !page.episodes.is_empty() {
                // Map selected episode_ids back to row indices and hydrate ONLY those rows!
                let id_to_idx: std::collections::HashMap<i64, usize> =
                    cached.meta.rows.iter().enumerate().map(|(i, r)| (r.episode_id, i)).collect();
                let idxs: Vec<usize> =
                    page.episodes.iter().filter_map(|e| id_to_idx.get(&e.rollout.episode_id).copied()).collect();
                let hydrated = self.take_rows(&chosen.file, &idxs).await?;
                page.episodes = hydrated
                    .into_iter()
                    .map(|r| {
                        let repeats = r.repeats();
                        Episode { step: cached.meta.step, rollout: r, repeats }
                    })
                    .collect();
            }
            return Ok(page);
        }

        // Full-text needle search: hydrate all rows in one coalesced read and run shared matcher.
        let all_idxs: Vec<usize> = (0..cached.meta.rows.len()).collect();
        let full_rows = self.take_rows(&chosen.file, &all_idxs).await?;
        let full = Rollouts {
            step: cached.meta.step,
            max_tokens: cached.meta.max_tokens,
            rows: full_rows,
            bytes: chosen.file.bytes as usize,
        };
        Ok(build_rollout_page(chosen.run, steps, &full, &f, meta_only, q.limit))
    }

    async fn healthy_rollout(&self, run: RunId, step: i64, episode: i64) -> Result<Healthy> {
        const BACK: usize = 256;
        let chosen = table_at(&*self.runs, run, TableKind::Rollouts, Some(step)).await?;
        let cur = self.load_meta(&chosen.file).await?;
        let Some(broken) = cur.meta.rows.iter().find(|r| r.episode_id == episode) else {
            return Err(Error::NotFound(format!("episode {episode} is not in step {step}")));
        };
        let mut earlier = table_files(&*self.runs, run, TableKind::Rollouts).await?;
        earlier.retain(|f| f.file.step < step);
        let mut fallback = None;
        let mut found = None;
        for f in earlier.into_iter().rev().take(BACK) {
            let m = self.load_meta(&f.file).await?;
            for (idx, r) in m.meta.rows.iter().enumerate() {
                if r.status != Some(Status::Pass) {
                    continue;
                }
                if !broken.prompt_hash.is_empty() && r.prompt_hash == broken.prompt_hash {
                    found = Some(("prompt_hash", f.file, idx));
                    break;
                }
                if fallback.is_none() && !broken.env_id.is_empty() && r.env_id == broken.env_id {
                    fallback = Some(("env_id", f.file.clone(), idx));
                }
            }
            if found.is_some() {
                break;
            }
        }
        let Some((by, file, row_idx)) = found.or(fallback) else {
            return Err(Error::NotFound(format!("no earlier episode of '{}' passed", broken.env_id)));
        };
        // O(1) random row take: fetches ONLY the single matching episode!
        let mut taken = self.take_rows(&file, &[row_idx]).await?;
        let r = taken.remove(0);
        let repeats = r.repeats();
        Ok(Healthy { matched_by: by.into(), episode: Episode { step: file.step, rollout: r, repeats } })
    }

    async fn export_rollouts(&self, run: RunId, q: &RolloutQuery) -> Result<(i64, Vec<u8>)> {
        let f = q.filter()?;
        let file = table_at(&*self.runs, run, TableKind::Rollouts, q.step).await?.file;
        let cached = self.load_meta(&file).await?;
        let limit = q.limit.unwrap_or(usize::MAX);
        let rows: Vec<Rollout> = if f.needle.is_empty() {
            let meta_rollouts = Rollouts {
                step: cached.meta.step,
                max_tokens: cached.meta.max_tokens,
                rows: cached.meta.rows.clone(),
                bytes: file.bytes as usize,
            };
            let picked = pick(&meta_rollouts, &f);
            let id_to_idx: std::collections::HashMap<i64, usize> =
                cached.meta.rows.iter().enumerate().map(|(i, r)| (r.episode_id, i)).collect();
            let idxs: Vec<usize> =
                picked.into_iter().take(limit).filter_map(|r| id_to_idx.get(&r.episode_id).copied()).collect();
            self.take_rows(&file, &idxs).await?
        } else {
            let all_idxs: Vec<usize> = (0..cached.meta.rows.len()).collect();
            let full_rows = self.take_rows(&file, &all_idxs).await?;
            let full = Rollouts {
                step: cached.meta.step,
                max_tokens: cached.meta.max_tokens,
                rows: full_rows,
                bytes: file.bytes as usize,
            };
            pick(&full, &f).into_iter().take(limit).cloned().collect()
        };
        let step = cached.meta.step;
        let max_tokens = cached.meta.max_tokens;
        let bytes = blocking(move || {
            let refs: Vec<&Rollout> = rows.iter().collect();
            encode_rows(step, max_tokens, &refs)
        })
        .await?;
        Ok((step, bytes))
    }

    async fn rollout_index(&self, run: RunId) -> Result<Vec<(i64, Rollout)>> {
        let mut out = vec![];
        for f in table_files(&*self.runs, run, TableKind::Rollouts).await? {
            let m = self.load_meta(&f.file).await?;
            out.extend(m.meta.rows.iter().map(|r| (m.meta.step, outline(r))));
        }
        Ok(out)
    }

    async fn rollout_version(&self, run: RunId) -> Result<i64> {
        let mut h = blake3::Hasher::new();
        for f in table_files(&*self.runs, run, TableKind::Rollouts).await? {
            h.update(f.file.path.as_bytes());
        }
        let hash = h.finalize();
        Ok(i64::from_le_bytes(std::array::from_fn(|i| hash.as_bytes()[i])))
    }
}
