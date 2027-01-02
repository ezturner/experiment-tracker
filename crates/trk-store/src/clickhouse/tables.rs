//! ClickHouse OSS [`TableStoreV4`] (`trk_rollouts` + `BlobStore` transcript offloading).
//!
//! - Offloads large RL rollout transcripts (`> 8 KiB`) to `BlobStore`, storing `(blob_path,
//!   blob_offset, blob_len)` in `trk_rollouts` and fetching them on demand via byte-range GETs.
//! - Pushes `rollouts()` metadata filters (`status`, `ids`) and `ORDER BY` / `LIMIT` into
//!   ClickHouse SQL.
//! - Batches `rollout_index()` into ONE ClickHouse query across all live `(step, generation)`
//!   pairs instead of N per-step round-trips.
//! - Guards empty `prompt_hash` in `healthy_rollout()` and cleans up superseded generations.

use super::client::{ClickHouseClient, quote_str};
use crate::{
    blocking, now_ms,
    tables::{Rollouts, build_rollout_page, encode_rows, outline, table_at, table_files},
    traits::{BlobStore, RunStoreV4, TableFile, TableKind, TableStoreV4},
};
use arrow_array::{
    Array, ArrayRef, Float64Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray, UInt64Array,
    builder::{Float32Builder, ListBuilder, UInt32Builder},
    cast::AsArray,
    types::{Float32Type, Float64Type, Int32Type, Int64Type, UInt32Type, UInt64Type},
};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering::Relaxed},
    },
};
use trk_core::{
    Error, Result, RunId,
    rollout::{
        Episode, Filter, Healthy, Rollout, RolloutInfo, RolloutPage, RolloutQuery, RolloutUpload, Sort, Status,
        StatusCounts,
    },
};

/// Transcripts larger than this threshold (bytes) are offloaded to `BlobStore`.
const OFFLOAD_THRESHOLD: usize = 8192;

static GEN: AtomicI64 = AtomicI64::new(1);

fn next_generation() -> i64 {
    let ts = now_ms();
    let seq = GEN.fetch_add(1, Relaxed);
    ts.saturating_mul(1024).saturating_add(seq & 1023)
}

fn bad() -> Error {
    Error::Corrupt("ClickHouse rollout query returned unexpected columns".into())
}

pub(crate) fn parse_generation(file: &TableFile) -> Result<i64> {
    if let Some(g) = file.facts.get("clickhouse_generation").and_then(|v| v.as_i64()) {
        return Ok(g);
    }
    file.path
        .rsplit_once('g')
        .and_then(|(_, s)| s.parse::<i64>().ok())
        .ok_or_else(|| Error::Corrupt("missing ClickHouse rollout generation in catalog".into()))
}

#[derive(Serialize, Deserialize)]
struct OffloadedTranscript {
    prompt: String,
    completion: String,
    verifier_output: String,
}

fn rollout_select_cols(full: bool) -> &'static str {
    if full {
        "max_tokens, episode_id, prompt_hash, env_id, reward, kl_mean, tokens, prompt_tokens, \
         status, verifier, exit_code, verifier_ms, prompt, completion, verifier_output, token_kl, token_at, \
         blob_path, blob_offset, blob_len"
    } else {
        "max_tokens, episode_id, prompt_hash, env_id, reward, kl_mean, tokens, prompt_tokens, \
         status, verifier, exit_code, verifier_ms"
    }
}

struct DecodedRow {
    rollout: Rollout,
    blob_path: String,
    blob_offset: u64,
    blob_len: u64,
}

fn decode_rollout_rows(batches: &[RecordBatch], full: bool) -> Result<(Option<i64>, Vec<DecodedRow>)> {
    let mut max_tokens: Option<i64> = None;
    let mut rows = vec![];
    for b in batches {
        let max_t = b.column_by_name("max_tokens").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad)?;
        let ep_id = b.column_by_name("episode_id").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad)?;
        let phash = b.column_by_name("prompt_hash").and_then(|c| c.as_string_opt::<i32>()).ok_or_else(bad)?;
        let env = b.column_by_name("env_id").and_then(|c| c.as_string_opt::<i32>()).ok_or_else(bad)?;
        let reward = b.column_by_name("reward").and_then(|c| c.as_primitive_opt::<Float64Type>()).ok_or_else(bad)?;
        let kl = b.column_by_name("kl_mean").and_then(|c| c.as_primitive_opt::<Float64Type>()).ok_or_else(bad)?;
        let tokens = b.column_by_name("tokens").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad)?;
        let ptok = b.column_by_name("prompt_tokens").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad)?;
        let status = b.column_by_name("status").and_then(|c| c.as_string_opt::<i32>()).ok_or_else(bad)?;
        let verifier = b.column_by_name("verifier").and_then(|c| c.as_string_opt::<i32>()).ok_or_else(bad)?;
        let exit = b.column_by_name("exit_code").and_then(|c| c.as_primitive_opt::<Int32Type>()).ok_or_else(bad)?;
        let vms = b.column_by_name("verifier_ms").and_then(|c| c.as_primitive_opt::<Float64Type>()).ok_or_else(bad)?;

        let prompt = full.then(|| b.column_by_name("prompt").and_then(|c| c.as_string_opt::<i32>())).flatten();
        let comp = full.then(|| b.column_by_name("completion").and_then(|c| c.as_string_opt::<i32>())).flatten();
        let vout = full.then(|| b.column_by_name("verifier_output").and_then(|c| c.as_string_opt::<i32>())).flatten();
        let tkl = full.then(|| b.column_by_name("token_kl").and_then(|c| c.as_list_opt::<i32>())).flatten();
        let tat = full.then(|| b.column_by_name("token_at").and_then(|c| c.as_list_opt::<i32>())).flatten();
        let bp = full.then(|| b.column_by_name("blob_path").and_then(|c| c.as_string_opt::<i32>())).flatten();
        let bo =
            full.then(|| b.column_by_name("blob_offset").and_then(|c| c.as_primitive_opt::<UInt64Type>())).flatten();
        let bl = full.then(|| b.column_by_name("blob_len").and_then(|c| c.as_primitive_opt::<UInt64Type>())).flatten();

        for i in 0..b.num_rows() {
            if max_tokens.is_none() && max_t.is_valid(i) {
                max_tokens = Some(max_t.value(i));
            }
            let token_kl = tkl
                .filter(|a| a.is_valid(i))
                .and_then(|a| a.value(i).as_primitive_opt::<Float32Type>().map(|v| v.values().to_vec()))
                .unwrap_or_default();
            let token_at = tat
                .filter(|a| a.is_valid(i))
                .and_then(|a| {
                    let v = a.value(i);
                    if let Some(u) = v.as_primitive_opt::<UInt32Type>() {
                        Some(u.values().to_vec())
                    } else {
                        v.as_primitive_opt::<Int32Type>().map(|s| s.values().iter().map(|&x| x as u32).collect())
                    }
                })
                .unwrap_or_default();
            rows.push(DecodedRow {
                rollout: Rollout {
                    episode_id: ep_id.value(i),
                    prompt_hash: phash.value(i).to_owned(),
                    env_id: env.value(i).to_owned(),
                    reward: reward.value(i),
                    kl_mean: kl.is_valid(i).then(|| kl.value(i)),
                    tokens: tokens.value(i),
                    prompt_tokens: ptok.value(i),
                    status: Status::parse(status.value(i)),
                    verifier: verifier.value(i).to_owned(),
                    exit_code: exit.is_valid(i).then(|| exit.value(i)),
                    verifier_ms: vms.is_valid(i).then(|| vms.value(i)),
                    prompt: prompt.map(|p| p.value(i).to_owned()).unwrap_or_default(),
                    completion: comp.map(|c| c.value(i).to_owned()).unwrap_or_default(),
                    verifier_output: vout.map(|v| v.value(i).to_owned()).unwrap_or_default(),
                    token_kl,
                    token_at,
                },
                blob_path: bp.map(|c| c.value(i).to_owned()).unwrap_or_default(),
                blob_offset: bo.map_or(0, |c| c.value(i)),
                blob_len: bl.map_or(0, |c| c.value(i)),
            });
        }
    }
    Ok((max_tokens, rows))
}

/// ClickHouse-backed [`TableStoreV4`].
pub struct ClickHouseTableStore {
    runs: Arc<dyn RunStoreV4>,
    blobs: Arc<dyn BlobStore>,
    client: ClickHouseClient,
    read_only: bool,
}

impl ClickHouseTableStore {
    pub fn new(
        runs: Arc<dyn RunStoreV4>,
        blobs: Arc<dyn BlobStore>,
        client: ClickHouseClient,
        read_only: bool,
    ) -> Self {
        Self { runs, blobs, client, read_only }
    }

    async fn hydrate_offloaded(&self, mut rows: Vec<DecodedRow>) -> Result<Vec<Rollout>> {
        // Group offloaded rows by blob_path so we issue one coalesced get_ranges per blob file.
        let mut by_blob: HashMap<String, Vec<(usize, std::ops::Range<u64>)>> = HashMap::new();
        for (idx, r) in rows.iter().enumerate() {
            if !r.blob_path.is_empty() && r.blob_len > 0 {
                by_blob.entry(r.blob_path.clone()).or_default().push((idx, r.blob_offset..r.blob_offset + r.blob_len));
            }
        }
        for (path, reqs) in by_blob {
            let ranges: Vec<std::ops::Range<u64>> = reqs.iter().map(|(_, r)| r.clone()).collect();
            let io = self.blobs.clone();
            let p = path.clone();
            let fetched = blocking(move || io.get_ranges(&p, &ranges)).await?;
            for ((idx, _), bytes) in reqs.into_iter().zip(fetched) {
                let raw = zstd::bulk::decompress(&bytes, 64 << 20)
                    .map_err(|e| Error::Corrupt(format!("corrupt offloaded rollout blob '{path}': {e}")))?;
                let tr: OffloadedTranscript = serde_json::from_slice(&raw)
                    .map_err(|e| Error::Corrupt(format!("corrupt offloaded rollout JSON '{path}': {e}")))?;
                rows[idx].rollout.prompt = tr.prompt;
                rows[idx].rollout.completion = tr.completion;
                rows[idx].rollout.verifier_output = tr.verifier_output;
            }
        }
        Ok(rows.into_iter().map(|d| d.rollout).collect())
    }

    async fn load_step(&self, file: &TableFile, full: bool) -> Result<Rollouts> {
        let generation = parse_generation(file)?;
        let cols = rollout_select_cols(full);
        let batches = self
            .client
            .query_arrow(
                &format!(
                    "SELECT {cols} FROM trk_rollouts \
                     WHERE run_id = {} AND step = {} AND generation = {generation} \
                     ORDER BY episode_id",
                    file.run.0, file.step
                ),
                &[],
            )
            .await?;
        let (max_tokens, decoded) = decode_rollout_rows(&batches, full)?;
        let rows = if full {
            self.hydrate_offloaded(decoded).await?
        } else {
            decoded.into_iter().map(|d| d.rollout).collect()
        };
        Ok(Rollouts { step: file.step, max_tokens, rows, bytes: file.bytes as usize })
    }

    /// SQL-pushed filtered rollout page when no free-text search `q` needs offloaded blobs.
    #[allow(clippy::too_many_arguments)]
    async fn query_page_pushed(
        &self,
        owner_run: i64,
        step: i64,
        generation: i64,
        run_name: String,
        steps: Vec<i64>,
        f: &Filter,
        meta: bool,
        limit: Option<usize>,
    ) -> Result<RolloutPage> {
        let full = !meta;
        let base_where = format!("run_id = {owner_run} AND step = {step} AND generation = {generation}");

        // 1. Step totals & means across all episodes at this step (one lightweight aggregate query).
        let totals_sql = format!(
            "SELECT count() AS all_n, \
                    countIf(status = 'pass') AS pass_n, \
                    countIf(status = 'fail') AS fail_n, \
                    countIf(status = 'trunc') AS trunc_n, \
                    any(max_tokens) AS max_t, \
                    avg(reward) AS reward_avg, \
                    avg(tokens) AS tokens_avg, \
                    avgIf(kl_mean, kl_mean IS NOT NULL) AS kl_avg, \
                    countIf(kl_mean IS NOT NULL) AS kl_n \
             FROM trk_rollouts WHERE {base_where}"
        );

        let mut filter_parts = vec![base_where.clone()];
        if let Some(ids) = &f.ids {
            if ids.is_empty() {
                filter_parts.push("1 = 0".into());
            } else {
                let list = ids.iter().map(|id| id.to_string()).collect::<Vec<_>>().join(",");
                filter_parts.push(format!("episode_id IN ({list})"));
            }
        }
        if let Some(st) = f.status {
            filter_parts.push(format!("status = {}", quote_str(st.as_str())));
        }

        let matched_sql = format!("SELECT count() AS n FROM trk_rollouts WHERE {}", filter_parts.join(" AND "));

        let order_by = match f.sort {
            (Sort::Id, false) => "episode_id ASC",
            (Sort::Id, true) => "episode_id DESC",
            (Sort::Reward, false) => "reward ASC, episode_id ASC",
            (Sort::Reward, true) => "reward DESC, episode_id ASC",
            (Sort::Len, false) => "tokens ASC, episode_id ASC",
            (Sort::Len, true) => "tokens DESC, episode_id ASC",
            (Sort::Kl, false) => "isNull(kl_mean) ASC, kl_mean ASC, episode_id ASC",
            (Sort::Kl, true) => "isNull(kl_mean) ASC, kl_mean DESC, episode_id ASC",
        };
        let lim_clause = match limit {
            Some(l) if l < usize::MAX => format!(" LIMIT {l}"),
            _ => String::new(),
        };
        let cols = rollout_select_cols(full);
        let page_sql = format!(
            "SELECT {cols} FROM trk_rollouts WHERE {} ORDER BY {order_by}{lim_clause}",
            filter_parts.join(" AND ")
        );

        let (tot_b, mat_b, page_b) = tokio::try_join!(
            self.client.query_arrow(&totals_sql, &[]),
            self.client.query_arrow(&matched_sql, &[]),
            self.client.query_arrow(&page_sql, &[])
        )?;

        let read_u64 = |bs: &[RecordBatch], name: &str| -> u64 {
            bs.first()
                .filter(|b| b.num_rows() > 0)
                .and_then(|b| b.column_by_name(name))
                .and_then(|c| c.as_primitive_opt::<UInt64Type>())
                .map_or(0, |a| a.value(0))
        };
        let read_f64 = |bs: &[RecordBatch], name: &str| -> Option<f64> {
            bs.first()
                .filter(|b| b.num_rows() > 0)
                .and_then(|b| b.column_by_name(name))
                .and_then(|c| c.as_primitive_opt::<Float64Type>())
                .and_then(|a| a.is_valid(0).then(|| a.value(0)))
        };
        let total = StatusCounts {
            all: read_u64(&tot_b, "all_n") as usize,
            pass: read_u64(&tot_b, "pass_n") as usize,
            fail: read_u64(&tot_b, "fail_n") as usize,
            trunc: read_u64(&tot_b, "trunc_n") as usize,
        };
        // With empty text filter `q`, `counts` equals `total` (matches `build_rollout_page`).
        let counts = total;
        let matched = read_u64(&mat_b, "n") as usize;
        let max_tokens = tot_b
            .first()
            .filter(|b| b.num_rows() > 0)
            .and_then(|b| b.column_by_name("max_t"))
            .and_then(|c| c.as_primitive_opt::<Int64Type>())
            .and_then(|a| a.is_valid(0).then(|| a.value(0)));
        let reward_mean = read_f64(&tot_b, "reward_avg").unwrap_or(0.0);
        let tokens_mean = read_f64(&tot_b, "tokens_avg").unwrap_or(0.0);
        let kl_mean = (read_u64(&tot_b, "kl_n") > 0).then(|| read_f64(&tot_b, "kl_avg")).flatten();

        let (_, decoded) = decode_rollout_rows(&page_b, full)?;
        let rows = if full {
            self.hydrate_offloaded(decoded).await?
        } else {
            decoded.into_iter().map(|d| outline(&d.rollout)).collect()
        };
        let episodes = rows
            .into_iter()
            .map(|r| {
                let repeats = if full { r.repeats() } else { vec![] };
                Episode { step, rollout: r, repeats }
            })
            .collect();

        Ok(RolloutPage {
            run: run_name,
            step: Some(step),
            steps,
            max_tokens,
            total,
            counts,
            reward_mean,
            kl_mean,
            tokens_mean,
            matched,
            episodes,
        })
    }
}

#[async_trait]
impl TableStoreV4 for ClickHouseTableStore {
    async fn put_rollouts(&self, run: RunId, up: RolloutUpload) -> Result<usize> {
        if self.read_only {
            return Err(Error::Unsupported("the store is open read-only".into()));
        }
        self.runs.get_run_by_id(run).await?;
        let up = up.finish()?;
        let step = up.step;
        let generation = next_generation();
        let max_tokens = up.max_tokens;
        let mut counts = StatusCounts::default();
        for r in &up.episodes {
            counts.add(r.status.unwrap_or_default());
        }
        let n = up.episodes.len();

        // Pack any large transcripts (> OFFLOAD_THRESHOLD) into a single BlobStore object.
        let mut packed_blob = Vec::new();
        let mut blob_entries: Vec<(String, u64, u64)> = Vec::with_capacity(n);
        let blob_path_name = format!("rollouts/{run}/s{step}-g{generation}.blob");
        for r in &up.episodes {
            let text_len = r.prompt.len() + r.completion.len() + r.verifier_output.len();
            if text_len > OFFLOAD_THRESHOLD {
                let tr = OffloadedTranscript {
                    prompt: r.prompt.clone(),
                    completion: r.completion.clone(),
                    verifier_output: r.verifier_output.clone(),
                };
                let json = serde_json::to_vec(&tr).map_err(|e| Error::Unavailable(e.to_string()))?;
                let comp = zstd::bulk::compress(&json, 1).map_err(|e| Error::Unavailable(e.to_string()))?;
                let offset = packed_blob.len() as u64;
                let len = comp.len() as u64;
                packed_blob.extend_from_slice(&comp);
                blob_entries.push((blob_path_name.clone(), offset, len));
            } else {
                blob_entries.push((String::new(), 0, 0));
            }
        }
        let blob_bytes = packed_blob.len() as i64;
        if !packed_blob.is_empty() {
            let io = self.blobs.clone();
            let path = blob_path_name.clone();
            blocking(move || {
                io.put(&path, &packed_blob)?;
                io.sync(&[&path])
            })
            .await?;
        }

        if n > 0 {
            let mut r_run = Vec::with_capacity(n);
            let mut r_step = Vec::with_capacity(n);
            let mut r_gen = Vec::with_capacity(n);
            let mut r_max_t: Vec<Option<i64>> = Vec::with_capacity(n);
            let mut r_ep = Vec::with_capacity(n);
            let mut r_phash = Vec::with_capacity(n);
            let mut r_env = Vec::with_capacity(n);
            let mut r_rew = Vec::with_capacity(n);
            let mut r_kl: Vec<Option<f64>> = Vec::with_capacity(n);
            let mut r_tok = Vec::with_capacity(n);
            let mut r_ptok = Vec::with_capacity(n);
            let mut r_stat = Vec::with_capacity(n);
            let mut r_ver = Vec::with_capacity(n);
            let mut r_exit: Vec<Option<i32>> = Vec::with_capacity(n);
            let mut r_vms: Vec<Option<f64>> = Vec::with_capacity(n);
            let mut r_prompt = Vec::with_capacity(n);
            let mut r_comp = Vec::with_capacity(n);
            let mut r_vout = Vec::with_capacity(n);
            let mut r_bp = Vec::with_capacity(n);
            let mut r_bo = Vec::with_capacity(n);
            let mut r_bl = Vec::with_capacity(n);
            let mut kl_list = ListBuilder::new(Float32Builder::new());
            let mut at_list = ListBuilder::new(UInt32Builder::new());

            for (r, (bp, bo, bl)) in up.episodes.iter().zip(&blob_entries) {
                let offloaded = !bp.is_empty();
                r_run.push(run.0);
                r_step.push(step);
                r_gen.push(generation);
                r_max_t.push(max_tokens);
                r_ep.push(r.episode_id);
                r_phash.push(r.prompt_hash.as_str());
                r_env.push(r.env_id.as_str());
                r_rew.push(r.reward);
                r_kl.push(r.kl_mean);
                r_tok.push(r.tokens);
                r_ptok.push(r.prompt_tokens);
                r_stat.push(r.status.unwrap_or_default().as_str());
                r_ver.push(r.verifier.as_str());
                r_exit.push(r.exit_code);
                r_vms.push(r.verifier_ms);
                r_prompt.push(if offloaded { "" } else { r.prompt.as_str() });
                r_comp.push(if offloaded { "" } else { r.completion.as_str() });
                r_vout.push(if offloaded { "" } else { r.verifier_output.as_str() });
                r_bp.push(bp.as_str());
                r_bo.push(*bo);
                r_bl.push(*bl);
                for &v in &r.token_kl {
                    kl_list.values().append_value(v);
                }
                kl_list.append(true);
                for &a in &r.token_at {
                    at_list.values().append_value(a);
                }
                at_list.append(true);
            }
            let kl_arr: ListArray = kl_list.finish();
            let at_arr: ListArray = at_list.finish();
            let schema = Arc::new(Schema::new(vec![
                Field::new("run_id", DataType::Int64, false),
                Field::new("step", DataType::Int64, false),
                Field::new("generation", DataType::Int64, false),
                Field::new("max_tokens", DataType::Int64, true),
                Field::new("episode_id", DataType::Int64, false),
                Field::new("prompt_hash", DataType::Utf8, false),
                Field::new("env_id", DataType::Utf8, false),
                Field::new("reward", DataType::Float64, false),
                Field::new("kl_mean", DataType::Float64, true),
                Field::new("tokens", DataType::Int64, false),
                Field::new("prompt_tokens", DataType::Int64, false),
                Field::new("status", DataType::Utf8, false),
                Field::new("verifier", DataType::Utf8, false),
                Field::new("exit_code", DataType::Int32, true),
                Field::new("verifier_ms", DataType::Float64, true),
                Field::new("prompt", DataType::Utf8, false),
                Field::new("completion", DataType::Utf8, false),
                Field::new("verifier_output", DataType::Utf8, false),
                Field::new("token_kl", kl_arr.data_type().clone(), false),
                Field::new("token_at", at_arr.data_type().clone(), false),
                Field::new("blob_path", DataType::Utf8, false),
                Field::new("blob_offset", DataType::UInt64, false),
                Field::new("blob_len", DataType::UInt64, false),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(r_run)) as ArrayRef,
                    Arc::new(Int64Array::from(r_step)),
                    Arc::new(Int64Array::from(r_gen)),
                    Arc::new(Int64Array::from(r_max_t)),
                    Arc::new(Int64Array::from(r_ep)),
                    Arc::new(StringArray::from(r_phash)),
                    Arc::new(StringArray::from(r_env)),
                    Arc::new(Float64Array::from(r_rew)),
                    Arc::new(Float64Array::from(r_kl)),
                    Arc::new(Int64Array::from(r_tok)),
                    Arc::new(Int64Array::from(r_ptok)),
                    Arc::new(StringArray::from(r_stat)),
                    Arc::new(StringArray::from(r_ver)),
                    Arc::new(Int32Array::from(r_exit)),
                    Arc::new(Float64Array::from(r_vms)),
                    Arc::new(StringArray::from(r_prompt)),
                    Arc::new(StringArray::from(r_comp)),
                    Arc::new(StringArray::from(r_vout)),
                    Arc::new(kl_arr),
                    Arc::new(at_arr),
                    Arc::new(StringArray::from(r_bp)),
                    Arc::new(UInt64Array::from(r_bo)),
                    Arc::new(UInt64Array::from(r_bl)),
                ],
            )?;
            self.client.insert_arrow("trk_rollouts", &batch, None).await?;
        }

        let info = RolloutInfo { run: String::new(), step, counts };
        let mut facts = serde_json::to_value(&info).map_err(|e| Error::Unavailable(e.to_string()))?;
        if let Some(obj) = facts.as_object_mut() {
            obj.insert("clickhouse_generation".into(), serde_json::json!(generation));
        }
        let file = TableFile {
            path: format!("clickhouse/rollouts/{run}/s{step}-g{generation}"),
            run,
            kind: TableKind::Rollouts,
            step,
            rows: n as i64,
            bytes: (n * 256) as i64 + blob_bytes,
            facts,
            created_at: now_ms(),
            retired_at: None,
        };
        self.runs.put_table(&file).await?;

        // Clean up superseded generations for this (run, step).
        let target = if self.client.config().is_distributed() { "trk_rollouts_local" } else { "trk_rollouts" };
        let cluster = self
            .client
            .config()
            .cluster
            .as_deref()
            .filter(|_| self.client.config().is_distributed())
            .map_or(String::new(), |c| format!(" ON CLUSTER {c}"));
        let _ = self
            .client
            .exec(
                &format!(
                    "ALTER TABLE {target}{cluster} DELETE WHERE run_id = {} AND step = {step} AND generation < {generation}",
                    run.0
                ),
                true,
            )
            .await;

        Ok(n)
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
        let steps: Vec<i64> = files.iter().map(|f| f.file.step).collect();
        if files.is_empty() {
            return Ok(RolloutPage::default());
        }
        let meta = match q.fields.as_deref() {
            None | Some("" | "all") => false,
            Some("meta") => true,
            Some(x) => return Err(Error::Invalid(format!("fields is 'all' or 'meta', not '{x}'"))),
        };
        let chosen = match q.step {
            Some(s) => table_at(&*self.runs, run, TableKind::Rollouts, Some(s)).await?,
            None => files.into_iter().last().unwrap(),
        };
        if f.needle.is_empty() {
            let generation = parse_generation(&chosen.file)?;
            return self
                .query_page_pushed(
                    chosen.file.run.0,
                    chosen.file.step,
                    generation,
                    chosen.run,
                    steps,
                    &f,
                    meta,
                    q.limit,
                )
                .await;
        }
        // When free-text `q` is specified, hydrate transcripts (including offloaded blobs) and use
        // the exact shared `build_rollout_page` matcher so behavior matches `ParquetTableStore`.
        let data = self.load_step(&chosen.file, true).await?;
        Ok(build_rollout_page(chosen.run, steps, &data, &f, meta, q.limit))
    }

    async fn healthy_rollout(&self, run: RunId, step: i64, episode: i64) -> Result<Healthy> {
        let files = table_files(&*self.runs, run, TableKind::Rollouts).await?;
        let chosen = table_at(&*self.runs, run, TableKind::Rollouts, Some(step)).await?;
        let cur_gen = parse_generation(&chosen.file)?;

        let cur_batches = self
            .client
            .query_arrow(
                &format!(
                    "SELECT prompt_hash, env_id FROM trk_rollouts \
                     WHERE run_id = {} AND step = {step} AND generation = {cur_gen} AND episode_id = {episode} \
                     LIMIT 1",
                    chosen.file.run.0
                ),
                &[],
            )
            .await?;
        let cur_b = cur_batches
            .into_iter()
            .find(|b| b.num_rows() > 0)
            .ok_or_else(|| Error::NotFound(format!("episode {episode} is not in step {step}")))?;
        let prompt_hash = cur_b
            .column_by_name("prompt_hash")
            .and_then(|c| c.as_string_opt::<i32>())
            .ok_or_else(bad)?
            .value(0)
            .to_owned();
        let env_id =
            cur_b.column_by_name("env_id").and_then(|c| c.as_string_opt::<i32>()).ok_or_else(bad)?.value(0).to_owned();

        let earlier: Vec<(i64, i64, i64)> = files
            .into_iter()
            .filter(|f| f.file.step < step)
            .filter_map(|f| Some((f.file.run.0, f.file.step, parse_generation(&f.file).ok()?)))
            .collect();
        if earlier.is_empty() {
            return Err(Error::NotFound(format!("no earlier episode of '{env_id}' passed")));
        }

        let scope_cond: Vec<String> = earlier
            .iter()
            .map(|(rid, st, g)| format!("(run_id = {rid} AND step = {st} AND generation = {g})"))
            .collect();
        let scope_sql = scope_cond.join(" OR ");
        let cols = rollout_select_cols(true);

        // Guard empty prompt_hash so empty hashes never spuriously match unrelated prompts.
        let (match_filter, match_order) = if !prompt_hash.is_empty() && !env_id.is_empty() {
            (
                format!("(prompt_hash = {} OR env_id = {})", quote_str(&prompt_hash), quote_str(&env_id)),
                format!("if(prompt_hash = {}, 0, 1) ASC, step DESC, episode_id ASC", quote_str(&prompt_hash)),
            )
        } else if !prompt_hash.is_empty() {
            (format!("prompt_hash = {}", quote_str(&prompt_hash)), "step DESC, episode_id ASC".to_owned())
        } else if !env_id.is_empty() {
            (format!("env_id = {}", quote_str(&env_id)), "step DESC, episode_id ASC".to_owned())
        } else {
            return Err(Error::NotFound(format!("no earlier episode of '{env_id}' passed")));
        };

        let sql = format!(
            "SELECT step, {cols} FROM trk_rollouts \
             WHERE ({scope_sql}) AND status = 'pass' AND {match_filter} \
             ORDER BY {match_order} LIMIT 1"
        );
        let hit_batches = self.client.query_arrow(&sql, &[]).await?;
        let hit_b = hit_batches
            .into_iter()
            .find(|b| b.num_rows() > 0)
            .ok_or_else(|| Error::NotFound(format!("no earlier episode of '{env_id}' passed")))?;
        let hit_step =
            hit_b.column_by_name("step").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad)?.value(0);
        let (_, decoded) = decode_rollout_rows(&[hit_b], true)?;
        let mut hydrated = self.hydrate_offloaded(decoded).await?;
        let best = hydrated.remove(0);
        let matched_by =
            if !prompt_hash.is_empty() && best.prompt_hash == prompt_hash { "prompt_hash" } else { "env_id" };
        let repeats = best.repeats();
        Ok(Healthy { matched_by: matched_by.into(), episode: Episode { step: hit_step, rollout: best, repeats } })
    }

    async fn export_rollouts(&self, run: RunId, q: &RolloutQuery) -> Result<(i64, Vec<u8>)> {
        let mut q = q.clone();
        q.fields = None;
        q.limit = Some(usize::MAX);
        let page = self.rollouts(run, &q).await?;
        let step = page.step.ok_or_else(|| Error::NotFound("this run has no rollouts".into()))?;
        let rows: Vec<Rollout> = page.episodes.into_iter().map(|e| e.rollout).collect();
        let max_tokens = page.max_tokens;
        let bytes = blocking(move || {
            let refs: Vec<&Rollout> = rows.iter().collect();
            encode_rows(step, max_tokens, &refs)
        })
        .await?;
        Ok((step, bytes))
    }

    async fn rollout_index(&self, run: RunId) -> Result<Vec<(i64, Rollout)>> {
        let files = table_files(&*self.runs, run, TableKind::Rollouts).await?;
        if files.is_empty() {
            return Ok(vec![]);
        }
        // Batch all live (run_id, step, generation) pairs into ONE ClickHouse query.
        let mut clauses = Vec::with_capacity(files.len());
        for f in &files {
            let g = parse_generation(&f.file)?;
            clauses.push(format!("(run_id = {} AND step = {} AND generation = {g})", f.file.run.0, f.file.step));
        }
        let cols = rollout_select_cols(false);
        let sql = format!(
            "SELECT step, {cols} FROM trk_rollouts WHERE {} ORDER BY step ASC, episode_id ASC",
            clauses.join(" OR ")
        );
        let batches = self.client.query_arrow(&sql, &[]).await?;
        let mut out = vec![];
        for b in batches {
            let st_col = b.column_by_name("step").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad)?;
            let steps: Vec<i64> = (0..b.num_rows()).map(|i| st_col.value(i)).collect();
            let (_, decoded) = decode_rollout_rows(&[b], false)?;
            for (st, d) in steps.into_iter().zip(decoded) {
                out.push((st, outline(&d.rollout)));
            }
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
