//! `trk import-trace`: import real GPU profiler traces (`torch.profiler`/`libkineto` `.json`/`.json.gz`,
//! `TraceML`, or `nsys stats --format json`) into a local store or a running `trk serve` instance.

use crate::StoreArgs;
use clap::Args;
use flate2::read::MultiGzDecoder;
use std::{
    fs::File,
    io::{BufReader, Read},
    path::{Path, PathBuf},
};
use trk_core::{
    Error, Result,
    api::CreateRun,
    trace::{
        TraceInfo, gpu,
        import::{ImportFormat, RankHint, import_traces, infer_rank_from_name},
    },
};
use trk_store::{Store, StoreConfig};

/// Maximum decompressed input size per trace file (256 MiB) to guard against gzip bombs.
const MAX_TRACE_BYTES: usize = 256 << 20;

#[derive(Args)]
pub struct ImportTrace {
    /// One or more trace files (.json or .json.gz). Multiple single-rank files combine into one step profile.
    #[arg(required = true)]
    pub files: Vec<PathBuf>,
    /// Target project slug.
    #[arg(long, env = "TRK_PROJECT")]
    pub project: String,
    /// Target run name (created automatically if missing when writing to a local store).
    #[arg(long, env = "TRK_RUN")]
    pub run: String,
    /// Input format: auto, kineto, xprof, traceml or nsys.
    #[arg(long, default_value = "auto", value_parser = parse_format)]
    pub format: ImportFormat,
    /// Override step number (otherwise inferred from ProfilerStep#N / TraceML or 0).
    #[arg(long)]
    pub step: Option<i64>,
    /// Override rank ID (valid when importing a single file).
    #[arg(long)]
    pub rank: Option<i32>,
    /// Optional host/node name attached to imported ranks that lack one.
    #[arg(long)]
    pub node: Option<String>,
    /// Optional device temperature (°C) attached to imported ranks that lack one.
    #[arg(long)]
    pub temp_c: Option<f32>,
    /// Optional device SM clock (MHz) attached to imported ranks that lack one.
    #[arg(long)]
    pub clock_mhz: Option<f32>,
    /// Mark imported ranks as thermally/power throttled.
    #[arg(long)]
    pub throttled: bool,
    /// Upload to a running `trk serve` URL instead of opening a local store directly.
    #[arg(long, env = "TRK_SERVER")]
    pub server: Option<String>,
    /// Bearer token when uploading to an authenticated `--server`.
    #[arg(long, env = "TRK_TOKEN", hide_env_values = true)]
    pub token: Option<String>,
    #[command(flatten)]
    pub store: StoreArgs,
}

fn parse_format(s: &str) -> std::result::Result<ImportFormat, String> {
    ImportFormat::parse(s).map_err(|e| e.to_string())
}

fn read_maybe_gzip(path: &Path) -> Result<Vec<u8>> {
    let file = File::open(path).map_err(|e| Error::Invalid(format!("cannot open {}: {e}", path.display())))?;
    let mut reader = BufReader::new(file);
    let mut magic = [0u8; 2];
    let n = reader.read(&mut magic).map_err(|e| Error::Invalid(format!("cannot read {}: {e}", path.display())))?;
    let prefix = std::io::Cursor::new(magic[..n].to_vec()).chain(reader);
    let is_gz = n >= 2 && magic == [0x1f, 0x8b];
    let mut out = Vec::new();
    if is_gz {
        MultiGzDecoder::new(prefix)
            .take(MAX_TRACE_BYTES as u64 + 1)
            .read_to_end(&mut out)
            .map_err(|e| Error::Invalid(format!("cannot decompress {}: {e}", path.display())))?;
    } else {
        prefix
            .take(MAX_TRACE_BYTES as u64 + 1)
            .read_to_end(&mut out)
            .map_err(|e| Error::Invalid(format!("cannot read {}: {e}", path.display())))?;
    }
    if out.len() > MAX_TRACE_BYTES {
        return Err(Error::TooLarge(format!("{} exceeds {} MiB limit", path.display(), MAX_TRACE_BYTES >> 20)));
    }
    Ok(out)
}

pub async fn run(args: ImportTrace) -> Result<bool> {
    trk_core::check_slug("project", &args.project)?;
    trk_core::check_slug("run", &args.run)?;
    if args.rank.is_some() && args.files.len() > 1 {
        return Err(Error::invalid("--rank can only be used when importing a single file"));
    }
    if let Some(s) = args.step {
        trk_core::check_step(s)?;
    }

    let mut payloads: Vec<(Vec<u8>, RankHint)> = Vec::with_capacity(args.files.len());
    for path in &args.files {
        let bytes = read_maybe_gzip(path)?;
        let rank = args.rank.or_else(|| infer_rank_from_name(&path.to_string_lossy()));
        let hint = RankHint {
            rank,
            node: args.node.clone(),
            temp_c: args.temp_c,
            clock_mhz: args.clock_mhz,
            throttled: args.throttled,
        };
        payloads.push((bytes, hint));
    }
    let refs: Vec<(&[u8], RankHint)> = payloads.iter().map(|(b, h)| (b.as_slice(), h.clone())).collect();
    let upload = import_traces(&refs, args.format, args.step)?;

    let info = if let Some(server) = args.server {
        upload_http(&server, args.token.as_deref(), &args.project, &args.run, &upload).await?
    } else {
        let cfg = StoreConfig { background: false, ..args.store.config() };
        let store = Store::open(cfg).await?;
        let project = store.runs.ensure_project("local", &args.project).await?;
        let run = match store.run(&args.project, &args.run).await {
            Ok(r) => r.id,
            Err(Error::NotFound(_)) => {
                let made =
                    store.create_run(project.id, CreateRun { name: args.run.clone(), ..CreateRun::default() }).await?;
                trk_core::RunId(made.run_id)
            }
            Err(e) => return Err(e),
        };
        let info = store.put_trace(run, upload).await?;
        store.close().await?;
        info
    };

    say!(
        "imported trace for {}/{} at step {}: {} ranks, {} spans, p50={:.1}ms, max={:.1}ms ({})",
        args.project,
        args.run,
        info.step,
        info.ranks,
        info.spans,
        info.p50_ms,
        info.max_ms,
        gpu(info.straggler_rank),
    );
    Ok(true)
}

async fn upload_http(
    server: &str,
    token: Option<&str>,
    project: &str,
    run: &str,
    upload: &trk_core::trace::TraceUpload,
) -> Result<TraceInfo> {
    let base = server.trim_end_matches('/');
    let url = format!("{base}/v1/projects/{project}/runs/{run}/traces");
    let client = reqwest::Client::new();
    let mut req = client.post(&url).json(upload);
    if let Some(tok) = token {
        req = req.bearer_auth(tok);
    }
    let resp = req.send().await.map_err(|e| Error::Unavailable(format!("cannot reach {url}: {e}")))?;
    let status = resp.status();
    let body = resp.text().await.map_err(|e| Error::Unavailable(format!("unreadable response: {e}")))?;
    if !status.is_success() {
        return Err(match status.as_u16() {
            400 | 422 => Error::Invalid(body),
            401 | 403 => Error::Forbidden(body),
            404 => Error::NotFound(body),
            413 => Error::TooLarge(body),
            _ => Error::Unavailable(format!("HTTP {status}: {body}")),
        });
    }
    serde_json::from_str(&body).map_err(|e| Error::Corrupt(format!("invalid server response: {e}")))
}
