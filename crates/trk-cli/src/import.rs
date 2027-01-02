//! `trk import-trace`: import real GPU profiler traces (`torch.profiler`/`libkineto`, JAX/XLA
//! `xprof`, `TraceML`, or `nsys stats --format json`) into a local store or a running `trk serve`
//! instance.

use crate::StoreArgs;
use clap::Args;
use flate2::read::MultiGzDecoder;
use std::{
    fs::File,
    io::{BufReader, Read},
    path::{Path, PathBuf},
};
use trk_core::{
    Error, Result, RunState,
    api::{CreateRun, PatchRun},
    trace::{
        Profile, gpu,
        import::{ImportFormat, ParsedFile, RankHint, combine_parsed, infer_rank_from_name, parse_trace_file},
    },
};
use trk_store::{Store, StoreConfig};

/// Maximum decompressed input size per trace file (256 MiB) to guard against gzip bombs.
const MAX_TRACE_BYTES_PER_FILE: usize = 256 << 20;
/// Maximum cumulative decompressed bytes across all files in one import (512 MiB).
const MAX_TRACE_BYTES_TOTAL: usize = 512 << 20;

#[derive(Args)]
pub struct ImportTrace {
    /// One or more trace files (.json or .json.gz). Multiple single-rank files combine into one step profile.
    #[arg(required = true)]
    pub files: Vec<PathBuf>,
    /// Target project slug.
    #[arg(long, env = "TRK_PROJECT")]
    pub project: String,
    /// Target run name (created and marked finished automatically if missing in local store mode).
    #[arg(long, env = "TRK_RUN")]
    pub run: String,
    /// Input format: auto, kineto, xprof, traceml or nsys.
    #[arg(long, default_value = "auto", value_parser = parse_format)]
    pub format: ImportFormat,
    /// Override/select step number (inferred from ProfilerStep#N / TraceML / XProf when omitted).
    #[arg(long)]
    pub step: Option<i64>,
    /// Override rank ID (valid when importing a single single-rank file).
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

fn read_maybe_gzip(path: &Path, remaining_budget: usize) -> Result<Vec<u8>> {
    let limit = MAX_TRACE_BYTES_PER_FILE.min(remaining_budget);
    let file = File::open(path).map_err(|e| Error::Invalid(format!("cannot open {}: {e}", path.display())))?;
    let reader = BufReader::new(file);
    // Read up to 2 bytes reliably even on pipes/short reads.
    let mut magic = Vec::with_capacity(2);
    let mut head = reader.take(2);
    head.read_to_end(&mut magic).map_err(|e| Error::Invalid(format!("cannot read {}: {e}", path.display())))?;
    let reader = head.into_inner();
    let is_gz = magic.len() == 2 && magic == [0x1f, 0x8b];
    let prefix = std::io::Cursor::new(magic).chain(reader);

    let mut out = Vec::new();
    if is_gz {
        let mut dec = MultiGzDecoder::new(prefix).take(limit as u64 + 1);
        dec.read_to_end(&mut out).map_err(|e| Error::Invalid(format!("cannot decompress {}: {e}", path.display())))?;
    } else {
        prefix
            .take(limit as u64 + 1)
            .read_to_end(&mut out)
            .map_err(|e| Error::Invalid(format!("cannot read {}: {e}", path.display())))?;
    }
    if out.len() > limit {
        let cap = if limit >= (1 << 20) { format!("{} MiB", limit >> 20) } else { format!("{limit} bytes") };
        return Err(Error::TooLarge(format!("{} exceeds {cap} limit", path.display())));
    }
    Ok(out)
}

pub async fn run(args: ImportTrace) -> Result<bool> {
    trk_core::check_slug("project", &args.project)?;
    trk_core::check_slug("run", &args.run)?;
    if args.rank.is_some() && args.files.len() > 1 {
        return Err(Error::invalid("--rank can only be used when importing a single file"));
    }
    if let Some(r) = args.rank
        && r < 0
    {
        return Err(Error::Invalid(format!("--rank {r} must be >= 0")));
    }
    if let Some(s) = args.step {
        trk_core::check_step(s)?;
    }
    if args.server.is_some() && args.store.data.is_some() {
        return Err(Error::invalid("cannot combine --server / TRK_SERVER with --data; pick remote or local store"));
    }

    // Stream-parse one file at a time so raw bytes are dropped before reading the next file.
    let mut parsed: Vec<ParsedFile> = Vec::with_capacity(args.files.len());
    let mut remaining = MAX_TRACE_BYTES_TOTAL;
    for path in &args.files {
        let bytes = read_maybe_gzip(path, remaining)?;
        remaining = remaining.saturating_sub(bytes.len());
        let name = path.to_string_lossy().into_owned();
        let hint = RankHint {
            rank_override: args.rank,
            filename_rank: infer_rank_from_name(&name),
            source: Some(name),
            node: args.node.clone(),
            temp_c: args.temp_c,
            clock_mhz: args.clock_mhz,
            throttled: args.throttled,
        };
        let pf = parse_trace_file(&bytes, args.format, args.step, &hint)?;
        drop(bytes);
        parsed.push(pf);
    }

    let (upload, dropped) = combine_parsed(parsed, args.step)?;
    // Validate folding before opening or mutating any store so broken traces never leave empty runs.
    Profile::fold(upload.step, &upload.ranks)?;

    let (info, dest) = if let Some(server) = args.server {
        let info = trk_client::upload_trace_async(&server, args.token.as_deref(), &args.project, &args.run, &upload)
            .await
            .map_err(|e| match e {
                trk_client::ClientError::Invalid(m) => Error::Invalid(m),
                trk_client::ClientError::Server { status: 400 | 422, message, .. } => Error::Invalid(message),
                trk_client::ClientError::Server { status: 401 | 403, message, .. } => Error::Forbidden(message),
                trk_client::ClientError::Server { status: 404, message, .. } => Error::NotFound(message),
                trk_client::ClientError::Server { status: 413, message, .. } => Error::TooLarge(message),
                other => Error::Unavailable(other.to_string()),
            })?;
        (info, server)
    } else {
        let cfg = StoreConfig { background: false, ..args.store.config()? };
        let dest = format!("{} ({})", cfg.mode.as_str(), cfg.data.display());
        let store = Store::open(cfg).await?;
        let res = async {
            let project = store.runs.ensure_project("local", &args.project).await?;
            let (run_id, created) = match store.run(&args.project, &args.run).await {
                Ok(r) => (r.id, false),
                Err(Error::NotFound(_)) => {
                    let made = store
                        .create_run(project.id, CreateRun { name: args.run.clone(), ..CreateRun::default() })
                        .await?;
                    (trk_core::RunId(made.run_id), true)
                }
                Err(e) => return Err(e),
            };
            let info = match store.put_trace(run_id, upload).await {
                Ok(info) => info,
                Err(e) => {
                    if created {
                        let _ = store
                            .patch_run(run_id, PatchRun { state: Some(RunState::Failed), ..PatchRun::default() }, None)
                            .await;
                    }
                    return Err(e);
                }
            };
            if created {
                store
                    .patch_run(run_id, PatchRun { state: Some(RunState::Finished), ..PatchRun::default() }, None)
                    .await?;
            }
            Ok(info)
        }
        .await;
        let close_res = store.close().await;
        let info = res?;
        close_res?;
        (info, dest)
    };

    if dropped > 0 {
        eprintln!("warning: truncated {dropped} low-priority events exceeding per-rank import cap");
    }
    say!(
        "imported trace for {}/{} at step {}: {} ranks, {} spans, p50={:.1}ms, max={:.1}ms ({}) -> {}",
        args.project,
        args.run,
        info.step,
        info.ranks,
        info.spans,
        info.p50_ms,
        info.max_ms,
        gpu(info.straggler_rank),
        dest,
    );
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;

    #[test]
    fn read_maybe_gzip_enforces_byte_budget_on_plain_and_compressed() {
        let dir = tempfile::tempdir().unwrap();
        let plain = dir.path().join("big.json");
        std::fs::write(&plain, vec![b'a'; 1024]).unwrap();
        let err = read_maybe_gzip(&plain, 512).unwrap_err();
        assert!(matches!(err, Error::TooLarge(_)), "{err:?}");

        let gz_path = dir.path().join("bomb.json.gz");
        let mut enc = GzEncoder::new(File::create(&gz_path).unwrap(), Compression::best());
        enc.write_all(&vec![b'0'; 4096]).unwrap();
        enc.finish().unwrap();
        let err = read_maybe_gzip(&gz_path, 512).unwrap_err();
        assert!(matches!(err, Error::TooLarge(_)), "{err:?}");
        assert_eq!(read_maybe_gzip(&gz_path, 8192).unwrap().len(), 4096);
    }
}
