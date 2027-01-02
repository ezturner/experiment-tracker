//! `trk import wandb-parquet`: import W&B `wandb-history` / `wandb-events` Parquet exports,
//! run metadata JSON, `mtracker` lifecycle events, and paginated project catalog JSONL files
//! directly into a `trk` store.

use crate::StoreArgs;
use clap::Args;
use serde_json::json;
use std::path::PathBuf;
use trk_core::{Error, Result};
use trk_store::{
    Store, StoreConfig,
    wandb_import::{
        CatalogImportReport, ImportRunReport, WandbRunInput, import_marin_dir, import_wandb_catalog_jsonl,
        import_wandb_run, load_mtracker_events,
    },
};

#[derive(Args)]
pub struct WandbParquet {
    /// Target project slug.
    #[arg(long, env = "TRK_PROJECT", default_value = "marin_moe")]
    pub project: String,
    /// Import a single run's `wandb-history` Parquet file.
    #[arg(long)]
    pub history: Option<PathBuf>,
    /// Optional `wandb-events` Parquet file for `--history` (system/hardware telemetry).
    #[arg(long)]
    pub events: Option<PathBuf>,
    /// Optional W&B GraphQL `meta.json` file for `--history`.
    #[arg(long)]
    pub meta: Option<PathBuf>,
    /// Run name when using `--history` (defaults to parent directory or file stem).
    #[arg(long)]
    pub run: Option<String>,
    /// Optional parent run name for fork lineage stitching when using `--history`.
    #[arg(long)]
    pub parent: Option<String>,
    /// Optional inclusive fork step when `--parent` is set (defaults to meta or child first_step - 1).
    #[arg(long)]
    pub fork_step: Option<i64>,
    /// Optional `mtracker` events JSON array (attached to matching runs).
    #[arg(long)]
    pub mtracker_events: Option<PathBuf>,
    /// Import all cached hero runs under `<marin-dir>/hero_runs/*` with automatic lineage stitching.
    #[arg(long)]
    pub marin_dir: Option<PathBuf>,
    /// Paginated W&B catalog JSONL file(s) to bulk-import into the catalog.
    #[arg(long)]
    pub catalog_jsonl: Vec<PathBuf>,
    /// Project slug for `--catalog-jsonl` imports (defaults to `--project`).
    #[arg(long)]
    pub catalog_project: Option<String>,
    /// Maximum runs to import per `--catalog-jsonl` file (omit or 0 for all runs).
    #[arg(long)]
    pub catalog_limit: Option<usize>,
    /// Skip post-import `recount` (spike/NaN catalog tally) for faster ingestion.
    #[arg(long)]
    pub skip_recount: bool,
    /// Emit machine-readable JSON summary to stdout.
    #[arg(long)]
    pub json: bool,
    #[command(flatten)]
    pub store: StoreArgs,
}

fn mib(bytes: u64) -> String {
    format!("{:.2} MiB", bytes as f64 / f64::from(1 << 20))
}

pub async fn run(args: WandbParquet) -> Result<bool> {
    if args.history.is_none() && args.marin_dir.is_none() && args.catalog_jsonl.is_empty() {
        return Err(Error::invalid("pass at least one of --history, --marin-dir, or --catalog-jsonl"));
    }
    if args.history.is_some() && args.marin_dir.is_some() {
        return Err(Error::invalid("pass either --history (single run) or --marin-dir (directory), not both"));
    }

    let cfg = StoreConfig { background: false, ..args.store.config()? };
    let store = Store::open(cfg).await?;
    let recount = !args.skip_recount;

    let mut run_reports: Vec<ImportRunReport> = vec![];
    let mut catalog_reports: Vec<CatalogImportReport> = vec![];

    let work: Result<()> = async {
        if let Some(history) = args.history {
            let run_name = args
                .run
                .or_else(|| history.parent().and_then(|p| p.file_name()).map(|n| n.to_string_lossy().into_owned()))
                .or_else(|| history.file_stem().map(|n| n.to_string_lossy().into_owned()))
                .unwrap_or_else(|| "wandb-run".into());
            let mtracker_events = match &args.mtracker_events {
                Some(p) => load_mtracker_events(p)?,
                None => vec![],
            };
            let rep = import_wandb_run(
                &store,
                &args.project,
                WandbRunInput {
                    run_name,
                    history_parquet: history,
                    events_parquet: args.events,
                    meta_json: args.meta,
                    mtracker_events,
                    parent_run: args.parent,
                    fork_step: args.fork_step,
                    recount,
                },
            )
            .await?;
            run_reports.push(rep);
        }

        if let Some(dir) = args.marin_dir {
            let reps = import_marin_dir(&store, &args.project, &dir, recount).await?;
            run_reports.extend(reps);
        }

        let cat_project = args.catalog_project.as_deref().unwrap_or(&args.project);
        let limit = args.catalog_limit.filter(|&n| n > 0);
        for path in &args.catalog_jsonl {
            let rep = import_wandb_catalog_jsonl(&store, cat_project, path, limit).await?;
            catalog_reports.push(rep);
        }
        Ok(())
    }
    .await;

    let close = store.close().await;
    work?;
    close?;

    if args.json {
        say!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "runs": run_reports,
                "catalogs": catalog_reports,
            }))
            .unwrap_or_default()
        );
    } else {
        for r in &run_reports {
            let ratio = if r.trk_total_bytes() > 0 { r.raw_bytes as f64 / r.trk_total_bytes() as f64 } else { 0.0 };
            let parent_info = match (&r.parent_run, r.fork_step) {
                (Some(p), Some(s)) => format!(" (forked from {p} @ {s})"),
                _ => String::new(),
            };
            say!(
                "imported {}/{}{}: {} attempts, {} scalar + {} count + {} hw rows ({} NaNs), {} -> {} ({:.2}x) in {:.2}s",
                r.project,
                r.run_name,
                parent_info,
                r.attempts,
                r.scalar_rows,
                r.count_rows,
                r.hardware_rows,
                r.nan_rows,
                mib(r.raw_bytes),
                mib(r.trk_total_bytes()),
                ratio,
                r.took_ms as f64 / 1000.0,
            );
        }
        for c in &catalog_reports {
            say!(
                "imported catalog '{}': {} runs ({} skipped) in {:.2}s",
                c.project,
                c.runs_imported,
                c.runs_skipped,
                c.took_ms as f64 / 1000.0,
            );
        }
    }
    Ok(true)
}
