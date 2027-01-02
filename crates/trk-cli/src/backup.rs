//! `trk store backup | verify-backup | restore` CLI subcommands.

use crate::{StoreArgs, mib};
use clap::Args;
use std::{path::PathBuf, process::ExitCode};
use trk_core::Result;
use trk_store::backup::{BackupOptions, ObjectsMode, RestoreOptions, backup_store, restore_backup, verify_backup};

#[derive(Args)]
pub(crate) struct BackupArgs {
    #[command(flatten)]
    store: StoreArgs,
    /// Destination directory for the backup archive (`manifest.json` is committed last).
    #[arg(long, value_name = "DIR")]
    output: PathBuf,
    /// Object handling in `--mode cluster`: `manifest-only` (default, pairs with S3 Versioning/CRR)
    /// or `download` (air-gapped archive under `<DIR>/objects/`).
    #[arg(long, value_name = "MODE")]
    objects: Option<String>,
    /// Skip `pg_dump` in `--mode cluster` when paired with managed RDS / Cloud SQL PITR (still
    /// records `wal_lsn`, `catalog_seq`, and the catalog object inventory in `manifest.json`).
    #[arg(long)]
    skip_pg_dump: bool,
    /// Inspect the source store and compute the backup inventory without writing to `--output`.
    #[arg(long)]
    dry_run: bool,
    /// Emit machine-readable JSON to stdout.
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
pub(crate) struct VerifyBackupArgs {
    /// Backup directory containing `manifest.json` to verify offline.
    #[arg(value_name = "DIR")]
    dir: PathBuf,
    /// Emit machine-readable JSON to stdout.
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
pub(crate) struct RestoreArgs {
    /// Verified backup directory containing `manifest.json` to restore from.
    #[arg(value_name = "DIR")]
    dir: PathBuf,
    #[command(flatten)]
    store: StoreArgs,
    /// Verify the backup archive and check target emptiness without modifying the target store.
    #[arg(long)]
    dry_run: bool,
    /// Skip reopening the restored store for a full `trk store check` segment/pyramid verification pass.
    #[arg(long)]
    skip_integrity_check: bool,
    /// Emit machine-readable JSON to stdout.
    #[arg(long)]
    json: bool,
}

pub(crate) async fn run_backup(args: BackupArgs) -> Result<ExitCode> {
    let cfg = args.store.config()?;
    let objects_mode = args.objects.as_deref().map(ObjectsMode::parse_cli).transpose()?;
    let opts =
        BackupOptions { output: args.output, objects_mode, skip_pg_dump: args.skip_pg_dump, dry_run: args.dry_run };
    let report = backup_store(&cfg, opts).await?;
    if args.json {
        let rendered = serde_json::to_string_pretty(&report)
            .map_err(|e| trk_core::Error::Invalid(format!("serialize backup report: {e}")))?;
        say!("{rendered}");
    } else {
        let prefix = if report.dry_run { "backup dry-run" } else { "backed up" };
        let lsn = report.manifest.wal_lsn.as_deref().map_or(String::new(), |l| format!(", wal_lsn={l}"));
        say!(
            "{prefix} mode={} store_id={} -> {}: {} entries ({}, objects={}{lsn})",
            report.manifest.mode,
            report.manifest.store_id,
            report.output.display(),
            report.total_files,
            mib(report.total_bytes),
            report.manifest.objects_mode.as_str(),
        );
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn format_verify_error_json(dir: &std::path::Path, err: &trk_core::Error) -> Result<String> {
    let body = serde_json::json!({
        "backup_dir": dir,
        "ok": false,
        "code": err.code(),
        "error": err.to_string(),
    });
    serde_json::to_string_pretty(&body).map_err(|e| trk_core::Error::Invalid(format!("serialize verify error: {e}")))
}

pub(crate) async fn run_verify(args: VerifyBackupArgs) -> Result<ExitCode> {
    let dir = args.dir.clone();
    let res = tokio::task::spawn_blocking(move || verify_backup(&dir))
        .await
        .map_err(|_| trk_core::Error::Unavailable("backup verification task failed".into()))
        .and_then(|r| r);
    let report = match res {
        Ok(report) => report,
        Err(err) if args.json => {
            let rendered = format_verify_error_json(&args.dir, &err)?;
            say!("{rendered}");
            return Ok(ExitCode::FAILURE);
        }
        Err(err) => return Err(err),
    };
    let ok = report.is_ok();
    if args.json {
        let rendered = serde_json::to_string_pretty(&report)
            .map_err(|e| trk_core::Error::Invalid(format!("serialize verify report: {e}")))?;
        say!("{rendered}");
    } else {
        for problem in &report.problems {
            say!("DAMAGED {problem}");
        }
        let status = if ok { "verified OK".into() } else { format!("FAILED ({} problem(s))", report.problems.len()) };
        say!(
            "{}: mode={} store_id={} objects={}: {} file(s) ({}) — {status}",
            report.backup_dir.display(),
            report.mode,
            report.store_id,
            report.objects_mode.as_str(),
            report.verified_files,
            mib(report.verified_bytes),
        );
    }
    Ok(if ok { ExitCode::SUCCESS } else { ExitCode::FAILURE })
}

pub(crate) async fn run_restore(args: RestoreArgs) -> Result<ExitCode> {
    let cfg = args.store.config()?;
    let opts = RestoreOptions { dry_run: args.dry_run, skip_integrity_check: args.skip_integrity_check };
    let report = restore_backup(&args.dir, &cfg, opts).await?;
    if args.json {
        let rendered = serde_json::to_string_pretty(&report)
            .map_err(|e| trk_core::Error::Invalid(format!("serialize restore report: {e}")))?;
        say!("{rendered}");
    } else {
        let prefix = if report.dry_run { "restore dry-run" } else { "restored" };
        let integrity = if report.integrity_checked {
            format!(
                ", integrity OK ({} segment(s), {} row(s), {} table(s))",
                report.segments_verified, report.rows_verified, report.tables_verified
            )
        } else {
            String::new()
        };
        say!(
            "{prefix} {} -> {} (mode={}, store_id={}): {} file(s) ({}){integrity}",
            report.backup_dir.display(),
            report.target_data.display(),
            report.mode,
            report.store_id,
            report.restored_files,
            mib(report.restored_bytes),
        );
    }
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::{VerifyBackupArgs, format_verify_error_json, run_verify};
    use crate::{Cli, Command, StoreCommand};
    use clap::Parser;
    use std::{path::Path, process::ExitCode};
    use trk_store::Mode;

    #[test]
    fn backup_verify_and_restore_subcommands_parse_cleanly() {
        let cli = Cli::try_parse_from([
            "trk",
            "store",
            "backup",
            "--mode",
            "cluster",
            "--output",
            "/tmp/bkp",
            "--objects",
            "manifest-only",
            "--skip-pg-dump",
            "--dry-run",
            "--json",
        ])
        .unwrap();
        match cli.command {
            Command::Store { what: StoreCommand::Backup(b) } => {
                assert_eq!(b.store.mode, Mode::Cluster);
                assert_eq!(b.output, Path::new("/tmp/bkp"));
                assert_eq!(b.objects.as_deref(), Some("manifest-only"));
                assert!(b.skip_pg_dump && b.dry_run && b.json);
            }
            _ => panic!("expected StoreCommand::Backup"),
        }

        let cli = Cli::try_parse_from(["trk", "store", "verify-backup", "/tmp/bkp", "--json"]).unwrap();
        match cli.command {
            Command::Store { what: StoreCommand::VerifyBackup(v) } => {
                assert_eq!(v.dir, Path::new("/tmp/bkp"));
                assert!(v.json);
            }
            _ => panic!("expected StoreCommand::VerifyBackup"),
        }

        let cli = Cli::try_parse_from([
            "trk",
            "store",
            "restore",
            "/tmp/bkp",
            "--mode",
            "file",
            "--data",
            "/tmp/restored",
            "--dry-run",
            "--skip-integrity-check",
            "--json",
        ])
        .unwrap();
        match cli.command {
            Command::Store { what: StoreCommand::Restore(r) } => {
                assert_eq!(r.dir, Path::new("/tmp/bkp"));
                assert_eq!(r.store.mode, Mode::File);
                assert_eq!(r.store.data.as_deref(), Some(Path::new("/tmp/restored")));
                assert!(r.dry_run && r.skip_integrity_check && r.json);
            }
            _ => panic!("expected StoreCommand::Restore"),
        }
    }

    #[tokio::test]
    async fn verify_backup_json_returns_failure_exit_code_on_corrupt_or_missing_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let code_missing = run_verify(VerifyBackupArgs { dir: dir.path().to_owned(), json: true }).await.unwrap();
        assert_eq!(code_missing, ExitCode::FAILURE);

        std::fs::write(dir.path().join("manifest.json"), b"{not valid json").unwrap();
        let err = trk_store::backup::verify_backup(dir.path()).unwrap_err();
        let json_out = format_verify_error_json(dir.path(), &err).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json_out).unwrap();
        assert_eq!(parsed["ok"], serde_json::Value::Bool(false));
        assert_eq!(parsed["code"], serde_json::Value::String("Corrupt".into()));
        assert!(parsed["error"].as_str().unwrap().contains("manifest.json"));

        let code_corrupt = run_verify(VerifyBackupArgs { dir: dir.path().to_owned(), json: true }).await.unwrap();
        assert_eq!(code_corrupt, ExitCode::FAILURE);
    }
}
