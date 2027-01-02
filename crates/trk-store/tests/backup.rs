//! Integration tests for `trk_store::backup`: round-trip backup/verify/restore across `file`,
//! `sqlite` (both writable and `chmod 0555` read-only source directories), optional `cluster`/`local`,
//! bit-flip corruption detection, path-traversal & symlink refusal, non-empty destination refusal,
//! `--dry-run` safety, and cross-mode mismatch refusal.

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use bytes::Bytes;
use std::path::{Path, PathBuf};
use trk_core::{
    AttemptSpec, Counts, Error, FixedCountsBatch, FixedCountsSeries, MetricSpec, NULL, RunId, ScalarColumns,
    SchemaOrPlacementSpec, WriterSpec,
    api::{CreateRun, QueryKind, QueryRequest},
    console::{ConsoleChunkUpload, ConsoleLogQuery, ConsoleStream},
    frame::Key,
    ingest::MetricRef,
};
use trk_store::{
    Mode, Store, StoreConfig,
    backup::{
        BACKUP_FORMAT_VERSION, BackupManifest, BackupOptions, EntryKind, MANIFEST_FILE, ObjectsMode, RestoreOptions,
        backup_store, restore_backup, validate_rel_path, verify_backup,
    },
    check,
    testing::PgSchema,
};

struct ExpectedStoreData {
    store_id: String,
    run_id: RunId,
    blob_blake3: String,
    blob_payload: Vec<u8>,
}

/// Populates a store with sealed scalar segments, `.trkp` pyramid sidecars, MoE fixed-counts,
/// unsealed WAL tail points, a content-addressed blob, a compressed console log chunk, and a run file.
async fn populate_rich_store(cfg: &StoreConfig) -> ExpectedStoreData {
    let store = Store::open(cfg.clone()).await.unwrap();
    let store_id = store.store_id.clone();
    let proj = store.runs.ensure_project("local", "dr-suite").await.unwrap();
    let defs = store
        .runs
        .intern_metrics(proj.id, &[MetricSpec::scalar("train/loss"), MetricSpec::fixed_counts("moe/0/expert_counts")])
        .await
        .unwrap();
    let loss_id = defs[0].id.0;
    let moe_id = defs[1].id.0;

    let created =
        store.create_run(proj.id, CreateRun { name: "hero-run".into(), ..CreateRun::default() }).await.unwrap();
    let run = RunId(created.run_id);
    let writer = store
        .runs
        .register_writer(run, &WriterSpec { label: "rank0".into(), rank: Some(0), ..WriterSpec::default() })
        .await
        .unwrap();
    store.runs.register_schema(run, &SchemaOrPlacementSpec::Routing { experts: 4 }).await.unwrap();
    let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;

    // Log 1,500 steps and seal so both `.parquet` segment and `.trkp` dyadic pyramid sidecar are written.
    let mut scalars = ScalarColumns::default();
    let mut steps_vec = Vec::with_capacity(1500);
    let mut raw_counts = Vec::with_capacity(1500 * 4);
    for step in 0..1500i64 {
        scalars.push(loss_id, Some(step), Some(1_700_000_000_000 + step * 100), None, 10.0 / (step as f64 + 1.0));
        steps_vec.push(step);
        raw_counts.extend_from_slice(&[step as u32 + 1, 2, 3, 4]);
    }
    let counts = FixedCountsBatch {
        series: vec![FixedCountsSeries {
            metric: moe_id,
            schema_id: 1,
            placement_id: 0,
            width: 4,
            times_ms: vec![NULL; steps_vec.len()],
            steps: steps_vec,
            counts: Counts::U32(raw_counts),
        }],
    };
    store.append_columns(proj.id, run, Key { attempt, writer: writer.id.0, seq: 1 }, scalars, counts).await.unwrap();
    store.seal(run).await.unwrap();

    // Append an unsealed WAL tail batch (steps 1500..1510) that must also survive backup & restore.
    let mut tail_scalars = ScalarColumns::default();
    for step in 1500..1510i64 {
        tail_scalars.push(loss_id, Some(step), Some(1_700_001_000_000 + step * 100), None, 42.5 + step as f64);
    }
    store
        .append_columns(
            proj.id,
            run,
            Key { attempt, writer: writer.id.0, seq: 2 },
            tail_scalars,
            FixedCountsBatch::default(),
        )
        .await
        .unwrap();

    // Store a content-addressed blob, a compressed console chunk, and an uploaded run file.
    let blob_payload = b"checkpoint-metadata-v1: exact digest verification payload".to_vec();
    let blob_rec =
        store.put_blob_direct(&proj.org, Bytes::from(blob_payload.clone()), Some("text/plain".into())).await.unwrap();

    store
        .put_console_chunk(
            run,
            ConsoleChunkUpload {
                attempt: Some(attempt),
                writer: Some(writer.id.0),
                writer_label: Some("rank0".into()),
                stream: ConsoleStream::Stdout,
                chunk_seq: 0,
                time_ms: Some(1_700_000_050_000),
                lines: vec!["step 0: loss=10.0".into(), "step 1499: sealed segment ok".into()],
            },
        )
        .await
        .unwrap();
    store.save_file(run, "config/train.yaml", Bytes::from_static(b"lr: 0.0003\nbatch_size: 2048\n")).await.unwrap();

    if cfg.mode == Mode::Cluster {
        // Cluster mode buffers unsealed tail in `trk_wal` in PostgreSQL; drop background handles cleanly.
        drop(store);
    } else {
        // Drop without `store.close()` so the unsealed WAL tail (`1500..1510`) stays in `wal/` on disk!
        drop(store);
    }

    ExpectedStoreData { store_id, run_id: run, blob_blake3: blob_rec.blake3, blob_payload }
}

async fn assert_restored_store_exact(cfg: &StoreConfig, expected: &ExpectedStoreData) {
    let store = Store::open(StoreConfig { read_only: true, background: false, ..cfg.clone() }).await.unwrap();
    assert_eq!(store.store_id, expected.store_id);

    let integrity = check::integrity(&store).await.unwrap();
    assert!(integrity.problems.is_empty(), "integrity problems: {:?}", integrity.problems);
    assert!(integrity.segments >= 2, "expected scalar + fixed_counts segments, got {}", integrity.segments);

    let proj = store.project("dr-suite").await.unwrap();
    let run_rec = store.run("dr-suite", "hero-run").await.unwrap();
    assert_eq!(run_rec.id, expected.run_id);

    // Query full scan across both sealed segments (0..1500) and replayed unsealed WAL (1500..1510).
    let mut q = QueryRequest::new(QueryKind::Scan);
    q.metrics = vec![MetricRef::Name("train/loss".into())];
    let (_, answer) = store.query(expected.run_id, &q).await.unwrap();
    assert_eq!(answer.batch.num_rows(), 1510, "all 1500 sealed + 10 unsealed WAL points must be restored");
    let values = answer.batch.column_by_name("value").unwrap().as_primitive::<Float64Type>();
    assert!((values.value(0) - 10.0).abs() < 1e-12);
    assert!((values.value(1509) - (42.5 + 1509.0)).abs() < 1e-12);

    // Verify MoE routing counts query.
    let mut rq = QueryRequest::new(QueryKind::RoutingSum);
    rq.metrics = vec![MetricRef::Name("moe/0/expert_counts".into())];
    let (_, routing_ans) = store.query(expected.run_id, &rq).await.unwrap();
    assert!(routing_ans.batch.num_rows() > 0);

    // Verify content-addressed blob, console log chunk, and run file.
    let (_, got_blob) = store.get_blob(&proj, &expected.blob_blake3).await.unwrap();
    assert_eq!(&got_blob[..], &expected.blob_payload[..]);

    let logs = store.console_logs(expected.run_id, &ConsoleLogQuery::default()).await.unwrap();
    assert_eq!(logs.lines.len(), 2);
    assert_eq!(logs.lines[0].text, "step 0: loss=10.0");
    assert_eq!(logs.lines[1].text, "step 1499: sealed segment ok");

    let train_yaml = store.read_file(expected.run_id, "config/train.yaml").await.unwrap();
    assert_eq!(&train_yaml[..], b"lr: 0.0003\nbatch_size: 2048\n");
}

fn snapshot_tree(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    if !dir.exists() {
        return vec![];
    }
    let mut out = vec![];
    let mut stack = vec![dir.to_owned()];
    while let Some(cur) = stack.pop() {
        for entry in std::fs::read_dir(&cur).unwrap() {
            let p = entry.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else {
                out.push((p.strip_prefix(dir).unwrap().to_owned(), std::fs::read(&p).unwrap()));
            }
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_mode_round_trip_backup_verify_and_restore() {
    let src_dir = tempfile::tempdir().unwrap();
    let src_cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, src_dir.path()) };
    let expected = populate_rich_store(&src_cfg).await;

    let bkp_parent = tempfile::tempdir().unwrap();
    let bkp_dir = bkp_parent.path().join("file-backup");
    let bkp = backup_store(&src_cfg, BackupOptions::new(&bkp_dir)).await.unwrap();
    assert_eq!(bkp.manifest.format_version, BACKUP_FORMAT_VERSION);
    assert_eq!(bkp.manifest.mode, "file");
    assert_eq!(bkp.manifest.store_id, expected.store_id);
    assert_eq!(bkp.manifest.objects_mode, ObjectsMode::Embedded);
    assert!(bkp.manifest.entries.iter().any(|e| e.kind == EntryKind::Catalog && e.path == "catalog/CURRENT"));
    assert!(bkp.manifest.entries.iter().any(|e| e.kind == EntryKind::Segment));
    assert!(bkp.manifest.entries.iter().any(|e| e.kind == EntryKind::Sidecar));
    assert!(bkp.manifest.entries.iter().any(|e| e.kind == EntryKind::Wal));
    assert!(bkp.manifest.entries.iter().any(|e| e.kind == EntryKind::Blob));
    assert!(bkp.manifest.entries.iter().any(|e| e.kind == EntryKind::Log));
    assert!(bkp.manifest.entries.iter().any(|e| e.kind == EntryKind::File));

    let verified = verify_backup(&bkp_dir).unwrap();
    assert!(verified.is_ok(), "verify problems: {:?}", verified.problems);
    assert_eq!(verified.verified_files, bkp.manifest.entries.len());

    // Restore into a brand-new non-existent target path (atomic sibling staging + rename).
    let dst_parent = tempfile::tempdir().unwrap();
    let dst_path = dst_parent.path().join("restored-file-store");
    let dst_cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, &dst_path) };
    let restored = restore_backup(&bkp_dir, &dst_cfg, RestoreOptions::default()).await.unwrap();
    assert!(restored.integrity_checked);
    assert!(restored.segments_verified >= 2);
    assert_restored_store_exact(&dst_cfg, &expected).await;

    // Also test restoring into a pre-existing empty directory (e.g. mounted Kubernetes PVC).
    let empty_mount = tempfile::tempdir().unwrap();
    let mount_cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, empty_mount.path()) };
    let restored_mount = restore_backup(&bkp_dir, &mount_cfg, RestoreOptions::default()).await.unwrap();
    assert!(restored_mount.integrity_checked);
    assert_restored_store_exact(&mount_cfg, &expected).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_mode_round_trip_writable_and_chmod_0555_readonly_source() {
    use std::os::unix::fs::PermissionsExt;

    let src_dir = tempfile::tempdir().unwrap();
    let src_cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::Sqlite, src_dir.path()) };
    let expected = populate_rich_store(&src_cfg).await;

    // 1. Writable source directory -> direct `VACUUM INTO` clean single-file `catalog.db`.
    let bkp_writable_root = tempfile::tempdir().unwrap();
    let bkp_writable = bkp_writable_root.path().join("sqlite-writable-bkp");
    let rep_w = backup_store(&src_cfg, BackupOptions::new(&bkp_writable)).await.unwrap();
    assert_eq!(rep_w.manifest.mode, "sqlite");
    assert!(rep_w.manifest.entries.iter().any(|e| e.path == "catalog.db" && e.kind == EntryKind::Catalog));
    assert!(!bkp_writable.join("catalog.db-wal").exists());
    assert!(!bkp_writable.join("catalog.db-shm").exists());
    assert!(verify_backup(&bkp_writable).unwrap().is_ok());

    let dst_w_root = tempfile::tempdir().unwrap();
    let dst_w_cfg =
        StoreConfig { background: false, ..StoreConfig::new(Mode::Sqlite, dst_w_root.path().join("restored-w")) };
    let res_w = restore_backup(&bkp_writable, &dst_w_cfg, RestoreOptions::default()).await.unwrap();
    assert!(res_w.integrity_checked);
    assert_restored_store_exact(&dst_w_cfg, &expected).await;

    // 2. Read-only `chmod 0555` source directory (simulating K8s `readOnly: true` PVC mount!).
    // Remove `-shm` if present so direct SQLite WAL open cannot create `-shm` in `src_dir`,
    // exercising the zero-write `TMPDIR` copy + `VACUUM INTO` snapshot path!
    let _ = std::fs::remove_file(src_dir.path().join("catalog.db-shm"));
    let before_entries: Vec<_> = std::fs::read_dir(src_dir.path()).unwrap().map(|e| e.unwrap().file_name()).collect();
    std::fs::set_permissions(src_dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();

    struct RestorePerms<'a>(&'a Path);
    impl Drop for RestorePerms<'_> {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(self.0, std::fs::Permissions::from_mode(0o755));
        }
    }
    let _perm_guard = RestorePerms(src_dir.path());

    let bkp_ro_root = tempfile::tempdir().unwrap();
    let bkp_ro = bkp_ro_root.path().join("sqlite-readonly-bkp");
    let rep_ro = backup_store(&src_cfg, BackupOptions::new(&bkp_ro)).await.unwrap();
    let after_entries: Vec<_> = std::fs::read_dir(src_dir.path()).unwrap().map(|e| e.unwrap().file_name()).collect();
    assert_eq!(before_entries.len(), after_entries.len(), "read-only source directory must receive zero new files");
    assert_eq!(rep_ro.manifest.store_id, expected.store_id);
    assert!(verify_backup(&bkp_ro).unwrap().is_ok());

    let dst_ro_root = tempfile::tempdir().unwrap();
    let dst_ro_cfg =
        StoreConfig { background: false, ..StoreConfig::new(Mode::Sqlite, dst_ro_root.path().join("restored-ro")) };
    let res_ro = restore_backup(&bkp_ro, &dst_ro_cfg, RestoreOptions::default()).await.unwrap();
    assert!(res_ro.integrity_checked);
    assert_restored_store_exact(&dst_ro_cfg, &expected).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bit_flip_corruption_detected_by_verify_and_refused_by_restore() {
    let src_dir = tempfile::tempdir().unwrap();
    let src_cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, src_dir.path()) };
    let _ = populate_rich_store(&src_cfg).await;

    let bkp_root = tempfile::tempdir().unwrap();
    let bkp_dir = bkp_root.path().join("corrupt-test");
    let bkp = backup_store(&src_cfg, BackupOptions::new(&bkp_dir)).await.unwrap();
    let seg_entry = bkp.manifest.entries.iter().find(|e| e.kind == EntryKind::Segment).unwrap();

    // Flip 1 bit in the middle of the backed-up Parquet segment.
    let seg_path = bkp_dir.join(&seg_entry.path);
    let mut bytes = std::fs::read(&seg_path).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0x01;
    std::fs::write(&seg_path, &bytes).unwrap();

    let v = verify_backup(&bkp_dir).unwrap();
    assert!(!v.is_ok(), "verify_backup must fail on 1-bit flip");
    assert_eq!(v.corrupt, vec![seg_entry.path.clone()]);

    // `restore_backup` must refuse before creating or touching target directory.
    let dst_root = tempfile::tempdir().unwrap();
    let dst_path = dst_root.path().join("must-stay-absent");
    let dst_cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, &dst_path) };
    let err = restore_backup(&bkp_dir, &dst_cfg, RestoreOptions::default()).await.unwrap_err();
    assert!(matches!(err, Error::Corrupt(_)), "expected Error::Corrupt, got {err:?}");
    assert!(!dst_path.exists(), "failed restore must not create target directory");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn path_traversal_and_symlink_entries_rejected_by_verify_and_restore() {
    assert!(validate_rel_path("../escape").is_err());
    assert!(validate_rel_path("/etc/passwd").is_err());
    assert!(validate_rel_path("segments/../../escape").is_err());

    let src_dir = tempfile::tempdir().unwrap();
    let src_cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, src_dir.path()) };
    let _ = populate_rich_store(&src_cfg).await;

    // 1. Tamper `manifest.json` with a `../escape` path traversal entry.
    let bkp_root = tempfile::tempdir().unwrap();
    let outside_secret = bkp_root.path().join("escape");
    std::fs::write(&outside_secret, b"outside-file").unwrap();
    let bkp_dir = bkp_root.path().join("traversal-bkp");
    let bkp = backup_store(&src_cfg, BackupOptions::new(&bkp_dir)).await.unwrap();

    let mut tampered: BackupManifest = bkp.manifest.clone();
    tampered.entries.push(trk_store::backup::BackupEntry {
        path: "../escape".into(),
        bytes: 12,
        blake3: blake3::hash(b"outside-file").to_hex().to_string(),
        kind: EntryKind::File,
    });
    std::fs::write(bkp_dir.join(MANIFEST_FILE), serde_json::to_vec_pretty(&tampered).unwrap()).unwrap();

    let v_trav = verify_backup(&bkp_dir).unwrap();
    assert!(!v_trav.is_ok());
    assert_eq!(v_trav.invalid_paths, vec!["../escape".to_owned()]);

    let dst_root = tempfile::tempdir().unwrap();
    let dst_cfg =
        StoreConfig { background: false, ..StoreConfig::new(Mode::File, dst_root.path().join("target-trav")) };
    assert!(matches!(restore_backup(&bkp_dir, &dst_cfg, RestoreOptions::default()).await, Err(Error::Corrupt(_))));
    assert!(!dst_cfg.data.exists());

    // 2. Replace a legitimate entry inside `backup_dir` with a symlink AND add a symlink entry.
    #[cfg(unix)]
    {
        let bkp_sym_dir = bkp_root.path().join("symlink-bkp");
        let bkp2 = backup_store(&src_cfg, BackupOptions::new(&bkp_sym_dir)).await.unwrap();
        let file_entry = bkp2.manifest.entries.iter().find(|e| e.kind == EntryKind::File).unwrap();
        let victim = bkp_sym_dir.join(&file_entry.path);
        std::fs::remove_file(&victim).unwrap();
        std::os::unix::fs::symlink(&outside_secret, &victim).unwrap();

        let v_sym = verify_backup(&bkp_sym_dir).unwrap();
        assert!(!v_sym.is_ok());
        assert_eq!(v_sym.symlinks, vec![file_entry.path.clone()]);

        let dst_sym_cfg =
            StoreConfig { background: false, ..StoreConfig::new(Mode::File, dst_root.path().join("target-sym")) };
        assert!(matches!(
            restore_backup(&bkp_sym_dir, &dst_sym_cfg, RestoreOptions::default()).await,
            Err(Error::Corrupt(_))
        ));
        assert!(!dst_sym_cfg.data.exists());

        // Also verify `backup_store` refuses a symlink planted inside the source store!
        std::os::unix::fs::symlink(&outside_secret, src_dir.path().join("files/evil_link")).unwrap();
        let bkp_from_sym_src = bkp_root.path().join("from-sym-src");
        assert!(backup_store(&src_cfg, BackupOptions::new(&bkp_from_sym_src)).await.is_err());
        assert!(!bkp_from_sym_src.exists(), "RAII guard must remove failed backup directory");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_empty_destination_refusal_dry_run_untouched_and_mode_mismatch() {
    let src_dir = tempfile::tempdir().unwrap();
    let src_cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, src_dir.path()) };
    let _ = populate_rich_store(&src_cfg).await;

    // 1. Non-empty backup destination directory is refused and existing file stays untouched.
    let nonempty_bkp = tempfile::tempdir().unwrap();
    std::fs::write(nonempty_bkp.path().join("keep.txt"), b"precious").unwrap();
    let before_nonempty_bkp = snapshot_tree(nonempty_bkp.path());
    let err = backup_store(&src_cfg, BackupOptions::new(nonempty_bkp.path())).await.unwrap_err();
    assert!(matches!(err, Error::Conflict(_)), "expected Conflict, got {err:?}");
    assert_eq!(snapshot_tree(nonempty_bkp.path()), before_nonempty_bkp);

    // 2. Backup `--dry-run` computes full inventory and leaves non-existent output path uncreated.
    let dry_root = tempfile::tempdir().unwrap();
    let dry_out = dry_root.path().join("dry-backup-out");
    let dry_rep = backup_store(
        &src_cfg,
        BackupOptions { output: dry_out.clone(), objects_mode: None, skip_pg_dump: false, dry_run: true },
    )
    .await
    .unwrap();
    assert!(dry_rep.dry_run);
    assert!(dry_rep.total_files > 0);
    assert!(!dry_out.exists(), "backup --dry-run must not create output directory");

    // Create a real backup for restore safety checks.
    let bkp_dir = dry_root.path().join("real-backup");
    backup_store(&src_cfg, BackupOptions::new(&bkp_dir)).await.unwrap();

    // 3. Non-empty restore target directory is refused (both normal and `--dry-run`) and untouched.
    let nonempty_target = tempfile::tempdir().unwrap();
    std::fs::write(nonempty_target.path().join("existing.dat"), b"do-not-clobber").unwrap();
    let before_target = snapshot_tree(nonempty_target.path());
    let nonempty_cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, nonempty_target.path()) };
    for dry_run in [false, true] {
        let err = restore_backup(&bkp_dir, &nonempty_cfg, RestoreOptions { dry_run, skip_integrity_check: false })
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Conflict(_)), "dry_run={dry_run}: expected Conflict, got {err:?}");
        assert_eq!(snapshot_tree(nonempty_target.path()), before_target);
    }

    // 4. Restore `--dry-run` against a clean target path verifies everything and touches nothing.
    let clean_target = dry_root.path().join("clean-dry-target");
    let clean_cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, &clean_target) };
    let dry_restore =
        restore_backup(&bkp_dir, &clean_cfg, RestoreOptions { dry_run: true, skip_integrity_check: false })
            .await
            .unwrap();
    assert!(dry_restore.dry_run);
    assert!(!clean_target.exists(), "restore --dry-run must leave target completely uncreated");

    // 5. Cross-mode restore mismatch is refused with guidance toward `trk store copy`.
    let mismatch_target = dry_root.path().join("mismatch-target");
    let mismatch_cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::Local, &mismatch_target) };
    let err = restore_backup(&bkp_dir, &mismatch_cfg, RestoreOptions::default()).await.unwrap_err();
    assert!(matches!(err, Error::Conflict(ref m) if m.contains("trk store copy")), "got {err:?}");
    assert!(!mismatch_target.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cluster_manifest_only_and_download_inventory_when_services_reachable() {
    let Some(pg) = PgSchema::cluster("backup_cluster").await else { return };
    let node_dir = tempfile::tempdir().unwrap();
    let cfg = pg.node(node_dir.path());
    let expected = populate_rich_store(&cfg).await;

    let bkp_root = tempfile::tempdir().unwrap();

    // 1. `--objects manifest-only --skip-pg-dump`: zero S3 egress, records LSN + catalog_seq + inventory,
    // and never leaks S3 credentials into `manifest.json`.
    let mf_dir = bkp_root.path().join("cluster-manifest-only");
    let mf_rep = backup_store(
        &cfg,
        BackupOptions {
            output: mf_dir.clone(),
            objects_mode: Some(ObjectsMode::ManifestOnly),
            skip_pg_dump: true,
            dry_run: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(mf_rep.manifest.mode, "cluster");
    assert_eq!(mf_rep.manifest.store_id, expected.store_id);
    assert!(mf_rep.manifest.catalog_seq.is_some());
    assert!(mf_rep.manifest.wal_lsn.is_some());
    assert!(mf_rep.manifest.pg_dump.is_none());
    assert!(mf_rep.manifest.entries.iter().any(|e| e.kind == EntryKind::Segment));
    assert!(mf_rep.manifest.entries.iter().any(|e| e.kind == EntryKind::Sidecar));
    assert!(mf_rep.manifest.entries.iter().any(|e| e.kind == EntryKind::Blob));
    assert!(mf_rep.manifest.entries.iter().any(|e| e.kind == EntryKind::Log));
    assert!(mf_rep.manifest.entries.iter().any(|e| e.kind == EntryKind::File));
    let raw_json = std::fs::read_to_string(mf_dir.join(MANIFEST_FILE)).unwrap();
    assert!(!raw_json.contains(&cfg.s3.secret_key), "manifest.json must never contain S3 secret_key");
    assert!(!raw_json.contains(&cfg.s3.access_key), "manifest.json must never contain S3 access_key");
    assert!(verify_backup(&mf_dir).unwrap().is_ok());

    // 2. `--objects download --skip-pg-dump`: streams every object to `<dest>/objects/<path>` with BLAKE3.
    let dl_dir = bkp_root.path().join("cluster-download");
    let dl_rep = backup_store(
        &cfg,
        BackupOptions {
            output: dl_dir.clone(),
            objects_mode: Some(ObjectsMode::Download),
            skip_pg_dump: true,
            dry_run: false,
        },
    )
    .await
    .unwrap();
    let v_dl = verify_backup(&dl_dir).unwrap();
    assert!(v_dl.is_ok(), "verify download problems: {:?}", v_dl.problems);
    assert_eq!(v_dl.verified_files, dl_rep.manifest.entries.len());

    pg.close_cluster(node_dir.path()).await;
}
