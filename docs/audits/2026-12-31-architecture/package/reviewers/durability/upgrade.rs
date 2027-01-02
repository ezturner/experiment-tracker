// Baseline upgrade checks. Each store is created by the exact release being audited.
use std::{fs, path::Path, sync::Arc};
use tempfile::TempDir;
use trk_core::{
    Error, ProjectId, RunId, RunRecordV4, SchemaOrPlacementSpec, WriterSpec,
    api::CreateRun,
    ingest::{JsonBatch, JsonCounts, MetricRef},
};
use trk_store::{Mode, Store, StoreConfig};

fn dir() -> (TempDir, StoreConfig) {
    let d = tempfile::tempdir_in(Path::new(file!()).parent().unwrap()).unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, d.path()) };
    (d, cfg)
}

async fn existing_batch(cfg: &StoreConfig) -> (Arc<Store>, ProjectId, RunId, JsonBatch, i64) {
    let s = Store::open(cfg.clone()).await.unwrap();
    let p = s.runs.ensure_project("local", "lab").await.unwrap().id;
    let run = RunId(s.create_run(p, CreateRun { name: "base".into(), ..Default::default() }).await.unwrap().run_id);
    let attempt = s.create_attempt(run, Default::default()).await.unwrap().attempt_id;
    let writer =
        s.runs.register_writer(run, &WriterSpec { label: "rank0".into(), ..Default::default() }).await.unwrap().id.0;
    let schema_id = s.runs.register_schema(run, &SchemaOrPlacementSpec::Routing { experts: 384 }).await.unwrap();
    let data = JsonBatch {
        attempt,
        writer,
        seq: 1,
        points: vec![],
        series: vec![],
        fixed_counts: (0..11000)
            .map(|step| JsonCounts {
                step,
                metric: MetricRef::Name("moe/0/counts".into()),
                schema_id,
                time_ms: None,
                placement_id: 0,
                counts: vec![1; 384],
            })
            .collect(),
    };
    let ack = s.append_json(p, run, data.clone()).await.unwrap();
    (s, p, run, data, ack.snapshot)
}

#[tokio::test]
async fn prior_sealed_ack_must_stay_idempotent() {
    let (_d, cfg) = dir();
    let (s, p, run, mut data, revision) = existing_batch(&cfg).await;
    assert!(s.seal(run).await.unwrap() > 0);
    drop(s);
    let s = Store::open(cfg).await.unwrap();
    let ack = s.append_json(p, run, data.clone()).await.unwrap();
    assert!(ack.duplicate);
    assert_eq!(ack.snapshot, revision);
    data.fixed_counts[0].counts[0] += 1;
    let conflict = s.append_json(p, run, data).await;
    eprintln!("Same-key retry duplicate {} revision {}, changed payload {conflict:?}", ack.duplicate, ack.snapshot);
    assert!(matches!(conflict, Err(Error::Conflict(_))));
    assert_eq!(s.metrics.head(run).await.unwrap(), revision);
}

#[tokio::test]
async fn failed_open_must_preserve_both_logs() {
    let (_d, cfg) = dir();
    let (s, _, _, _, _) = existing_batch(&cfg).await;
    let journal = cfg.data.join("catalog/catalog-000001.log");
    let wal = cfg.data.join("wal/000000000001.wal");
    for name in ["before", "middle", "after"] {
        s.runs.ensure_project("local", name).await.unwrap();
    }
    drop(s);
    let mut bytes = fs::read(&journal).unwrap();
    let mid = bytes.windows(6).position(|s| s == b"middle").unwrap();
    bytes[mid] ^= 1;
    fs::write(&journal, &bytes).unwrap();
    let original_wal = fs::read(&wal).unwrap();
    let read_only = Store::open(StoreConfig { read_only: true, ..cfg.clone() }).await.err().unwrap();
    assert!(fs::read(&journal).unwrap() == bytes);
    let restart = Store::open(cfg).await.err().unwrap();
    let now = fs::read(&journal).unwrap();
    eprintln!(
        "Read only {read_only}. Writable {restart}. Journal before/after failed open {} / {} bytes",
        bytes.len(),
        now.len()
    );
    assert!(fs::read(&wal).unwrap() == original_wal);
    assert!(now == bytes, "writable open changed the catalog before reporting failure");
}

async fn rotate(cfg: &StoreConfig, block_log: bool) {
    let s = Store::open(cfg.clone()).await.unwrap();
    let project = s.runs.ensure_project("local", "lab").await.unwrap().id;
    let next_log = cfg.data.join("catalog/catalog-000002.log");
    if block_log {
        fs::create_dir(&next_log).unwrap();
    }
    let mut row = RunRecordV4 { project, name: "base".into(), notes: Some("x".repeat(1 << 20)), ..Default::default() };
    let mut version = None;
    for _ in 0..64 {
        let (id, v) = s.runs.put_run(&row, version).await.unwrap();
        row.id = id;
        version = Some(v);
    }
    drop(s);
    if block_log {
        fs::remove_dir(next_log).unwrap();
    }
    eprintln!("After rotation {}", fs::read_to_string(cfg.data.join("catalog/CURRENT")).unwrap());
}

#[tokio::test]
async fn valid_legacy_snapshot_can_precede_creation_of_next_log() {
    let (_d, cfg) = dir();
    rotate(&cfg, true).await;
    let s = Store::open(StoreConfig { read_only: true, ..cfg }).await.unwrap();
    assert!(s.run("lab", "base").await.is_ok());
}

#[tokio::test]
async fn empty_snapshot_must_not_pass_as_an_empty_store() {
    let (_d, cfg) = dir();
    rotate(&cfg, false).await;
    let snap = cfg.data.join("catalog/catalog-000002.snap");
    let n = fs::metadata(&snap).unwrap().len();
    assert!(n > 0);
    fs::write(&snap, []).unwrap();
    let opened = Store::open(StoreConfig { read_only: true, ..cfg }).await;
    if let Ok(s) = opened {
        eprintln!(
            "Snapshot before damage {n} bytes. Read-only startup succeeded with {} projects",
            s.runs.list_projects().await.unwrap().len()
        );
        assert!(s.run("lab", "base").await.is_ok(), "empty snapshot silently erased all projects from view");
    }
}
