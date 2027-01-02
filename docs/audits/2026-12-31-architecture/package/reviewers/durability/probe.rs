// Run with the review helper in a directory of its own. Every store is disposable.
use arrow_array::{cast::AsArray, types::Float64Type};
use std::{fs, path::Path, process::Command};
use tempfile::TempDir;
use trk_core::{
    MetricSpec, RunId, RunRecordV4, ScalarColumns, WriterSpec,
    api::{CreateRun, QueryKind, QueryRequest},
    frame::Key,
    ingest::MetricRef,
};
use trk_store::{Mode, Store, StoreConfig};

const CURRENT: &str = "catalog/CURRENT";
const JOURNAL: &str = "catalog/catalog-000001.log";
const WAL: &str = "wal/000000000001.wal";

fn fresh() -> (TempDir, StoreConfig) {
    let dir = tempfile::tempdir_in(Path::new(file!()).parent().unwrap()).unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    (dir, cfg)
}

async fn setup(s: &Store, name: &str, count: i64) -> (RunId, Vec<usize>) {
    let p = s.runs.ensure_project("local", name).await.unwrap().id;
    let m = s.runs.intern_metrics(p, &[MetricSpec::scalar("loss")]).await.unwrap()[0].id;
    let run = RunId(s.create_run(p, CreateRun { name: name.into(), ..Default::default() }).await.unwrap().run_id);
    let attempt = s.create_attempt(run, Default::default()).await.unwrap().attempt_id;
    let writer =
        s.runs.register_writer(run, &WriterSpec { label: "rank".into(), ..Default::default() }).await.unwrap().id.0;
    let mut ends = vec![];
    for seq in 1..=count {
        let mut values = ScalarColumns::default();
        values.push(m.0, Some(seq), None, None, seq as f64);
        s.append_columns(p, run, Key { attempt, writer, seq }, values, Default::default()).await.unwrap();
        ends.push(fs::metadata(s.data.join(WAL)).unwrap().len() as usize);
    }
    (run, ends)
}

async fn values(s: &Store, run: RunId) -> Vec<f64> {
    let q = QueryRequest { metrics: vec![MetricRef::Name("loss".into())], ..QueryRequest::new(QueryKind::Scan) };
    s.query(run, &q)
        .await
        .unwrap()
        .1
        .batch
        .column_by_name("value")
        .unwrap()
        .as_primitive::<Float64Type>()
        .values()
        .to_vec()
}

async fn rows(s: &Store, run: RunId) -> usize {
    values(s, run).await.len()
}

fn check(cfg: &StoreConfig) -> bool {
    let out = Command::new(env!("CARGO_BIN_EXE_trk"))
        .env_clear()
        .args(["store", "check", "--mode", "file", "--rounds", "0", "--data"])
        .arg(&cfg.data)
        .output()
        .unwrap();
    for line in [&out.stdout, &out.stderr] {
        if !line.is_empty() {
            eprintln!(
                "store check ({}): {}",
                out.status,
                String::from_utf8_lossy(line).replace(cfg.data.to_str().unwrap(), "<tempdir>").trim()
            );
        }
    }
    out.status.success()
}

#[tokio::test]
async fn missing_current_must_not_reset_identity() {
    let (_dir, cfg) = fresh();
    let s = Store::open(cfg.clone()).await.unwrap();
    let (run, _) = setup(&s, "old", 3).await;
    assert!(s.seal(run).await.unwrap() > 0);
    assert_eq!(rows(&s, run).await, 3);
    drop(s);
    assert!(check(&cfg));
    let log = cfg.data.join(JOURNAL);
    let before = fs::read(&log).unwrap();
    fs::remove_file(cfg.data.join(CURRENT)).unwrap();
    let ok = check(&cfg);
    let opened = Store::open(cfg.clone()).await;
    let after = fs::read(&log).unwrap();
    let mut retained = opened.is_err();
    if let Ok(s) = opened {
        retained = s.project("old").await.is_ok();
        if !retained {
            let (other, _) = setup(&s, "other", 0).await;
            let initial = rows(&s, other).await;
            drop(s);
            let reopened = Store::open(cfg.clone()).await.unwrap();
            eprintln!(
                "Old run ID {}, unrelated run ID {}, unrelated rows before restart {initial}, values after restart {:?}",
                run.0,
                other.0,
                values(&reopened, other).await
            );
        }
    }
    eprintln!("Generation 1 journal before/after open: {} / {} bytes", before.len(), after.len());
    assert!(
        retained && before == after && !ok,
        "An existing store lost its catalog pointer. Stop before reinitializing."
    );
}

fn damage(path: &Path, ends: &[usize], magic: &[u8; 4]) -> Vec<u8> {
    let mut data = fs::read(path).unwrap();
    assert_eq!(ends[2], data.len());
    assert_eq!(&data[ends[0]..ends[0] + 4], magic);
    assert_eq!(&data[ends[1]..ends[1] + 4], magic);
    data[ends[1] - 1] ^= 1; // last payload byte in second frame only
    fs::write(path, &data).unwrap();
    data
}

async fn projects(cfg: &StoreConfig) -> Vec<usize> {
    let s = Store::open(cfg.clone()).await.unwrap();
    let mut ends = vec![];
    for name in ["one", "two", "three"] {
        s.runs.ensure_project("local", name).await.unwrap();
        ends.push(fs::metadata(cfg.data.join(JOURNAL)).unwrap().len() as usize);
    }
    ends
}

#[tokio::test]
async fn interrupted_final_commit_can_be_discarded() {
    let (_dir, cfg) = fresh();
    let ends = projects(&cfg).await;
    let log = cfg.data.join(JOURNAL);
    fs::OpenOptions::new().write(true).open(&log).unwrap().set_len(ends[2] as u64 - 3).unwrap();
    let s = Store::open(cfg.clone()).await.unwrap();
    assert!(s.project("two").await.is_ok() && s.project("three").await.is_err());
    assert_eq!(fs::metadata(log).unwrap().len(), ends[1] as u64);
}

#[tokio::test]
async fn damaged_interior_commit_must_fail_closed() {
    let (_dir, cfg) = fresh();
    let ends = projects(&cfg).await;
    let log = cfg.data.join(JOURNAL);
    let before = damage(&log, &ends, b"TRKC");
    let opened = Store::open(cfg.clone()).await;
    let after = fs::read(&log).unwrap();
    if let Ok(s) = &opened {
        eprintln!(
            "Journal ends {ends:?}, now {} bytes. First/third project visible {}/{}",
            after.len(),
            s.project("one").await.is_ok(),
            s.project("three").await.is_ok()
        );
    }
    assert!(opened.is_err() && before == after, "Preserve later commits on a CRC failure");
}

async fn damaged_wal(older: bool) {
    let (_dir, cfg) = fresh();
    let s = Store::open(cfg.clone()).await.unwrap();
    let (run, ends) = setup(&s, "test", 3).await;
    assert_eq!(rows(&s, run).await, 3);
    drop(s);
    if older {
        drop(Store::open(cfg.clone()).await.unwrap());
    }
    let log = cfg.data.join(WAL);
    let before = damage(&log, &ends, b"TRKW");
    let opened = Store::open(cfg.clone()).await;
    let after = fs::read(&log).unwrap();
    if let Ok(s) = &opened {
        eprintln!(
            "WAL ends {ends:?}, now {} bytes, sidelined {} bytes. Visible rows {}/3",
            after.len(),
            fs::read(log.with_extension("torn")).unwrap_or_default().len(),
            rows(s, run).await
        );
    }
    assert!(opened.is_err() && before == after, "A later intact WAL record follows a damaged frame");
}
#[tokio::test]
async fn older_wal_rejects_interior_damage() {
    damaged_wal(true).await;
}
#[tokio::test]
async fn latest_wal_must_reject_interior_damage() {
    damaged_wal(false).await;
}

#[tokio::test]
async fn rotation_must_preserve_acks_when_retries_fail() {
    let (_dir, cfg) = fresh();
    let s = Store::open(cfg.clone()).await.unwrap();
    let project = s.runs.ensure_project("local", "base").await.unwrap().id;
    let blocked_log = cfg.data.join("catalog/catalog-000002.log");
    let blocked_tmp = blocked_log.with_extension("tmp");
    fs::create_dir(&blocked_log).unwrap();
    let mut row =
        RunRecordV4 { project, name: "pressure".into(), notes: Some("x".repeat(1 << 20)), ..Default::default() };
    let mut version = None;
    for _ in 0..64 {
        let (id, v) = s.runs.put_run(&row, version).await.unwrap();
        row.id = id;
        version = Some(v);
    }
    let pointer = fs::read_to_string(cfg.data.join(CURRENT)).unwrap();
    let log = cfg.data.join(JOURNAL);
    let length = || fs::metadata(&log).map(|m| m.len()).unwrap_or_default();
    let n = length();
    let retry = s.runs.ensure_project("local", "retry").await.is_ok();
    let m = length();
    fs::create_dir(&blocked_tmp).unwrap();
    let later = s.runs.ensure_project("local", "later").await.is_ok();
    let k = length();
    drop(s);
    fs::remove_dir(&blocked_log).unwrap();
    fs::remove_dir(&blocked_tmp).unwrap();
    let reopened = Store::open(cfg).await.unwrap();
    let visible = [reopened.project("retry").await.is_ok(), reopened.project("later").await.is_ok()];
    eprintln!(
        "CURRENT after rotation {pointer}, old journal lengths {n} -> {m} -> {k}, acked {:?}, visible {visible:?}",
        [retry, later]
    );
    assert!((!retry || visible[0]) && (!later || visible[1]), "A successful commit must survive rotation and restart");
}

#[tokio::test]
async fn malformed_current_is_refused_without_truncation() {
    let (_dir, cfg) = fresh();
    projects(&cfg).await;
    let log = cfg.data.join(JOURNAL);
    let before = fs::read(&log).unwrap();
    fs::write(cfg.data.join(CURRENT), b"{").unwrap();
    assert!(matches!(Store::open(cfg).await, Err(trk_core::Error::Corrupt(_))));
    assert_eq!(before, fs::read(&log).unwrap());
}

#[tokio::test]
async fn writable_catalog_must_retain_lock_or_refuse_stale_write() {
    let (_dir, cfg) = fresh();
    let first = Store::open(cfg.clone()).await.unwrap();
    assert!(matches!(Store::open(cfg.clone()).await, Err(trk_core::Error::Conflict(_))));
    let held = first.runs.clone();
    drop(first);
    let second = match Store::open(cfg.clone()).await {
        Err(trk_core::Error::Conflict(_)) => return,
        opened => opened.unwrap(),
    };
    let x = second.runs.ensure_project("local", "one").await.unwrap();
    let Ok(y) = held.ensure_project("local", "two").await else { return };
    drop(held);
    drop(second);
    let reopened = Store::open(cfg).await.unwrap();
    let [a, b] = [reopened.project("one").await.unwrap(), reopened.project("two").await.unwrap()];
    eprintln!("Assigned IDs {}, {}, after restart one -> {}, two -> {}", x.id.0, y.id.0, a.slug, b.slug);
    assert!(
        x.id != y.id && a.slug == "one" && b.slug == "two",
        "a retained writable handle allocated the same project ID as a second writer"
    );
}

mod http;
