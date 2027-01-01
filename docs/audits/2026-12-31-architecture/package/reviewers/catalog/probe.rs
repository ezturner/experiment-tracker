use arrow_array::{cast::AsArray, types::Float64Type};
use std::{path::Path, process::Command, sync::Arc};
use tempfile::TempDir;
use trk_core::{
    AttemptSpec, FixedCountsBatch, MetricSpec, RunId, ScalarColumns, WriterSpec,
    api::{CreateRun, QueryKind, QueryRequest},
    frame::Key,
    ingest::MetricRef,
};
use trk_store::{Mode, Store, StoreConfig};

fn fresh() -> TempDir {
    tempfile::tempdir_in(Path::new(file!()).parent().unwrap()).unwrap()
}

async fn open(dir: &TempDir) -> Arc<Store> {
    Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await.unwrap()
}

async fn training_run(store: &Store, name: &str, group: &str) -> (RunId, Key) {
    let project = store.runs.ensure_project("local", "east").await.unwrap().id;
    let new = CreateRun {
        name: name.into(),
        group: Some(group.into()),
        notes: Some("Recorded from training".into()),
        ..Default::default()
    };
    let run = RunId(store.create_run(project, new).await.unwrap().run_id);
    let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
    let spec = WriterSpec { label: "worker".into(), ..Default::default() };
    let writer = store.runs.register_writer(run, &spec).await.unwrap().id.0;
    (run, Key { attempt, writer, seq: 1 })
}

async fn append(store: &Store, run: RunId, key: Key, range: std::ops::Range<i64>, value: f64) -> i64 {
    let project = store.project("east").await.unwrap().id;
    let metric = store.runs.intern_metrics(project, &[MetricSpec::scalar("loss")]).await.unwrap()[0].id;
    let mut columns = ScalarColumns::default();
    for step in range {
        columns.push(metric.0, Some(step), None, None, value);
    }
    store.append_columns(project, run, key, columns, FixedCountsBatch::default()).await.unwrap().snapshot
}

async fn values(store: &Store, run: RunId, snapshot: Option<i64>) -> Vec<f64> {
    let q =
        QueryRequest { metrics: vec![MetricRef::Name("loss".into())], snapshot, ..QueryRequest::new(QueryKind::Scan) };

    store
        .query(run, &q)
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

async fn rows(store: &Store, run: RunId, snapshot: Option<i64>) -> usize {
    values(store, run, snapshot).await.len()
}

async fn protects_run(group: &str) {
    let dir = fresh();
    let name = "lr-sweep-00008";
    let (id, path) = {
        let store = open(&dir).await;
        let (id, key) = training_run(&store, name, group).await;
        append(&store, id, key, 0..3, 0.25).await;
        store.close().await.unwrap();
        assert_eq!(rows(&store, id, None).await, 3);
        let part = store.runs.list_parts(id).await.unwrap().remove(0);
        (id, dir.path().join(part.path))
    };
    assert!(path.is_file());
    let result = Command::new(env!("CARGO_BIN_EXE_trk"))
        .args(["bench", "seed-marin", "--mode", "file", "--runs", "0", "--steps", "4096", "--data"])
        .arg(dir.path())
        .env_clear()
        .env("RAYON_NUM_THREADS", "2")
        .env("TOKIO_WORKER_THREADS", "2")
        .output()
        .unwrap();
    let store = open(&dir).await;
    let found = store.run("east", name).await.ok().map(|r| r.id);
    let originals = (found == Some(id), store.runs.get_run_by_id(id).await.is_ok(), path.is_file());
    eprintln!(
        "group={group} exit={:?} original(name,id,file)={originals:?}\n{}{}",
        result.status.code(),
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!((result.status.success(), originals), (false, (true, true, true)));
    assert_eq!(rows(&store, id, None).await, 3);
}

#[tokio::test]
async fn protects_generated_looking_name_in_other_group() {
    protects_run("my-study").await;
}

#[tokio::test]
async fn protects_genuine_sweep() {
    protects_run("lr-sweep").await;
}

async fn fork(store: &Store, source: &str, name: &str, step: i64, pin: Option<i64>) -> RunId {
    let project = store.project("east").await.unwrap().id;
    let spec = trk_core::api::ForkSpec { parent_run: source.into(), fork_step_inclusive: step, pinned_snapshot: pin };
    let new = CreateRun { name: name.into(), history_parent: Some(spec), ..Default::default() };
    RunId(store.create_run(project, new).await.unwrap().run_id)
}

#[tokio::test]
async fn pinned_implicit_resume_survives_first_sample_and_reopen() {
    let dir = fresh();
    let store = open(&dir).await;
    let (parent, key) = training_run(&store, "parent", "training").await;
    append(&store, parent, key, 0..100, 1.).await;
    let b = store.create_attempt(parent, AttemptSpec::default()).await.unwrap();
    let child = fork(&store, "parent", "child", 99, None).await;
    let observed = async |s: &Store| (rows(s, parent, Some(b.snapshot)).await, rows(s, child, None).await);
    assert_eq!(observed(&store).await, (100, 100));
    append(&store, parent, Key { attempt: b.attempt_id, ..key }, 50..51, 9.).await;
    assert_eq!(rows(&store, parent, None).await, 51);
    let live = observed(&store).await;
    store.close().await.unwrap();
    drop(store);
    let store = open(&dir).await;
    let reopened = observed(&store).await;
    eprintln!("(historical parent, child) rows after first new sample {live:?}, after reopen {reopened:?}");
    assert_eq!([live, reopened], [(100, 100); 2]);
}

#[tokio::test]
async fn nested_fork_respects_the_earliest_cut() {
    let dir = fresh();
    let store = open(&dir).await;
    let (parent, key) = training_run(&store, "parent", "training").await;
    append(&store, parent, key, 0..100, 1.).await;
    let child = fork(&store, "parent", "child", 79, None).await;
    assert_eq!(rows(&store, child, None).await, 80);
    let grandchild = fork(&store, "child", "grandchild", 49, None).await;
    assert_eq!(rows(&store, grandchild, None).await, 50);
}

async fn fork_and_compact(pin_first: bool) {
    let dir = fresh();
    let store = open(&dir).await;
    let (parent, key) = training_run(&store, "parent", "training").await;
    let original = append(&store, parent, key, 0..1, 1.).await;
    store.metrics.seal(parent).await.unwrap();
    append(&store, parent, Key { seq: 2, ..key }, 0..1, 9.).await;
    store.metrics.seal(parent).await.unwrap();

    let mut compact = store.metrics.compact(parent, 2);
    if !pin_first {
        // Poll until compaction yields for segment I/O. It cannot publish
        // until we poll the remaining future after the fork.
        assert!(futures::poll!(&mut compact).is_pending());
    }
    let child = fork(&store, "parent", "child", 0, Some(original)).await;
    assert_eq!(values(&store, child, None).await, vec![1.]);
    let result = compact.await;
    let live = values(&store, child, None).await;
    store.close().await.unwrap();
    drop(store);
    let store = open(&dir).await;
    let reopened = values(&store, child, None).await;
    let current = values(&store, parent, None).await;
    eprintln!(
        "merge={result:?} pins={:?} floor={} parent={current:?} child={live:?}/{reopened:?}",
        store.runs.fork_pins(parent).await.unwrap(),
        store.runs.run_head(parent).await.unwrap().snapshot_floor
    );
    assert_eq!((current, live, reopened), (vec![9.], vec![1.], vec![1.]));
}

#[tokio::test]
async fn pin_before_compaction_keeps_its_original_value() {
    fork_and_compact(true).await;
}

#[tokio::test]
async fn fork_committed_during_compaction_keeps_its_original_value() {
    fork_and_compact(false).await;
}

#[tokio::test]
async fn interior_crc_failure_preserves_later_catalog_commits() {
    let dir = fresh();
    let path = dir.path().join("catalog/catalog-000001.log");
    let store = open(&dir).await;
    store.runs.ensure_project("local", "first").await.unwrap();
    let first = std::fs::metadata(&path).unwrap().len() as usize;
    store.runs.ensure_project("local", "middle").await.unwrap();
    let second = std::fs::metadata(&path).unwrap().len() as usize;
    store.runs.ensure_project("local", "last").await.unwrap();
    store.close().await.unwrap();
    drop(store);
    let mut bytes = std::fs::read(&path).unwrap();
    // Change one byte of the middle payload. Keep its length and the final frame intact.
    bytes[first + 16] ^= 1;
    std::fs::write(&path, &bytes).unwrap();
    let result = Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await;
    if let Ok(store) = &result {
        eprintln!("catalog reopened with {:?}", store.runs.list_projects().await.unwrap());
    }
    let after = std::fs::read(&path).unwrap();
    eprintln!("three catalog frame ends {first}/{second}/{} bytes, after reopening {} bytes", bytes.len(), after.len());
    assert!(matches!(result, Err(trk_core::Error::Corrupt(_))) && bytes == after);
}

#[tokio::test]
async fn routing_metrics_do_not_require_consecutive_ids() {
    use trk_store::seed::{self, SeedConfig};
    let name = "moe/layer_1/expert_counts";
    let mut observed = vec![];
    for preexisting in [false, true] {
        let dir = fresh();
        let store = open(&dir).await;
        if preexisting {
            let project = store.runs.ensure_project("local", seed::PROJECT).await.unwrap().id;
            store.runs.intern_metrics(project, &[MetricSpec::fixed_counts(name)]).await.unwrap();
        }
        let setup = seed::marin(&store, SeedConfig { runs: 0, steps: 4096 }).await;
        eprintln!("preexisting layer 1={preexisting} setup={setup:?}");
        let hero = store.run(seed::PROJECT, seed::HERO).await.unwrap().id;
        let query = |metrics, groups| QueryRequest { metrics, groups, ..QueryRequest::new(QueryKind::RoutingSum) };
        let layer = query(vec![MetricRef::Name(name.into())], vec![]);
        let all = query(vec![], vec!["moe/layer_N/expert_counts".into()]);
        let count = |result: trk_core::Result<(trk_store::Resolved, trk_store::Answer)>| {
            result.map(|(_, a)| a.batch.num_rows())
        };
        let one = count(store.query(hero, &layer).await);
        let total = count(store.query(hero, &all).await);
        let report = trk_store::check::integrity(&store).await.unwrap();
        eprintln!("layer 1 rows = {one:?}, all layers = {total:?}, integrity = {:?}", report.problems);
        observed.push((one.ok(), total.ok()));
        store.close().await.unwrap();
    }
    assert_eq!(observed, vec![(Some(384), Some(48 * 384)); 2]);
}
