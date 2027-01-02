use trk_core::{
    AttemptSpec, FixedCountsBatch, MetricSpec, RunId, ScalarColumns, WriterSpec, api::CreateRun, frame::Key,
};
use trk_store::{Mode, Store, StoreConfig};

#[tokio::test]
async fn a_retry_repairs_post_commit_recount_after_read_recovers() {
    let dir = tempfile::tempdir_in(std::path::Path::new(file!()).parent().unwrap()).unwrap();
    let mut cfg = StoreConfig::new(Mode::File, dir.path());
    cfg.background = false;
    let store = Store::open(cfg.clone()).await.unwrap();
    let p = store.runs.ensure_project("local", "lab").await.unwrap().id;
    let run = RunId(store.create_run(p, CreateRun { name: "x".into(), ..Default::default() }).await.unwrap().run_id);
    let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
    let writer =
        store.runs.register_writer(run, &WriterSpec { label: "rank".into(), ..Default::default() }).await.unwrap().id.0;
    let metric = store.runs.intern_metrics(p, &[MetricSpec::scalar("loss")]).await.unwrap()[0].id.0;
    let write = async |store: &Store, seq: i64, val: f64| {
        let mut c = ScalarColumns::default();
        c.push(metric, Some(seq), None, None, val);
        store.append_columns(p, run, Key { attempt, writer, seq }, c, FixedCountsBatch::default()).await.unwrap();
    };
    write(&store, 1, 1.0).await;
    assert_eq!(store.seal(run).await.unwrap(), 1);
    let first = dir.path().join(&store.runs.list_parts(run).await.unwrap()[0].path);
    store.close().await.unwrap();
    drop(store);

    let store = Store::open(cfg.clone()).await.unwrap();
    write(&store, 2, f64::NAN).await;
    // Simulate a transient read failure on the historical segment. New segment writes remain possible.
    let saved = dir.path().join("saved");
    std::fs::rename(&first, &saved).unwrap();
    let result = store.seal(run).await;
    std::fs::rename(saved, first).unwrap();
    let after = store.metrics.stats();
    let pending = store.engine().due();
    let segments = store.runs.list_parts(run).await.unwrap().len();
    let retry = store.seal(run).await.unwrap();
    store.engine().refresh_live().await.unwrap();
    let detail = store.run_detail(run).await.unwrap();
    eprintln!(
        "seal={result:?}, segments={segments}, seals={}, due={pending:?}, retry={retry}, actual NaNs={}, summary NaNs={}",
        after.seals, detail.metrics[0].nan_count, detail.run.nan_count
    );
    assert!(result.is_err());
    assert_eq!(segments, 2);
    assert_eq!(detail.metrics[0].nan_count, 1);

    store.close().await.unwrap();
    drop(store);
    let store = Store::open(cfg).await.unwrap();
    let reopened = store.run_detail(run).await.unwrap().run.nan_count;
    store.recount(run).await.unwrap();
    let repaired = store.run_detail(run).await.unwrap().run.nan_count;
    eprintln!("summary after restart={reopened}, after direct recount={repaired}");
    store.close().await.unwrap();
    assert_eq!(repaired, 1);
    assert_eq!(reopened, 1, "retrying seal after recovery must repair stale anomaly counts");
}
