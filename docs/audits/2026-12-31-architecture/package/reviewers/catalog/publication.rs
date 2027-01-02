//! Same-store library calls, using a new scratch file store in each test.
use std::{path::Path, sync::Arc};
use tempfile::TempDir;
use trk_core::{
    RunId, WriterSpec,
    api::{CreateRun, ForkSpec},
};
use trk_store::{
    Mode, Store, StoreConfig,
    seed::{self, SeedConfig},
};

fn fresh() -> TempDir {
    tempfile::tempdir_in(Path::new(file!()).parent().unwrap()).unwrap()
}
async fn open(dir: &TempDir) -> Arc<Store> {
    Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await.unwrap()
}

async fn rerun(add_child_early: bool) {
    let dir = fresh();
    let id = {
        let s = open(&dir).await;
        let cfg = SeedConfig { runs: 0, steps: 4096 };
        seed::marin(&s, cfg).await.unwrap();
        let hero = s.run(seed::PROJECT, seed::HERO).await.unwrap();
        let mut job = Box::pin(seed::marin(&s, cfg));
        if !add_child_early {
            // Already-interned metrics and process-local reserves complete immediately.
            // The next await yields while generating the replacement segments.
            assert!(futures::poll!(&mut job).is_pending());
        }
        let child = s
            .create_run(
                hero.project,
                CreateRun {
                    name: "my-study".into(),
                    history_parent: Some(ForkSpec {
                        parent_run: seed::HERO.into(),
                        pinned_snapshot: None,
                        fork_step_inclusive: 4095,
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let id = RunId(child.run_id);
        let parent = s.run_detail(id).await.unwrap().parent.unwrap().link.parent_run;
        assert_eq!(parent, hero.id);
        let outcome = job.await;
        let new_hero = s.run(seed::PROJECT, seed::HERO).await.unwrap().id;
        let after = s.run_detail(id).await.map(|r| r.parent.unwrap().link.parent_run);
        eprintln!(
            "child before staging={add_child_early} result={outcome:?} old hero={parent:?} current hero={new_hero:?} child's parent={after:?}"
        );
        s.close().await.unwrap();
        (id, hero.id, outcome.is_err())
    };
    let reopened = open(&dir).await;
    let child = reopened.run(seed::PROJECT, "my-study").await.unwrap();
    assert_eq!(child.id, id.0);
    let after = reopened.run_detail(id.0).await.map(|r| r.parent.unwrap().link.parent_run);
    eprintln!("reopened child run={} resolved parent={after:?}", child.id);
    assert_eq!((id.2, after.ok()), (true, Some(id.1)));
}

#[tokio::test]
async fn refuses_if_user_fork_exists_before_generation() {
    rerun(true).await;
}
#[tokio::test]
async fn refuses_if_user_fork_commits_during_generation() {
    rerun(false).await;
}

#[tokio::test]
async fn host_metadata_cannot_create_fake_writer_activity() {
    let dir = fresh();
    let store = open(&dir).await;
    let project = store.runs.ensure_project("local", "training").await.unwrap().id;
    let new =
        CreateRun { name: "run-501".into(), host_meta: serde_json::json!({"sample": "live"}), ..Default::default() };
    let run = RunId(store.create_run(project, new).await.unwrap().run_id);
    store.create_attempt(run, Default::default()).await.unwrap();
    store.runs.register_writer(run, &WriterSpec { label: "worker".into(), ..Default::default() }).await.unwrap();
    let read = async || {
        let record = store.runs.get_run_by_id(run).await.unwrap();
        let graph = store.runs.graph(run).await.unwrap();
        (record.last_visible_ms, graph.writers[0].last_heartbeat_at)
    };
    let before = read().await;
    store.runs.touch_samples().await;
    let after = read().await;
    eprintln!("real run with host metadata (last visible, writer heartbeat) {before:?} -> {after:?}");
    assert_eq!(after, before);
}

// Generator ownership must cease to authorize deletion when real writes enter a sample.
#[tokio::test]
async fn real_append_to_existing_example_survives_reseeding() {
    use trk_core::{
        MetricSpec, ScalarColumns,
        api::{QueryKind, QueryRequest},
        frame::Key,
        ingest::MetricRef,
    };
    let dir = fresh();
    let cfg = SeedConfig { runs: 0, steps: 4096 };
    let s = open(&dir).await;
    seed::marin(&s, cfg).await.unwrap();
    let hero = s.run(seed::PROJECT, seed::HERO).await.unwrap();
    let r = s.create_run(hero.project, CreateRun { name: seed::HERO.into(), ..Default::default() }).await.unwrap();
    assert!(!r.created && RunId(r.run_id) == hero.id);
    let metric = s.runs.intern_metrics(hero.project, &[MetricSpec::scalar("train/loss")]).await.unwrap()[0].id;
    let before = s.metrics.head(hero.id).await.unwrap();
    let attempt = match s.create_attempt(hero.id, Default::default()).await {
        Ok(a) => a.attempt_id,
        Err(trk_core::Error::Conflict(_) | trk_core::Error::Unsupported(_)) => {
            assert_eq!(s.metrics.head(hero.id).await.unwrap(), before);
            return;
        }
        Err(e) => panic!("unexpected failure to start a user attempt {e}"),
    };
    let writer = s
        .runs
        .register_writer(hero.id, &WriterSpec { label: "my-training".into(), ..Default::default() })
        .await
        .unwrap()
        .id
        .0;
    let mut values = ScalarColumns::default();
    values.push(metric.0, Some(4097), None, None, 0.375);
    let receipt = s
        .append_columns(hero.project, hero.id, Key { attempt, writer, seq: 1 }, values, Default::default())
        .await
        .unwrap();
    let query = QueryRequest {
        metrics: vec![MetricRef::Id(metric.0)],
        step_range: Some([4097, 4098]),
        ..QueryRequest::new(QueryKind::Scan)
    };
    assert_eq!(s.query(hero.id, &query).await.unwrap().1.batch.num_rows(), 1);
    s.close().await.unwrap();
    drop(s);
    let s = open(&dir).await;
    assert_eq!(s.query(hero.id, &query).await.unwrap().1.batch.num_rows(), 1);
    let version = s.runs.get_run_by_id(hero.id).await.unwrap().version;
    eprintln!(
        "acknowledged at rev {} on seed {}, catalog version {} -> {} after new attempt, writer, sample and reopen",
        receipt.snapshot, hero.id, hero.version, version
    );
    let result = seed::marin(&s, cfg).await;
    s.close().await.unwrap();
    drop(s);
    let s = open(&dir).await;
    let rows = s.query(hero.id, &query).await.map(|(_, a)| a.batch.num_rows());
    eprintln!("reseed={result:?}, original run after second reopen={rows:?}");
    assert_eq!((result.is_err(), rows.ok()), (true, Some(1)));
}

#[tokio::test]
async fn unchanged_samples_remain_replaceable_after_reopening() {
    let dir = fresh();
    let cfg = SeedConfig { runs: 0, steps: 4096 };
    let s = open(&dir).await;
    assert_eq!(seed::marin(&s, cfg).await.unwrap().replaced, 0);
    let id = s.run(seed::PROJECT, seed::HERO).await.unwrap().id;
    s.close().await.unwrap();
    drop(s);
    let s = open(&dir).await;
    assert_eq!(seed::marin(&s, cfg).await.unwrap().replaced, 6);
    assert_ne!(s.run(seed::PROJECT, seed::HERO).await.unwrap().id, id);
    s.close().await.unwrap();
}
