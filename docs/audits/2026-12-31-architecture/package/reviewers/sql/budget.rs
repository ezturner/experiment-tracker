use std::{sync::Arc, time::Duration};
use trk_core::{
    RunId,
    api::{CreateRun, SqlRequest},
    rollout::{Rollout, RolloutQuery, RolloutUpload},
};
use trk_sql::{Limits, Sql};
use trk_store::{Mode, Store, StoreConfig};

async fn fixture(steps: i64) -> (tempfile::TempDir, Arc<Store>, RunId, SqlRequest) {
    let dir = tempfile::tempdir_in(std::path::Path::new(file!()).parent().unwrap()).unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    let store = Store::open(cfg).await.unwrap();
    let project = store.runs.ensure_project("local", "lab").await.unwrap().id;
    let new = CreateRun { name: "alpha".into(), ..Default::default() };
    let run = RunId(store.create_run(project, new).await.unwrap().run_id);
    for step in 1..=steps {
        let episodes = (0..128)
            .map(|episode_id| Rollout {
                episode_id,
                prompt: format!("Item {episode_id}"),
                reward: step as f64,
                ..Default::default()
            })
            .collect();
        store.put_rollouts(run, RolloutUpload { step, episodes, max_tokens: None }).await.unwrap();
    }
    let detail = store.run_detail_at(run, None).await.unwrap();
    let request = SqlRequest {
        project: Some("lab".into()),
        run: Some("alpha".into()),
        snapshot: Some(detail.snapshot),
        sql: format!("SELECT reward FROM rollouts WHERE step = {steps} LIMIT 1"),
    };
    (dir, store, run, request)
}

#[tokio::test]
async fn one_step_sql_cost_matches_one_step_read() {
    for steps in [1, 16] {
        let (_dir, store, run, q) = fixture(steps).await;
        let io = store.engine().io();
        let before = io.counters();
        let page = store
            .rollouts(
                run,
                &RolloutQuery { step: Some(steps), fields: Some("meta".into()), limit: Some(1), ..Default::default() },
            )
            .await
            .unwrap();
        assert_eq!(page.episodes[0].rollout.reward, steps as f64);
        let after = io.counters();
        let meta = (after.0 - before.0, after.1 - before.1);
        let (_dir2, store, _, q2) = fixture(steps).await;
        assert_eq!(q.sql, q2.sql);
        let sql = Sql::new(store.clone());
        let io = store.engine().io();
        let mut results = vec![];
        for _ in 0..2 {
            let before = io.counters();
            let answer = sql.query(&q2).await.unwrap();
            let after = io.counters();
            assert_eq!(trk_core::table::json(&answer.batch)[0]["reward"], steps as f64);
            results.push((after.0 - before.0, after.1 - before.1));
        }
        eprintln!("{steps} steps (reads, bytes) direct={meta:?}, SQL cold={:?}, warm={:?}", results[0], results[1]);
        assert_eq!(results[1], (0, 0));
        assert!(results[0].0 <= meta.0);
    }
}

#[test]
fn one_slot_limits_unfinished_work_after_cancellation() {
    use tokio::time::timeout;
    let rt = tokio::runtime::Builder::new_current_thread().max_blocking_threads(1).enable_all().build().unwrap();
    rt.block_on(async {
        let (_dir, store, _, q) = fixture(1).await;
        let sql = Sql::with_limits(store.clone(), Limits { slots: 1, ..Default::default() });
        let quick = SqlRequest { project: q.project.clone(), sql: "SELECT 1".into(), ..Default::default() };
        let (send, recv) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let busy = tokio::task::spawn_blocking(move || {
            send.send(()).unwrap();
            let _ = wait.recv_timeout(Duration::from_secs(2));
        });
        recv.await.unwrap();
        let io = store.engine().io();
        let before = io.counters();
        assert!(timeout(Duration::from_millis(125), sql.query(&q)).await.is_err());
        let early = timeout(Duration::from_millis(200), sql.query(&quick)).await;
        assert_eq!(before, io.counters());
        release.send(()).unwrap();
        busy.await.unwrap();
        tokio::task::spawn_blocking(|| {}).await.unwrap();
        let after = io.counters();
        eprintln!(
            "next query before worker release={:?}, reads after release={}",
            early.as_ref().map(|r| r.as_ref().map(|a| a.batch.num_rows())),
            after.0 - before.0
        );
        sql.query(&quick).await.unwrap();
        assert!(early.is_err() || after == before, "a read from the cancelled query ran after the next query finished");
    });
}
