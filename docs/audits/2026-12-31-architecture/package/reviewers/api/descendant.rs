include!("boundary.rs");

async fn logged_fork(api: &Router, name: &str, parent: &str, step: i64) {
    fork(api, name, parent, step - 1).await;
    let run = format!("{RUNS}/{name}");
    let a = post(api, &format!("{run}/attempts"), json!({"resume_step":step})).await["attempt_id"].clone();
    let w = post(api, &format!("{run}/attempts/{a}/writers"), json!({"label":"trainer","rank":0})).await;
    post(
        api,
        &format!("{run}/batches"),
        json!({"attempt":a,"writer":w["writer_id"],"seq":1,
        "points":[{"metric":"loss","step":step,"value":step+1}]}),
    )
    .await;
    post(api, &format!("{run}/seal"), json!({})).await;
}

async fn leaf(api: &Router, plain: bool) -> Vec<i64> {
    let q = Some(json!({"kind":"scan","metric":"loss"}));
    let reply = call(api, &format!("{RUNS}/leaf/query"), q, plain).await;
    let batch = ipc::read_file(&reply.ok().2).unwrap().0;
    batch.column_by_name("step").unwrap().as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().values().to_vec()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn detached_intermediate_with_live_descendant_survives_restart() {
    let dir = scratch();
    let (store, api) = open(&dir).await;
    let (run, a, w) = register(&api).await;
    let s = log(&api, &a, &w, 1, vec![0], 1.0).await;
    store.seal(run).await.unwrap();
    logged_fork(&api, "middle", "r", 1).await;
    logged_fork(&api, "leaf", "middle", 2).await;
    let before = leaf(&api, false).await;
    assert_eq!(before, [0, 1, 2]);
    log(&api, &a, &w, 2, vec![0], 9.0).await;
    store.seal(run).await.unwrap();
    assert_eq!(store.metrics.compact(run, 2).await.unwrap(), 0, "pin blocks the merge");
    assert_eq!(store.runs.fork_pins(run).await.unwrap(), vec![s]);
    let req = Request::delete(format!("{RUNS}/middle?force=detach")).body(Body::empty()).unwrap();
    let response = api.clone().oneshot(req).await.unwrap();
    assert_eq!(response.status(), 200);
    drop(response);
    let before_merge = leaf(&trk_server::app(store.clone(), Default::default()), false).await;
    let pins = store.runs.fork_pins(run).await.unwrap();
    let merged = store.metrics.compact(run, 2).await.unwrap();
    let floor = store.runs.run_head(run).await.unwrap().snapshot_floor;
    let warm = leaf(&api, false).await;
    let fresh = leaf(&api, true).await;
    store.close().await.unwrap();
    drop(api);
    drop(store);
    let (store, api) = open(&dir).await;
    let reopened = leaf(&api, false).await;
    store.close().await.unwrap();
    eprintln!(
        "ancestor revision {s}, initial steps {before:?}, after HTTP detach {before_merge:?}, pins {pins:?}, merges {merged}, retention floor {floor}, warm {warm:?}, fresh {fresh:?}, after reopening {reopened:?}"
    );
    assert_eq!([before_merge, warm, fresh, reopened], vec![before; 4].as_slice());
}
