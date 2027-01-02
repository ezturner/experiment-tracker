include!("probe.rs");

async fn fork(api: &Router, name: &str, parent: &str, step: i64) -> RunId {
    let created = post(
        api,
        RUNS,
        json!({"name":name,"history_parent":{
        "parent_run":parent,"fork_step_inclusive":step}}),
    )
    .await;
    RunId(created["run_id"].as_i64().unwrap())
}

async fn version(store: &Store, run: RunId) -> (i64, i64, i64, u64) {
    let head = store.runs.run_head(run).await.unwrap();
    (
        store.metrics.head(run).await.unwrap(),
        head.head,
        store.runs.get_run_by_id(run).await.unwrap().version,
        store.runs.manifest_version(run).await.unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn boundary_writer_label_changes_without_manifest_update() {
    let dir = scratch();
    let (store, api) = open(&dir).await;
    let (run, a, w) = register(&api).await;
    let s = post(
        &api,
        &format!("{RUN}/batches"),
        json!({"attempt":a,"writer":w,"seq":1,
        "points":[{"metric":"loss","step":0,"value":null}]}),
    )
    .await["snapshot"]
        .clone();
    let sql = json!({"project":"demo","run":"r","snapshot":s,"sql":"SELECT writer FROM anomalies"});
    let ask = async |router: &Router| {
        let r = call(router, SQL, Some(sql.clone()), false).await;
        let record = ipc::read_file(&r.ok().2).unwrap().0;
        trk_core::table::json(&record)[0]["writer"].clone()
    };
    let first = ask(&api).await;
    let before = version(&store, run).await;
    let renamed = post(&api, &format!("{RUN}/attempts/{a}/writers"), json!({"label":"new machine","rank":0})).await;
    assert_eq!(renamed["writer_id"], w);
    let after = version(&store, run).await;
    let cached = ask(&api).await;
    let uncached = ask(&trk_server::app(store.clone(), Default::default())).await;
    eprintln!(
        "(live head, catalog head, run version, manifest) {before:?} to {after:?}, writer {first}, cached {cached}, fresh router {uncached}"
    );
    store.close().await.unwrap();
    assert_eq!(cached, uncached);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn boundary_deleting_the_last_sibling_releases_a_preserved_pin() {
    let dir = scratch();
    let (store, api) = open(&dir).await;
    let (run, a, w) = register(&api).await;
    let s = log(&api, &a, &w, 1, vec![0], 1.0).await;
    store.seal(run).await.unwrap();
    let first = fork(&api, "child1", "r", 0).await;
    let last = fork(&api, "child2", "r", 0).await;
    for seq in 2..=3 {
        log(&api, &a, &w, seq, vec![1], seq as f64).await;
        store.seal(run).await.unwrap();
    }
    store.metrics.compact(run, 2).await.unwrap();
    let scan = json!({"kind":"scan","metric":"loss","snapshot":s});
    let before = version(&store, run).await;
    assert!(store.runs.run_head(run).await.unwrap().snapshot_floor > s);
    assert_eq!(query(&api, scan.clone(), false).await.rows(), 1);
    store.runs.soft_delete_run(first, false).await.unwrap();
    assert_eq!(query(&api, scan.clone(), false).await.rows(), 1);
    assert_eq!(store.runs.fork_pins(run).await.unwrap(), vec![s]);
    store.runs.soft_delete_run(last, false).await.unwrap();
    assert!(store.runs.fork_pins(run).await.unwrap().is_empty());
    let after = version(&store, run).await;
    let cached = query(&api, scan.clone(), false).await.0;
    let cold = query(&api, scan, true).await.0;
    eprintln!(
        "(live head, catalog head, run version, manifest) {before:?} to {after:?}, last pin removed, warm {cached}, cold {cold}"
    );
    store.close().await.unwrap();
    assert_eq!((cached, cold), (410, 410));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn boundary_live_grandchild_keeps_its_ancestor_pin_after_detach() {
    let dir = scratch();
    let (store, api) = open(&dir).await;
    let (run, a, w) = register(&api).await;
    let s = log(&api, &a, &w, 1, vec![0], 1.0).await;
    store.seal(run).await.unwrap();
    let middle = fork(&api, "middle", "r", 0).await;
    fork(&api, "leaf", "middle", 1).await;
    let scan = Some(json!({"kind":"scan","metric":"loss"}));
    let path = format!("{RUNS}/leaf/query");
    let before = call(&api, &path, scan.clone(), false).await;
    assert_eq!(before.rows(), 1);
    assert!(store.runs.fork_pins(run).await.unwrap().contains(&s));
    store.runs.soft_delete_run(middle, true).await.unwrap();
    let pins = store.runs.fork_pins(run).await.unwrap();
    log(&api, &a, &w, 2, vec![0], 2.0).await;
    store.seal(run).await.unwrap();
    let merged = store.metrics.compact(run, 2).await.unwrap();
    let warm = call(&api, &path, scan.clone(), false).await;
    let cold = call(&api, &path, scan, true).await;
    eprintln!(
        "ancestor revision {s}, pins after hiding intermediate run {pins:?}, merges {merged}, grandchild before {}, warm {}, cold status {}, cold rows {}",
        before.rows(),
        warm.rows(),
        cold.0,
        cold.header(headers::ROWS)
    );
    store.close().await.unwrap();
    assert_eq!(ipc::read_file(&cold.ok().2).unwrap().0, ipc::read_file(&before.2).unwrap().0);
}
