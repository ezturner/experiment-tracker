// File-mode Router probes plus one embedded server shutdown check on ephemeral loopback.
use axum::{
    Router,
    body::{Body, Bytes, to_bytes},
    http::{HeaderMap, Request},
};
use bytes::BytesMut;
use serde_json::{Value, json};
use std::{path::Path, sync::Arc};
use tower::ServiceExt;
use trk_core::{RunId, api::headers, ipc};
use trk_store::{Mode, Store, StoreConfig};
const RUNS: &str = "/v1/projects/demo/runs";
const RUN: &str = "/v1/projects/demo/runs/r";
const SQL: &str = "/v1/query/sql";

struct Answer(u16, HeaderMap, Bytes);
impl Answer {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.2).unwrap()
    }
    fn ok(&self) -> &Self {
        assert!((200..300).contains(&self.0), "{:?}", self.2);
        self
    }
    fn header(&self, name: &str) -> &str {
        self.1.get(name).map_or("-", |h| h.to_str().unwrap())
    }
    fn rows(&self) -> usize {
        ipc::read_file(&self.ok().2).unwrap().0.num_rows()
    }
}
async fn call(api: &Router, url: &str, post: Option<Value>, plain: bool) -> Answer {
    let mut b = Request::builder().uri(url).method(if post.is_some() { "POST" } else { "GET" });
    if plain {
        b = b.header(headers::COMPRESSION, "none");
    }
    let request = b
        .header("content-type", "application/json")
        .body(Body::from(post.map_or_else(String::new, |q| q.to_string())))
        .unwrap();
    let res = api.clone().oneshot(request).await.unwrap();
    let (parts, body) = res.into_parts();
    Answer(parts.status.as_u16(), parts.headers, to_bytes(body, 16 << 20).await.unwrap())
}
async fn post(api: &Router, url: &str, data: Value) -> Value {
    call(api, url, Some(data), false).await.ok().json()
}
async fn query(api: &Router, q: Value, plain: bool) -> Answer {
    call(api, &format!("{RUN}/query"), Some(q), plain).await
}
fn scratch() -> tempfile::TempDir {
    tempfile::tempdir_in(Path::new(file!()).parent().unwrap()).unwrap()
}
async fn open(dir: &tempfile::TempDir) -> (Arc<Store>, Router) {
    let mut cfg = StoreConfig::new(Mode::File, dir.path());
    cfg.background = false;
    let store = Store::open(cfg).await.unwrap();
    let api = trk_server::app(store.clone(), Default::default());
    (store, api)
}
async fn register(api: &Router) -> (RunId, Value, Value) {
    let run = post(api, RUNS, json!({"name":"r"})).await;
    let a = post(api, &format!("{RUN}/attempts"), json!({})).await["attempt_id"].clone();
    let w = post(api, &format!("{RUN}/attempts/{a}/writers"), json!({"label":"trainer","rank":0})).await;
    (RunId(run["run_id"].as_i64().unwrap()), a, w["writer_id"].clone())
}
async fn log(api: &Router, attempt: &Value, writer: &Value, seq: i64, steps: Vec<i64>, value: f64) -> i64 {
    let values = vec![value; steps.len()];
    post(
        api,
        &format!("{RUN}/batches"),
        json!({"attempt":attempt,"writer":writer,"seq":seq,
        "series":[{"metric":"loss","steps":steps,"values":values}]}),
    )
    .await["snapshot"]
        .as_i64()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_snapshot_consistent_with_and_without_cache() {
    let dir = scratch();
    let (store, api) = open(&dir).await;
    let (run, a, w) = register(&api).await;
    let pin = log(&api, &a, &w, 1, vec![0], 1.0).await;
    store.seal(run).await.unwrap();
    post(
        &api,
        RUNS,
        json!({"name":"child","history_parent":{"parent_run":"r",
        "fork_step_inclusive":0,"pinned_snapshot":pin}}),
    )
    .await;
    let s = log(&api, &a, &w, 2, vec![1], 2.0).await;
    store.seal(run).await.unwrap();
    let scan = |at| json!({"kind":"scan","metric":"loss","snapshot":at});
    let health = format!("{RUN}/health?snapshot={s}");
    let sql = json!({"project":"demo","run":"r","snapshot":s,"sql":"SELECT samples FROM metrics"});
    let before = query(&api, scan(s), false).await;
    assert_eq!(before.rows(), 2);
    call(&api, &health, None, false).await.ok();
    call(&api, SQL, Some(sql.clone()), false).await.ok();
    let corrected = log(&api, &a, &w, 3, vec![1], 3.0).await;
    store.seal(run).await.unwrap();
    assert_eq!(store.metrics.compact(run, 2).await.unwrap(), 1);
    let floor = store.runs.run_head(run).await.unwrap().snapshot_floor;
    assert!(s < floor);
    assert_eq!(query(&api, scan(pin), true).await.rows(), 1, "protected fork pin");
    assert_eq!(query(&api, scan(corrected), false).await.rows(), 2, "current revision");
    let warm = query(&api, scan(s), false).await;
    let uncached = query(&api, scan(s), true).await;
    let h = call(&api, &health, None, false).await;
    let t = call(&api, SQL, Some(sql.clone()), false).await;
    eprintln!(
        "pin {pin}, expired {s}, floor {floor}, scan {} (path {}, same body {}), plain scan {}, health {}, SQL {}",
        warm.0,
        warm.header(headers::PATH),
        warm.2 == before.2,
        uncached.0,
        h.0,
        t.0
    );
    assert_eq!(uncached.0, 410);
    assert_eq!(uncached.json()["error"], "SnapshotExpired");
    drop(api);
    store.close().await.unwrap();
    drop(store);
    let (store, api) = open(&dir).await;
    let cold = [
        query(&api, scan(s), false).await.0,
        call(&api, &health, None, false).await.0,
        call(&api, SQL, Some(sql), false).await.0,
    ];
    eprintln!("same requests after reopening store [scan, health, SQL] {cold:?}");
    store.close().await.unwrap();
    assert_eq!(cold, [410; 3]);
    assert_eq!([warm.0, h.0, t.0], cold);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cached_response_charge_covers_retained_capacity() {
    let dir = scratch();
    let (store, api) = open(&dir).await;
    let (run, a, w) = register(&api).await;
    log(&api, &a, &w, 1, (0..100_000).collect(), 1.0).await;
    let scan = json!({"kind":"scan","metric":"loss"});
    let q = serde_json::from_value(scan.clone()).unwrap();
    let response = query(&api, scan.clone(), false).await;
    assert_eq!(response.rows(), 100_000);
    let hit = query(&api, scan, false).await;
    assert_eq!(hit.header(headers::PATH), "cache");
    let (_, answer) = store.query(run, &q).await.unwrap();
    let encoded = ipc::write_file(&answer.batch, ipc::Compression::Lz4, &answer.metadata).unwrap();
    assert_eq!(hit.2, encoded);
    assert_eq!(hit.2.as_ptr(), response.2.as_ptr(), "cache hit shares the same allocation");
    let weight = hit.2.len() + 256;
    drop(response);
    assert!(!hit.2.is_unique(), "cache retains allocation");
    drop(api);
    assert!(hit.2.is_unique(), "can measure response directly after dropping cache");
    let buf = BytesMut::from(hit.2);
    assert_eq!(buf.capacity(), BytesMut::from(encoded).capacity());
    eprintln!(
        "100,000-row scan raw {}, LZ4 {}, cache weight {}, retained capacity {}, ratio {:.2}x",
        answer.batch.get_array_memory_size(),
        buf.len(),
        weight,
        buf.capacity(),
        buf.capacity() as f64 / weight as f64
    );
    store.close().await.unwrap();
    assert!(buf.capacity() <= weight, "cached bytes retain excess allocation");
}

fn bands(answer: &Answer) -> trk_viz_data::Bands {
    let width = answer.header(headers::WIDTH).parse().unwrap();
    let meta = trk_viz_data::Meta { width, ..Default::default() };
    trk_viz_data::Bands::decode(&ipc::read_file(&answer.ok().2).unwrap().0, &meta).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn implicit_rewind_preserves_old_snapshot_and_invalidates_live_suffix() {
    let dir = scratch();
    let (store, api) = open(&dir).await;
    let (_, a, w) = register(&api).await;
    log(&api, &a, &w, 1, (0..100).collect(), 1.0).await;
    let b = post(&api, &format!("{RUN}/attempts"), json!({})).await;
    let s = &b["snapshot"];
    let scan = json!({"kind":"scan","metric":"loss","snapshot":s});
    let before = query(&api, scan.clone(), false).await;
    let mut merged = bands(&query(&api, json!({"kind":"bands","metric":"loss","snapshot":s}), false).await);
    assert_eq!(before.rows(), 100);
    log(&api, &b["attempt_id"], &w, 1, vec![50], 2.0).await;
    let warm = query(&api, scan.clone(), false).await;
    let cold = query(&api, scan.clone(), true).await;
    let delta = query(&api, json!({"kind":"bands","metric":"loss","since_snapshot":s}), false).await;
    let full = bands(&query(&api, json!({"kind":"bands","metric":"loss"}), false).await);
    let cut = delta.header(headers::TRUNCATE_FROM).parse().ok();
    assert!(merged.merge(&bands(&delta), cut));
    eprintln!(
        "pin {s}, old rows before {}, warm {}, cold {}, truncate {cut:?}, merged buckets {}, fresh {}",
        before.rows(),
        warm.rows(),
        cold.rows(),
        merged.series[0].len(),
        full.series[0].len()
    );
    store.close().await.unwrap();
    assert_eq!((warm.rows(), cold.rows(), merged == full), (100, 100, true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registering_child_writer_updates_cached_canonical_ids() {
    let dir = scratch();
    let (store, api) = open(&dir).await;
    let (_, a, w) = register(&api).await;
    log(&api, &a, &w, 1, vec![0], 1.0).await;
    post(&api, RUNS, json!({"name":"child","history_parent":{"parent_run":"r","fork_step_inclusive":0}})).await;
    let child = format!("{RUNS}/child");
    let b = post(&api, &format!("{child}/attempts"), json!({})).await;
    let path = format!("{child}/query");
    let scan = Some(json!({"kind":"scan","metric":"loss","snapshot":b["snapshot"]}));
    let first = call(&api, &path, scan.clone(), false).await;
    let child_writer =
        post(&api, &format!("{child}/attempts/{}/writers", b["attempt_id"]), json!({"label":"replacement","rank":0}))
            .await;
    let detail = call(&api, &child, None, false).await.ok().json();
    let canonical = detail["writers"][0]["canonical"].as_i64().unwrap() as i32;
    assert_eq!(json!(canonical), child_writer["writer_id"]);
    let warm = call(&api, &path, scan.clone(), false).await;
    let cold = call(&api, &path, scan, true).await;
    let writer = |r: &Answer| {
        ipc::read_file(&r.ok().2)
            .unwrap()
            .0
            .column_by_name("writer")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap()
            .value(0)
    };
    assert!(detail["writers"].as_array().unwrap().iter().all(|r| r["canonical"] == canonical));
    let d: trk_core::api::RunDetail = serde_json::from_value(detail).unwrap();
    let label = |r: &Answer| trk_viz_scene::anomaly::writer_label(&d, writer(r));
    eprintln!("resolved labels warm {} and cold {}", label(&warm), label(&cold));
    eprintln!(
        "child snapshot {}, first writer {}, canonical after registration {}, warm {}, plain {}, epochs {}/{}",
        b["snapshot"],
        writer(&first),
        canonical,
        writer(&warm),
        writer(&cold),
        first.header(headers::LINEAGE_EPOCH),
        warm.header(headers::LINEAGE_EPOCH)
    );
    store.close().await.unwrap();
    assert_eq!((writer(&warm), writer(&cold)), (canonical, canonical));
}

// A single-thread runtime keeps the detached computation pending until both requests have joined.
#[tokio::test]
async fn second_viewer_survives_first_viewer_disconnect() {
    let dir = scratch();
    let (store, api) = open(&dir).await;
    let (_, a, w) = register(&api).await;
    log(&api, &a, &w, 1, vec![0], 1.0).await;
    let scan = json!({"kind":"scan","metric":"loss"});
    let mut first = Box::pin(query(&api, scan.clone(), false));
    assert!(futures::poll!(&mut first).is_pending());
    let mut second = Box::pin(query(&api, scan.clone(), false));
    assert!(futures::poll!(&mut second).is_pending());
    drop(first);
    assert_eq!(second.await.rows(), 1);
    assert_eq!(query(&api, scan, false).await.header(headers::PATH), "cache");
    let stats = call(&api, "/v1/stats", None, false).await.ok().json()["queries"].clone();
    eprintln!("leader disconnected, next viewer received the data, counters {stats}");
    assert_eq!(stats["computed"], 1);
    assert_eq!(stats["joined"], 1);
    store.close().await.unwrap();
}

// Simulate a legitimate upload that has received 100 Continue when the app begins to stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn successful_stop_drains_the_last_request_and_releases_the_directory() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::{Duration, Instant, timeout};
    let dir = scratch();
    let cfg = StoreConfig::new(Mode::File, dir.path());
    let opts = trk_server::Options { listen: "127.0.0.1:0".parse().unwrap(), ..Default::default() };
    let server = trk_server::start(cfg.clone(), opts).await.unwrap();
    let (run, a, w) = register(&trk_server::app(server.store.clone(), Default::default())).await;
    let body = json!({"attempt":a,"writer":w,"seq":1,"points":[{"metric":"loss","step":1,"value":1.0}]}).to_string();
    let mut tcp = tokio::net::TcpStream::connect(server.addr).await.unwrap();
    let head = format!(
        "POST {RUN}/batches HTTP/1.1\r\nHost: {}\r\nExpect: 100-continue\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        server.addr,
        body.len()
    );
    tcp.write_all(head.as_bytes()).await.unwrap();
    let mut ack = [0; 25];
    timeout(Duration::from_secs(3), tcp.read_exact(&mut ack)).await.unwrap().unwrap();
    assert_eq!(&ack, b"HTTP/1.1 100 Continue\r\n\r\n");
    let start = Instant::now();
    let stop = timeout(Duration::from_secs(18), server.stop()).await.expect("shutdown deadline");
    let elapsed = start.elapsed();
    let reopened = Store::open(cfg.clone()).await;
    let reopen_error = reopened.as_ref().err().map(trk_core::Error::code);
    let mut reply = String::new();
    if tcp.write_all(body.as_bytes()).await.is_ok() {
        let _ = timeout(Duration::from_secs(3), tcp.read_to_string(&mut reply)).await;
    }
    eprintln!(
        "stop {stop:?} after {elapsed:?}, reopen error {reopen_error:?}, final status {:?}",
        reply.lines().next()
    );
    drop(tcp);
    if let Ok(s) = reopened {
        s.close().await.unwrap();
    }
    let late_ack = reply.starts_with("HTTP/1.1 200");
    if late_ack {
        let receipt: Value = serde_json::from_str(reply.split_once("\r\n\r\n").unwrap().1).unwrap();
        // Reopen after the connection drains, allowing socket teardown to finish asynchronously.
        let s = timeout(Duration::from_secs(3), async {
            loop {
                tokio::time::sleep(Duration::from_millis(50)).await;
                match Store::open(cfg.clone()).await {
                    Err(trk_core::Error::Conflict(_)) => continue,
                    result => break result.unwrap(),
                }
            }
        })
        .await
        .expect("directory still locked after the final response");
        let q = serde_json::from_value(json!({"kind":"scan","metric":"loss"})).unwrap();
        let (_, data) = s.query(run, &q).await.unwrap();
        eprintln!(
            "late response snapshot {}, rows on restart {}, replayed live bytes {}",
            receipt["snapshot"],
            data.batch.num_rows(),
            s.metrics.stats().live_bytes
        );
        assert_eq!(data.batch.num_rows(), 1);
        s.close().await.unwrap();
    }
    assert!(
        stop.is_err() || (reopen_error.is_none() && !late_ack),
        "a successful stop leaves the store usable and no handlers running"
    );
}
