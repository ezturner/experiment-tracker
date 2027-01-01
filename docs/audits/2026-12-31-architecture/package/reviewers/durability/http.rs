// A normal JSON fixed-count batch through trk_server's real Axum router. No network.
use super::{WAL, check, fresh};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use serde_json::{Value, json};
use tower::ServiceExt;
use trk_core::{
    RunId, frame,
    ingest::{JsonBatch, JsonCounts, MetricRef},
};
use trk_store::Store;

async fn post(api: &Router, tail: &str, data: Vec<u8>) -> (u16, Value) {
    let request = Request::post(format!("/v1/projects/lab/runs{tail}"))
        .header("content-type", "application/json")
        .body(Body::from(data))
        .unwrap();
    let r = api.clone().oneshot(request).await.unwrap();
    let status = r.status().as_u16();
    let data = to_bytes(r.into_body(), 1 << 20).await.unwrap();
    assert!((200..300).contains(&status) || status == 413, "{status} {data:?}");
    (status, serde_json::from_slice(&data).unwrap())
}
async fn send(api: &Router, tail: &str, data: Value) -> Value {
    let (status, r) = post(api, tail, serde_json::to_vec(&data).unwrap()).await;
    assert!(status < 300, "{status} {r}");
    r
}

const WIDTH: usize = 384;
const MAX_STEPS: usize = frame::MAX_BODY / (32 + 16 + 4 * WIDTH);
async fn roundtrip(steps: usize, seal: bool) {
    let (_dir, cfg) = fresh();
    let s = Store::open(cfg.clone()).await.unwrap();
    let api = trk_server::app(s.clone(), Default::default());
    let r = send(&api, "", json!({"name":"base"})).await;
    let run = RunId(r["run_id"].as_i64().unwrap());
    let a = send(&api, "/base/attempts", json!({})).await;
    let attempt = a["attempt_id"].as_i64().unwrap() as i32;
    let w = send(&api, &format!("/base/attempts/{attempt}/writers"), json!({"label":"rank0"})).await;
    let writer = w["writer_id"].as_i64().unwrap() as i32;
    let schema = send(&api, "/base/schemas", json!({"type":"routing","experts":WIDTH})).await;
    let schema_id = schema["schema_id"].as_u64().unwrap() as u32;
    let before = s.metrics.head(run).await.unwrap();
    let body = JsonBatch {
        attempt,
        writer,
        seq: 1,
        points: vec![],
        series: vec![],
        fixed_counts: (0..steps as i64)
            .map(|step| JsonCounts {
                metric: MetricRef::Name("moe/0/counts".into()),
                step,
                time_ms: None,
                schema_id,
                placement_id: 0,
                counts: vec![1; WIDTH],
            })
            .collect(),
    };
    let json = serde_json::to_vec(&body).unwrap();
    drop(body);
    let len = json.len();
    assert!(len < trk_server::MAX_BODY);
    let (status, response) = post(&api, "/base/batches", json).await;
    let accepted = status < 300;
    if steps <= MAX_STEPS {
        assert!(accepted);
    }
    let expected = before + i64::from(accepted);
    assert_eq!(s.metrics.head(run).await.unwrap(), expected);
    let wal_len = std::fs::metadata(cfg.data.join(WAL)).unwrap().len();
    eprintln!("HTTP {status}, {len} JSON bytes, WAL file {wal_len} bytes, due {:?}, {response}", s.engine().due());
    if seal && accepted {
        let r = send(&api, "/base/seal", json!({})).await;
        eprintln!("POST /seal {r}");
        assert_eq!(s.runs.run_head(run).await.unwrap().covered_rev, expected);
    }
    drop(api);
    drop(s);
    let check_ok = check(&cfg);
    let reopened = Store::open(cfg).await.expect("an acknowledged batch must allow unsealed restart");
    assert_eq!(reopened.metrics.head(run).await.unwrap(), expected);
    assert!(check_ok);
}

#[tokio::test]
async fn largest_fitting_batch_reopens() {
    roundtrip(MAX_STEPS, false).await
}
#[tokio::test]
async fn batch_over_frame_limit_must_be_rejected_or_replay() {
    roundtrip(11_000, false).await
}
#[tokio::test]
async fn explicitly_sealed_batch_reopens() {
    roundtrip(11_000, true).await
}
