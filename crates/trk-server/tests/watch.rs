//! Integration tests for the live SSE control plane (`POST /v1/watch`, `GET .../stream`),
//! graceful drain signaling, auth enforcement, and incremental `--dir` WAL tailing.

mod common;

use common::RUN;
use reqwest::{Method, StatusCode};
use serde_json::json;
use std::time::Duration;
use trk_core::{
    RunState,
    watch::{SseParser, WatchEvent},
};
use trk_server::Options;

async fn read_events_until(
    resp: &mut reqwest::Response,
    timeout: Duration,
    mut pred: impl FnMut(&WatchEvent) -> bool,
) -> Vec<WatchEvent> {
    let mut parser = SseParser::new();
    let mut msgs = Vec::new();
    let mut collected = Vec::new();
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            panic!("timed out waiting for watch event; received so far: {collected:?}");
        }
        let chunk = tokio::time::timeout(rem, resp.chunk()).await.expect("chunk timeout").expect("chunk io");
        let Some(bytes) = chunk else {
            break;
        };
        msgs.clear();
        parser.push(&bytes, &mut msgs).unwrap();
        for m in msgs.drain(..) {
            if let Ok(ev) = serde_json::from_str::<WatchEvent>(&m.data) {
                let done = pred(&ev);
                collected.push(ev);
                if done {
                    return collected;
                }
            }
        }
    }
    collected
}

both_modes!(run_stream_pushes_ticks_and_drains_on_stop, env, {
    let api = env.serve(Options::default()).await;
    let ids = api.register(1, &["loss"]).await;

    let mut resp =
        api.request(Method::GET, &format!("{RUN}/stream")).header("accept", "text/event-stream").send().await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.contains("text/event-stream"))
    );

    // Initial hello + baseline RunTick arrive immediately.
    let initial = read_events_until(&mut resp, Duration::from_secs(5), |ev| matches!(ev, WatchEvent::RunTick(_))).await;
    assert!(matches!(initial.first(), Some(WatchEvent::Hello { .. })));

    // Ingest a live batch and verify a RunTick with the new snapshot arrives sub-second.
    let batch = json!({
        "attempt": ids.attempt,
        "writer": ids.writers[0],
        "seq": 1,
        "series": [{"metric": "loss", "steps": [0, 1, 2], "values": [2.0, 1.5, 1.2]}]
    });
    let receipt = api.post(&format!("{RUN}/batches"), batch).await.ok().json();
    let expected_snap = receipt["snapshot"].as_i64().unwrap();

    let ticks = read_events_until(&mut resp, Duration::from_secs(5), |ev| {
        matches!(ev, WatchEvent::RunTick(t) if t.snapshot >= expected_snap && t.watermarks.visible_step == Some(2))
    })
    .await;
    assert!(ticks.iter().any(|ev| matches!(ev, WatchEvent::RunTick(t) if t.snapshot >= expected_snap)));

    // Patch run to finished and verify state update arrives.
    api.send(api.request(Method::PATCH, RUN).json(&json!({"state": "finished"}))).await.ok();
    let done = read_events_until(
        &mut resp,
        Duration::from_secs(5),
        |ev| matches!(ev, WatchEvent::RunTick(t) if t.state == RunState::Finished),
    )
    .await;
    assert!(done.iter().any(|ev| matches!(ev, WatchEvent::RunTick(t) if t.state == RunState::Finished)));

    // Graceful server stop emits Draining and closes the stream cleanly.
    let stop_task = tokio::spawn(async move { api.server.stop().await.unwrap() });
    let drained =
        read_events_until(&mut resp, Duration::from_secs(5), |ev| matches!(ev, WatchEvent::Draining { .. })).await;
    assert!(drained.iter().any(|ev| matches!(ev, WatchEvent::Draining { .. })));
    stop_task.await.unwrap();
});

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multiplexed_watch_streams_fleet_patches_and_enforces_auth() {
    let env = common::Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let token = "trk-secret-watch-token-123456";
    let api = env.serve(Options { token: Some(token.into()), ..Options::default() }).await;

    // Unauthenticated watch is rejected with 401 before opening any stream.
    let unauth =
        api.send(api.request(Method::POST, "/v1/watch").json(&json!({"project": "demo", "fleet": true}))).await;
    assert_eq!(unauth.status, StatusCode::UNAUTHORIZED);

    // Create project + run with auth.
    let auth = |b: reqwest::RequestBuilder| b.header("authorization", format!("Bearer {token}"));
    api.send(auth(api.request(Method::POST, "/v1/projects/demo/runs").json(&json!({"name": "r1"})))).await.ok();
    let att: i32 = api
        .send(auth(api.request(Method::POST, &format!("{RUN}/attempts")).json(&json!({}))))
        .await
        .ok()
        .json()["attempt_id"]
        .as_i64()
        .unwrap() as i32;
    let writer: i32 = api
        .send(auth(api.request(Method::POST, &format!("{RUN}/attempts/{att}/writers")).json(&json!({"label": "r0"}))))
        .await
        .ok()
        .json()["writer_id"]
        .as_i64()
        .unwrap() as i32;

    // Open multiplexed fleet + run watch with Bearer auth.
    let mut resp = auth(
        api.request(Method::POST, "/v1/watch")
            .header("accept", "text/event-stream")
            .json(&json!({"project": "demo", "fleet": true, "runs": ["r1"], "min_interval_ms": 50})),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let _ = read_events_until(&mut resp, Duration::from_secs(5), |ev| matches!(ev, WatchEvent::Hello { .. })).await;

    // Ingest a batch; server emits both RunTick and FleetPatch.
    api.send(auth(api.request(Method::POST, &format!("{RUN}/batches")).json(&json!({
        "attempt": att,
        "writer": writer,
        "seq": 1,
        "series": [{"metric": "train/loss", "steps": [0, 10], "values": [3.0, 2.2]}]
    }))))
    .await
    .ok();

    let got = read_events_until(
        &mut resp,
        Duration::from_secs(5),
        |ev| matches!(ev, WatchEvent::FleetPatch(p) if p.upserts.iter().any(|u| u.name == "r1")),
    )
    .await;
    assert!(got.iter().any(|ev| matches!(ev, WatchEvent::FleetPatch(_))));

    drop(resp);
    api.server.stop().await.unwrap();
}
