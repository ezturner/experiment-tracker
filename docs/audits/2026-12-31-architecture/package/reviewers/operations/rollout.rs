// A focused rollout canary. Exercise the same ten rows as examples/log_metrics.py.
use serde_json::{Value, json};
use trk_core::api::headers::{PATH, ROWS};
use trk_store::{Mode, StoreConfig};

#[tokio::test]
async fn cold_scan_after_explicit_seal() {
    canary(false).await;
}
#[tokio::test]
async fn seal_before_finish_rejects_a_bad_segment_store() {
    canary(true).await;
}

async fn canary(block: bool) {
    let dir = tempfile::tempdir_in(std::path::Path::new(file!()).parent().unwrap()).unwrap();
    let cfg = StoreConfig::new(Mode::File, dir.path());
    let start = async || {
        trk_server::start(
            cfg.clone(),
            trk_server::Options { listen: "127.0.0.1:0".parse().unwrap(), ..Default::default() },
        )
        .await
        .unwrap()
    };
    let server = start().await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let base = format!("http://{}/v1/projects/demo/runs", server.addr);
    let send = async |path: &str, body: Value| {
        client
            .post(format!("{base}{path}"))
            .json(&body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    };
    send("", json!({"name":"example"})).await;
    let a = send("/example/attempts", json!({"client_attempt_token":"first"})).await["attempt_id"].clone();
    let w = send(&format!("/example/attempts/{a}/writers"), json!({"label":"trainer"})).await["writer_id"].clone();
    let points: Vec<_> = (0..10).map(|s| json!({"metric":"loss","step":s,"value":1./(s+1) as f64})).collect();
    let batch = json!({"attempt":a,"writer":w,"seq":1,"points":points});
    send("/example/batches", batch.clone()).await;
    assert_eq!(send("/example/batches", batch).await["duplicate"], true);
    let fault = dir.path().join("segments");
    if block {
        std::fs::write(&fault, []).unwrap();
    }
    let seal = client.post(format!("{base}/example/seal")).send().await.unwrap();
    eprintln!("pre-finish seal={}", seal.status());
    if block {
        assert_eq!(seal.status().as_u16(), 503);
        std::fs::remove_file(fault).unwrap();
        server.stop().await.unwrap();
        return;
    }
    assert_eq!(seal.error_for_status().unwrap().json::<Value>().await.unwrap()["sealed"], 1);
    client
        .patch(format!("{base}/example"))
        .json(&json!({"state":"finished"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    server.stop().await.unwrap();
    let reopened = start().await;
    let scan = client
        .post(format!("http://{}/v1/projects/demo/runs/example/query", reopened.addr))
        .json(&json!({"kind":"scan","metric":"loss"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    eprintln!("cold scan path={:?} rows={:?}", scan.headers()[PATH], scan.headers()[ROWS]);
    assert_eq!(scan.headers()[PATH], "byte_range_exact");
    assert_eq!(scan.headers()[ROWS], "10");
    let (b, _) = trk_core::ipc::read_file(&scan.bytes().await.unwrap()).unwrap();
    let actual = trk_core::table::json(&b);
    assert_eq!(actual.len(), 10);
    for (a, p) in actual.iter().zip(&points) {
        assert_eq!(a["step"], p["step"]);
        assert!((a["value"].as_f64().unwrap() - p["value"].as_f64().unwrap()).abs() < 1e-14);
    }
    reopened.stop().await.unwrap();
}
