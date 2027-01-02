include!("probe.rs");
use trk_viz_data::Client;
use trk_viz_scene::{Link, Scene, Session, link::Screen};

async fn settle(s: &mut Session, scene: &mut Scene) {
    let start = std::time::Instant::now();
    loop {
        s.update(scene, start.elapsed().as_secs_f64());
        if s.is_settled(scene) {
            return;
        }
        assert!(start.elapsed().as_secs() < 8);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn handoff_eval_copy_is_replayable_after_navigation() {
    let api = Api::open();
    for (name, steps) in [("base", 2), ("candidate", 1)] {
        api.request("/v1/projects/lab/runs", Some(json!({"name":name}))).await;
        let run = format!("/v1/projects/lab/runs/{name}");
        let a = api.request(&format!("{run}/attempts"), Some(json!({}))).await["attempt_id"].as_i64().unwrap();
        let w = api.request(&format!("{run}/attempts/{a}/writers"), Some(json!({"label":"w"}))).await;
        for seq in 1..=steps {
            api.request(
                &format!("{run}/batches"),
                Some(json!({"attempt":a, "writer":w["writer_id"], "seq":seq,
                "points":[{"metric":"eval/core/accuracy","step":seq,"value":0.5}]})),
            )
            .await;
        }
    }
    let mut session = Session::new(Client::http(&api.url, None, || ()));
    let mut scene = Scene::open(Link::parse("screen=run&project=lab&run=base"));
    settle(&mut session, &mut scene).await;
    let head = session.snapshot(&scene).unwrap();
    scene.go(Screen::Evals);
    settle(&mut session, &mut scene).await;
    let runs = session.eval_runs(&scene).unwrap();
    let matrix = session.eval_matrix(&scene).unwrap();
    let copy = matrix.mcp_command(scene.project.as_deref(), session.snapshot(&scene));
    eprintln!("UI displays heads {}, {}, prior run head {head}, copied {copy}", runs[0].snapshot, runs[1].snapshot);
    assert_eq!(runs[0].snapshot, head);
    assert!(runs[1].snapshot < head);
    let mut args = json!({"project":"lab","runs":["base@2","candidate@1"],"baseline":"base@2"});
    let (control, _, failed) = api.mcp("eval_matrix", args.clone());
    assert!(!failed, "{control}");
    let prefix = r#"eval_matrix(project="lab", runs=["base@2", "candidate@1"], baseline="base@2""#;
    if copy != format!("{prefix})") {
        assert_eq!(copy, format!("{prefix}, snapshot={head})"));
        args["snapshot"] = json!(head);
    }
    let (answer, _, failed) = api.mcp("eval_matrix", args);
    assert!(!failed, "{answer}");
}

#[tokio::test]
async fn handoff_smoke_only_exercises_ingestion() {
    let api = Api::open();
    let fault = api.root.path().join("segments");
    std::fs::write(&fault, []).unwrap();
    let result = Command::new("python3")
        .arg("-B")
        .arg(std::path::Path::new("examples/log_metrics.py").canonicalize().unwrap())
        .env("TRK_SERVER", &api.url)
        .env_remove("TRK_TOKEN")
        .env("NO_PROXY", "127.0.0.1")
        .current_dir(api.root.path())
        .output()
        .unwrap();
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    let output = String::from_utf8_lossy(&result.stdout);
    let name = output.split_whitespace().next().unwrap().strip_prefix("demo/").unwrap();
    let sql = "SELECT samples FROM metrics WHERE name='loss'";
    let cli = trk(api.root.path()).args(["query", sql, "--format", "json", "--run", name]).output().unwrap();
    assert!(cli.status.success(), "{}", String::from_utf8_lossy(&cli.stderr));
    let cli: Value = serde_json::from_slice(&cli.stdout).unwrap();
    let (mcp, _, bad) = api.mcp("query_sql", json!({"sql":sql,"run":name}));
    assert!(!bad);
    let seal = api.http.post(format!("{}/v1/projects/demo/runs/{name}/seal", api.url)).send().await.unwrap();
    std::fs::remove_file(fault).unwrap();
    eprintln!("{} CLI={cli}, MCP={}, seal={}", output.trim(), mcp["rows"], seal.status());
    assert_eq!(cli[0]["samples"], 10);
    assert_eq!(mcp["rows"][0][0], 10);
    assert_eq!(seal.status().as_u16(), 503);
}
