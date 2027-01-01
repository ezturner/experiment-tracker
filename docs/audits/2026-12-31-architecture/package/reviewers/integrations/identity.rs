include!("probe.rs");

impl Api {
    fn reopen(&mut self) {
        self.process.kill().unwrap();
        self.process.wait().unwrap();
        self.process =
            trk(self.root.path()).args(["serve", "--listen", "127.0.0.1:0"]).stdout(Stdio::piped()).spawn().unwrap();
        let mut line = String::new();
        BufReader::new(self.process.stdout.take().unwrap()).read_line(&mut line).unwrap();
        self.url = line.split_whitespace().find(|s| s.starts_with("http://127.0.0.1:")).unwrap().to_owned();
    }

    async fn intern(&self) {
        let body = json!({"metrics":[{"name":"loss","kind":"scalar"}]});
        self.request("/v1/projects/team--demo/metrics:intern", Some(body)).await;
    }

    async fn new_bucket(&self, entity: &str, project: &str, run: &str) -> Value {
        let q = r#"mutation UpsertBucket($e:String,$p:String,$r:String) {
            upsertBucket(input: {entityName:$e, modelName:$p, name:$r, host:"host"}) {
                bucket { id name project { id } } inserted
            }
        }"#;
        self.request("/graphql", Some(json!({"query":q,"variables":{"e":entity,"p":project,"r":run}})))
            .await["data"]["upsertBucket"].clone()
    }
}

// This records older stores' behavior. A migration should preserve their IDs when verified.
#[tokio::test]
async fn identity_legacy_native_intern_and_compat_restart_in_both_orders() {
    for native_first in [true, false] {
        let mut api = Api::open();
        if native_first {
            api.intern().await;
        }
        let made = api.init().await;
        if !native_first {
            api.intern().await;
        }
        api.history(0, &[3, 2], false).await;
        let d = api.request(RUN, None).await;
        let pid = d["run"]["project"].clone();
        let wid = d["writers"][0]["id"].as_i64().unwrap();
        let id = d["run"]["id"].as_i64().unwrap();
        assert_eq!(made["bucket"]["id"], format!("run-{id}"));
        api.reopen();
        let projects = api.request("/v1/projects", None).await;
        let p = &projects["projects"][0];
        assert_eq!(p["id"], pid);
        assert_eq!(p["org"], if native_first { "local" } else { "team" });
        assert_eq!(p["slug"], "team--demo");
        let status = api.status().await;
        assert_eq!(status["id"], made["bucket"]["id"]);
        assert_eq!(status["historyLineCount"], 2);
        api.init().await;
        api.history(2, &[1], false).await;
        let d = api.request(RUN, None).await;
        assert_eq!(d["attempts"].as_array().unwrap().len(), 2);
        assert_eq!(d["writers"].as_array().unwrap().len(), 1);
        assert_eq!(d["writers"][0]["id"], wid);
        assert_eq!(d["metrics"][0]["samples"], 3);
        let events: Vec<_> = d["events"].as_array().unwrap().iter().filter(|e| e["kind"] == "restart").collect();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["attempt"], d["attempts"][1]["id"]);
        eprintln!("native first={native_first}, project={p}, writer={wid}, run={id}, restart={} ", events[0]);
    }
}

#[tokio::test]
async fn identity_native_attempt_token_survives_reopen() {
    let mut api = Api::open();
    api.request("/v1/projects/team--demo/runs", Some(json!({"name":"r"}))).await;
    let token = json!({"client_attempt_token":"first"});
    let path = format!("{RUN}/attempts");
    let first = api.request(&path, Some(token.clone())).await;
    api.reopen();
    let second = api.request(&path, Some(token)).await;
    eprintln!("native token before={first}, replay={second}");
    assert_eq!(first, second);
    let d = api.request(RUN, None).await;
    assert_eq!(d["attempts"].as_array().unwrap().len(), 1);
    assert_eq!(d["attempts"][0]["client_token"], "first");
}

#[tokio::test]
async fn identity_distinct_graphql_projects_get_distinct_ids() {
    let api = Api::open();
    let a = api.new_bucket("team-a", "demo", "r").await;
    let b = api.new_bucket("team", "a-demo", "r").await;
    let ps = api.request("/v1/projects", None).await;
    eprintln!("projects={ps}, a={a}, b={b}");
    assert_eq!(ps["projects"].as_array().unwrap().len(), 2);
    assert_ne!(a["bucket"]["id"], b["bucket"]["id"]);
    assert_ne!(a["bucket"]["project"]["id"], b["bucket"]["project"]["id"]);
}

#[tokio::test]
async fn identity_raw_run_and_literal_display_slug_distinct() {
    let mut api = Api::open();
    let a = api.new_bucket("team", "demo", "my run").await;
    api.reopen();
    let (runs, _, failed) = api.mcp("list_runs", json!({}));
    assert!(!failed);
    let slug = runs["rows"][0][0].as_str().unwrap();
    let b = api.new_bucket("team", "demo", slug).await;
    eprintln!("first raw name={a}, native spelling={slug}, second raw name={b}");
    assert_ne!(a["bucket"]["id"], b["bucket"]["id"]);
}
