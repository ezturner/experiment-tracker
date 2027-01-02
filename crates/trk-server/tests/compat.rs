//! Replay requests observed from client 0.32.0 against a local server.

use trk_compat::wire;

mod common;

use arrow_array::{Array, cast::AsArray, types::*};
use common::*;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use std::io::Write;
use trk_core::api::CreateRun;
use trk_server::Options;

const UPSERT: &str = "mutation UpsertBucket($id: String, $name: String, $project: String, $entity: String, \
    $groupName: String, $displayName: String, $notes: String, $commit: String, $config: JSONString, $host: String, \
    $program: String, $jobType: String, $state: String, $tags: [String!], $summaryMetrics: JSONString) { \
    upsertBucket(input: {id: $id, name: $name, groupName: $groupName, modelName: $project, entityName: $entity, \
    displayName: $displayName, notes: $notes, config: $config, commit: $commit, host: $host, jobProgram: $program, \
    jobType: $jobType, state: $state, tags: $tags, summaryMetrics: $summaryMetrics}) { \
    bucket { id name displayName config historyLineCount project { id name entity { id name } } } inserted } }";
const RESUME: &str = "query RunResumeStatus($project: String, $entity: String, $name: String!) { \
    model(name: $project, entityName: $entity) { id name entity { id name } bucket(name: $name, missingOk: true) { \
    id name summaryMetrics displayName historyLineCount eventsLineCount logLineCount historyTail eventsTail config \
    tags CONFIG_FIELD(keys: [\"t\"]) } } }";
const STREAM: &str = "/files/team/demo/abc/file_stream";
const RUN_PATH: &str = "/v1/projects/team--demo/runs/abc";

async fn gql(api: &Api, query: &str, variables: Value) -> Value {
    let r = api.post("/graphql", json!({ "query": query, "variables": variables })).await.ok().json();
    assert!(r.get("errors").is_none(), "{r}");
    r["data"].clone()
}

/// A process starts: only this upsert names the host.
async fn init(api: &Api) -> Value {
    let config = json!({ "lr": { "value": 3e-4 }, (wire::INTERNAL): { "value": { "t": {} } } }).to_string();
    let vars = json!({ "name": "abc", "project": "demo", "entity": "team", "displayName": "first", "host": "box",
        "program": "train.py --api-key hunter2", "config": config, "tags": ["a"], "groupName": "g", "jobType": "train" });
    gql(api, UPSERT, vars).await["upsertBucket"].clone()
}

fn history(offset: i64, lines: &[&str]) -> Value {
    json!({ "files": { (wire::HISTORY): { "offset": offset, "content": lines } } })
}

async fn values(api: &Api, metric: &str) -> Vec<(i64, f64)> {
    let t = api.query(RUN_PATH, json!({ "kind": "scan", "metric": metric, "precision": "exact" })).await.table();
    let v = t.column_by_name("value").unwrap();
    let v = arrow_cast(v);
    let steps = t.column_by_name("step").unwrap().as_primitive::<Int64Type>().values().to_vec();
    steps.into_iter().zip(v).collect()
}

fn arrow_cast(v: &dyn Array) -> Vec<f64> {
    let at = |i: usize| match v.data_type() {
        _ if v.is_null(i) => f64::NAN,
        arrow_schema::DataType::Float32 => f64::from(v.as_primitive::<Float32Type>().value(i)),
        _ => v.as_primitive::<Float64Type>().value(i),
    };
    (0..v.len()).map(at).collect()
}

both_modes!(a_run_from_start_to_finish, env, {
    let api = env.serve(Options::default()).await;
    let probe = "query { viewer { id entity username flags teams { edges { node { name } } } } \
        serverInfo { cliVersionInfo latestLocalVersionInfo { outOfDate } features { name isEnabled } } }";
    let d = gql(&api, probe, json!({})).await;
    assert_eq!((&d["viewer"]["entity"], &d["serverInfo"]["features"]), (&json!("local"), &json!([])));
    let resume = RESUME.replace("CONFIG_FIELD", wire::CONFIG);
    let missing = json!({ "project": "demo", "entity": "team", "name": "abc" });
    assert_eq!(gql(&api, &resume, missing.clone()).await["model"]["bucket"], Value::Null);

    let made = init(&api).await;
    assert_eq!((&made["inserted"], &made["bucket"]["name"]), (&json!(true), &json!("abc")));
    assert_eq!(made["bucket"]["project"]["entity"]["name"], "team");
    assert_eq!(made["bucket"]["historyLineCount"], 0);

    let lines = [
        r#"{"_step":0,"_timestamp":1700000000.25,"loss":2.5,"nested":{"a":1},"ok":true,"text":"x","img":{"_type":"image-file"}}"#,
        r#"{"_step":1,"_timestamp":1700000001,"loss":NaN,"big":-Infinity}"#,
    ];
    let mut post = history(0, &lines);
    let event = json!({"system.gpu.0.gpu": 97, "_timestamp": 1700000000.5, "_runtime": 1, (wire::INTERNAL): true});
    post["files"][wire::EVENTS] = json!({ "offset": 0, "content": [event.to_string()] });
    post["files"][wire::SUMMARY] =
        json!({ "offset": 0, "content": [r#"{"loss":NaN,"low":-Infinity,"best":{"acc":0.5},"_runtime":12.5}"#] });
    assert!(api.post(STREAM, post).await.ok().json().get("limits").is_some());

    // The first two lines arrived, but the answer was lost: they come again with a third.
    let more = [lines[0], lines[1], r#"{"_step":2,"loss":1.5}"#];
    api.post(STREAM, history(0, &more)).await.ok();
    // Heartbeats carry nothing.
    api.post(STREAM, json!({})).await.ok();
    let loss = values(&api, "loss").await;
    assert_eq!((loss.len(), loss[0], loss[2]), (3, (0, 2.5), (2, 1.5)));
    assert!(loss[1].1.is_nan());
    assert_eq!(values(&api, "nested.a").await, [(0, 1.0)]);
    assert_eq!(values(&api, "ok").await, [(0, 1.0)]);
    assert_eq!(values(&api, "big").await, [(1, f64::NEG_INFINITY)]);
    let stats = api.get("/v1/stats").await.json();
    assert_eq!(stats["engine"]["batches"], 4, "three lines and one hardware sample, each stored once");
    let gpu = api.query(RUN_PATH, json!({ "kind": "scan", "metric": "system.gpu.0.gpu" })).await.table();
    assert_eq!(gpu.column_by_name("time_ms").unwrap().as_primitive::<Int64Type>().value(0), 1_700_000_000_500);

    // A later upsert changes what it names and nothing else.
    let edit = json!({ "name": "abc", "project": "demo", "entity": "team", "config": r#"{"epochs":{"value":3}}"# });
    assert_eq!(gql(&api, UPSERT, edit).await["upsertBucket"]["inserted"], false);
    api.post(STREAM, json!({ "files": {}, "complete": true, "exitcode": 0 })).await.ok();
    api.post(STREAM, json!({ "files": {}, "complete": true, "exitcode": 0 })).await.ok();
    let d = api.get(RUN_PATH).await.ok().json();
    let run = &d["run"];
    assert_eq!(
        (&run["state"], &run["display_name"], &run["group"]),
        (&json!("finished"), &json!("first"), &json!("g"))
    );
    assert_eq!(run["config"], json!({ "lr": 3e-4, "epochs": 3 }));
    assert_eq!(run["command"], "train.py --api-key [redacted]");
    assert_eq!((&run["summary"]["loss"]["sum"], &run["summary"]["best.acc"]["sum"]), (&json!("NaN"), &json!(0.5)));
    let attempts = d["attempts"].as_array().unwrap();
    assert_eq!((attempts.len(), &attempts[0]["exit_reason"]), (1, &json!("finished")));
    assert!(attempts[0]["ended_at"].is_i64());

    // Resuming continues the line numbers and the steps, as a second attempt.
    let b = gql(&api, &resume, missing).await["model"]["bucket"].clone();
    assert_eq!(b["historyLineCount"], 3);
    let summary: Value = serde_json::from_str(b["summaryMetrics"].as_str().unwrap()).unwrap();
    // The newest logged values join what was sent here at the next refresh of the runs table.
    let want = json!({ "loss": "NaN", "low": "-Infinity", "best.acc": 0.5, "_runtime": 12.5, "_step": 2 });
    for (key, value) in want.as_object().unwrap() {
        assert_eq!(&summary[key], value, "{key}: what is no number is named, not dropped: {summary}");
    }
    let tail: Vec<String> = serde_json::from_str(b["historyTail"].as_str().unwrap()).unwrap();
    assert_eq!(serde_json::from_str::<Value>(&tail[0]).unwrap()["_step"], 2);
    assert_eq!(serde_json::from_str::<Value>(b["config"].as_str().unwrap()).unwrap()["lr"]["value"], 3e-4);
    init(&api).await;
    api.post(STREAM, history(3, &[r#"{"_step":3,"loss":1}"#])).await.ok();
    api.post(STREAM, json!({ "complete": true, "exitcode": 1 })).await.ok();
    assert_eq!(values(&api, "loss").await.len(), 4);
    let d = api.get(RUN_PATH).await.ok().json();
    assert_eq!((&d["run"]["state"], d["attempts"].as_array().unwrap().len()), (&json!("failed"), 2));

    // The same id without resuming starts over; the old data stays in its attempt.
    init(&api).await;
    api.post(STREAM, history(0, &[r#"{"_step":0,"loss":7}"#])).await.ok();
    assert_eq!(values(&api, "loss").await, [(0, 7.0)]);
    let all = api.query(RUN_PATH, json!({ "kind": "scan", "metric": "loss", "view": "all_attempts" })).await.table();
    assert_eq!(all.num_rows(), 5);
    api.server.stop().await.unwrap();
});

both_modes!(a_retry_works_after_a_restart_too, env, {
    let api = env.serve(Options::default()).await;
    init(&api).await;
    let line = |i: i64| format!(r#"{{"_step":{i},"loss":{}}}"#, i as f64 / 7.0);
    // More lines than a writer keeps receipts for, as an offline sync sends them.
    let lines: Vec<String> = (0..6000).map(line).collect();
    let all: Vec<&str> = lines.iter().map(String::as_str).collect();
    api.post(STREAM, history(0, &all[..5000])).await.ok();
    api.server.stop().await.unwrap();
    let api = env.serve(Options::default()).await;
    api.post(STREAM, history(0, &all)).await.ok();
    let got = values(&api, "loss").await;
    assert_eq!(got.len(), 6000);
    assert!(got.iter().enumerate().all(|(i, v)| *v == (i as i64, i as f64 / 7.0)));
    assert_eq!(api.get("/v1/stats").await.json()["engine"]["batches"], 1000);
    api.server.stop().await.unwrap();
});

#[tokio::test(flavor = "multi_thread")]
async fn files_come_back_to_this_server_with_the_callers_token() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let token = "a-long-enough-secret";
    let api = env.serve(Options { token: Some(token.into()), ..Options::default() }).await;
    let auth = |r: reqwest::RequestBuilder| r.basic_auth("api", Some(token));
    let post = async |query: &str, vars: Value| {
        let r = api.request(Method::POST, "/graphql").json(&json!({ "query": query, "variables": vars }));
        api.send(auth(r)).await.ok().json()
    };
    let vars = json!({ "name": "my run", "project": "my project", "host": "h" });
    post(UPSERT, vars).await;
    let q = "mutation CreateRunFiles($entity: String!, $project: String!, $run: String!, $files: [String!]!) { \
        createRunFiles(input: {entityName: $entity, projectName: $project, runName: $run, files: $files}) { \
        runID uploadHeaders files { name uploadUrl } } }";
    let names = ["config.yaml", "media/a b.png", "../../escape", wire::METADATA];
    let made = post(q, json!({ "entity": "local", "project": "my project", "run": "my run", "files": names })).await;
    let made = &made["data"]["createRunFiles"];
    let (name, value) = made["uploadHeaders"][0].as_str().unwrap().split_once(':').unwrap();
    let put = async |i: usize, body: &str, with_auth: bool| {
        let r = api.http.put(made["files"][i]["uploadUrl"].as_str().unwrap()).body(body.to_owned());
        api.send(if with_auth { r.header(name, value) } else { r }).await.status
    };
    assert_eq!(put(0, "a: 1\n", false).await, StatusCode::UNAUTHORIZED);
    assert_eq!(put(0, "a: 1\n", true).await, StatusCode::OK);
    assert_eq!(put(1, "png", true).await, StatusCode::OK);
    assert!(put(2, "x", true).await.is_client_error());
    assert_eq!(put(3, r#"{"args":["--api-key","hunter2"]}"#, true).await, StatusCode::OK);
    let saved = env.dir.path().join("data/files/1");
    assert_eq!(std::fs::read_to_string(saved.join("config.yaml")).unwrap(), "a: 1\n");
    assert_eq!(std::fs::read_to_string(saved.join("media/a b.png")).unwrap(), "png");
    assert!(!std::fs::read_to_string(saved.join(wire::METADATA)).unwrap().contains("hunter2"));
    assert!(!env.dir.path().join("escape").exists() && !env.dir.path().join("data/escape").exists());
    api.server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn what_is_not_supported_says_so() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let api = env.serve(Options::default()).await;
    init(&api).await;
    let post = |query: &str| api.post("/graphql", json!({ "query": query }));

    // Losing data must look like a failure, and one the client does not retry.
    let r = post(r#"mutation { deleteOrganization(input: {entityName: "team"}) { success } }"#).await;
    assert!(r.error(501, "Unsupported").contains("deleteOrganization"));
    // Saving a chart layout may fail without stopping a script.
    let r = post(r#"mutation { upsertView(input: {name: "x"}) { view { id } } }"#).await.ok().json();
    assert_eq!(
        (&r["data"]["upsertView"], &r["errors"][0]["extensions"]["code"]),
        (&Value::Null, &json!("Unsupported"))
    );
    let r = post(r#"{ project(name: "demo", entityName: "team") { id runs(first: 5) { edges { node { id } } } } }"#)
        .await
        .ok()
        .json();
    assert!(r["errors"][0]["message"].as_str().unwrap().contains("runs"), "{r}");
    assert!(r["data"]["project"]["id"].is_string());

    for bad in ["", "{", "query { a(", "subscription { a }"] {
        post(bad).await.error(400, "Invalid");
    }
    api.post("/graphql", json!(3)).await.error(400, "Invalid");
    api.post(STREAM, json!({ "files": 3 })).await.error(400, "Invalid");
    api.post(STREAM, history(-1, &[])).await.error(400, "Invalid");
    api.post("/files/team/demo/ghost/file_stream", json!({})).await.error(404, "NotFound");

    // One bad line or value never costs the good ones around it.
    let odd = ["not json", r#"{"_step":-4,"loss":1}"#, r#"{"_step":5,"loss":1,"":2,"t":[1]}"#, "[]", r#"{"_step":6}"#];
    api.post(STREAM, history(0, &odd)).await.ok();
    assert_eq!(values(&api, "loss").await, [(5, 1.0)]);

    // Two processes writing one run would overwrite each other's lines.
    let r = api.post(STREAM, history(2, &[r#"{"_step":5,"loss":2}"#])).await;
    assert!(r.error(409, "Conflict").contains("shared"));
    assert_eq!(values(&api, "loss").await, [(5, 1.0)]);

    // A name that already means something else keeps its meaning.
    let intern = json!({ "metrics": [{ "name": "hist", "kind": "fixed_counts" }] });
    api.post("/v1/projects/team--demo/metrics:intern", intern).await.ok();
    api.post(STREAM, history(5, &[r#"{"_step":9,"hist":4}"#])).await.ok();
    assert_eq!(values(&api, &format!("{}hist", wire::CONFLICT_PREFIX)).await, [(9, 4.0)]);

    let mut gz = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
    gz.write_all(history(6, &[r#"{"_step":10,"loss":3}"#]).to_string().as_bytes()).unwrap();
    let r = api.request(Method::POST, STREAM).header("content-encoding", "gzip").body(gz.finish().unwrap());
    api.send(r).await.ok();
    assert_eq!(values(&api, "loss").await, [(5, 1.0), (10, 3.0)]);

    let alert = r#"mutation { notifyScriptableRunAlert(input: {entityName: "team", projectName: "demo", runName: "abc", title: "hot", text: "x", severity: WARN}) { success } }"#;
    assert_eq!(gql(&api, alert, json!({})).await["notifyScriptableRunAlert"]["success"], true);
    let events = api.get(&format!("{RUN_PATH}/events")).await.json();
    assert!(events.as_array().unwrap().iter().any(|e| e["kind"] == "alert" && e["detail"]["title"] == "hot"));
    api.server.stop().await.unwrap();
}

/// A process starts under these names. Returns the whole answer, errors included.
async fn start(api: &Api, entity: &str, project: &str, name: &str) -> Value {
    let vars = json!({ "name": name, "project": project, "entity": entity, "displayName": format!("{entity}/{project}/{name}"),
        "host": "box" });
    api.post("/graphql", json!({ "query": UPSERT, "variables": vars })).await.ok().json()
}

/// The name belongs to somebody else: said in the answer, where the client does not retry it.
fn assert_taken(answer: &Value, owner: &str) {
    assert_eq!(answer["data"]["upsertBucket"], Value::Null, "{answer}");
    assert_eq!(answer["errors"][0]["extensions"]["code"], "Conflict");
    let message = answer["errors"][0]["message"].as_str().unwrap();
    assert!(message.contains(owner), "{message}");
}

both_modes!(names_that_share_a_path_stay_apart, env, {
    let mut api = env.serve(Options::default()).await;
    for (first, second) in [(["team", "demo"], ["local", "team--demo"]), (["local", "a--b--c"], ["a--b", "c"])] {
        let path = format!("/v1/projects/{}/runs/r", if first[0] == "team" { "team--demo" } else { "a--b--c" });
        let made = start(&api, first[0], first[1], "r").await["data"]["upsertBucket"].clone();
        assert_eq!(made["inserted"], true, "{made}");
        let own = format!("/files/{}/{}/r", first[0], first[1]);
        let end = json!({ "files": history(0, &[r#"{"loss":3}"#])["files"], "complete": true });
        api.post(&format!("{own}/file_stream"), end).await.ok();

        // Names are remembered with the store, not by this process.
        api.server.stop().await.unwrap();
        api = env.serve(Options::default()).await;
        let before = api.get(&path).await.ok().json();
        assert_eq!((&before["run"]["external_name"], &before["run"]["state"]), (&json!("r"), &json!("finished")));
        assert_taken(&start(&api, second[0], second[1], "r").await, &first.join("/"));
        assert_taken(&start(&api, second[0], second[1], "other").await, &first.join("/"));
        let other = format!("/files/{}/{}/r", second[0], second[1]);
        api.post(&format!("{other}/file_stream"), history(1, &[r#"{"loss":9}"#])).await.error(409, "Conflict");
        let put = api.request(Method::PUT, &format!("{other}/upload/config.yaml")).body("a: 1");
        api.send(put).await.error(409, "Conflict");
        let resume = RESUME.replace("CONFIG_FIELD", wire::CONFIG);
        let vars = json!({ "project": second[1], "entity": second[0], "name": "r" });
        let r = api.post("/graphql", json!({ "query": resume, "variables": vars })).await.ok().json();
        assert_eq!(r["errors"][0]["extensions"]["code"], "Conflict", "{r}");
        let alert = format!(
            r#"mutation {{ notifyScriptableRunAlert(input: {{entityName: "{}", projectName: "{}", runName: "r", title: "x"}}) {{ success }} }}"#,
            second[0], second[1]
        );
        let r = api.post("/graphql", json!({ "query": alert })).await.ok().json();
        assert_eq!(r["errors"][0]["extensions"]["code"], "Conflict", "{r}");
        assert_eq!(api.get(&path).await.ok().json(), before, "nothing of it reached the first run");

        // Whoever had the name goes on as before, and so does the native API.
        let again = start(&api, first[0], first[1], "r").await["data"]["upsertBucket"].clone();
        assert_eq!((&again["inserted"], &again["bucket"]["id"]), (&json!(false), &made["bucket"]["id"]));
        api.post(&path.replace("/runs/r", "/runs"), json!({ "name": "r" })).await.ok();
    }

    // Run names, in both orders. `my run` is stored under a readable name with a hash.
    for spaced_first in [true, false] {
        let project = format!("runs-{spaced_first}");
        let names = ["my run", "my-run-7dcbb3"];
        let [first, second] = if spaced_first { names } else { [names[1], names[0]] };
        assert_eq!(start(&api, "local", &project, first).await["data"]["upsertBucket"]["inserted"], true);
        assert_taken(&start(&api, "local", &project, second).await, first);
        let d = api.get(&format!("/v1/projects/{project}/runs/my-run-7dcbb3")).await.ok().json();
        assert_eq!(d["run"]["display_name"], format!("local/{project}/{first}"));
    }

    // Two projects whose names only look alike when joined with a dash.
    let id = async |entity: &str, project: &str| {
        start(&api, entity, project, "r").await["data"]["upsertBucket"]["bucket"]["project"]["id"].clone()
    };
    assert_ne!(id("team-a", "demo").await, id("team", "a-demo").await);
    api.server.stop().await.unwrap();
});

both_modes!(projects_from_before_names_were_kept_still_resume, env, {
    let api = env.serve(Options::default()).await;
    // What the native API and earlier releases of this adapter left behind.
    let old = async |org: &str, slug: &str, client: Value| {
        let store = &api.server.store;
        let project = store.runs.ensure_project(org, slug).await.unwrap().id;
        let new = CreateRun { name: "r".into(), host_meta: client, ..CreateRun::default() };
        store.create_run(project, new).await.unwrap().run_id
    };
    let compat = || json!({ "client": "compat" });
    let cases = [
        // The stored entity says whose project it is, and a local one needs no entity.
        (old("team", "team--demo", compat()).await, ["team", "demo"]),
        (old("local", "plain", compat()).await, ["local", "plain"]),
        (old("local", "plain2", compat()).await, ["", "plain2"]),
        // Nobody but the native API was here, so the first client to ask may have it.
        (old("local", "team--native", json!({})).await, ["team", "native"]),
        (old("marin", "east", compat()).await, ["local", "east"]),
        // Its path spells out the local name, whoever created it.
        (old("local", "team--unclear", compat()).await, ["local", "team--unclear"]),
    ];
    for (id, [entity, project]) in cases {
        // A process that outlived the upgrade sends lines without starting again.
        let stream = format!("/files/{}/{project}/r/file_stream", if entity.is_empty() { "local" } else { entity });
        api.post(&stream, history(0, &[r#"{"loss":1}"#])).await.ok();
        let made = start(&api, entity, project, "r").await["data"]["upsertBucket"].clone();
        assert_eq!(
            (&made["inserted"], &made["bucket"]["id"]),
            (&json!(false), &json!(format!("run-{id}"))),
            "{project}"
        );
    }

    // These may belong to somebody else. The answer says how to go on with them all the same.
    old("local", "team--mixed", compat()).await;
    assert_taken(&start(&api, "team", "mixed", "r").await, "entity 'local' and project 'team--mixed'");
    old("team", "team--other", compat()).await;
    assert_taken(&start(&api, "local", "team--other", "r").await, "entity 'team' and project 'other'");
    for project in ["team--mixed", "team--other"] {
        let d = api.get(&format!("/v1/projects/{project}/runs/r")).await.ok().json();
        assert_eq!((&d["attempts"], &d["run"]["version"]), (&json!([]), &json!(1)), "{d}");
    }
    api.server.stop().await.unwrap();
});

async fn attempts_and_restarts(api: &Api) -> (usize, usize) {
    let d = api.get(RUN_PATH).await.ok().json();
    let restarts = d["events"].as_array().unwrap().iter().filter(|e| e["kind"] == "restart").count();
    (d["attempts"].as_array().unwrap().len(), restarts)
}

/// What a process that resumes is told: how many lines there are, and the last step.
async fn resume_point(api: &Api) -> (i64, i64) {
    let vars = json!({ "project": "demo", "entity": "team", "name": "abc" });
    let b = gql(api, &RESUME.replace("CONFIG_FIELD", wire::CONFIG), vars).await["model"]["bucket"].clone();
    let tail: Vec<String> = serde_json::from_str(b["historyTail"].as_str().unwrap()).unwrap();
    let step = serde_json::from_str::<Value>(&tail[0]).unwrap()["_step"].as_i64().unwrap();
    (b["historyLineCount"].as_i64().unwrap(), step)
}

both_modes!(a_startup_sent_again_is_one_restart, env, {
    let api = env.serve(Options::default()).await;
    init(&api).await;
    api.post(STREAM, history(0, &[r#"{"loss":3}"#, r#"{"loss":2}"#])).await.ok();
    // The answer was lost, or is slow: the same startup comes again before its first line.
    let (a, b) = tokio::join!(init(&api), init(&api));
    assert_eq!((&a, &b), (&b, &init(&api).await));
    assert_eq!(attempts_and_restarts(&api).await, (2, 1));
    // The new attempt is empty, so the lines to continue from are still those before it.
    assert_eq!(resume_point(&api).await, (2, 1));
    api.server.stop().await.unwrap();
    let api = env.serve(Options::default()).await;
    init(&api).await;
    assert_eq!((attempts_and_restarts(&api).await, resume_point(&api).await), ((2, 1), (2, 1)));
    api.post(STREAM, history(2, &[r#"{"loss":1}"#])).await.ok();
    assert_eq!(values(&api, "loss").await, [(0, 3.0), (1, 2.0), (2, 1.0)]);

    // Hardware samples are data too. A process that starts after them has its own line numbers.
    let sample = |v: i64, more: Value| {
        let row = json!({ "system.cpu": v, "_timestamp": 1_700_000_000 + v }).to_string();
        let mut post = json!({ "files": { (wire::EVENTS): { "offset": 0, "content": [row] } } });
        post.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        post
    };
    init(&api).await;
    api.post(STREAM, sample(1, json!({}))).await.ok();
    init(&api).await;
    api.post(STREAM, sample(2, json!({ "complete": true }))).await.ok();
    assert_eq!(attempts_and_restarts(&api).await, (4, 3));
    // An ended attempt takes no more lines, even if it never had any.
    init(&api).await;
    api.post(STREAM, json!({ "complete": true })).await.ok();
    init(&api).await;
    assert_eq!(attempts_and_restarts(&api).await, (6, 5));
    api.server.stop().await.unwrap();
});

both_modes!(a_shorter_rerun_resumes_from_its_own_lines, env, {
    let api = env.serve(Options::default()).await;
    init(&api).await;
    api.post(STREAM, history(0, &[r#"{"loss":4}"#, r#"{"loss":3}"#, r#"{"loss":2}"#])).await.ok();
    init(&api).await;
    api.post(STREAM, history(0, &[r#"{"loss":6}"#])).await.ok();
    assert_eq!(resume_point(&api).await, (1, 0));
    api.post(STREAM, json!({ "complete": true })).await.ok();
    assert_eq!(init(&api).await["bucket"]["historyLineCount"], 1);
    // Without a step of its own, a line counts from the offset the client was given.
    api.post(STREAM, history(1, &[r#"{"loss":5}"#])).await.ok();
    assert_eq!(values(&api, "loss").await, [(0, 6.0), (1, 5.0)]);
    api.server.stop().await.unwrap();
});

both_modes!(file_stream_persists_output_log_chunks_with_redaction_and_retry_dedup, env, {
    let api = env.serve(Options::default()).await;
    init(&api).await;

    let log_post =
        |offset: i64, lines: &[&str]| json!({ "files": { "output.log": { "offset": offset, "content": lines } } });

    // Initial two lines including a secret token.
    api.post(STREAM, log_post(0, &["epoch 1 started\n", "api_key=sk-compat-secret-1234567890\n"])).await.ok();
    // Exact retry at offset 0 -> must not duplicate.
    api.post(STREAM, log_post(0, &["epoch 1 started\n", "api_key=sk-compat-secret-1234567890\n"])).await.ok();
    // Extended retry from offset 0 with one new appended line -> only the new suffix should be stored.
    api.post(STREAM, log_post(0, &["epoch 1 started\n", "api_key=sk-compat-secret-1234567890\n", "epoch 1 done\n"]))
        .await
        .ok();
    // Next normal chunk at offset 3.
    api.post(STREAM, log_post(3, &["epoch 2 started\n"])).await.ok();

    // Out-of-order chunks: offset 10 arrives before offset 6 -> both must be preserved!
    api.post(STREAM, log_post(10, &["later offset 10\n"])).await.ok();
    api.post(STREAM, log_post(6, &["earlier offset 6\n"])).await.ok();

    let page = api.get(&format!("{RUN_PATH}/logs")).await.ok().json();
    let lines = page["lines"].as_array().unwrap();
    let texts: Vec<&str> = lines.iter().map(|l| l["text"].as_str().unwrap()).collect();
    assert_eq!(texts.len(), 6, "expected 6 deduplicated lines, got {texts:?}");
    assert_eq!(texts[0], "epoch 1 started");
    assert!(!texts[1].contains("sk-compat-secret-1234567890"), "{texts:?}");
    assert!(texts[1].contains("[redacted]"), "{texts:?}");
    assert_eq!(texts[2], "epoch 1 done");
    assert_eq!(texts[3], "epoch 2 started");
    assert!(texts.contains(&"later offset 10"), "{texts:?}");
    assert!(texts.contains(&"earlier offset 6"), "{texts:?}");
    api.server.stop().await.unwrap();
});

both_modes!(compat_media_structured_types_and_live_console_logs, env, {
    let api = env.serve(Options::default()).await;
    init(&api).await;

    // Stream scalars, histograms (bins + packedBins), inline table, image/gallery media, lists, text, and live output.log.
    let line0 = json!({
        "_step": 0,
        "_timestamp": 1700000000.0,
        "loss": 1.2,
        "grad_hist": { "_type": "histogram", "bins": [0.0, 1.0, 2.0], "values": [5, 9] },
        "weight_hist": { "_type": "histogram", "packedBins": { "min": -1.0, "size": 0.5, "count": 2 }, "values": [3, 7] },
        "eval_table": { "_type": "table", "columns": ["id", "score"], "data": [[1, 0.9], [2, 0.4]] },
        "sample_img": { "_type": "image-file", "path": "media/images/sample.png", "width": 64, "height": 64 },
        "tokens": [10, 20, 30],
        "prompt": "train --api-key hunter2"
    })
    .to_string();
    let post = json!({
        "files": {
            (wire::HISTORY): { "offset": 0, "content": [line0] },
            "output.log": { "offset": 0, "content": ["epoch 0 loss=1.2\n", "HF_TOKEN=hunter2\n"] }
        }
    });
    api.post(STREAM, post.clone()).await.ok();
    // Overlapping retry of both history and output.log must not duplicate events or log lines.
    let retry = json!({
        "files": {
            (wire::HISTORY): { "offset": 0, "content": [line0] },
            "output.log": { "offset": 1, "content": ["HF_TOKEN=hunter2\n", "epoch 1 loss=0.8\n"] }
        }
    });
    api.post(STREAM, retry).await.ok();

    // Histograms became native FixedCounts metrics + Histogram schemas.
    let detail = api.get(RUN_PATH).await.ok().json();
    let schemas = detail["schemas"].as_array().unwrap();
    assert!(schemas.iter().any(|s| s["type"] == "histogram" && s["edges"] == json!([0.0, 1.0, 2.0])), "{schemas:?}");
    let metrics = detail["metrics"].as_array().unwrap();
    assert!(metrics.iter().any(|m| m["name"] == "grad_hist" && m["kind"] == "fixed_counts"), "{metrics:?}");
    assert!(metrics.iter().any(|m| m["name"] == "weight_hist" && m["kind"] == "fixed_counts"), "{metrics:?}");

    // Inline table is queryable via native `/tables/{table}/query`.
    let tbl = api.post(&format!("{RUN_PATH}/tables/eval_table/query"), json!({ "sort": "score:desc" })).await.table();
    assert_eq!(tbl.num_rows(), 2);

    // Structured media, list, and redacted text events exist once each (deduplicated across retry).
    let events = api.get(&format!("{RUN_PATH}/events")).await.ok().json();
    let evs = events.as_array().unwrap();
    assert_eq!(evs.iter().filter(|e| e["kind"] == "media" && e["detail"]["key"] == "sample_img").count(), 1);
    assert_eq!(evs.iter().filter(|e| e["kind"] == "list" && e["detail"]["key"] == "tokens").count(), 1);
    let text_evs: Vec<_> = evs.iter().filter(|e| e["kind"] == "text" && e["detail"]["key"] == "prompt").collect();
    assert_eq!(text_evs.len(), 1);
    assert!(!text_evs[0]["detail"]["value"].as_str().unwrap().contains("hunter2"));

    // Live output.log was merged idempotently, redacted, reflected in GraphQL logLineCount, and downloadable.
    let resume = RESUME.replace("CONFIG_FIELD", wire::CONFIG);
    let bucket =
        gql(&api, &resume, json!({ "project": "demo", "entity": "team", "name": "abc" })).await["model"]["bucket"]
            .clone();
    assert_eq!(bucket["logLineCount"], 3);
    let log_body = api.get(&format!("{RUN_PATH}/files/output.log")).await.ok().body;
    let log_text = String::from_utf8_lossy(&log_body);
    assert_eq!(log_text.lines().count(), 3, "{log_text}");
    assert!(log_text.contains("epoch 0") && log_text.contains("epoch 1") && !log_text.contains("hunter2"));

    // Uploaded `.table.json` files are also indexed as queryable custom tables.
    let table_json = r#"{"columns":["k","v"],"data":[["a",10],["b",20]]}"#;
    let put = api
        .request(Method::PUT, "/files/team/demo/abc/upload/media/table/uploaded_5_deadbeef.table.json")
        .body(table_json);
    api.send(put).await.ok();
    let utbl = api.post(&format!("{RUN_PATH}/tables/uploaded/query"), json!({ "sort": "v:desc" })).await.table();
    assert_eq!(utbl.num_rows(), 2);

    api.server.stop().await.unwrap();
});

both_modes!(compat_artifacts_and_sweeps_graphql, env, {
    let api = env.serve(Options::default()).await;
    init(&api).await;
    // Create a second consumer run.
    let consumer_vars = json!({ "name": "eval-1", "project": "demo", "entity": "team", "host": "box" });
    gql(&api, UPSERT, consumer_vars).await;

    // 1. Artifact GraphQL lifecycle: type -> create -> manifest -> files -> upload -> commit -> aliases -> use -> query.
    let atype = gql(
        &api,
        r#"mutation { createArtifactType(input: {entityName: "team", projectName: "demo", name: "model"}) { artifactType { id name } } }"#,
        json!({}),
    )
    .await;
    assert_eq!(atype["createArtifactType"]["artifactType"]["name"], "model");

    let created = gql(
        &api,
        r#"mutation CreateArt($in: CreateArtifactInput!) {
            createArtifact(input: $in) {
                artifact { id versionIndex state aliases { alias } artifactType { name } artifactSequence { name } }
            }
        }"#,
        json!({
            "in": {
                "entityName": "team",
                "projectName": "demo",
                "artifactTypeName": "model",
                "artifactCollectionName": "my-ckpt",
                "runName": "abc",
                "description": "compat ckpt",
                "metadata": "{\"acc\":0.95}",
                "aliases": [{ "artifactCollectionName": "my-ckpt", "alias": "best" }]
            }
        }),
    )
    .await;
    let art_id = created["createArtifact"]["artifact"]["id"].as_str().unwrap().to_owned();
    assert_eq!(created["createArtifact"]["artifact"]["versionIndex"], 0);
    assert_eq!(created["createArtifact"]["artifact"]["state"], "PENDING");

    let manifest = gql(
        &api,
        r#"mutation M($in: CreateArtifactManifestInput!) {
            createArtifactManifest(input: $in) { artifactManifest { id file { name uploadUrl } } }
        }"#,
        json!({ "in": { "entityName": "team", "projectName": "demo", "artifactID": art_id, "name": "wandb_manifest.json" } }),
    )
    .await;
    let manifest_url = manifest["createArtifactManifest"]["artifactManifest"]["file"]["uploadUrl"].as_str().unwrap();
    api.send(api.http.put(manifest_url).body(r#"{"version":1,"contents":{"w.bin":{"size":5}}}"#)).await.ok();

    let files = gql(
        &api,
        r#"mutation F($in: CreateArtifactFilesInput!) {
            createArtifactFiles(input: $in) { files { edges { node { name uploadUrl } } } }
        }"#,
        json!({ "in": { "artifactFiles": [{ "artifactID": art_id, "name": "w.bin" }] } }),
    )
    .await;
    let file_url = files["createArtifactFiles"]["files"]["edges"][0]["node"]["uploadUrl"].as_str().unwrap();
    api.send(api.http.put(file_url).body("hello")).await.ok();

    let committed = gql(
        &api,
        r#"mutation C($in: CommitArtifactInput!) { commitArtifact(input: $in) { artifact { id state digest } } }"#,
        json!({ "in": { "artifactID": art_id } }),
    )
    .await;
    assert_eq!(committed["commitArtifact"]["artifact"]["state"], "COMMITTED");

    gql(
        &api,
        r#"mutation U($in: UseArtifactInput!) { useArtifact(input: $in) { artifact { id } } }"#,
        json!({ "in": { "entityName": "team", "projectName": "demo", "runName": "eval-1", "artifactID": art_id } }),
    )
    .await;

    let fetched = gql(
        &api,
        r#"query Q {
            project(name: "demo", entityName: "team") {
                artifact(name: "my-ckpt:v0") { id state versionIndex files { edges { node { name directUrl sizeBytes } } } }
            }
        }"#,
        json!({}),
    )
    .await;
    let art = &fetched["project"]["artifact"];
    assert_eq!((&art["id"], &art["state"]), (&json!(art_id), &json!("COMMITTED")));
    let dl_url = art["files"]["edges"][0]["node"]["directUrl"].as_str().unwrap();
    assert_eq!(api.send(api.http.get(dl_url)).await.ok().body.as_ref(), b"hello");

    // Native `/v1/projects/team--demo/artifacts/my-ckpt/best` and `/v1` see the exact same artifact & DAG edges!
    let native = api.get("/v1/projects/team--demo/artifacts/my-ckpt/best").await.ok().json();
    assert_eq!(native["version_label"], "v1");
    let edges = native["edges"].as_array().unwrap();
    assert!(edges.iter().any(|e| e["run_name"] == "abc" && e["direction"] == "logged"), "{edges:?}");
    assert!(edges.iter().any(|e| e["run_name"] == "eval-1" && e["direction"] == "used"), "{edges:?}");

    // Creating a second wandb artifact version (`v1` in wandb 0-based = native `v2`) keeps both `:v0`/`:v1`
    // in compat and `v1`/`v2` in native `/v1` completely distinct without alias shadowing.
    let created2 = gql(
        &api,
        r#"mutation CreateArt($in: CreateArtifactInput!) {
            createArtifact(input: $in) { artifact { id versionIndex state } }
        }"#,
        json!({
            "in": {
                "entityName": "team",
                "projectName": "demo",
                "artifactTypeName": "model",
                "artifactCollectionName": "my-ckpt",
                "runName": "abc"
            }
        }),
    )
    .await;
    let art_id2 = created2["createArtifact"]["artifact"]["id"].as_str().unwrap().to_owned();
    assert_eq!(created2["createArtifact"]["artifact"]["versionIndex"], 1);
    gql(
        &api,
        r#"mutation C($in: CommitArtifactInput!) { commitArtifact(input: $in) { artifact { id state } } }"#,
        json!({ "in": { "artifactID": art_id2 } }),
    )
    .await;
    let col = gql(
        &api,
        r#"query Col {
            project(name: "demo", entityName: "team") {
                v0: artifact(name: "my-ckpt:v0") { id versionIndex }
                v1: artifact(name: "my-ckpt:v1") { id versionIndex }
                artifactCollection(name: "my-ckpt") { artifacts { edges { node { id versionIndex } } } }
            }
        }"#,
        json!({}),
    )
    .await;
    assert_eq!((&col["project"]["v0"]["id"], &col["project"]["v0"]["versionIndex"]), (&json!(art_id), &json!(0)));
    assert_eq!((&col["project"]["v1"]["id"], &col["project"]["v1"]["versionIndex"]), (&json!(art_id2), &json!(1)));
    assert_eq!(col["project"]["artifactCollection"]["artifacts"]["edges"].as_array().unwrap().len(), 2);
    assert_eq!(api.get("/v1/projects/team--demo/artifacts/my-ckpt/v1").await.ok().json()["version_label"], "v1");
    assert_eq!(api.get("/v1/projects/team--demo/artifacts/my-ckpt/v2").await.ok().json()["version_label"], "v2");

    // 2. Sweep GraphQL lifecycle: upsertSweep (YAML grid) -> createAgent -> agentHeartbeat until exit -> query sweep.
    let yaml_cfg = "method: grid\nparameters:\n  lr:\n    values: [0.001, 0.01]\n";
    let sw = gql(
        &api,
        r#"mutation S($in: UpsertSweepInput!) {
            upsertSweep(input: $in) { sweep { id name state runCount } configValidationWarnings }
        }"#,
        json!({ "in": { "entityName": "team", "projectName": "demo", "config": yaml_cfg } }),
    )
    .await;
    let sweep_name = sw["upsertSweep"]["sweep"]["name"].as_str().unwrap().to_owned();
    assert_eq!(sw["upsertSweep"]["sweep"]["state"], "RUNNING");

    let agent = gql(
        &api,
        r#"mutation A($in: CreateAgentInput!) { createAgent(input: $in) { agent { id state } } }"#,
        json!({ "in": { "entityName": "team", "projectName": "demo", "sweep": sweep_name, "host": "gpu-0" } }),
    )
    .await;
    let agent_id = agent["createAgent"]["agent"]["id"].as_str().unwrap().to_owned();

    let mut lrs = vec![];
    for _ in 0..2 {
        let hb = gql(
            &api,
            r#"mutation H($in: AgentHeartbeatInput!) { agentHeartbeat(input: $in) { agent { state } commands } }"#,
            json!({ "in": { "id": agent_id, "runState": "{}" } }),
        )
        .await;
        let cmds: Value = serde_json::from_str(hb["agentHeartbeat"]["commands"].as_str().unwrap()).unwrap();
        assert_eq!(cmds[0]["type"], "run");
        lrs.push(cmds[0]["args"]["lr"]["value"].clone());
    }
    assert_eq!(lrs, [json!(0.001), json!(0.01)]);
    // Third heartbeat exhausts the grid and emits exit.
    let done = gql(
        &api,
        r#"mutation H($in: AgentHeartbeatInput!) { agentHeartbeat(input: $in) { commands } }"#,
        json!({ "in": { "id": agent_id, "runState": "{}" } }),
    )
    .await;
    let cmds: Value = serde_json::from_str(done["agentHeartbeat"]["commands"].as_str().unwrap()).unwrap();
    assert_eq!(cmds[0]["type"], "exit");

    let sw_q = gql(
        &api,
        r#"query Sw($s: String!) { project(name: "demo", entityName: "team") { sweep(sweepName: $s) { name state runCount } } }"#,
        json!({ "s": sweep_name }),
    )
    .await;
    assert_eq!(
        (&sw_q["project"]["sweep"]["state"], &sw_q["project"]["sweep"]["runCount"]),
        (&json!("FINISHED"), &json!(2))
    );

    api.server.stop().await.unwrap();
});

both_modes!(compat_shared_mode_multi_writer, env, {
    let api = env.serve(Options::default()).await;
    // Primary trainer starts the run in shared mode.
    let trainer_vars = json!({
        "name": "shared-run", "project": "demo", "entity": "team", "host": "node0",
        "jobType": "trainer", "shared": true
    });
    let r = api
        .request(Method::POST, "/graphql")
        .header("x-wandb-label", "trainer-0")
        .header("x-wandb-primary", "true")
        .json(&json!({ "query": UPSERT, "variables": trainer_vars }));
    api.send(r).await.ok();

    // Non-primary evaluator joins the same running run in shared mode without creating a second attempt.
    let eval_vars = json!({
        "name": "shared-run", "project": "demo", "entity": "team", "host": "node1",
        "jobType": "evaluator", "shared": true
    });
    let r = api
        .request(Method::POST, "/graphql")
        .header("x-wandb-label", "evaluator-0")
        .header("x-wandb-primary", "false")
        .json(&json!({ "query": UPSERT, "variables": eval_vars }));
    api.send(r).await.ok();

    let stream_url = "/files/team/demo/shared-run/file_stream";
    // Both writers log independently starting at offset 0 with zero 409 conflicts!
    let t_req = api
        .request(Method::POST, stream_url)
        .header("x-wandb-label", "trainer-0")
        .header("x-wandb-primary", "true")
        .json(&history(0, &[r#"{"_step":0,"loss":2.0}"#, r#"{"_step":1,"loss":1.5}"#]));
    let e_req = api
        .request(Method::POST, stream_url)
        .header("x-wandb-label", "evaluator-0")
        .header("x-wandb-primary", "false")
        .json(&json!({
            "files": { (wire::HISTORY): { "offset": 0, "content": [r#"{"_step":0,"eval/acc":0.85}"#] } },
            "complete": true,
            "exitcode": 0
        }));
    let (tr, er) = tokio::join!(api.send(t_req), api.send(e_req));
    tr.ok();
    er.ok();

    // Evaluator finished, but primary trainer is still active, so the run stays `running` with 1 attempt and 2 writers!
    let shared_path = "/v1/projects/team--demo/runs/shared-run";
    let d = api.get(shared_path).await.ok().json();
    assert_eq!(d["run"]["state"], "running");
    assert_eq!(d["attempts"].as_array().unwrap().len(), 1);
    assert_eq!(d["writers"].as_array().unwrap().len(), 2);

    // Per-writer resume status reflects each labeled writer's own line count (2 for trainer-0, 1 for evaluator-0, 0 for new).
    let resume_q = RESUME.replace("CONFIG_FIELD", wire::CONFIG);
    for (lbl, want_lines) in [("trainer-0", 2), ("evaluator-0", 1), ("sampler-0", 0)] {
        let resp = api
            .send(api.request(Method::POST, "/graphql").header("x-wandb-label", lbl).json(&json!({
                "query": resume_q,
                "variables": { "project": "demo", "entity": "team", "name": "shared-run" }
            })))
            .await
            .ok()
            .json();
        assert_eq!(resp["data"]["model"]["bucket"]["historyLineCount"], want_lines, "{lbl}");
    }

    // Primary trainer finishes -> run transitions to `finished`.
    let finish = api
        .request(Method::POST, stream_url)
        .header("x-wandb-label", "trainer-0")
        .header("x-wandb-primary", "true")
        .json(&json!({ "complete": true, "exitcode": 0 }));
    api.send(finish).await.ok();
    let d = api.get(shared_path).await.ok().json();
    assert_eq!(d["run"]["state"], "finished");

    // Both metrics are queryable in native Arrow scan.
    let loss = api.query(shared_path, json!({ "kind": "scan", "metric": "loss" })).await.table();
    let acc = api.query(shared_path, json!({ "kind": "scan", "metric": "eval/acc" })).await.table();
    assert_eq!((loss.num_rows(), acc.num_rows()), (2, 1));
    api.server.stop().await.unwrap();
});
