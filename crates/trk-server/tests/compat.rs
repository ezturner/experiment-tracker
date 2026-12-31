//! Replay requests observed from client 0.32.0 against a local server.

use trk_compat::wire;

mod common;

use arrow_array::{Array, cast::AsArray, types::*};
use common::*;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use std::io::Write;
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
        json!({ "offset": 0, "content": [r#"{"loss":NaN,"best":{"acc":0.5},"_runtime":12.5}"#] });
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
    let r = post(r#"mutation { createArtifact(input: {entityName: "team"}) { artifact { id } } }"#).await;
    assert!(r.error(501, "Unsupported").contains("createArtifact"));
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
