use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    process::{Child, Command, Stdio},
};
use trk_compat::wire::{HISTORY, SUMMARY};

const RUN: &str = "/v1/projects/team--demo/runs/r";
const STREAM: &str = "/files/team/demo/r/file_stream";
const INIT: &str = r#"mutation UpsertBucket($entity: String, $project: String, $title: String) {
    upsertBucket(input:{entityName:$entity, modelName:$project, name:"r", host:"box", displayName:$title}) {
        bucket { id displayName } inserted
    }
}"#;
const STATUS: &str = r#"query RunResumeStatus {
    model(entityName:"team", name:"demo") {
        bucket(name:"r") { id displayName historyLineCount historyTail summaryMetrics }
    }
}"#;

fn trk(data: &std::path::Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_trk"));
    for (k, _) in std::env::vars().filter(|(k, _)| k.starts_with("TRK_")) {
        c.env_remove(k);
    }
    c.current_dir(data).env("TRK_MODE", "file").env("TRK_DATA", data).env("TRK_LOG", "warn");
    c
}

struct Api {
    process: Child,
    root: tempfile::TempDir,
    url: String,
    http: reqwest::Client,
}

impl Drop for Api {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Api {
    fn open() -> Self {
        let root = tempfile::tempdir_in(std::env::current_exe().unwrap().parent().unwrap()).unwrap();
        let mut process =
            trk(root.path()).args(["serve", "--listen", "127.0.0.1:0"]).stdout(Stdio::piped()).spawn().unwrap();
        let mut line = String::new();
        BufReader::new(process.stdout.take().unwrap()).read_line(&mut line).unwrap();
        let url = line.split_whitespace().find(|s| s.starts_with("http://127.0.0.1:")).unwrap().to_owned();
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        Self { process, root, url, http }
    }

    async fn request(&self, path: &str, body: Option<Value>) -> Value {
        let url = format!("{}{path}", self.url);
        let req = match body {
            Some(data) => self.http.post(url).json(&data),
            None => self.http.get(url),
        };
        let response = req.header("accept", "application/json").send().await.unwrap();
        let status = response.status();
        let data = response.json::<Value>().await.unwrap();
        assert!(status.is_success() && data.get("errors").is_none(), "{status} {data}");
        data
    }

    async fn init(&self) -> Value {
        let body = json!({"query":INIT, "variables":{"entity":"team", "project":"demo","title":"first"}});
        self.request("/graphql", Some(body)).await["data"]["upsertBucket"].clone()
    }

    async fn status(&self) -> Value {
        self.request("/graphql", Some(json!({"query":STATUS}))).await["data"]["model"]["bucket"].clone()
    }

    async fn history(&self, offset: i64, values: &[i64], finish: bool) {
        let rows: Vec<_> = values.iter().map(|loss| json!({"loss":loss}).to_string()).collect();
        let body = json!({"files":{(HISTORY):{"offset":offset, "content":rows}}, "complete":finish});
        self.request(STREAM, Some(body)).await;
    }
}

#[tokio::test]
async fn distinct_project_names_keep_distinct_runs() {
    let api = Api::open();
    let first = api.init().await;
    api.history(0, &[3, 2], true).await;
    let before = api.request(RUN, None).await;
    assert_eq!(before["run"]["state"], "finished");
    assert_eq!(before["attempts"].as_array().unwrap().len(), 1);
    let other = json!({"query":INIT,"variables":{"entity":"local","project":"team--demo","title":"second"}});
    let reply = api.http.post(format!("{}/graphql", api.url)).json(&other).send().await.unwrap();
    let status = reply.status();
    let second = reply.json::<Value>().await.unwrap()["data"]["upsertBucket"].clone();
    let after = api.status().await;
    let d = api.request(RUN, None).await;
    eprintln!(
        "original native record after second startup has {} attempts, state {}",
        d["attempts"].as_array().unwrap().len(),
        d["run"]["state"]
    );
    eprintln!("first={first} second={second} original name after second={}", after["displayName"]);
    assert_eq!(after["displayName"], "first");
    if status.is_success() && second["bucket"]["id"].is_string() {
        assert_ne!(first["bucket"]["id"], second["bucket"]["id"]);
    } else {
        assert!(status.is_client_error() || second.is_null());
    }
}

#[tokio::test]
async fn replayed_resume_starts_one_attempt() {
    let api = Api::open();
    api.init().await;
    api.history(0, &[3, 2], true).await;
    let resumed = api.init().await;
    assert_eq!(resumed, api.init().await);
    api.history(2, &[1], false).await;
    let d = api.request(RUN, None).await;
    let attempts = d["attempts"].as_array().unwrap().len();
    let restarts = d["events"].as_array().unwrap().iter().filter(|e| e["kind"] == "restart").count();
    assert_eq!((attempts, restarts), (2, 1));
}

#[tokio::test]
async fn shorter_replacement_resumes_from_its_own_offset() {
    let api = Api::open();
    api.init().await;
    api.history(0, &[4, 3, 2], true).await;
    api.init().await;
    api.history(0, &[6], true).await;
    let status = api.status().await;
    let offset = status["historyLineCount"].as_i64().unwrap();
    let tail: Vec<String> = serde_json::from_str(status["historyTail"].as_str().unwrap()).unwrap();
    let row: Value = serde_json::from_str(&tail[0]).unwrap();
    assert_eq!(row["_step"], 0);
    api.init().await;
    api.history(offset, &[5], false).await;
    let detail = api.request(RUN, None).await;
    let latest = detail["watermarks"]["visible_step"].as_i64().unwrap();
    let (mcp, _, bad) = api.mcp("run_health", json!({"run":"r"}));
    assert!(!bad);
    assert_eq!(mcp["steps"]["visible"], latest);
    eprintln!("history tail step={}, returned offset={offset}, next stored automatic step={latest}", row["_step"]);
    assert_eq!((offset, latest), (1, 1));
}

#[tokio::test]
async fn nonfinite_summary_round_trips() {
    let api = Api::open();
    api.init().await;
    let row = r#"{"loss":NaN,"score":-Infinity,"time":3}"#;
    let body = json!({"files":{(SUMMARY):{"offset":0,"content":[row]}}, "complete":true});
    api.request(STREAM, Some(body)).await;
    let native = api.request(RUN, None).await;
    let status = api.status().await;
    let summary: Value = serde_json::from_str(status["summaryMetrics"].as_str().unwrap()).unwrap();
    assert_eq!(native["run"]["summary"]["loss"]["sum"], "NaN");
    assert_eq!(summary["time"], 3.0);
    assert_eq!(
        (&summary["loss"], &summary["score"]),
        (&native["run"]["summary"]["loss"]["sum"], &native["run"]["summary"]["score"]["sum"])
    );
}

impl Api {
    fn mcp(&self, tool: &str, args: Value) -> (Value, usize, bool) {
        self.mcp_with_options(tool, args, &[])
    }

    fn mcp_with_options(&self, tool: &str, args: Value, options: &[&str]) -> (Value, usize, bool) {
        let mut p = trk(self.root.path())
            .arg("mcp")
            .args(options)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let request = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":tool,"arguments":args}});
        writeln!(p.stdin.take().unwrap(), "{request}").unwrap();
        let output = p.wait_with_output().unwrap();
        assert!(output.status.success());
        let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
        let text = answer["result"]["content"][0]["text"].as_str().unwrap();
        (serde_json::from_str(text).unwrap(), text.len(), answer["result"]["isError"].as_bool().unwrap())
    }

    fn cli(&self, sql: &str, format: &str) -> String {
        let output = trk(self.root.path()).args(["query", sql, "--format", format]).output().unwrap();
        eprintln!("{format} {}", String::from_utf8_lossy(&output.stderr).trim());
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap()
    }
}

#[tokio::test]
async fn cli_tsv_keeps_trailing_null_rows() {
    let api = Api::open();
    for name in ["baseline", "candidate"] {
        api.request("/v1/projects/p/runs", Some(json!({"name":name}))).await;
    }
    let sql = "SELECT run_group FROM runs ORDER BY name";
    let cli_json: Value = serde_json::from_str(&api.cli(sql, "json")).unwrap();
    let http = api.request("/v1/query/sql", Some(json!({"project":"p", "sql":sql}))).await;
    let (mcp, _, bad) = api.mcp("query_sql", json!({"sql":sql}));
    assert!(!bad);
    assert_eq!(cli_json, json!([{"run_group":null}, {"run_group":null}]));
    assert_eq!(http["rows"], cli_json);
    assert_eq!(mcp["rows"], json!([[null], [null]]));
    assert_eq!(
        api.cli("SELECT name, run_group FROM runs ORDER BY name", "tsv"),
        "name\trun_group\nbaseline\t\ncandidate\t\n"
    );
    assert_eq!(api.cli(sql, "tsv"), "run_group\n\n\n");
}

#[tokio::test]
async fn brief_rollout_fits_after_multilingual_diff() {
    let api = Api::open();
    api.init().await;
    let completions = [
        "第一步，先读取给定的时间区间，将所有的日期换算为同一个时区，再按时间从早到晚逐项排列。这里采用左闭右开的区间表示方式。\n第二步，逐项检查是否存在日期交叉的情况。如果两个区间前后紧邻，则合并后再计算天数，同时把重复出现的日期只计算一次。\n第三步，将得到的总天数与原始日历逐日对应，确认最后的日期不在区间范围之内，按照上述方式可以得到最终结果为十四天。",
        "首先，把两个列表依照它们给出的起止日期逐项相加。为方便人工核对，在整个操作过程中将保留原有的排列次序以及各个区间的名称。\n然后按照日历检查每个区间的起止日期，认为只要一个日期写在题目里就应该计入总数。这样就把最后一天也算进了每个区间的长度。\n最后把这些时间长度全部相加，题目中的几个时间区间虽然彼此有少量交叉，仍然分别使用各自的完整时长，得到总数为十八天。",
    ];
    for (i, completion) in completions.iter().enumerate() {
        let up = json!({"step":i+1,"episodes":[{"episode_id":7,"prompt":"计算总天数。","completion":completion,
            "reward":1-i,"verifier":"calendar","verifier_output":"Check interval endpoints."}]});
        api.request(&format!("{RUN}/rollouts"), Some(up)).await;
    }
    let (wide, _, bad) = api.mcp("rollout_failures", json!({"run":"r","step":2,"limit":1}));
    assert!(!bad);
    assert_eq!(wide["rows"][0][0], 7);
    let (brief, size, bad) = api.mcp("rollout_failures", json!({"run":"r","step":2}));
    assert!(!bad);
    assert_eq!(brief["episodes"]["fail"], 1);
    eprintln!(
        "default response {size} bytes, rows={}, more={}, diff lines={}",
        brief["rows"],
        brief["more"],
        brief["example"]["diff"].as_array().unwrap().len()
    );
    assert!(size < 1500);
}

#[tokio::test]
async fn mcp_run_typo_hint_keeps_project() {
    let api = Api::open();
    api.init().await;
    api.request("/v1/projects/other/runs", Some(json!({"name":"r"}))).await;
    let (answer, _, bad) = api.mcp("run_health", json!({"project":"team--demo","run":"r-typo"}));
    assert!(bad);
    assert_eq!(answer["error"], "NotFound");
    let (scoped, _, failed) = api.mcp("list_runs", json!({"project":"team--demo","filter":"r"}));
    assert!(!failed);
    assert_eq!(scoped["matched"], 1);
    let (no_project, _, failed) = api.mcp("list_runs", json!({"filter":"r"}));
    assert!(failed);
    eprintln!("following the unscoped hint yields {}", no_project["message"]);
    let default = ["--project", "other"];
    let (overridden, _, failed) =
        api.mcp_with_options("run_health", json!({"project":"team--demo","run":"r-typo"}), &default);
    assert!(failed);
    assert_eq!(overridden["next_hint"], answer["next_hint"]);
    let (fallback, _, failed) = api.mcp_with_options("list_runs", json!({"filter":"r"}), &default);
    assert!(!failed);
    eprintln!("with a configured default the same unscoped call returns project {}", fallback["project"]);
    assert!(answer["next_hint"].as_str().unwrap().contains("project=\"team--demo\""), "{answer}");
}

#[tokio::test]
async fn normal_resume_and_overlapping_stream_retries_are_stable() {
    let api = Api::open();
    api.init().await;
    api.init().await;
    api.history(0, &[4, 3], false).await;
    api.history(0, &[4, 3, 2], true).await;
    let offset = api.status().await["historyLineCount"].as_i64().unwrap();
    assert_eq!(offset, 3);
    api.init().await;
    api.history(offset, &[1], false).await;
    let d = api.request(RUN, None).await;
    assert_eq!(d["attempts"].as_array().unwrap().len(), 2);
    assert_eq!(d["watermarks"]["visible_step"], 3);
    assert_eq!(d["metrics"][0]["samples"], 4);
    assert_eq!(api.status().await["historyLineCount"], 4);
}

#[tokio::test]
async fn client_supplied_step_overrides_the_line_number() {
    let api = Api::open();
    api.init().await;
    api.history(0, &[4, 3, 2], true).await;
    api.init().await;
    api.history(0, &[6], true).await;
    let offset = api.status().await["historyLineCount"].as_i64().unwrap();
    api.init().await;
    let row = json!({"loss":5, "_step":1}).to_string();
    api.request(STREAM, Some(json!({"files":{(HISTORY):{"offset":offset,"content":[row]}}}))).await;
    assert_eq!(api.request(RUN, None).await["watermarks"]["visible_step"], 1);
}
