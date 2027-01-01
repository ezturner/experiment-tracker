//! `trk mcp` as an agent runs it: the binary, one JSON message per line, nothing else on stdout.

use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};

const PARENT: &str = "marin-535b-v2-parent";
const HERO: &str = "marin-535b-hero";
const FORK: &str = "marin-535b-fork-lr2e4";
/// Bytes an answer may take unless a call asks for more.
const BRIEF: usize = 1_500;

fn trk(data: &Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_trk"));
    for (k, _) in std::env::vars().filter(|(k, _)| k.starts_with("TRK_")) {
        c.env_remove(k);
    }
    c.env("TRK_DATA", data).env("TRK_MODE", "file").env("TRK_LOG", "warn");
    c
}

fn seeded() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let o = trk(dir.path()).args(["bench", "seed-marin", "--runs", "40", "--steps", "32768"]).output().unwrap();
    assert!(o.status.success(), "{o:?}");
    dir
}

/// A client on the other end of the pipes. Killed when dropped.
struct Agent {
    child: Child,
    input: Option<ChildStdin>,
    output: BufReader<ChildStdout>,
    asked: i64,
}

impl Agent {
    fn new(data: &Path, args: &[&str]) -> Self {
        let mut child = trk(data).arg("mcp").args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        let (input, output) = (child.stdin.take(), BufReader::new(child.stdout.take().unwrap()));
        Self { child, input, output, asked: 0 }
    }
    /// With the handshake every client did until 2026.
    fn greeted(data: &Path) -> Self {
        let mut a = Self::new(data, &[]);
        let hello = json!({ "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": "test", "version": "1" } });
        let r = a.ask("initialize", hello);
        assert_eq!(r["result"]["protocolVersion"], "2025-06-18");
        a.write(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }).to_string());
        a
    }
    fn write(&mut self, line: &str) {
        let input = self.input.as_mut().unwrap();
        writeln!(input, "{line}").unwrap();
        input.flush().unwrap();
    }
    fn read(&mut self) -> Value {
        let mut line = String::new();
        assert!(self.output.read_line(&mut line).unwrap() > 0, "trk mcp has ended");
        let v: Value = serde_json::from_str(&line).unwrap_or_else(|e| panic!("{e}: {line}"));
        assert!(v.is_array() || v["jsonrpc"] == "2.0", "{line}");
        v
    }
    fn ask(&mut self, method: &str, params: Value) -> Value {
        self.asked += 1;
        let id = self.asked;
        self.write(&json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }).to_string());
        let r = self.read();
        assert_eq!(r["id"], id, "{r}");
        r
    }
    fn call(&mut self, tool: &str, args: Value) -> Value {
        self.ask("tools/call", json!({ "name": tool, "arguments": args }))
    }
    /// What the model reads, and how long it is.
    fn sized(&mut self, tool: &str, args: Value) -> (Value, usize) {
        let r = self.call(tool, args);
        assert_eq!(r["result"]["isError"], false, "{r}");
        let content = r["result"]["content"].as_array().unwrap();
        assert!(content.len() == 1 && content[0]["type"] == "text", "{r}");
        let text = content[0]["text"].as_str().unwrap();
        let v: Value = serde_json::from_str(text).unwrap();
        assert!(v["next_hint"].as_str().is_some_and(|h| !h.is_empty()), "{text}");
        (v, text.len())
    }
    fn tool(&mut self, tool: &str, args: Value) -> Value {
        let (v, size) = self.sized(tool, args);
        assert!(size < BRIEF, "{tool} takes {size} bytes: {v}");
        v
    }
    /// The answer to a call that the model can put right.
    fn mistake(&mut self, tool: &str, args: Value) -> Value {
        let r = self.call(tool, args);
        assert_eq!(r["result"]["isError"], true, "{r}");
        serde_json::from_str(r["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
    }
    /// Hangs up and waits for the end.
    fn end(mut self) {
        self.input = None;
        assert!(self.child.wait().unwrap().success());
    }
}

impl Drop for Agent {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Position of a column in `v["columns"]`.
fn at(v: &Value, column: &str) -> usize {
    v["columns"].as_array().unwrap().iter().position(|c| c == column).unwrap_or_else(|| panic!("no {column}: {v}"))
}

#[test]
fn an_agent_finds_what_is_wrong_with_a_run() {
    let dir = seeded();
    let mut a = Agent::greeted(dir.path());

    let v = a.tool("list_runs", json!({}));
    assert_eq!((&v["project"], &v["matched"]), (&json!("east"), &json!(46)));
    assert_eq!(v["rows"].as_array().unwrap().len() as u64 + v["more"].as_u64().unwrap(), 46);
    let v = a.tool("list_runs", json!({ "filter": "marin fork", "sort": "loss:asc" }));
    assert_eq!((&v["matched"], &v["rows"][0][0]), (&json!(1), &json!(FORK)));
    assert_eq!(v["rows"][0][at(&v, "forked_from")], HERO);
    let v = a.tool("list_runs", json!({ "filter": "no-such-run" }));
    assert!(v["rows"].as_array().unwrap().is_empty() && v["next_hint"].as_str().unwrap().contains("no run matches"));

    let v = a.tool("run_health", json!({ "run": HERO }));
    assert_eq!((&v["verdict"], &v["findings"]), (&json!("ANOMALY"), &json!(3)));
    assert_eq!((&v["nan_samples"]["count"], &v["nan_samples"]["status"]), (&json!(14), &json!("fail")));
    assert_eq!((&v["spikes"]["count"], &v["spikes"]["largest"][3]), (&json!(3), &json!(84.21)));
    for check in ["frozen_loss", "dead_layers", "skipped_steps"] {
        assert_eq!(v[check]["status"], "pass", "{v}");
    }
    let snapshot = v["snapshot"].clone();
    // The hint is a call. Following it leads to the coordinates of every one of them.
    assert_eq!(v["next_hint"], format!(r#"find_anomalies(run="{HERO}", kind="nan", snapshot={snapshot})"#));
    let v = a.tool("find_anomalies", json!({ "run": HERO, "kind": "nan", "snapshot": snapshot }));
    assert_eq!((&v["counts"], &v["snapshot"]), (&json!({ "nan": 14, "spike": 3 }), &snapshot));
    let rows = v["rows"].as_array().unwrap();
    assert!(rows.len() == 14 && rows.iter().all(|r| r[3] == "NaN" && r[1].as_str().unwrap().contains("/gpu")), "{v}");
    assert!(rows.is_sorted_by_key(|r| r[0].as_i64()));
    let v = a.tool("find_anomalies", json!({ "run": HERO, "kind": "spike" }));
    let top = v["rows"].as_array().unwrap().iter().find(|r| r[3] == 84.21).unwrap().clone();
    assert_eq!((&top[1], &top[2]), (&json!("r07/gpu3"), &json!("train/grad_norm")));

    let v = a.tool("compare_runs", json!({ "run_a": HERO, "run_b": FORK }));
    assert_eq!((&v["align"], &v["a"]["run"], &v["b"]["run"]), (&json!("fork"), &json!(HERO), &json!(FORK)));
    let keys: Vec<&str> = v["config"].as_array().unwrap().iter().map(|r| r[0].as_str().unwrap()).collect();
    assert_eq!(keys, ["optim.learning_rate", "history_parent", "checkpoint_inputs", "git_sha"], "only what differs");
    assert_eq!(v["config"][0], json!(["optim.learning_rate", "3.00e-4", "2.00e-4", "-33.3%"]));
    let fork = v["fork_step"].as_i64().unwrap();
    assert_eq!(v["first_divergence"], json!({ "step": fork + 1, "metric": "optim/learning_rate" }));
    let row = |v: &Value, name: &str| v["rows"].as_array().unwrap().iter().find(|r| r[0] == name).unwrap().clone();
    let (loss, mfu) = (row(&v, "train/loss"), row(&v, "throughput/mfu"));
    assert!(loss[at(&v, "mean_after_fork")].as_f64().unwrap() < 0.0 && loss[at(&v, "better")] == "b", "{loss}");
    assert_eq!((&mfu[at(&v, "better")], &mfu[at(&v, "diverged_at")]), (&Value::Null, &Value::Null), "only noise");
    let v = a.tool("compare_runs", json!({ "run_a": HERO, "run_b": FORK, "align": "tokens" }));
    assert_eq!(v["align"], "tokens");

    // The profile taken in the middle of the incident.
    let v = a.tool("straggler_summary", json!({ "run": HERO }));
    let step = v["worst_profile"]["step"].clone();
    assert_eq!(v["next_hint"], format!(r#"straggler_summary(run="{HERO}", step={step})"#));
    let v = a.tool("straggler_summary", json!({ "run": HERO, "step": step }));
    assert_eq!((&v["verdict"], &v["slowest"]["writer"]), (&json!("ANOMALY"), &json!("r07/gpu3")));
    assert!(v["slowest"]["over_p50_pct"].as_f64().unwrap() > 20.0 && v["rows"].as_array().unwrap().len() == 5);
    assert_eq!((&v["rows"][0][0], &v["rows"][1][0]), (&json!("ncclKernel_AllToAll"), &json!("H2D_prefetch")));

    let grpo = "prime-rl-grpo-32b";
    let v = a.tool("rollout_failures", json!({ "run": grpo, "step": 12_400 }));
    assert_eq!(v["episodes"], json!({ "all": 512, "pass": 184, "fail": 241, "trunc": 87 }));
    assert_eq!(v["verdict"], "ANOMALY");
    assert!(v["best_before"]["pass_rate"].as_f64().unwrap() > v["pass_rate"].as_f64().unwrap() + 0.2);
    let found: i64 = v["verifiers"].as_array().unwrap().iter().map(|r| r[2].as_i64().unwrap()).sum();
    let other = v["other_verifiers"]["episodes"].as_i64().unwrap_or(0);
    assert_eq!(found + other, 241 + 87, "every failure is accounted for: {v}");
    let e = &v["example"];
    assert!(e["passed"]["step"].as_i64().unwrap() < 12_400 && !e["diff"].as_array().unwrap().is_empty(), "{e}");
    let v = a.tool("rollout_failures", json!({ "run": grpo, "step": 12_400, "status": "trunc" }));
    assert_eq!(v["rows"].as_array().unwrap().len() as u64 + v["more"].as_u64().unwrap(), 87);

    let sql = "SELECT kind, count(*) AS n FROM anomalies GROUP BY kind ORDER BY kind";
    let v = a.tool("query_sql", json!({ "run": HERO, "sql": sql, "snapshot": snapshot }));
    assert_eq!((&v["columns"], &v["rows"]), (&json!(["kind", "n"]), &json!([["nan", 14], ["spike", 3]])));
    assert_eq!(v["snapshot"], snapshot);

    // Anti-cherry-picking checkpoint eval scorecard across all domains.
    let v = a.tool("eval_matrix", json!({ "runs": [PARENT, HERO, FORK], "baseline": PARENT }));
    assert_eq!(v["baseline"]["run"], PARENT);
    assert!(v["baseline"]["snapshot"].as_i64().is_some(), "{v}");
    assert!(v["evals"].as_u64().unwrap() >= 30, "{v}");
    let compared = v["compared"].as_array().unwrap();
    assert_eq!(compared.len(), 2);
    assert!(compared.iter().all(|c| c["snapshot"].as_i64().is_some()), "{v}");
    let fork_sum = &compared[1]["summary"];
    assert!(fork_sum["wins"].as_u64().unwrap() > fork_sum["losses"].as_u64().unwrap(), "{v}");
    assert!(fork_sum["losses"].as_u64().unwrap() >= 2, "{v}");
    assert_eq!(fork_sum["missing"], 0, "{v}");
    assert_eq!(fork_sum["hash_drifts"], 1, "{v}");
    assert_eq!(fork_sum["heldout"], "ok", "{v}");
    let regs = v["top_regressions"].as_array().unwrap();
    assert!(regs.iter().any(|r| r[1] == "humaneval_plus" && r.get(5) == Some(&json!("drift"))), "{regs:?}");

    // Pinning @step selects the exact baseline step and never reads later samples.
    let at_pair = a.tool(
        "eval_matrix",
        json!({ "runs": [format!("{HERO}@4000"), format!("{HERO}@3000")], "baseline": format!("{HERO}@3000") }),
    );
    assert_eq!(at_pair["baseline"]["step"], 3000, "{at_pair}");
    assert_eq!(at_pair["compared"][0]["step"], 4000, "{at_pair}");

    // Snapshot pinning pins every column to that snapshot and reports per-column snapshots.
    let snap = compared[1]["snapshot"].as_i64().unwrap();
    let pinned_eval = a.tool("eval_matrix", json!({ "runs": [PARENT, FORK], "snapshot": snap }));
    assert_eq!(pinned_eval["snapshot"], snap);
    assert_eq!(pinned_eval["baseline"]["snapshot"], snap);
    assert_eq!(pinned_eval["compared"][0]["snapshot"], snap);
    a.end();
}

#[test]
fn sql_only_reads_and_long_answers_have_to_be_asked_for() {
    let dir = seeded();
    let mut a = Agent::greeted(dir.path());
    for sql in [
        "DROP TABLE runs",
        "INSERT INTO runs (name) VALUES ('x')",
        "DELETE FROM runs",
        "UPDATE runs SET loss = 0",
        "CREATE TABLE t AS SELECT 1",
        "COPY runs TO '/tmp/runs.csv'",
        "SET datafusion.execution.batch_size = 1",
    ] {
        let r = a.call("query_sql", json!({ "sql": sql }));
        assert!(r.get("result").is_none(), "{r}");
        assert_eq!(r["error"]["code"], 403, "{r}");
        assert!(r["error"]["message"].as_str().unwrap().contains("read-only"), "{r}");
        assert_eq!(r["error"]["data"]["error"], "Forbidden");
    }
    assert_eq!(a.tool("query_sql", json!({ "sql": "SELECT count(*) AS n FROM runs" }))["rows"], json!([[46]]));

    // 18,432 rows match, and a handful is what an answer has room for.
    let all = json!({ "run": HERO, "sql": "SELECT layer, expert, tokens FROM routing ORDER BY layer, expert" });
    let v = a.tool("query_sql", all.clone());
    assert!(v["stopped_at_cap"] == true && v["more"].as_u64().unwrap() > 9_000, "{v}");
    let mut wide = all;
    wide["limit"] = json!(400);
    let (v, size) = a.sized("query_sql", wide);
    assert_eq!(v["rows"].as_array().unwrap().len(), 400);
    assert!((BRIEF..16_000).contains(&size), "{size}");

    let e = a.mistake("query_sql", json!({ "sql": "SELECT nope FROM runs" }));
    assert!(e["message"].as_str().unwrap().contains("nope") && e["next_hint"].as_str().unwrap().contains("runs(name"));
    let e = a.mistake("query_sql", json!({ "sql": "SELECT * FROM routing" }));
    assert!(e["message"].as_str().unwrap().contains("name it"), "{e}");
    let e = a.mistake("run_health", json!({ "run": "marin-hero" }));
    assert_eq!((&e["error"], &e["next_hint"]), (&json!("NotFound"), &json!(r#"list_runs(filter="marin")"#)));
    let e = a.mistake("run_health", json!({ "run": HERO, "snapshot": 999 }));
    assert!(e["message"].as_str().unwrap().contains("999"), "{e}");
    let e = a.mistake("straggler_summary", json!({ "run": HERO, "step": 5 }));
    assert!(e["message"].as_str().unwrap().contains("no profile at step 5"), "{e}");
    let e = a.mistake("find_anomalies", json!({ "run": HERO, "metric": "loss" }));
    assert!(e["message"].as_str().unwrap().contains("there are project, run, kind"), "{e}");
    let e = a.mistake("compare_runs", json!({ "run_a": HERO, "run_b": HERO }));
    assert!(e["message"].as_str().unwrap().contains("same run"), "{e}");
    let e = a.mistake("eval_matrix", json!({ "runs": [HERO] }));
    assert!(e["message"].as_str().unwrap().contains("at least two"), "{e}");
    let e = a.mistake("eval_matrix", json!({ "runs": [format!("{HERO}@oops"), FORK] }));
    assert!(e["message"].as_str().unwrap().contains("invalid run@step"), "{e}");
    let e = a.mistake("eval_matrix", json!({ "runs": [format!("{HERO}@99999999"), FORK] }));
    assert!(e["message"].as_str().unwrap().contains("past the end"), "{e}");
    a.end();
}

#[test]
fn the_protocol_of_both_generations() {
    let dir = seeded();
    let mut a = Agent::greeted(dir.path());
    assert_eq!(a.ask("ping", json!({}))["result"], json!({}));
    let tools = a.ask("tools/list", json!({}))["result"]["tools"].clone();
    let names: Vec<&str> = tools.as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(names.len(), 8, "{names:?}");
    assert!(tools.as_array().unwrap().iter().all(|t| t["annotations"]["readOnlyHint"] == true));
    let code = |r: Value| r["error"]["code"].as_i64().unwrap_or_else(|| panic!("{r}"));
    assert_eq!(code(a.ask("resources/list", json!({}))), -32601);
    assert_eq!(code(a.call("delete_run", json!({}))), -32602);
    assert_eq!(code(a.ask("tools/call", json!({ "arguments": {} }))), -32602);
    for (line, want) in [
        ("{oops", -32700),
        (r#"{"id":1}"#, -32600),
        (r#""hi""#, -32600),
        (r#"{"jsonrpc":"2.0","id":{},"method":"ping"}"#, -32600),
    ] {
        a.write(line);
        assert_eq!(code(a.read()), want, "{line}");
    }
    // Neither a blank line nor a notification it does not know gets an answer.
    a.write("");
    a.write(r#"{"jsonrpc":"2.0","method":"notifications/roots/list_changed"}"#);
    // Several messages at once, as only version 2025-03-26 has them.
    a.write(r#"[{"jsonrpc":"2.0","id":"x","method":"ping"},{"jsonrpc":"2.0","method":"notifications/initialized"},{"jsonrpc":"2.0","id":"y","method":"nope"}]"#);
    let all = a.read();
    assert_eq!(
        (all.as_array().unwrap().len(), &all[0]["id"], &all[1]["error"]["code"]),
        (2, &json!("x"), &json!(-32601))
    );
    // Calls run side by side; each answer names its question.
    for id in ["a", "b", "c", "d"] {
        let call = json!({ "name": "run_health", "arguments": { "run": if id == "b" { FORK } else { HERO } } });
        a.write(&json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call", "params": call }).to_string());
    }
    let mut got: Vec<(String, bool)> = (0..4)
        .map(|_| a.read())
        .map(|r| (r["id"].as_str().unwrap().into(), r["result"]["content"][0]["text"].as_str().unwrap().contains(FORK)))
        .collect();
    got.sort();
    assert_eq!(got.iter().map(|g| g.1).collect::<Vec<_>>(), [false, true, false, false]);
    a.end();

    // Without a handshake: every request says what it speaks.
    let mut a = Agent::new(dir.path(), &["--project", "east"]);
    let meta = |version: &str| {
        json!({
            "io.modelcontextprotocol/protocolVersion": version,
            "io.modelcontextprotocol/clientCapabilities": {},
        })
    };
    let r = a.ask("server/discover", json!({ "_meta": meta("2026-07-28") }));
    let r = &r["result"];
    assert_eq!((&r["resultType"], &r["supportedVersions"]), (&json!("complete"), &json!(["2026-07-28"])));
    assert!(r["ttlMs"].as_u64().is_some() && r["cacheScope"] == "public" && r["capabilities"]["tools"].is_object());
    assert_eq!(r["_meta"]["io.modelcontextprotocol/serverInfo"]["name"], "trk");
    let r = a.ask("tools/list", json!({ "_meta": meta("2026-07-28") }));
    assert!(r["result"]["ttlMs"].as_u64().is_some() && r["result"]["tools"] == tools, "the same tools");
    let call = json!({ "name": "run_health", "arguments": { "run": HERO }, "_meta": meta("2026-07-28") });
    let r = a.ask("tools/call", call);
    assert_eq!((&r["result"]["resultType"], &r["result"]["isError"]), (&json!("complete"), &json!(false)));
    let r = a.ask("tools/list", json!({ "_meta": meta("2031-01-01") }));
    assert_eq!(r["error"]["code"], -32022);
    assert_eq!(r["error"]["data"], json!({ "supported": ["2026-07-28"], "requested": "2031-01-01" }));
    let half = json!({ "_meta": { "io.modelcontextprotocol/protocolVersion": "2026-07-28" } });
    assert_eq!(code(a.ask("tools/list", half)), -32602);
    a.end();
}

/// Questions piped in without waiting, as a shell script would.
#[test]
fn answers_arrive_even_after_the_last_question() {
    let dir = seeded();
    let mut a = Agent::new(dir.path(), &[]);
    let call = json!({ "name": "run_health", "arguments": { "project": "east", "run": HERO, "snapshot": 1 } });
    a.write(&json!({ "jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": call }).to_string());
    a.input = None;
    assert_eq!(a.read()["id"], 7);
    assert!(a.child.wait().unwrap().success());

    // Without a store the agent is told, instead of finding a dead server.
    let empty = tempfile::tempdir().unwrap();
    let mut a = Agent::greeted(empty.path());
    let e = a.mistake("list_runs", json!({}));
    assert!(e["message"].as_str().unwrap().contains("no store at"), "{e}");
    a.end();
}

/// While a server is writing, new questions see new data and pinned ones do not.
#[tokio::test]
async fn an_agent_follows_a_run_that_is_being_written() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = trk(dir.path()).args(["serve", "--listen", "127.0.0.1:0"]).stdout(Stdio::piped()).spawn().unwrap();
    let mut line = String::new();
    BufReader::new(server.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let base = line.split_whitespace().find(|w| w.starts_with("http://")).unwrap().to_owned();
    let http = reqwest::Client::new();
    let post = async |path: &str, body: Value| -> Value {
        let r = http.post(format!("{base}/v1/projects/p/runs{path}")).json(&body).send().await.unwrap();
        assert!(r.status().is_success(), "{path}: {}", r.text().await.unwrap());
        r.json().await.unwrap()
    };
    post("", json!({ "name": "r" })).await;
    let attempt = post("/r/attempts", json!({})).await["attempt_id"].clone();
    let writer = post(&format!("/r/attempts/{attempt}/writers"), json!({ "label": "w" })).await["writer_id"].clone();
    let log = async |seq: i64, steps: std::ops::Range<i64>, value: Option<f64>| {
        let value = value.map_or(json!("NaN"), |v| json!(v));
        let points: Vec<Value> = steps.map(|s| json!({ "metric": "loss", "step": s, "value": value })).collect();
        let batch = json!({ "attempt": attempt, "writer": writer, "seq": seq, "points": points });
        post("/r/batches", batch).await;
    };
    log(1, 0..100, Some(1.0)).await;

    let mut a = Agent::greeted(dir.path());
    let before = a.tool("run_health", json!({ "run": "r" }));
    assert_eq!((&before["nan_samples"]["status"], &before["steps"]["visible"]), (&json!("pass"), &json!(99)));
    log(2, 100..103, None).await;
    let start = std::time::Instant::now();
    let after = loop {
        let v = a.tool("run_health", json!({ "run": "r" }));
        if v["snapshot"] != before["snapshot"] {
            break v;
        }
        assert!(start.elapsed().as_secs() < 30, "never saw the new steps");
        std::thread::sleep(std::time::Duration::from_millis(100));
    };
    assert_eq!((&after["verdict"], &after["nan_samples"]["count"]), (&json!("ANOMALY"), &json!(3)));
    assert_eq!(after["nan_samples"]["first"], json!([100, "w", "loss", "NaN"]));
    let pinned = a.tool("run_health", json!({ "run": "r", "snapshot": before["snapshot"] }));
    assert_eq!((&pinned["snapshot"], &pinned["nan_samples"]), (&before["snapshot"], &before["nan_samples"]));
    a.end();
    server.kill().unwrap();
    server.wait().unwrap();
}
