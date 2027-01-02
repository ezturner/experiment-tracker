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
    assert_eq!((&v["ranked_by"], &v["slowest"]["work_ms"]), (&json!("elapsed"), &v["slowest"]["ms"]));
    assert_eq!((&v["rows"][0][0], &v["rows"][1][0]), (&json!("ncclKernel_AllToAll"), &json!("H2D_prefetch")));

    // Cross-step diff via `ref_step`: compare the incident step against the calm latest step.
    let calm_step = a.tool("straggler_summary", json!({ "run": HERO }))["step"].clone();
    let v_cross = a.tool("straggler_summary", json!({ "run": HERO, "step": step, "ref_step": calm_step }));
    assert_eq!((&v_cross["step"], &v_cross["ref_step"]), (&step, &calm_step));
    assert!(v_cross["against"].as_str().unwrap().contains("@step_"), "{v_cross}");
    assert_eq!(v_cross["columns"][3], "ref_ms", "{v_cross}");

    // Custom target + ref rank + cross-run diff (`ref_run`) expose `target` object and `ref_ms` column.
    let v_rank = a.tool("straggler_summary", json!({ "run": HERO, "step": step, "target": "0", "ref": "1" }));
    assert_eq!(v_rank["target"]["gpu"], "gpu_00", "{v_rank}");
    assert_eq!(v_rank["against"], "gpu_01", "{v_rank}");
    assert_eq!(v_rank["columns"][3], "ref_ms", "{v_rank}");
    let v_run = a.tool("straggler_summary", json!({ "run": HERO, "step": step, "ref_run": FORK }));
    assert_eq!(v_run["ref_run"], FORK, "{v_run}");
    assert_eq!(v_run["columns"][3], "ref_ms", "{v_run}");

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

    // Console log inspection tool returns a valid empty page when no chunks were logged.
    let v = a.tool("console_logs", json!({ "run": HERO, "tail": 50 }));
    assert_eq!(v["run"], HERO);
    assert_eq!(v["total_lines"], 0);
    assert!(v["rows"].as_array().unwrap().is_empty(), "{v}");

    // Anti-cherry-picking checkpoint eval scorecard across all domains.
    let v = a.tool("eval_matrix", json!({ "runs": [PARENT, HERO, FORK], "baseline": PARENT }));
    assert_eq!(v["baseline"]["run"], PARENT);
    assert!(v["baseline"]["snapshot"].as_i64().is_some(), "{v}");
    let snaps = v["snapshots"].as_array().unwrap().clone();
    assert_eq!(snaps.len(), 3, "{v}");
    assert!(v["evals"].as_u64().unwrap() >= 30, "{v}");
    let compared = v["compared"].as_array().unwrap();
    assert_eq!(compared.len(), 2);
    assert!(compared.iter().all(|c| c["snapshot"].as_i64().is_some()), "{v}");
    let fork_sum = &compared[1]["summary"];
    assert!(fork_sum["wins"].as_u64().unwrap() > fork_sum["losses"].as_u64().unwrap(), "{v}");
    assert!(fork_sum["losses"].as_u64().unwrap() >= 2, "{v}");
    assert_eq!(fork_sum["missing"], 0, "{v}");
    assert_eq!(fork_sum["unscored"], 0, "{v}");
    assert_eq!(fork_sum["hash_drifts"], 1, "{v}");
    assert_eq!(fork_sum["unverified"], 0, "{v}");
    assert_eq!(fork_sum["heldout"], "ok", "{v}");
    let regs = v["top_regressions"].as_array().unwrap();
    assert!(regs.iter().any(|r| r[1] == "humaneval_plus" && r.get(5) == Some(&json!("drift"))), "{regs:?}");

    // Pinning @step selects the exact baseline step and suggests run_health (not compare_runs(X, X)).
    let at_pair = a.tool(
        "eval_matrix",
        json!({ "runs": [format!("{HERO}@4000"), format!("{HERO}@3000")], "baseline": format!("{HERO}@3000") }),
    );
    assert_eq!(at_pair["baseline"]["step"], 3000, "{at_pair}");
    assert_eq!(at_pair["compared"][0]["step"], 4000, "{at_pair}");
    assert!(
        at_pair["next_hint"].as_str().unwrap().starts_with("run_health("),
        "same-run @step comparison must not hint compare_runs(X, X): {at_pair}"
    );

    // Per-column snapshots round-trip identically on the default Marin triple.
    let pinned_eval = a.tool("eval_matrix", json!({ "runs": [PARENT, HERO, FORK], "snapshots": snaps }));
    assert_eq!(pinned_eval["snapshots"], v["snapshots"]);
    assert_eq!(pinned_eval["baseline"]["step"], v["baseline"]["step"]);
    assert_eq!(pinned_eval["compared"][1]["summary"], v["compared"][1]["summary"]);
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

    let v = a.tool("query_sql", json!({ "run": HERO, "sql": "SELECT count(*) AS n FROM runs" }));
    assert!(v["snapshot"].is_i64() && v["not_at_snapshot"] == json!(["runs"]), "{v}");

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
    let e = a.mistake("run_health", json!({ "project": "east", "run": "marin-hero" }));
    assert_eq!(e["next_hint"], r#"list_runs(project="east", filter="marin")"#, "the hint stays in the project");
    let e = a.mistake("run_health", json!({ "project": "west", "run": "marin-hero" }));
    assert_eq!(e["next_hint"], r#"list_runs(filter="marin")"#, "there is no such project to stay in");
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
    assert_eq!(names.len(), 10, "{names:?}");
    assert!(names.contains(&"watch_run"), "{names:?}");
    assert!(names.contains(&"console_logs"), "{names:?}");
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

fn http_client() -> reqwest::Client {
    trk_core::http::build_client("http://127.0.0.1", std::time::Duration::from_secs(5), None).unwrap()
}

/// While a server is writing, new questions see new data and pinned ones do not.
#[tokio::test]
async fn an_agent_follows_a_run_that_is_being_written() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = trk(dir.path()).args(["serve", "--listen", "127.0.0.1:0"]).stdout(Stdio::piped()).spawn().unwrap();
    let mut line = String::new();
    BufReader::new(server.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let base = line.split_whitespace().find(|w| w.starts_with("http://")).unwrap().to_owned();
    let http = http_client();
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

    // `watch_run` returns immediately when already newer than `since_snapshot`, and wakes on live WAL writes.
    let watched = a.tool("watch_run", json!({ "run": "r", "since_snapshot": before["snapshot"], "timeout_s": 5 }));
    assert_eq!(watched["changed"], true, "{watched}");
    assert_eq!(watched["snapshot"], after["snapshot"], "{watched}");
    assert_eq!(watched["step"], 102, "{watched}");

    a.end();
    server.kill().unwrap();
    server.wait().unwrap();
}

/// Regression tests checking exact returned values for eval_matrix `@step` wide buckets,
/// multi-sample final buckets (Scan fallback), per-column `snapshots` after new writes,
/// unknown-direction metrics (`unscored`), missing hashes (`unverified`), and 6 long losing runs.
#[tokio::test]
async fn eval_matrix_exact_values_snapshots_and_brief_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = trk(dir.path()).args(["serve", "--listen", "127.0.0.1:0"]).stdout(Stdio::piped()).spawn().unwrap();
    let mut line = String::new();
    BufReader::new(server.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let base = line.split_whitespace().find(|w| w.starts_with("http://")).unwrap().to_owned();
    let http = http_client();
    let post = async |path: &str, body: Value| -> Value {
        let r = http.post(format!("{base}/v1/projects/p/runs{path}")).json(&body).send().await.unwrap();
        assert!(r.status().is_success(), "{path}: {}", r.text().await.unwrap());
        r.json().await.unwrap()
    };

    let make_run = |name: &str| {
        let post = &post;
        let name = name.to_owned();
        async move {
            post("", json!({ "name": name })).await;
            let att = post(&format!("/{name}/attempts"), json!({})).await["attempt_id"].clone();
            let w =
                post(&format!("/{name}/attempts/{att}/writers"), json!({ "label": "w" })).await["writer_id"].clone();
            (name, att, w)
        }
    };

    // Baseline: 30 on mmlu_5shot, 80 on piqa, 50 on unknown custom metric.
    let (b_name, b_att, b_w) = make_run("base").await;
    post(
        &format!("/{b_name}/batches"),
        json!({
            "attempt": b_att,
            "writer": b_w,
            "seq": 1,
            "points": [
                { "metric": "eval/core/mmlu_5shot", "step": 1000, "value": 30.0 },
                { "metric": "eval/core/mmlu_5shot", "step": 2000, "value": 30.0 },
                { "metric": "eval/core/piqa", "step": 2000, "value": 80.0 },
                { "metric": "eval/custom/mystery_bench", "step": 2000, "value": 50.0 }
            ]
        }),
    )
    .await;

    // Sparse run up to step 100_000 (buckets wider than 1) where step 100_000 collapses to 5.0
    // (step 99_000 was 99.0), piqa collapses to 20.0, and mystery_bench drops to 10.0.
    let (s_name, s_att, s_w) = make_run("sparse").await;
    let mut pts: Vec<Value> =
        (1..=99).map(|k| json!({ "metric": "eval/core/mmlu_5shot", "step": k * 1000, "value": k as f64 })).collect();
    pts.push(json!({ "metric": "eval/core/mmlu_5shot", "step": 100_000, "value": 5.0 }));
    pts.push(json!({ "metric": "eval/core/piqa", "step": 100_000, "value": 20.0 }));
    pts.push(json!({ "metric": "eval/custom/mystery_bench", "step": 100_000, "value": 10.0 }));
    post(&format!("/{s_name}/batches"), json!({ "attempt": s_att, "writer": s_w, "seq": 1, "points": pts })).await;

    // Dense run up to step 400_000 with evals every 50 steps so the final bucket has multiple samples.
    // Value at step s is s / 10_000.0; at step 399_800 it is 39.98, while the bucket median is lower.
    let (d_name, d_att, d_w) = make_run("dense").await;
    let mut dpts: Vec<Value> = Vec::new();
    let mut st = 0_i64;
    while st <= 400_000 {
        dpts.push(json!({ "metric": "eval/core/mmlu_5shot", "step": st, "value": (st as f64) / 10_000.0 }));
        st += 50;
    }
    post(&format!("/{d_name}/batches"), json!({ "attempt": d_att, "writer": d_w, "seq": 1, "points": dpts })).await;

    let mut a = Agent::greeted(dir.path());

    // Finding A + D + unverified hashes: `sparse@100000` must see 5.0 (loss) and piqa 20.0 (loss),
    // mystery_bench stays visible as unscored=1, and missing hashes report unverified=3.
    let r_sparse = a.tool("eval_matrix", json!({ "runs": ["base", "sparse@100000"] }));
    let sum = &r_sparse["compared"][0]["summary"];
    assert_eq!(sum["losses"], 2, "mmlu (5 vs 30) and piqa (20 vs 80) must both be losses: {r_sparse}");
    assert_eq!(sum["wins"], 0, "must not read step 99_000 value 99 as a win: {r_sparse}");
    assert_eq!(sum["unscored"], 1, "mystery_bench must be counted as unscored: {r_sparse}");
    assert_eq!(sum["unverified"], 3, "missing hashes must be flagged as unverified: {r_sparse}");
    let mmlu_reg = r_sparse["top_regressions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e[1] == "mmlu_5shot")
        .expect("mmlu_5shot regression");
    assert_eq!(mmlu_reg[2].as_f64().unwrap(), 5.0, "exact value at 100_000 must be 5.0: {mmlu_reg}");

    // Finding B: `dense@399849` must resolve the exact last sample (step 399_800 -> 39.98), not the bucket median.
    let r_dense = a.tool("eval_matrix", json!({ "runs": ["base", "dense@399849"] }));
    let mmlu_gain =
        r_dense["top_gains"].as_array().unwrap().iter().find(|e| e[1] == "mmlu_5shot").expect("mmlu_5shot gain");
    assert!((mmlu_gain[2].as_f64().unwrap() - 39.98).abs() < 1e-4, "expected exact 39.98, got {mmlu_gain}");

    // Finding C: pin snapshots before writing a new eval batch to `sparse`, then verify the pinned
    // call reproduces the original value (5.0) and original step (100_000), not the later write (95.0 at 105_000).
    let before = a.tool("eval_matrix", json!({ "runs": ["base", "sparse"] }));
    let saved_snaps = before["snapshots"].clone();
    assert_eq!(before["compared"][0]["step"], 100_000, "{before}");
    post(
        &format!("/{s_name}/batches"),
        json!({
            "attempt": s_att,
            "writer": s_w,
            "seq": 2,
            "points": [{ "metric": "eval/core/mmlu_5shot", "step": 105_000, "value": 95.0 }]
        }),
    )
    .await;
    // Wait until the store observes the new snapshot.
    let start = std::time::Instant::now();
    loop {
        let now = a.tool("eval_matrix", json!({ "runs": ["base", "sparse"] }));
        if now["snapshots"] != saved_snaps {
            assert_eq!(now["compared"][0]["step"], 105_000, "{now}");
            assert_eq!(now["compared"][0]["summary"]["wins"], 1, "{now}");
            break;
        }
        assert!(start.elapsed().as_secs() < 30, "never saw new eval batch");
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let pinned = a.tool("eval_matrix", json!({ "runs": ["base", "sparse"], "snapshots": saved_snaps }));
    assert_eq!(pinned["snapshots"], saved_snaps);
    assert_eq!(pinned["compared"][0]["step"], 100_000, "pinned step must come from snapshot data: {pinned}");
    assert_eq!(pinned["compared"][0]["summary"]["losses"], 2, "pinned verdict must match original: {pinned}");

    // Round-3 regression tests:
    // 1. Multi-sample final bucket where every eval peaked BEFORE the last step: step must be
    //    the true final step (399,950), never the peak's step (399,900).
    a.end();
    let (c_name, c_att, c_w) = make_run("collapse").await;
    let mut cpts: Vec<Value> = Vec::new();
    let mut cst = 0_i64;
    while cst <= 399_900 {
        cpts.push(json!({ "metric": "eval/core/mmlu_5shot", "step": cst, "value": 60.0 }));
        cst += 50;
    }
    cpts.push(json!({ "metric": "eval/core/mmlu_5shot", "step": 399_950, "value": 5.0 }));
    post(&format!("/{c_name}/batches"), json!({ "attempt": c_att, "writer": c_w, "seq": 1, "points": cpts })).await;

    // 2. Two writers logging different values (10 and 90) at the exact same step:
    //    the lowest writer's (10) counts, and pinned == unpinned.
    let (tw_name, tw_att, tw_w0) = make_run("twowriter").await;
    let tw_w1 =
        post(&format!("/{tw_name}/attempts/{tw_att}/writers"), json!({ "label": "w1" })).await["writer_id"].clone();
    post(
        &format!("/{tw_name}/batches"),
        json!({
            "attempt": tw_att,
            "writer": tw_w0,
            "seq": 1,
            "points": [{ "metric": "eval/core/mmlu_5shot", "step": 1000, "value": 10.0 }]
        }),
    )
    .await;
    post(
        &format!("/{tw_name}/batches"),
        json!({
            "attempt": tw_att,
            "writer": tw_w1,
            "seq": 1,
            "points": [{ "metric": "eval/core/mmlu_5shot", "step": 1000, "value": 90.0 }]
        }),
    )
    .await;

    // 3. Six 60-char runs where baseline has a different prefix and candidates differ in the middle
    //    (e.g. lr sweep): stay <= 1,500 B AND keep all 5 candidate names distinct.
    let mut long_names = vec![];
    for idx in 0..6 {
        let long = if idx == 0 {
            "qwen-72b-baseline-reference-checkpoint-abcdefghijabcdefghij".to_owned()
        } else {
            format!("llama-70b-sft-lr{idx}e4-abcdefghijabcdefghijabcdefghij-final")
        };
        let (n, att, w) = make_run(&long).await;
        let score = if idx == 0 { 80.0 } else { 20.0 };
        post(
            &format!("/{n}/batches"),
            json!({
                "attempt": att,
                "writer": w,
                "seq": 1,
                "points": [
                    { "metric": "eval/core/mmlu_5shot", "step": 1000, "value": score },
                    { "metric": "eval/core/piqa", "step": 1000, "value": score }
                ]
            }),
        )
        .await;
        long_names.push(n);
    }

    let mut a2 = Agent::greeted(dir.path());

    // Check collapse step == 399_950 (not peak step 399_900) and value == 5.0 (loss).
    let r_col = a2.tool("eval_matrix", json!({ "runs": ["base", "collapse"] }));
    assert_eq!(r_col["compared"][0]["step"], 399_950, "must report last step 399,950, not peak 399,900: {r_col}");
    assert_eq!(r_col["compared"][0]["summary"]["losses"], 1, "{r_col}");
    let r_col_pin = a2.tool("eval_matrix", json!({ "runs": ["base", "collapse@399900"] }));
    assert_eq!(r_col_pin["compared"][0]["summary"]["wins"], 1, "at 399,900 score was 60 (win): {r_col_pin}");

    // Check snapshots order when baseline is listed second AND when baseline is omitted from `runs`.
    let r_rev = a2.tool("eval_matrix", json!({ "runs": ["sparse", "base"], "baseline": "base" }));
    let rev_snaps = r_rev["snapshots"].clone();
    assert_eq!(rev_snaps[0], r_rev["compared"][0]["snapshot"], "snapshots[0] must match runs[0]: {r_rev}");
    assert_eq!(rev_snaps[1], r_rev["baseline"]["snapshot"], "snapshots[1] must match runs[1]: {r_rev}");
    let r_rev_repeat =
        a2.tool("eval_matrix", json!({ "runs": ["sparse", "base"], "baseline": "base", "snapshots": rev_snaps }));
    assert_eq!(r_rev_repeat["compared"][0]["step"], r_rev["compared"][0]["step"], "{r_rev_repeat}");
    assert_eq!(r_rev_repeat["compared"][0]["summary"], r_rev["compared"][0]["summary"], "{r_rev_repeat}");

    let r_extra = a2.tool("eval_matrix", json!({ "runs": ["sparse", "dense"], "baseline": "base" }));
    assert_eq!(r_extra["snapshots"].as_array().unwrap().len(), 2, "snapshots must match runs.len(): {r_extra}");
    let r_extra_repeat = a2.tool(
        "eval_matrix",
        json!({
            "runs": ["sparse", "dense"],
            "baseline": "base",
            "snapshots": r_extra["snapshots"],
            "baseline_snapshot": r_extra["baseline_snapshot"]
        }),
    );
    assert_eq!(r_extra_repeat["compared"][0]["summary"], r_extra["compared"][0]["summary"], "{r_extra_repeat}");
    assert_eq!(r_extra_repeat["baseline"]["snapshot"], r_extra["baseline"]["snapshot"], "{r_extra_repeat}");

    // Check two writers (10 and 90 at step 1000): the lowest writer's 10 (loss vs 30), pinned == unpinned.
    let r_tw = a2.tool("eval_matrix", json!({ "runs": ["base", "twowriter"] }));
    let r_tw_pin = a2.tool("eval_matrix", json!({ "runs": ["base", "twowriter"], "snapshots": r_tw["snapshots"] }));
    assert_eq!(r_tw["compared"][0]["summary"]["losses"], 1, "the lowest writer logged 10 (loss): {r_tw}");
    assert_eq!(r_tw["top_regressions"][0][2].as_f64().unwrap(), 10.0, "{r_tw}");
    assert_eq!(r_tw_pin["compared"][0]["summary"], r_tw["compared"][0]["summary"], "pinned must match unpinned");

    // Check six 60-char runs: <= 1,500 B, distinct names, and regressions flagged via top_regressions_more.
    let raw = a2.call("eval_matrix", json!({ "runs": long_names }));
    assert_eq!(raw["result"]["isError"], json!(false), "{raw}");
    let text = raw["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.len() <= 1_500, "payload exceeded BRIEF 1500 B: {} bytes: {text}", text.len());
    let parsed: Value = serde_json::from_str(text).unwrap();
    assert!(parsed["top_regressions_more"].as_u64().unwrap_or(0) > 0, "trimmed regressions must be flagged: {text}");
    let names: std::collections::BTreeSet<&str> =
        parsed["compared"].as_array().unwrap().iter().filter_map(|c| c["run"].as_str()).collect();
    assert_eq!(names.len(), 5, "compacted run names must stay distinct: {names:?}");

    a2.end();
    server.kill().unwrap();
    server.wait().unwrap();
}

/// `trk serve` on a directory of its own, and what a run logs to it.
struct Served {
    child: Child,
    runs: String,
    http: reqwest::Client,
}

impl Served {
    fn new(data: &Path) -> Self {
        let mut child = trk(data).args(["serve", "--listen", "127.0.0.1:0"]).stdout(Stdio::piped()).spawn().unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
        let base = line.split_whitespace().find(|w| w.starts_with("http://")).unwrap();
        Self { child, runs: format!("{base}/v1/projects/p/runs"), http: http_client() }
    }
    async fn post(&self, path: &str, body: Value) -> Value {
        let r = self.http.post(format!("{}{path}", self.runs)).json(&body).send().await.unwrap();
        assert!(r.status().is_success(), "{path}: {}", r.text().await.unwrap());
        r.json().await.unwrap()
    }
    /// A run whose one writer logged `points`: metric, step and value.
    async fn run(&self, name: &str, points: &[(&str, i64, f64)]) {
        self.post("", json!({ "name": name })).await;
        let attempt = self.post(&format!("/{name}/attempts"), json!({})).await["attempt_id"].clone();
        let writers = format!("/{name}/attempts/{attempt}/writers");
        let writer = self.post(&writers, json!({ "label": "w" })).await["writer_id"].clone();
        let points: Vec<Value> = points
            .iter()
            .map(|(metric, step, value)| json!({ "metric": metric, "step": step, "value": value }))
            .collect();
        let batch = json!({ "attempt": attempt, "writer": writer, "seq": 1, "points": points });
        self.post(&format!("/{name}/batches"), batch).await;
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[tokio::test]
async fn a_comparison_reports_the_operands_of_its_difference() {
    let dir = tempfile::tempdir().unwrap();
    let s = Served::new(dir.path());
    let loss = |points: &[(i64, f64)]| points.iter().map(|(step, v)| ("train/loss", *step, *v)).collect::<Vec<_>>();
    s.run("a", &loss(&[(0, 2.0), (1, 2.0)])).await;
    s.run("dense", &loss(&[(0, 1.0), (1, 3.0), (2, 5.0)])).await;
    s.run("sparse", &loss(&[(0, 1.0), (2, 5.0)])).await;
    s.run("later", &loss(&[(50, 1.0), (51, 5.0)])).await;
    let mut agent = Agent::greeted(dir.path());
    // `sparse` logged nothing at step 1: 3 is halfway between its neighbours, and said to be.
    for (b, between) in [("dense", Value::Null), ("sparse", json!(["train/loss"]))] {
        let v = agent.tool("compare_runs", json!({ "run_a": "a", "run_b": b, "align": "step" }));
        assert_eq!(
            v["rows"][0].as_array().unwrap()[..5],
            json!(["train/loss", 1, 2, 3, 1]).as_array().unwrap()[..],
            "{v}"
        );
        assert_eq!(v["b_interpolated"], between, "{v}");
    }
    // Without a step in common there is no difference to report.
    let v = agent.tool("compare_runs", json!({ "run_a": "a", "run_b": "later", "align": "step" }));
    assert_eq!(v["rows"], json!([]), "{v}");
    agent.end();
}

/// A Chinese character is three bytes of UTF-8 and an emoji four.
#[tokio::test]
async fn an_answer_is_short_in_every_language_and_keeps_a_row() {
    let dir = tempfile::tempdir().unwrap();
    let s = Served::new(dir.path());
    s.run("r", &[("train/loss", 1, 1.0)]).await;
    let completions = [
        "第一步，先读取给定的时间区间，将所有的日期换算为同一个时区，再按时间从早到晚逐项排列。这里采用左闭右开的区间表示方式。\n第二步，逐项检查是否存在日期交叉的情况。如果两个区间前后紧邻，则合并后再计算天数，同时把重复出现的日期只计算一次。\n第三步，将得到的总天数与原始日历逐日对应，确认最后的日期不在区间范围之内，按照上述方式可以得到最终结果为十四天。",
        "首先，把两个列表依照它们给出的起止日期逐项相加。为方便人工核对，在整个操作过程中将保留原有的排列次序以及各个区间的名称。\n然后按照日历检查每个区间的起止日期，认为只要一个日期写在题目里就应该计入总数。这样就把最后一天也算进了每个区间的长度。\n最后把这些时间长度全部相加，题目中的几个时间区间虽然彼此有少量交叉，仍然分别使用各自的完整时长，得到总数为十八天。",
    ];
    for (i, completion) in completions.iter().enumerate() {
        let episode = json!({ "episode_id": 7, "prompt": "计算总天数。", "completion": completion, "reward": 1 - i,
            "verifier": "calendar", "verifier_output": "Check interval endpoints." });
        s.post("/r/rollouts", json!({ "step": i + 1, "episodes": [episode] })).await;
    }
    // The verifier's own words are the row, and too long for an answer.
    let long = |id: usize| {
        json!({ "episode_id": id, "prompt": "🧮".repeat(300), "completion": "🙂".repeat(900),
        "reward": 0, "verifier": "日历".repeat(200), "verifier_output": "🚫".repeat(900) })
    };
    s.post("/r/rollouts", json!({ "step": 3, "episodes": (0..40).map(long).collect::<Vec<_>>() })).await;
    // Six checkpoints whose names are as long as they get, and differ in the middle.
    let names: Vec<String> = (0..6).map(|i| format!("{}lr{i}e4{}", "a-".repeat(30), "-z".repeat(30))).collect();
    for (i, name) in names.iter().enumerate() {
        let score = if i == 0 { 80.0 } else { 20.0 };
        s.run(name, &[("eval/core/数学推理能力综合测评_accuracy", 1000, score), ("eval/core/piqa", 1000, score)]).await;
    }
    // A metric's name may be long as well.
    let loss = format!("train/{}/loss", "损失函数".repeat(60));
    let sides = [format!("a{}", names[0]), format!("b{}", names[0])];
    for (run, value) in sides.iter().zip([2.0, 1.0]) {
        s.run(run, &[(&loss, 1, value), (&loss, 2, value)]).await;
    }

    let mut a = Agent::greeted(dir.path());
    let v = a.tool("rollout_failures", json!({ "run": "r", "step": 2 }));
    assert_eq!((&v["episodes"]["fail"], &v["rows"][0][0], v.get("more")), (&json!(1), &json!(7), None), "{v}");
    assert!(v["example"]["diff"].as_array().is_some_and(|d| !d.is_empty()), "{v}");
    let v = a.tool("rollout_failures", json!({ "run": "r", "step": 3 }));
    let shown = v["rows"].as_array().unwrap().len();
    assert!(shown >= 1 && v["more"] == 40 - shown, "{v}");

    // Names this long leave no room for a hint.
    let r = a.call("eval_matrix", json!({ "runs": names }));
    let text = r["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.len() <= BRIEF, "{} bytes: {text}", text.len());
    let v: Value = serde_json::from_str(text).unwrap();
    let compared = v["compared"].as_array().unwrap();
    let mut shown: Vec<&str> = compared.iter().map(|c| c["run"].as_str().unwrap()).collect();
    shown.sort_unstable();
    shown.dedup();
    assert_eq!(shown.len(), 5, "every checkpoint can be told from the others: {v}");
    assert!(compared.iter().all(|c| c["summary"]["losses"] == 2), "{v}");
    assert!(!v["top_regressions"].as_array().unwrap().is_empty(), "{v}");

    let v = a.tool("compare_runs", json!({ "run_a": sides[0], "run_b": sides[1], "align": "step" }));
    assert_eq!((&v["a"]["run"], &v["b"]["run"]), (&json!(sides[0]), &json!(sides[1])), "{v}");
    assert_eq!((v["rows"].as_array().unwrap().len(), &v["rows"][0][4]), (1, &json!(-1)), "{v}");
    a.end();
}
