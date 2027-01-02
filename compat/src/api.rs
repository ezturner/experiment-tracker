//! `POST /graphql`: runs, artifacts, sweeps, alerts and file uploads.

use crate::{
    Adapter, CLIENT, Failure, LOCAL, Shared, TAKEN, check_name, full_name,
    graphql::{self, Field},
    history_writer_for, principal_from, project_slug, rows, slug, sweeps, system_writer_for, wire,
};
use axum::{
    Json,
    body::Bytes,
    extract::State,
    http::{Extensions, HeaderMap},
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::{
    collections::HashMap,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};
use trk_core::{
    AttemptRecord, Error, Event, GlobalAttemptId, Result, RunId, RunRecordV4, RunState, SummaryValues, WriterSpec,
    api::{CreateRun, PatchRun},
    artifact::SweepRecord,
    auth::{Principal, ProjectAction},
    float::Float,
};

#[derive(Deserialize)]
struct Request {
    query: String,
    #[serde(default, rename = "operationName")]
    operation: Option<String>,
    #[serde(default)]
    variables: Option<Map<String, Value>>,
}

fn text<'a>(input: &'a Value, key: &str) -> Option<&'a str> {
    input.get(key).and_then(Value::as_str).filter(|s| !s.is_empty())
}
fn owned(input: &Value, key: &str) -> Option<String> {
    text(input, key).map(str::to_owned)
}

/// `{"lr": {"value": 3e-4}}` becomes `{"lr": 3e-4}`; the client's own notes are left out.
fn config(input: &Value) -> Option<Value> {
    let wrapped = rows::object(text(input, "config")?)?;
    let plain = wrapped.into_iter().filter(|(k, _)| k != wire::INTERNAL && k != wire::VERSION).map(|(k, v)| match v {
        Value::Object(mut m) if m.contains_key("value") => (k, m.remove("value").unwrap_or_default()),
        other => (k, other),
    });
    Some(Value::Object(plain.collect()))
}

fn now_running(state: RunState) -> Option<RunState> {
    (state != RunState::Running).then_some(RunState::Running)
}

fn header_writer_label(headers: &HeaderMap) -> Option<&str> {
    let hdr = |k: &str| headers.get(k).and_then(|v| v.to_str().ok()).map(str::trim).filter(|s| !s.is_empty());
    hdr("x-wandb-label").or_else(|| hdr("x-trk-writer-label"))
}

fn sign_agent_token(store_id: &str, entity: &str, project: &str, sweep: &str) -> String {
    static NONCE: AtomicU64 = AtomicU64::new(0);
    let payload = json!([entity, project, sweep, NONCE.fetch_add(1, Relaxed)]).to_string();
    let hex_payload: String = payload.bytes().map(|b| format!("{b:02x}")).collect();
    let key = blake3::derive_key("trk-compat-sweep-agent-v1", store_id.as_bytes());
    let mac = &blake3::keyed_hash(&key, hex_payload.as_bytes()).to_hex()[..16];
    format!("agent-{hex_payload}.{mac}")
}

fn verify_agent_token(store_id: &str, id: &str) -> Option<(String, String, String)> {
    let rest = id.strip_prefix("agent-")?;
    let (hex_payload, sig) = rest.split_once('.')?;
    let key = blake3::derive_key("trk-compat-sweep-agent-v1", store_id.as_bytes());
    let expected = &blake3::keyed_hash(&key, hex_payload.as_bytes()).to_hex()[..16];
    if blake3::hash(sig.as_bytes()) != blake3::hash(expected.as_bytes()) || !hex_payload.len().is_multiple_of(2) {
        return None;
    }
    let mut bytes = Vec::with_capacity(hex_payload.len() / 2);
    for i in (0..hex_payload.len()).step_by(2) {
        bytes.push(u8::from_str_radix(&hex_payload[i..i + 2], 16).ok()?);
    }
    let arr: Vec<Value> = serde_json::from_slice(&bytes).ok()?;
    Some((arr.first()?.as_str()?.to_owned(), arr.get(1)?.as_str()?.to_owned(), arr.get(2)?.as_str()?.to_owned()))
}

fn sweep_json(sw: &SweepRecord, entity: &str, project: &str, runs: Vec<Value>) -> Value {
    json!({
        "id": format!("sweep-{}", sw.id),
        "name": sw.name,
        "state": sw.state,
        "config": sw.config.to_string(),
        "description": sw.description,
        "runCount": sw.run_count,
        "createdAt": sw.created_at.to_string(),
        "updatedAt": sw.updated_at.to_string(),
        "project": project_json(entity, project),
        "runs": { "edges": runs.into_iter().map(|node| json!({ "node": node })).collect::<Vec<_>>() },
    })
}

impl Adapter {
    /// Creates or updates a run. The client sends this once when a process starts, and again
    /// whenever the config or name changes.
    async fn upsert(&self, principal: &Principal, input: &Value, headers: &HeaderMap) -> Result<Value> {
        let entity = text(input, "entityName").unwrap_or(LOCAL);
        let project = text(input, "modelName").unwrap_or("uncategorized");
        principal.require_project(&project_slug(entity, project), ProjectAction::Write)?;
        let project_id = self.project(entity, project).await?;
        let raw = owned(input, "name").unwrap_or_else(|| {
            let seed = format!("{}/{}/{input}", trk_store::now_ms(), std::process::id());
            blake3::hash(seed.as_bytes()).to_hex()[..8].to_owned()
        });
        let tags: Option<Vec<String>> = input
            .get("tags")
            .and_then(Value::as_array)
            .map(|t| t.iter().filter_map(Value::as_str).map(Into::into).collect());
        let config = config(input);
        let notes = owned(input, "notes").or_else(|| owned(input, "description"));
        let mut host = Map::new();
        for (from, to) in [("host", "host"), ("jobType", "job_type"), ("jobRepo", "repo"), ("sweep", "sweep")] {
            host.extend(text(input, from).map(|v| (to.to_owned(), v.into())));
        }
        host.insert("client".into(), CLIENT.into());
        let made = self
            .store
            .create_run(
                project_id,
                CreateRun {
                    name: slug(&raw),
                    external_name: Some(raw.clone()),
                    display_name: owned(input, "displayName"),
                    group: owned(input, "groupName"),
                    tags: tags.clone().unwrap_or_default(),
                    notes: notes.clone(),
                    config: config.clone().unwrap_or_else(|| json!({})),
                    git_sha: owned(input, "commit"),
                    command: owned(input, "jobProgram"),
                    host_meta: host.into(),
                    ..CreateRun::default()
                },
            )
            .await?;
        let id = RunId(made.run_id);
        let run = self.store.runs.claim_run(id, &raw).await?;
        check_name("run", &run.name, run.external_name.as_deref(), &raw)?;

        // Shared mode: a labeled writer joining an active running run attaches to the current
        // attempt instead of forcing a restart.
        let hdr = |k: &str| headers.get(k).and_then(|v| v.to_str().ok()).map(str::trim).filter(|s| !s.is_empty());
        let shared_label = text(input, "label")
            .or_else(|| text(input, "x_label"))
            .or_else(|| hdr("x-wandb-label"))
            .or_else(|| hdr("x-trk-writer-label"));
        let shared_mode = input.get("shared").and_then(Value::as_bool).unwrap_or(false)
            || hdr("x-wandb-shared").is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1")
            || shared_label.is_some();
        let primary = input
            .get("primary")
            .or_else(|| input.get("x_primary"))
            .and_then(Value::as_bool)
            .or_else(|| hdr("x-wandb-primary").and_then(|v| v.parse::<bool>().ok()))
            .unwrap_or(true);

        // Only a process that is starting says where it runs. One that starts over a run with data
        // is a restart, with its own line numbers. The same startup sent again finds no data yet.
        let starting = text(input, "host").is_some() || text(input, "jobProgram").is_some();
        let graph = self.store.runs.graph(id).await?;
        // Read after the attempts: a new one also sets the run running.
        let run = self.store.runs.get_run_by_id(id).await?;
        let active_attempt = match graph.attempts.iter().rev().find(|a| !a.deleted) {
            Some(a) if shared_mode && !run.state.is_terminal() && a.ended_at.is_none() => a.id,
            Some(a) if starting && (run.state.is_terminal() || self.is_used(a).await?) => {
                self.next_attempt(&graph).await?
            }
            Some(a) => a.id,
            None => self.next_attempt(&graph).await?,
        };
        if let Some(lbl) = shared_label {
            self.store.runs.register_writer(id, &history_writer_for(Some(lbl))).await?;
            if primary {
                self.primary_writers.lock().entry((id, active_attempt)).or_default().insert(lbl.to_owned());
            }
        }
        let mut summary = vec![];
        if let Some(row) = text(input, "summaryMetrics").and_then(rows::object) {
            rows::flatten(
                &row,
                &mut |k, v| summary.push((k, SummaryValues { sum: Some(v), ..SummaryValues::default() })),
                &mut |_| {},
            );
        }
        let state = match text(input, "state").and_then(RunState::parse) {
            Some(s) if run.state.can_become(s) => Some(s),
            _ if starting || made.created => now_running(run.state),
            _ => None,
        };
        let mut patch = PatchRun {
            state,
            summary: (!summary.is_empty()).then(|| summary.into_iter().collect()),
            ..PatchRun::default()
        };
        if !made.created {
            patch.display_name = owned(input, "displayName");
            patch.group = owned(input, "groupName");
            patch.tags = tags;
            patch.notes = notes;
            patch.config = config.filter(|c| c.as_object().is_some_and(|c| !c.is_empty()));
        }
        let run = self.store.patch_run(id, patch, None).await?;
        let mut bucket = self.bucket(&run, &raw, shared_label).await?;
        bucket["project"] = project_json(entity, project);
        Ok(json!({ "bucket": bucket, "inserted": made.created }))
    }

    /// The newest line of a file in each attempt that has any.
    async fn lines(&self, run: RunId, writer: &WriterSpec) -> Result<HashMap<GlobalAttemptId, i64>> {
        let slot = writer.logical_slot();
        let graph = self.store.runs.graph(run).await?;
        let Some(w) = graph.writers.iter().find(|w| w.logical_slot == slot) else { return Ok(HashMap::new()) };
        let seqs = self.store.metrics.seqs(run, w.id).await?;
        Ok(seqs.into_iter().map(|(attempt, [_, newest])| (attempt, newest)).collect())
    }

    /// How many lines a file of this run has. An attempt that started over replaced the lines of
    /// those before it; one without lines goes on from there.
    async fn line_count(&self, run: RunId, writer: &WriterSpec) -> Result<i64> {
        let lines = self.lines(run, writer).await?;
        let graph = self.store.runs.graph(run).await?;
        let mut attempts = graph.attempts.iter().rev().filter(|a| !a.deleted);
        Ok(attempts.find_map(|a| lines.get(&a.id).copied()).unwrap_or(0))
    }

    /// Whether an attempt has lines of its own, or has ended and takes no more.
    async fn is_used(&self, a: &AttemptRecord) -> Result<bool> {
        if a.ended_at.is_some() {
            return Ok(true);
        }
        let graph = self.store.runs.graph(a.run).await?;
        for w in &graph.writers {
            if self.store.metrics.seqs(a.run, w.id).await?.iter().any(|(att, _)| *att == a.id) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// A run in the client's terms, with what it needs to resume: line counts, the last step, the
    /// config and the summary.
    async fn bucket(&self, r: &RunRecordV4, name: &str, label: Option<&str>) -> Result<Value> {
        let history = self.line_count(r.id, &history_writer_for(label)).await?;
        let events = self.line_count(r.id, &system_writer_for(label)).await?;
        let log_lines = self.store.log_line_count(r.id).await?;
        let runtime = r.summary.get("_runtime").and_then(|s| s.sum).unwrap_or(0.0);
        let mut summary: Map<String, Value> =
            r.summary.iter().filter_map(|(k, v)| Some((k.clone(), json!(Float(v.sum.or(v.lst)?))))).collect();
        // The runs table lags behind the data by a moment, and a quick restart must not.
        let last_step = self.store.metrics.watermarks(r.id).await?.visible_step.or(r.last_step);
        let mut tail = vec![];
        if let (Some(step), true) = (last_step, history > 0) {
            let row = json!({ "_step": step, "_runtime": runtime, "_timestamp": r.last_visible_ms.unwrap_or(r.updated_at) as f64 / 1000.0 });
            tail.push(row.to_string());
            summary.insert("_step".into(), step.into());
        }
        let config: Map<String, Value> =
            r.config.as_object().into_iter().flatten().map(|(k, v)| (k.clone(), json!({ "value": v }))).collect();
        Ok(json!({
            "id": format!("run-{}", r.id), "name": name, "displayName": r.display_name.as_deref().unwrap_or(name),
            "description": r.notes, "notes": r.notes, "groupName": r.group, "group": r.group, "tags": r.tags,
            "state": r.state.as_str(), "commit": r.git_sha,
            "sweepName": r.host_meta.get("sweep").cloned().unwrap_or(Value::Null),
            "jobType": r.host_meta.get("job_type"),
            "config": Value::Object(config).to_string(), "summaryMetrics": Value::Object(summary).to_string(),
            "historyLineCount": history, "eventsLineCount": events, "logLineCount": log_lines,
            "historyTail": json!(tail).to_string(), "eventsTail": "[]",
            // Present once a process has started the run, as opposed to only naming it.
            (wire::CONFIG): json!({ "t": {} }).to_string(),
        }))
    }

    /// `model(name, entityName) { bucket(name) artifact(name) artifactType(name) sweep(sweepName) }`.
    async fn model(&self, principal: &Principal, f: &Field, headers: &HeaderMap) -> Result<Value> {
        let entity = f.text("entityName").filter(|e| !e.is_empty()).unwrap_or(LOCAL);
        let project = f.text("name").unwrap_or("uncategorized");
        principal.require_project(&project_slug(entity, project), ProjectAction::Read)?;
        let mut out = project_json(entity, project);
        for child in &f.fields {
            match child.name.as_str() {
                "bucket" | "run" => {
                    let name = child.text("name").unwrap_or("");
                    let found = match self.run(entity, project, name).await {
                        Ok(r) => self.bucket(&r, name, header_writer_label(headers)).await?,
                        Err(Error::NotFound(_)) => Value::Null,
                        Err(e) => return Err(e),
                    };
                    out[child.key.as_str()] = found;
                }
                "artifact" => {
                    let name = child.text("name").unwrap_or("");
                    out[child.key.as_str()] = self.query_artifact_by_name(entity, project, name, headers).await?;
                }
                "artifactType" => {
                    let type_name = child.text("name").unwrap_or("model");
                    let mut at_json = json!({ "id": format!("atype-{type_name}"), "name": type_name });
                    for sub in &child.fields {
                        match sub.name.as_str() {
                            "artifact" => {
                                let name = sub.text("name").unwrap_or("");
                                at_json[sub.key.as_str()] =
                                    self.query_artifact_by_name(entity, project, name, headers).await?;
                            }
                            "artifactCollection" => {
                                let cname = sub.text("name").unwrap_or("");
                                at_json[sub.key.as_str()] =
                                    self.query_artifact_collection(entity, project, cname, headers).await?;
                            }
                            _ => {}
                        }
                    }
                    out[child.key.as_str()] = at_json;
                }
                "artifactCollection" => {
                    let cname = child.text("name").unwrap_or("");
                    out[child.key.as_str()] = self.query_artifact_collection(entity, project, cname, headers).await?;
                }
                "sweep" => {
                    let sname = child.text("sweepName").or_else(|| child.text("name")).unwrap_or("");
                    out[child.key.as_str()] = self.query_sweep(entity, project, sname).await?;
                }
                _ => {}
            }
        }
        Ok(out)
    }

    async fn query_artifact_collection(
        &self,
        entity: &str,
        project_name: &str,
        collection: &str,
        headers: &HeaderMap,
    ) -> Result<Value> {
        let proj = match self.store.project(&project_slug(entity, project_name)).await {
            Ok(p) => p,
            Err(Error::NotFound(_)) => return Ok(Value::Null),
            Err(e) => return Err(e),
        };
        let all = self.store.list_artifacts(&proj).await?;
        let target = slug(collection);
        let Some(summary) = all.into_iter().find(|s| s.artifact.name == target) else {
            return Ok(Value::Null);
        };
        let mut edges = vec![];
        if let Some(latest) = summary.latest_version {
            for idx in 0..latest {
                if let Ok(node) =
                    self.query_artifact_by_name(entity, project_name, &format!("{collection}:v{idx}"), headers).await
                    && !node.is_null()
                {
                    edges.push(json!({ "node": node }));
                }
            }
        }
        Ok(json!({
            "id": format!("acol-{}", summary.artifact.id.0),
            "name": summary.artifact.name,
            "description": summary.artifact.description,
            "defaultArtifactType": {
                "id": format!("atype-{}", summary.artifact.kind.as_str()),
                "name": summary.artifact.kind.as_str(),
            },
            "artifacts": { "edges": edges },
        }))
    }

    async fn upsert_sweep(&self, principal: &Principal, input: &Value) -> Result<Value> {
        let entity = text(input, "entityName").unwrap_or(LOCAL);
        let project = text(input, "projectName").unwrap_or("uncategorized");
        principal.require_project(&project_slug(entity, project), ProjectAction::Write)?;
        let project_id = self.project(entity, project).await?;
        let config = text(input, "config").map(sweeps::parse_config);
        let sw = self
            .store
            .runs
            .upsert_sweep(project_id, text(input, "name"), config, owned(input, "description"), owned(input, "state"))
            .await?;
        Ok(json!({
            "sweep": sweep_json(&sw, entity, project, vec![]),
            "configValidationWarnings": [],
        }))
    }

    async fn query_sweep(&self, entity: &str, project_name: &str, sweep_name: &str) -> Result<Value> {
        let proj = match self.store.project(&project_slug(entity, project_name)).await {
            Ok(p) => p,
            Err(Error::NotFound(_)) => return Ok(Value::Null),
            Err(e) => return Err(e),
        };
        let sw = match self.store.runs.get_sweep(proj.id, sweep_name).await {
            Ok(sw) => sw,
            Err(Error::NotFound(_)) => return Ok(Value::Null),
            Err(e) => return Err(e),
        };
        let all_runs = self.store.runs.all_runs(proj.id).await?;
        let mut run_nodes = vec![];
        for r in all_runs.into_iter().filter(|r| {
            r.deleted_at.is_none() && r.host_meta.get("sweep").and_then(Value::as_str) == Some(sw.name.as_str())
        }) {
            let ext = r.external_name.clone().unwrap_or_else(|| r.name.clone());
            run_nodes.push(self.bucket(&r, &ext, None).await?);
        }
        Ok(sweep_json(&sw, entity, project_name, run_nodes))
    }

    async fn create_agent(&self, principal: &Principal, input: &Value) -> Result<Value> {
        let entity = text(input, "entityName").unwrap_or(LOCAL);
        let project = text(input, "projectName").unwrap_or("uncategorized");
        principal.require_project(&project_slug(entity, project), ProjectAction::Write)?;
        let sweep_name = text(input, "sweep").ok_or_else(|| Error::invalid("createAgent needs sweep"))?;
        let proj = self.store.project(&project_slug(entity, project)).await?;
        let _sw = self.store.runs.get_sweep(proj.id, sweep_name).await?;
        let host = text(input, "host").unwrap_or("localhost").to_owned();
        let id = sign_agent_token(&self.store.store_id, entity, project, sweep_name);
        Ok(json!({
            "agent": { "id": id, "name": id, "state": "RUNNING", "host": host }
        }))
    }

    async fn agent_heartbeat(&self, principal: &Principal, input: &Value) -> Result<Value> {
        let id = text(input, "id").ok_or_else(|| Error::invalid("agentHeartbeat needs id"))?;
        let (entity, project, sweep_name) = verify_agent_token(&self.store.store_id, id)
            .ok_or_else(|| Error::NotFound(format!("agent '{id}' not found")))?;
        principal.require_project(&project_slug(&entity, &project), ProjectAction::Write)?;
        let proj = self.store.project(&project_slug(&entity, &project)).await?;
        let sw = self.store.runs.get_sweep(proj.id, &sweep_name).await?;
        let commands = if sw.state != "RUNNING" {
            json!([{ "type": "exit" }])
        } else {
            // Only issue a new run command if the agent does not currently report a running run.
            let busy = input
                .get("runState")
                .and_then(Value::as_str)
                .and_then(|s| serde_json::from_str::<Map<String, Value>>(s).ok())
                .is_some_and(|m| m.values().any(|v| v == "running" || v == "preempting"));
            if busy {
                json!([])
            } else {
                let idx = sw.run_count as u64;
                match sweeps::next_params(&sw.name, &sw.config, idx) {
                    Some(args) => {
                        let updated = self.store.runs.bump_sweep_runs(proj.id, &sw.name).await?;
                        let run_seed = format!("{}/{}/{}", sw.name, updated.run_count, trk_store::now_ms());
                        let run_id = blake3::hash(run_seed.as_bytes()).to_hex()[..8].to_owned();
                        json!([{ "type": "run", "run_id": run_id, "args": args }])
                    }
                    None => {
                        self.store
                            .runs
                            .upsert_sweep(proj.id, Some(&sw.name), None, None, Some("FINISHED".into()))
                            .await?;
                        json!([{ "type": "exit" }])
                    }
                }
            }
        };
        Ok(json!({
            "agent": { "id": id, "state": if sw.state == "RUNNING" { "RUNNING" } else { "STOPPED" } },
            "commands": commands.to_string(),
        }))
    }

    async fn alert(&self, principal: &Principal, input: &Value) -> Result<Value> {
        let field = |k: &str| text(input, k).unwrap_or("");
        principal.require_project(&project_slug(field("entityName"), field("projectName")), ProjectAction::Write)?;
        let run = self.run(field("entityName"), field("projectName"), field("runName")).await?;
        let detail =
            json!({ "title": text(input, "title"), "text": text(input, "text"), "severity": text(input, "severity") });
        self.store
            .add_event(run.id, &Event { kind: "alert".into(), step: run.last_step, detail, ..Event::default() })
            .await?;
        Ok(json!({ "success": true }))
    }

    async fn mutate(&self, principal: &Principal, f: &Field, headers: &HeaderMap) -> Result<Option<Value>> {
        let input = f.args.get("input").unwrap_or(&Value::Null);
        Ok(Some(match f.name.as_str() {
            "upsertBucket" => self.upsert(principal, input, headers).await?,
            "createRunFiles" => self.create_files(principal, input, headers).await?,
            "notifyScriptableRunAlert" => self.alert(principal, input).await?,
            "upsertModel" => {
                let entity = text(input, "entityName").unwrap_or(LOCAL);
                let project = text(input, "name").ok_or_else(|| Error::invalid("a project needs a name"))?;
                principal.require_project(&project_slug(entity, project), ProjectAction::Write)?;
                self.project(entity, project).await?;
                json!({ "model": project_json(entity, project), "project": project_json(entity, project), "inserted": true })
            }
            // Artifacts
            "createArtifactType" => self.create_artifact_type(principal, input).await?,
            "createArtifactCollection" | "createArtifactSequence" => {
                self.create_artifact_collection(principal, input).await?
            }
            "createArtifact" => self.create_artifact(principal, input, headers).await?,
            "createArtifactManifest" => self.create_artifact_manifest(principal, input, headers).await?,
            "createArtifactFiles" => self.create_artifact_files(principal, input, headers).await?,
            "commitArtifact" => self.commit_artifact(principal, input, headers).await?,
            "useArtifact" => self.use_artifact(principal, input, headers).await?,
            "addAliases" => self.update_aliases(principal, input, true).await?,
            "deleteAliases" => self.update_aliases(principal, input, false).await?,
            // Sweeps
            "upsertSweep" => self.upsert_sweep(principal, input).await?,
            "createAgent" => self.create_agent(principal, input).await?,
            "agentHeartbeat" => self.agent_heartbeat(principal, input).await?,
            // Views and reports only arrange charts, so a script that saves one may go on.
            name if ["view", "report"].iter().any(|w| name.to_ascii_lowercase().contains(w)) => return Ok(None),
            // Anything else would lose data if it seemed to work.
            name => return Err(Error::Unsupported(format!("'{name}' is not supported by trk yet"))),
        }))
    }

    async fn query(&self, principal: &Principal, f: &Field, headers: &HeaderMap) -> Result<Option<Value>> {
        Ok(Some(match f.name.as_str() {
            "viewer" => viewer(principal),
            "serverInfo" => json!({
                "cliVersionInfo": { "max_cli_version": "99.0.0", "min_cli_version": "0.10.0" },
                "latestLocalVersionInfo": { "outOfDate": false, "latestVersionString": "99.0.0", "versionOnThisInstanceString": "99.0.0" },
                "features": [], "supportsLargeFilesInUploadUrls": false,
            }),
            "entity" => entity_json(f.text("name").unwrap_or(LOCAL)),
            "model" | "project" => self.model(principal, f, headers).await?,
            "artifact" => self.query_artifact_by_id(principal, f, headers).await?,
            _ => return Ok(None),
        }))
    }
}

fn entity_json(name: &str) -> Value {
    json!({ "id": format!("entity-{name}"), "name": name, "isTeam": false, "organization": null })
}
fn project_json(entity: &str, name: &str) -> Value {
    json!({ "id": format!("project-{}", full_name(entity, name)), "name": name, "entityName": entity, "entity": entity_json(entity) })
}
fn viewer(principal: &Principal) -> Value {
    let id = principal.user_id.map_or_else(|| "user-local".into(), |u| format!("user-{}", u.0));
    let email = principal.email.as_deref().unwrap_or("");
    let name = principal.name.as_deref().or(principal.email.as_deref()).unwrap_or(LOCAL);
    json!({
        "id": id, "entity": LOCAL, "username": LOCAL, "name": name, "email": email, "admin": principal.is_system_admin,
        "flags": "{}", "deletedAt": null, "teams": { "edges": [{ "node": entity_json(LOCAL) }] },
        "apiKeys": { "edges": [] }, "entities": [entity_json(LOCAL)],
    })
}

/// Whether the same request can never work. Other conflicts, such as a run that is moving to
/// another node, pass with time.
fn is_mistake(e: &Error) -> bool {
    match e {
        Error::Invalid(_) | Error::NotFound(_) | Error::TooLarge(_) => true,
        Error::Conflict(m) => m.starts_with(TAKEN),
        _ => false,
    }
}

pub async fn graphql(
    State(app): State<Shared>,
    extensions: Extensions,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, Failure> {
    let principal = principal_from(&extensions)?;
    let request: Request = serde_json::from_slice(&body).map_err(|e| Error::Invalid(format!("GraphQL body: {e}")))?;
    let variables = request.variables.unwrap_or_default();
    let op = graphql::parse(&request.query, request.operation.as_deref(), &variables)
        .map_err(|e| Error::Invalid(format!("GraphQL: {e}")))?;
    let (mut data, mut errors) = (Map::new(), vec![]);
    for f in &op.fields {
        let mut fail = |message: String, code: &str| {
            tracing::warn!("compat client: {message}");
            errors.push(json!({ "message": message, "path": [f.key], "extensions": { "code": code } }));
        };
        let answer = if op.mutation {
            app.mutate(&principal, f, &headers).await
        } else {
            app.query(&principal, f, &headers).await
        };
        let value = match answer {
            Ok(Some(v)) => {
                let mut missing = vec![];
                let v = graphql::select(&v, &f.fields, &mut missing);
                for m in missing {
                    fail(format!("'{m}' is not supported by trk yet"), "Unsupported");
                }
                v
            }
            Ok(None) => {
                fail(format!("'{}' is not supported by trk yet", f.name), "Unsupported");
                Value::Null
            }
            // The client's own mistakes go into the answer. The rest is for its retry logic.
            Err(e) if is_mistake(&e) => {
                fail(e.to_string(), e.code());
                Value::Null
            }
            Err(e) => return Err(e.into()),
        };
        data.insert(f.key.clone(), value);
    }
    let mut out = json!({ "data": data });
    if !errors.is_empty() {
        out["errors"] = errors.into();
    }
    Ok(Json(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configs_are_unwrapped() {
        let wrapped = json!({
            "lr": {"value": 3e-4, "desc": null}, "m": {"value": {"d": "NaN"}}, "bare": 1,
            (wire::INTERNAL): {"value": {}}, (wire::VERSION): 1
        })
        .to_string()
        .replace(r#""NaN""#, "NaN");
        let input = json!({ "config": wrapped });
        assert_eq!(config(&input).unwrap(), json!({ "lr": 3e-4, "m": { "d": "NaN" }, "bare": 1 }));
        for none in [json!({}), json!({ "config": null }), json!({ "config": "[" })] {
            assert_eq!(config(&none), None);
        }
    }
}
