//! `trk watch`: live terminal & CI/Slurm monitoring over the SSE control plane.

use clap::{Args, ValueEnum};
use std::{process::ExitCode, sync::Arc, time::Duration};
use trk_core::{
    Error, Result, RunState,
    api::{Health, RunDetail, Verdict},
    watch::{SseParser, WatchEvent, WatchRequest},
};

/// Max silence on an open SSE stream before reconnecting (server sends `: keepalive` every 15 s).
const STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(45);
/// Timeout for `/health` and `/runs/{run}` verification requests.
const HEALTH_TIMEOUT: Duration = Duration::from_secs(15);
/// Exit code for SIGINT (Ctrl-C).
const EXIT_SIGINT: u8 = 130;

#[derive(Args)]
pub struct Watch {
    /// Server base URL to watch.
    #[arg(long, env = "TRK_SERVER", default_value = "http://127.0.0.1:8080")]
    server: String,
    /// Bearer token for authenticated servers.
    #[arg(long, env = "TRK_TOKEN", hide_env_values = true)]
    token: Option<String>,
    /// Project slug to watch.
    #[arg(long, env = "TRK_PROJECT")]
    project: String,
    /// Single run to watch. Omit to watch the entire project's active fleet.
    #[arg(long)]
    run: Option<String>,
    /// Output format: human-readable lines or newline-delimited JSON.
    #[arg(long, value_enum, default_value_t = Format::Text)]
    format: Format,
    /// Minimum server coalescing interval in milliseconds (50..=5000).
    #[arg(long, default_value_t = 200)]
    interval_ms: u64,
    /// Exit once the watched run reaches a terminal state (finished/failed/crashed/killed).
    #[arg(long, requires = "run")]
    until_done: bool,
    /// Check `/health` on each snapshot advance and exit 1 if the run reports an anomaly or cannot be verified.
    #[arg(long, requires = "run")]
    fail_on_anomaly: bool,
}

#[derive(Clone, Copy, ValueEnum)]
enum Format {
    Text,
    Jsonl,
}

fn build_http(base: &str) -> Result<reqwest::Client> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let default_res = reqwest::Client::builder().connect_timeout(Duration::from_secs(5)).build();
    match default_res {
        Ok(c) => Ok(c),
        Err(_) if base.starts_with("http://") => {
            #[allow(deprecated)]
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let tls = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| Error::Unavailable(format!("TLS init failed: {e}")))?
                .with_root_certificates(rustls::RootCertStore::empty())
                .with_no_client_auth();
            reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .tls_backend_preconfigured(tls)
                .build()
                .map_err(|e| Error::Unavailable(format!("HTTP client failed: {e}")))
        }
        Err(e) => Err(Error::Unavailable(format!("HTTPS client failed: {e}"))),
    }
}

fn encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn interrupted_exit(until_done: bool) -> ExitCode {
    if until_done { ExitCode::from(EXIT_SIGINT) } else { ExitCode::SUCCESS }
}

/// Streams live control-plane events and returns the CLI exit code.
pub async fn run(w: Watch) -> Result<ExitCode> {
    let base = w.server.trim().trim_end_matches('/').to_owned();
    let http = build_http(&base)?;
    let req = WatchRequest {
        project: w.project.clone(),
        fleet: w.run.is_none(),
        tables: false,
        runs: w.run.clone().into_iter().collect(),
        min_interval_ms: Some(w.interval_ms),
    };
    req.check()?;
    let clamped_interval = req.interval_ms();

    let mut backoff_ms = 250u64;
    let mut last_verified_snap: Option<i64> = None;

    loop {
        let mut builder = if let Some(run_name) = &w.run {
            let url = format!(
                "{base}/v1/projects/{}/runs/{}/stream?min_interval_ms={clamped_interval}",
                encode(&w.project),
                encode(run_name)
            );
            http.get(url).header(reqwest::header::ACCEPT, "text/event-stream")
        } else {
            http.post(format!("{base}/v1/watch"))
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .header(reqwest::header::ACCEPT, "text/event-stream")
                .json(&req)
        };
        if let Some(tok) = &w.token {
            builder = builder.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
        }

        let resp = tokio::select! {
            _ = tokio::signal::ctrl_c() => return Ok(interrupted_exit(w.until_done)),
            r = tokio::time::timeout(HEALTH_TIMEOUT, builder.send()) => r,
        };
        let mut resp = match resp {
            Ok(Ok(r)) if r.status().is_success() => {
                backoff_ms = 250;
                r
            }
            Ok(Ok(r)) => {
                let status = r.status();
                let text = r.text().await.unwrap_or_default();
                if matches!(status.as_u16(), 400 | 401 | 403 | 404) {
                    return Err(Error::Invalid(format!("server returned {status}: {text}")));
                }
                eprintln!("trk watch: {status} — retrying in {backoff_ms}ms");
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => return Ok(interrupted_exit(w.until_done)),
                    _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                }
                backoff_ms = (backoff_ms * 2).min(5_000);
                continue;
            }
            Ok(Err(e)) => {
                eprintln!("trk watch: connection failed ({e}) — retrying in {backoff_ms}ms");
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => return Ok(interrupted_exit(w.until_done)),
                    _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                }
                backoff_ms = (backoff_ms * 2).min(5_000);
                continue;
            }
            Err(_) => {
                eprintln!("trk watch: connect/header timed out — retrying in {backoff_ms}ms");
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => return Ok(interrupted_exit(w.until_done)),
                    _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                }
                backoff_ms = (backoff_ms * 2).min(5_000);
                continue;
            }
        };

        let mut parser = SseParser::new();
        let mut msgs = Vec::new();
        loop {
            let chunk = tokio::select! {
                _ = tokio::signal::ctrl_c() => return Ok(interrupted_exit(w.until_done)),
                c = tokio::time::timeout(STREAM_IDLE_TIMEOUT, resp.chunk()) => c,
            };
            match chunk {
                Ok(Ok(Some(bytes))) => {
                    msgs.clear();
                    parser.push(&bytes, &mut msgs)?;
                    for msg in msgs.drain(..) {
                        let Ok(ev) = serde_json::from_str::<WatchEvent>(&msg.data) else { continue };
                        match w.format {
                            Format::Jsonl => say!("{}", serde_json::to_string(&ev).unwrap_or_default()),
                            Format::Text => print_event(&ev),
                        }
                        if let WatchEvent::RunTick(tick) = &ev {
                            if tick.deleted {
                                eprintln!("trk watch: run {}/{} was deleted", tick.project, tick.run);
                                return Ok(ExitCode::FAILURE);
                            }
                            if w.fail_on_anomaly && last_verified_snap != Some(tick.snapshot) {
                                match check_verdict_with_retry(
                                    &http,
                                    &base,
                                    w.token.as_deref(),
                                    &tick.project,
                                    &tick.run,
                                    tick.snapshot,
                                    tick.state.is_terminal(),
                                )
                                .await
                                {
                                    Ok(Verdict::Anomaly) => {
                                        eprintln!(
                                            "trk watch: ANOMALY detected on {}/{} at snap={}",
                                            tick.project, tick.run, tick.snapshot
                                        );
                                        return Ok(ExitCode::FAILURE);
                                    }
                                    Ok(_) => {
                                        last_verified_snap = Some(tick.snapshot);
                                    }
                                    Err(err) => {
                                        eprintln!("trk watch: health check failed at snap={}: {err}", tick.snapshot);
                                        // Fail closed on terminal exit: never return 0 if final health is unverified.
                                        if w.until_done && tick.state.is_terminal() {
                                            return Ok(ExitCode::FAILURE);
                                        }
                                    }
                                }
                            }
                            if w.until_done && tick.state.is_terminal() {
                                return Ok(if tick.state == RunState::Finished {
                                    ExitCode::SUCCESS
                                } else {
                                    ExitCode::FAILURE
                                });
                            }
                        }
                        if let WatchEvent::Draining { retry_after_ms } = ev {
                            backoff_ms = retry_after_ms.max(100);
                            break;
                        }
                    }
                }
                Ok(Ok(None)) | Ok(Err(_)) | Err(_) => {
                    tokio::select! {
                        _ = tokio::signal::ctrl_c() => return Ok(interrupted_exit(w.until_done)),
                        _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                    }
                    backoff_ms = (backoff_ms * 2).min(5_000);
                    break;
                }
            }
        }
    }
}

fn print_event(ev: &WatchEvent) {
    match ev {
        WatchEvent::Hello { mode, instance, .. } => {
            eprintln!("trk watch: connected (mode={mode}, instance={instance})");
        }
        WatchEvent::RunTick(t) => {
            let vis = t.watermarks.visible_step.map_or("—".into(), |s| s.to_string());
            let dur = t.watermarks.durable_step.map_or("—".into(), |s| s.to_string());
            let del = if t.deleted { " [deleted]" } else { "" };
            say!(
                "[{}/{}] state={} snap={} vis={} dur={}{del}",
                t.project,
                t.run,
                t.state.as_str(),
                t.snapshot,
                vis,
                dur
            );
        }
        WatchEvent::FleetPatch(p) => {
            if p.resync_required {
                say!("[{}] fleet resync", p.project);
                return;
            }
            for u in &p.upserts {
                let step = u.step.map_or("—".into(), |s| s.to_string());
                let loss = u.loss_lst.map_or(String::new(), |v| format!(" loss={v:.4}"));
                say!(
                    "[{}/{}] state={} step={}{loss} spikes={} nans={}",
                    p.project,
                    u.name,
                    u.state.as_str(),
                    step,
                    u.spike_count,
                    u.nan_count
                );
            }
            for id in &p.deleted {
                say!("[{}] deleted run_id={id}", p.project);
            }
        }
        WatchEvent::TablesChanged(t) => {
            say!("[{}/{}] new {} @ step {}", t.project, t.run, t.kind, t.step);
        }
        WatchEvent::Draining { retry_after_ms } => {
            eprintln!("trk watch: server draining; reconnecting in {retry_after_ms}ms");
        }
    }
}

async fn check_verdict_with_retry(
    http: &reqwest::Client,
    base: &str,
    token: Option<&str>,
    project: &str,
    run: &str,
    snapshot: i64,
    is_terminal: bool,
) -> std::result::Result<Verdict, String> {
    let attempts = if is_terminal { 3 } else { 1 };
    let mut last_err = String::new();
    for attempt in 0..attempts {
        match check_verdict(http, base, token, project, run, snapshot).await {
            Ok(v) => return Ok(v),
            Err(e) => {
                last_err = e;
                if attempt + 1 < attempts {
                    tokio::time::sleep(Duration::from_millis(250 * (attempt as u64 + 1))).await;
                }
            }
        }
    }
    Err(last_err)
}

async fn check_verdict(
    http: &reqwest::Client,
    base: &str,
    token: Option<&str>,
    project: &str,
    run: &str,
    snapshot: i64,
) -> std::result::Result<Verdict, String> {
    let url = format!("{base}/v1/projects/{}/runs/{}/health?snapshot={snapshot}", encode(project), encode(run));
    let mut req = http.get(url).timeout(HEALTH_TIMEOUT);
    if let Some(tok) = token {
        req = req.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let resp = req.send().await.map_err(|e| format!("request error: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let body: serde_json::Value = resp.json().await.map_err(|e| format!("invalid JSON: {e}"))?;
    if let Some(v) = body.get("verdict").and_then(|v| serde_json::from_value::<Verdict>(v.clone()).ok()) {
        return Ok(v);
    }
    let h: Health = serde_json::from_value(body).map_err(|e| format!("unexpected health payload: {e}"))?;
    let detail_url = format!("{base}/v1/projects/{}/runs/{}", encode(project), encode(run));
    let mut dreq = http.get(detail_url).timeout(HEALTH_TIMEOUT);
    if let Some(tok) = token {
        dreq = dreq.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let dresp = dreq.send().await.map_err(|e| format!("detail request error: {e}"))?;
    if !dresp.status().is_success() {
        return Err(format!("detail HTTP {}", dresp.status()));
    }
    let detail: RunDetail = dresp.json().await.map_err(|e| format!("invalid detail JSON: {e}"))?;
    Ok(h.verdict(&detail.run, trk_store::now_ms()).0)
}
