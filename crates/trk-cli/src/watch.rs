//! `trk watch`: live terminal & CI/Slurm monitoring over the SSE control plane.

use clap::{Args, ValueEnum};
use std::{sync::Arc, time::Duration};
use trk_core::{
    Error, Result, RunState,
    api::{Health, RunDetail, Verdict},
    watch::{SseParser, WatchEvent, WatchRequest},
};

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
    #[arg(long)]
    until_done: bool,
    /// Check `/health` on each snapshot advance and exit 1 if the run reports an anomaly.
    #[arg(long)]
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

/// Returns `Ok(true)` for exit 0, `Ok(false)` for exit 1 (failed run or anomaly).
pub async fn run(w: Watch) -> Result<bool> {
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

    let mut backoff_ms = 250u64;
    let mut last_checked_snap: Option<i64> = None;

    loop {
        let mut builder = if let Some(run_name) = &w.run {
            let url = format!("{base}/v1/projects/{}/runs/{}/stream", encode(&w.project), encode(run_name));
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
            _ = tokio::signal::ctrl_c() => return Ok(true),
            r = builder.send() => r,
        };
        let mut resp = match resp {
            Ok(r) if r.status().is_success() => {
                backoff_ms = 250;
                r
            }
            Ok(r) => {
                let status = r.status();
                let text = r.text().await.unwrap_or_default();
                if matches!(status.as_u16(), 400 | 401 | 403 | 404) {
                    return Err(Error::Invalid(format!("server returned {status}: {text}")));
                }
                eprintln!("trk watch: {status} — retrying in {backoff_ms}ms");
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => return Ok(true),
                    _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                }
                backoff_ms = (backoff_ms * 2).min(5_000);
                continue;
            }
            Err(e) => {
                eprintln!("trk watch: connection failed ({e}) — retrying in {backoff_ms}ms");
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => return Ok(true),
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
                _ = tokio::signal::ctrl_c() => return Ok(true),
                c = resp.chunk() => c,
            };
            match chunk {
                Ok(Some(bytes)) => {
                    msgs.clear();
                    parser.push(&bytes, &mut msgs)?;
                    for msg in msgs.drain(..) {
                        let Ok(ev) = serde_json::from_str::<WatchEvent>(&msg.data) else { continue };
                        match w.format {
                            Format::Jsonl => say!("{}", serde_json::to_string(&ev).unwrap_or_default()),
                            Format::Text => print_event(&ev),
                        }
                        if let WatchEvent::RunTick(tick) = &ev {
                            if w.fail_on_anomaly && last_checked_snap != Some(tick.snapshot) {
                                last_checked_snap = Some(tick.snapshot);
                                if let Some(Verdict::Anomaly) = check_verdict(
                                    &http,
                                    &base,
                                    w.token.as_deref(),
                                    &tick.project,
                                    &tick.run,
                                    tick.snapshot,
                                )
                                .await
                                {
                                    eprintln!(
                                        "trk watch: ANOMALY detected on {}/{} at snap={}",
                                        tick.project, tick.run, tick.snapshot
                                    );
                                    return Ok(false);
                                }
                            }
                            if w.until_done && tick.state.is_terminal() {
                                return Ok(tick.state == RunState::Finished);
                            }
                        }
                        if let WatchEvent::Draining { retry_after_ms } = ev {
                            backoff_ms = retry_after_ms.max(100);
                            break;
                        }
                    }
                }
                Ok(None) | Err(_) => {
                    tokio::select! {
                        _ = tokio::signal::ctrl_c() => return Ok(true),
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
            say!("[{}/{}] state={} snap={} vis={} dur={}", t.project, t.run, t.state.as_str(), t.snapshot, vis, dur);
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

async fn check_verdict(
    http: &reqwest::Client,
    base: &str,
    token: Option<&str>,
    project: &str,
    run: &str,
    snapshot: i64,
) -> Option<Verdict> {
    let url = format!("{base}/v1/projects/{}/runs/{}/health?snapshot={snapshot}", encode(project), encode(run));
    let mut req = http.get(url);
    if let Some(tok) = token {
        req = req.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let resp = req.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let body: serde_json::Value = resp.json().await.ok()?;
    if let Some(v) = body.get("verdict").and_then(|v| serde_json::from_value::<Verdict>(v.clone()).ok()) {
        return Some(v);
    }
    let h: Health = serde_json::from_value(body).ok()?;
    let detail_url = format!("{base}/v1/projects/{}/runs/{}", encode(project), encode(run));
    let mut dreq = http.get(detail_url);
    if let Some(tok) = token {
        dreq = dreq.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let detail: RunDetail = dreq.send().await.ok()?.json().await.ok()?;
    Some(h.verdict(&detail.run, trk_store::now_ms()).0)
}
