//! Control-plane Server-Sent Events (`POST /v1/watch` and `GET /v1/projects/{p}/runs/{r}/stream`).
//!
//! Pushes compact invalidation ticks (`RunTick`, `FleetPatch`, `TablesChanged`) while keeping heavy
//! Arrow IPC reads on stateless, snapshot-pinned `POST /query` so `query.rs` singleflight and cache
//! sharing stay at 100% across all concurrent viewers.

use crate::{
    Shared,
    error::{ApiError, ApiResult},
    header,
};
use axum::{
    http::{HeaderValue, header::CACHE_CONTROL},
    response::{
        IntoResponse, Response,
        sse::{Event as SseEvent, KeepAlive, Sse},
    },
};
use futures::stream::Stream;
use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::sync::{broadcast, mpsc};
use trk_core::{
    Error, ProjectId, RunId,
    api::headers,
    watch::{DEFAULT_MIN_INTERVAL_MS, Dirty, FleetPatch, TablesTick, WatchEvent, WatchRequest},
};
use trk_store::{StoreEvent, TableKind, now_ms};

/// Max distinct active runs batched into one `FleetPatch` before requesting a clean table resync.
const MAX_FLEET_UPSERTS: usize = 200;
/// Bounded per-client SSE outbound buffer; backpressure coalesces in pending state rather than growing RAM.
const OUTBOUND_CAPACITY: usize = 32;

#[derive(Default)]
pub struct WatchStats {
    pub active: AtomicU64,
    pub events_sent: AtomicU64,
    pub ticks_sent: AtomicU64,
    pub fleet_patches_sent: AtomicU64,
    pub lagged: AtomicU64,
}

impl WatchStats {
    pub fn snapshot(&self) -> serde_json::Value {
        serde_json::json!({
            "active": self.active.load(Relaxed),
            "events_sent": self.events_sent.load(Relaxed),
            "ticks_sent": self.ticks_sent.load(Relaxed),
            "fleet_patches_sent": self.fleet_patches_sent.load(Relaxed),
            "lagged": self.lagged.load(Relaxed),
        })
    }
}

struct ActiveGuard {
    stats: Arc<WatchStats>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.stats.active.fetch_sub(1, Relaxed);
    }
}

fn to_sse(ev: &WatchEvent) -> Option<SseEvent> {
    let data = serde_json::to_string(ev).ok()?;
    Some(SseEvent::default().event(ev.event_name()).data(data))
}

fn sse_response<S>(app: &Shared, stream: S) -> Response
where
    S: Stream<Item = Result<SseEvent, Infallible>> + Send + 'static,
{
    let sse = Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("keepalive"));
    let mut resp = sse.into_response();
    let h = resp.headers_mut();
    h.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache, no-transform"));
    // Prevent Nginx / reverse proxies from buffering small SSE ticks.
    h.insert("x-accel-buffering", HeaderValue::from_static("no"));
    h.insert(headers::INSTANCE, header(&app.instance));
    resp
}

/// `GET` / `POST /v1/projects/{project}/runs/{run}/stream`: single-run control-plane stream.
pub async fn run_stream(app: Shared, project: String, run: String) -> ApiResult<Response> {
    // Verify the run exists before opening the stream so callers get a normal 404 JSON error.
    let _ = app.store.run(&project, &run).await?;
    let req = WatchRequest {
        project,
        fleet: false,
        tables: false,
        runs: vec![run],
        min_interval_ms: Some(DEFAULT_MIN_INTERVAL_MS),
    };
    open_watch(app, req).await
}

/// `POST /v1/watch`: multiplexed control-plane stream for fleet, tables, and up to 64 runs.
pub async fn open_watch(app: Shared, req: WatchRequest) -> ApiResult<Response> {
    req.check()?;
    let project_rec = app.store.project(&req.project).await?;
    let permit = app
        .watch_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::from(Error::Busy("too many active watch streams".into())))?;
    app.watch_stats.active.fetch_add(1, Relaxed);
    let guard = ActiveGuard { stats: app.watch_stats.clone(), _permit: permit };

    // Resolve initial watched run IDs (non-existent runs are tolerated on multiplexed watches and
    // picked up dynamically if created later, while single-run `/stream` already verified above).
    let mut watched_names: HashSet<String> = req.runs.iter().cloned().collect();
    let mut run_ids: HashMap<RunId, String> = HashMap::new();
    for name in &req.runs {
        if let Ok((r, _)) = app.store.runs.get_run(project_rec.id, name).await {
            run_ids.insert(r.id, r.name);
        }
    }

    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(OUTBOUND_CAPACITY);
    let events_rx = app.store.subscribe_events();
    let mut drain_rx = app.draining.subscribe();
    let interval = Duration::from_millis(req.interval_ms());
    let fleet_interval = Duration::from_millis(req.interval_ms().max(250));
    let project_id = project_rec.id;
    let project_slug = project_rec.slug;
    let want_fleet = req.fleet;
    let want_tables = req.tables;
    let app_task = app.clone();

    tokio::spawn(async move {
        let _guard = guard;
        let send = |tx: &mpsc::Sender<Result<SseEvent, Infallible>>, ev: &WatchEvent| {
            let stats = &app_task.watch_stats;
            let Some(sse) = to_sse(ev) else { return true };
            match tx.try_send(Ok(sse)) {
                Ok(()) => {
                    stats.events_sent.fetch_add(1, Relaxed);
                    match ev {
                        WatchEvent::RunTick(_) => {
                            stats.ticks_sent.fetch_add(1, Relaxed);
                        }
                        WatchEvent::FleetPatch(_) => {
                            stats.fleet_patches_sent.fetch_add(1, Relaxed);
                        }
                        _ => {}
                    }
                    true
                }
                Err(mpsc::error::TrySendError::Full(_)) => true,
                Err(mpsc::error::TrySendError::Closed(_)) => false,
            }
        };

        // 1. Greeting so clients detect store identity & server mode immediately.
        let hello = WatchEvent::Hello {
            store_id: app_task.store.store_id.clone(),
            instance: app_task.instance.clone(),
            mode: app_task.store.mode.as_str().into(),
            server_time_ms: now_ms(),
        };
        if !send(&tx, &hello) {
            return;
        }

        // 2. Initial RunTicks for every watched run currently present.
        let mut last_lineage: HashMap<RunId, i64> = HashMap::new();
        for &rid in run_ids.keys() {
            if let Ok(tick) = app_task.store.run_tick(rid, Dirty::default()).await {
                last_lineage.insert(rid, tick.lineage_epoch);
                if !send(&tx, &WatchEvent::RunTick(tick)) {
                    return;
                }
            }
        }

        let mut events_rx = events_rx;
        let mut pending_runs: HashMap<RunId, Dirty> = HashMap::new();
        let mut pending_fleet_upserts: HashSet<RunId> = HashSet::new();
        let mut pending_fleet_deleted: HashSet<i64> = HashSet::new();
        let mut pending_fleet_reset = false;
        let mut pending_tables: Vec<TablesTick> = vec![];

        let mut run_tick = tokio::time::interval(interval);
        run_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut fleet_tick = tokio::time::interval(fleet_interval);
        fleet_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                biased;
                _ = tx.closed() => return,
                changed = drain_rx.changed() => {
                    if changed.is_err() || *drain_rx.borrow() {
                        let _ = send(&tx, &WatchEvent::Draining { retry_after_ms: 250 });
                        return;
                    }
                }
                recv = events_rx.recv() => {
                    match recv {
                        Ok(ev) => {
                            if ev.project() != project_id {
                                continue;
                            }
                            handle_event(
                                &app_task,
                                project_id,
                                &project_slug,
                                want_fleet,
                                want_tables,
                                &mut watched_names,
                                &mut run_ids,
                                ev,
                                &mut pending_runs,
                                &mut pending_fleet_upserts,
                                &mut pending_fleet_deleted,
                                &mut pending_fleet_reset,
                                &mut pending_tables,
                            )
                            .await;
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            app_task.watch_stats.lagged.fetch_add(1, Relaxed);
                            for &rid in run_ids.keys() {
                                pending_runs.entry(rid).or_default().merge(Dirty::ALL);
                            }
                            if want_fleet {
                                pending_fleet_reset = true;
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => return,
                    }
                }
                _ = run_tick.tick() => {
                    if !pending_runs.is_empty() {
                        let batch = std::mem::take(&mut pending_runs);
                        for (rid, dirty) in batch {
                            if let Ok(mut tick) = app_task.store.run_tick(rid, dirty).await {
                                let prev_epoch = last_lineage.insert(rid, tick.lineage_epoch);
                                if prev_epoch.is_some_and(|e| e != tick.lineage_epoch) {
                                    tick.dirty.detail = true;
                                }
                                if !send(&tx, &WatchEvent::RunTick(tick)) {
                                    return;
                                }
                            }
                        }
                    }
                    if !pending_tables.is_empty() {
                        for t in std::mem::take(&mut pending_tables) {
                            if !send(&tx, &WatchEvent::TablesChanged(t)) {
                                return;
                            }
                        }
                    }
                }
                _ = fleet_tick.tick(), if want_fleet => {
                    if !pending_fleet_reset
                        && pending_fleet_upserts.is_empty()
                        && pending_fleet_deleted.is_empty()
                    {
                        continue;
                    }
                    let resync = pending_fleet_reset || pending_fleet_upserts.len() > MAX_FLEET_UPSERTS;
                    pending_fleet_reset = false;
                    let upserts: Vec<RunId> = if resync {
                        pending_fleet_upserts.clear();
                        vec![]
                    } else {
                        pending_fleet_upserts.drain().collect()
                    };
                    let deleted: Vec<i64> = pending_fleet_deleted.drain().collect();
                    let patch = match app_task
                        .store
                        .fleet_patch(project_id, &project_slug, &upserts, deleted, resync)
                        .await
                    {
                        Ok(p) => p,
                        Err(_) => FleetPatch {
                            project: project_slug.clone(),
                            upserts: vec![],
                            deleted: vec![],
                            resync_required: true,
                        },
                    };
                    if (patch.resync_required || !patch.upserts.is_empty() || !patch.deleted.is_empty())
                        && !send(&tx, &WatchEvent::FleetPatch(patch))
                    {
                        return;
                    }
                }
            }
        }
    });

    let stream = futures::stream::unfold(rx, |mut rx| async move {
        let item = rx.recv().await?;
        Some((item, rx))
    });
    Ok(sse_response(&app, stream))
}

#[allow(clippy::too_many_arguments)]
async fn handle_event(
    app: &Shared,
    project_id: ProjectId,
    project_slug: &str,
    want_fleet: bool,
    want_tables: bool,
    watched_names: &mut HashSet<String>,
    run_ids: &mut HashMap<RunId, String>,
    ev: StoreEvent,
    pending_runs: &mut HashMap<RunId, Dirty>,
    pending_fleet_upserts: &mut HashSet<RunId>,
    pending_fleet_deleted: &mut HashSet<i64>,
    pending_fleet_reset: &mut bool,
    pending_tables: &mut Vec<TablesTick>,
) {
    match ev {
        StoreEvent::RunMetrics { run, .. } => {
            if run_ids.contains_key(&run) {
                pending_runs.entry(run).or_default().merge(Dirty::SCALARS);
            }
            if want_fleet {
                pending_fleet_upserts.insert(run);
            }
        }
        StoreEvent::RunDetail { run, deleted, .. } => {
            // If a watched run was just created, bind its RunId now.
            if !deleted
                && !watched_names.is_empty()
                && !run_ids.contains_key(&run)
                && let Ok(r) = app.store.runs.get_run_by_id(run).await
                && r.project == project_id
                && watched_names.contains(&r.name)
            {
                run_ids.insert(run, r.name);
            }
            if run_ids.contains_key(&run) {
                pending_runs.entry(run).or_default().merge(Dirty::DETAIL);
            }
            if want_fleet {
                if deleted {
                    pending_fleet_upserts.remove(&run);
                    pending_fleet_deleted.insert(run.0);
                } else {
                    pending_fleet_upserts.insert(run);
                }
            }
        }
        StoreEvent::RunHeartbeat { run, .. } => {
            if run_ids.contains_key(&run) {
                pending_runs.entry(run).or_default().merge(Dirty::HEARTBEAT);
            }
            if want_fleet {
                pending_fleet_upserts.insert(run);
            }
        }
        StoreEvent::RunEvent { run, .. } => {
            if run_ids.contains_key(&run) {
                pending_runs.entry(run).or_default().merge(Dirty::EVENTS);
            }
        }
        StoreEvent::RunTable { run, kind, step, .. } => {
            if run_ids.contains_key(&run) {
                pending_runs.entry(run).or_default().merge(Dirty::TABLES);
            }
            if want_tables && let Ok(r) = app.store.runs.get_run_by_id(run).await {
                let kind = match kind {
                    TableKind::Trace => "trace",
                    TableKind::Rollouts => "rollout",
                };
                pending_tables.push(TablesTick {
                    project: project_slug.to_owned(),
                    run: r.name,
                    kind: kind.to_owned(),
                    step,
                });
            }
        }
        StoreEvent::FleetReset { .. } => {
            for &rid in run_ids.keys() {
                pending_runs.entry(rid).or_default().merge(Dirty::ALL);
            }
            if want_fleet {
                *pending_fleet_reset = true;
            }
        }
    }
}
