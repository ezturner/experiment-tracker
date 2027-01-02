//! Reads a data directory in-process, so the desktop app needs no server.

use crate::{
    client::{Answer, Ask, File, Meta, Of, Rows, columns, decode},
    watch::{LiveStatus, SharedStatus},
};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};
use tokio::sync::watch as tokio_watch;
use trk_core::{
    Error, Result, RunId,
    api::{ProjectInfo, ProjectList, RunsTableQuery},
    rollout::RolloutQuery,
    trace::{self, Pick},
    watch::{Dirty, FleetPatch, TablesTick, WatchEvent, WatchRequest},
};
use trk_sql::Sql;
use trk_store::{Mode, Store, StoreConfig, StoreEvent, TableKind};

pub struct Local {
    runtime: tokio::runtime::Runtime,
    store: Arc<Store>,
    sql: Arc<Sql>,
    desired: tokio_watch::Sender<Option<WatchRequest>>,
    status: Arc<SharedStatus>,
}

/// `store.json` says which catalog describes the directory.
fn mode(dir: &Path) -> Result<Mode> {
    let path = dir.join("store.json");
    let text = std::fs::read(&path).map_err(|e| {
        Error::NotFound(format!("{} is not a trk data directory: {}: {e}", dir.display(), path.display()))
    })?;
    let v: serde_json::Value =
        serde_json::from_slice(&text).map_err(|_| Error::Corrupt("store.json is unreadable".into()))?;
    match v["mode"].as_str() {
        Some("file") => Ok(Mode::File),
        Some("local") => Ok(Mode::Local),
        other => Err(Error::Invalid(format!("cannot open a directory in mode {other:?}"))),
    }
}

impl Local {
    pub fn open(dir: &Path, watch_tx: mpsc::Sender<WatchEvent>, wake: Arc<dyn Fn() + Send + Sync>) -> Result<Self> {
        let mut config = StoreConfig { read_only: true, background: false, ..StoreConfig::new(mode(dir)?, dir) };
        if let Ok(url) = std::env::var("TRK_DATABASE_URL")
            && !url.is_empty()
        {
            config.database_url = url;
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("trk-local")
            .enable_all()
            .build()
            .map_err(|e| Error::Unavailable(format!("cannot start background threads: {e}")))?;
        let store = runtime.block_on(Store::open(config))?;
        // What a server does in its background work: nobody else sends the sample's heartbeats.
        runtime.block_on(store.runs.touch_samples());
        let runs = store.runs.clone();
        runtime.spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(5));
            loop {
                tick.tick().await;
                runs.touch_samples().await;
            }
        });
        let (desired, desired_rx) = tokio_watch::channel::<Option<WatchRequest>>(None);
        let status = Arc::new(SharedStatus::default());
        runtime.spawn(tail_loop(store.clone(), desired_rx, watch_tx, wake, status.clone()));
        let sql = Arc::new(Sql::new(store.clone()));
        Ok(Self { runtime, store, sql, desired, status })
    }

    pub fn ask(&self, ask: Ask, done: impl FnOnce(Result<(Meta, Answer)>) + Send + 'static) {
        let (store, sql) = (self.store.clone(), self.sql.clone());
        self.runtime.spawn(async move { done(answer(&store, &sql, ask).await) });
    }

    pub fn set_desired(&self, req: Option<WatchRequest>) {
        let effective = if self.status.is_disabled() || self.status.is_paused() { None } else { req };
        if *self.desired.borrow() != effective {
            let _ = self.desired.send(effective);
        }
    }

    pub fn set_paused(&self, paused: bool) {
        self.status.paused.store(paused, std::sync::atomic::Ordering::Relaxed);
        if paused {
            let _ = self.desired.send(None);
        }
    }

    pub fn disable(&self) {
        self.status.disabled.store(true, std::sync::atomic::Ordering::Relaxed);
        self.status.set(LiveStatus::Inactive);
        let _ = self.desired.send(None);
    }

    pub fn status(&self) -> LiveStatus {
        self.status.get()
    }
}

/// Incrementally tails on-disk WAL & catalog appends for `--dir` mode and emits `WatchEvent`s.
async fn tail_loop(
    store: Arc<Store>,
    mut desired: tokio_watch::Receiver<Option<WatchRequest>>,
    tx: mpsc::Sender<WatchEvent>,
    wake: Arc<dyn Fn() + Send + Sync>,
    status: Arc<SharedStatus>,
) {
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut consecutive_errors: u32 = 0;
    loop {
        let req = desired.borrow_and_update().clone();
        let Some(req) = req else {
            status.set(LiveStatus::Inactive);
            consecutive_errors = 0;
            if desired.changed().await.is_err() {
                return;
            }
            continue;
        };
        if !store.supports_local_tail() {
            // `--dir` in Mode::Local stores catalog mutations in Postgres, not on disk; fall back to polling.
            status.set(LiveStatus::PollingFallback);
            wake();
            if desired.changed().await.is_err() {
                return;
            }
            continue;
        }
        if consecutive_errors == 0 {
            status.set(LiveStatus::Live);
        }
        tokio::select! {
            c = desired.changed() => {
                if c.is_err() { return; }
                continue;
            }
            _ = tick.tick() => {}
        }
        let events = match store.sync_tail().await {
            Ok(e) => {
                if consecutive_errors > 0 {
                    consecutive_errors = 0;
                    status.set(LiveStatus::Live);
                    wake();
                }
                if e.is_empty() {
                    continue;
                }
                e
            }
            Err(_) => {
                consecutive_errors = consecutive_errors.saturating_add(1);
                status.set(if consecutive_errors >= 3 {
                    LiveStatus::PollingFallback
                } else {
                    LiveStatus::Reconnecting
                });
                wake();
                continue;
            }
        };
        let Ok(project) = store.project(&req.project).await else { continue };
        let wanted: HashSet<&str> = req.runs.iter().map(String::as_str).collect();
        let mut run_dirty: HashMap<RunId, Dirty> = HashMap::new();
        let mut fleet_upserts: HashSet<RunId> = HashSet::new();
        let mut fleet_deleted: Vec<i64> = vec![];
        let mut fleet_reset = false;
        let mut reset_all_watched = false;
        let mut tables: Vec<TablesTick> = vec![];

        for ev in events {
            if ev.project() != project.id {
                continue;
            }
            match ev {
                StoreEvent::RunMetrics { run, .. } => {
                    run_dirty.entry(run).or_default().merge(Dirty::SCALARS);
                    if req.fleet {
                        fleet_upserts.insert(run);
                    }
                }
                StoreEvent::RunDetail { run, deleted, .. } => {
                    run_dirty.entry(run).or_default().merge(Dirty::DETAIL);
                    if req.fleet {
                        if deleted {
                            fleet_upserts.remove(&run);
                            fleet_deleted.push(run.0);
                        } else {
                            fleet_reset = true;
                        }
                    }
                }
                StoreEvent::RunHeartbeat { run, .. } => {
                    run_dirty.entry(run).or_default().merge(Dirty::HEARTBEAT);
                    if req.fleet {
                        fleet_upserts.insert(run);
                    }
                }
                StoreEvent::RunEvent { run, .. } => {
                    run_dirty.entry(run).or_default().merge(Dirty::EVENTS);
                }
                StoreEvent::RunTable { run, kind, step, .. } => {
                    run_dirty.entry(run).or_default().merge(Dirty::TABLES);
                    if req.tables
                        && let Ok(r) = store.runs.get_run_by_id(run).await
                    {
                        let kind = match kind {
                            TableKind::Trace => "trace",
                            TableKind::Rollouts => "rollout",
                            TableKind::Custom => "table",
                        };
                        tables.push(TablesTick {
                            project: project.slug.clone(),
                            run: r.name,
                            kind: kind.to_owned(),
                            step,
                        });
                    }
                }
                StoreEvent::FleetReset { .. } => {
                    reset_all_watched = true;
                    if req.fleet {
                        fleet_reset = true;
                    }
                    if req.tables {
                        tables.push(TablesTick {
                            project: project.slug.clone(),
                            run: "*".into(),
                            kind: "any".into(),
                            step: 0,
                        });
                    }
                }
            }
        }
        if reset_all_watched {
            for name in &req.runs {
                if let Ok((r, _)) = store.runs.get_run(project.id, name).await {
                    run_dirty.entry(r.id).or_default().merge(Dirty::ALL);
                }
            }
        }
        let mut sent_any = false;
        for (run, dirty) in run_dirty {
            if let Ok(r) = store.runs.get_run_by_id(run).await
                && wanted.contains(r.name.as_str())
                && let Ok(t) = store.run_tick(run, dirty).await
            {
                if tx.send(WatchEvent::RunTick(t)).is_err() {
                    return;
                }
                sent_any = true;
            }
        }
        for t in tables {
            if tx.send(WatchEvent::TablesChanged(t)).is_err() {
                return;
            }
            sent_any = true;
        }
        if req.fleet && (fleet_reset || !fleet_upserts.is_empty() || !fleet_deleted.is_empty()) {
            let upserts: Vec<RunId> = fleet_upserts.into_iter().collect();
            let patch = store
                .fleet_patch(project.id, &project.slug, &upserts, fleet_deleted, fleet_reset)
                .await
                .unwrap_or(FleetPatch {
                    project: project.slug.clone(),
                    upserts: vec![],
                    deleted: vec![],
                    resync_required: true,
                });
            if tx.send(WatchEvent::FleetPatch(patch)).is_err() {
                return;
            }
            sent_any = true;
        }
        if sent_any {
            wake();
        }
    }
}

async fn answer(store: &Store, sql: &Sql, ask: Ask) -> Result<(Meta, Answer)> {
    let start = Instant::now();
    let took = |meta: Meta| Meta { server_us: Some(start.elapsed().as_micros() as u64), ..meta };
    match ask {
        Ask::Projects => {
            let projects = store.runs.list_projects().await?.into_iter().map(|(p, runs)| ProjectInfo {
                id: p.id.0,
                org: p.org,
                slug: p.slug,
                runs,
                created_at: p.created_at,
            });
            let projects = projects.collect();
            let mode = store.mode.as_str().to_owned();
            Ok((took(Meta::default()), Answer::Projects(ProjectList { mode, projects })))
        }
        Ask::Runs { project, more } => {
            let project = store.project(&project).await?.id;
            let query = RunsTableQuery {
                sort: Some("run_id:asc".into()),
                limit: Some(usize::MAX),
                cols: Some(columns(&more).join(",")),
                ..RunsTableQuery::default()
            };
            let page = store.runs.query_runs_columns(project, &query).await?;
            let meta = took(Meta { bytes: page.batch.get_array_memory_size(), ..Meta::default() });
            Ok((meta, Answer::Runs(Box::new(crate::RunsTable::decode(&page.batch, page.total)?))))
        }
        Ask::Run { project, run, snapshot } => {
            let id = store.run(&project, &run).await?.id;
            let detail = store.run_detail_at(id, snapshot).await?;
            Ok((took(Meta { snapshot: Some(detail.snapshot), ..Meta::default() }), Answer::Run(Box::new(detail))))
        }
        Ask::Query { project, run, query } => {
            let id = store.run(&project, &run).await?.id;
            query.check()?;
            let (resolved, a) = store.query(id, &query).await?;
            let meta = took(Meta {
                snapshot: Some(resolved.scope.snapshot),
                lineage_epoch: Some(resolved.lineage_epoch),
                truncate_from: resolved.truncate_from,
                width: a.width,
                path: a.path.as_str().to_owned(),
                bytes: a.batch.get_array_memory_size(),
                ..Meta::default()
            });
            let answer = decode(query.kind, &a.batch, &meta, &a.metadata)?;
            Ok((meta, answer))
        }
        Ask::Health { project, run, snapshot } => {
            let id = store.run(&project, &run).await?.id;
            let health = store.health(id, snapshot).await?;
            Ok((took(Meta { snapshot: Some(health.snapshot), ..Meta::default() }), Answer::Health(Box::new(health))))
        }
        Ask::Sql(request) => {
            let a = sql.query(&request).await?;
            let bytes = a.batch.get_array_memory_size();
            let meta = took(Meta { snapshot: a.snapshot, path: "sql".into(), bytes, ..Meta::default() });
            Ok((meta, Answer::Sql(Rows { batch: a.batch, truncated: a.truncated, live: a.live.join(",") })))
        }
        Ask::Tables { project } => {
            let list = store.table_list(store.project(&project).await?.id).await?;
            Ok((took(Meta::default()), Answer::Tables(list)))
        }
        Ask::Artifacts { project } => {
            let proj = store.project(&project).await?;
            let list = store.list_artifacts(&proj).await?;
            Ok((took(Meta::default()), Answer::Artifacts(list)))
        }
        Ask::Of { project, run, of } => {
            let proj = store.project(&project).await?;
            let rec = store.run(&project, &run).await?;
            let id = rec.id;
            let answer = match of {
                Of::Summary { step } => Answer::Summary(Box::new(store.trace_summary(id, Some(step)).await?)),
                Of::Flame { step, target, reference, ref_step } => Answer::Flame(Box::new(
                    store.trace_flame_against(id, Some(step), target, None, ref_step, reference).await?,
                )),
                Of::Perfetto { step, rank } => {
                    let (name, step, t) = store.rank_trace(id, Some(step), Pick::Rank(rank)).await?;
                    Answer::File(File::perfetto(&run, step, rank, trace::perfetto(&name, step, &t)))
                }
                Of::Rollouts(q) => Answer::Rollouts(Box::new(store.rollouts(id, &q).await?)),
                Of::Healthy { step, episode } => {
                    Answer::Healthy(Box::new(store.healthy_rollout(id, step, episode).await?))
                }
                Of::Export { step, query } => {
                    let q = RolloutQuery { step: Some(step), ..query.clone() };
                    Answer::File(File::parquet(&run, step, &query, store.export_rollouts(id, &q).await?.1))
                }
                Of::Logs(q) => Answer::Logs(Box::new(store.console_logs(id, &q).await?)),
                Of::Media => Answer::Media(Box::new(store.list_run_media(&proj, &rec, None).await?)),
                Of::RunTables => Answer::RunTables(store.list_run_tables(id).await?),
                Of::TableQuery { table, query } => {
                    let a = store.query_table(id, &table, &query).await?;
                    Answer::TableQuery(Box::new(crate::TablePage {
                        batch: a.batch,
                        total: a.total,
                        matched: a.matched,
                        step: a.step,
                    }))
                }
            };
            Ok((took(Meta::default()), answer))
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{Ask, Client};
    use std::sync::mpsc;

    #[test]
    fn a_directory_that_is_not_a_store_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let e = Client::<()>::open(dir.path(), || ()).err().unwrap();
        assert!(e.to_string().contains("not a trk data directory"), "{e}");
    }

    #[test]
    fn a_seeded_directory_answers_every_question_the_ui_asks() {
        use crate::Answer;
        use trk_core::api::{QueryKind, QueryRequest, Test, ViewName};
        use trk_store::{Mode, Store, StoreConfig, seed};
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.unwrap();
            seed::marin(&store, seed::SeedConfig { runs: 20, steps: 32_768 }).await.unwrap();
            store.close().await.unwrap();
        });
        let (woke, wake) = mpsc::channel();
        let woke = std::sync::Mutex::new(woke);
        let opened = trk_store::now_ms();
        let c = Client::open(dir.path(), move || woke.lock().unwrap().send(()).unwrap()).unwrap();
        let get = |ask: Ask| {
            c.ask(7, ask);
            wake.recv_timeout(std::time::Duration::from_secs(60)).unwrap();
            let r = c.replies().next().unwrap();
            assert_eq!(r.tag, 7);
            (r.meta, r.answer)
        };
        let project = "east".to_owned();
        let (_, a) = get(Ask::Projects);
        assert!(matches!(a, Ok(Answer::Projects(p)) if p.mode == "file" && p.projects[0].slug == "east"));
        let (_, a) = get(Ask::Runs { project: project.clone(), more: vec!["train/loss:min".into()] });
        let Ok(Answer::Runs(t)) = a else { panic!("{a:?}") };
        let hero = t.find("marin-535b-hero").unwrap();
        assert_eq!((t.len(), t.total, t.spikes[hero], t.nans[hero]), (26, 26, 3, 14));
        assert!(t.number("loss_lst", hero).is_some() && t.number("train/loss:min", hero).is_some());
        assert_eq!(t.parent[hero], t.id[t.find("marin-535b-v2-parent").unwrap()]);

        let run = "marin-535b-hero".to_owned();
        let (meta, a) = get(Ask::Run { project: project.clone(), run: run.clone(), snapshot: None });
        let Ok(Answer::Run(d)) = a else { panic!("{a:?}") };
        assert_eq!((meta.snapshot, d.groups.len()), (Some(d.snapshot), 258 + seed::EVAL_BENCHMARKS.len()));
        assert!(d.run.last_visible_ms.unwrap() >= opened, "the sample's live runs are heard of");
        let query = |q: QueryRequest| Ask::Query { project: project.clone(), run: run.clone(), query: Box::new(q) };
        let loss = vec![trk_core::ingest::MetricRef::Name("train/loss".into())];
        let (meta, a) = get(query(QueryRequest { metrics: loss.clone(), ..QueryRequest::new(QueryKind::Bands) }));
        assert!(matches!(a, Ok(Answer::Bands(b)) if b.width == 64 && b.series.len() == 1), "{meta:?}");
        assert!(meta.server_us.is_some() && meta.bytes > 0);
        let (_, a) = get(query(QueryRequest { metrics: loss, max_buckets: 64, ..QueryRequest::new(QueryKind::Chart) }));
        assert!(matches!(a, Ok(Answer::Ranks(r)) if r.lines.len() == 64));
        let groups = vec!["grad/norm/stacked_blocks.N.attn.w_o".to_owned()];
        let (_, a) = get(query(QueryRequest { groups, ..QueryRequest::new(QueryKind::Heatmap) }));
        assert!(matches!(a, Ok(Answer::Grid(g)) if g.layers.len() == 48));
        let groups = vec!["moe/layer_N/expert_counts".to_owned()];
        let (_, a) = get(query(QueryRequest { groups, ..QueryRequest::new(QueryKind::RoutingSum) }));
        assert!(matches!(a, Ok(Answer::Routing(r)) if (r.layers.len(), r.experts, r.placements.len()) == (48, 384, 3)));
        let test = Some(Test::Anomaly(trk_core::api::Spike::default()));
        let (_, a) = get(query(QueryRequest { test, view: ViewName::Lineage, ..QueryRequest::new(QueryKind::Find) }));
        assert!(matches!(a, Ok(Answer::Hits(h)) if h.len() == 17));
        let (_, a) = get(Ask::Health { project: project.clone(), run: run.clone(), snapshot: None });
        assert!(matches!(a, Ok(Answer::Health(h)) if (h.nans.count, h.spikes.count, h.live) == (14, 3, true)));
        let sql = |text: &str| {
            let (project, run) = (Some(project.clone()), Some(run.clone()));
            Ask::Sql(trk_core::api::SqlRequest { sql: text.into(), project, run, snapshot: None })
        };
        let (meta, a) = get(sql("SELECT count(*) FROM anomalies"));
        assert!(matches!(a, Ok(Answer::Sql(r)) if r.batch.num_rows() == 1 && !r.truncated));
        assert_eq!((meta.snapshot, meta.path.as_str()), (Some(d.snapshot), "sql"));
        assert_eq!(get(sql("DROP TABLE runs")).1.unwrap_err().title(), "403 Forbidden");
        assert_eq!(get(sql("SELECT")).1.unwrap_err().status, 400);
        let (_, a) = get(Ask::Run { project, run: "nope".into(), snapshot: None });
        assert_eq!(a.unwrap_err().status, 404);
    }
}
