//! Keeps the data the scene needs loaded, and derives what the plots draw from it.
//!
//! Every part of the screen has a slot. A slot remembers what it holds, what it asked for and what
//! it wants. What it holds stays on screen until something better arrives, so panning, zooming and
//! switching views never blank a plot.

mod evals;
mod files;
#[cfg(test)]
mod live;
mod sides;
pub use sides::Versus;

use crate::{
    anomaly,
    axis::Viewport,
    compare::Axis,
    heat::Peak,
    link::{BandMode, Screen},
    moe::{self, Epoch, Matrix},
    panels::{self, Panel, Strip},
    ranks::{Drawing, RankLines},
    scene::{FAVORITE_RUN, Scene, is_scalar},
};
use std::sync::Arc;
use trk_core::{
    MetricKind, RunState,
    api::{
        CountKind, Health, MetricInfo, ProjectList, QueryKind, QueryRequest, RunDetail, Spike, SqlRequest, Test,
        ViewName,
    },
    ingest::MetricRef,
    watch::{MAX_WATCH_RUNS, RunTick, WatchEvent, WatchRequest},
};
use trk_viz_data::{
    Answer, Ask, Client, Failure, LiveStatus, Meta, Rows, RunsTable,
    series::{Bands, Hit, LayerGrid, Ranks, Routing},
};

/// Buckets asked for: at least one per pixel of the widest plot.
const BUCKETS: u32 = 2048;
/// The same for a zoomed window, which is twice as wide as the view.
const WINDOW_BUCKETS: u32 = 4096;
const RANK_BUCKETS: u32 = 1024;

/// Seconds.
const SETTLE: f64 = 0.040;
const THROTTLE: f64 = 0.060;
const LIVE: f64 = 1.5;
const REFRESH: f64 = 5.0;
/// Heartbeats move even while a run logs nothing.
const HEARTBEAT: f64 = 15.0;
/// A run that is not running may start, or be taken up again.
const IDLE: f64 = 30.0;
const RUNS_REFRESH: f64 = 10.0;
pub const RETRY: f64 = 3.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    Projects,
    Runs,
    Run,
    Bands,
    Window,
    Grid,
    GridWindow,
    Ranks,
    Hits,
    Routing,
    Epochs,
    Delta,
    Health,
    Logs,
    Artifacts,
    Media,
    RunTables,
    TableQuery,
    Sql,
    /// One of the runs being compared.
    Side(sides::Part),
    /// Checkpoint eval matrix runs and progression curves.
    Eval(evals::Part),
    /// Profiles and rollouts.
    File(files::Part),
}

pub type Tag = (Part, u64);

/// Identity of an answer.
#[derive(Clone, Debug, Default, PartialEq)]
struct Key {
    project: String,
    run: String,
    view: ViewName,
    snapshot: Option<i64>,
    metrics: Vec<i32>,
    group: Option<String>,
    range: Option<[i64; 2]>,
    more: Vec<String>,
    refresh: u64,
}

#[derive(Clone, Copy)]
enum Pace {
    Now,
    /// Once the view has held still.
    Settle,
    /// While it moves, but not on every frame.
    Throttle,
}

#[derive(Debug)]
struct Loaded<T> {
    key: Key,
    value: Arc<T>,
    meta: Meta,
    /// Changes whenever `value` does.
    version: u64,
    at: f64,
}

/// An answer that has not yet been held against what the screen wants by now.
#[derive(Debug)]
struct Arrived<T> {
    seq: u64,
    key: Key,
    meta: Meta,
    answer: Result<T, Failure>,
    at: f64,
}

#[derive(Debug)]
struct Slot<T> {
    have: Option<Loaded<T>>,
    sent: Option<(u64, Key, f64)>,
    arrived: Option<Arrived<T>>,
    want: Option<(Key, f64)>,
    failed: Option<(Key, Failure, f64)>,
    /// When it last asked, whether or not that has been answered.
    asked: f64,
}

impl<T> Default for Slot<T> {
    fn default() -> Self {
        Self { have: None, sent: None, arrived: None, want: None, failed: None, asked: f64::NEG_INFINITY }
    }
}

impl<T> Slot<T> {
    /// Files what has arrived if it is for `key`, and tells whether to ask for that now. `wake` is
    /// lowered to when it is worth looking again.
    fn due(&mut self, key: &Key, pace: Pace, now: f64, wake: &mut f64) -> bool {
        if let Some(a) = self.arrived.take()
            && (a.key == *key || self.is_near(&a, key, pace))
        {
            self.file(a);
        }
        if self.have.as_ref().is_some_and(|h| h.key == *key) {
            self.want = None;
            self.failed = None;
            return false;
        }
        if self.sent.as_ref().is_some_and(|s| s.1 == *key) {
            return false;
        }
        if let Some((k, f, at)) = &self.failed
            && k == key
        {
            if !f.is_temporary() {
                return false;
            }
            if now < at + RETRY {
                *wake = wake.min(at + RETRY - now);
                return false;
            }
        }
        let ready = match pace {
            Pace::Now => now,
            Pace::Settle => match &self.want {
                Some((k, since)) if k == key => since + SETTLE,
                _ => {
                    self.want = Some((key.clone(), now));
                    now + SETTLE
                }
            },
            Pace::Throttle => self.asked + THROTTLE,
        };
        if now + 1e-6 < ready {
            *wake = wake.min(ready - now);
            return false;
        }
        true
    }
    /// While a view moves, where it just was is better than where it was before that. Not once the
    /// view is somewhere that is at hand already.
    fn is_near(&self, a: &Arrived<T>, key: &Key, pace: Pace) -> bool {
        let moves = !matches!(pace, Pace::Now) && a.answer.is_ok() && self.have.as_ref().is_none_or(|h| h.key != *key);
        moves && Key { range: key.range, ..a.key.clone() } == *key
    }
    fn send(&mut self, seq: u64, key: Key, now: f64) {
        self.failed = None;
        self.arrived = None;
        self.asked = now;
        self.sent = Some((seq, key, now));
    }
    /// Takes an answer unless a later question has replaced this one. [`Self::due`] files it: between
    /// asking and then, the screen may have gone back to what it had.
    fn receive(&mut self, seq: u64, meta: Meta, answer: Result<T, Failure>, now: f64) {
        if let Some((_, key, _)) = self.sent.take_if(|s| s.0 == seq) {
            self.arrived = Some(Arrived { seq, key, meta, answer, at: now });
        }
    }
    fn file(&mut self, a: Arrived<T>) {
        let Arrived { seq, key, meta, answer, at } = a;
        match answer {
            Ok(value) => {
                self.failed = None;
                self.have = Some(Loaded { key, value: Arc::new(value), meta, version: seq, at });
            }
            Err(f) => self.failed = Some((key, f, at)),
        }
    }
    fn value(&self) -> Option<&Arc<T>> {
        self.have.as_ref().map(|h| &h.value)
    }
    fn version(&self) -> u64 {
        self.have.as_ref().map_or(0, |h| h.version)
    }
}

/// The last derived value and what it was derived from.
#[derive(Debug)]
struct Memo<V>(Vec<(Vec<u64>, V)>);

impl<V> Default for Memo<V> {
    fn default() -> Self {
        Self(vec![])
    }
}

impl<V: Clone> Memo<V> {
    /// `slot` tells apart values that live side by side, such as one per panel.
    fn get(&mut self, slot: u64, inputs: &[u64], make: impl FnOnce() -> V) -> V {
        let mut key = vec![slot];
        key.extend_from_slice(inputs);
        if let Some((_, v)) = self.0.iter().find(|(k, _)| *k == key) {
            return v.clone();
        }
        self.0.retain(|(k, _)| k[0] != slot);
        if self.0.len() >= 64 {
            self.0.remove(0);
        }
        let v = make();
        self.0.push((key, v.clone()));
        v
    }
}

#[derive(Default)]
struct Derived {
    strips: Memo<Arc<Strip>>,
    ranks: Memo<Arc<RankLines>>,
    drawings: Memo<Arc<Drawing>>,
    matrix: Memo<Arc<Matrix>>,
    epochs: Memo<Arc<Vec<Epoch>>>,
    rows: Memo<Arc<Vec<anomaly::Row>>>,
    range: Memo<Option<(f64, f64)>>,
    peaks: Memo<Arc<Vec<Peak>>>,
}

/// Something that failed, and what the user can expect.
#[derive(Clone, Debug, PartialEq)]
pub struct Problem {
    pub failure: Failure,
    /// Seconds until the next try; `None` if trying again would not help.
    pub retry_in: Option<f64>,
}

pub struct Session {
    client: Client<Tag>,
    seq: u64,
    projects: Slot<ProjectList>,
    runs: Slot<RunsTable>,
    run: Slot<RunDetail>,
    bands: Slot<Bands>,
    window: Slot<Bands>,
    grid: Slot<LayerGrid>,
    grid_window: Slot<LayerGrid>,
    ranks: Slot<Ranks>,
    hits: Slot<Vec<Hit>>,
    routing: Slot<Routing>,
    epochs: Slot<Routing>,
    health: Slot<Health>,
    logs: Slot<trk_core::console::ConsoleLogPage>,
    artifacts: Slot<Vec<trk_core::artifact::ArtifactSummary>>,
    media: Slot<trk_core::artifact::RunMediaList>,
    run_tables: Slot<Vec<trk_core::api::RunTableInfo>>,
    table_page: Slot<trk_viz_data::TablePage>,
    sql: Slot<Rows>,
    sides: sides::Sides,
    evals: evals::Evals,
    files: files::Files,
    /// `(sequence number, key of the bands it extends)`
    delta: Option<(u64, Key)>,
    /// Newest snapshot seen, and the one the slower parts follow.
    head: Option<i64>,
    followed: Option<i64>,
    followed_at: f64,
    /// When the history last changed as a live view watched. What was loaded before it and what was
    /// loaded since are two histories.
    restarted: Option<i64>,
    polled_at: f64,
    runs_round: u64,
    run_round: u64,
    runs_dirty: bool,
    run_dirty: bool,
    derived: Derived,
    panels: Arc<Vec<Panel>>,
    /// Size of the last live update.
    pub delta_bytes: Option<usize>,
    /// Time the server spent on the last answer.
    pub server_us: Option<u64>,
    /// Monotonic counter bumped on every reply, retry, or project reset so UIs redraw immediately.
    activity: u64,
    /// Last `store_id` announced by the live control plane, to detect server restarts.
    store_id: Option<String>,
    /// Target snapshot pushed by a `RunTick` waiting to trigger a snapshot-pinned delta pull.
    pending_delta_snapshot: Option<i64>,
    /// True when new live data arrived while the user was zoomed away from the right edge.
    has_unseen_tail: bool,
    /// Previous screen seen by `update()`, used to reconcile fleet state when returning to `Runs`.
    last_screen: Option<Screen>,
}

impl Session {
    pub fn new(client: Client<Tag>) -> Self {
        Self {
            client,
            seq: 0,
            projects: Slot::default(),
            runs: Slot::default(),
            run: Slot::default(),
            bands: Slot::default(),
            window: Slot::default(),
            grid: Slot::default(),
            grid_window: Slot::default(),
            ranks: Slot::default(),
            hits: Slot::default(),
            routing: Slot::default(),
            epochs: Slot::default(),
            health: Slot::default(),
            logs: Slot::default(),
            artifacts: Slot::default(),
            media: Slot::default(),
            run_tables: Slot::default(),
            table_page: Slot::default(),
            sql: Slot::default(),
            sides: sides::Sides::default(),
            evals: evals::Evals::default(),
            files: files::Files::default(),
            delta: None,
            head: None,
            followed: None,
            followed_at: 0.0,
            restarted: None,
            polled_at: 0.0,
            runs_round: 0,
            run_round: 0,
            runs_dirty: false,
            run_dirty: false,
            derived: Derived::default(),
            panels: Arc::default(),
            delta_bytes: None,
            server_us: None,
            activity: 0,
            store_id: None,
            pending_delta_snapshot: None,
            has_unseen_tail: false,
            last_screen: None,
        }
    }

    pub fn live_status(&self) -> LiveStatus {
        self.client.live_status()
    }

    pub fn has_unseen_tail(&self) -> bool {
        self.has_unseen_tail
    }

    pub fn set_watch_paused(&self, paused: bool) {
        self.client.set_watch_paused(paused);
    }

    pub fn disable_watch(&self) {
        self.client.disable_watch();
    }

    // --------------------------------------------------------------------------------- loading

    /// Files what has arrived and asks for what is missing. `now` is a clock in seconds. Returns
    /// how long the UI may sleep before calling again.
    pub fn update(&mut self, scene: &mut Scene, now: f64) -> f64 {
        self.receive(now);
        self.receive_watch(scene, now);
        if !scene.is_zoomed() {
            self.has_unseen_tail = false;
        }
        // Returning to the Runs table after viewing another screen (where `fleet: false`) reconciles
        // once so we don't miss rows that changed while unsubscribed from the fleet stream.
        if self.last_screen.is_some_and(|prev| prev != scene.screen)
            && scene.screen == Screen::Runs
            && (self.runs.have.is_some() || self.runs.sent.is_some())
        {
            self.runs_dirty = true;
        }
        self.last_screen = Some(scene.screen);
        // Another project's table or runs must never leak across a project switch.
        if self.runs.have.as_ref().is_some_and(|h| Some(&h.key.project) != scene.project.as_ref()) {
            self.forget_project();
        }
        let mut wake = f64::INFINITY;
        self.ask_tables(scene, now, &mut wake);
        if scene.screen == Screen::Compare {
            self.ask_sides(scene, now, &mut wake);
            self.ask_sql(scene, now);
            self.sync_watch(scene);
            return wake;
        }
        if scene.screen == Screen::Evals {
            self.ask_evals(scene, now, &mut wake);
            self.ask_sql(scene, now);
            self.sync_watch(scene);
            return wake;
        }
        // Another run's curves must never pass for this one's.
        let current = |k: &Key| Some(&k.run) == scene.run.as_ref() && Some(&k.project) == scene.project.as_ref();
        if self.run.have.as_ref().is_some_and(|h| !current(&h.key)) {
            self.forget_run();
        }
        self.ask_run(scene, now, &mut wake);
        if let Some(d) = self.detail().cloned() {
            self.panels = Arc::new(panels::overview(&d, scene.pinned_metric));
            // A sweep measures drawing; nothing may arrive in the middle of it.
            if scene.sweep_progress().is_none() {
                let round = self.run_round;
                self.follow(scene, &d, now, &mut wake);
                if self.run_round != round {
                    self.ask_run(scene, now, &mut wake);
                }
                // Screens 5 and 6 show no curves, and what they do show should not wait for any.
                if !matches!(scene.screen, Screen::Traces | Screen::Rollouts) {
                    self.ask_plots(scene, &d, now, &mut wake);
                }
                self.ask_health(scene, now, &mut wake);
                self.ask_logs(scene, now, &mut wake);
                self.ask_artifacts_and_media(scene, now, &mut wake);
                self.ask_run_tables(scene, now, &mut wake);
            }
        }
        self.ask_files(scene, now, &mut wake);
        self.ask_sql(scene, now);
        self.sync_watch(scene);
        wake
    }

    fn ask_health(&mut self, scene: &Scene, now: f64, wake: &mut f64) {
        let (Some(project), Some(run)) = (scene.project.clone(), scene.run.clone()) else { return };
        let snapshot = scene.snap.or(self.followed);
        let key = Key { project: project.clone(), run: run.clone(), snapshot, ..Key::default() };
        if scene.screen == Screen::Run && self.health.due(&key, Pace::Now, now, wake) {
            let seq = self.next();
            self.health.send(seq, key, now);
            self.client.ask((Part::Health, seq), Ask::Health { project, run, snapshot });
        }
    }

    fn ask_logs(&mut self, scene: &Scene, now: f64, wake: &mut f64) {
        if !scene.logs || scene.screen != Screen::Run {
            return;
        }
        let (Some(project), Some(run)) = (scene.project.clone(), scene.run.clone()) else { return };
        let q = scene.logs_filter.trim().to_owned();
        let is_live = self.detail().is_some_and(|d| d.run.state == RunState::Running) && scene.snap.is_none();
        let live_tick = if is_live {
            let period = 2.0;
            let tick = (now / period).floor();
            let next_wake = (tick + 1.0) * period;
            *wake = wake.min((next_wake - now).max(0.0));
            tick as u64
        } else {
            0
        };
        let key = Key {
            project: project.clone(),
            run: run.clone(),
            more: if q.is_empty() { vec![] } else { vec![q.clone()] },
            refresh: scene.logs_refresh.wrapping_add(live_tick),
            ..Key::default()
        };
        let filter_changed = self.logs.have.as_ref().is_some_and(|h| h.key.more != key.more)
            || self.logs.want.as_ref().is_some_and(|w| w.0.more != key.more);
        let pace = if filter_changed || (!q.is_empty() && self.logs.have.is_none()) { Pace::Settle } else { Pace::Now };
        if self.logs.due(&key, pace, now, wake) {
            let seq = self.next();
            self.logs.send(seq, key, now);
            let query = trk_core::console::ConsoleLogQuery {
                tail: Some(200),
                q: (!q.is_empty()).then_some(q),
                ..trk_core::console::ConsoleLogQuery::default()
            };
            self.client.ask((Part::Logs, seq), Ask::Of { project, run, of: trk_viz_data::Of::Logs(query) });
        }
    }

    fn ask_artifacts_and_media(&mut self, scene: &Scene, now: f64, wake: &mut f64) {
        if !scene.artifacts || scene.screen != Screen::Run {
            return;
        }
        let (Some(project), Some(run)) = (scene.project.clone(), scene.run.clone()) else { return };
        let a_key = Key { project: project.clone(), refresh: scene.artifacts_refresh, ..Key::default() };
        if self.artifacts.due(&a_key, Pace::Now, now, wake) {
            let seq = self.next();
            self.artifacts.send(seq, a_key, now);
            self.client.ask((Part::Artifacts, seq), Ask::Artifacts { project: project.clone() });
        }
        let m_key =
            Key { project: project.clone(), run: run.clone(), refresh: scene.artifacts_refresh, ..Key::default() };
        if self.media.due(&m_key, Pace::Now, now, wake) {
            let seq = self.next();
            self.media.send(seq, m_key, now);
            self.client.ask((Part::Media, seq), Ask::Of { project, run, of: trk_viz_data::Of::Media });
        }
    }

    fn ask_run_tables(&mut self, scene: &Scene, now: f64, wake: &mut f64) {
        if !scene.tables || scene.screen != Screen::Run {
            return;
        }
        let (Some(project), Some(run)) = (scene.project.clone(), scene.run.clone()) else { return };
        let list_key =
            Key { project: project.clone(), run: run.clone(), refresh: scene.tables_refresh, ..Key::default() };
        if self.run_tables.due(&list_key, Pace::Now, now, wake) {
            let seq = self.next();
            self.run_tables.send(seq, list_key, now);
            self.client.ask(
                (Part::RunTables, seq),
                Ask::Of { project: project.clone(), run: run.clone(), of: trk_viz_data::Of::RunTables },
            );
        }
        let selected = scene
            .table_name
            .clone()
            .or_else(|| self.run_tables.value().and_then(|v| v.first().map(|t| t.name.clone())));
        let Some(table) = selected else { return };
        let q = scene.table_filter.trim().to_owned();
        let sort = scene.table_sort.clone().unwrap_or_default();
        let step_s = scene.table_step.map(|s| s.to_string()).unwrap_or_default();
        let q_key = Key {
            project: project.clone(),
            run: run.clone(),
            group: Some(table.clone()),
            more: vec![q.clone(), sort.clone(), step_s, scene.table_offset.to_string()],
            refresh: scene.tables_refresh,
            ..Key::default()
        };
        let filter_changed = self.table_page.have.as_ref().is_some_and(|h| h.key.more.first() != Some(&q))
            || self.table_page.want.as_ref().is_some_and(|w| w.0.more.first() != Some(&q));
        let pace = if filter_changed && !q.is_empty() { Pace::Settle } else { Pace::Now };
        if self.table_page.due(&q_key, pace, now, wake) {
            let seq = self.next();
            self.table_page.send(seq, q_key, now);
            let req = trk_core::api::TableQueryRequest {
                step: scene.table_step,
                q: (!q.is_empty()).then_some(q),
                sort: scene.table_sort.clone(),
                offset: Some(scene.table_offset),
                limit: Some(50),
                ..trk_core::api::TableQueryRequest::default()
            };
            self.client.ask(
                (Part::TableQuery, seq),
                Ask::Of { project, run, of: trk_viz_data::Of::TableQuery { table, query: Box::new(req) } },
            );
        }
    }

    /// Runs the drawer's query once, against the run and snapshot on screen.
    fn ask_sql(&mut self, scene: &mut Scene, now: f64) {
        if !scene.sql.ask || scene.project.is_none() {
            return;
        }
        let (run, snapshot) = match scene.screen {
            Screen::Compare => {
                let base = self.sides.base();
                (scene.compare.runs.first().cloned(), base.map(|d| d.snapshot))
            }
            Screen::Evals => {
                let base = self.evals.base(&scene.evals.runs);
                (scene.evals.runs.first().map(|r| r.name.clone()), base.map(|d| d.snapshot))
            }
            _ => (scene.run.clone(), self.snapshot(scene)),
        };
        // The snapshot arrives with the run a moment after the screen opens.
        let missing = self.run.failed.is_some() || self.runs().is_some_and(|t| t.is_empty());
        if (run.is_none() || snapshot.is_none()) && !missing {
            return;
        }
        scene.sql.ask = false;
        let request =
            SqlRequest { sql: scene.sql.text.clone(), project: scene.project.clone(), run: run.clone(), snapshot };
        let seq = self.next();
        let key = Key { run: run.unwrap_or_default(), snapshot, more: vec![request.sql.clone()], ..Key::default() };
        self.sql.send(seq, key, now);
        self.client.ask((Part::Sql, seq), Ask::Sql(request));
    }

    /// Clears all project-scoped caches while keeping the project list and client alive.
    pub fn forget_project(&mut self) {
        self.runs = Slot::default();
        self.sides = sides::Sides::default();
        self.evals = evals::Evals::default();
        self.sql = Slot::default();
        self.runs_round = 0;
        self.run_round = 0;
        self.forget_run();
        self.files = files::Files::default();
        self.activity = self.activity.wrapping_add(1);
    }

    fn forget_run(&mut self) {
        self.run = Slot::default();
        self.bands = Slot::default();
        self.window = Slot::default();
        self.grid = Slot::default();
        self.grid_window = Slot::default();
        self.ranks = Slot::default();
        self.hits = Slot::default();
        self.routing = Slot::default();
        self.epochs = Slot::default();
        self.health = Slot::default();
        self.logs = Slot::default();
        self.artifacts = Slot::default();
        self.media = Slot::default();
        self.run_tables = Slot::default();
        self.table_page = Slot::default();
        self.files.forget_run();
        self.delta = None;
        self.head = None;
        self.followed = None;
        self.restarted = None;
        self.derived = Derived::default();
        self.panels = Arc::default();
        self.delta_bytes = None;
        self.pending_delta_snapshot = None;
        self.has_unseen_tail = false;
    }

    fn next(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn receive(&mut self, now: f64) {
        let replies: Vec<_> = self.client.replies().collect();
        if !replies.is_empty() {
            self.activity = self.activity.wrapping_add(1);
        }
        for r in replies {
            let ((part, seq), meta) = (r.tag, r.meta);
            if part == Part::Delta {
                self.receive_delta(seq, &meta, r.answer, now);
                continue;
            }
            self.server_us = meta.server_us.or(self.server_us);
            if let Part::Side(part) = part {
                self.sides.receive(part, seq, meta, r.answer, now);
                continue;
            }
            if let Part::Eval(part) = part {
                self.evals.receive(part, seq, meta, r.answer, now);
                continue;
            }
            if let Part::File(part) = part {
                self.files.receive(part, seq, meta, r.answer, now);
                continue;
            }
            macro_rules! file {
                ($slot:ident, $kind:ident $(, $open:tt)?) => {{
                    let answer = r.answer.map(|a| match a {
                        Answer::$kind(v) => $($open)? v,
                        other => unreachable!("asked for {part:?}, got {other:?}"),
                    });
                    self.$slot.receive(seq, meta, answer, now)
                }};
            }
            match part {
                Part::Projects => file!(projects, Projects),
                Part::Runs => file!(runs, Runs, *),
                Part::Run => file!(run, Run, *),
                Part::Bands => file!(bands, Bands),
                Part::Window => file!(window, Bands),
                Part::Grid => file!(grid, Grid),
                Part::GridWindow => file!(grid_window, Grid),
                Part::Ranks => file!(ranks, Ranks),
                Part::Hits => file!(hits, Hits),
                Part::Routing => file!(routing, Routing),
                Part::Epochs => file!(epochs, Routing),
                Part::Health => file!(health, Health, *),
                Part::Logs => file!(logs, Logs, *),
                Part::Artifacts => file!(artifacts, Artifacts),
                Part::Media => file!(media, Media, *),
                Part::RunTables => file!(run_tables, RunTables),
                Part::TableQuery => file!(table_page, TableQuery, *),
                Part::Sql => {
                    file!(sql, Sql);
                    // A query runs because someone said so, and nothing else on screen changes what it asked.
                    if let Some(a) = self.sql.arrived.take() {
                        self.sql.file(a);
                    }
                }
                Part::Delta | Part::Side(_) | Part::Eval(_) | Part::File(_) => {}
            }
        }
    }

    fn receive_delta(&mut self, seq: u64, meta: &Meta, answer: Result<Answer, Failure>, now: f64) {
        let Some((_, key)) = self.delta.take_if(|d| d.0 == seq) else { return };
        // A failed poll is not worth a message: the next one follows shortly.
        let Ok(Answer::Bands(new)) = answer else { return };
        self.server_us = meta.server_us.or(self.server_us);
        self.delta_bytes = Some(meta.bytes);
        let version = self.next();
        let Some(have) = self.bands.have.as_mut().filter(|h| h.key == key) else { return };
        if meta.snapshot == key.snapshot {
            return;
        }
        self.head = self.head.max(meta.snapshot);
        if meta.truncate_from.is_some() || meta.lineage_epoch != have.meta.lineage_epoch {
            // An attempt began. The run knows from where on it counts, and the rest waits for the run.
            self.restarted = meta.snapshot;
            self.run_round += 1;
            self.followed_at = now;
            if meta.truncate_from.is_none() {
                // Only changes, which say nothing about what the new attempt hides.
                return;
            }
        }
        if Arc::make_mut(&mut have.value).merge(&new, meta.truncate_from) {
            have.key.snapshot = meta.snapshot;
            have.meta.snapshot = meta.snapshot;
            have.meta.lineage_epoch = meta.lineage_epoch;
            have.version = version;
        }
        // The axis grows with the curves. What can be read is on disk already, so both marks move.
        let last = new.series.iter().filter_map(|b| b.bucket.last().max(b.max_step.last())).max();
        if let (Some(&last), Some(run)) = (last, self.run.have.as_mut())
            && run.value.watermarks.visible_step.is_none_or(|v| v < last)
        {
            let marks = &mut Arc::make_mut(&mut run.value).watermarks;
            marks.visible_step = Some(last);
            marks.durable_step = marks.durable_step.max(Some(last));
        }
    }

    /// Processes control-plane SSE / local WAL tail events and schedules Data Plane pulls only
    /// where the active viewport actually needs them.
    fn receive_watch(&mut self, scene: &Scene, now: f64) {
        let events: Vec<WatchEvent> = self.client.watch_events().collect();
        if events.is_empty() {
            return;
        }
        self.activity = self.activity.wrapping_add(1);
        for ev in events {
            match ev {
                WatchEvent::Hello { store_id, .. } => {
                    let restarted = self.store_id.as_ref().is_some_and(|prev| prev != &store_id);
                    if restarted {
                        self.forget_project();
                    } else {
                        if scene.screen == Screen::Runs && (self.runs.have.is_some() || self.runs.sent.is_some()) {
                            self.runs_dirty = true;
                        }
                        if matches!(scene.screen, Screen::Traces | Screen::Rollouts) {
                            self.files.bump();
                        }
                    }
                    self.store_id = Some(store_id);
                }
                WatchEvent::RunTick(tick) => self.on_run_tick(scene, &tick, now),
                WatchEvent::FleetPatch(patch) => {
                    // If a `/runs/columns` fetch is already in flight, its older reply will overwrite
                    // any in-place patch we apply now; mark dirty so a fresh fetch follows when it lands.
                    if self.runs.sent.is_some() {
                        self.runs_dirty = true;
                    } else {
                        let version = self.next();
                        if let Some(have) = self.runs.have.as_mut().filter(|h| h.key.project == patch.project) {
                            if Arc::make_mut(&mut have.value).apply_patch(&patch) {
                                have.version = version;
                                have.at = now;
                            } else {
                                self.runs_dirty = true;
                            }
                        }
                    }
                }
                WatchEvent::TablesChanged(t) => {
                    if scene.project.as_deref() == Some(t.project.as_str()) {
                        self.files.bump();
                        if t.run == "*" || scene.run.as_deref() == Some(t.run.as_str()) {
                            self.run_dirty = true;
                        }
                    }
                }
                WatchEvent::Draining { .. } => {}
            }
        }
    }

    fn on_run_tick(&mut self, scene: &Scene, tick: &RunTick, now: f64) {
        if scene.screen == Screen::Compare {
            self.sides.on_tick(tick);
        } else if scene.screen == Screen::Evals {
            self.evals.on_tick(tick);
        }
        let matches_current =
            scene.project.as_deref() == Some(tick.project.as_str()) && scene.run.as_deref() == Some(tick.run.as_str());
        if !matches_current {
            return;
        }
        // Snapshot pinning or active GPU/CPU A/B sweep freezes live merges.
        if scene.snap.is_some() || scene.sweep_progress().is_some() {
            return;
        }
        let mut need_detail = tick.dirty.detail || tick.dirty.events || tick.dirty.tables || tick.deleted;
        if let Some(have) = self.run.have.as_mut() {
            if have.value.lineage_epoch != tick.lineage_epoch {
                self.restarted = self.restarted.max(Some(tick.snapshot));
                need_detail = true;
            }
            if have.value.run.state != tick.state {
                need_detail = true;
            }
            let detail = Arc::make_mut(&mut have.value);
            detail.watermarks = tick.watermarks;
            if tick.last_visible_ms.is_some() {
                detail.run.last_visible_ms = tick.last_visible_ms;
            }
            detail.run.state = tick.state;
        }
        if need_detail {
            self.run_dirty = true;
            self.followed_at = now;
        }
        let cur_snap = self.bands.have.as_ref().and_then(|h| h.key.snapshot).or(self.head);
        if cur_snap.is_none_or(|s| tick.snapshot > s) {
            self.pending_delta_snapshot = Some(tick.snapshot);
            if scene.is_zoomed() {
                self.has_unseen_tail = true;
            }
        }
    }

    fn sync_watch(&self, scene: &Scene) {
        if scene.sweep_progress().is_some() {
            self.client.watch(None);
            return;
        }
        let Some(project) = scene.project.clone() else {
            self.client.watch(None);
            return;
        };
        let req = match scene.screen {
            Screen::Runs => {
                Some(WatchRequest { project, fleet: true, tables: false, runs: vec![], min_interval_ms: None })
            }
            Screen::Run | Screen::Routing => {
                if scene.snap.is_some() {
                    None
                } else {
                    scene.run.clone().map(|r| WatchRequest {
                        project,
                        fleet: false,
                        tables: false,
                        runs: vec![r],
                        min_interval_ms: None,
                    })
                }
            }
            Screen::Compare => {
                let runs: Vec<String> = scene.compare.runs.iter().take(MAX_WATCH_RUNS).cloned().collect();
                (!runs.is_empty()).then_some(WatchRequest {
                    project,
                    fleet: false,
                    tables: false,
                    runs,
                    min_interval_ms: None,
                })
            }
            Screen::Traces | Screen::Rollouts => Some(WatchRequest {
                project,
                fleet: false,
                tables: true,
                runs: scene.run.clone().into_iter().collect(),
                min_interval_ms: None,
            }),
            Screen::Evals => {
                let mut runs: Vec<String> = vec![];
                for r in &scene.evals.runs {
                    if r.at_step.is_none() && !runs.contains(&r.name) && runs.len() < MAX_WATCH_RUNS {
                        runs.push(r.name.clone());
                    }
                }
                (!runs.is_empty()).then_some(WatchRequest {
                    project,
                    fleet: false,
                    tables: false,
                    runs,
                    min_interval_ms: None,
                })
            }
        };
        self.client.watch(req);
    }

    fn ask_tables(&mut self, scene: &mut Scene, now: f64, wake: &mut f64) {
        let key = Key::default();
        if self.projects.due(&key, Pace::Now, now, wake) {
            let seq = self.next();
            self.projects.send(seq, key, now);
            self.client.ask((Part::Projects, seq), Ask::Projects);
        }
        if scene.project.is_none() {
            scene.project = self.projects.value().and_then(|p| p.projects.first()).map(|p| p.slug.clone());
        }
        let Some(project) = scene.project.clone() else { return };

        if self.runs_dirty && self.runs.sent.is_none() && self.runs.failed.is_none() {
            self.runs_dirty = false;
            self.runs_round += 1;
        } else if let Some(h) = &self.runs.have
            && scene.screen == Screen::Runs
            && self.runs.sent.is_none()
            && self.runs.failed.is_none()
        {
            // Keep a slow 30 s safety poll even when Live so silent staleness can never persist
            // and stale-run heartbeat badges continue ticking in `trk-rune`.
            let period = if self.client.live_status() == LiveStatus::Live { 30.0 } else { RUNS_REFRESH };
            let due = h.at + period;
            if now < due {
                *wake = wake.min(due - now);
            } else if h.key.refresh == self.runs_round {
                self.runs_round += 1;
            }
        }
        let mut more = self.runs.have.as_ref().map(|h| h.key.more.clone()).unwrap_or_default();
        if let Some(table) = self.runs() {
            let filter = trk_viz_data::Filter::parse(&scene.filter).unwrap_or_default();
            for c in filter.missing(table).into_iter().chain(scene.sort.missing(table)) {
                if !more.contains(&c) {
                    more.push(c);
                }
            }
        }
        let key = Key { project: project.clone(), more: more.clone(), refresh: self.runs_round, ..Key::default() };
        // Typing a column's name asks for it once the typing pauses.
        let pace = if self.runs.have.is_some() { Pace::Settle } else { Pace::Now };
        if self.runs.due(&key, pace, now, wake) {
            let seq = self.next();
            self.runs.send(seq, key, now);
            self.client.ask((Part::Runs, seq), Ask::Runs { project, more });
        }
        if scene.run.is_none()
            && let Some(t) = self.runs()
        {
            let latest = || (0..t.len()).max_by_key(|r| t.number("updated_at", *r).unwrap_or(0.0) as i64);
            scene.run = t.find(FAVORITE_RUN).or_else(latest).map(|r| t.name(r).to_owned());
        }
    }

    fn ask_run(&mut self, scene: &Scene, now: f64, wake: &mut f64) {
        let (Some(project), Some(run)) = (scene.project.clone(), scene.run.clone()) else { return };
        if self.run_dirty && self.run.sent.is_none() {
            self.run_dirty = false;
            self.run_round += 1;
        }
        // Loaded from the table screen too, so opening the pinned run is instant.
        let (snapshot, refresh) = (scene.snap, self.run_round);
        let key = Key { project: project.clone(), run: run.clone(), snapshot, refresh, ..Key::default() };
        let prev_epoch = self.run.have.as_ref().map(|h| h.value.lineage_epoch);
        let version = self.run.version();
        if self.run.due(&key, Pace::Now, now, wake) {
            let seq = self.next();
            self.run_dirty = false;
            self.run.send(seq, key, now);
            self.client.ask((Part::Run, seq), Ask::Run { project, run, snapshot });
        }
        if let Some(h) = self.run.have.as_ref().filter(|h| h.version != version) {
            if prev_epoch.is_some_and(|e| e != h.value.lineage_epoch) {
                self.restarted = self.restarted.max(Some(h.value.snapshot));
            }
            self.head = self.head.max(Some(h.value.snapshot));
            // The others load what the run describes, even if its curves are further already.
            self.followed = self.followed.max(Some(h.value.snapshot));
            self.followed_at = h.at;
        }
    }

    /// Looks at the run again every now and then, and for running runs dispatches a snapshot-pinned
    /// `since_snapshot` Data Plane delta immediately upon a `RunTick` push (falling back to `LIVE`
    /// polling when SSE is not live).
    fn follow(&mut self, scene: &Scene, d: &RunDetail, now: f64, wake: &mut f64) {
        if scene.snap.is_some() || scene.screen == Screen::Runs {
            self.pending_delta_snapshot = None;
            return;
        }
        let due = self.followed_at + patience(d);
        if now >= due && self.run.sent.is_none() {
            self.run_round += 1;
            self.followed_at = now;
        } else if now < due {
            *wake = wake.min(due - now);
        }
        if d.run.state != RunState::Running {
            self.pending_delta_snapshot = None;
            return;
        }
        // The other parts catch up less often; they are far larger than the update itself.
        if self.head > self.followed {
            if now >= self.followed_at + REFRESH && self.run.sent.is_none() {
                self.run_round += 1;
                self.followed_at = now;
            }
            *wake = wake.min(REFRESH);
        }
        // Neither while the run or its curves are on their way: an update is about those at hand.
        if self.delta.is_some() || self.run.sent.is_some() || self.bands.sent.is_some() {
            return;
        }
        let pushed_snap = self.pending_delta_snapshot.take();
        if pushed_snap.is_none() {
            // When the SSE / local WAL watch stream is live, rely on push ticks with a 30 s safety poll.
            let period = if self.client.live_status() == LiveStatus::Live { 30.0 } else { LIVE };
            if now < self.polled_at + period {
                *wake = wake.min(self.polled_at + period - now);
                return;
            }
            *wake = wake.min(period);
        }
        let Some(key) = self.bands.have.as_ref().map(|h| h.key.clone()) else {
            self.pending_delta_snapshot = pushed_snap;
            return;
        };
        if pushed_snap.is_some_and(|s| key.snapshot.is_some_and(|have| s <= have)) {
            return;
        }
        self.polled_at = now;
        let mut q = self.query(QueryKind::Bands, &key);
        q.since_snapshot = q.snapshot.take();
        // Pinning to the control-plane tick snapshot maximizes server singleflight & moka cache hits!
        q.snapshot = pushed_snap;
        let seq = self.next();
        self.delta = Some((seq, key.clone()));
        self.client.ask((Part::Delta, seq), Ask::Query { project: key.project, run: key.run, query: Box::new(q) });
    }

    fn query(&self, kind: QueryKind, key: &Key) -> QueryRequest {
        QueryRequest {
            view: key.view,
            snapshot: key.snapshot,
            metrics: key.metrics.iter().map(|m| MetricRef::Id(*m)).collect(),
            groups: key.group.iter().cloned().collect(),
            step_range: key.range,
            max_buckets: if key.range.is_some() { WINDOW_BUCKETS } else { BUCKETS },
            ..QueryRequest::new(kind)
        }
    }

    fn ask_plots(&mut self, scene: &mut Scene, d: &RunDetail, now: f64, wake: &mut f64) {
        let (Some(project), Some(run)) = (scene.project.clone(), scene.run.clone()) else { return };
        let snapshot = scene.snap.or(self.followed);
        let base = Key { project, run, view: scene.view, snapshot, ..Key::default() };
        macro_rules! want {
            ($slot:ident, $part:ident, $kind:ident, $key:expr, $pace:expr) => {
                want!($slot, $part, $kind, $key, $pace, |_q: &mut QueryRequest| ())
            };
            ($slot:ident, $part:ident, $kind:ident, $key:expr, $pace:expr, $edit:expr) => {{
                let key: Key = $key;
                if self.$slot.due(&key, $pace, now, wake) {
                    let mut q = self.query(QueryKind::$kind, &key);
                    $edit(&mut q);
                    let seq = self.next();
                    self.$slot.send(seq, key.clone(), now);
                    let ask = Ask::Query { project: key.project, run: key.run, query: Box::new(q) };
                    self.client.ask((Part::$part, seq), ask);
                }
            }};
        }

        want!(hits, Hits, Find, base.clone(), Pace::Now, |q: &mut QueryRequest| {
            q.test = Some(Test::Anomaly(Spike::default()));
            q.limit = Some(anomaly::LIMIT);
        });
        let answered = self.hits.have.is_some() || self.hits.failed.is_some();
        // A link may name expert counts, which are no heatmap of scalars.
        let first = |key: &String| d.groups.iter().find(|g| g.key == *key).and_then(|g| g.metrics.first());
        scene.group.take_if(|g| first(g).is_some_and(|m| !is_scalar(d, m.0)));
        if scene.group.is_none()
            && answered
            && let Some((group, layer)) = anomaly::default_group(d, self.hits())
        {
            scene.group = Some(group);
            scene.layer = scene.layer.or(layer);
        }
        let mut metrics: Vec<i32> = self.panels.iter().map(|p| p.metric).collect();
        metrics.extend(drop_metric(d).filter(|m| !metrics.contains(m)));
        if !metrics.is_empty() {
            let mut key = Key { metrics: metrics.clone(), ..base.clone() };
            // Live updates have already taken the bands past the snapshot the others follow.
            if let Some(h) = &self.bands.have
                && scene.snap.is_none()
                && h.key.snapshot > snapshot
            {
                key.snapshot = h.key.snapshot;
            }
            want!(bands, Bands, Bands, key, Pace::Now);
        }
        let group = scene.group.clone().filter(|g| d.groups.iter().any(|x| x.key == *g));
        if scene.screen == Screen::Run {
            let (v, full) = (scene.viewport(d), scene.full(d));
            let heat = group.filter(|_| scene.heatmap);
            if let Some(g) = &heat {
                want!(grid, Grid, Heatmap, Key { group: Some(g.clone()), ..base.clone() }, Pace::Now);
            }
            let coarse = |width: Option<i64>| width.is_some_and(|w| w > 1 && w as f64 > v.span() / 1024.0);
            if !metrics.is_empty() && coarse(self.bands.value().map(|b| b.width)) {
                let held = self.window.have.as_ref().map(|h| (h.key.range, h.value.width));
                let range = Some(window(v, full, held));
                want!(window, Window, Bands, Key { metrics: metrics.clone(), range, ..base.clone() }, Pace::Settle);
            }
            if let Some(g) = &heat
                && coarse(self.grid.value().map(|b| b.width))
            {
                let held = self.grid_window.have.as_ref().map(|h| (h.key.range, h.value.width));
                let range = Some(window(v, full, held));
                want!(
                    grid_window,
                    GridWindow,
                    Heatmap,
                    Key { group: Some(g.clone()), range, ..base.clone() },
                    Pace::Settle
                );
            }
            if scene.band == BandMode::Ranks {
                let metrics: Vec<i32> = self.panels.iter().map(|p| p.metric).collect();
                let held = self.ranks.have.as_ref().map(|h| (h.key.range, h.value.width));
                let range = Some(window(v, full, held));
                want!(
                    ranks,
                    Ranks,
                    Chart,
                    Key { metrics, range, ..base.clone() },
                    Pace::Settle,
                    |q: &mut QueryRequest| {
                        q.max_buckets = RANK_BUCKETS;
                    }
                );
            }
        }
        if matches!(scene.screen, Screen::Run | Screen::Routing)
            && let Some((group, first)) = counts_group(d)
        {
            want!(epochs, Epochs, RoutingSum, Key { metrics: vec![first], ..base.clone() }, Pace::Now);
            if scene.screen == Screen::Run {
                return;
            }
            let range = Some(scene.window(d));
            want!(routing, Routing, RoutingSum, Key { group: Some(group), range, ..base }, Pace::Throttle);
        }
    }

    /// Tries failed requests again at once.
    pub fn retry(&mut self) {
        self.projects.failed = None;
        self.runs.failed = None;
        self.run.failed = None;
        self.bands.failed = None;
        self.window.failed = None;
        self.grid.failed = None;
        self.grid_window.failed = None;
        self.ranks.failed = None;
        self.hits.failed = None;
        self.routing.failed = None;
        self.epochs.failed = None;
        self.health.failed = None;
        self.logs.failed = None;
        self.artifacts.failed = None;
        self.media.failed = None;
        self.run_tables.failed = None;
        self.table_page.failed = None;
        self.sides.retry();
        self.evals.retry();
        self.files.retry();
        self.activity = self.activity.wrapping_add(1);
    }

    /// Monotonic counter incremented whenever any reply arrives, a retry starts, or the project resets.
    pub fn activity_version(&self) -> u64 {
        self.activity
    }

    /// Pins the screen to what it shows now, or lets it follow its runs again.
    pub fn toggle_pin(&mut self, scene: &mut Scene) {
        if scene.screen == Screen::Evals {
            return self.toggle_eval_pin(scene);
        }
        scene.snap = if scene.snap.is_some() { None } else { self.snapshot(scene) };
        self.refresh_run();
    }

    /// What the settings say about the pin, and what a click there does.
    pub fn pin_label(&self, scene: &Scene) -> String {
        // The columns of the eval matrix show their own snapshots.
        let snap = self.snapshot(scene).filter(|_| scene.screen != Screen::Evals);
        match (scene.is_pinned(), snap) {
            (true, Some(s)) => format!("Pinned snap={s} · Resume Live"),
            (true, None) => "Pinned · Resume Live".into(),
            (false, Some(s)) => format!("Live (snap={s}) · Pin"),
            (false, None) if scene.screen == Screen::Evals => "Live · Pin".into(),
            (false, None) => "Live (head)".into(),
        }
    }

    /// Fetches the run again, as after resuming from a pinned snapshot.
    pub fn refresh_run(&mut self) {
        self.run_round += 1;
    }

    // --------------------------------------------------------------------------------- reading

    pub fn problem(&self, now: f64) -> Option<Problem> {
        fn of<T>(s: &Slot<T>) -> Option<(&Failure, f64)> {
            s.failed.as_ref().map(|(_, f, at)| (f, *at))
        }
        let all = [
            of(&self.projects),
            of(&self.runs),
            of(&self.run),
            of(&self.bands),
            of(&self.hits),
            of(&self.window),
            of(&self.grid),
            of(&self.grid_window),
            of(&self.ranks),
            of(&self.routing),
            of(&self.epochs),
        ];
        let (failure, at) = all
            .into_iter()
            .flatten()
            .next()
            .or_else(|| self.sides.failure())
            .or_else(|| self.evals.failure())
            .or_else(|| self.files.failure())?;
        let retry_in = failure.is_temporary().then(|| (at + RETRY - now).max(0.0));
        Some(Problem { failure: failure.clone(), retry_in })
    }
    /// The run itself could not be opened, and why.
    pub fn run_failure(&self) -> Option<&Failure> {
        self.run.failed.as_ref().filter(|_| self.run.have.is_none()).map(|f| &f.1)
    }
    pub fn is_loading(&self) -> bool {
        fn sent<T>(s: &Slot<T>) -> bool {
            s.sent.is_some()
        }
        sent(&self.projects)
            || sent(&self.runs)
            || sent(&self.run)
            || sent(&self.bands)
            || sent(&self.window)
            || sent(&self.grid)
            || sent(&self.grid_window)
            || sent(&self.ranks)
            || sent(&self.hits)
            || sent(&self.routing)
            || sent(&self.health)
            || sent(&self.logs)
            || sent(&self.artifacts)
            || sent(&self.media)
            || sent(&self.run_tables)
            || sent(&self.table_page)
            || sent(&self.sql)
            || self.sides.is_loading()
            || self.evals.is_loading()
            || self.files.is_loading()
    }

    pub fn projects(&self) -> Option<&ProjectList> {
        self.projects.value().map(|p| &**p)
    }
    pub fn runs(&self) -> Option<&Arc<RunsTable>> {
        self.runs.value()
    }
    /// Changes whenever the table does.
    pub fn runs_version(&self) -> u64 {
        self.runs.version()
    }
    pub fn detail(&self) -> Option<&Arc<RunDetail>> {
        self.run.value()
    }
    pub fn detail_version(&self) -> u64 {
        self.run.version()
    }
    /// Snapshot on screen.
    pub fn snapshot(&self, scene: &Scene) -> Option<i64> {
        scene.snap.or(self.head)
    }
    /// The part of the step axis the plots of Screen 2 or 4 show.
    pub fn viewport(&mut self, scene: &Scene) -> Option<Viewport> {
        match scene.screen {
            Screen::Run => Some(scene.viewport(self.run.value()?)),
            Screen::Compare => {
                let v = self.versus()?;
                Some(scene.compare.viewport(&Axis::new(scene.compare.align, &v.runs)))
            }
            _ => None,
        }
    }
    /// Whether everything that Screen 2 or 4 draws is here and nothing more is on its way.
    pub fn is_settled(&self, scene: &Scene) -> bool {
        if scene.screen == Screen::Compare {
            return self.sides.is_complete() && !self.is_loading();
        }
        if scene.screen == Screen::Evals {
            return self.evals.is_complete(&scene.evals.runs) && !self.is_loading();
        }
        let layers = scene.group.is_none() || !scene.heatmap || self.grid.have.is_some();
        self.run.have.is_some() && self.bands.have.is_some() && self.hits_loaded() && layers && !self.is_loading()
    }
    pub fn panels(&self) -> Arc<Vec<Panel>> {
        self.panels.clone()
    }
    pub fn hits(&self) -> &[Hit] {
        self.hits.value().map_or(&[], |h| h)
    }
    pub fn hits_version(&self) -> u64 {
        self.hits.version()
    }
    pub fn hits_loaded(&self) -> bool {
        self.hits.have.is_some()
    }
    /// The checks of the run and snapshot on screen, or why there are none.
    pub fn health(&self) -> Result<Option<&Arc<Health>>, &Failure> {
        match &self.health.failed {
            Some((_, f, _)) => Err(f),
            None => Ok(self.health.value()),
        }
    }
    /// Tail of console log lines for the open run, or why loading failed.
    pub fn logs(&self) -> Result<Option<&Arc<trk_core::console::ConsoleLogPage>>, &Failure> {
        match &self.logs.failed {
            Some((_, f, _)) => Err(f),
            None => Ok(self.logs.value()),
        }
    }
    /// Project artifacts summary list, or why loading failed.
    pub fn artifacts(&self) -> Result<Option<&Arc<Vec<trk_core::artifact::ArtifactSummary>>>, &Failure> {
        match &self.artifacts.failed {
            Some((_, f, _)) => Err(f),
            None => Ok(self.artifacts.value()),
        }
    }
    /// Media assets, run files, and artifact entries for the open run.
    pub fn media(&self) -> Result<Option<&Arc<trk_core::artifact::RunMediaList>>, &Failure> {
        match &self.media.failed {
            Some((_, f, _)) => Err(f),
            None => Ok(self.media.value()),
        }
    }
    /// Queryable tables (`rollouts` and custom tables) logged on the open run.
    pub fn run_tables(&self) -> Result<Option<&Arc<Vec<trk_core::api::RunTableInfo>>>, &Failure> {
        match &self.run_tables.failed {
            Some((_, f, _)) => Err(f),
            None => Ok(self.run_tables.value()),
        }
    }
    /// Current paginated/sorted page of rows for the Table Inspector drawer.
    pub fn table_page(&self) -> Result<Option<&Arc<trk_viz_data::TablePage>>, &Failure> {
        match &self.table_page.failed {
            Some((_, f, _)) => Err(f),
            None => Ok(self.table_page.value()),
        }
    }
    /// Current paginated/sorted page of rows matching `table`, returning `Ok(None)` while a
    /// newly selected table is still loading so stale rows/headers from another table are never shown.
    pub fn table_page_for(&self, table: &str) -> Result<Option<&Arc<trk_viz_data::TablePage>>, &Failure> {
        if let Some((k, f, _)) = &self.table_page.failed
            && k.group.as_deref() == Some(table)
        {
            return Err(f);
        }
        Ok(self.table_page.have.as_ref().filter(|h| h.key.group.as_deref() == Some(table)).map(|h| &h.value))
    }
    /// The answer to the drawer's last query, or why there is none. `None` before the first one.
    pub fn sql(&self) -> Option<Result<(&Arc<Rows>, &Meta), &Failure>> {
        if let Some((_, f, _)) = &self.sql.failed {
            return Some(Err(f));
        }
        self.sql.have.as_ref().map(|h| Ok((&h.value, &h.meta)))
    }
    pub fn sql_version(&self) -> u64 {
        self.sql.version()
    }
    /// A query is on its way.
    pub fn sql_running(&self) -> bool {
        self.sql.sent.is_some()
    }
    /// Every anomaly in view, newest first.
    pub fn rows(&mut self) -> Arc<Vec<anomaly::Row>> {
        let (Some(d), Some(h)) = (self.run.value(), self.hits.value()) else { return Arc::default() };
        let inputs = [self.run.version(), self.hits.version()];
        self.derived.rows.get(0, &inputs, || Arc::new(anomaly::rows(d, h)))
    }

    /// The finest curve that covers `v`, and the whole run's as a stand-in while it loads.
    pub fn strip(&mut self, metric: i32, v: Viewport) -> Option<Arc<Strip>> {
        let whole = self.strip_of(metric, false)?;
        match self.strip_of(metric, true) {
            Some(fine) if fine.width < whole.width && fine.covers(v, &whole) => Some(fine),
            _ => Some(whole),
        }
    }
    /// Whether two parts may be shown together: neither a change of view nor a restart lies between.
    fn one_history(&self, a: &Key, b: &Key) -> bool {
        a.view == b.view && (a.snapshot < self.restarted) == (b.snapshot < self.restarted)
    }
    fn strip_of(&mut self, metric: i32, window: bool) -> Option<Arc<Strip>> {
        let slot = if window { &self.window } else { &self.bands };
        let bands = slot.have.as_ref()?;
        if window && self.bands.have.as_ref().is_some_and(|b| !self.one_history(&b.key, &bands.key)) {
            return None;
        }
        let d = self.run.value()?;
        let hits: &[Hit] = self.hits.value().map_or(&[], |h| h);
        let inputs = [bands.version, self.hits.version(), self.run.version()];
        let make = || Arc::new(Strip::build(&bands.value, metric, hits, |a| anomaly::abandoned_from(d, a)));
        Some(self.derived.strips.get((metric as u64) << 1 | u64::from(window), &inputs, make))
    }

    /// Every rank's line, once loaded for a window that covers `v`.
    pub fn rank_lines(&mut self, metric: i32, v: Viewport) -> Option<Arc<RankLines>> {
        let r = self.ranks.have.as_ref()?;
        let [a, b] = r.key.range?;
        // Until the new window arrives the old one still shows most of the view.
        if v.end <= a as f64 || v.start >= b as f64 || !self.one_history(&self.bands.have.as_ref()?.key, &r.key) {
            return None;
        }
        let d = self.run.value()?;
        let hits: &[Hit] = self.hits.value().map_or(&[], |h| h);
        let inputs = [r.version, self.hits.version(), self.run.version()];
        let make = || Arc::new(RankLines::build(&r.value, metric, hits, |a| anomaly::abandoned_from(d, a)));
        Some(self.derived.ranks.get(metric as u64, &inputs, make))
    }

    /// The same lines, thinned out for a plot `pixels` wide.
    pub fn rank_drawing(&mut self, metric: i32, v: Viewport, pixels: f64) -> Option<Arc<Drawing>> {
        let lines = self.rank_lines(metric, v)?;
        let grain = lines.grain(v, pixels);
        let inputs = [self.ranks.version(), self.hits.version(), self.run.version(), grain as u64];
        Some(self.derived.drawings.get(metric as u64, &inputs, || Arc::new(lines.draw(grain))))
    }

    /// The finest layer grid that covers `v`, with its version. `None` until the group has one.
    pub fn grid(&self, scene: &Scene, v: Viewport) -> Option<(Arc<LayerGrid>, u64)> {
        let whole = self.grid.have.as_ref()?;
        let fits = |g: &&Loaded<LayerGrid>| {
            let [a, b] = g.key.range.unwrap_or([0, 0]);
            let same = g.key.group == whole.key.group
                && self.one_history(&g.key, &whole.key)
                && g.value.width < whole.value.width;
            let end = v.end.min((whole.value.first + whole.value.width * whole.value.columns as i64) as f64);
            same && a as f64 <= v.start && b as f64 >= end.floor()
        };
        let best = self.grid_window.have.as_ref().filter(fits).unwrap_or(whole);
        // A group that was just picked is still loading; its rows would carry the wrong name.
        (best.key.group == scene.group).then(|| (best.value.clone(), best.version))
    }

    /// Color scale of the layer grid: the whole run's, so colors hold still while panning.
    pub fn grid_range(&mut self) -> Option<(f64, f64)> {
        let g = self.grid.have.as_ref()?;
        self.derived.range.get(0, &[g.version], || crate::heat::extent(&g.value))
    }

    /// Where one layer of the grid shown leaves the others behind.
    pub fn grid_peak(&mut self, scene: &Scene, v: Viewport) -> Option<Peak> {
        let (g, version) = self.grid(scene, v)?;
        let peaks = self.derived.peaks.get(0, &[version], || Arc::new(crate::heat::peaks(&g)));
        crate::heat::strongest(&g, &peaks, v)
    }

    pub fn matrix(&mut self) -> Option<Arc<Matrix>> {
        let r = self.routing.have.as_ref()?;
        Some(self.derived.matrix.get(0, &[r.version], || Arc::new(Matrix::build(&r.value))))
    }
    pub fn matrix_version(&self) -> u64 {
        self.routing.version()
    }
    /// Placement epochs of the whole run.
    pub fn epochs(&mut self) -> Arc<Vec<Epoch>> {
        let (Some(d), Some(r)) = (self.run.value(), self.epochs.value()) else { return Arc::default() };
        let inputs = [self.epochs.version(), self.run.version()];
        self.derived.epochs.get(0, &inputs, || Arc::new(moe::epochs(&r.placements, d)))
    }
    pub fn drop_fraction(&self, d: &RunDetail, window: [i64; 2]) -> Option<f64> {
        moe::window_mean(self.bands.value()?, drop_metric(d)?, window)
    }
}

/// How old the record of a run on screen may get.
fn patience(d: &RunDetail) -> f64 {
    if d.run.state == RunState::Running { HEARTBEAT } else { IDLE }
}

/// `moe/drop_fraction`, shown above the routing matrix.
pub fn drop_metric(d: &RunDetail) -> Option<i32> {
    d.metrics.iter().find(|m| m.name == "moe/drop_fraction").map(|m| m.id.0)
}

/// The group of per-layer expert counts, and its first metric.
pub fn counts_group(d: &RunDetail) -> Option<(String, i32)> {
    let routes = |m: &MetricInfo| match m.counts {
        Some(kind) => kind == CountKind::Routing,
        // An older server does not say, but the name may.
        None => m.kind == MetricKind::FixedCounts && m.name.contains("expert"),
    };
    let is_counts = |id: trk_core::MetricId| d.metrics.iter().any(|m| m.id == id && routes(m));
    d.groups.iter().find(|g| g.metrics.first().is_some_and(|m| is_counts(*m))).map(|g| (g.key.clone(), g.metrics[0].0))
}

/// The window to load for `v`: the one at hand if it covers the view finely enough, else one that
/// leaves half a screen on either side for panning.
fn window(v: Viewport, full: Viewport, held: Option<(Option<[i64; 2]>, i64)>) -> [i64; 2] {
    if let Some((Some([a, b]), width)) = held {
        let covers = a as f64 <= v.start.max(full.start) && b as f64 >= v.end.min(full.end);
        if covers && (width == 1 || width as f64 <= v.span() / 512.0) {
            return [a, b];
        }
    }
    v.steps(0.5, full)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::link::Link;
    use std::{
        sync::OnceLock,
        time::{Duration, Instant},
    };
    use trk_core::api::PatchRun;
    use trk_store::{Mode, Store, StoreConfig, seed};

    const HERO: &str = "screen=run&run=marin-535b-hero";

    #[test]
    fn routing_opens_on_what_counts_experts() {
        let mut d = crate::panels::tests::detail(&["act/layer_0/expert_counts", "moe/layer_0/slot_counts"]);
        let picked = |d: &RunDetail| counts_group(d).map(|(_, first)| first);
        assert_eq!(picked(&d), Some(1), "all a name can tell");
        for (m, kind) in d.metrics.iter_mut().zip([CountKind::Histogram, CountKind::Routing]) {
            m.counts = Some(kind);
        }
        assert_eq!(picked(&d), Some(2));
        d.metrics.pop();
        assert_eq!(picked(&d), None);
    }

    #[test]
    fn a_slot_waits_for_the_view_to_settle_and_ignores_old_answers() {
        let key = |r: i64| Key { range: Some([r, r + 1]), ..Key::default() };
        let mut s: Slot<i32> = Slot::default();
        let mut wake = f64::INFINITY;
        // Dragging: a new range on every frame never asks.
        for f in 0..10 {
            assert!(!s.due(&key(f), Pace::Settle, f as f64 * 0.016, &mut wake));
        }
        assert!(wake <= SETTLE);
        assert!(!s.due(&key(9), Pace::Settle, 0.144 + 0.030, &mut wake));
        assert!(s.due(&key(9), Pace::Settle, 0.144 + 0.041, &mut wake));
        s.send(1, key(9), 0.2);
        assert!(!s.due(&key(9), Pace::Settle, 9.0, &mut wake), "already on its way");
        // The view moves on; the late answer to the first question is dropped.
        s.send(2, key(20), 0.3);
        s.receive(1, Meta::default(), Ok(1), 0.4);
        s.receive(2, Meta::default(), Ok(2), 0.5);
        assert!(!s.due(&key(20), Pace::Now, 1.0, &mut wake));
        assert_eq!((s.value().map(|v| **v), s.version()), (Some(2), 2));

        // Throttled: at most one question per interval while brushing.
        s.send(3, key(30), 2.0);
        assert!(!s.due(&key(31), Pace::Throttle, 2.05, &mut wake) && s.due(&key(32), Pace::Throttle, 2.061, &mut wake));

        // Failures keep what is shown. Temporary ones are tried again after a while.
        let busy = Failure { status: 503, message: String::new() };
        s.receive(3, Meta::default(), Err(busy), 3.0);
        assert!(!s.due(&key(30), Pace::Now, 5.9, &mut wake) && s.due(&key(30), Pace::Now, 6.0, &mut wake));
        assert_eq!(s.value().map(|v| **v), Some(2));
        s.send(4, key(30), 6.0);
        s.receive(4, Meta::default(), Err(Failure { status: 400, message: String::new() }), 6.1);
        assert!(!s.due(&key(30), Pace::Now, 1e6, &mut wake), "a bad request stays bad");
    }

    #[test]
    fn an_answer_counts_only_for_what_is_wanted_when_it_arrives() {
        let view = |view| Key { view, ..Key::default() };
        let (a, b) = (view(ViewName::Lineage), view(ViewName::Execution));
        let busy = || Failure { status: 503, message: String::new() };
        let mut wake = f64::INFINITY;
        let held = |s: &Slot<i32>| (s.value().map(|v| **v), s.failed.is_some());
        for pace in [Pace::Now, Pace::Settle, Pace::Throttle] {
            for answer in [Ok(2), Err(busy())] {
                let mut s: Slot<i32> = Slot::default();
                s.send(1, a.clone(), 0.0);
                s.receive(1, Meta::default(), Ok(1), 0.1);
                assert!(!s.due(&a, pace, 0.1, &mut wake));
                // Away and back before the answer: what was there is still right, and needs no retry.
                s.send(2, b.clone(), 1.0);
                s.receive(2, Meta::default(), answer, 1.1);
                assert!(!s.due(&a, pace, 1.1, &mut wake), "no reason to ask again");
                assert_eq!(held(&s), (Some(1), false));
            }
        }
        // Nothing at hand either: an answer to another question is not one to this.
        let mut s: Slot<i32> = Slot::default();
        for answer in [Ok(2), Err(busy())] {
            s.send(1, b.clone(), 1.0);
            s.receive(1, Meta::default(), answer, 1.1);
            assert!(s.due(&a, Pace::Now, 1.1, &mut wake));
            assert_eq!(held(&s), (None, false));
        }
        s.send(2, a.clone(), 2.0);
        s.receive(2, Meta::default(), Err(busy()), 2.1);
        assert!(!s.due(&a, Pace::Now, 2.2, &mut wake));
        assert_eq!(held(&s), (None, true));
    }

    #[test]
    fn a_moving_window_shows_where_it_just_was() {
        let key = |r: i64| Key { range: Some([r, r + 1]), ..Key::default() };
        let mut wake = f64::INFINITY;
        for pace in [Pace::Settle, Pace::Throttle] {
            let mut s: Slot<i32> = Slot::default();
            s.send(1, key(1), 0.0);
            s.receive(1, Meta::default(), Ok(1), 0.05);
            s.due(&key(2), pace, 0.05, &mut wake);
            assert_eq!(s.value().map(|v| **v), Some(1), "better than nothing until the next one");
            // Where the window is now is at hand, so an answer for where it was says nothing new.
            s.send(2, key(3), 1.0);
            s.receive(2, Meta::default(), Ok(3), 1.05);
            s.due(&key(1), pace, 1.05, &mut wake);
            assert_eq!(s.value().map(|v| **v), Some(1));
        }
    }

    #[test]
    fn a_throttle_counts_from_the_last_question_and_not_its_answer() {
        let key = |r: i64| Key { range: Some([r, r + 1]), ..Key::default() };
        let mut s: Slot<i32> = Slot::default();
        let mut wake = f64::INFINITY;
        assert!(s.due(&key(1), Pace::Throttle, 1.0, &mut wake));
        s.send(1, key(1), 1.0);
        s.receive(1, Meta::default(), Ok(1), 1.001);
        assert!(!s.due(&key(2), Pace::Throttle, 1.016, &mut wake));
        assert!((wake - 0.044).abs() < 1e-9, "{wake}");
        assert!(s.due(&key(3), Pace::Throttle, 1.061, &mut wake));
    }

    #[test]
    fn panning_inside_the_loaded_window_asks_for_nothing() {
        let full = Viewport::full(393_216);
        let v = Viewport::new(100_000.0, 104_000.0);
        let w = window(v, full, None);
        assert_eq!(w, [98_000, 106_000]);
        let held = Some((Some(w), 4));
        assert_eq!(window(v.pan(1_500.0, full), full, held), w);
        assert_ne!(window(v.pan(2_500.0, full), full, held), w, "past the edge");
        assert_ne!(window(v.zoom(102_000.0, 0.2, full), full, held), w, "too coarse");
        assert_eq!(window(v.zoom(102_000.0, 0.01, full), full, Some((Some(w), 1))), w, "single steps cannot be finer");
    }

    #[test]
    fn a_memo_recomputes_only_when_an_input_changes() {
        let mut m: Memo<i32> = Memo::default();
        assert_eq!(m.get(1, &[1, 1], || 10), 10);
        assert_eq!(m.get(2, &[1, 1], || 20), 20);
        assert_eq!(m.get(1, &[1, 1], || panic!("cached")), 10);
        assert_eq!(m.get(1, &[1, 2], || 11), 11);
        assert_eq!((m.0.len(), m.get(2, &[1, 1], || panic!("cached"))), (2, 20));
    }

    /// One seeded directory for the tests below, which only read it.
    pub(super) fn seeded() -> &'static std::path::Path {
        static DIR: OnceLock<tempfile::TempDir> = OnceLock::new();
        let dir = DIR.get_or_init(|| {
            let dir = tempfile::tempdir().unwrap();
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.unwrap();
                let cfg = seed::SeedConfig { runs: 50, steps: 65_536 };
                seed::marin(&store, cfg).await.unwrap();
                store.close().await.unwrap();
            });
            dir
        });
        dir.path()
    }

    /// Runs the session like a UI would until `done`.
    pub(super) fn drive(
        s: &mut Session,
        scene: &mut Scene,
        start: Instant,
        mut done: impl FnMut(&mut Session, &Scene) -> bool,
    ) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            s.update(scene, start.elapsed().as_secs_f64());
            assert_eq!(s.problem(0.0), None);
            if !s.is_loading() && done(s, scene) {
                return;
            }
            assert!(Instant::now() < deadline, "nothing happened");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    #[test]
    fn the_table_opens_first_with_the_favorite_run_ready() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::default();
        let start = Instant::now();
        drive(&mut s, &mut scene, start, |s, _| s.detail().is_some());
        assert_eq!((scene.screen, scene.project.as_deref()), (Screen::Runs, Some("east")));
        assert_eq!(scene.run.as_deref(), Some(FAVORITE_RUN));
        assert_eq!(s.runs().unwrap().len(), 56);
        // A column the table does not have yet is fetched because the filter names it.
        scene.filter = "train/loss:min > 0".into();
        drive(&mut s, &mut scene, start, |s, _| {
            s.runs()
                .unwrap()
                .find(FAVORITE_RUN)
                .is_some_and(|r| s.runs().unwrap().number("train/loss:min", r).is_some())
        });
    }

    #[test]
    fn a_run_opens_with_everything_a_screen_needs_and_never_blanks() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse(HERO));
        let start = Instant::now();
        drive(&mut s, &mut scene, start, |s, scene| {
            s.detail().is_some_and(|d| s.grid(scene, scene.viewport(d)).is_some())
        });
        let d = s.detail().unwrap().clone();
        let names: Vec<String> = s.panels().iter().map(|p| p.name.clone()).collect();
        assert_eq!(names[..2], ["train/loss", "train/grad_norm"]);
        assert_eq!((names.len(), s.hits().len()), (6, 17));
        assert_eq!((scene.group.as_deref(), scene.layer), (Some("grad/norm/stacked_blocks.N.attn.w_o"), Some(31)));
        let whole = scene.viewport(&d);
        for p in s.panels().iter() {
            assert!(!s.strip(p.metric, whole).unwrap().rows.is_empty(), "{}", p.name);
        }

        // Zooming draws the coarse curve at once and a finer one later.
        let row = s.rows().iter().find(|r| r.metric == "train/grad_norm" && !r.hit.is_nan).cloned().unwrap();
        scene.jump(&row, &d);
        let v = scene.viewport(&d);
        let coarse = s.strip(row.hit.metric, v).unwrap().width;
        assert!(coarse > 1);
        s.update(&mut scene, start.elapsed().as_secs_f64());
        assert!(s.strip(row.hit.metric, v).is_some() && s.grid(&scene, v).is_some(), "still drawn while loading");
        drive(&mut s, &mut scene, start, |s, _| s.rank_lines(2, v).is_some() && s.strip(2, v).unwrap().width == 1);
        let lines = s.rank_lines(row.hit.metric, v).unwrap();
        assert_eq!(lines.outliers(v, scene.writer)[0], row.hit.writer);
        assert_eq!(lines.at(row.hit.writer, row.hit.step as f64).unwrap().0, row.hit.value, "the exact logged value");
        assert_eq!(s.grid(&scene, v).unwrap().0.width, 1);
        assert!(!s.strip(row.hit.metric, v).unwrap().ghosts.is_empty(), "the rewound attempt shows");

        // Leaving the window falls back to the whole run's curve.
        scene.reset_zoom();
        assert_eq!(s.strip(1, scene.viewport(&d)).unwrap().width, coarse);

        // Another run starts from nothing instead of showing these curves.
        scene.open_run("marin-535b-v2-parent");
        s.update(&mut scene, start.elapsed().as_secs_f64());
        assert!(s.detail().is_none() && s.strip(1, whole).is_none() && s.hits().is_empty());
        drive(&mut s, &mut scene, start, |s, _| s.strip(1, whole).is_some());
        assert_eq!(s.detail().unwrap().run.name, "marin-535b-v2-parent");
    }

    #[test]
    fn the_routing_screen_sums_the_brushed_window() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("screen=routing&run=marin-535b-hero"));
        let start = Instant::now();
        drive(&mut s, &mut scene, start, |s, _| s.matrix().is_some() && !s.epochs().is_empty());
        let m = s.matrix().unwrap();
        assert_eq!((m.layers.len(), m.experts, m.kpi.dead), (48, 384, 4));
        let (row, expert, ratio) = m.kpi.hot.unwrap();
        assert_eq!((m.layers[row], expert), (19, 214));
        assert!((ratio - 4.81).abs() < 0.1, "{ratio}");
        assert_eq!(s.epochs().len(), 2, "one change of placement");
        let d = s.detail().unwrap().clone();
        assert!(s.drop_fraction(&d, scene.window(&d)).is_some_and(|v| v > 0.0 && v < 0.2));
        let before = m.kpi.observed_steps;
        scene.set_window(0.0, 1e9, &d);
        s.update(&mut scene, start.elapsed().as_secs_f64());
        assert!(s.matrix().is_some(), "the old matrix stays until the new one arrives");
        drive(&mut s, &mut scene, start, |s, _| s.matrix().unwrap().kpi.observed_steps > before * 2);
    }

    #[test]
    fn a_missing_run_is_reported_and_not_retried() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("screen=run&run=nope"));
        let start = Instant::now();
        while s.run_failure().is_none() {
            s.update(&mut scene, start.elapsed().as_secs_f64());
            assert!(start.elapsed().as_secs() < 60);
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(s.problem(0.0).unwrap().retry_in, None);
        assert_eq!(s.run_failure().unwrap().status, 404);
    }

    /// A server with a run that keeps growing.
    #[test]
    fn a_live_run_grows_through_small_updates() {
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Runtime::new().unwrap();
        let running = rt.block_on(async {
            let cfg = StoreConfig::new(Mode::File, dir.path());
            let options = trk_server::Options { listen: ([127, 0, 0, 1], 0).into(), ..trk_server::Options::default() };
            trk_server::start(cfg, options).await.unwrap()
        });
        let store = running.store.clone();
        let (project, run, attempt, writer) = rt.block_on(async {
            use trk_core::{AttemptSpec, WriterSpec, api::CreateRun};
            let project = store.runs.ensure_project("lab", "live").await.unwrap().id;
            let run =
                store.create_run(project, CreateRun { name: "tail".into(), ..CreateRun::default() }).await.unwrap();
            let run = trk_core::RunId(run.run_id);
            let state = PatchRun { state: Some(RunState::Running), ..PatchRun::default() };
            store.patch_run(run, state, None).await.unwrap();
            let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
            let writer = WriterSpec { label: "r00".into(), rank: Some(0), ..WriterSpec::default() };
            let writer = store.runs.register_writer(run, &writer).await.unwrap().id.0;
            (project, run, attempt, writer)
        });
        let log = |from: i64, to: i64| {
            let steps: Vec<i64> = (from..to).collect();
            let values: Vec<f64> = steps.iter().map(|s| 1.0 / (s + 1) as f64).collect();
            let series = serde_json::json!([{"metric": "loss", "steps": steps, "values": values}]);
            let body = serde_json::json!({"attempt": attempt, "writer": writer, "seq": from, "series": series});
            let body = serde_json::from_value(body).unwrap();
            rt.block_on(store.append_json(project, run, body)).unwrap();
        };
        log(0, 5000);

        let mut s = Session::new(Client::http(&format!("http://{}", running.addr), None, || ()));
        let mut scene = Scene::open(Link::parse("screen=run&run=tail"));
        let start = Instant::now();
        let v = Viewport::full(1_000_000);
        drive(&mut s, &mut scene, start, |s, _| s.strip(1, v).is_some());
        let last = |s: &mut Session| s.strip(1, v).unwrap().rows.last().unwrap().bucket;
        let (before, snapshot) = (last(&mut s), s.snapshot(&scene).unwrap());
        assert!(before >= 4992, "{before}");
        // The clock runs ahead so the test need not wait for polls. The jump makes a full refresh due, which
        // comes first: whichever of it and the small update wins would show the new steps.
        let mut now = 100.0;
        // The first look finds it due, and the second asks.
        s.update(&mut scene, now);
        s.update(&mut scene, now);
        while s.is_loading() {
            std::thread::sleep(Duration::from_millis(5));
            s.update(&mut scene, now);
            assert!(start.elapsed().as_secs() < 60, "the run was never refreshed");
        }
        log(5000, 5050);
        while last(&mut s) <= before {
            s.update(&mut scene, now);
            now += 0.05;
            std::thread::sleep(Duration::from_millis(5));
            assert!(start.elapsed().as_secs() < 60, "no update arrived");
        }
        assert!(s.snapshot(&scene).unwrap() > snapshot);
        assert!(s.delta_bytes.unwrap() < 4_000, "{:?} bytes for 50 steps", s.delta_bytes);
        let merged = s.strip(1, v).unwrap();
        assert_eq!(merged.rows.iter().map(|r| r.count).sum::<i64>(), 5050, "nothing lost or counted twice");
        // The axis has grown with it; the run's own record catches up a little later.
        let shown = crate::scene::last_step(s.detail().unwrap());
        assert!((5040..=5049).contains(&shown), "{shown}");
        while s.detail().unwrap().run.last_step != Some(5049) {
            s.update(&mut scene, now);
            now += 0.05;
            std::thread::sleep(Duration::from_millis(5));
            assert!(start.elapsed().as_secs() < 60, "the run was never refreshed");
        }

        // The table of runs follows too while it is on screen.
        scene.screen = Screen::Runs;
        let step = |s: &Session| s.runs().and_then(|t| t.number("step", 0));
        while step(&s) != Some(5049.0) {
            s.update(&mut scene, now);
            now += 0.016;
            std::thread::sleep(Duration::from_millis(1));
            assert!(start.elapsed().as_secs() < 60, "the table was never refreshed: {:?}", step(&s));
        }
        scene.screen = Screen::Run;

        // Pinned: nothing moves any more.
        scene.snap = s.snapshot(&scene);
        log(5050, 5100);
        for _ in 0..40 {
            s.update(&mut scene, now);
            now += 0.5;
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(s.strip(1, v).unwrap().rows.iter().map(|r| r.count).sum::<i64>(), 5050);
        drop(s);
        // The directory is not free while somebody else has the store.
        drop(store);
        rt.block_on(running.stop()).unwrap();
    }

    #[test]
    fn heartbeat_refresh_sends_run_request_in_same_update() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("screen=run&run=marin-535b-hero"));
        let start = Instant::now();
        drive(&mut s, &mut scene, start, |s, sc| s.is_settled(sc) && s.health().unwrap().is_some());
        assert!(!s.is_loading(), "settled before heartbeat jump");
        // Advance past HEARTBEAT on a running run: the same update() must dispatch Part::Run immediately.
        s.update(&mut scene, HEARTBEAT + 10.0);
        assert!(s.is_loading(), "follow() heartbeat bump must dispatch Part::Run in the same update()");
    }
}
