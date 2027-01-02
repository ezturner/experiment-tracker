//! Application state, `Session` / `Scene` frame driver, derived immutable view snapshots, and key routing.

use crate::chart;
use rune::{Key, KeyEvent, Pixels, TextEdit, Tx, WakeKey, Waker};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use trk_core::api::{Health, RunDetail, RunSteps, SQL_PRESETS, ViewName};
use trk_core::rollout::{Episode, Healthy, RolloutPage};
use trk_core::table::{Cell, cell, tsv};
use trk_core::trace::{Flame, TraceSummary};
use trk_viz_data::{Client, Filter, RunsTable, Sort};
use trk_viz_scene::{
    Link, Scene, Session, Viewport, anomaly,
    compare::{self, Axis, Delta, MOST},
    evals::EvalMatrix,
    fleet::{self, FleetSummary},
    format, heat, ledger,
    link::{Colormap, Compute, Screen},
    moe,
    panels::{Panel, Strip, YRange},
    rollouts,
    router::{Load, Router},
    scene::FAVORITE_RUN,
    session::{Problem, Tag, Versus, counts_group},
    traces, tree,
};
use web_time::{Instant, SystemTime, UNIX_EPOCH};

/// Keyed wake slot for `Session::update` timers (debounce, live polling, heartbeat refresh).
const SESSION_WAKE: WakeKey = WakeKey::new(1);

/// How the app connects to a trk data source.
#[derive(Clone, Debug)]
pub enum DataSource {
    Http { server: String, token: Option<String> },
    Dir(PathBuf),
}

/// Launch configuration built from CLI arguments and environment variables.
#[derive(Clone, Debug)]
pub struct LaunchConfig {
    pub source: DataSource,
    pub link: Link,
}

impl LaunchConfig {
    pub fn build_client(&self, waker: Arc<OnceLock<Waker>>) -> Result<Client<Tag>, String> {
        let wake = move || {
            if let Some(f) = waker.get() {
                f();
            }
        };
        match &self.source {
            DataSource::Dir(path) => {
                Client::open(path, wake).map_err(|e| format!("cannot open {}: {e}", path.display()))
            }
            DataSource::Http { server, token } => Ok(Client::http(server.trim_end_matches('/'), token.clone(), wake)),
        }
    }

    pub fn is_direct(&self) -> bool {
        matches!(self.source, DataSource::Dir(_))
    }

    pub fn label(&self) -> String {
        match &self.source {
            DataSource::Dir(p) => format!("dir:{}", p.display()),
            DataSource::Http { server, .. } => server.clone(),
        }
    }
}

/// One overview panel's pre-computed immutable snapshot for Screen 2.
#[derive(Clone, Debug)]
pub struct PanelSnapshot {
    pub panel: Panel,
    pub strip: Option<Arc<Strip>>,
    pub yrange: YRange,
    pub latest_val: Option<f64>,
    pub latest_step: Option<i64>,
    pub spike_count: usize,
    pub nan_count: usize,
}

/// One comparison panel's pre-computed immutable snapshot for Screen 4.
#[derive(Clone, Debug)]
pub struct ComparePanelSnapshot {
    pub panel: compare::Panel,
    pub strips: Vec<Option<Arc<Strip>>>,
    pub yrange: YRange,
    pub delta: Option<Arc<Delta>>,
    pub divergence: Option<i64>,
    pub latest_values: Vec<Option<f64>>,
    /// A and B at the last sample in view that they share. Their `latest_values` are of it too.
    pub latest: Option<compare::Aligned>,
}

#[derive(Default)]
pub struct DerivedRuns {
    pub table: Option<Arc<RunsTable>>,
    pub shown: Vec<u32>,
    pub fleet_summary: FleetSummary,
    pub filter_us: f64,
    pub filter_error: Option<String>,
    pub projects: Vec<String>,
    pub mode: String,
    order_key: Option<(u64, String)>,
    order: Vec<u32>,
}

pub struct DerivedRun {
    pub detail: Option<Arc<RunDetail>>,
    pub full: Viewport,
    pub viewport: Viewport,
    pub panels: Vec<PanelSnapshot>,
    pub tree_rows: Vec<tree::Row>,
    pub heatmap_pixels: Pixels,
    pub heatmap_dims: (usize, usize),
    pub heatmap_range: Option<(f64, f64)>,
    pub heatmap_peak: Option<heat::Peak>,
    pub heatmap_layers: Vec<i32>,
    pub ramp_pixels: Pixels,
    pub ledger: Option<ledger::Ledger>,
    pub health: Option<Arc<Health>>,
    pub hits_counts: (usize, usize, usize),
    pub epochs: Arc<Vec<moe::Epoch>>,
    last_heat_key: Option<(u64, String, Colormap, u64, u64)>,
    last_ramp_map: Option<Colormap>,
}

impl Default for DerivedRun {
    fn default() -> Self {
        Self {
            detail: None,
            full: Viewport::full(0),
            viewport: Viewport::full(0),
            panels: Vec::new(),
            tree_rows: Vec::new(),
            heatmap_pixels: Pixels::new(),
            heatmap_dims: (0, 0),
            heatmap_range: None,
            heatmap_peak: None,
            heatmap_layers: Vec::new(),
            ramp_pixels: Pixels::new(),
            ledger: None,
            health: None,
            hits_counts: (0, 0, 0),
            epochs: Arc::default(),
            last_heat_key: None,
            last_ramp_map: None,
        }
    }
}

pub struct DerivedRouting {
    pub matrix: Option<Arc<moe::Matrix>>,
    pub matrix_pixels: Pixels,
    pub matrix_dims: (usize, usize),
    pub ramp_pixels: Pixels,
    pub drop_fraction: Option<f64>,
    pub window: [i64; 2],
    pub anomaly_rows: Arc<Vec<anomaly::Row>>,
    pub filtered_anomalies: Vec<usize>,
    pub has_counts_group: bool,
    last_matrix_key: Option<(u64, Colormap)>,
}

impl Default for DerivedRouting {
    fn default() -> Self {
        Self {
            matrix: None,
            matrix_pixels: Pixels::new(),
            matrix_dims: (0, 0),
            ramp_pixels: Pixels::new(),
            drop_fraction: None,
            window: [0, 1],
            anomaly_rows: Arc::default(),
            filtered_anomalies: Vec::new(),
            has_counts_group: false,
            last_matrix_key: None,
        }
    }
}

pub struct DerivedCompare {
    pub versus: Option<Arc<Versus>>,
    pub axis: Option<Axis>,
    pub viewport: Viewport,
    pub panels: Vec<ComparePanelSnapshot>,
}

impl Default for DerivedCompare {
    fn default() -> Self {
        Self { versus: None, axis: None, viewport: Viewport::full(0), panels: Vec::new() }
    }
}

#[derive(Default)]
pub struct DerivedTraces {
    pub summary: Option<Arc<TraceSummary>>,
    pub flame: Option<Arc<Flame>>,
    pub diagnosis: Option<traces::Diagnosis>,
    pub blocks: Vec<traces::Block>,
    pub levels: u32,
    pub runs_with_traces: Vec<RunSteps>,
    pub step: Option<i64>,
}

#[derive(Default)]
pub struct DerivedRollouts {
    pub page: Option<Arc<RolloutPage>>,
    pub rows: Arc<Vec<u32>>,
    pub selected_row: Option<usize>,
    pub episode: Option<Arc<Episode>>,
    pub counterpart: Option<Option<Arc<Healthy>>>,
    pub transcript: Option<rollouts::Transcript>,
    pub runs_with_rollouts: Vec<RunSteps>,
    pub step: Option<i64>,
}

#[derive(Default)]
pub struct DerivedSql {
    pub running: bool,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
    pub total_rows: usize,
    pub server_us: Option<u64>,
    pub snapshot: Option<i64>,
    /// Tables of the query that show what there is now, not at the snapshot.
    pub live: String,
    pub error: Option<String>,
    pub tsv: String,
    last_version: u64,
}

#[derive(Default)]
pub struct DerivedStatus {
    pub is_loading: bool,
    pub problem: Option<Problem>,
    pub snapshot: Option<i64>,
    pub server_us: Option<u64>,
    pub delta_bytes: Option<usize>,
    pub routed_text: String,
    pub frame_ms: f64,
    pub live_status: trk_viz_data::LiveStatus,
    pub has_unseen_tail: bool,
}

pub struct DerivedEvals {
    pub matrix: Option<Arc<EvalMatrix>>,
    pub snapshots: Option<Vec<i64>>,
    pub errors: Vec<String>,
    pub focus_axis: Option<Axis>,
    pub focus_viewport: Viewport,
    pub focus_strips: Vec<Option<Arc<Strip>>>,
    pub focus_yrange: YRange,
}

impl Default for DerivedEvals {
    fn default() -> Self {
        Self {
            matrix: None,
            snapshots: None,
            errors: Vec::new(),
            focus_axis: None,
            focus_viewport: Viewport::full(0),
            focus_strips: Vec::new(),
            focus_yrange: YRange { lo: 0.0, hi: 1.0, above: vec![], nonnegative: true },
        }
    }
}

#[derive(Default)]
pub struct Derived {
    pub runs: DerivedRuns,
    pub run: DerivedRun,
    pub routing: DerivedRouting,
    pub compare: DerivedCompare,
    pub traces: DerivedTraces,
    pub rollouts: DerivedRollouts,
    pub evals: DerivedEvals,
    pub sql: DerivedSql,
    pub status: DerivedStatus,
}

/// Top-level Rune application state.
pub struct AppState {
    pub scene: Scene,
    pub session: Session,
    pub router: Router,
    pub waker: Arc<OnceLock<Waker>>,
    pub direct: bool,
    pub source_label: String,
    pub now_s: f64,
    pub now_ms: i64,
    pub filter_edit: TextEdit,
    pub tree_search_edit: TextEdit,
    pub anomaly_filter_edit: TextEdit,
    pub rollout_filter_edit: TextEdit,
    pub sql_edit: TextEdit,
    pub settings_search_edit: TextEdit,
    pub project_menu_open: bool,
    pub state_menu_open: bool,
    pub runs_row: Option<usize>,
    pub rewind_cycle: usize,
    pub toast: Option<(String, f64)>,
    pub derived: Derived,
    last_fingerprint: u64,
    dirty: bool,
}

fn wall_now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

impl AppState {
    pub fn from_config(config: LaunchConfig) -> Result<Self, String> {
        let waker = Arc::new(OnceLock::new());
        let direct = config.is_direct();
        let label = config.label();
        let client = config.build_client(waker.clone())?;
        Ok(Self::from_client(client, config.link, direct, label, waker))
    }

    pub fn from_client(
        client: Client<Tag>,
        link: Link,
        direct: bool,
        source_label: String,
        waker: Arc<OnceLock<Waker>>,
    ) -> Self {
        let mut scene = Scene::open(link);
        // Rune executes decimation, delta, and heatmap kernels on the CPU via `trk-shaders`.
        scene.gpu_available = false;
        let mut router = Router::new(None);
        scene.routed = router.route(scene.chosen_compute(), Load::default(), 0.0);
        let filter_edit = TextEdit::new(&scene.filter);
        let tree_search_edit = TextEdit::new(&scene.tree_search);
        let anomaly_filter_edit = TextEdit::new(&scene.anomaly_filter);
        let rollout_filter_edit = TextEdit::new(&scene.rollouts.filter);
        let sql_edit = TextEdit::new(&scene.sql.text);
        let settings_search_edit = TextEdit::new(&scene.settings_search);
        let mut state = Self {
            scene,
            session: Session::new(client),
            router,
            waker,
            direct,
            source_label,
            now_s: 0.0,
            now_ms: wall_now_ms(),
            filter_edit,
            tree_search_edit,
            anomaly_filter_edit,
            rollout_filter_edit,
            sql_edit,
            settings_search_edit,
            project_menu_open: false,
            state_menu_open: false,
            runs_row: None,
            rewind_cycle: 0,
            toast: None,
            derived: Derived::default(),
            last_fingerprint: 0,
            dirty: true,
        };
        // Prime initial requests synchronously so the first frame already starts loading.
        let _ = state.tick(0.0);
        state
    }

    pub fn mark_dirty(&mut self) {
        self.dirty = true;
    }

    pub fn set_toast(&mut self, msg: impl Into<String>) {
        self.toast = Some((msg.into(), self.now_s + 2.5));
        self.dirty = true;
    }

    /// Shows a metric, or the layers of a group, where they are drawn, or says that they are nowhere.
    pub fn open(&mut self, show: impl FnOnce(&mut Scene, &RunDetail) -> bool) {
        if self.session.detail().cloned().is_some_and(|d| !show(&mut self.scene, &d)) {
            self.set_toast("nothing draws this kind of metric");
        }
        self.mark_dirty();
    }

    /// Syncs `TextEdit` widgets with `Scene` fields when modified programmatically (reset, fleet toggle, presets).
    pub fn sync_filter_edit(&mut self) {
        if self.filter_edit.text != self.scene.filter {
            self.filter_edit = TextEdit::new(&self.scene.filter);
        }
        self.dirty = true;
    }

    pub fn sync_sql_edit(&mut self) {
        if self.sql_edit.text != self.scene.sql.text {
            self.sql_edit = TextEdit::new(&self.scene.sql.text);
        }
        self.dirty = true;
    }

    /// Data directory path when reading a directory directly (`--dir`).
    pub fn data_dir(&self) -> Option<&str> {
        self.direct.then(|| self.source_label.strip_prefix("dir:").unwrap_or(&self.source_label))
    }

    pub fn close_settings(&mut self) {
        self.scene.close_settings();
        self.sync_all_edits();
        self.mark_dirty();
    }

    pub fn toggle_settings(&mut self) {
        self.scene.toggle_settings();
        if self.scene.settings {
            self.project_menu_open = false;
            self.state_menu_open = false;
        }
        self.sync_all_edits();
        self.mark_dirty();
    }

    /// Keeps every `TextEdit` box aligned when `Scene` fields change programmatically (e.g. run/project switch).
    pub fn sync_all_edits(&mut self) {
        if self.filter_edit.text != self.scene.filter {
            self.filter_edit = TextEdit::new(&self.scene.filter);
        }
        if self.tree_search_edit.text != self.scene.tree_search {
            self.tree_search_edit = TextEdit::new(&self.scene.tree_search);
        }
        if self.anomaly_filter_edit.text != self.scene.anomaly_filter {
            self.anomaly_filter_edit = TextEdit::new(&self.scene.anomaly_filter);
        }
        if self.rollout_filter_edit.text != self.scene.rollouts.filter {
            self.rollout_filter_edit = TextEdit::new(&self.scene.rollouts.filter);
        }
        if self.sql_edit.text != self.scene.sql.text {
            self.sql_edit = TextEdit::new(&self.scene.sql.text);
        }
        if self.settings_search_edit.text != self.scene.settings_search {
            self.settings_search_edit = TextEdit::new(&self.scene.settings_search);
        }
    }

    /// Switches to `project` and clears all project-scoped scene, session, derived, and input state.
    pub fn select_project(&mut self, project: String) {
        self.project_menu_open = false;
        self.state_menu_open = false;
        if self.scene.project.as_deref() == Some(project.as_str()) {
            self.mark_dirty();
            return;
        }
        self.scene.select_project(&project);
        self.runs_row = None;
        self.session.forget_project();

        let projects = std::mem::take(&mut self.derived.runs.projects);
        let mode = std::mem::take(&mut self.derived.runs.mode);
        self.derived = Derived::default();
        self.derived.runs.projects = projects;
        self.derived.runs.mode = mode;

        self.sync_all_edits();
        self.mark_dirty();
    }

    /// Switches screens, transferring checked runs into Compare when >= 2 are checked.
    pub fn go(&mut self, screen: Screen) {
        self.scene.go(screen);
        self.sync_all_edits();
        self.project_menu_open = false;
        self.state_menu_open = false;
        if screen == Screen::Compare
            && self.scene.checked.len() >= 2
            && let Some(table) = self.session.runs()
        {
            let named: Vec<(i64, String)> = self
                .scene
                .checked
                .iter()
                .filter_map(|id| {
                    let row = table.id.binary_search(id).ok()?;
                    Some((*id, table.name(row).to_owned()))
                })
                .collect();
            self.scene.compare.take(&named);
            if named.len() > MOST {
                self.set_toast(format!("Comparing first {MOST} of {} checked runs", named.len()));
            }
        }
        self.dirty = true;
    }

    pub fn toggle_fleet(&mut self) {
        self.scene.toggle_fleet();
        self.runs_row = None;
        self.sync_filter_edit();
    }

    pub fn toggle_sql(&mut self) {
        self.scene.sql.open = !self.scene.sql.open;
        if self.scene.sql.open && self.scene.sql.text.trim().is_empty() {
            self.scene.sql.choose(0);
            self.sync_sql_edit();
        }
        self.dirty = true;
    }

    pub fn choose_sql_preset(&mut self, idx: usize) {
        if idx < SQL_PRESETS.len() {
            self.scene.sql.choose(idx);
            self.sync_sql_edit();
        }
    }

    pub fn run_sql(&mut self) {
        self.scene.sql.text = self.sql_edit.text.clone();
        if !self.scene.sql.text.trim().is_empty() {
            self.scene.sql.ask = true;
            self.dirty = true;
        }
    }

    pub fn toggle_checked(&mut self, run_id: i64) {
        if let Some(pos) = self.scene.checked.iter().position(|id| *id == run_id) {
            self.scene.checked.remove(pos);
        } else {
            self.scene.checked.push(run_id);
        }
        self.dirty = true;
    }

    pub fn toggle_section(&mut self, section: tree::Section) {
        if let Some(pos) = self.scene.sections.iter().position(|s| *s == section) {
            self.scene.sections.remove(pos);
        } else {
            self.scene.sections.push(section);
        }
        self.dirty = true;
    }

    /// True once the active screen's backing data has arrived and derived snapshots are built.
    /// Used by `App::settle_ready` in headless `--settle` / `--snap` / `--tree` runs.
    pub fn is_settled(&self) -> bool {
        if self.session.is_loading() {
            return false;
        }
        if self.derived.runs.projects.is_empty() && self.session.problem(self.now_s).is_none() {
            return false;
        }
        let detail_matches =
            self.derived.run.detail.as_ref().is_some_and(|d| self.scene.run.as_deref() == Some(d.run.name.as_str()));
        match self.scene.screen {
            Screen::Runs => self.derived.runs.table.is_some(),
            Screen::Run => {
                self.session.is_settled(&self.scene)
                    && detail_matches
                    && (self.derived.run.health.is_some() || self.session.health().is_err())
                    && (!self.scene.ledger || self.derived.run.ledger.is_some())
            }
            Screen::Routing => {
                detail_matches
                    && self.session.hits_loaded()
                    && (!self.derived.routing.has_counts_group || self.derived.routing.matrix.is_some())
            }
            Screen::Compare => self.session.is_settled(&self.scene) && self.derived.compare.versus.is_some(),
            Screen::Traces => {
                detail_matches
                    && ((self.derived.traces.summary.is_some() && self.derived.traces.flame.is_some())
                        || (self.session.knows_files()
                            && self.derived.run.detail.as_ref().is_some_and(|d| d.traces.is_empty())))
            }
            Screen::Rollouts => {
                detail_matches
                    && ((self.derived.rollouts.page.is_some()
                        && (self.derived.rollouts.selected_row.is_none() || self.derived.rollouts.episode.is_some()))
                        || (self.session.knows_files()
                            && self.derived.run.detail.as_ref().is_some_and(|d| d.rollouts.is_empty())))
            }
            Screen::Evals => {
                !self.derived.evals.errors.is_empty()
                    || (self.session.is_settled(&self.scene) && self.derived.evals.matrix.is_some())
            }
        }
    }

    /// Advances `Session`, updates the `Derived` view snapshot, and returns how many seconds
    /// Rune may sleep before calling `poll` again.
    pub fn tick(&mut self, now: f64) -> f64 {
        let frame_start = Instant::now();
        self.now_s = now;
        self.now_ms = wall_now_ms();

        // Expire toast if due.
        if let Some((_, until)) = &self.toast
            && now >= *until
        {
            self.toast = None;
            self.dirty = true;
        }

        let wake = self.session.update(&mut self.scene, now);

        // Compute a state + data version fingerprint to skip redundant rebuilds when idle.
        let fp = self.fingerprint();
        if self.dirty || fp != self.last_fingerprint {
            self.refresh_derived(now);
            self.derived.status.frame_ms = frame_start.elapsed().as_secs_f64() * 1000.0;
            self.last_fingerprint = self.fingerprint();
            self.dirty = true;
        }

        wake
    }

    fn fingerprint(&self) -> u64 {
        let mut h = DefaultHasher::new();
        (self.scene.screen as u8).hash(&mut h);
        self.scene.project.hash(&mut h);
        self.scene.run.hash(&mut h);
        (self.scene.theme as u8).hash(&mut h);
        self.scene.filter.hash(&mut h);
        self.scene.sort.text().hash(&mut h);
        self.scene.checked.hash(&mut h);
        self.scene.fleet.hash(&mut h);
        (self.scene.view as u8).hash(&mut h);
        (self.scene.band as u8).hash(&mut h);
        self.scene.tree.hash(&mut h);
        self.scene.tree_search.hash(&mut h);
        self.scene.sections.hash(&mut h);
        self.scene.heatmap.hash(&mut h);
        self.scene.group.hash(&mut h);
        self.scene.layer.hash(&mut h);
        self.scene.pinned_metric.hash(&mut h);
        self.scene.window.hash(&mut h);
        (self.scene.kinds as u8).hash(&mut h);
        self.scene.anomaly_filter.hash(&mut h);
        (self.scene.colormap as u8).hash(&mut h);
        self.scene.ledger.hash(&mut h);
        self.scene.sql.open.hash(&mut h);
        self.scene.sql.ask.hash(&mut h);
        self.scene.sql.preset.hash(&mut h);
        (self.scene.compute as u8).hash(&mut h);
        self.scene.compare.runs.hash(&mut h);
        (self.scene.compare.align as u8).hash(&mut h);
        self.scene.compare.all_keys.hash(&mut h);
        self.scene.compare.delta.hash(&mut h);
        self.scene.compare.config.hash(&mut h);
        self.scene.traces.step.hash(&mut h);
        self.scene.traces.slowest_first.hash(&mut h);
        self.scene.traces.absolute.hash(&mut h);
        self.scene.traces.filter.hash(&mut h);
        self.scene.traces.zoom.hash(&mut h);
        self.scene.rollouts.step.hash(&mut h);
        self.scene.rollouts.status.map(|s| s as u8).hash(&mut h);
        self.scene.rollouts.filter.hash(&mut h);
        (self.scene.rollouts.sort.0 as u8, self.scene.rollouts.sort.1).hash(&mut h);
        self.scene.rollouts.episode.hash(&mut h);
        self.scene.rollouts.diff.hash(&mut h);
        self.scene.evals.runs.hash(&mut h);
        (self.scene.evals.group as u8).hash(&mut h);
        (self.scene.evals.mode as u8).hash(&mut h);
        (self.scene.evals.sort as u8).hash(&mut h);
        self.scene.evals.selected.hash(&mut h);
        self.scene.evals.drawer.hash(&mut h);
        (self.scene.evals.align as u8).hash(&mut h);
        self.scene.evals.collapsed.hash(&mut h);
        self.scene.evals.errors.hash(&mut h);
        // Session versions:
        self.session.activity_version().hash(&mut h);
        self.session.runs_version().hash(&mut h);
        self.session.detail_version().hash(&mut h);
        self.session.hits_version().hash(&mut h);
        self.session.matrix_version().hash(&mut h);
        self.session.sql_version().hash(&mut h);
        self.session.flame_version().hash(&mut h);
        self.session.page_version().hash(&mut h);
        self.session.is_loading().hash(&mut h);
        self.session.hits_loaded().hash(&mut h);
        self.session.health().is_err().hash(&mut h);
        self.session.health().ok().flatten().map(|hl| hl.snapshot).hash(&mut h);
        self.session.projects().map(|p| p.projects.len()).hash(&mut h);
        self.session.live_status().hash(&mut h);
        self.session.has_unseen_tail().hash(&mut h);
        if let Some(p) = self.session.problem(self.now_s) {
            true.hash(&mut h);
            p.failure.message.hash(&mut h);
            p.retry_in.map(|r| r.ceil() as i64).hash(&mut h);
        } else {
            false.hash(&mut h);
        }
        self.project_menu_open.hash(&mut h);
        self.state_menu_open.hash(&mut h);
        self.runs_row.hash(&mut h);
        h.finish()
    }

    fn refresh_derived(&mut self, now: f64) {
        let mut load = Load::default();
        self.sync_all_edits();

        // Projects & server mode.
        if let Some(p) = self.session.projects() {
            self.derived.runs.projects = p.projects.iter().map(|proj| proj.slug.clone()).collect();
            self.derived.runs.mode = p.mode.clone();
        }

        // Screen 1: Runs table filtering and sorting.
        let runs_table = self.session.runs().cloned();
        let runs_ver = self.session.runs_version();
        if let Some(table) = &runs_table {
            let start = Instant::now();
            let order_key = (runs_ver, self.scene.sort.text());
            if self.derived.runs.order_key.as_ref() != Some(&order_key) {
                match table.order(&self.scene.sort) {
                    Ok(o) => self.derived.runs.order = o,
                    Err(e) => {
                        self.derived.runs.order = (0..table.len() as u32).collect();
                        self.derived.runs.filter_error = Some(e.to_string());
                    }
                }
                self.derived.runs.order_key = Some(order_key);
            }
            let fleet_triage = self.scene.fleet && self.scene.sort == Sort::default();
            match Filter::parse(&self.scene.filter)
                .and_then(|f| table.filter(&f, &self.derived.runs.order, self.now_ms))
            {
                Ok(mut rows) => {
                    if fleet_triage {
                        fleet::triage_sort(table, &mut rows, self.now_ms);
                    } else if let Some(i) = rows.iter().position(|r| table.name(*r as usize) == FAVORITE_RUN) {
                        rows[..=i].rotate_right(1);
                    }
                    self.derived.runs.fleet_summary = fleet::summarize(table, &rows, self.now_ms);
                    self.derived.runs.shown = rows;
                    self.derived.runs.filter_us = start.elapsed().as_secs_f64() * 1e6;
                    self.derived.runs.filter_error = None;
                }
                Err(e) => {
                    // Retain only indices still valid for `table` if parsing failed mid-keystroke.
                    let len = table.len();
                    self.derived.runs.shown.retain(|&r| (r as usize) < len);
                    self.derived.runs.filter_error = Some(e.to_string());
                }
            }
        } else {
            self.derived.runs.shown.clear();
            self.derived.runs.fleet_summary = FleetSummary::default();
            self.derived.runs.order.clear();
            self.derived.runs.order_key = None;
        }
        self.derived.runs.table = runs_table;

        // Shared RunDetail (Screens 2, 3, 5, 6).
        let detail = self.session.detail().cloned();
        self.derived.run.detail = detail.clone();
        self.derived.run.hits_counts = anomaly::counts(self.session.hits());
        self.derived.run.health = self.session.health().ok().flatten().cloned();

        if let Some(d) = &detail {
            let full = self.scene.full(d);
            let viewport = self.scene.viewport(d);
            self.derived.run.full = full;
            self.derived.run.viewport = viewport;

            // Screen 2: Overview panels, metric tree, layer heatmap, integrity ledger.
            if self.scene.screen == Screen::Run {
                let panels = self.session.panels();
                let show_ghosts = self.scene.view == ViewName::AllAttempts;
                let mut snaps = Vec::with_capacity(panels.len());
                for p in panels.iter() {
                    let strip = self.session.strip(p.metric, viewport);
                    let (yrange, latest_val, latest_step, spike_count, nan_count) = match &strip {
                        Some(s) => {
                            let vis = s.visible(viewport);
                            load.scalars += vis.len() as u64;
                            let yr = YRange::of(s, viewport, false, show_ghosts);
                            let latest = s.latest(viewport);
                            let lv = latest.map(|r| r.median).filter(|v| v.is_finite());
                            let ls = latest.map(|r| r.bucket);
                            let mut sp = 0usize;
                            let mut nn = 0usize;
                            for g in &s.gpu[vis] {
                                if (g.flags & trk_shaders::FLAG_IS_SPIKE) != 0 {
                                    sp += 1;
                                }
                                if g.nan_count > 0 {
                                    nn += g.nan_count as usize;
                                }
                            }
                            (yr, lv, ls, sp, nn)
                        }
                        None => (YRange { lo: 0.0, hi: 1.0, above: vec![], nonnegative: true }, None, None, 0, 0),
                    };
                    snaps.push(PanelSnapshot {
                        panel: p.clone(),
                        strip,
                        yrange,
                        latest_val,
                        latest_step,
                        spike_count,
                        nan_count,
                    });
                }
                self.derived.run.panels = snaps;
                let open_sections = self.scene.sections.clone();
                self.derived.run.tree_rows =
                    tree::rows(d, &panels, self.session.hits(), &self.scene.tree_search, |s| {
                        open_sections.contains(&s)
                    });
                self.derived.run.epochs = self.session.epochs();

                // Docked layer heatmap (`LogRatio` is for MoE routing; layer norms use Inferno/Viridis).
                if self.scene.heatmap {
                    let layer_cmap =
                        if self.scene.colormap == Colormap::Viridis { Colormap::Viridis } else { Colormap::Inferno };
                    let range = self.session.grid_range();
                    self.derived.run.heatmap_range = range;
                    self.derived.run.heatmap_peak = self.session.grid_peak(&self.scene, viewport);
                    if let (Some((grid, gver)), Some(r)) = (self.session.grid(&self.scene, viewport), range) {
                        load.cells += (grid.layers.len() * grid.columns) as u64;
                        self.derived.run.heatmap_layers = grid.layers.clone();
                        let hkey = (
                            gver,
                            self.scene.group.clone().unwrap_or_default(),
                            layer_cmap,
                            viewport.start.to_bits(),
                            viewport.end.to_bits(),
                        );
                        if self.derived.run.last_heat_key.as_ref() != Some(&hkey) {
                            let dims = chart::update_layer_heatmap_pixels(
                                &self.derived.run.heatmap_pixels,
                                &grid,
                                viewport,
                                r,
                                layer_cmap,
                            );
                            self.derived.run.heatmap_dims = dims;
                            self.derived.run.last_heat_key = Some(hkey);
                        }
                        if self.derived.run.last_ramp_map != Some(layer_cmap) {
                            chart::update_ramp_pixels(&self.derived.run.ramp_pixels, layer_cmap);
                            self.derived.run.last_ramp_map = Some(layer_cmap);
                        }
                    }
                }

                // Run Integrity Ledger.
                if self.scene.ledger {
                    let snapshot = self.session.snapshot(&self.scene).unwrap_or(d.snapshot);
                    let several = self.derived.runs.projects.len() > 1;
                    let mode = if self.derived.runs.mode.is_empty() {
                        "file".to_owned()
                    } else {
                        self.derived.runs.mode.clone()
                    };
                    let place = ledger::Place {
                        snapshot,
                        live: self.scene.snap.is_none(),
                        mode: &mode,
                        data_dir: self.data_dir(),
                        project: self.scene.project.as_deref().unwrap_or_default(),
                        several,
                        now_ms: self.now_ms,
                    };
                    self.derived.run.ledger = Some(ledger::build(d, self.derived.run.health.as_deref(), place));
                } else {
                    self.derived.run.ledger = None;
                }
            }

            // Screen 3: MoE Routing Matrix & Anomaly Jump Table.
            if self.scene.screen == Screen::Routing {
                let win = self.scene.window(d);
                self.derived.routing.window = win;
                self.derived.routing.has_counts_group = counts_group(d).is_some();
                self.derived.routing.drop_fraction = self.session.drop_fraction(d, win);
                self.derived.run.epochs = self.session.epochs();
                let matrix = self.session.matrix();
                let mver = self.session.matrix_version();
                if let Some(m) = &matrix {
                    load.cells += (m.layers.len() * m.experts) as u64;
                    let mkey = (mver, self.scene.colormap);
                    if self.derived.routing.last_matrix_key != Some(mkey) {
                        self.derived.routing.matrix_dims = chart::update_routing_heatmap_pixels(
                            &self.derived.routing.matrix_pixels,
                            m,
                            self.scene.colormap,
                        );
                        chart::update_ramp_pixels(&self.derived.routing.ramp_pixels, self.scene.colormap);
                        self.derived.routing.last_matrix_key = Some(mkey);
                    }
                }
                self.derived.routing.matrix = matrix;
                let all_rows = self.session.rows();
                self.derived.routing.filtered_anomalies =
                    anomaly::filter(&all_rows, self.scene.kinds, &self.scene.anomaly_filter);
                self.derived.routing.anomaly_rows = all_rows;
            }

            // Screen 5: Traces & Flame Diff.
            if self.scene.screen == Screen::Traces {
                self.derived.traces.runs_with_traces = self.session.runs_with(Screen::Traces).to_vec();
                self.derived.traces.step = self.scene.traces.step_of(&d.traces);
                self.derived.traces.summary = self.session.profile().cloned();
                let flame = self.session.flame().cloned();
                if let Some(f) = &flame {
                    self.derived.traces.diagnosis = Some(traces::diagnose(f));
                    self.derived.traces.blocks = traces::blocks(f, self.scene.traces.zoom);
                    self.derived.traces.levels = traces::levels(f);
                } else {
                    self.derived.traces.diagnosis = None;
                    self.derived.traces.blocks.clear();
                    self.derived.traces.levels = 0;
                }
                self.derived.traces.flame = flame;
            }

            // Screen 6: Rollouts & Verifier Viewer.
            if self.scene.screen == Screen::Rollouts {
                self.derived.rollouts.runs_with_rollouts = self.session.runs_with(Screen::Rollouts).to_vec();
                let step = self.scene.rollouts.step_of(d);
                self.derived.rollouts.step = step;
                let page = self.session.page().cloned();
                let rows = self.session.rollout_rows(&self.scene);
                let selected_row = page.as_ref().and_then(|p| self.scene.rollouts.row(p, &rows));
                let episode_id =
                    page.as_ref().zip(selected_row).map(|(p, r)| p.episodes[rows[r] as usize].rollout.episode_id);
                let episode = step.zip(episode_id).and_then(|(s, id)| self.session.transcript(s, id).cloned());
                let counterpart =
                    step.zip(episode_id).and_then(|(s, id)| self.session.counterpart(s, id).map(|o| o.cloned()));
                let transcript = episode.as_ref().map(|ep| {
                    if self.scene.rollouts.diff
                        && let Some(Some(healthy)) = &counterpart
                    {
                        rollouts::Transcript::compare(ep, healthy, None, 96)
                    } else {
                        rollouts::Transcript::read(ep, None, 96)
                    }
                });
                self.derived.rollouts.page = page;
                self.derived.rollouts.rows = rows;
                self.derived.rollouts.selected_row = selected_row;
                self.derived.rollouts.episode = episode;
                self.derived.rollouts.counterpart = counterpart;
                self.derived.rollouts.transcript = transcript;
            }
        }

        // Screen 4: Compare.
        if self.scene.screen == Screen::Compare {
            let versus = self.session.versus();
            if let Some(v) = &versus {
                let axis = Axis::new(self.scene.compare.align, &v.runs);
                let vp = self.scene.compare.viewport(&axis);
                let mut cpanels = Vec::with_capacity(v.panels.len());
                for p in &v.panels {
                    let mut strips = Vec::with_capacity(v.runs.len());
                    let mut latest_values = Vec::with_capacity(v.runs.len());
                    let mut yr: Option<YRange> = None;
                    for side in 0..v.runs.len() {
                        let st = self.session.side_strip(&axis, side, p, vp);
                        if let Some(s) = &st {
                            let own_v = axis.own(side, vp);
                            load.scalars += s.visible(own_v).len() as u64;
                            let syr = YRange::of(s, own_v, false, false);
                            match &mut yr {
                                Some(acc) => acc.include(syr.lo, syr.hi),
                                None => yr = Some(syr),
                            }
                            latest_values.push(s.latest(own_v).map(|r| r.median).filter(|val| val.is_finite()));
                        } else {
                            latest_values.push(None);
                        }
                        strips.push(st);
                    }
                    let delta = if v.runs.len() >= 2 { self.session.side_delta(&axis, 1, p, vp) } else { None };
                    if let Some(dl) = &delta {
                        load.deltas += dl.points.len() as u64;
                    }
                    let latest = delta.as_ref().and_then(|dl| dl.last(vp));
                    if let Some(s) = latest {
                        latest_values.splice(..2, [Some(s.a), Some(s.b)]);
                    }
                    let divergence = if v.runs.len() >= 2 { self.session.divergence(v, 1, p) } else { None };
                    cpanels.push(ComparePanelSnapshot {
                        panel: p.clone(),
                        strips,
                        yrange: yr.unwrap_or(YRange { lo: 0.0, hi: 1.0, above: vec![], nonnegative: true }),
                        delta,
                        divergence,
                        latest_values,
                        latest,
                    });
                }
                self.derived.compare.axis = Some(axis);
                self.derived.compare.viewport = vp;
                self.derived.compare.panels = cpanels;
            } else {
                self.derived.compare.axis = None;
                self.derived.compare.panels.clear();
            }
            self.derived.compare.versus = versus;
        }

        // Screen 7: Checkpoint Eval Matrix.
        if self.scene.screen == Screen::Evals {
            self.derived.evals.errors = self.session.evals_errors(&self.scene);
            self.derived.evals.snapshots = self.session.eval_snapshots(&self.scene);
            let matrix = self.session.eval_matrix(&self.scene);
            let eval_runs = self.session.eval_runs(&self.scene);
            if let (Some(m), Some(runs)) = (&matrix, &eval_runs) {
                let axis = Axis::new(self.scene.evals.align, runs);
                let vp = self.scene.evals.zoom.map_or(axis.full, |z| z.clamp(axis.full));
                let sel_metric = self
                    .scene
                    .evals
                    .selected
                    .as_deref()
                    .and_then(|sel| m.rows.iter().find(|r| r.metric == sel).map(|r| r.metric.as_str()))
                    .or_else(|| m.rows.first().map(|r| r.metric.as_str()));
                let mut strips = Vec::with_capacity(runs.len());
                let mut yr: Option<YRange> = None;
                if let Some(metric) = sel_metric {
                    for col_idx in 0..runs.len() {
                        let st = self.session.eval_focus_strip(&self.scene, col_idx, metric);
                        if let Some(s) = &st {
                            let own_v = axis.own(col_idx, vp);
                            load.scalars += s.visible(own_v).len() as u64;
                            let syr = YRange::of(s, own_v, false, false);
                            match &mut yr {
                                Some(acc) => acc.include(syr.lo, syr.hi),
                                None => yr = Some(syr),
                            }
                        }
                        strips.push(st);
                    }
                }
                self.derived.evals.focus_axis = Some(axis);
                self.derived.evals.focus_viewport = vp;
                self.derived.evals.focus_strips = strips;
                self.derived.evals.focus_yrange =
                    yr.unwrap_or(YRange { lo: 0.0, hi: 1.0, above: vec![], nonnegative: true });
            } else {
                self.derived.evals.focus_axis = None;
                self.derived.evals.focus_strips.clear();
            }
            self.derived.evals.matrix = matrix;
        }

        // SQL Drawer.
        self.derived.sql.running = self.session.sql_running() || self.scene.sql.ask;
        let sql_ver = self.session.sql_version();
        match self.session.sql() {
            Some(Ok((rows, meta))) => {
                if self.derived.sql.last_version != sql_ver || self.derived.sql.error.is_some() {
                    let b = &rows.batch;
                    let cols: Vec<String> = b.schema().fields().iter().map(|f| f.name().clone()).collect();
                    let show_rows = b.num_rows().min(200);
                    let mut out_rows = Vec::with_capacity(show_rows);
                    for r in 0..show_rows {
                        let mut line = Vec::with_capacity(cols.len());
                        for c in 0..cols.len() {
                            let val = match cell(b.column(c).as_ref(), r) {
                                Cell::Null => "—".to_owned(),
                                Cell::Int(v) => format::steps(v),
                                Cell::Float(v) => format::value(v),
                                Cell::Single(v) => format::value(f64::from(v)),
                                other => other.to_string().replace(['\n', '\r', '\t'], " "),
                            };
                            line.push(val);
                        }
                        out_rows.push(line);
                    }
                    self.derived.sql.columns = cols;
                    self.derived.sql.rows = out_rows;
                    self.derived.sql.total_rows = b.num_rows();
                    self.derived.sql.server_us = meta.server_us;
                    self.derived.sql.snapshot = meta.snapshot;
                    self.derived.sql.live = rows.live.replace(',', ", ");
                    self.derived.sql.error = None;
                    self.derived.sql.tsv = tsv(b);
                    self.derived.sql.last_version = sql_ver;
                }
            }
            Some(Err(f)) => {
                self.derived.sql.error = Some(format!("{}: {}", f.title(), trk_core::Error::plain(&f.message)));
            }
            None => {}
        }

        // Adaptive compute router & footer telemetry.
        if load.points() > 0 {
            self.scene.routed = self.router.route(self.scene.chosen_compute(), load, now);
        }
        self.derived.status.is_loading = self.session.is_loading();
        self.derived.status.problem = self.session.problem(now);
        self.derived.status.snapshot = self.session.snapshot(&self.scene);
        self.derived.status.server_us = self.session.server_us;
        self.derived.status.delta_bytes = self.session.delta_bytes;
        self.derived.status.routed_text = self.scene.routed.text();
        self.derived.status.live_status = self.session.live_status();
        self.derived.status.has_unseen_tail = self.session.has_unseen_tail();
    }
}

/// `AppSpec::setup` hook: wires Rune's wake callback into the `trk_viz_data::Client`.
pub fn setup(s: &mut AppState, waker: Waker) {
    let _ = s.waker.set(waker);
}

/// `AppSpec::poll` hook: drives `Session::update` and arms a keyed wake only when needed.
pub fn poll(s: &mut AppState, now: f64, tx: &mut Tx) -> bool {
    let wake_in = s.tick(now);
    if wake_in.is_finite() {
        tx.wake_at_key(SESSION_WAKE, now + wake_in.max(0.01));
    } else {
        tx.cancel_wake(SESSION_WAKE);
    }
    if s.dirty {
        s.dirty = false;
        true
    } else {
        false
    }
}

/// `AppSpec::on_key` hook: global keyboard shortcuts (`1-6`, `Shift+T`, `Shift+S`, `i`, `v`, `g`, `Esc`).
pub fn on_key(s: &mut AppState, ev: &KeyEvent, tx: &mut Tx) -> bool {
    // Ctrl/Cmd+Enter runs SQL even while typing inside the SQL drawer (disabled while Settings is open).
    if !s.scene.settings && s.scene.sql.open && ev.key == Key::Enter && (ev.mods.cmd || ev.mods.ctrl) {
        s.run_sql();
        return true;
    }

    // Ctrl/Cmd+, toggles Settings even while a text input (such as Settings search) has focus.
    if matches!(&ev.key, Key::Text(t) if t == ",") && (ev.mods.cmd || ev.mods.ctrl) {
        s.toggle_settings();
        if !s.scene.settings {
            tx.blur();
        }
        return true;
    }

    if ev.key == Key::Escape {
        if s.project_menu_open || s.state_menu_open {
            s.project_menu_open = false;
            s.state_menu_open = false;
            s.mark_dirty();
            return true;
        }
        if s.scene.settings {
            tx.blur();
            if !s.scene.settings_search.is_empty() {
                s.scene.settings_search.clear();
                s.sync_all_edits();
                s.mark_dirty();
            } else {
                s.close_settings();
            }
            return true;
        }
        if tx.text_focused() {
            tx.blur();
            return true;
        }
        if s.scene.display_menu {
            s.scene.display_menu = false;
            s.mark_dirty();
            return true;
        }
        if s.scene.help {
            s.scene.help = false;
            s.mark_dirty();
            return true;
        }
        if s.scene.ledger {
            s.scene.ledger = false;
            s.mark_dirty();
            return true;
        }
        if s.scene.sql.open {
            s.scene.sql.open = false;
            s.mark_dirty();
            return true;
        }
        if s.scene.screen == Screen::Runs && (!s.scene.filter.is_empty() || s.scene.fleet) {
            s.scene.filter.clear();
            s.scene.fleet = false;
            s.sync_filter_edit();
            return true;
        }
        if s.scene.screen == Screen::Run && s.scene.is_zoomed() {
            s.scene.reset_zoom();
            s.mark_dirty();
            return true;
        }
        return false;
    }

    // Do not intercept typing while a text input has keyboard focus.
    if tx.text_focused() {
        return false;
    }

    match &ev.key {
        Key::Text(t) if !ev.mods.cmd && !ev.mods.ctrl && !ev.mods.alt => match t.as_str() {
            "," => {
                s.toggle_settings();
                true
            }
            "/" => {
                if s.scene.settings {
                    tx.focus("settings-search-input", true);
                    true
                } else {
                    match s.scene.screen {
                        Screen::Runs => {
                            tx.focus("runs-filter-input", true);
                            true
                        }
                        Screen::Run => {
                            s.scene.tree = true;
                            s.mark_dirty();
                            tx.focus_when_shown("tree-search", true);
                            true
                        }
                        Screen::Routing => {
                            tx.focus("anomaly-filter-input", true);
                            true
                        }
                        Screen::Rollouts => {
                            tx.focus("rollout-search-input", true);
                            true
                        }
                        _ => false,
                    }
                }
            }
            "?" => {
                s.scene.help = !s.scene.help;
                s.mark_dirty();
                true
            }
            "1" => {
                s.go(Screen::Runs);
                true
            }
            "2" => {
                s.go(Screen::Run);
                true
            }
            "3" => {
                s.go(Screen::Routing);
                true
            }
            "4" => {
                s.go(Screen::Compare);
                true
            }
            "5" => {
                s.go(Screen::Traces);
                true
            }
            "6" => {
                s.go(Screen::Rollouts);
                true
            }
            "7" => {
                s.go(Screen::Evals);
                true
            }
            "T" => {
                s.scene.toggle_theme();
                s.mark_dirty();
                true
            }
            "t" if ev.mods.shift => {
                s.scene.toggle_theme();
                s.mark_dirty();
                true
            }
            "S" => {
                if s.scene.settings {
                    s.close_settings();
                    if !s.scene.sql.open {
                        s.toggle_sql();
                    }
                } else {
                    s.toggle_sql();
                }
                true
            }
            "s" if ev.mods.shift => {
                if s.scene.settings {
                    s.close_settings();
                    if !s.scene.sql.open {
                        s.toggle_sql();
                    }
                } else {
                    s.toggle_sql();
                }
                true
            }
            _ if s.scene.settings => false,
            "i" => {
                if s.scene.screen != Screen::Run {
                    s.go(Screen::Run);
                    s.scene.ledger = true;
                } else {
                    s.scene.ledger = !s.scene.ledger;
                }
                s.mark_dirty();
                true
            }
            "v" => {
                s.scene.cycle_view();
                s.mark_dirty();
                true
            }
            "g" => {
                s.scene.cycle_compute();
                s.mark_dirty();
                true
            }
            "f" if s.scene.screen == Screen::Runs => {
                s.toggle_fleet();
                true
            }
            "h" if s.scene.screen == Screen::Run => {
                s.scene.heatmap = !s.scene.heatmap;
                s.mark_dirty();
                true
            }
            "b" if s.scene.screen == Screen::Run => {
                s.scene.toggle_band();
                s.mark_dirty();
                true
            }
            "[" if s.scene.screen == Screen::Run => {
                s.scene.tree = !s.scene.tree;
                s.mark_dirty();
                true
            }
            "+" | "=" if s.scene.screen == Screen::Run => {
                if let Some(d) = s.derived.run.detail.clone() {
                    let v = s.scene.viewport(&d);
                    s.scene.zoom_at((v.start + v.end) * 0.5, 0.5, &d);
                    s.mark_dirty();
                    true
                } else {
                    false
                }
            }
            "-" | "_" if s.scene.screen == Screen::Run => {
                if let Some(d) = s.derived.run.detail.clone() {
                    let v = s.scene.viewport(&d);
                    s.scene.zoom_at((v.start + v.end) * 0.5, 2.0, &d);
                    s.mark_dirty();
                    true
                } else {
                    false
                }
            }
            "0" => {
                s.scene.reset_view();
                s.mark_dirty();
                true
            }
            _ => false,
        },
        Key::Left if !s.scene.settings && s.scene.screen == Screen::Run && s.scene.is_zoomed() => {
            if let Some(d) = s.derived.run.detail.clone() {
                let v = s.scene.viewport(&d);
                s.scene.pan(-0.25 * v.span(), &d);
                s.mark_dirty();
                true
            } else {
                false
            }
        }
        Key::Right if !s.scene.settings && s.scene.screen == Screen::Run && s.scene.is_zoomed() => {
            if let Some(d) = s.derived.run.detail.clone() {
                let v = s.scene.viewport(&d);
                s.scene.pan(0.25 * v.span(), &d);
                s.mark_dirty();
                true
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Short status label for the current compute policy/route.
pub fn compute_badge(s: &AppState) -> (&'static str, &'static str) {
    match (s.scene.chosen_compute(), s.scene.compute()) {
        (trk_viz_scene::link::ComputePolicy::Auto, Compute::Gpu) => ("●", "Auto→GPU"),
        (trk_viz_scene::link::ComputePolicy::Auto, Compute::Cpu) => ("○", "Auto→CPU"),
        (_, Compute::Gpu) => ("●", "GPU"),
        (_, Compute::Cpu) => ("○", "CPU"),
    }
}
