//! What is on screen, and what every key and click does to it.

use crate::{
    anomaly::{self, Row},
    axis::Viewport,
    compare::Compare,
    evals::{EvalGroup, EvalSort, EvalsState, RunRef},
    link::{Align, BandMode, Colormap, Compute, ComputePolicy, Kinds, Link, Screen, Theme},
    moe,
    rollouts::{Rollouts, sort_word},
    router::Decision,
    session::counts_group,
    timing::{Rolling, Sample, Sweep, SweepFrame, SweepResult},
    traces::Traces,
    tree::Section,
};
use trk_core::{
    MetricKind,
    api::{RunDetail, SQL_PRESETS, ViewName},
    rollout::{self, Status},
    trace::Pick,
};
use trk_viz_data::{Sort, series::Hit};

/// Opened when a link names no run and the project has it.
pub const FAVORITE_RUN: &str = "marin-535b-hero";
/// Steps shown on either side of an anomaly.
pub const JUMP_RADIUS: i64 = 250;
/// Steps shown on either side of a clicked spike marker or rewind.
pub const MARKER_RADIUS: i64 = 200;

#[derive(Debug)]
pub struct Scene {
    pub screen: Screen,
    pub project: Option<String>,
    pub run: Option<String>,
    pub theme: Theme,

    // Screen 1
    pub filter: String,
    pub sort: Sort,
    pub checked: Vec<i64>,
    pub fleet: bool,
    /// Saved `state` filter clause from before `[Active Fleet]` was toggled on.
    prior_state_filter: Option<String>,

    // Screen 2
    pub view: ViewName,
    pub band: BandMode,
    /// `None` shows the whole run and follows it as it grows.
    zoom: Option<Viewport>,
    /// Step under the pointer, on whichever plot it is.
    pub cursor: Option<f64>,
    /// Step a link puts the crosshair at, until the pointer is on a plot.
    held: Option<i64>,
    pub tree: bool,
    pub tree_search: String,
    pub sections: Vec<Section>,
    pub heatmap: bool,
    /// Layer group in the heatmap. `None` until the run's anomalies pick one.
    pub group: Option<String>,
    pub layer: Option<i32>,
    /// Writer that leads the outliers.
    pub writer: Option<i32>,
    /// Metric that takes the last overview panel.
    pub pinned_metric: Option<i32>,

    // Screen 3
    /// Steps the routing matrix sums. `None` until the run's length is known.
    pub window: Option<[i64; 2]>,
    pub kinds: Kinds,
    pub anomaly_filter: String,
    pub colormap: Colormap,

    // Screen 4
    pub compare: Compare,

    // Screens 5 and 6
    pub traces: Traces,
    pub rollouts: Rollouts,
    // Screen 7
    pub evals: EvalsState,
    /// The run that was open before one of them needed another.
    kept: Option<Box<Kept>>,

    /// Whether the run can be trusted, spelled out.
    pub ledger: bool,
    /// Compact console log tail drawer on Screen 2.
    pub logs: bool,
    pub logs_filter: String,
    pub logs_refresh: u64,
    /// Compact read-only Artifacts & Media drawer on Screen 2.
    pub artifacts: bool,
    pub artifacts_refresh: u64,
    /// Compact read-only Table Inspector drawer on Screen 2.
    pub tables: bool,
    pub tables_refresh: u64,
    pub table_name: Option<String>,
    pub table_step: Option<i64>,
    pub table_filter: String,
    pub table_sort: Option<String>,
    pub table_offset: usize,
    pub sql: Drawer,

    pub compute: ComputePolicy,
    /// Whether this device can run compute shaders at all.
    pub gpu_available: bool,
    /// Where the last frame that had anything to compute did so, and why.
    pub routed: Decision,
    pub profiler: bool,
    /// Full-page Settings mode (`Ctrl+,` or `,` when not typing). Keeps `screen` intact for Back/Esc.
    pub settings: bool,
    /// Active pane in the full-page Option A Settings workspace.
    pub settings_pane: SettingsPane,
    /// Live filter query in the Settings sidebar search bar.
    pub settings_search: String,
    /// Contextual `Display` popover in the top bar.
    pub display_menu: bool,
    /// Developer render telemetry footer (hidden by default; toggled in Settings → Developer).
    pub show_telemetry: bool,
    pub palette: bool,
    pub help: bool,
    /// Pinned snapshot; `None` follows the run.
    pub snap: Option<i64>,

    pub gpu_times: Rolling,
    pub cpu_times: Rolling,
    sweep: Option<Sweep>,
    swept: Option<SweepResult>,
    /// The screen the sweep is or was about.
    swept_on: Screen,
    /// Viewport of the sweep frame being drawn.
    swaying: Option<Viewport>,
    webgl: bool,
}

/// Active pane in the Option A full-page Settings view.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum SettingsPane {
    #[default]
    General,
    Shortcuts,
    Environment,
}

/// A run and what was shown of it, to go back to.
#[derive(Debug)]
struct Kept {
    run: String,
    zoom: Option<Viewport>,
    group: Option<String>,
    layer: Option<i32>,
    writer: Option<i32>,
    pinned_metric: Option<i32>,
    window: Option<[i64; 2]>,
    snap: Option<i64>,
}

/// The SQL drawer below any screen.
#[derive(Clone, Debug, Default)]
pub struct Drawer {
    pub open: bool,
    pub text: String,
    /// Preset the text still is.
    pub preset: Option<usize>,
    /// Set to have the session run the text.
    pub ask: bool,
}

impl Drawer {
    /// Fills in a preset and runs it.
    pub fn choose(&mut self, preset: usize) {
        if let Some(p) = SQL_PRESETS.get(preset) {
            *self = Self { open: true, text: p.sql.into(), preset: Some(preset), ask: true };
        }
    }
    /// Shows `text` without running it.
    pub fn show(&mut self, text: String) {
        *self = Self { open: true, text, preset: None, ask: false };
    }
}

impl Default for Scene {
    fn default() -> Self {
        Self {
            screen: Screen::Runs,
            project: None,
            run: None,
            theme: Theme::Dark,
            filter: String::new(),
            sort: Sort::default(),
            checked: vec![],
            fleet: false,
            prior_state_filter: None,
            view: ViewName::Lineage,
            band: BandMode::Bands,
            zoom: None,
            cursor: None,
            held: None,
            tree: true,
            tree_search: String::new(),
            sections: vec![Section::Overview, Section::Layers],
            heatmap: true,
            group: None,
            layer: None,
            writer: None,
            pinned_metric: None,
            window: None,
            kinds: Kinds::All,
            anomaly_filter: String::new(),
            colormap: Colormap::Inferno,
            compare: Compare::default(),
            traces: Traces::default(),
            rollouts: Rollouts::default(),
            evals: EvalsState::default(),
            kept: None,
            ledger: false,
            logs: false,
            logs_filter: String::new(),
            logs_refresh: 0,
            artifacts: false,
            artifacts_refresh: 0,
            tables: false,
            tables_refresh: 0,
            table_name: None,
            table_step: None,
            table_filter: String::new(),
            table_sort: None,
            table_offset: 0,
            sql: Drawer::default(),
            compute: ComputePolicy::Auto,
            gpu_available: true,
            routed: Decision::default(),
            profiler: false,
            settings: false,
            settings_pane: SettingsPane::General,
            settings_search: String::new(),
            display_menu: false,
            show_telemetry: false,
            palette: false,
            help: false,
            snap: None,
            gpu_times: Rolling::default(),
            cpu_times: Rolling::default(),
            sweep: None,
            swept: None,
            swept_on: Screen::Run,
            swaying: None,
            webgl: false,
        }
    }
}

impl Scene {
    pub fn open(link: Link) -> Self {
        let d = Self::default();
        let screen = link.screen.unwrap_or(match () {
            _ if link.eval_mode.is_some() || link.bench.is_some() || link.base.is_some() => Screen::Evals,
            _ if !link.runs.is_empty() => Screen::Compare,
            _ if link.trace_step.is_some() => Screen::Traces,
            _ if link.status.is_some() || link.episode.is_some() => Screen::Rollouts,
            _ if link.run.is_some() || link.sweep => Screen::Run,
            _ => Screen::Runs,
        });
        let mut s = Self {
            // A link to a run means that run, not the table.
            screen,
            project: link.project,
            run: link.run,
            theme: link.theme.unwrap_or_default(),
            sort: link.sort.as_ref().map_or(d.sort, |s| Sort::parse(s)),
            fleet: link.fleet,
            view: link.view.unwrap_or_default(),
            band: link.band.unwrap_or_default(),
            tree: link.tree.unwrap_or(true),
            heatmap: link.heatmap.unwrap_or(true),
            group: (screen == Screen::Run).then(|| link.group.clone()).flatten(),
            layer: link.layer,
            kinds: link.kinds.unwrap_or_default(),
            colormap: link.colormap.unwrap_or_default(),
            compute: link.compute.unwrap_or_default(),
            // The profiler is where a sweep's result shows up.
            profiler: link.profiler || link.sweep,
            show_telemetry: link.telemetry,
            held: link.hover_step,
            // A snapshot is a number of one run's own, so the matrix keeps one per column.
            snap: link.snap.filter(|_| screen != Screen::Evals),
            webgl: link.webgl,
            ledger: link.ledger,
            compare: Compare {
                align: link.align.unwrap_or_default(),
                all_keys: link.all_keys.unwrap_or(false),
                delta: link.delta.unwrap_or(true),
                config: link.config.unwrap_or(true),
                ..Compare::default()
            },
            traces: Traces {
                step: link.trace_step,
                ref_step: link.ref_step,
                target: link.target.unwrap_or(Pick::Slowest),
                reference: link.reference.unwrap_or(Pick::Median),
                absolute: link.absolute.unwrap_or(false),
                ..Traces::default()
            },
            rollouts: Rollouts {
                step: link.step,
                status: link.status,
                sort: link.sort.as_deref().and_then(rollout::Sort::parse).unwrap_or(d.rollouts.sort),
                episode: link.episode,
                diff: link.healthy.unwrap_or(false),
                ..Rollouts::default()
            },
            evals: {
                let mut eval_runs = vec![];
                let mut eval_errors = vec![];
                if screen == Screen::Evals {
                    if !link.snaps.is_empty() && link.snaps.len() != link.runs.len() {
                        eval_errors.push(format!(
                            "snaps has {} entries but runs has {}; write one for each run",
                            link.snaps.len(),
                            link.runs.len()
                        ));
                    } else if link.snap.is_some() && link.runs.is_empty() {
                        eval_errors.push("snap pins the runs in runs=, and there are none".into());
                    }
                    for (i, raw) in link.runs.iter().take(crate::evals::MOST).enumerate() {
                        let snapshot = match link.snaps.get(i).map(String::as_str) {
                            None => link.snap,
                            Some("") => None,
                            Some(s) => s.parse().ok().or_else(|| {
                                eval_errors.push(format!("invalid snapshot '{s}' for '{raw}'"));
                                None
                            }),
                        };
                        match RunRef::parse(raw) {
                            Some(r) => eval_runs.push(RunRef { snapshot, ..r }),
                            None => eval_errors
                                .push(format!("invalid run@step '{raw}'; expected non-negative integer step")),
                        }
                    }
                    if !eval_errors.is_empty() {
                        eval_runs.clear();
                    }
                }
                EvalsState {
                    runs: eval_runs,
                    errors: eval_errors,
                    base: link.base.unwrap_or(0),
                    group: link.group.as_deref().and_then(EvalGroup::parse).unwrap_or_default(),
                    mode: link.eval_mode.unwrap_or_default(),
                    sort: link.sort.as_deref().and_then(EvalSort::parse).unwrap_or_default(),
                    selected: link.bench.clone(),
                    drawer: link.eval_drawer.unwrap_or(true),
                    align: match link.align {
                        Some(Align::Step) => Align::Step,
                        _ => Align::Fork,
                    },
                    ..EvalsState::default()
                }
            },
            ..Self::default()
        };
        s.evals.normalize_base();
        // `q` searches whatever the screen lists.
        *match s.screen {
            Screen::Traces => &mut s.traces.filter,
            Screen::Rollouts => &mut s.rollouts.filter,
            _ => &mut s.filter,
        } = link.filter.unwrap_or_default();
        if s.fleet && !has_state_filter(&s.filter) {
            if !s.filter.is_empty() {
                s.filter.push(' ');
            }
            s.filter.push_str("state:run,stale");
        }
        s.sync_fleet_from_filter();
        if s.screen != Screen::Evals {
            for name in &link.runs {
                s.compare.add(name);
            }
        }
        match link.sql_preset {
            Some(i) => s.sql.choose(i),
            None if link.sql => s.sql.choose(0),
            None => {}
        }
        if let Some([a, b]) = link.steps {
            match s.screen {
                Screen::Routing => s.window = Some([a, b]),
                Screen::Compare => s.compare.zoom = Some(Viewport::new(a as f64, b as f64)),
                _ => s.zoom = Some(Viewport::new(a as f64, b as f64)),
            }
        }
        s
    }

    /// A link that reproduces this view.
    pub fn link(&self) -> Link {
        let on_run = matches!(self.screen, Screen::Run | Screen::Routing);
        let run = |b: bool| on_run && b;
        let (on_traces, on_rollouts) = (self.screen == Screen::Traces, self.screen == Screen::Rollouts);
        let (t, r) = (&self.traces, &self.rollouts);
        let whole = |v: Viewport| [v.start.max(0.0).round() as i64, v.end.round() as i64];
        let on_compare = self.screen == Screen::Compare;
        let on_evals = self.screen == Screen::Evals;
        let steps = match self.screen {
            Screen::Runs | Screen::Traces | Screen::Rollouts | Screen::Evals => None,
            Screen::Run => self.zoom.map(whole),
            Screen::Compare => self.compare.zoom.map(whole),
            Screen::Routing => self.window,
        };
        let text = |s: &String| (!s.is_empty()).then(|| s.clone());
        let pins: Vec<Option<i64>> = self.evals.runs.iter().filter(|_| on_evals).map(|r| r.snapshot).collect();
        let same = pins.first().copied().flatten().filter(|s| pins.iter().all(|p| *p == Some(*s)));
        let d = Self::default();
        Link {
            screen: Some(self.screen),
            project: self.project.clone(),
            run: self.run.clone().filter(|_| self.screen.has_run()),
            view: run(self.view != d.view).then_some(self.view),
            steps: steps.filter(|[a, b]| a < b),
            band: run(self.band != d.band).then_some(self.band),
            heatmap: run(!self.heatmap).then_some(false),
            tree: run(!self.tree).then_some(false),
            group: match self.screen {
                Screen::Run => self.group.clone(),
                Screen::Evals if self.evals.group != EvalGroup::All => Some(self.evals.group.word().into()),
                _ => None,
            },
            layer: self.layer.filter(|_| self.screen == Screen::Run),
            kinds: run(self.kinds != d.kinds).then_some(self.kinds),
            colormap: run(self.colormap != d.colormap).then_some(self.colormap),
            compute: Some(self.chosen_compute()).filter(|c| *c != ComputePolicy::Auto),
            theme: (self.theme == Theme::Light).then_some(Theme::Light),
            profiler: self.profiler,
            telemetry: self.show_telemetry,
            // Opening the link again should show the view, not measure it again.
            sweep: false,
            hover_step: self.held.filter(|_| self.screen == Screen::Run || on_compare),
            snap: same.or(self.snap.filter(|_| !on_compare && !on_evals)),
            snaps: if same.is_none() && pins.iter().any(Option::is_some) {
                pins.iter().map(|p| p.map_or(String::new(), |s| s.to_string())).collect()
            } else {
                vec![]
            },
            filter: match self.screen {
                Screen::Runs => text(&self.filter),
                Screen::Traces => text(&t.filter),
                Screen::Rollouts => text(&r.filter),
                _ => None,
            },
            sort: match self.screen {
                Screen::Runs if self.sort != d.sort => Some(self.sort.text()),
                Screen::Rollouts if r.sort != d.rollouts.sort => Some(sort_word(r.sort)),
                Screen::Evals if self.evals.sort != d.evals.sort => Some(self.evals.sort.word().into()),
                _ => None,
            },
            fleet: self.fleet && self.screen == Screen::Runs,
            trace_step: t.step.filter(|_| on_traces),
            ref_step: t.ref_step.filter(|_| on_traces),
            target: (on_traces && t.target != Pick::Slowest).then_some(t.target),
            reference: (on_traces && t.reference != Pick::Median).then_some(t.reference),
            absolute: (on_traces && t.absolute).then_some(true),
            step: r.step.filter(|_| on_rollouts),
            status: r.status.filter(|_| on_rollouts),
            episode: r.episode.filter(|_| on_rollouts),
            healthy: (on_rollouts && r.diff).then_some(true),
            eval_mode: (on_evals && self.evals.mode != d.evals.mode).then_some(self.evals.mode),
            base: (on_evals && self.evals.base > 0).then_some(self.evals.base),
            bench: if on_evals { self.evals.selected.clone() } else { None },
            eval_drawer: (on_evals && !self.evals.drawer).then_some(false),
            runs: if on_compare {
                self.compare.runs.clone()
            } else if on_evals {
                self.evals.runs.iter().map(RunRef::format).collect()
            } else {
                vec![]
            },
            align: if on_compare {
                Some(self.compare.align)
            } else if on_evals && self.evals.align != d.evals.align {
                Some(self.evals.align)
            } else {
                None
            },
            all_keys: (on_compare && self.compare.all_keys).then_some(true),
            delta: (on_compare && !self.compare.delta).then_some(false),
            config: (on_compare && !self.compare.config).then_some(false),
            ledger: self.ledger && self.screen == Screen::Run,
            sql: self.sql.open,
            sql_preset: self.sql.preset.filter(|_| self.sql.open),
            webgl: self.webgl,
        }
    }

    // ------------------------------------------------------------------------------- navigation

    /// Toggles the Screen 1 `[Active Fleet]` triage preset without clobbering other filter terms.
    pub fn toggle_fleet(&mut self) {
        if self.fleet {
            self.fleet = false;
            let (rest, _) = split_state_terms(&self.filter);
            let mut out = rest;
            if let Some(prev) = self.prior_state_filter.take() {
                if !out.is_empty() {
                    out.push(' ');
                }
                out.push_str(&prev);
            }
            self.filter = out;
        } else {
            self.fleet = true;
            self.sort = Sort::default();
            let (mut rest, removed) = split_state_terms(&self.filter);
            let prev = removed.join(" ");
            self.prior_state_filter = (!prev.is_empty() && prev != "state:run,stale").then_some(prev);
            if !rest.is_empty() {
                rest.push(' ');
            }
            rest.push_str("state:run,stale");
            self.filter = rest;
        }
    }

    /// Resets the Screen 1 filter, Active Fleet preset, and sort back to defaults.
    pub fn reset_runs_view(&mut self) {
        self.filter.clear();
        self.fleet = false;
        self.prior_state_filter = None;
        self.sort = Sort::default();
    }

    /// Keeps `self.fleet` in sync with `self.filter`. Half-typed filters that do not parse yet
    /// leave `self.fleet` untouched until the user finishes typing.
    pub fn sync_fleet_from_filter(&mut self) {
        if !self.fleet {
            return;
        }
        let Ok(terms) = trk_core::filter::parse(&self.filter) else {
            return;
        };
        let matches = terms.iter().any(|t| {
            matches!(
                t,
                trk_core::filter::Term::Compare { column, op: trk_core::filter::Cmp::Has | trk_core::filter::Cmp::Eq, value }
                    if column == "state" && value.eq_ignore_ascii_case("run,stale")
            )
        });
        if !matches {
            self.fleet = false;
            self.prior_state_filter = None;
        }
    }

    /// Forgets everything that only made sense for the previous project and its runs.
    pub fn select_project(&mut self, slug: &str) {
        if self.project.as_deref() == Some(slug) {
            return;
        }
        self.project = Some(slug.to_owned());
        self.run = None;
        self.checked.clear();
        self.filter.clear();
        self.fleet = false;
        self.sort = Sort::default();
        self.zoom = None;
        self.cursor = None;
        self.held = None;
        self.group = None;
        self.layer = None;
        self.writer = None;
        self.pinned_metric = None;
        self.window = None;
        self.snap = None;
        self.ledger = false;
        self.logs = false;
        self.logs_filter.clear();
        self.artifacts = false;
        self.tables = false;
        self.table_name = None;
        self.table_step = None;
        self.table_filter.clear();
        self.table_sort = None;
        self.table_offset = 0;
        self.tree_search.clear();
        self.anomaly_filter.clear();
        self.kept = None;
        self.compare = Compare::default();
        self.traces = Traces { absolute: self.traces.absolute, table: self.traces.table, ..Traces::default() };
        self.rollouts = Rollouts { status: self.rollouts.status, sort: self.rollouts.sort, ..Rollouts::default() };
        self.evals = EvalsState::default();
        self.sql.ask = false;
        self.end_sweep();
    }

    /// Forgets everything that only made sense for the previous run.
    pub fn select_run(&mut self, name: &str) {
        if self.run.as_deref() == Some(name) {
            return;
        }
        self.run = Some(name.to_owned());
        self.zoom = None;
        self.cursor = None;
        self.held = None;
        self.group = None;
        self.layer = None;
        self.writer = None;
        self.pinned_metric = None;
        self.window = None;
        self.snap = None;
        self.ledger = false;
        self.logs = false;
        self.logs_filter.clear();
        self.artifacts = false;
        self.tables = false;
        self.table_name = None;
        self.table_step = None;
        self.table_filter.clear();
        self.table_sort = None;
        self.table_offset = 0;
        self.anomaly_filter.clear();
        self.kept = None;
        self.traces = Traces { absolute: self.traces.absolute, table: self.traces.table, ..Traces::default() };
        self.rollouts = Rollouts { status: self.rollouts.status, sort: self.rollouts.sort, ..Rollouts::default() };
        self.end_sweep();
    }
    /// Shows `name` on a screen the open run has nothing for. Leaving the screen brings that one back.
    pub fn stand_in(&mut self, name: &str) {
        let Some(run) = self.run.clone().filter(|r| r != name) else { return };
        let kept = Kept {
            run,
            zoom: self.zoom,
            group: self.group.clone(),
            layer: self.layer,
            writer: self.writer,
            pinned_metric: self.pinned_metric,
            window: self.window,
            snap: self.snap,
        };
        // Picking another stand-in still leads back to the run it all began with.
        let kept = self.kept.take().unwrap_or(Box::new(kept));
        // A step or an episode that a link asked for is still wanted.
        let (traces, rollouts) = (self.traces.clone(), self.rollouts.clone());
        self.select_run(name);
        (self.traces, self.rollouts) = (traces, rollouts);
        self.kept = Some(kept);
    }
    /// The run the one on screen stands in for.
    pub fn stands_in_for(&self) -> Option<&str> {
        self.kept.as_ref().map(|k| k.run.as_str())
    }
    /// Stays with the run that stood in, here and on every other screen.
    pub fn keep_stand_in(&mut self) {
        self.kept = None;
    }
    /// Goes to a screen, with the run the user had chosen.
    pub fn go(&mut self, screen: Screen) {
        if screen != self.screen
            && let Some(k) = self.kept.take()
        {
            self.select_run(&k.run);
            self.zoom = k.zoom;
            self.group = k.group;
            self.layer = k.layer;
            self.writer = k.writer;
            self.pinned_metric = k.pinned_metric;
            self.window = k.window;
            self.snap = k.snap;
        }
        self.screen = screen;
        self.ledger &= screen == Screen::Run;
        self.logs &= screen == Screen::Run;
        self.artifacts &= screen == Screen::Run;
        self.tables &= screen == Screen::Run;
        self.display_menu = false;
        self.close_settings();
    }
    /// Opens full-page Settings mode while preserving `self.screen` as the return destination.
    pub fn open_settings(&mut self) {
        self.end_sweep();
        self.settings = true;
        self.display_menu = false;
    }
    /// Exits full-page Settings mode back to `self.screen`.
    pub fn close_settings(&mut self) {
        self.settings = false;
        self.settings_search.clear();
    }
    /// Toggles full-page Settings mode (`Cmd/Ctrl+,`, `,`, left-rail Settings button in `trk-ui`, or top-bar button in `trk-rune`).
    pub fn toggle_settings(&mut self) {
        if self.settings {
            self.close_settings();
        } else {
            self.open_settings();
        }
    }
    /// Whether any user-facing Settings preference differs from its default value.
    pub fn has_modified_settings(&self) -> bool {
        let compute_modified = self.gpu_available && self.chosen_compute() != ComputePolicy::Auto;
        let snap_modified = !matches!(self.screen, Screen::Compare | Screen::Evals) && self.snap.is_some();
        self.theme != Theme::Dark
            || self.colormap != Colormap::Inferno
            || compute_modified
            || self.show_telemetry
            || self.help
            || snap_modified
    }
    /// Resets Settings preferences back to their factory defaults.
    ///
    /// Returns `true` if a pinned snapshot was cleared so callers can refresh the open run.
    pub fn reset_settings_defaults(&mut self) -> bool {
        self.theme = Theme::Dark;
        self.colormap = Colormap::Inferno;
        if self.gpu_available {
            self.choose_compute(ComputePolicy::Auto);
        }
        self.show_telemetry = false;
        self.help = false;
        !matches!(self.screen, Screen::Compare | Screen::Evals) && self.snap.take().is_some()
    }
    /// Whether the screen stays at what it shows. Each column of the eval matrix has a pin of its own.
    pub fn is_pinned(&self) -> bool {
        if self.screen == Screen::Evals { self.evals.is_pinned() } else { self.snap.is_some() }
    }
    /// From a marker on the step axis to the profile behind it.
    pub fn open_trace(&mut self, step: i64) {
        self.screen = Screen::Traces;
        self.ledger = false;
        self.logs = false;
        self.artifacts = false;
        self.tables = false;
        self.close_settings();
        self.traces.open(step);
    }
    /// From a step where the reward fell to the episodes that failed there.
    pub fn open_rollouts(&mut self, step: i64, status: Option<Status>) {
        self.screen = Screen::Rollouts;
        self.ledger = false;
        self.logs = false;
        self.artifacts = false;
        self.tables = false;
        self.close_settings();
        self.rollouts.open(step);
        self.rollouts.filter_by(status);
        self.rollouts.filter.clear();
    }
    pub fn open_run(&mut self, name: &str) {
        self.select_run(name);
        self.close_settings();
        self.screen = Screen::Run;
    }
    pub fn open_anomalies(&mut self, name: &str, kinds: Kinds) {
        self.select_run(name);
        self.kinds = kinds;
        self.anomaly_filter.clear();
        self.ledger = false;
        self.logs = false;
        self.artifacts = false;
        self.tables = false;
        self.close_settings();
        self.screen = Screen::Routing;
    }

    pub fn cycle_view(&mut self) {
        self.view = match self.view {
            ViewName::Lineage => ViewName::Execution,
            ViewName::Execution => ViewName::AllAttempts,
            ViewName::AllAttempts => ViewName::Lineage,
        };
    }
    pub fn toggle_band(&mut self) {
        self.band = if self.band == BandMode::Bands { BandMode::Ranks } else { BandMode::Bands };
        self.writer = None;
    }
    pub fn toggle_theme(&mut self) {
        self.theme = if self.theme == Theme::Dark { Theme::Light } else { Theme::Dark };
    }

    /// From a row of the anomaly table to the steps, rank, attempt and layer behind it.
    pub fn jump(&mut self, row: &Row, d: &RunDetail) {
        self.screen = Screen::Run;
        self.close_settings();
        if row.rewound {
            self.view = ViewName::AllAttempts;
        } else if self.view == ViewName::Execution
            && d.attempts.last().is_some_and(|a| a.record.id.0 != row.hit.attempt)
        {
            // The current attempt does not hold this step.
            self.view = ViewName::Lineage;
        }
        // After the view is settled, which decides the steps there are.
        self.zoom_to(Viewport::around(row.hit.step, JUMP_RADIUS), d);
        self.band = BandMode::Ranks;
        self.writer = Some(row.hit.writer);
        if let Some((group, layer)) = anomaly::layer_of(d, row.hit.metric) {
            self.group = Some(group);
            self.layer = Some(layer);
            self.heatmap = true;
        }
        // A metric without a panel of its own gets one, or the jump would show nothing of it.
        if !crate::panels::overview(d, None).iter().any(|p| p.metric == row.hit.metric) {
            self.pinned_metric = Some(row.hit.metric);
        }
    }

    /// A click on a spike marker of a plot. One of an RL signal leads to the episodes behind it.
    pub fn open_spike(&mut self, h: &Hit, d: &RunDetail) {
        let name = d.metrics.iter().find(|m| m.id.0 == h.metric).map_or("", |m| m.name.as_str());
        if let Some(step) = Rollouts::behind(d, name, h.step) {
            return self.open_rollouts(step, Some(Status::Fail));
        }
        self.zoom_to(Viewport::around(h.step, MARKER_RADIUS), d);
        self.band = BandMode::Ranks;
        self.writer = Some(h.writer);
    }

    /// A click on a rewind marker.
    pub fn open_rewind(&mut self, step: i64, d: &RunDetail) {
        self.view = ViewName::AllAttempts;
        self.zoom_to(Viewport::around(step, MARKER_RADIUS), d);
    }

    /// Shows a metric where it is drawn: a scalar in the last overview panel, expert counts on the routing
    /// screen. `false` if nothing draws it.
    pub fn open_metric(&mut self, d: &RunDetail, id: i32) -> bool {
        if is_scalar(d, id) {
            self.go(Screen::Run);
            self.pinned_metric = Some(id);
            return true;
        }
        let routed = counts_group(d).and_then(|(key, _)| d.groups.iter().find(|g| g.key == key));
        let routed = routed.is_some_and(|g| g.metrics.iter().any(|m| m.0 == id));
        if routed {
            self.go(Screen::Routing);
        }
        routed
    }

    /// Shows a group: scalars as a heatmap, and others where [`Self::open_metric`] does.
    pub fn open_group(&mut self, d: &RunDetail, key: &str) -> bool {
        let Some(first) = d.groups.iter().find(|g| g.key == key).and_then(|g| g.metrics.first()) else { return false };
        if !is_scalar(d, first.0) {
            return self.open_metric(d, first.0);
        }
        self.go(Screen::Run);
        self.heatmap = true;
        self.group = Some(key.to_owned());
        true
    }

    /// Puts one layer of the open group into the last overview panel, or takes it out again.
    pub fn pin_layer(&mut self, d: &RunDetail) {
        let (Some(group), Some(layer)) = (&self.group, self.layer) else { return };
        let g = d.groups.iter().find(|g| g.key == *group);
        let at =
            g.and_then(|g| g.axes.iter().position(|a| a.first() == Some(&i64::from(layer))).map(|i| g.metrics[i].0));
        self.pinned_metric = if self.pinned_metric == at { None } else { at };
    }

    /// Puts the crosshair where the pointer is, or else where the link wanted it.
    pub fn point_at(&mut self, step: Option<f64>) {
        if step.is_some() {
            self.held = None;
        }
        // The middle of the step, which is on its side of every boundary.
        self.cursor = step.or(self.held.map(|s| s as f64 + 0.5));
    }

    // ------------------------------------------------------------------------------- step axis

    /// All steps the current view can show.
    pub fn full(&self, d: &RunDetail) -> Viewport {
        let last = last_step(d);
        match (self.view, d.attempts.last()) {
            (ViewName::Execution, Some(a)) => {
                let [first, end] = a.steps.unwrap_or([0, last]);
                Viewport::new(first as f64, (end + 1) as f64)
            }
            _ => Viewport::full(last),
        }
    }
    pub fn viewport(&self, d: &RunDetail) -> Viewport {
        let full = self.full(d);
        self.swaying.or(self.zoom.map(|v| v.clamp(full))).unwrap_or(full)
    }
    pub fn is_zoomed(&self) -> bool {
        self.zoom.is_some()
    }
    pub fn zoom_to(&mut self, v: Viewport, d: &RunDetail) {
        let full = self.full(d);
        let v = v.clamp(full);
        // Zoomed all the way out means following the run again.
        self.zoom = (v.span() < full.span() * 0.9999).then_some(v);
    }
    pub fn zoom_at(&mut self, step: f64, factor: f64, d: &RunDetail) {
        self.zoom_to(self.viewport(d).zoom(step, factor, self.full(d)), d);
    }
    pub fn pan(&mut self, steps: f64, d: &RunDetail) {
        self.zoom_to(self.viewport(d).pan(steps, self.full(d)), d);
    }
    pub fn reset_zoom(&mut self) {
        self.zoom = None;
    }
    /// Shows all there is on the open screen again.
    pub fn reset_view(&mut self) {
        match self.screen {
            Screen::Run => self.reset_zoom(),
            Screen::Routing => self.window = None,
            Screen::Compare => self.compare.reset_zoom(),
            Screen::Traces => (self.traces.zoom, self.traces.pinned) = (None, None),
            Screen::Evals => self.evals.reset_zoom(),
            Screen::Runs | Screen::Rollouts => {}
        }
    }
    pub fn window(&self, d: &RunDetail) -> [i64; 2] {
        self.window.unwrap_or_else(|| moe::default_window(last_step(d)))
    }
    pub fn set_window(&mut self, a: f64, b: f64, d: &RunDetail) {
        let end = last_step(d) + 1;
        let (a, b) = (a.min(b).round() as i64, a.max(b).round() as i64);
        let a = a.clamp(0, end - 1);
        self.window = Some([a, b.clamp(a + 1, end)]);
    }

    // --------------------------------------------------------------------------------- compute

    /// The path that really runs, which is the CPU's wherever compute shaders are missing.
    pub fn compute(&self) -> Compute {
        match self.compute {
            _ if !self.gpu_available => Compute::Cpu,
            ComputePolicy::Auto => self.routed.compute,
            ComputePolicy::Gpu => Compute::Gpu,
            ComputePolicy::Cpu => Compute::Cpu,
        }
    }
    /// What the user chose, also while a sweep tries either.
    pub fn chosen_compute(&self) -> ComputePolicy {
        self.sweep.as_ref().map_or(self.compute, |s| s.home().1)
    }
    pub fn choose_compute(&mut self, policy: ComputePolicy) {
        if self.gpu_available && self.sweep.is_none() {
            self.compute = policy;
        }
    }
    /// Auto, GPU, CPU, and around again.
    pub fn cycle_compute(&mut self) {
        self.choose_compute(ComputePolicy::ALL[(self.compute as usize + 1) % 3]);
    }

    /// Without compute shaders there is nothing to compare with.
    pub fn can_sweep(&self) -> bool {
        self.gpu_available && self.sweep.is_none() && matches!(self.screen, Screen::Run | Screen::Compare)
    }
    /// `home` is the part of the axis on screen.
    pub fn start_sweep(&mut self, home: Viewport) {
        if self.can_sweep() {
            self.swept = None;
            self.swept_on = self.screen;
            self.sweep = Some(Sweep::new(home, self.compute));
        }
    }
    /// The result of the last sweep, on the screen it measured.
    pub fn swept(&self) -> Option<SweepResult> {
        self.swept.filter(|_| self.swept_on == self.screen)
    }
    pub fn sweep_progress(&self) -> Option<(usize, usize)> {
        self.sweep.as_ref().map(Sweep::progress)
    }
    /// Called once per frame before drawing. While it returns a frame, every kernel must run.
    pub fn sweep_frame(&mut self, frame: u64) -> Option<SweepFrame> {
        if self.sweep.is_some() && self.swept_on != self.screen {
            self.end_sweep();
        }
        let next = self.sweep.as_mut()?.next(frame);
        match next {
            Some(f) => {
                self.compute = f.compute.into();
                let swaying =
                    if self.screen == Screen::Compare { &mut self.compare.swaying } else { &mut self.swaying };
                *swaying = Some(f.viewport);
            }
            None => self.end_sweep(),
        }
        next
    }
    fn end_sweep(&mut self) {
        (self.swaying, self.compare.swaying) = (None, None);
        if let Some(s) = self.sweep.take() {
            self.compute = s.home().1;
            let (done, all) = s.progress();
            if done == all {
                self.swept = Some(s.result());
            }
        }
    }

    /// Files the cost of a frame that ran kernels.
    pub fn record(&mut self, frame: u64, compute: Compute, s: Sample) {
        self.times(compute).push(frame, s);
        if let Some(sweep) = &mut self.sweep {
            sweep.record(frame, s);
        }
    }
    /// Completes a recorded frame once its GPU time or total is known.
    pub fn amend(&mut self, frame: u64, compute: Compute, f: impl Fn(&mut Sample)) {
        self.times(compute).amend(frame, &f);
        if let Some(sweep) = &mut self.sweep {
            sweep.amend(frame, &f);
        }
    }
    fn times(&mut self, compute: Compute) -> &mut Rolling {
        match compute {
            Compute::Gpu => &mut self.gpu_times,
            Compute::Cpu => &mut self.cpu_times,
        }
    }
}

/// Whether a metric holds plain numbers, which curves and heatmaps are made of.
pub(crate) fn is_scalar(d: &RunDetail, id: i32) -> bool {
    d.metrics.iter().any(|m| m.id.0 == id && m.kind == MetricKind::Scalar)
}

/// Newest step that can be drawn. The run's own record trails it by a moment while it is live.
pub fn last_step(d: &RunDetail) -> i64 {
    d.watermarks.visible_step.or(d.run.last_step).unwrap_or(0)
}

fn has_state_filter(filter: &str) -> bool {
    trk_core::filter::parse(filter).is_ok_and(|terms| {
        terms.iter().any(|t| matches!(t, trk_core::filter::Term::Compare { column, .. } if column == "state"))
    })
}

/// Splits any `state` filter clauses (`state:...`, `state=...`, `state != ...`) from the rest.
fn split_state_terms(filter: &str) -> (String, Vec<String>) {
    let words: Vec<&str> = filter.split_whitespace().collect();
    let (mut kept, mut removed) = (Vec::new(), Vec::new());
    let mut i = 0;
    while i < words.len() {
        let w = words[i];
        if matches!(w, "state:" | "state=" | "state!=") && i + 1 < words.len() {
            removed.push(format!("{} {}", words[i], words[i + 1]));
            i += 2;
        } else if w.starts_with("state:") || w.starts_with("state=") || w.starts_with("state!=") {
            removed.push(w.to_owned());
            i += 1;
        } else if w == "state" && i + 2 < words.len() && matches!(words[i + 1], "=" | "!=") {
            removed.push(format!("{} {} {}", words[i], words[i + 1], words[i + 2]));
            i += 3;
        } else {
            kept.push(w);
            i += 1;
        }
    }
    (kept.join(" "), removed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{link::Align, panels::tests::detail};

    fn run() -> RunDetail {
        let mut names: Vec<String> = [
            "train/loss",
            "train/grad_norm",
            "optim/learning_rate",
            "throughput/mfu",
            "eval_dropless/bpb",
            "moe/drop_fraction",
        ]
        .map(String::from)
        .to_vec();
        names.extend((0..48).map(|l| format!("grad/norm/stacked_blocks.{l}.attn.w_o")));
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let mut d = detail(&names);
        d.run.last_step = Some(393_216);
        d.watermarks.visible_step = Some(393_216);
        for (id, steps, abandoned) in [(4, [340_992, 356_480], Some(352_321)), (6, [390_251, 393_216], None)] {
            let v = serde_json::json!({
                "id": id, "run": 1, "number": id, "created_rev": 1, "started_at": 0, "run_name": "x",
                "inherited": false, "steps": steps, "abandoned_from": abandoned
            });
            d.attempts.push(serde_json::from_value(v).unwrap());
        }
        d
    }
    fn row(metric: i32, step: i64, attempt: i32, rewound: bool) -> Row {
        let hit = Hit { metric, step, writer: 72, attempt, value: f64::NAN, is_nan: true };
        Row { hit, metric: String::new(), writer: "r07/gpu3".into(), attempt, rewound }
    }

    #[test]
    fn a_jump_shows_the_step_rank_attempt_and_layer() {
        let d = run();
        let mut s = Scene { screen: Screen::Routing, heatmap: false, ..Scene::default() };
        s.jump(&row(7 + 31, 352_320, 4, true), &d);
        let v = s.viewport(&d);
        assert_eq!((s.screen, v.start, v.end), (Screen::Run, 352_070.0, 352_570.0));
        assert_eq!((s.view, s.band, s.writer), (ViewName::AllAttempts, BandMode::Ranks, Some(72)));
        assert_eq!((s.group.as_deref(), s.layer), (Some("grad/norm/stacked_blocks.N.attn.w_o"), Some(31)));
        assert!(s.heatmap);
        assert_eq!(s.pinned_metric, Some(38), "the layer gets a panel");

        // Without a rewind the view stays, except that a hidden attempt has to be shown.
        for (view, want) in [
            (ViewName::Lineage, ViewName::Lineage),
            (ViewName::AllAttempts, ViewName::AllAttempts),
            (ViewName::Execution, ViewName::Lineage),
        ] {
            let mut s = Scene { view, ..Scene::default() };
            s.jump(&row(1, 100, 2, false), &d);
            assert_eq!(s.view, want);
            assert_eq!((s.viewport(&d).start, s.viewport(&d).end), (0.0, 350.0), "clipped at zero");
            assert_eq!((s.group, s.pinned_metric), (None, None), "loss has a panel and no layers");
        }
    }

    #[test]
    fn markers_zoom_and_rewinds_show_every_attempt() {
        let d = run();
        let mut s = Scene::default();
        s.open_spike(&row(1, 352_315, 4, true).hit, &d);
        assert_eq!((s.viewport(&d).span(), s.band, s.view), (400.0, BandMode::Ranks, ViewName::Lineage));
        s.open_rewind(352_321, &d);
        let v = s.viewport(&d);
        assert_eq!((s.view, v.start, v.end), (ViewName::AllAttempts, 352_121.0, 352_521.0));
        s.reset_zoom();
        assert_eq!(s.viewport(&d), Viewport::full(393_216));
    }

    #[test]
    fn a_reset_is_for_the_screen_on_show() {
        let v = Some(Viewport::new(10.0, 20.0));
        for screen in Screen::ALL {
            let mut s = Scene { screen, zoom: v, window: Some([10, 20]), ..Scene::default() };
            (s.compare.zoom, s.traces.zoom, s.evals.zoom) = (v, Some(3), v);
            s.reset_view();
            let zoomed = [
                (Screen::Run, s.zoom.is_some()),
                (Screen::Routing, s.window.is_some()),
                (Screen::Compare, s.compare.zoom.is_some()),
                (Screen::Traces, s.traces.zoom.is_some()),
                (Screen::Evals, s.evals.zoom.is_some()),
            ];
            assert!(zoomed.iter().all(|(of, on)| *on == (*of != screen)), "{screen:?}: {zoomed:?}");
        }
    }

    #[test]
    fn a_metric_opens_where_it_is_drawn() {
        let layers = |what: &str| (0..4).map(|l| format!("moe/layer_{l}/{what}")).collect::<Vec<_>>();
        let names = [vec!["train/loss".to_owned()], layers("expert_counts"), layers("slot_counts"), layers("load")];
        let d = detail(&names.concat().iter().map(String::as_str).collect::<Vec<_>>());
        let after = |open: &dyn Fn(&mut Scene) -> bool| {
            let mut s = Scene { screen: Screen::Compare, heatmap: false, ..Scene::default() };
            let opened = open(&mut s);
            assert_eq!(opened, s.screen != Screen::Compare);
            (s.screen, s.pinned_metric, s.group, s.heatmap)
        };
        assert_eq!(after(&|s| s.open_metric(&d, 1)), (Screen::Run, Some(1), None, false));
        assert_eq!(after(&|s| s.open_metric(&d, 2)), (Screen::Routing, None, None, false));
        // Neither a curve nor what the routing screen shows.
        assert_eq!(after(&|s| s.open_metric(&d, 6)), (Screen::Compare, None, None, false));
        let key = |what: &str| format!("moe/layer_N/{what}");
        assert!(d.groups.iter().any(|g| g.key == key("load")), "{:?}", d.groups);
        assert_eq!(after(&|s| s.open_group(&d, &key("expert_counts"))), (Screen::Routing, None, None, false));
        assert_eq!(after(&|s| s.open_group(&d, &key("slot_counts"))), (Screen::Compare, None, None, false));
        let load = key("load");
        assert_eq!(after(&|s| s.open_group(&d, &load)), (Screen::Run, None, Some(load.clone()), true));
    }

    #[test]
    fn zooming_out_all_the_way_follows_the_run_again() {
        let mut d = run();
        let mut s = Scene::default();
        s.zoom_at(352_318.0, 0.5, &d);
        assert!(s.is_zoomed());
        let before = s.viewport(&d);
        d.watermarks.visible_step = Some(400_000);
        assert_eq!(s.viewport(&d), before, "new steps do not move a zoomed view");
        for _ in 0..9 {
            s.zoom_at(1.0, 1.2, &d);
        }
        assert!(!s.is_zoomed());
        assert_eq!(s.viewport(&d).end, 400_001.0);
        // One attempt only.
        s.view = ViewName::Execution;
        assert_eq!((s.viewport(&d).start, s.viewport(&d).end), (390_251.0, 393_217.0));
        s.pan(-1e9, &d);
        assert_eq!(s.viewport(&d).start, 390_251.0);
    }

    #[test]
    fn keys_cycle_and_toggle() {
        let mut s = Scene::default();
        let mut seen = vec![s.view];
        for _ in 0..3 {
            s.cycle_view();
            seen.push(s.view);
        }
        assert_eq!(seen, [ViewName::Lineage, ViewName::Execution, ViewName::AllAttempts, ViewName::Lineage]);
        s.writer = Some(7);
        s.toggle_band();
        assert_eq!((s.band, s.writer), (BandMode::Ranks, None));
        let mut seen = vec![(s.compute, s.compute())];
        for _ in 0..3 {
            s.cycle_compute();
            seen.push((s.compute, s.compute()));
        }
        let auto = (ComputePolicy::Auto, Compute::Gpu);
        assert_eq!(seen, [auto, (ComputePolicy::Gpu, Compute::Gpu), (ComputePolicy::Cpu, Compute::Cpu), auto]);
        s.routed.compute = Compute::Cpu;
        assert_eq!(s.compute(), Compute::Cpu, "where the last frame ran");
        s.routed.compute = Compute::Gpu;
        s.gpu_available = false;
        s.cycle_compute();
        assert_eq!((s.compute, s.compute()), (ComputePolicy::Auto, Compute::Cpu), "no GPU label without a GPU");
        assert!(!s.can_sweep());
    }

    #[test]
    fn layers_pin_and_unpin() {
        let d = run();
        let mut s =
            Scene { group: Some("grad/norm/stacked_blocks.N.attn.w_o".into()), layer: Some(31), ..Scene::default() };
        s.pin_layer(&d);
        assert_eq!(s.pinned_metric, Some(38));
        s.layer = Some(3);
        s.pin_layer(&d);
        assert_eq!(s.pinned_metric, Some(10));
        s.pin_layer(&d);
        assert_eq!(s.pinned_metric, None);
    }

    #[test]
    fn links_reproduce_the_view_and_another_run_starts_fresh() {
        let d = run();
        let mut s = Scene::open(Link::parse(
            "screen=run&run=marin-535b-hero&view=all&compute=cpu&theme=light&profiler=1&ranks=1",
        ));
        s.zoom_to(Viewport::around(352_318, 250), &d);
        s.group = Some("g.N.x".into());
        let copy = Scene::open(Link::parse(&s.link().write()));
        assert_eq!(copy.link(), s.link());
        assert_eq!(copy.viewport(&d), s.viewport(&d));
        assert!(copy.profiler && copy.compute == ComputePolicy::Cpu && copy.theme == Theme::Light);

        assert_eq!(Scene::open(Link::parse("run=x")).screen, Screen::Run);
        assert_eq!(Scene::open(Link::default()).screen, Screen::Runs);
        let r = Scene::open(Link::parse("screen=routing&run=x&step=10..20"));
        assert_eq!((r.window, r.is_zoomed()), (Some([10, 20]), false));

        s.open_anomalies("other", Kinds::Nans);
        assert!(!s.is_zoomed() && s.group.is_none() && s.writer.is_none());
        assert_eq!((s.screen, s.kinds, s.theme), (Screen::Routing, Kinds::Nans, Theme::Light));
        s.zoom_to(Viewport::around(100, 50), &d);
        s.open_run("other");
        assert!(s.is_zoomed(), "the same run keeps its zoom");
    }

    #[test]
    fn a_matrix_link_keeps_a_snapshot_for_each_run() {
        let open = |text: &str| Scene::open(Link::parse(&format!("screen=evals&{text}")));
        let pins = |s: &Scene| s.evals.runs.iter().map(|r| r.snapshot).collect::<Vec<_>>();
        for (text, want) in [
            ("runs=a,b", vec![None, None]),
            ("runs=a,b&snap=2", vec![Some(2); 2]),
            ("runs=a,b@10,c&snaps=2,,7", vec![Some(2), None, Some(7)]),
            // The baseline moves to the front, and its snapshot with it.
            ("runs=a,b&snaps=2,7&base=1", vec![Some(7), Some(2)]),
        ] {
            let s = open(text);
            assert_eq!((pins(&s), s.evals.errors.len()), (want, 0), "{text}");
            assert_eq!(s.snap, None, "a snapshot of one run is none of another's");
            let copy = Scene::open(Link::parse(&s.link().write()));
            assert_eq!((&copy.evals.runs, copy.link()), (&s.evals.runs, s.link()), "{text}");
        }
        assert_eq!(open("runs=a,b&snap=2").link().snap, Some(2));
        // What was asked for and cannot be had is said, not replaced by the newest.
        for text in ["runs=a,b&snaps=2", "runs=a,b&snaps=2,x", "snap=2"] {
            let s = open(text);
            assert!(s.evals.runs.is_empty() && s.evals.errors.len() == 1, "{text}: {:?}", s.evals.errors);
        }
    }

    #[test]
    fn comparisons_ledgers_and_queries_are_part_of_the_link() {
        let text = "screen=compare&runs=a,b&align=tokens&diff=all&delta=0&config=0&step=100..900&sql=1&sql_preset=1";
        let s = Scene::open(Link::parse(text));
        assert_eq!((s.compare.runs.len(), s.compare.align, s.compare.all_keys), (2, Align::Tokens, true));
        assert!(!s.compare.delta && !s.compare.config && s.compare.is_zoomed() && !s.is_zoomed());
        assert!(s.sql.open && s.sql.ask && s.sql.text == SQL_PRESETS[1].sql);
        assert_eq!(Scene::open(s.link()).link(), s.link());
        let written = s.link().write();
        for part in
            ["screen=compare", "runs=a,b", "align=tokens", "diff=all", "delta=0", "step=100..900", "sql_preset=1"]
        {
            assert!(written.contains(part), "{written}");
        }
        assert_eq!(Scene::open(Link::parse("runs=a,b")).screen, Screen::Compare);

        let mut s = Scene::open(Link::parse("run=x&ledger=1"));
        assert!(s.ledger && s.screen == Screen::Run && s.link().ledger && !s.sql.open);
        // A look at the anomalies closes it, and another run's says nothing about this one.
        s.open_anomalies("x", Kinds::Nans);
        assert!(!s.ledger);
        s.ledger = true;
        s.open_run("y");
        assert!(!s.ledger);
    }

    #[test]
    fn links_open_a_profile_and_a_comparison_of_episodes() {
        use trk_core::trace::Pick;
        let text = "screen=traces&run=marin-535b-hero&trace_step=352318&target=7&ref=median";
        let s = Scene::open(Link::parse(text));
        assert_eq!((s.screen, s.traces.step), (Screen::Traces, Some(352_318)));
        assert_eq!((s.traces.target, s.traces.reference), (Pick::Rank(7), Pick::Median));
        assert_eq!(Scene::open(s.link()).link(), s.link());
        let text = "screen=rollouts&run=prime-rl-grpo-32b&step=12400&status=fail&diff=1";
        let s = Scene::open(Link::parse(text));
        assert_eq!(
            (s.screen, s.rollouts.step, s.rollouts.status),
            (Screen::Rollouts, Some(12_400), Some(Status::Fail))
        );
        assert!(s.rollouts.diff);
        assert_eq!(Scene::open(s.link()).link(), s.link());
    }

    #[test]
    fn a_run_that_stands_in_gives_way_on_every_other_screen() {
        let d = run();
        let mut s = Scene { screen: Screen::Run, run: Some("dense".into()), ..Scene::default() };
        s.zoom_to(Viewport::around(352_318, 250), &d);
        s.group = Some("g.N.x".into());
        let home = s.link();
        s.go(Screen::Rollouts);
        s.stand_in("rl");
        assert_eq!((s.run.as_deref(), s.stands_in_for()), (Some("rl"), Some("dense")));
        assert!(!s.is_zoomed() && s.group.is_none());
        // Another one from the list, and it still leads back to where it began.
        s.stand_in("rl-2");
        assert_eq!((s.run.as_deref(), s.stands_in_for()), (Some("rl-2"), Some("dense")));
        s.go(Screen::Run);
        assert_eq!((s.link(), s.stands_in_for()), (home, None));

        s.go(Screen::Rollouts);
        s.stand_in("rl");
        s.keep_stand_in();
        s.go(Screen::Run);
        assert_eq!(s.run.as_deref(), Some("rl"));
        // Choosing a run oneself is no standing in.
        s.go(Screen::Rollouts);
        s.stand_in("rl-2");
        s.select_run("x");
        s.go(Screen::Run);
        assert_eq!(s.run.as_deref(), Some("x"));
    }

    #[test]
    fn a_spike_of_the_reward_leads_to_the_episodes_behind_it() {
        use trk_core::rollout::RolloutInfo;
        let mut d = detail(&["train/loss", "train/reward"]);
        d.rollouts = [100, 200].map(|step| RolloutInfo { step, ..RolloutInfo::default() }).to_vec();
        d.run.last_step = Some(300);
        d.watermarks.visible_step = Some(300);
        let at =
            |i: usize, step| Hit { metric: d.metrics[i].id.0, step, writer: 0, attempt: 1, value: 9.0, is_nan: false };
        let mut s = Scene { screen: Screen::Run, run: Some("rl".into()), ..Scene::default() };
        s.open_spike(&at(0, 190), &d);
        assert_eq!(s.screen, Screen::Run);
        s.open_spike(&at(1, 190), &d);
        assert_eq!((s.screen, s.rollouts.step, s.rollouts.status), (Screen::Rollouts, Some(200), Some(Status::Fail)));
        // A run that logged none has nothing to show.
        d.rollouts.clear();
        s.go(Screen::Run);
        s.open_spike(
            &Hit { metric: d.metrics[1].id.0, step: 190, writer: 0, attempt: 1, value: 9.0, is_nan: false },
            &d,
        );
        assert_eq!(s.screen, Screen::Run);
    }

    #[test]
    fn a_sweep_restores_the_view_and_reports() {
        let d = run();
        let mut s = Scene { screen: Screen::Run, ..Scene::default() };
        s.zoom_to(Viewport::around(352_318, 5_000), &d);
        let home = s.viewport(&d);
        s.start_sweep(home);
        let link = s.link();
        let mut frames = 0;
        for frame in 0.. {
            let Some(f) = s.sweep_frame(frame) else { break };
            assert_eq!((s.compute(), s.viewport(&d)), (f.compute, f.viewport));
            assert_eq!(s.link(), link, "the address does not flicker");
            let us = if f.compute == Compute::Gpu { 10.0 } else { 90.0 };
            s.record(frame, f.compute, Sample { compute_us: Some(us), ..Sample::default() });
            s.cycle_compute();
            frames += 1;
        }
        assert_eq!((frames, s.compute, s.viewport(&d)), (220, ComputePolicy::Auto, home));
        let r = s.swept().unwrap();
        assert_eq!((r.gpu.frames, r.cpu.frames, r.compute_speedup()), (100, 100, Some(9.0)));
        assert_eq!(s.gpu_times.stats().compute_us.unwrap().p50, 10.0);

        // It says nothing about another screen.
        s.screen = Screen::Compare;
        assert_eq!(s.swept(), None);
        s.screen = Screen::Run;

        // Leaving the run aborts a sweep without a result, and so does leaving the screen.
        for leave in [|s: &mut Scene| s.open_run("other"), |s: &mut Scene| s.go(Screen::Compare)] {
            s.start_sweep(home);
            s.sweep_frame(1000);
            assert_eq!(s.compute, ComputePolicy::Gpu);
            leave(&mut s);
            assert_eq!(s.sweep_frame(1001), None);
            assert!(s.swept().is_none() && s.sweep_progress().is_none() && s.compute == ComputePolicy::Auto);
        }
    }

    #[test]
    fn a_comparison_is_swept_like_a_run() {
        let runs = [run(), run()].map(std::sync::Arc::new);
        let axis = crate::compare::Axis::new(Align::Step, &runs);
        let mut s = Scene::open(Link::parse("screen=compare&runs=a,b&profiler=1&sweep=1"));
        assert_eq!((s.screen, s.can_sweep()), (Screen::Compare, true));
        s.compare.zoom_to(Viewport::new(1_000.0, 3_000.0), &axis);
        let home = s.compare.viewport(&axis);
        s.start_sweep(home);
        let link = s.link();
        for frame in 0.. {
            let Some(f) = s.sweep_frame(frame) else { break };
            assert_eq!((s.compute(), s.compare.viewport(&axis), s.is_zoomed()), (f.compute, f.viewport, false));
            assert_eq!(s.link(), link);
            s.record(frame, f.compute, Sample { compute_us: Some(1.0), ..Sample::default() });
        }
        assert_eq!((s.compare.viewport(&axis), s.swept().map(|r| r.cpu.frames)), (home, Some(100)));
    }

    #[test]
    fn the_brush_keeps_a_window_inside_the_run() {
        let d = run();
        let mut s = Scene::default();
        assert_eq!(s.window(&d), [380_000, 393_217]);
        s.set_window(900.4, 100.6, &d);
        assert_eq!(s.window(&d), [101, 900]);
        s.set_window(-50.0, 1e9, &d);
        assert_eq!(s.window(&d), [0, 393_217]);
        s.set_window(1e9, 1e9, &d);
        assert_eq!(s.window(&d), [393_216, 393_217]);
    }

    #[test]
    fn a_link_holds_the_crosshair_until_the_pointer_takes_it() {
        let mut s = Scene::open(Link::parse("screen=run&run=a&hover_step=352318"));
        s.point_at(None);
        assert_eq!(s.cursor, Some(352_318.5));
        assert_eq!(s.link().hover_step, Some(352_318));
        s.point_at(Some(7.0));
        assert_eq!((s.cursor, s.link().hover_step), (Some(7.0), None));
        s.point_at(None);
        assert_eq!(s.cursor, None, "the pointer has left, and the link's step does not come back");
        let mut s = Scene::open(Link::parse("run=a&hover_step=5"));
        s.select_run("b");
        s.point_at(None);
        assert_eq!(s.cursor, None);
    }

    #[test]
    fn active_fleet_toggles_filter_and_survives_link_round_trip() {
        let mut s =
            Scene { filter: "moe state=fin loss < 2.2".into(), sort: Sort::parse("loss_lst:desc"), ..Scene::default() };
        s.toggle_fleet();
        assert!(s.fleet);
        assert_eq!(s.sort, Sort::default(), "enabling fleet restores triage sort");
        assert_eq!(s.filter, "moe loss < 2.2 state:run,stale");
        let link = s.link();
        assert!(link.fleet);
        let reopened = Scene::open(Link::parse(&link.write()));
        assert!(reopened.fleet);
        assert_eq!(reopened.filter, "moe loss < 2.2 state:run,stale");
        s.toggle_fleet();
        assert!(!s.fleet);
        assert_eq!(s.filter, "moe loss < 2.2 state=fin", "prior state filter is restored");

        // Half-typed filters must not deactivate fleet mid-keystroke.
        s.toggle_fleet();
        assert!(s.fleet);
        s.filter = "state:run,stale loss <".into();
        s.sync_fleet_from_filter();
        assert!(s.fleet, "half-typed comparison keeps fleet active");

        // Replacing state filter deactivates fleet cleanly.
        s.filter = "state:fin".into();
        s.sync_fleet_from_filter();
        assert!(!s.fleet);

        // Links with a conflicting state filter deactivate fleet on open.
        let conflicting = Scene::open(Link::parse("fleet=1&q=state:fin"));
        assert!(!conflicting.fleet);
        assert_eq!(conflicting.filter, "state:fin");
    }

    #[test]
    fn a_link_to_a_sweep_opens_where_its_result_shows() {
        let s = Scene::open(Link::parse("sweep=1"));
        assert_eq!((s.screen, s.profiler), (Screen::Run, true));
        assert!(!s.link().sweep && s.link().profiler, "the address then shows the view, not another sweep");
    }

    #[test]
    fn settings_mode_preserves_screen_and_resets_defaults() {
        let mut s = Scene::open(Link::parse("screen=run&run=hero"));
        s.display_menu = true;
        s.open_settings();
        assert!(s.settings && !s.display_menu && s.screen == Screen::Run);
        assert!(!s.has_modified_settings());

        s.theme = Theme::Light;
        s.colormap = Colormap::Viridis;
        s.show_telemetry = true;
        s.snap = Some(42);
        s.settings_search = "snap".into();
        assert!(s.has_modified_settings());

        assert!(s.reset_settings_defaults(), "pinned snapshot is cleared on reset");
        assert!(!s.has_modified_settings());
        assert_eq!(
            (s.theme, s.colormap, s.compute, s.show_telemetry, s.help, s.snap),
            (Theme::Dark, Colormap::Inferno, ComputePolicy::Auto, false, false, None)
        );

        // Pinning snapshot alone marks Settings as modified on single-run screens, but not on Compare/Evals.
        s.snap = Some(99);
        assert!(s.has_modified_settings());
        s.screen = Screen::Compare;
        assert!(!s.has_modified_settings());
        assert!(!s.reset_settings_defaults(), "per-column Compare screen does not clear single-run snap");
        assert_eq!(s.snap, Some(99));
        s.screen = Screen::Run;
        s.snap = None;

        // CPU-only hosts (like Rune or WebGL) must not report compute=gpu from a link as modified.
        let mut cpu_only = Scene::open(Link::parse("compute=gpu"));
        cpu_only.gpu_available = false;
        assert!(!cpu_only.has_modified_settings());

        // Opening Settings mid-sweep ends the sweep cleanly and restores the chosen compute policy.
        let mut sweeping = Scene::open(Link::parse("screen=run&run=hero"));
        sweeping.start_sweep(Viewport::new(0.0, 100.0));
        assert!(sweeping.sweep_frame(1).is_some());
        assert!(!sweeping.has_modified_settings(), "temporary sweep backend does not count as modified");
        sweeping.open_settings();
        assert!(sweeping.sweep_progress().is_none(), "opening Settings ends an active sweep");
        assert_eq!(sweeping.chosen_compute(), ComputePolicy::Auto);
        sweeping.choose_compute(ComputePolicy::Cpu);
        assert_eq!(sweeping.chosen_compute(), ComputePolicy::Cpu);

        // Navigation methods leaving Settings must clear settings_search.
        s.open_settings();
        s.settings_search = "stale".into();
        s.go(Screen::Routing);
        assert!(!s.settings && s.settings_search.is_empty() && s.screen == Screen::Routing);

        s.open_settings();
        s.settings_search = "stale".into();
        s.open_run("other");
        assert!(!s.settings && s.settings_search.is_empty() && s.screen == Screen::Run);

        s.open_settings();
        s.settings_search = "stale".into();
        s.open_trace(100);
        assert!(!s.settings && s.settings_search.is_empty() && s.screen == Screen::Traces);

        s.open_settings();
        s.settings_search = "stale".into();
        s.open_rollouts(100, None);
        assert!(!s.settings && s.settings_search.is_empty() && s.screen == Screen::Rollouts);

        s.open_settings();
        s.settings_search = "stale".into();
        s.open_anomalies("other", Kinds::All);
        assert!(!s.settings && s.settings_search.is_empty() && s.screen == Screen::Routing);
    }
}
