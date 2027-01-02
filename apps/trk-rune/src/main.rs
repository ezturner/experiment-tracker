//! Native desktop Experiment Tracker UI powered by `anomalyco/rune` and `trk-viz-scene`.

#![forbid(unsafe_code)]

mod chart;
mod chrome;
mod compare;
mod evals;
mod rollouts;
mod routing;
mod run;
mod runs;
mod settings;
mod state;
mod theme;
mod traces;

use clap::Parser;
use rune::{App, AppSpec, Cx, El, col};
use state::{AppState, DataSource, LaunchConfig};
use std::path::PathBuf;
use std::time::Duration;
use theme::Colors;
use trk_viz_scene::{
    Link,
    link::{Screen, Theme},
};

/// trk's native Rune desktop UI.
#[derive(Parser, Debug)]
#[command(
    name = "trk-rune",
    version,
    about = "Native wireframe desktop UI for Experiment Tracker (anomalyco/rune)",
    after_help = "Rune headless flags (--snap, --tree, --script, --settle, --size, --scale, --scene, etc.) are forwarded directly to Rune."
)]
struct Args {
    /// Server to read from.
    #[arg(long, env = "TRK_SERVER", default_value = "http://127.0.0.1:8080")]
    server: String,
    /// Token of a server that asks for one.
    #[arg(long, env = "TRK_TOKEN", hide_env_values = true)]
    token: Option<String>,
    /// Read a data directory directly, without any server.
    #[arg(long, env = "TRK_DIR", value_name = "DIR")]
    dir: Option<PathBuf>,
    /// Initial screen: runs, run, routing, compare, traces, rollouts, or evals.
    #[arg(long)]
    screen: Option<String>,
    /// Initial project name.
    #[arg(long)]
    project: Option<String>,
    /// Initial run name.
    #[arg(long)]
    run: Option<String>,
    /// Any other part of a link, e.g. `view=all&theme=light&fleet=1`.
    #[arg(long, env = "TRK_LINK", value_name = "QUERY")]
    link: Option<String>,
}

/// Splits process CLI arguments into `(trk_args_for_clap, rune_args_for_headless_or_host)`.
fn split_cli_args(raw: impl IntoIterator<Item = String>) -> (Vec<String>, Vec<String>) {
    const VALUE_FLAGS: [&str; 7] = ["--server", "--token", "--dir", "--screen", "--project", "--run", "--link"];
    const BOOL_FLAGS: [&str; 4] = ["-h", "--help", "-V", "--version"];

    let mut iter = raw.into_iter();
    let program = iter.next().unwrap_or_else(|| "trk-rune".to_owned());
    let mut trk_args = vec![program];
    let mut rune_args = Vec::new();

    while let Some(arg) = iter.next() {
        if BOOL_FLAGS.contains(&arg.as_str()) {
            trk_args.push(arg);
            continue;
        }
        if VALUE_FLAGS.contains(&arg.as_str()) {
            trk_args.push(arg);
            if let Some(val) = iter.next() {
                trk_args.push(val);
            }
            continue;
        }
        if VALUE_FLAGS.iter().any(|f| arg.starts_with(&format!("{f}="))) {
            trk_args.push(arg);
            continue;
        }
        rune_args.push(arg);
    }
    (trk_args, rune_args)
}

fn build_launch_config(args: Args) -> LaunchConfig {
    let query = args.link.as_deref().map_or("", |l| l.split_once('?').map_or(l, |(_, q)| q));
    let mut link = Link::parse(query);
    if let Some(screen) = args.screen {
        let parsed = Link::parse(&format!("screen={screen}"));
        link.screen = parsed.screen.or(link.screen);
    }
    link.project = args.project.or(link.project);
    link.run = args.run.or(link.run);

    let source = match args.dir {
        Some(dir) => DataSource::Dir(dir),
        None => DataSource::Http { server: args.server, token: args.token },
    };
    LaunchConfig { source, link }
}

/// Top-level Rune view function. Pure & immutable over `&AppState`.
pub fn view(s: &AppState, cx: &mut Cx<AppState>) -> El {
    cx.keyboard_focus_only();
    let c = Colors::of(s.scene.theme);

    let mut root = col().key("trk-root").w_full().h_full().fill(c.bg_canvas).child(chrome::top_bar(s, &c));

    if let Some(picker) = chrome::project_picker_bar(s, &c) {
        root = root.child(picker);
    }
    if let Some(problem) = chrome::problem_bar(s, &c) {
        root = root.child(problem);
    }

    if s.scene.settings {
        root = root.child(settings::view(s, &c));
    } else {
        if let Some(display) = chrome::display_panel(s, &c) {
            root = root.child(display);
        }
        let screen_el = match s.scene.screen {
            Screen::Runs => runs::view(s, &c),
            Screen::Run => run::view(s, &c),
            Screen::Routing => routing::view(s, &c),
            Screen::Compare => compare::view(s, &c),
            Screen::Traces => traces::view(s, &c),
            Screen::Rollouts => rollouts::view(s, &c),
            Screen::Evals => evals::view(s, &c),
        };
        root = root.child(screen_el);
        if let Some(sql) = chrome::sql_drawer(s, &c) {
            root = root.child(sql);
        }
    }

    if let Some(footer) = chrome::footer(s, &c) {
        root = root.child(footer);
    }
    if let Some(help) = chrome::help_bar(s, &c) {
        root = root.child(help);
    }
    root
}

type SceneEntry = (&'static str, fn(&mut AppState));

/// Named scenes for Rune's `--scene <name>` headless snapshots.
const SCENES: &[SceneEntry] = &[
    ("light", |s| {
        s.scene.theme = Theme::Light;
        s.mark_dirty();
    }),
    ("fleet", |s| {
        s.go(Screen::Runs);
        if !s.scene.fleet {
            s.toggle_fleet();
        }
    }),
    ("run", |s| {
        s.go(Screen::Run);
    }),
    ("ledger", |s| {
        s.go(Screen::Run);
        s.scene.ledger = true;
        s.mark_dirty();
    }),
    ("routing", |s| {
        s.go(Screen::Routing);
    }),
    ("compare", |s| {
        s.go(Screen::Compare);
    }),
    ("traces", |s| {
        s.go(Screen::Traces);
    }),
    ("rollouts", |s| {
        s.go(Screen::Rollouts);
    }),
    ("evals", |s| {
        s.go(Screen::Evals);
    }),
    ("sql", |s| {
        if !s.scene.sql.open {
            s.toggle_sql();
        }
    }),
    ("settings", |s| {
        s.go(Screen::Run);
        s.scene.open_settings();
        s.mark_dirty();
    }),
    ("settings-shortcuts", |s| {
        s.go(Screen::Run);
        s.scene.open_settings();
        s.scene.settings_pane = trk_viz_scene::scene::SettingsPane::Shortcuts;
        s.mark_dirty();
    }),
    ("settings-env", |s| {
        s.go(Screen::Run);
        s.scene.open_settings();
        s.scene.settings_pane = trk_viz_scene::scene::SettingsPane::Environment;
        s.mark_dirty();
    }),
    ("settings-light", |s| {
        s.go(Screen::Run);
        s.scene.theme = Theme::Light;
        s.scene.colormap = trk_viz_scene::link::Colormap::LogRatio;
        s.scene.open_settings();
        s.mark_dirty();
    }),
    ("display", |s| {
        s.go(Screen::Run);
        s.scene.display_menu = true;
        s.scene.close_settings();
        s.mark_dirty();
    }),
];

pub fn build_app(state: AppState) -> App<AppState> {
    let spec = AppSpec::<AppState> {
        min_size: Some((960.0, 600.0)),
        setup: Some(state::setup),
        poll: Some(state::poll),
        on_key: Some(state::on_key),
        scenes: SCENES,
        ..AppSpec::without_init("trk", (1440.0, 900.0), view)
    };
    App::new_with(spec, move || state).app_id("trk-rune").settle_ready(Duration::from_secs(15), |s| s.is_settled())
}

fn main() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "warn,wgpu_hal=error,wgpu_core=error".into());
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).init();

    let (trk_args, rune_args) = split_cli_args(std::env::args());
    let args = Args::parse_from(trk_args);
    let config = build_launch_config(args);

    let state = match AppState::from_config(config) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("trk-rune: {e}");
            std::process::exit(1);
        }
    };

    build_app(state).args(rune_args).run();
}

#[cfg(test)]
mod tests {
    use super::*;
    use rune::{Env, Key, KeyEvent, Mods, Runtime};
    use std::sync::OnceLock;
    use std::time::Instant;
    use trk_store::{Mode, Store, StoreConfig, seed};

    fn seeded_dir() -> &'static std::path::Path {
        static DIR: OnceLock<tempfile::TempDir> = OnceLock::new();
        DIR.get_or_init(|| {
            let dir = tempfile::tempdir().expect("tempdir");
            tokio::runtime::Runtime::new().expect("tokio").block_on(async {
                let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.expect("open store");
                seed::marin(&store, seed::SeedConfig { runs: 16, steps: 4096 }).await.expect("seed marin");
                store.close().await.expect("close store");
            });
            dir
        })
        .path()
    }

    fn make_runtime(link: Link) -> Runtime<AppState> {
        let cfg = LaunchConfig { source: DataSource::Dir(seeded_dir().to_path_buf()), link };
        let state = AppState::from_config(cfg).expect("open seeded store");
        state.session.disable_watch();
        let env = Env { system_dark: true, scale: 1.0 };
        build_app(state).headless_runtime((1440.0, 900.0), env)
    }

    fn drive_until_settled(rt: &mut Runtime<AppState>) {
        let deadline = Instant::now() + Duration::from_secs(20);
        rt.frame(0.0);
        while !rt.state.is_settled() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for session to settle on {:?}",
                rt.state.scene.screen
            );
            std::thread::sleep(Duration::from_millis(5));
            rt.frame(0.016);
        }
        // One extra frame so derived UI elements are laid out cleanly.
        rt.frame(0.016);
    }

    fn press_key(rt: &mut Runtime<AppState>, key: Key, mods: Mods) {
        rt.key(KeyEvent { key, mods });
        rt.frame(0.016);
    }

    fn click(rt: &mut Runtime<AppState>, key: &str) {
        let (x, y) = rt.find(key).unwrap_or_else(|| panic!("element `{key}` not found"));
        rt.pointer_move(x, y);
        rt.pointer_down(x, y);
        rt.pointer_up(x, y);
        rt.frame(0.016);
    }

    #[test]
    fn cli_partitioning_preserves_rune_and_trk_flags() {
        let raw = [
            "trk-rune",
            "--dir",
            "/tmp/data",
            "--snap",
            "out.png",
            "--screen=run",
            "--settle",
            "--size",
            "1440x900",
            "--link",
            "theme=light",
        ]
        .map(String::from);
        let (trk, rune_flags) = split_cli_args(raw);
        assert_eq!(trk, ["trk-rune", "--dir", "/tmp/data", "--screen=run", "--link", "theme=light"]);
        assert_eq!(rune_flags, ["--snap", "out.png", "--settle", "--size", "1440x900"]);
    }

    #[test]
    fn theme_toggle_settings_display_and_opt_in_telemetry_footer() {
        let mut rt = make_runtime(Link::default());
        drive_until_settled(&mut rt);
        assert_eq!(rt.state.scene.theme, Theme::Dark);
        // Footer is hidden by default until enabled in Settings → Developer.
        assert!(rt.find("footer").is_none(), "render telemetry footer must be hidden by default");

        // Toggle theme via Shift+T shortcut.
        let shift = Mods { shift: true, ..Mods::default() };
        press_key(&mut rt, Key::Text("T".into()), shift);
        assert_eq!(rt.state.scene.theme, Theme::Light);

        // Open full-page Option A Settings via top-bar Settings button, switch back to Dark, enable telemetry footer.
        click(&mut rt, "btn-settings");
        rt.frame(0.3);
        assert!(rt.find("settings-page").is_some(), "full-page settings mounted");
        assert!(rt.find("btn-display").is_none(), "Display ▾ must be hidden while in Settings mode");
        click(&mut rt, "set-theme-dark");
        rt.frame(0.3);
        assert_eq!(rt.state.scene.theme, Theme::Dark);
        click(&mut rt, "set-telemetry-toggle");
        rt.frame(0.3);
        assert!(rt.state.scene.show_telemetry);
        assert!(rt.find("footer").is_some(), "footer appears once render telemetry is enabled");
        press_key(&mut rt, Key::Escape, Mods::default());
        assert!(!rt.state.scene.settings);

        // Switch to Curves (`2`), open Display ▾ popover, toggle Bands -> Ranks & Heatmap Off.
        press_key(&mut rt, Key::Text("2".into()), Mods::default());
        drive_until_settled(&mut rt);
        rt.frame(0.3);
        click(&mut rt, "btn-display");
        rt.frame(0.3);
        assert!(rt.state.scene.display_menu, "clicking btn-display must set display_menu=true");
        assert!(rt.find("display-panel").is_some(), "display panel mounted on Curves");
        click(&mut rt, "disp-band-ranks");
        rt.frame(0.3);
        assert_eq!(rt.state.scene.band, trk_viz_scene::link::BandMode::Ranks);
        click(&mut rt, "disp-heat-off");
        rt.frame(0.3);
        assert!(!rt.state.scene.heatmap);
        press_key(&mut rt, Key::Escape, Mods::default());
        assert!(!rt.state.scene.display_menu);
    }

    #[test]
    fn screen_switching_fleet_filter_and_sql_drawer() {
        let mut rt = make_runtime(Link::default());
        drive_until_settled(&mut rt);
        assert_eq!(rt.state.scene.screen, Screen::Runs);
        assert!(!rt.state.derived.runs.shown.is_empty(), "seeded runs loaded");

        // Toggle Active Fleet via button click.
        click(&mut rt, "btn-active-fleet");
        assert!(rt.state.scene.fleet);
        assert!(rt.state.scene.filter.contains("state:run,stale"));
        assert!(rt.find("fleet-triage-strip").is_some(), "inline fleet triage strip mounted");

        // Reset filter & fleet via Esc.
        press_key(&mut rt, Key::Escape, Mods::default());
        assert!(!rt.state.scene.fleet);
        assert!(rt.state.scene.filter.is_empty());

        // Type into the filter input and verify runs narrow live.
        let before_count = rt.state.derived.runs.shown.len();
        click(&mut rt, "runs-filter-input");
        for ch in "marin-535b-hero".chars() {
            press_key(&mut rt, Key::Text(ch.to_string()), Mods::default());
        }
        assert_eq!(rt.state.scene.filter, "marin-535b-hero");
        assert!(rt.state.derived.runs.shown.len() < before_count);
        assert!(!rt.state.derived.runs.shown.is_empty());
        // Esc blurs filter input, then second Esc resets filter.
        press_key(&mut rt, Key::Escape, Mods::default());
        press_key(&mut rt, Key::Escape, Mods::default());
        assert!(rt.state.scene.filter.is_empty());

        // Toggle SQL drawer with Shift+S and close with Esc.
        let shift = Mods { shift: true, ..Mods::default() };
        press_key(&mut rt, Key::Text("S".into()), shift);
        assert!(rt.state.scene.sql.open);
        assert!(rt.find("sql-drawer").is_some(), "SQL drawer mounted");
        press_key(&mut rt, Key::Escape, Mods::default());
        assert!(!rt.state.scene.sql.open);

        // Switch screens 1..7 via keyboard shortcuts.
        for (digit, expected) in [
            ("2", Screen::Run),
            ("3", Screen::Routing),
            ("4", Screen::Compare),
            ("5", Screen::Traces),
            ("6", Screen::Rollouts),
            ("7", Screen::Evals),
            ("1", Screen::Runs),
        ] {
            press_key(&mut rt, Key::Text(digit.into()), Mods::default());
            assert_eq!(rt.state.scene.screen, expected);
        }
    }

    #[test]
    fn real_seeded_store_renders_runs_curves_routing_and_compare() {
        let mut rt = make_runtime(Link::default());
        drive_until_settled(&mut rt);

        // Screen 1: real seeded runs are visible in virtualized table.
        let total_runs = rt.state.derived.runs.shown.len();
        assert!(total_runs >= 16, "expected >= 16 seeded runs, got {total_runs}");
        assert!(rt.find("runs-table-header").is_some());

        // Switch to Screen 2 (Run): verify real overview curves + docked heatmap + ledger drawer.
        press_key(&mut rt, Key::Text("2".into()), Mods::default());
        drive_until_settled(&mut rt);
        assert!(rt.state.derived.run.detail.is_some());
        assert!(!rt.state.derived.run.panels.is_empty(), "overview panels populated");
        assert!(
            rt.state.derived.run.panels.iter().any(|p| p.strip.as_ref().is_some_and(|st| !st.rows.is_empty())),
            "at least one panel has real curve buckets"
        );
        assert!(rt.find("overview-plot-grid").is_some());

        // Open Run Integrity Ledger via `i` key.
        press_key(&mut rt, Key::Text("i".into()), Mods::default());
        drive_until_settled(&mut rt);
        assert!(rt.state.scene.ledger);
        assert!(rt.state.derived.run.ledger.is_some());
        assert!(rt.find("ledger-drawer").is_some());

        // Cycle view mode via `v` key; Rune runs CPU kernels so compute stays CPU even after `g`.
        press_key(&mut rt, Key::Text("v".into()), Mods::default());
        assert_eq!(rt.state.scene.view, trk_core::api::ViewName::Execution);
        assert_eq!(rt.state.scene.compute(), trk_viz_scene::link::Compute::Cpu);
        press_key(&mut rt, Key::Text("g".into()), Mods::default());
        assert_eq!(rt.state.scene.compute(), trk_viz_scene::link::Compute::Cpu);

        // Switch to Screen 3 (Routing) and verify MoE matrix + anomalies.
        press_key(&mut rt, Key::Text("3".into()), Mods::default());
        drive_until_settled(&mut rt);
        assert!(rt.find("routing-kpi-strip").is_some());
        assert!(rt.state.derived.routing.matrix.is_some(), "MoE routing matrix loaded");

        // Switch to Screen 4 (Compare) and verify default pair + delta panels.
        press_key(&mut rt, Key::Text("4".into()), Mods::default());
        drive_until_settled(&mut rt);
        assert!(rt.state.derived.compare.versus.is_some(), "compare versus loaded");
        assert!(!rt.state.derived.compare.panels.is_empty(), "compare panels populated");
        assert!(rt.find("compare-plot-grid").is_some());

        // Switch to Screen 5 (Traces) and verify rank bars + flame diff.
        press_key(&mut rt, Key::Text("5".into()), Mods::default());
        drive_until_settled(&mut rt);
        assert!(rt.state.derived.traces.summary.is_some(), "trace summary loaded");
        assert!(rt.state.derived.traces.flame.is_some(), "flame diff loaded");

        // Switch to Screen 6 (Rollouts) and verify stand-in RL run + episode list + transcript.
        press_key(&mut rt, Key::Text("6".into()), Mods::default());
        drive_until_settled(&mut rt);
        assert!(rt.state.derived.rollouts.page.is_some(), "rollouts page loaded");
        assert!(rt.state.derived.rollouts.episode.is_some(), "rollout transcript loaded");

        // Switch to Screen 7 (7:Evals) and verify Marin triple, hash drift, scorecard & progression drawer.
        press_key(&mut rt, Key::Text("7".into()), Mods::default());
        drive_until_settled(&mut rt);
        let m = rt.state.derived.evals.matrix.as_ref().expect("eval matrix loaded");
        assert!(m.rows.len() >= 30, "expected >= 30 eval benchmarks, got {}", m.rows.len());
        assert_eq!(m.total_hash_drifts, 1, "fork has 1 drifted eval harness hash");
        assert!(rt.find("evals-scorecard-row").is_some(), "scorecard row mounted");
        assert!(rt.find("evals-progression-drawer").is_some(), "progression drawer mounted");

        // Toggle mode to z-σ and sort to Worst ↓ via toolbar buttons.
        click(&mut rt, "eval-mode-zscore");
        assert_eq!(rt.state.scene.evals.mode, trk_viz_scene::evals::EvalMode::ZScore);
        click(&mut rt, "eval-sort-delta_asc");
        assert_eq!(rt.state.scene.evals.sort, trk_viz_scene::evals::EvalSort::WorstFirst);
    }

    #[test]
    fn switching_projects_clears_state_without_crashing_and_syncs_fleet_filter() {
        use trk_core::{AttemptSpec, WriterSpec, api::CreateRun};

        let dir = tempfile::tempdir().expect("tempdir");
        tokio::runtime::Runtime::new().expect("tokio").block_on(async {
            let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.expect("open store");
            seed::marin(&store, seed::SeedConfig { runs: 6, steps: 4096 }).await.expect("seed east");
            // Second smaller project with 1 run (must not crash or leak `east` runs).
            let small = store.runs.ensure_project("small", "small").await.expect("small proj").id;
            let run = trk_core::RunId(
                store
                    .create_run(small, CreateRun { name: "solo-run".into(), ..CreateRun::default() })
                    .await
                    .expect("solo run")
                    .run_id,
            );
            let att = store.create_attempt(run, AttemptSpec::default()).await.expect("att").attempt_id;
            let w = store
                .runs
                .register_writer(run, &WriterSpec { label: "r0".into(), rank: Some(0), ..WriterSpec::default() })
                .await
                .expect("writer")
                .id
                .0;
            let body = serde_json::from_value(serde_json::json!({
                "attempt": att,
                "writer": w,
                "seq": 1,
                "series": [{ "metric": "train/loss", "steps": [0, 100], "values": [2.0, 1.5] }]
            }))
            .unwrap();
            store.append_json(small, run, body).await.expect("append");
            store.close().await.expect("close");
        });

        let cfg = LaunchConfig { source: DataSource::Dir(dir.path().to_path_buf()), link: Link::default() };
        let state = AppState::from_config(cfg).expect("open two-project store");
        let mut rt = build_app(state).headless_runtime((1440.0, 900.0), Env { system_dark: true, scale: 1.0 });
        drive_until_settled(&mut rt);
        assert_eq!(rt.state.scene.project.as_deref(), Some("east"));
        assert!(
            !rt.state.derived.status.routed_text.contains("GPU"),
            "landing screen footer must report CPU, got: {}",
            rt.state.derived.status.routed_text
        );

        // Visit 5:Traces and 6:Rollouts in `east` so their project file lists are cached before switching.
        press_key(&mut rt, Key::Text("5".into()), Mods::default());
        drive_until_settled(&mut rt);
        press_key(&mut rt, Key::Text("6".into()), Mods::default());
        drive_until_settled(&mut rt);
        press_key(&mut rt, Key::Text("1".into()), Mods::default());
        drive_until_settled(&mut rt);

        // Blocking 4: turning on Active Fleet and editing filter to `state:fin` must turn Fleet off.
        click(&mut rt, "btn-active-fleet");
        assert!(rt.state.scene.fleet);
        rt.state.filter_edit = rune::TextEdit::new("state:fin");
        rt.state.scene.filter = "state:fin".into();
        rt.state.scene.sync_fleet_from_filter();
        rt.state.mark_dirty();
        rt.frame(0.016);
        assert!(!rt.state.scene.fleet, "editing filter to state:fin must turn Active Fleet off");
        assert!(rt.find("fleet-triage-strip").is_none());

        // Blocking 1 & 2: type a half-typed invalid filter `lr <`, then switch to the smaller project `small`.
        rt.state.filter_edit = rune::TextEdit::new("lr <");
        rt.state.scene.filter = "lr <".into();
        rt.state.mark_dirty();
        rt.frame(0.016);

        click(&mut rt, "project-selector");
        assert!(rt.state.project_menu_open, "project picker should be open");
        rt.frame(0.3);
        click(&mut rt, "pick-proj-small");
        drive_until_settled(&mut rt);
        assert_eq!(rt.state.scene.project.as_deref(), Some("small"));
        assert_eq!(rt.state.derived.runs.shown.len(), 1, "must show only small's 1 run without OOB crash");

        // Opening 2:Run must open `solo-run`, not 404 on `east`'s `marin-535b-hero`.
        press_key(&mut rt, Key::Text("2".into()), Mods::default());
        drive_until_settled(&mut rt);
        assert_eq!(rt.state.scene.run.as_deref(), Some("solo-run"));
        assert!(rt.state.derived.status.problem.is_none(), "must not 404 on old project's run");

        // Opening 5:Traces and 6:Rollouts on `small` (no traces/rollouts) must never leak `east`'s runs.
        for (digit, screen_name) in [("5", "Traces"), ("6", "Rollouts")] {
            press_key(&mut rt, Key::Text(digit.into()), Mods::default());
            drive_until_settled(&mut rt);
            assert_eq!(
                rt.state.scene.run.as_deref(),
                Some("solo-run"),
                "{screen_name} leaked another project's run: {:?}",
                rt.state.scene.run
            );
            assert!(
                rt.state.derived.status.problem.is_none(),
                "{screen_name} produced an error after project switch: {:?}",
                rt.state.derived.status.problem
            );
        }

        // Opening 7:Evals on 1-run project `small` must not display `east`'s eval matrix.
        press_key(&mut rt, Key::Text("7".into()), Mods::default());
        rt.frame(0.05);
        assert!(
            rt.state.derived.evals.matrix.as_ref().is_none_or(|m| m.columns.iter().all(|c| c.name == "solo-run")),
            "must never leak east's eval matrix under small"
        );

        // Switch back to `east` and verify opening another run syncs `anomaly_filter_edit`.
        click(&mut rt, "project-selector");
        rt.frame(0.3);
        click(&mut rt, "pick-proj-east");
        drive_until_settled(&mut rt);
        press_key(&mut rt, Key::Text("3".into()), Mods::default());
        drive_until_settled(&mut rt);
        rt.state.anomaly_filter_edit = rune::TextEdit::new("loss");
        rt.state.scene.anomaly_filter = "loss".into();
        rt.state.mark_dirty();
        rt.frame(0.016);
        rt.state.scene.open_run("marin-535b-v2-parent");
        rt.state.mark_dirty();
        rt.frame(0.016);
        assert_eq!(rt.state.anomaly_filter_edit.text, rt.state.scene.anomaly_filter);
    }

    #[test]
    fn delayed_http_error_and_retry_show_problem_bar() {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut stream = stream;
                std::thread::spawn(move || {
                    let mut buf = [0u8; 4096];
                    let _ = stream.read(&mut buf);
                    std::thread::sleep(Duration::from_millis(350));
                    let _ =
                        write!(stream, "HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
                });
            }
        });

        let cfg = LaunchConfig { source: DataSource::Http { server: url, token: None }, link: Link::default() };
        let state = AppState::from_config(cfg).expect("build http client");
        let mut rt = build_app(state).headless_runtime((1440.0, 900.0), Env { system_dark: true, scale: 1.0 });

        let wait_problem = |rt: &mut Runtime<AppState>| {
            let deadline = Instant::now() + Duration::from_secs(10);
            while rt.find("problem-bar").is_none() {
                assert!(Instant::now() < deadline, "problem-bar never appeared on delayed 401");
                std::thread::sleep(Duration::from_millis(10));
                rt.frame(0.02);
            }
        };

        wait_problem(&mut rt);
        assert!(rt.find("btn-retry").is_some());
        rt.frame(0.3);
        click(&mut rt, "btn-retry");
        wait_problem(&mut rt);
    }

    #[test]
    fn connection_error_shows_problem_bar_and_reappears_after_retry() {
        let cfg = LaunchConfig {
            source: DataSource::Http { server: "http://127.0.0.1:1".into(), token: None },
            link: Link::default(),
        };
        let state = AppState::from_config(cfg).expect("build http client");
        let mut rt = build_app(state).headless_runtime((1440.0, 900.0), Env { system_dark: true, scale: 1.0 });

        let wait_problem = |rt: &mut Runtime<AppState>| {
            let deadline = Instant::now() + Duration::from_secs(10);
            while rt.find("problem-bar").is_none() {
                assert!(Instant::now() < deadline, "problem-bar never appeared on connection failure");
                std::thread::sleep(Duration::from_millis(10));
                rt.frame(0.05);
            }
        };

        wait_problem(&mut rt);
        assert!(rt.find("btn-retry").is_some());
        click(&mut rt, "btn-retry");
        // After Retry Now on a still-dead server, problem-bar must reappear.
        wait_problem(&mut rt);
    }

    #[test]
    fn curves_zoom_pan_marks_and_anomaly_jumps() {
        let mut rt = make_runtime(Link::parse("run=marin-535b-hero"));
        drive_until_settled(&mut rt);
        assert_eq!(rt.state.scene.screen, Screen::Run);
        assert!(!rt.state.scene.is_zoomed());
        let full_span = rt.state.derived.run.full.span();

        // Zoom in via compact button `btn-zoom-in`.
        click(&mut rt, "btn-zoom-in");
        rt.frame(0.3);
        assert!(rt.state.scene.is_zoomed(), "clicking btn-zoom-in must zoom Curves");
        let z1 = rt.state.derived.run.viewport;
        assert!(z1.span() < full_span * 0.6, "viewport span shrank: {} vs {}", z1.span(), full_span);

        // Pan right and left via arrow keys.
        press_key(&mut rt, Key::Right, Mods::default());
        let z_right = rt.state.derived.run.viewport;
        assert!(z_right.start > z1.start, "Right arrow must pan forward");
        press_key(&mut rt, Key::Left, Mods::default());
        let z_left = rt.state.derived.run.viewport;
        assert!(z_left.start < z_right.start, "Left arrow must pan backward");

        // Zoom in further with `+` key, then zoom out with `-` key, then reset with `0`.
        press_key(&mut rt, Key::Text("+".into()), Mods::default());
        let z2 = rt.state.derived.run.viewport;
        assert!(z2.span() < z_left.span(), "`+` key must zoom in");
        press_key(&mut rt, Key::Text("-".into()), Mods::default());
        let z3 = rt.state.derived.run.viewport;
        assert!(z3.span() > z2.span(), "`-` key must zoom out");
        press_key(&mut rt, Key::Text("0".into()), Mods::default());
        assert!(!rt.state.scene.is_zoomed(), "`0` key must reset zoom");

        // Clicking rewind mark switches to AllAttempts and zooms around the rewind step.
        if rt.find("btn-rewind-mark-0").is_some() {
            rt.frame(0.3);
            click(&mut rt, "btn-rewind-mark-0");
            assert_eq!(rt.state.scene.view, trk_core::api::ViewName::AllAttempts);
            assert!(rt.state.scene.is_zoomed());
        }

        // Clicking anomaly count chip jumps straight to Screen 3 filtered to NaNs.
        assert!(rt.find("btn-anom-nans").is_some(), "marin-535b-hero has NaNs chip");
        rt.frame(0.3);
        click(&mut rt, "btn-anom-nans");
        assert_eq!(rt.state.scene.screen, Screen::Routing);
        assert_eq!(rt.state.scene.kinds, trk_viz_scene::link::Kinds::Nans);
    }

    #[test]
    fn trust_pill_reports_anomaly_for_frozen_loss_and_dirty_git_without_opening_ledger() {
        use trk_core::{
            AttemptSpec, WriterSpec,
            api::{CreateRun, Verdict},
        };
        use trk_store::{Mode, Store, StoreConfig};

        let dir = tempfile::tempdir().expect("tempdir");
        tokio::runtime::Runtime::new().expect("tokio").block_on(async {
            let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.expect("open store");
            let proj = store.runs.ensure_project("audit", "audit").await.expect("proj").id;
            let run = trk_core::RunId(
                store
                    .create_run(
                        proj,
                        CreateRun { name: "frozen-dirty".into(), git_dirty: true, ..CreateRun::default() },
                    )
                    .await
                    .expect("run")
                    .run_id,
            );
            let att = store.create_attempt(run, AttemptSpec::default()).await.expect("att").attempt_id;
            let w = store
                .runs
                .register_writer(run, &WriterSpec { label: "r0".into(), rank: Some(0), ..WriterSpec::default() })
                .await
                .expect("writer")
                .id
                .0;
            let steps: Vec<i64> = (1000..2500).collect();
            let values: Vec<f64> = vec![2.0; steps.len()];
            let body = serde_json::from_value(serde_json::json!({
                "attempt": att,
                "writer": w,
                "seq": 1,
                "series": [{ "metric": "train/loss", "steps": steps, "values": values }]
            }))
            .unwrap();
            store.append_json(proj, run, body).await.expect("append");
            store.close().await.expect("close");
        });

        let cfg = LaunchConfig {
            source: DataSource::Dir(dir.path().to_path_buf()),
            link: Link::parse("project=audit&run=frozen-dirty"),
        };
        let state = AppState::from_config(cfg).expect("open store");
        let mut rt = build_app(state).headless_runtime((1440.0, 900.0), Env { system_dark: true, scale: 1.0 });
        drive_until_settled(&mut rt);

        assert_eq!(rt.state.scene.screen, Screen::Run);
        assert!(!rt.state.scene.ledger, "ledger starts closed");
        assert_eq!(rt.state.derived.run.hits_counts, (0, 0, 0), "no spikes or NaNs");
        let health = rt.state.derived.run.health.as_ref().expect("health fetched automatically on Curves");
        let detail = rt.state.derived.run.detail.as_ref().expect("detail loaded");
        assert_eq!(health.verdict(&detail.run, rt.state.now_ms), (Verdict::Anomaly, 2));

        let pill = trk_viz_scene::ledger::trust_pill(
            detail,
            Ok(Some(health.as_ref())),
            rt.state.session.hits_loaded(),
            0,
            0,
            rt.state.now_ms,
        );
        assert_eq!(pill.label, "× Anomaly (2) · Ledger");
        assert_eq!(pill.tone, trk_viz_scene::ledger::Tone::Bad);
    }

    #[test]
    fn curves_context_bar_keeps_ledger_pill_inside_960px_zoomed_and_with_many_rewinds() {
        use trk_core::{AttemptSpec, WriterSpec, api::CreateRun};
        use trk_store::{Mode, Store, StoreConfig};

        // Case 1: hero run at minimum 960x600 window, zoomed in (shows Reset + fork + rewind + spikes + NaNs).
        let cfg = LaunchConfig {
            source: DataSource::Dir(seeded_dir().to_path_buf()),
            link: Link::parse("run=marin-535b-hero"),
        };
        let state = AppState::from_config(cfg).expect("open seeded store");
        let mut rt = build_app(state).headless_runtime((960.0, 600.0), Env { system_dark: true, scale: 1.0 });
        drive_until_settled(&mut rt);

        click(&mut rt, "btn-zoom-in");
        rt.frame(0.3);
        assert!(rt.state.scene.is_zoomed());
        assert!(rt.find("btn-reset-zoom").is_some(), "Reset visible at 960x600");
        let (lx, ly) = rt.find("btn-ledger").expect("btn-ledger present at 960x600 zoomed");
        assert!(lx > 0.0 && lx < 960.0 && ly > 0.0 && ly < 600.0, "btn-ledger center ({lx}, {ly}) escaped 960x600");
        click(&mut rt, "btn-ledger");
        assert!(rt.state.scene.ledger, "btn-ledger must remain clickable at 960x600 zoomed");

        // Case 2: a run with 12 rewinds at 960x600 and 1440x900 must collapse rewinds and keep btn-ledger inside.
        let dir = tempfile::tempdir().expect("tempdir");
        tokio::runtime::Runtime::new().expect("tokio").block_on(async {
            let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.expect("open store");
            let proj = store.runs.ensure_project("rew", "rew").await.expect("proj").id;
            let run = trk_core::RunId(
                store
                    .create_run(proj, CreateRun { name: "many-rewinds".into(), ..CreateRun::default() })
                    .await
                    .expect("run")
                    .run_id,
            );
            let w = store
                .runs
                .register_writer(run, &WriterSpec { label: "r0".into(), rank: Some(0), ..WriterSpec::default() })
                .await
                .expect("writer")
                .id
                .0;
            for i in 0..13i64 {
                let spec =
                    AttemptSpec { resume_step: if i == 0 { None } else { Some(i * 100) }, ..AttemptSpec::default() };
                let att = store.create_attempt(run, spec).await.expect("att").attempt_id;
                let steps: Vec<i64> = (i * 100..(i + 1) * 100 + 20).collect();
                let values: Vec<f64> = steps.iter().map(|s| 2.0 - (*s as f64) * 1e-4).collect();
                let body = serde_json::from_value(serde_json::json!({
                    "attempt": att,
                    "writer": w,
                    "seq": i + 1,
                    "series": [{ "metric": "train/loss", "steps": steps, "values": values }]
                }))
                .unwrap();
                store.append_json(proj, run, body).await.expect("append");
            }
            store.close().await.expect("close");
        });

        for (w, h) in [(960.0f32, 600.0f32), (1440.0, 900.0)] {
            let cfg = LaunchConfig {
                source: DataSource::Dir(dir.path().to_path_buf()),
                link: Link::parse("project=rew&run=many-rewinds"),
            };
            let state = AppState::from_config(cfg).expect("open store");
            let mut rt = build_app(state).headless_runtime((w, h), Env { system_dark: true, scale: 1.0 });
            drive_until_settled(&mut rt);

            let (lx, ly) = rt.find("btn-ledger").expect("btn-ledger present with 12 rewinds");
            assert!(lx > 0.0 && lx < w && ly > 0.0 && ly < h, "btn-ledger ({lx}, {ly}) escaped {w}x{h}");
            let (tx, _) = rt.find("btn-toggle-tree").expect("Tree toggle present");
            let (zx, _) = rt.find("btn-zoom-in").expect("Zoom button present");
            assert!(tx < zx && zx < lx, "expected Tree ({tx}) < Zoom ({zx}) < Ledger ({lx})");
            click(&mut rt, "btn-ledger");
            assert!(rt.state.scene.ledger, "btn-ledger must be clickable with 12 rewinds at {w}x{h}");
        }
    }

    #[test]
    fn option_a_settings_panes_search_reset_and_key_guard() {
        for (w, h) in [(960.0f32, 600.0f32), (1440.0, 900.0)] {
            let cfg = LaunchConfig {
                source: DataSource::Dir(seeded_dir().to_path_buf()),
                link: Link::parse("run=marin-535b-hero"),
            };
            let state = AppState::from_config(cfg).expect("open seeded store");
            let mut rt = build_app(state).headless_runtime((w, h), Env { system_dark: true, scale: 1.0 });
            drive_until_settled(&mut rt);
            assert_eq!(rt.state.scene.screen, Screen::Run);
            let before_heatmap = rt.state.scene.heatmap;
            let before_band = rt.state.scene.band;
            let before_tree = rt.state.scene.tree;

            // Open full-page Option A Settings from Curves.
            click(&mut rt, "btn-settings");
            rt.frame(0.3);
            assert!(rt.state.scene.settings);
            assert_eq!(rt.state.scene.screen, Screen::Run, "origin screen preserved");
            assert!(rt.find("settings-page").is_some());
            assert!(rt.find("btn-display").is_none(), "Display hidden in Settings mode");

            // Guard hidden-screen shortcuts while Settings is open.
            for ch in ["h", "b", "i", "[", "+"] {
                press_key(&mut rt, Key::Text(ch.into()), Mods::default());
            }
            assert_eq!(rt.state.scene.heatmap, before_heatmap, "h must not mutate hidden Curves");
            assert_eq!(rt.state.scene.band, before_band, "b must not mutate hidden Curves");
            assert!(!rt.state.scene.ledger, "i must not open hidden Ledger");
            assert_eq!(rt.state.scene.tree, before_tree, "[ must not toggle hidden Tree");
            assert!(!rt.state.scene.is_zoomed(), "+ must not zoom hidden Curves");

            // Modify settings (including snapshot pin) and verify Reset Modified restores defaults.
            click(&mut rt, "set-cmap-LogRatio");
            rt.frame(0.3);
            assert_eq!(rt.state.scene.colormap, trk_viz_scene::link::Colormap::LogRatio);
            assert!(rt.find("btn-settings-reset").is_some());
            click(&mut rt, "btn-settings-reset");
            rt.frame(0.3);
            assert_eq!(rt.state.scene.colormap, trk_viz_scene::link::Colormap::Inferno);

            // Pinning a snapshot counts as modified and Reset Modified unpins it.
            click(&mut rt, "nav-sub-workspace");
            rt.frame(0.3);
            let (_, snap_y) = rt.find("setting-row-Snapshot Pinning").expect("Snapshot row present");
            assert!(snap_y < h, "clicking Workspace & Snapshot scrolls row into view at {w}x{h} (y={snap_y})");
            click(&mut rt, "set-snap-toggle");
            rt.frame(0.3);
            assert!(rt.state.scene.snap.is_some());
            assert!(rt.state.scene.has_modified_settings());
            click(&mut rt, "nav-sub-appearance");
            rt.frame(0.3);
            click(&mut rt, "btn-settings-reset");
            rt.frame(0.3);
            assert!(rt.state.scene.snap.is_none(), "Reset Modified clears pinned snapshot");
            assert!(!rt.state.scene.has_modified_settings());

            // Switch panes via left rail.
            click(&mut rt, "nav-settings-shortcuts");
            rt.frame(0.3);
            assert_eq!(rt.state.scene.settings_pane, trk_viz_scene::scene::SettingsPane::Shortcuts);
            click(&mut rt, "nav-settings-env");
            rt.frame(0.3);
            assert_eq!(rt.state.scene.settings_pane, trk_viz_scene::scene::SettingsPane::Environment);
            assert!(rt.find("btn-env-copy-cli").is_some());
            assert!(rt.find("btn-env-copy-mcp").is_some());

            // `/` focuses search bar; searching "mcp" surfaces copyable MCP snippet; 2-press Escape clears then exits.
            press_key(&mut rt, Key::Text("/".into()), Mods::default());
            for ch in "mcp".chars() {
                press_key(&mut rt, Key::Text(ch.to_string()), Mods::default());
            }
            assert_eq!(rt.state.scene.settings_search, "mcp");
            assert!(rt.find("settings-search-results").is_some());
            assert!(rt.find("btn-env-copy-mcp").is_some(), "search covers MCP snippets");
            press_key(&mut rt, Key::Escape, Mods::default()); // clears search + blurs in one press
            assert!(rt.state.scene.settings);
            assert!(rt.state.scene.settings_search.is_empty());
            assert!(rt.state.settings_search_edit.text.is_empty());

            // Closing via Back button clears both scene.settings_search and settings_search_edit (no desync on reopen).
            press_key(&mut rt, Key::Text("/".into()), Mods::default());
            for ch in "heatmap".chars() {
                press_key(&mut rt, Key::Text(ch.to_string()), Mods::default());
            }
            assert_eq!(rt.state.settings_search_edit.text, "heatmap");
            click(&mut rt, "btn-settings-back");
            rt.frame(0.3);
            assert!(!rt.state.scene.settings);
            assert!(rt.state.scene.settings_search.is_empty());
            assert!(rt.state.settings_search_edit.text.is_empty(), "Back button syncs settings_search_edit");

            // Reopen, focus search, type, and close with Ctrl+, directly while search has focus.
            click(&mut rt, "btn-settings");
            rt.frame(0.3);
            assert!(rt.state.settings_search_edit.text.is_empty());
            press_key(&mut rt, Key::Text("/".into()), Mods::default());
            for ch in "theme".chars() {
                press_key(&mut rt, Key::Text(ch.to_string()), Mods::default());
            }
            press_key(&mut rt, Key::Text(",".into()), Mods { ctrl: true, ..Mods::default() });
            assert!(!rt.state.scene.settings, "Ctrl+, closes Settings even when search input is focused");
            assert!(rt.state.settings_search_edit.text.is_empty(), "Ctrl+, syncs settings_search_edit");
            assert_eq!(rt.state.scene.screen, Screen::Run);
        }
    }

    #[test]
    fn settings_clears_hidden_menus_and_escape_closes_project_menu_before_settings() {
        let dir = seeded_dir().to_path_buf();
        let cfg = LaunchConfig { source: DataSource::Dir(dir.clone()), link: Link::parse("run=marin-535b-hero") };
        let state = AppState::from_config(cfg).expect("open seeded store");
        let mut rt = build_app(state).headless_runtime((1280.0, 800.0), Env { system_dark: true, scale: 1.0 });
        drive_until_settled(&mut rt);

        // Ledger CLI for a direct --dir store emits --mode=file and --data=<dir>.
        click(&mut rt, "btn-ledger");
        rt.frame(0.3);
        let ledger = rt.state.derived.run.ledger.as_ref().expect("ledger built");
        assert!(ledger.cli.contains("--mode=file"), "expected --mode=file in `{}`", ledger.cli);
        assert!(
            ledger.cli.contains(&format!("--data={}", trk_viz_scene::ledger::shell_quote(&dir.display().to_string()))),
            "expected --data=<dir> in `{}`",
            ledger.cli
        );
        click(&mut rt, "btn-ledger");
        rt.frame(0.3);

        // Opening Settings while Runs' State menu is open must clear state_menu_open so a single Esc exits Settings.
        rt.state.go(Screen::Runs);
        rt.state.state_menu_open = true;
        rt.frame(0.3);
        press_key(&mut rt, Key::Text(",".into()), Mods::default());
        assert!(rt.state.scene.settings);
        assert!(!rt.state.state_menu_open, "opening Settings must dismiss hidden state menu");
        assert!(!rt.state.project_menu_open, "opening Settings must dismiss hidden project menu");
        press_key(&mut rt, Key::Escape, Mods::default());
        assert!(!rt.state.scene.settings, "single Escape must close Settings without being swallowed by hidden menu");

        // Opening the project menu *over* Settings: first Escape closes the menu, second Escape closes Settings.
        press_key(&mut rt, Key::Text(",".into()), Mods::default());
        assert!(rt.state.scene.settings);
        rt.state.project_menu_open = true;
        rt.frame(0.3);
        press_key(&mut rt, Key::Escape, Mods::default());
        assert!(!rt.state.project_menu_open, "first Escape closes project menu");
        assert!(rt.state.scene.settings, "Settings stays open after closing project menu");
        press_key(&mut rt, Key::Escape, Mods::default());
        assert!(!rt.state.scene.settings, "second Escape closes Settings");
    }
}
