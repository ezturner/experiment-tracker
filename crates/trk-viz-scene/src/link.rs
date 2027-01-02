//! The state a link carries: `?screen=run&run=marin-535b-hero&view=all&step=352068..352568&ranks=1`.

use crate::evals::EvalMode;
use trk_core::{
    api::{SQL_PRESETS, ViewName},
    rollout::Status,
    trace::Pick,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Screen {
    #[default]
    Runs,
    Run,
    Routing,
    Compare,
    Traces,
    Rollouts,
    Evals,
}

impl Screen {
    pub const ALL: [Self; 7] =
        [Self::Runs, Self::Run, Self::Routing, Self::Compare, Self::Traces, Self::Rollouts, Self::Evals];
    pub fn word(self) -> &'static str {
        ["runs", "run", "routing", "compare", "traces", "rollouts", "evals"][self as usize]
    }
    pub fn name(self) -> &'static str {
        ["Runs", "Curves", "Routing", "Compare", "Traces", "Rollouts", "Evals"][self as usize]
    }
    /// Compact label for narrow viewports so the top bar never wraps.
    pub fn short_name(self) -> &'static str {
        ["Runs", "Crv", "MoE", "Cmp", "Trc", "RL", "Eval"][self as usize]
    }
    /// Whether this screen exposes contextual toggles in the top-bar `Display` popover.
    pub fn has_display_options(self) -> bool {
        matches!(self, Self::Run | Self::Routing | Self::Compare | Self::Evals)
    }
    /// The key that opens it.
    pub fn digit(self) -> usize {
        self as usize + 1
    }
    fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|x| x.word() == s || x.digit().to_string() == s)
    }
    /// Screens about one run.
    pub fn has_run(self) -> bool {
        !matches!(self, Self::Runs | Self::Compare | Self::Evals)
    }
}

/// What lines up when runs are compared.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Align {
    Step,
    /// Steps since the last one the runs have in common.
    #[default]
    Fork,
    /// Tokens trained on, for runs whose steps differ in size.
    Tokens,
}

impl Align {
    pub const ALL: [Self; 3] = [Self::Step, Self::Fork, Self::Tokens];
    pub fn word(self) -> &'static str {
        ["step", "fork", "tokens"][self as usize]
    }
}

/// Who fills the vertex buffers and textures of a frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Compute {
    #[default]
    Gpu,
    Cpu,
}

/// Who is to do so. `Auto` leaves it to [`crate::router`], frame by frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ComputePolicy {
    #[default]
    Auto,
    Gpu,
    Cpu,
}

impl ComputePolicy {
    pub const ALL: [Self; 3] = [Self::Auto, Self::Gpu, Self::Cpu];
    pub fn word(self) -> &'static str {
        ["auto", "gpu", "cpu"][self as usize]
    }
}

impl From<Compute> for ComputePolicy {
    fn from(c: Compute) -> Self {
        match c {
            Compute::Gpu => Self::Gpu,
            Compute::Cpu => Self::Cpu,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Theme {
    #[default]
    Dark,
    Light,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BandMode {
    #[default]
    Bands,
    Ranks,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Kinds {
    #[default]
    All,
    Spikes,
    Nans,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Colormap {
    #[default]
    Inferno,
    Viridis,
    /// log₂ of the ratio to the layer mean.
    LogRatio,
}

impl Colormap {
    pub const ALL: [Self; 3] = [Self::Inferno, Self::Viridis, Self::LogRatio];
    pub fn name(self) -> &'static str {
        match self {
            Self::Inferno => "Inferno",
            Self::Viridis => "Viridis",
            Self::LogRatio => "LogRatio",
        }
    }
}

/// `None` leaves the default alone.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Link {
    pub screen: Option<Screen>,
    pub project: Option<String>,
    pub run: Option<String>,
    pub view: Option<ViewName>,
    pub steps: Option<[i64; 2]>,
    pub band: Option<BandMode>,
    pub heatmap: Option<bool>,
    pub tree: Option<bool>,
    /// Layer group key and layer.
    pub group: Option<String>,
    pub layer: Option<i32>,
    pub kinds: Option<Kinds>,
    pub colormap: Option<Colormap>,
    pub compute: Option<ComputePolicy>,
    pub theme: Option<Theme>,
    pub profiler: bool,
    /// Shows the developer render telemetry footer (hidden by default; opt-in via Settings).
    pub telemetry: bool,
    /// Starts the A/B sweep once the run is on screen. Not part of the links trk writes for a view.
    pub sweep: bool,
    /// Step the crosshair starts at, until the pointer takes it.
    pub hover_step: Option<i64>,
    /// Pinned snapshot.
    pub snap: Option<i64>,
    /// One for each of `runs`, where they are pinned to different ones. Empty follows the run.
    pub snaps: Vec<String>,
    pub filter: Option<String>,
    pub sort: Option<String>,
    /// Active Fleet morning-coffee triage preset on Screen 1.
    pub fleet: bool,
    /// Runs to compare, the baseline first.
    pub runs: Vec<String>,
    pub align: Option<Align>,
    /// Shows every configuration key and not only the ones that differ.
    pub all_keys: Option<bool>,
    pub delta: Option<bool>,
    pub config: Option<bool>,
    /// Step of the profile on the fifth screen, the ranks compared there, and its coloring.
    pub trace_step: Option<i64>,
    pub ref_step: Option<i64>,
    pub target: Option<Pick>,
    pub reference: Option<Pick>,
    pub absolute: Option<bool>,
    /// Step, episodes and comparison on the sixth.
    pub step: Option<i64>,
    pub status: Option<Status>,
    pub episode: Option<i64>,
    pub healthy: Option<bool>,
    /// Screen 7 (`7:Evals`) mode, baseline column index, selected benchmark, and drawer toggle.
    pub eval_mode: Option<EvalMode>,
    pub base: Option<usize>,
    pub bench: Option<String>,
    pub eval_drawer: Option<bool>,
    /// Opens the run's integrity ledger.
    pub ledger: bool,
    /// Opens the SQL drawer, and runs this preset in it.
    pub sql: bool,
    pub sql_preset: Option<usize>,
    /// Force the WebGL2 renderer, to see the fallback in a browser that has WebGPU.
    pub webgl: bool,
}

pub fn view_name(v: ViewName) -> &'static str {
    match v {
        ViewName::Lineage => "lineage",
        ViewName::Execution => "exec",
        ViewName::AllAttempts => "all",
    }
}

fn decode(s: &str) -> String {
    let (b, mut out, mut i) = (s.as_bytes(), Vec::with_capacity(s.len()), 0);
    while i < b.len() {
        let hex = |i: usize| b.get(i).and_then(|c| (*c as char).to_digit(16));
        match (b[i], hex(i + 1), hex(i + 2)) {
            (b'%', Some(hi), Some(lo)) => {
                out.push((hi * 16 + lo) as u8);
                i += 2;
            }
            (b'+', ..) => out.push(b' '),
            (c, ..) => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn flag(v: &str) -> Option<bool> {
    match v {
        "" | "1" | "true" | "on" | "yes" => Some(true),
        "0" | "false" | "off" | "no" => Some(false),
        _ => None,
    }
}

impl Link {
    /// Reads a query string with or without its `?`. Anything it does not understand is skipped, so
    /// an old link still opens.
    pub fn parse(query: &str) -> Self {
        let mut l = Self::default();
        for pair in query.trim_start_matches('?').split('&').filter(|p| !p.is_empty()) {
            let (key, raw) = pair.split_once('=').unwrap_or((pair, ""));
            let v = decode(raw);
            let text = || (!v.is_empty()).then(|| v.clone());
            match key {
                "screen" => l.screen = Screen::parse(&v),
                "project" => l.project = text(),
                "run" => l.run = text(),
                "view" => {
                    l.view = match v.as_str() {
                        "lineage" => Some(ViewName::Lineage),
                        "exec" | "execution" => Some(ViewName::Execution),
                        "all" | "all_attempts" => Some(ViewName::AllAttempts),
                        _ => None,
                    }
                }
                "step" => {
                    let range = v.split_once("..").and_then(|(a, b)| Some([a.parse().ok()?, b.parse().ok()?]));
                    l.steps = range.filter(|[a, b]: &[i64; 2]| *a >= 0 && a < b);
                    l.step = v.parse().ok().filter(|s: &i64| *s >= 0);
                }
                "trace_step" => l.trace_step = v.parse().ok().filter(|s: &i64| *s >= 0),
                "ref_step" => l.ref_step = v.parse().ok().filter(|s: &i64| *s >= 0),
                // The median of all ranks is a reference, but nobody's profile.
                "target" => l.target = Pick::parse(&v).ok().filter(|p| *p != Pick::Median),
                "ref" => l.reference = Pick::parse(&v).ok(),
                "mode" => {
                    l.absolute = match v.as_str() {
                        "abs" => Some(true),
                        "diff" => Some(false),
                        _ => None,
                    };
                    if let Some(m) = EvalMode::parse(&v) {
                        l.eval_mode = Some(m);
                    }
                }
                "eval_mode" => l.eval_mode = EvalMode::parse(&v),
                "base" => l.base = v.parse().ok(),
                "bench" => l.bench = text(),
                "drawer" | "eval_drawer" => l.eval_drawer = flag(&v),
                "status" => l.status = Status::parse(&v),
                "ep" => l.episode = v.trim_start_matches('#').parse().ok(),
                "ranks" => l.band = flag(&v).map(|on| if on { BandMode::Ranks } else { BandMode::Bands }),
                "band" => {
                    l.band = match v.as_str() {
                        "ranks" => Some(BandMode::Ranks),
                        "env" | "bands" => Some(BandMode::Bands),
                        _ => None,
                    }
                }
                "heatmap" => l.heatmap = flag(&v),
                "tree" => l.tree = flag(&v),
                "group" => l.group = text(),
                "layer" => l.layer = v.parse().ok(),
                "kind" => {
                    l.kinds = match v.as_str() {
                        "all" => Some(Kinds::All),
                        "spike" => Some(Kinds::Spikes),
                        "nan" => Some(Kinds::Nans),
                        _ => None,
                    }
                }
                "map" => l.colormap = Colormap::ALL.into_iter().find(|m| m.name().eq_ignore_ascii_case(&v)),
                "compute" => l.compute = ComputePolicy::ALL.into_iter().find(|c| c.word() == v),
                "gpu" => l.compute = flag(&v).map(|on| if on { ComputePolicy::Gpu } else { ComputePolicy::Cpu }),
                "theme" => {
                    l.theme = match v.as_str() {
                        "dark" => Some(Theme::Dark),
                        "light" => Some(Theme::Light),
                        _ => None,
                    }
                }
                "profiler" => l.profiler = flag(&v) == Some(true),
                "telemetry" => l.telemetry = flag(&v) == Some(true),
                "sweep" => l.sweep = flag(&v) == Some(true),
                "hover_step" => l.hover_step = v.parse().ok().filter(|s: &i64| *s >= 0),
                "snap" => l.snap = v.parse().ok(),
                "snaps" => l.snaps = v.split(',').map(str::to_owned).collect(),
                "q" => l.filter = text(),
                "sort" => l.sort = text(),
                "fleet" => l.fleet = flag(&v) == Some(true),
                // Split first: a comma inside a name is written `%2C`.
                "runs" => l.runs = raw.split(',').map(decode).filter(|r| !r.is_empty()).collect(),
                "align" => l.align = Align::ALL.into_iter().find(|a| a.word() == v),
                "diff" => {
                    l.healthy = flag(&v);
                    l.all_keys = match v.as_str() {
                        "changed" => Some(false),
                        "all" => Some(true),
                        _ => None,
                    }
                }
                "delta" => l.delta = flag(&v),
                "config" => l.config = flag(&v),
                "ledger" => l.ledger = flag(&v) == Some(true),
                "sql" => l.sql = flag(&v) == Some(true),
                "sql_preset" => l.sql_preset = v.parse().ok().filter(|i| *i < SQL_PRESETS.len()),
                "renderer" => l.webgl = v == "webgl2",
                _ => {}
            }
        }
        l
    }

    /// The query string, without `?`. Defaults are left out.
    pub fn write(&self) -> String {
        let mut out: Vec<String> = vec![];
        let mut put = |k: &str, v: &str| {
            // `:` and `,` are legal in a query and far easier to read as they are.
            let v = trk_viz_data::client::encode(v).replace("%3A", ":").replace("%2F", "/").replace("%2C", ",");
            out.push(format!("{k}={v}"));
        };
        let on = |b: bool| if b { "1" } else { "0" };
        if let Some(s) = self.screen {
            put("screen", s.word());
        }
        for (k, v) in [("project", &self.project), ("run", &self.run)] {
            if let Some(v) = v {
                put(k, v);
            }
        }
        if let Some(v) = self.view {
            put("view", view_name(v));
        }
        if let Some([a, b]) = self.steps {
            put("step", &format!("{a}..{b}"));
        }
        for (k, v) in
            [("trace_step", self.trace_step), ("ref_step", self.ref_step), ("step", self.step), ("ep", self.episode)]
        {
            if let Some(v) = v {
                put(k, &v.to_string());
            }
        }
        for (k, v) in [("target", self.target), ("ref", self.reference)] {
            if let Some(v) = v {
                put(k, &v.to_string());
            }
        }
        if let Some(v) = self.absolute {
            put("mode", if v { "abs" } else { "diff" });
        }
        if let Some(v) = self.status {
            put("status", v.as_str());
        }
        if let Some(v) = self.healthy {
            put("diff", on(v));
        }
        if let Some(b) = self.band {
            put("ranks", on(b == BandMode::Ranks));
        }
        if let Some(v) = self.heatmap {
            put("heatmap", on(v));
        }
        if let Some(v) = self.tree {
            put("tree", on(v));
        }
        if let Some(v) = &self.group {
            put("group", v);
        }
        if let Some(v) = self.layer {
            put("layer", &v.to_string());
        }
        if let Some(v) = self.kinds {
            put("kind", ["all", "spike", "nan"][v as usize]);
        }
        if let Some(v) = self.colormap {
            put("map", &v.name().to_lowercase());
        }
        if let Some(v) = self.compute {
            put("compute", v.word());
        }
        if let Some(v) = self.theme {
            put("theme", ["dark", "light"][v as usize]);
        }
        if self.profiler {
            put("profiler", "1");
        }
        if self.telemetry {
            put("telemetry", "1");
        }
        if self.sweep {
            put("sweep", "1");
        }
        if let Some(v) = self.hover_step {
            put("hover_step", &v.to_string());
        }
        if let Some(v) = self.snap {
            put("snap", &v.to_string());
        }
        for (k, v) in [("q", &self.filter), ("sort", &self.sort)] {
            if let Some(v) = v {
                put(k, v);
            }
        }
        if self.fleet {
            put("fleet", "1");
        }
        if let Some(v) = self.align {
            put("align", v.word());
        }
        if let Some(v) = self.all_keys {
            put("diff", if v { "all" } else { "changed" });
        }
        for (k, v) in [("delta", self.delta), ("config", self.config)] {
            if let Some(v) = v {
                put(k, on(v));
            }
        }
        if let Some(v) = self.eval_mode {
            put("eval_mode", v.word());
        }
        if let Some(v) = self.base {
            put("base", &v.to_string());
        }
        if let Some(v) = &self.bench {
            put("bench", v);
        }
        if let Some(v) = self.eval_drawer {
            put("eval_drawer", on(v));
        }
        for (k, v) in [("ledger", self.ledger), ("sql", self.sql)] {
            if v {
                put(k, "1");
            }
        }
        if let Some(v) = self.sql_preset {
            put("sql_preset", &v.to_string());
        }
        if !self.runs.is_empty() {
            let names: Vec<String> = self.runs.iter().map(|r| trk_viz_data::client::encode(r)).collect();
            out.push(format!("runs={}", names.join(",")));
        }
        if !self.snaps.is_empty() {
            out.push(format!("snaps={}", self.snaps.join(",")));
        }
        if self.webgl {
            let mut put = |k: &str, v: &str| out.push(format!("{k}={v}"));
            put("renderer", "webgl2");
        }
        out.join("&")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_documented_link_parses() {
        let l = Link::parse(
            "?screen=run&run=marin-535b-hero&view=all&compute=cpu&theme=light&profiler=1&ranks=1&heatmap=1",
        );
        let want = Link {
            screen: Some(Screen::Run),
            run: Some("marin-535b-hero".into()),
            view: Some(ViewName::AllAttempts),
            compute: Some(ComputePolicy::Cpu),
            theme: Some(Theme::Light),
            profiler: true,
            band: Some(BandMode::Ranks),
            heatmap: Some(true),
            ..Link::default()
        };
        assert_eq!(l, want);
        assert_eq!(Link::parse("band=ranks&gpu=off&screen=3").band, Some(BandMode::Ranks));
    }

    #[test]
    fn links_to_profiles_and_rollouts_parse() {
        let l = Link::parse("?screen=traces&run=marin-535b-hero&trace_step=352318&target=7&ref=median");
        assert_eq!((l.screen, l.trace_step), (Some(Screen::Traces), Some(352_318)));
        assert_eq!((l.target, l.reference), (Some(Pick::Rank(7)), Some(Pick::Median)));
        assert_eq!(Link::parse("target=gpu:12&ref=gpu:3").target, Some(Pick::Rank(12)));
        // Nobody's profile.
        assert_eq!(Link::parse("target=median").target, None);
        let l = Link::parse("?screen=rollouts&run=prime-rl-grpo-32b&step=12400&status=fail&diff=1");
        assert_eq!((l.screen, l.step, l.steps), (Some(Screen::Rollouts), Some(12_400), None));
        assert_eq!((l.status, l.healthy, l.all_keys), (Some(Status::Fail), Some(true), None));
        assert_eq!(Link::parse(&l.write()), l);
        // The same words on the fourth screen mean something else.
        let l = Link::parse("diff=all&step=1..9");
        assert_eq!((l.healthy, l.all_keys, l.step, l.steps), (None, Some(true), None, Some([1, 9])));
        assert!(Screen::ALL.into_iter().all(|s| Link::parse(&format!("screen={}", s.digit())).screen == Some(s)));
    }

    #[test]
    fn every_field_survives_a_round_trip() {
        let l = Link {
            screen: Some(Screen::Routing),
            project: Some("east".into()),
            run: Some("a b/ü&=".into()),
            view: Some(ViewName::Execution),
            steps: Some([352_068, 352_568]),
            band: Some(BandMode::Bands),
            heatmap: Some(false),
            tree: Some(false),
            group: Some("grad/norm/stacked_blocks.N.attn.w_o".into()),
            layer: Some(31),
            kinds: Some(Kinds::Nans),
            colormap: Some(Colormap::LogRatio),
            compute: Some(ComputePolicy::Gpu),
            theme: Some(Theme::Dark),
            profiler: true,
            telemetry: true,
            sweep: true,
            hover_step: Some(352_318),
            snap: Some(1428),
            snaps: vec!["3".into(), String::new()],
            filter: Some("lr <= 3e-4 loss < 2.2".into()),
            sort: Some("loss_lst:asc".into()),
            fleet: true,
            runs: vec!["a,b".into(), "c d".into()],
            align: Some(Align::Tokens),
            all_keys: Some(true),
            delta: Some(false),
            config: Some(false),
            trace_step: Some(352_318),
            ref_step: Some(350_000),
            target: Some(Pick::Rank(7)),
            reference: Some(Pick::Median),
            absolute: Some(true),
            step: None,
            status: Some(Status::Fail),
            episode: Some(1042),
            healthy: None,
            eval_mode: Some(EvalMode::ZScore),
            base: Some(1),
            bench: Some("eval/math/math_500".into()),
            eval_drawer: Some(false),
            ledger: true,
            sql: true,
            sql_preset: Some(2),
            webgl: true,
        };
        assert_eq!(Link::parse(&l.write()), l, "{}", l.write());
        assert_eq!(Link::default().write(), "");
    }

    #[test]
    fn a_comparison_is_a_link() {
        let l =
            Link::parse("screen=compare&runs=marin-535b-hero,marin-535b-fork-lr2e4&align=fork&diff=changed&delta=1");
        assert_eq!((l.screen, l.align, l.all_keys), (Some(Screen::Compare), Some(Align::Fork), Some(false)));
        assert_eq!((l.runs.len(), l.runs[1].as_str(), l.delta), (2, "marin-535b-fork-lr2e4", Some(true)));
        assert!(l.write().contains("runs=marin-535b-hero,marin-535b-fork-lr2e4"));
    }

    #[test]
    fn evals_links_round_trip() {
        let l = Link::parse(
            "screen=evals&runs=v2-parent@390000,hero,fork@396000&base=1&group=math&mode=zscore&sort=delta_asc&bench=eval/math/math_500&drawer=0",
        );
        assert_eq!(l.screen, Some(Screen::Evals));
        assert_eq!(l.runs, ["v2-parent@390000", "hero", "fork@396000"]);
        assert_eq!(l.base, Some(1));
        assert_eq!(l.group.as_deref(), Some("math"));
        assert_eq!(l.eval_mode, Some(EvalMode::ZScore));
        assert_eq!(l.sort.as_deref(), Some("delta_asc"));
        assert_eq!(l.bench.as_deref(), Some("eval/math/math_500"));
        assert_eq!(l.eval_drawer, Some(false));
        assert_eq!(Link::parse(&l.write()), l, "{}", l.write());
    }

    #[test]
    fn nonsense_is_ignored() {
        assert_eq!(
            Link::parse(
                "?screen=9&view=x&step=5..1&step=a..b&layer=q&hover_step=-4&sweep=maybe&zoom=3&&=&%=1&run=&align=left&diff=x&runs=,&sql_preset=3"
            ),
            Link::default()
        );
        assert_eq!(Link::parse("run=%zz%4").run.as_deref(), Some("%zz%4"));
    }
}
