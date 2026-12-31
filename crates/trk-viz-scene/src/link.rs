//! The state a link carries: `?screen=run&run=marin-535b-hero&view=all&step=352068..352568&ranks=1`.

use trk_core::api::ViewName;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Screen {
    #[default]
    Runs,
    Run,
    Routing,
}

/// Who fills the vertex buffers and textures.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Compute {
    #[default]
    Gpu,
    Cpu,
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
    pub compute: Option<Compute>,
    pub theme: Option<Theme>,
    pub profiler: bool,
    /// Starts the A/B sweep once the run is on screen. Not part of the links trk writes for a view.
    pub sweep: bool,
    /// Step the crosshair starts at, until the pointer takes it.
    pub hover_step: Option<i64>,
    /// Pinned snapshot.
    pub snap: Option<i64>,
    pub filter: Option<String>,
    pub sort: Option<String>,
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
            let (key, v) = pair.split_once('=').unwrap_or((pair, ""));
            let v = decode(v);
            let text = || (!v.is_empty()).then(|| v.clone());
            match key {
                "screen" => {
                    l.screen = match v.as_str() {
                        "runs" | "1" => Some(Screen::Runs),
                        "run" | "2" => Some(Screen::Run),
                        "routing" | "3" => Some(Screen::Routing),
                        _ => None,
                    }
                }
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
                }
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
                "compute" => {
                    l.compute = match v.as_str() {
                        "gpu" => Some(Compute::Gpu),
                        "cpu" => Some(Compute::Cpu),
                        _ => None,
                    }
                }
                "gpu" => l.compute = flag(&v).map(|on| if on { Compute::Gpu } else { Compute::Cpu }),
                "theme" => {
                    l.theme = match v.as_str() {
                        "dark" => Some(Theme::Dark),
                        "light" => Some(Theme::Light),
                        _ => None,
                    }
                }
                "profiler" => l.profiler = flag(&v) == Some(true),
                "sweep" => l.sweep = flag(&v) == Some(true),
                "hover_step" => l.hover_step = v.parse().ok().filter(|s: &i64| *s >= 0),
                "snap" => l.snap = v.parse().ok(),
                "q" => l.filter = text(),
                "sort" => l.sort = text(),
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
            put("screen", ["runs", "run", "routing"][s as usize]);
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
            put("compute", ["gpu", "cpu"][v as usize]);
        }
        if let Some(v) = self.theme {
            put("theme", ["dark", "light"][v as usize]);
        }
        if self.profiler {
            put("profiler", "1");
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
        if self.webgl {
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
            compute: Some(Compute::Cpu),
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
            compute: Some(Compute::Gpu),
            theme: Some(Theme::Dark),
            profiler: true,
            sweep: true,
            hover_step: Some(352_318),
            snap: Some(1428),
            filter: Some("lr <= 3e-4 loss < 2.2".into()),
            sort: Some("loss_lst:asc".into()),
            webgl: true,
        };
        assert_eq!(Link::parse(&l.write()), l, "{}", l.write());
        assert_eq!(Link::default().write(), "");
    }

    #[test]
    fn nonsense_is_ignored() {
        assert_eq!(
            Link::parse("?screen=9&view=x&step=5..1&step=a..b&layer=q&hover_step=-4&sweep=maybe&zoom=3&&=&%=1&run="),
            Link::default()
        );
        assert_eq!(Link::parse("run=%zz%4").run.as_deref(), Some("%zz%4"));
    }
}
