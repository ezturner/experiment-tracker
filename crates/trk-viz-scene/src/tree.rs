//! The metric tree: 3,854 metrics as 258 rows in five sections.

use crate::panels::Panel;
use trk_core::{MetricKind, api::RunDetail, fold::GroupKind};
use trk_viz_data::series::Hit;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Section {
    Overview,
    Layers,
    Hardware,
    Eval,
    Other,
}

impl Section {
    pub const ALL: [Self; 5] = [Self::Overview, Self::Layers, Self::Hardware, Self::Eval, Self::Other];
    pub fn name(self) -> &'static str {
        match self {
            Self::Overview => "Overview",
            Self::Layers => "Layer Groups",
            Self::Hardware => "Hardware",
            Self::Eval => "Eval",
            Self::Other => "Other",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Row {
    Section {
        section: Section,
        count: usize,
        open: bool,
    },
    /// One metric. `color` is set for the overview panels.
    Metric {
        metric: i32,
        name: String,
        color: Option<usize>,
        flags: Flags,
    },
    Group {
        key: String,
        /// `grad/norm/attn.w_o`
        label: String,
        members: usize,
        /// Differs in exactly one index, so the heatmap can show it.
        layers: bool,
        flags: Flags,
    },
}

/// Anomalies in view.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Flags {
    pub spikes: usize,
    pub nans: usize,
}

impl Flags {
    fn of(hits: &[Hit], has: impl Fn(i32) -> bool) -> Self {
        let mut f = Self::default();
        for h in hits.iter().filter(|h| has(h.metric)) {
            if h.is_nan { f.nans += 1 } else { f.spikes += 1 }
        }
        f
    }
}

/// Drops the repeated layer segment: every group in the tree has one.
pub fn label(key: &str) -> String {
    for layer in ["stacked_blocks.N.", "blocks.N.", "layers.N.", "layer.N.", "layer_N/", "layers/N/", "block_N/"] {
        if let Some((a, b)) = key.split_once(layer)
            && (a.is_empty() || a.ends_with(['/', '.']))
        {
            return format!("{a}{b}");
        }
    }
    key.to_owned()
}

/// `label` within `chars`, without its first segments. Its end is what tells groups apart.
pub fn tail(label: &str, chars: usize) -> String {
    let n = label.chars().count();
    if n <= chars {
        return label.into();
    }
    let cuts = label.char_indices().filter(|(_, c)| matches!(c, '/' | '.')).map(|(i, _)| &label[i + 1..]);
    let whole = cuts.into_iter().find(|rest| rest.chars().count() < chars);
    let rest = whole.map_or_else(|| label.chars().skip(n + 1 - chars.max(1)).collect(), str::to_owned);
    format!("…{rest}")
}

fn section(name: &str) -> Section {
    let top = name.split(['/', '.', '_']).next().unwrap_or_default();
    match top {
        "throughput" | "memory" | "hardware" | "gpu" | "system" | "network" | "disk" | "cpu" => Section::Hardware,
        "eval" | "val" | "validation" | "test" => Section::Eval,
        _ => Section::Other,
    }
}

/// Rows from top to bottom. A search opens every section that has a match.
pub fn rows(d: &RunDetail, panels: &[Panel], hits: &[Hit], search: &str, open: impl Fn(Section) -> bool) -> Vec<Row> {
    let words: Vec<String> = search.split_whitespace().map(str::to_lowercase).collect();
    let matches = |name: &str| words.iter().all(|w| trk_core::filter::contains(name, w));
    let searching = !words.is_empty();
    let mut by: [Vec<Row>; 5] = Default::default();
    for p in panels.iter().filter(|p| matches(&p.name)) {
        by[0].push(Row::Metric {
            metric: p.metric,
            name: p.name.clone(),
            color: Some(p.color),
            flags: Flags::of(hits, |m| m == p.metric),
        });
    }
    for g in &d.groups {
        let Some(first) = d.metrics.iter().find(|m| Some(m.id) == g.metrics.first().copied()) else { continue };
        if g.kind == GroupKind::Single {
            if first.kind == MetricKind::Scalar && matches(&g.key) {
                by[section(&g.key) as usize].push(Row::Metric {
                    metric: first.id.0,
                    name: g.key.clone(),
                    color: None,
                    flags: Flags::of(hits, |m| m == first.id.0),
                });
            }
            continue;
        }
        if !matches(&g.key) {
            continue;
        }
        by[Section::Layers as usize].push(Row::Group {
            label: label(&g.key),
            members: g.metrics.len(),
            layers: g.kind == GroupKind::LayerAxis && first.kind == MetricKind::Scalar,
            flags: Flags::of(hits, |m| g.metrics.iter().any(|x| x.0 == m)),
            key: g.key.clone(),
        });
    }
    let mut out = vec![];
    for (section, rows) in Section::ALL.into_iter().zip(by) {
        if searching && rows.is_empty() {
            continue;
        }
        let open = searching || open(section);
        out.push(Row::Section { section, count: rows.len(), open });
        if open {
            out.extend(rows);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::panels::{overview, tests::detail};

    #[test]
    fn metrics_fold_into_sections() {
        let mut names: Vec<String> = ["train/loss", "throughput/mfu", "eval/bpb", "memory/peak_gib", "optim/lr", "foo"]
            .map(String::from)
            .to_vec();
        names.extend((0..48).map(|l| format!("grad/norm/stacked_blocks.{l}.attn.w_o")));
        names.extend((0..48).map(|l| format!("moe/layer_{l}/expert_counts")));
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let d = detail(&names);
        let panels = overview(&d, None);
        let hits = [Hit { metric: 7 + 31, step: 1, writer: 1, attempt: 1, value: f64::NAN, is_nan: true }];
        let r = rows(&d, &panels, &hits, "", |s| matches!(s, Section::Overview | Section::Layers));
        let sections: Vec<_> = r
            .iter()
            .filter_map(|r| match r {
                Row::Section { section, count, open } => Some((*section, *count, *open)),
                _ => None,
            })
            .collect();
        assert_eq!(
            sections,
            [
                (Section::Overview, 6, true),
                (Section::Layers, 2, true),
                (Section::Hardware, 2, false),
                (Section::Eval, 1, false),
                (Section::Other, 3, false),
            ]
        );
        let group = r.iter().find(|r| matches!(r, Row::Group { key, .. } if key.starts_with("grad"))).unwrap();
        assert_eq!(
            group,
            &Row::Group {
                key: "grad/norm/stacked_blocks.N.attn.w_o".into(),
                label: "grad/norm/attn.w_o".into(),
                members: 48,
                layers: true,
                flags: Flags { spikes: 0, nans: 1 },
            }
        );
        assert!(r.iter().any(|r| matches!(r, Row::Group { layers: false, .. })), "counts have no heatmap");

        // A search looks through closed sections and drops the empty ones.
        let r = rows(&d, &panels, &hits, "PEAK mem", |_| false);
        assert!(
            matches!(&r[..], [Row::Section { section: Section::Overview, .. }, Row::Metric { .. }, Row::Section { section: Section::Hardware, count: 1, open: true }, Row::Metric { name, .. }] if name == "memory/peak_gib"),
            "{r:?}"
        );
        assert!(rows(&d, &panels, &hits, "nothing here", |_| true).is_empty());
    }

    #[test]
    fn long_labels_lose_whole_segments() {
        assert_eq!(tail("grad/norm/attn.w_o", 18), "grad/norm/attn.w_o");
        assert_eq!(tail("grad/norm/attn_gated_norm.w_down", 26), "…attn_gated_norm.w_down");
        assert_eq!(tail("grad/norm/attn_gated_norm.w_down", 12), "…w_down");
        assert_eq!(tail("a/one_very_long_segment", 8), "…segment");
    }

    #[test]
    fn labels_drop_the_layer_segment() {
        assert_eq!(label("train/router/layer_N/router_z_loss"), "train/router/router_z_loss");
        assert_eq!(label("grad/norm/stacked_blocks.N.shared.N.w_up"), "grad/norm/shared.N.w_up");
        assert_eq!(label("mixture/weight/cNqN"), "mixture/weight/cNqN");
        assert_eq!(label("my_blocks.N.x"), "my_blocks.N.x");
    }
}
