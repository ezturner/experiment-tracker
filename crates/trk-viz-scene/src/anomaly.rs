//! The spike and NaN table, and where a click on one of its rows leads.

use crate::link::Kinds;
use trk_core::{api::RunDetail, fold::GroupKind};
use trk_viz_data::series::Hit;

/// Hits fetched at once. The table says so when there are more.
pub const LIMIT: usize = 5_000;

#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub hit: Hit,
    pub metric: String,
    /// `r07/gpu3`
    pub writer: String,
    /// Attempt number as the run that made it counts.
    pub attempt: i32,
    /// A later attempt rewound past the end of this one.
    pub rewound: bool,
}

pub fn writer_label(d: &RunDetail, writer: i32) -> String {
    d.writers
        .iter()
        .find(|w| w.record.id.0 == writer)
        .map_or_else(|| format!("#{writer}"), |w| w.record.spec.label.clone())
}

/// `r07` of `r07/gpu3`
pub fn rank_label(d: &RunDetail, writer: i32) -> String {
    let label = writer_label(d, writer);
    label.split('/').next().unwrap_or(&label).to_owned()
}

/// First step of `attempt` that a later one replaced.
pub fn abandoned_from(d: &RunDetail, attempt: i32) -> Option<i64> {
    d.attempts.iter().find(|a| a.record.id.0 == attempt)?.abandoned_from
}

pub fn rows(d: &RunDetail, hits: &[Hit]) -> Vec<Row> {
    let mut out: Vec<Row> = hits
        .iter()
        .map(|h| {
            let attempt = d.attempts.iter().find(|a| a.record.id.0 == h.attempt);
            Row {
                hit: *h,
                metric: d.metrics.iter().find(|m| m.id.0 == h.metric).map_or_else(String::new, |m| m.name.clone()),
                writer: writer_label(d, h.writer),
                attempt: attempt.map_or(0, |a| a.record.number),
                rewound: attempt.is_some_and(|a| a.abandoned_from.is_some()),
            }
        })
        .collect();
    out.sort_by(|a, b| b.hit.step.cmp(&a.hit.step).then_with(|| a.metric.cmp(&b.metric)));
    out
}

/// `(all, spikes, NaNs)`
pub fn counts(hits: &[Hit]) -> (usize, usize, usize) {
    let nans = hits.iter().filter(|h| h.is_nan).count();
    (hits.len(), hits.len() - nans, nans)
}

/// Indexes of the rows of one kind whose metric or writer contains every word of `text`.
pub fn filter(rows: &[Row], kinds: Kinds, text: &str) -> Vec<usize> {
    let words: Vec<String> = text.split_whitespace().map(str::to_lowercase).collect();
    let keep = |r: &Row| {
        let kind = match kinds {
            Kinds::All => true,
            Kinds::Spikes => !r.hit.is_nan,
            Kinds::Nans => r.hit.is_nan,
        };
        let has = |w: &String| trk_core::filter::contains(&r.metric, w) || trk_core::filter::contains(&r.writer, w);
        kind && words.iter().all(has)
    };
    (0..rows.len()).filter(|i| keep(&rows[*i])).collect()
}

/// The layer group a metric belongs to, and its layer.
pub fn layer_of(d: &RunDetail, metric: i32) -> Option<(String, i32)> {
    d.groups.iter().filter(|g| g.kind == GroupKind::LayerAxis).find_map(|g| {
        let i = g.metrics.iter().position(|m| m.0 == metric)?;
        Some((g.key.clone(), i32::try_from(*g.axes.get(i)?.first()?).ok()?))
    })
}

/// The group the heatmap opens on: the one with the most trouble, else gradient norms.
pub fn default_group(d: &RunDetail, hits: &[Hit]) -> Option<(String, Option<i32>)> {
    let mut trouble: Vec<((String, i32), usize)> = vec![];
    for at in hits.iter().filter_map(|h| layer_of(d, h.metric)) {
        match trouble.iter_mut().find(|t| t.0 == at) {
            Some(t) => t.1 += 1,
            None => trouble.push((at, 1)),
        }
    }
    trouble.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    if let Some(((key, layer), _)) = trouble.into_iter().next() {
        return Some((key, Some(layer)));
    }
    let scalars = |g: &&trk_core::api::GroupInfo| {
        let first = d.metrics.iter().find(|m| Some(m.id) == g.metrics.first().copied());
        g.kind == GroupKind::LayerAxis && first.is_some_and(|m| m.kind == trk_core::MetricKind::Scalar)
    };
    let mut groups = d.groups.iter().filter(scalars);
    let best = groups.clone().find(|g| g.key.starts_with("grad/norm/") && g.key.ends_with("attn.w_o"));
    best.or_else(|| groups.clone().find(|g| g.key.contains("grad")))
        .or_else(|| groups.next())
        .map(|g| (g.key.clone(), None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::panels::tests::detail;

    fn hit(metric: i32, step: i64, value: f64) -> Hit {
        Hit { metric, step, writer: 72, attempt: 4, value, is_nan: value.is_nan() }
    }

    fn run() -> RunDetail {
        let mut names: Vec<String> = vec!["train/loss".into()];
        names.extend((0..48).map(|l| format!("grad/norm/stacked_blocks.{l}.attn.w_o")));
        names.extend((0..48).map(|l| format!("train/router/layer_{l}/router_z_loss")));
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let mut d = detail(&names);
        let attempt = serde_json::json!({
            "id": 4, "run": 1, "number": 4, "created_rev": 1, "started_at": 0,
            "run_name": "parent", "inherited": true, "steps": [0, 10], "abandoned_from": 352_321
        });
        d.attempts.push(serde_json::from_value(attempt).unwrap());
        let writer = serde_json::json!({"id": 72, "run": 1, "logical_slot": 1, "label": "r07/gpu3", "canonical": 72});
        d.writers.push(serde_json::from_value(writer).unwrap());
        d
    }

    #[test]
    fn rows_name_the_attempt_writer_and_metric() {
        let d = run();
        let hits = [hit(1, 352_315, 4.91), hit(33, 352_320, f64::NAN)];
        let r = rows(&d, &hits);
        assert_eq!(r[0].metric, "grad/norm/stacked_blocks.31.attn.w_o", "newest first");
        assert_eq!((r[1].writer.as_str(), r[1].attempt, r[1].rewound), ("r07/gpu3", 4, true));
        assert_eq!((rank_label(&d, 72), rank_label(&d, 5)), ("r07".into(), "#5".into()));
        assert_eq!(counts(&hits), (2, 1, 1));
        assert_eq!(filter(&r, Kinds::All, ""), [0, 1]);
        assert_eq!(filter(&r, Kinds::Spikes, ""), [1]);
        assert_eq!(filter(&r, Kinds::Nans, "W_O r07"), [0]);
        assert_eq!(filter(&r, Kinds::Nans, "loss"), [] as [usize; 0]);
        assert_eq!((abandoned_from(&d, 4), abandoned_from(&d, 5)), (Some(352_321), None));
    }

    #[test]
    fn metrics_find_their_layer() {
        let d = run();
        assert_eq!(layer_of(&d, 33), Some(("grad/norm/stacked_blocks.N.attn.w_o".into(), 31)));
        assert_eq!(layer_of(&d, 1), None);
    }

    #[test]
    fn the_heatmap_opens_on_the_exploding_layer() {
        let d = run();
        let router = 1 + 48 + 20; // layer 19
        let hits = [hit(1, 1, 5.0), hit(router, 1, f64::NAN), hit(33, 2, f64::NAN), hit(33, 3, f64::NAN)];
        assert_eq!(default_group(&d, &hits), Some(("grad/norm/stacked_blocks.N.attn.w_o".into(), Some(31))));
        assert_eq!(default_group(&d, &hits[..2]).unwrap().1, Some(19));
        assert_eq!(default_group(&d, &[]), Some(("grad/norm/stacked_blocks.N.attn.w_o".into(), None)));
        assert_eq!(default_group(&detail(&["loss"]), &[]), None);
    }
}
