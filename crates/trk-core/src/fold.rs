//! Deterministic layer-group folding: Marin's 3,806 metric names become 257 groups.
//!
//! Only **delimited** numbers are indexes: a whole path segment (`blocks.12.`), or the end of one
//! (`layer_12/`). Digits inside an identifier (`l2_norm`, `fp16`) are part of its name. Two compact
//! forms that carry no layer axis are still grouped: percentiles (`p50_mfu`) and coordinates
//! (`c12q3`).

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Fewest members that make a layer heatmap.
pub const MIN_LAYERS: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupKind {
    /// One metric, under its own name.
    Single,
    /// At least [`MIN_LAYERS`] metrics that differ in exactly one index: a layer heatmap.
    LayerAxis,
    /// Several indexes, percentiles, or too few members: a multi-line or matrix view.
    Multi,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Member {
    /// Position in the input.
    pub input: usize,
    /// Values of the indexes that vary across the group.
    pub axes: Vec<i64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Group {
    /// The metric name with each varying index replaced by `N`.
    pub key: String,
    pub kind: GroupKind,
    /// Sorted by `axes`.
    pub members: Vec<Member>,
}

/// A name split at its indexes: `text[0] index[0] text[1] index[1] ... text[n]`.
struct Parsed<'a> {
    text: Vec<&'a str>,
    index: Vec<&'a str>,
    /// Some index is a percentile or coordinate, not a layer.
    compact: bool,
}

fn all_digits(s: &str) -> bool {
    !s.is_empty() && s.len() <= 9 && s.bytes().all(|b| b.is_ascii_digit())
}

/// Byte ranges of the indexes in one segment, and whether they are compact.
fn indexes(seg: &str) -> (Vec<(usize, usize)>, bool) {
    if all_digits(seg) {
        return (vec![(0, seg.len())], false);
    }
    if let Some((word, digits)) = seg.rsplit_once('_')
        && all_digits(digits)
        && word.bytes().any(|b| b.is_ascii_alphabetic())
        && !word.bytes().any(|b| b.is_ascii_digit())
    {
        return (vec![(word.len() + 1, seg.len())], false);
    }
    if let Some(rest) = seg.strip_prefix('p') {
        let n = rest.bytes().take_while(u8::is_ascii_digit).count();
        if (1..=2).contains(&n) && (rest.len() == n || rest.as_bytes()[n] == b'_') {
            return (vec![(1, 1 + n)], true);
        }
    }
    // Two or more letter+number pairs and nothing else, like `c12q3`.
    let (b, mut at, mut found) = (seg.as_bytes(), 0, vec![]);
    while at < b.len() && b[at].is_ascii_alphabetic() {
        let start = at + 1;
        let end = start + b[start..].iter().take_while(|c| c.is_ascii_digit()).count();
        if !all_digits(&seg[start..end]) {
            return (vec![], false);
        }
        found.push((start, end));
        at = end;
    }
    if at == b.len() && found.len() >= 2 { (found, true) } else { (vec![], false) }
}

fn parse(name: &str) -> Parsed<'_> {
    let mut out = Parsed { text: vec![], index: vec![], compact: false };
    let (mut copied, mut at) = (0, 0);
    for seg in name.split(['/', '.']) {
        let (found, compact) = indexes(seg);
        out.compact |= compact;
        for (a, b) in found {
            out.text.push(&name[copied..at + a]);
            out.index.push(&name[at + a..at + b]);
            copied = at + b;
        }
        at += seg.len() + 1;
    }
    out.text.push(&name[copied..]);
    out
}

/// Groups `names`. Output is ordered by key and does not depend on input order beyond
/// [`Member::input`].
pub fn fold<S: AsRef<str>>(names: &[S]) -> Vec<Group> {
    let parsed: Vec<_> = names.iter().map(|n| parse(n.as_ref())).collect();
    let mut by_template: BTreeMap<&[&str], Vec<usize>> = BTreeMap::new();
    for (i, p) in parsed.iter().enumerate() {
        by_template.entry(&p.text).or_default().push(i);
    }
    let mut groups: Vec<Group> = by_template
        .into_values()
        .map(|inputs| {
            let first = &parsed[inputs[0]];
            if inputs.len() == 1 {
                let members = vec![Member { input: inputs[0], axes: vec![] }];
                return Group { key: names[inputs[0]].as_ref().to_owned(), kind: GroupKind::Single, members };
            }
            let varies: Vec<bool> =
                (0..first.index.len()).map(|k| inputs.iter().any(|&i| parsed[i].index[k] != first.index[k])).collect();
            let mut members: Vec<Member> = inputs
                .iter()
                .map(|&input| {
                    let axes = parsed[input].index.iter().zip(&varies).filter(|(_, v)| **v);
                    // `all_digits` caps the length, so these always parse.
                    Member { input, axes: axes.map(|(s, _)| s.parse().unwrap_or(0)).collect() }
                })
                .collect();
            members
                .sort_by(|a, b| a.axes.cmp(&b.axes).then_with(|| names[a.input].as_ref().cmp(names[b.input].as_ref())));
            let mut key = String::new();
            for (k, text) in first.text.iter().enumerate() {
                key.push_str(text);
                if let Some(index) = first.index.get(k) {
                    key.push_str(if varies[k] { "N" } else { index });
                }
            }
            let one_axis = varies.iter().filter(|v| **v).count() == 1 && !first.compact;
            let kind = if one_axis && members.len() >= MIN_LAYERS { GroupKind::LayerAxis } else { GroupKind::Multi };
            Group { key, kind, members }
        })
        .collect();
    groups.sort_by(|a, b| a.key.cmp(&b.key));
    groups
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(names: &[&str]) -> Vec<(String, GroupKind, usize)> {
        fold(names).into_iter().map(|g| (g.key, g.kind, g.members.len())).collect()
    }

    #[test]
    fn identifiers_with_digits_are_never_folded() {
        let names =
            ["grad/l1_norm", "grad/l2_norm", "grad/l3_norm", "grad/l4_norm", "fp8", "fp16", "fp32", "fp64", "h100"];
        assert!(
            keys(&names)
                .iter()
                .all(|(k, kind, n)| names.contains(&k.as_str()) && *kind == GroupKind::Single && *n == 1)
        );
    }

    #[test]
    fn delimited_indexes_fold_in_numeric_order() {
        for pattern in ["blocks.{}.attn.w_o", "train/router/layer_{}/entropy", "h/{}/loss", "expert_{}"] {
            let names: Vec<String> = [10, 2, 0, 1].iter().map(|i| pattern.replace("{}", &i.to_string())).collect();
            let g = &fold(&names)[0];
            assert_eq!((g.key.as_str(), g.kind), (pattern.replace("{}", "N").as_str(), GroupKind::LayerAxis));
            assert_eq!(g.members.iter().map(|m| m.axes[0]).collect::<Vec<_>>(), [0, 1, 2, 10]);
            assert_eq!(g.members[3].input, 0);
        }
    }

    #[test]
    fn a_constant_index_keeps_its_value() {
        let names: Vec<String> = (0..4).map(|i| format!("blocks.{i}.shared.0.w")).collect();
        assert_eq!(fold(&names)[0].key, "blocks.N.shared.0.w");
        assert_eq!(fold(&names)[0].kind, GroupKind::LayerAxis);
    }

    #[test]
    fn small_and_multi_index_groups_are_not_heatmaps() {
        assert_eq!(keys(&["b.0.w", "b.1.w", "b.2.w"]), [("b.N.w".into(), GroupKind::Multi, 3)]);
        assert_eq!(keys(&["m/c0q0", "m/c0q1", "m/c1q0", "m/c12q3"]), [("m/cNqN".into(), GroupKind::Multi, 4)]);
        assert_eq!(
            keys(&["t/p10_mfu", "t/p50_mfu", "t/p90_mfu", "t/p99_mfu", "t/mfu"]),
            [("t/mfu".into(), GroupKind::Single, 1), ("t/pN_mfu".into(), GroupKind::Multi, 4)]
        );
        assert_eq!(keys(&["b.7.w"]), [("b.7.w".into(), GroupKind::Single, 1)]);
    }

    #[test]
    fn odd_names_do_not_panic() {
        let names =
            ["", ".", "/", "//1//", "_1", "1", "é.1.ü", "p", "p1", "c1q", "99999999999999999999.x", "a_", "a_1_2"];
        assert_eq!(fold(&names).iter().map(|g| g.members.len()).sum::<usize>(), names.len());
    }
}
