//! The 3,806 metric names of Marin's 535B run, rebuilt from its 257 layer-group templates.

/// `<count> <template>`, one line per group, as counted in the public run.
const GROUPS: &str = include_str!("marin_groups.txt");

/// Digits for names that occur once, where `N` is part of a dataset's name and not an index.
const DATASETS: [(&str, &str); 11] = [
    ("-llamaN", "-llama3"),
    ("Nchan", "4chan_meta_sep"),
    ("cN_N_domains", "c4_100_domains"),
    ("cN_en", "c4_en"),
    ("dolma-vN_N", "dolma-v1_5"),
    ("dolma_N_", "dolma_100_"),
    ("mNdN_sNorc", "m2d2_s2orc"),
    ("mNdN_", "m2d2_"),
    ("mcN", "mc4"),
    ("wikitext_N", "wikitext_103"),
    ("aoN_", "ao3_"),
];

pub const OVERVIEW: [&str; 6] = [
    "train/loss",
    "train/grad_norm",
    "optim/learning_rate",
    "throughput/mfu",
    "eval_dropless/bpb",
    "moe/drop_fraction",
];

fn fill(template: &str, indexes: &[usize]) -> String {
    let mut out = String::new();
    let mut next = indexes.iter();
    for (i, text) in template.split('N').enumerate() {
        if i > 0 {
            out.push_str(&next.next().copied().unwrap_or_default().to_string());
        }
        out.push_str(text);
    }
    out
}

/// Every name once: the overview first, then template order.
pub fn all() -> Vec<String> {
    let mut out: Vec<String> = OVERVIEW.iter().map(|n| (*n).to_owned()).collect();
    for line in GROUPS.lines() {
        let Some((count, template)) = line.trim().split_once(' ') else { continue };
        match count.parse::<usize>().unwrap_or(0) {
            1 => {
                let name = DATASETS.iter().fold(template.to_owned(), |n, (from, to)| n.replace(from, to));
                if !OVERVIEW.contains(&name.as_str()) {
                    out.push(name);
                }
            }
            // The only percentile group.
            3 => out.extend([10, 50, 90].map(|p| fill(template, &[p]))),
            // Two shared blocks per layer.
            96 => out.extend((0..96).map(|i| fill(template, &[i / 2, i % 2]))),
            // Mixture component and quality bucket.
            199 => out.extend((0..199).map(|i| fill(template, &[i / 5, i % 5]))),
            n => out.extend((0..n).map(|i| fill(template, &[i]))),
        }
    }
    out
}

/// Layer number in `stacked_blocks.12.` or `layer_12/`.
pub fn layer(name: &str) -> Option<usize> {
    let rest = ["stacked_blocks.", "/layer_"].iter().find_map(|p| name.split_once(p))?.1;
    rest.split(['.', '/']).next()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use trk_core::fold::{GroupKind, fold};

    #[test]
    fn marin_names_fold_back_into_257_groups() {
        let names = all();
        let distinct: std::collections::HashSet<_> = names.iter().collect();
        assert_eq!((names.len(), distinct.len()), (3806, 3806));
        let groups = fold(&names);
        assert_eq!(groups.len(), 257);
        let mut counted: Vec<(usize, String)> = groups.iter().map(|g| (g.members.len(), g.key.clone())).collect();
        let mut expected: Vec<(usize, String)> = GROUPS
            .lines()
            .filter_map(|l| l.trim().split_once(' '))
            .map(|(n, t)| (n.parse().unwrap(), t.to_owned()))
            .map(|(n, t)| (n, if n == 1 { DATASETS.iter().fold(t, |t, (a, b)| t.replace(a, b)) } else { t }))
            .collect();
        counted.sort();
        expected.sort();
        assert_eq!(counted, expected);
        let layers = groups.iter().filter(|g| g.kind == GroupKind::LayerAxis).count();
        assert_eq!(layers, 59, "one group of 48 per layer-wise metric");
    }

    #[test]
    fn layers_are_read_from_names() {
        assert_eq!(layer("grad/norm/stacked_blocks.31.attn.w_o"), Some(31));
        assert_eq!(layer("train/router/layer_7/margin_max"), Some(7));
        assert_eq!(layer("grad/norm/stacked_blocks.stacked.attn.w_o"), None);
        assert_eq!(layer("train/loss"), None);
    }
}
