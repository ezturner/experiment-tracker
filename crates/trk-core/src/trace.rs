//! One profiled step of every rank: where the time went, and how two ranks differ.
//!
//! A profile arrives as spans. [`Profile::fold`] merges the spans of each rank that share a call
//! path, which is all the rank strip and the flame graph need: the 48 calls of a kernel in
//! `layer_0` … `layer_47` become one frame. Every number a query returns comes from that profile.

pub use crate::trace_import as import;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Where the time of a span goes. The order is the one of the stacked bars.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Category {
    #[default]
    Compute,
    /// Collectives.
    Comm,
    /// The dataloader and copies to the device.
    Io,
    /// Checkpoints, barriers and time in which nothing ran.
    Ckpt,
}

impl Category {
    pub const ALL: [Self; 4] = [Self::Compute, Self::Comm, Self::Io, Self::Ckpt];

    /// Four letters at most, for table cells.
    pub fn short(self) -> &'static str {
        match self {
            Self::Compute => "COMP",
            Self::Comm => "COMM",
            Self::Io => "IO",
            Self::Ckpt => "CKPT",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|c| c.short().eq_ignore_ascii_case(s))
    }
}

/// One call on one rank.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Span {
    pub name: String,
    #[serde(default)]
    pub category: Category,
    /// Since the start of the step on this rank.
    pub start_ns: i64,
    pub dur_ns: i64,
    /// Position of the caller in the same list; callers come first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<u32>,
    /// Thread or stream it ran on, such as `python` or `stream 13 (nccl)`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub track: String,
}

/// What one rank recorded. The first span without a caller covers the step.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RankTrace {
    pub rank: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub node: String,
    /// Hottest and slowest the device was during the step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temp_c: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clock_mhz: Option<f32>,
    /// The device reported that heat or power held its clock down.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub throttled: bool,
    pub spans: Vec<Span>,
}

/// Body of `POST …/traces`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TraceUpload {
    pub step: i64,
    pub ranks: Vec<RankTrace>,
}

/// One frame of the merged call tree.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Frame {
    pub name: String,
    pub category: Category,
    /// Position of the caller; callers come first.
    pub parent: Option<u32>,
}

/// About one rank, besides its frames.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RankFacts {
    pub rank: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub node: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temp_c: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clock_mhz: Option<f32>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub throttled: bool,
    pub spans: i64,
}

/// What ranks are compared by, to find the slowest.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Basis {
    /// The own times of all calls, added up. Profiles from before elapsed time was kept have only
    /// this, in which a rank that does two things at once looks slower than one that waits.
    #[default]
    Work,
    /// From the start of a rank's first call to the end of its last.
    Elapsed,
}

/// Self time and calls per rank and frame.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Profile {
    pub step: i64,
    pub ranks: Vec<RankFacts>,
    /// From the start of the first call to the end of the last, by rank. Calls side by side count
    /// once, and so does the time between calls. A call that outlasts the step belongs to it: a
    /// device may still work on what the step started. Empty in an old profile.
    pub elapsed_ns: Vec<i64>,
    pub frames: Vec<Frame>,
    /// `ranks.len()` rows of `frames.len()` values.
    pub self_ns: Vec<i64>,
    pub calls: Vec<u32>,
}

/// Which side of a comparison: one rank, the slowest one, or the median of all ranks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Pick {
    Rank(i32),
    Slowest,
    Median,
}

impl Pick {
    pub fn parse(s: &str) -> Result<Self> {
        let digits = s.strip_prefix("gpu:").or_else(|| s.strip_prefix("gpu_")).unwrap_or(s);
        match s {
            "slowest" => Ok(Self::Slowest),
            "median" => Ok(Self::Median),
            _ => digits
                .parse()
                .map(Self::Rank)
                .map_err(|_| Error::Invalid(format!("'{s}' is neither a rank, 'slowest' nor 'median'"))),
        }
    }
}

impl std::fmt::Display for Pick {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Self::Rank(r) => write!(f, "{r}"),
            Self::Slowest => f.write_str("slowest"),
            Self::Median => f.write_str("median"),
        }
    }
}

/// The name a rank goes by on screen and in file names.
pub fn gpu(rank: i32) -> String {
    format!("gpu_{rank:02}")
}

/// `layer_31` and `layer_7` are the same frame: `layer_N`.
fn folded(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut chars = name.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        let starts = i > 0 && matches!(name.as_bytes()[i - 1], b'_' | b'.' | b'/');
        if !(starts && c.is_ascii_digit()) {
            out.push(c);
            continue;
        }
        let mut end = i + 1;
        while chars.next_if(|(_, c)| c.is_ascii_digit()).is_some() {
            end += 1;
        }
        // Only a whole component: `layer_31`, not `stream_7a`.
        match name.as_bytes().get(end) {
            None | Some(b'_' | b'.' | b'/') => out.push('N'),
            _ => out.push_str(&name[i..end]),
        }
    }
    out
}

/// Nearest-rank percentile of unsorted values.
fn percentile(values: &mut [i64], q: f64) -> i64 {
    values.sort_unstable();
    let i = (q * values.len() as f64).ceil() as usize;
    values.get(i.clamp(1, values.len().max(1)) - 1).copied().unwrap_or(0)
}

impl Profile {
    /// Merges spans by call path. Rejects spans that a flame graph could not show.
    pub fn fold(step: i64, ranks: &[RankTrace]) -> Result<Self> {
        const MOST: usize = 10_000;
        if ranks.is_empty() {
            return Err(Error::invalid("a profile needs at least one rank"));
        }
        let mut frames: Vec<Frame> = vec![];
        let mut find: HashMap<(Option<u32>, &str, Category), u32> = HashMap::new();
        let mut names: HashMap<&str, String> = HashMap::new();
        // Self time and calls of the ranks so far, by frame.
        let mut rows: Vec<Vec<(i64, u32)>> = Vec::with_capacity(ranks.len());
        let mut seen: Vec<i32> = ranks.iter().map(|r| r.rank).collect();
        seen.sort_unstable();
        if let Some(w) = seen.windows(2).find(|w| w[0] == w[1]) {
            return Err(Error::Invalid(format!("rank {} appears twice", w[0])));
        }
        for r in ranks {
            for s in &r.spans {
                names.entry(&s.name).or_insert_with(|| folded(&s.name));
            }
        }
        for r in ranks {
            let bad = |i: usize, why: &str| Err(Error::Invalid(format!("rank {}, span {i}: {why}", r.rank)));
            if r.rank < 0 {
                return Err(Error::Invalid(format!("{} is not a rank", r.rank)));
            }
            let mut row: Vec<(i64, u32)> = vec![(0, 0); frames.len()];
            let mut of: Vec<u32> = Vec::with_capacity(r.spans.len());
            for (i, s) in r.spans.iter().enumerate() {
                if s.dur_ns < 0 || s.start_ns < 0 || s.start_ns.checked_add(s.dur_ns).is_none() {
                    return bad(i, "times are nanoseconds since the start of the step");
                }
                let parent = match s.parent {
                    None if i > 0 => return bad(i, "only the first span, the step itself, has no parent"),
                    Some(p) if p as usize >= i => return bad(i, "callers come before what they call"),
                    p => p.map(|p| of[p as usize]),
                };
                let name = names[s.name.as_str()].as_str();
                let k = *find.entry((parent, name, s.category)).or_insert_with(|| {
                    frames.push(Frame { name: name.to_owned(), category: s.category, parent });
                    frames.len() as u32 - 1
                });
                if frames.len() > MOST {
                    return Err(Error::TooLarge(format!("a profile holds at most {MOST} different call paths")));
                }
                row.resize(frames.len(), (0, 0));
                row[k as usize].0 += s.dur_ns;
                row[k as usize].1 += 1;
                if let Some(p) = parent {
                    row[p as usize].0 -= s.dur_ns;
                }
                of.push(k);
            }
            if of.is_empty() {
                return Err(Error::Invalid(format!("rank {} has no spans", r.rank)));
            }
            rows.push(row);
        }
        let n = frames.len();
        let mut order: Vec<usize> = (0..ranks.len()).collect();
        order.sort_by_key(|i| ranks[*i].rank);
        let mut out = Self { step, frames, ..Self::default() };
        for i in order {
            let r = &ranks[i];
            rows[i].resize(n, (0, 0));
            // Kernels of one caller may overlap; then it did no waiting of its own.
            out.self_ns.extend(rows[i].iter().map(|v| v.0.max(0)));
            out.calls.extend(rows[i].iter().map(|v| v.1));
            let start = r.spans.iter().map(|s| s.start_ns).min().unwrap_or(0);
            let end = r.spans.iter().map(|s| s.start_ns + s.dur_ns).max().unwrap_or(0);
            out.elapsed_ns.push(end - start);
            out.ranks.push(RankFacts {
                rank: r.rank,
                node: r.node.clone(),
                temp_c: r.temp_c,
                clock_mhz: r.clock_mhz,
                throttled: r.throttled,
                spans: r.spans.len() as i64,
            });
        }
        Ok(out)
    }

    fn row(&self, i: usize) -> &[i64] {
        let n = self.frames.len();
        &self.self_ns[i * n..(i + 1) * n]
    }

    fn work(&self, i: usize) -> i64 {
        self.row(i).iter().sum()
    }

    fn basis(&self) -> Basis {
        if self.elapsed_ns.is_empty() { Basis::Work } else { Basis::Elapsed }
    }

    /// How long a rank took, as far as this profile knows.
    fn took(&self, i: usize) -> i64 {
        self.elapsed_ns.get(i).copied().unwrap_or_else(|| self.work(i))
    }

    fn slowest(&self) -> usize {
        (0..self.ranks.len()).max_by_key(|i| (self.took(*i), std::cmp::Reverse(*i))).unwrap_or(0)
    }

    pub fn spans(&self) -> i64 {
        self.ranks.iter().map(|r| r.spans).sum()
    }

    pub fn summary(&self) -> TraceSummary {
        let ms = |ns: i64| ns as f64 / 1e6;
        let ranks: Vec<RankTime> = (0..self.ranks.len())
            .map(|i| {
                let mut by = [0; 4];
                for (f, ns) in self.frames.iter().zip(self.row(i)) {
                    by[f.category as usize] += ns;
                }
                RankTime {
                    facts: self.ranks[i].clone(),
                    label: gpu(self.ranks[i].rank),
                    compute_ms: ms(by[0]),
                    nccl_comm_ms: ms(by[1]),
                    h2d_ms: ms(by[2]),
                    ckpt_idle_ms: ms(by[3]),
                    total_ms: ms(by.iter().sum()),
                    elapsed_ms: self.elapsed_ns.get(i).copied().map(ms),
                }
            })
            .collect();
        let mut took: Vec<i64> = (0..self.ranks.len()).map(|i| self.took(i)).collect();
        TraceSummary {
            step: self.step,
            spans: self.spans(),
            ranked_by: self.basis(),
            p50_ms: ms(percentile(&mut took, 0.5)),
            p99_ms: ms(percentile(&mut took, 0.99)),
            straggler_rank: self.ranks[self.slowest()].rank,
            ranks,
            ..TraceSummary::default()
        }
    }

    /// Self time and calls of every frame on one side.
    fn side(&self, pick: Pick) -> Result<(Vec<i64>, Vec<u32>, String)> {
        let n = self.frames.len();
        let one = |i: usize| (self.row(i).to_vec(), self.calls[i * n..(i + 1) * n].to_vec(), gpu(self.ranks[i].rank));
        match pick {
            Pick::Slowest => Ok(one(self.slowest())),
            Pick::Rank(r) => match self.ranks.binary_search_by_key(&r, |x| x.rank) {
                Ok(i) => Ok(one(i)),
                Err(_) => Err(Error::NotFound(format!("rank {r} is not in this profile"))),
            },
            Pick::Median => {
                let of = |k: usize| {
                    let mut v: Vec<i64> = (0..self.ranks.len()).map(|i| self.self_ns[i * n + k]).collect();
                    percentile(&mut v, 0.5)
                };
                let calls = |k: usize| {
                    let mut v: Vec<i64> = (0..self.ranks.len()).map(|i| i64::from(self.calls[i * n + k])).collect();
                    percentile(&mut v, 0.5) as u32
                };
                Ok(((0..n).map(of).collect(), (0..n).map(calls).collect(), "median".into()))
            }
        }
    }

    /// The call tree of `target`, with what `reference` spent in each frame.
    pub fn flame(&self, target: Pick, reference: Pick) -> Result<Flame> {
        self.flame_against(target, self, reference, None)
    }

    /// The call tree of `target` in `self`, compared against `reference` in `other_profile`
    /// (which may be an earlier step of the same run or a step of another run `ref_run`).
    pub fn flame_against(
        &self,
        target: Pick,
        other_profile: &Profile,
        reference: Pick,
        ref_run: Option<&str>,
    ) -> Result<Flame> {
        let (own, calls, target_label) = self.side(target)?;
        let (raw_other, _, raw_ref_label) = other_profile.side(reference)?;
        let same_profile = std::ptr::eq(self, other_profile) && ref_run.is_none();

        let n = self.frames.len();
        // Align frames from `other_profile` onto `self`'s call tree by canonical path from root.
        let mut other = vec![0i64; n];
        let mut extra_ref_total = vec![0i64; n];
        let mut unmatched_other: Vec<(String, Category, i64)> = vec![];

        if same_profile {
            other.copy_from_slice(&raw_other);
        } else {
            // Canonical path id of every frame in `self` (`0` = root).
            let mut self_path_id: HashMap<(Option<u32>, &str, Category), usize> = HashMap::with_capacity(n);
            for k in 1..n {
                self_path_id.insert((self.frames[k].parent, self.frames[k].name.as_str(), self.frames[k].category), k);
            }
            // Walk `other_profile` in topological order (callers before callees) and map onto `self`.
            let mut map_to_self: Vec<Option<usize>> = vec![None; other_profile.frames.len()];
            let mut deepest_self: Vec<usize> = vec![0; other_profile.frames.len()];
            if !other_profile.frames.is_empty() && n > 0 {
                map_to_self[0] = Some(0);
                deepest_self[0] = 0;
                other[0] = raw_other[0];
            }
            for ok in 1..other_profile.frames.len() {
                let of = &other_profile.frames[ok];
                let parent_mapped = of.parent.and_then(|p| map_to_self.get(p as usize).copied().flatten());
                let matched = parent_mapped
                    .and_then(|sp| self_path_id.get(&(Some(sp as u32), of.name.as_str(), of.category)).copied());
                if let Some(sk) = matched {
                    map_to_self[ok] = Some(sk);
                    deepest_self[ok] = sk;
                    other[sk] += raw_other[ok];
                } else {
                    let anc = of.parent.map_or(0, |p| deepest_self[p as usize]);
                    deepest_self[ok] = anc;
                    if raw_other[ok] > 0 {
                        extra_ref_total[anc] += raw_other[ok];
                        unmatched_other.push((of.name.clone(), of.category, raw_other[ok]));
                    }
                }
            }
        }

        // Callers come first, so one backwards pass adds everything up.
        let mut total = own.clone();
        let mut ref_total: Vec<i64> = other.iter().zip(&extra_ref_total).map(|(a, b)| a + b).collect();
        for k in (0..n).rev() {
            if let Some(p) = self.frames[k].parent {
                total[p as usize] += total[k];
                ref_total[p as usize] += ref_total[k];
            }
        }
        let whole = total[0].max(1) as f64;
        // A frame's children stand side by side in the order they were first called.
        let mut start = vec![0i64; n];
        let mut used = vec![0i64; n];
        let mut depth = vec![0u32; n];
        for k in 1..n {
            if let Some(p) = self.frames[k].parent.map(|p| p as usize) {
                start[k] = start[p] + used[p];
                used[p] += total[k];
                depth[k] = depth[p] + 1;
            }
        }
        let ms = |ns: i64| ns as f64 / 1e6;
        let floor = ref_total[0].max(total[0]) / NEGLIGIBLE;
        let name = |k: usize| if k == 0 { format!("step_{}", self.step) } else { self.frames[k].name.clone() };
        let nodes: Vec<FlameNode> = (0..n)
            .map(|k| {
                let (delta, own_delta) = (total[k] - ref_total[k], own[k] - other[k]);
                FlameNode {
                    id: k as u32,
                    parent_id: self.frames[k].parent,
                    name: name(k),
                    category: self.frames[k].category,
                    target_ms: ms(total[k]),
                    ref_ms: ms(ref_total[k]),
                    delta_ms: ms(delta),
                    delta_pct: percent(delta, ref_total[k]),
                    self_target_ms: ms(own[k]),
                    self_ref_ms: ms(other[k]),
                    self_delta_ms: ms(own_delta),
                    self_delta_pct: percent(own_delta, other[k]),
                    changed: own_delta.abs() > floor && own_delta.abs() as f64 >= 0.02 * other[k] as f64,
                    calls: calls[k],
                    depth: depth[k],
                    start_frac: start[k] as f64 / whole,
                    width_frac: total[k] as f64 / whole,
                }
            })
            .collect();
        // The same kernel may be called from several places; a table of culprits names it once.
        let mut top: Vec<Straggler> = vec![];
        let mut top_idx: HashMap<(String, Category), usize> = HashMap::new();
        for f in &nodes {
            let key = (f.name.clone(), f.category);
            if let Some(&i) = top_idx.get(&key) {
                top[i].target_ms += f.self_target_ms;
                top[i].ref_ms += f.self_ref_ms;
                top[i].nodes.push(f.id);
            } else {
                top_idx.insert(key, top.len());
                top.push(Straggler {
                    name: f.name.clone(),
                    category: f.category,
                    target_ms: f.self_target_ms,
                    ref_ms: f.self_ref_ms,
                    nodes: vec![f.id],
                    ..Straggler::default()
                });
            }
        }
        // Include spans that existed only in the reference step so improvements appear accurately.
        for (uname, cat, ns) in unmatched_other {
            let ref_ms = ms(ns);
            let key = (uname.clone(), cat);
            if let Some(&i) = top_idx.get(&key) {
                top[i].ref_ms += ref_ms;
            } else {
                top_idx.insert(key, top.len());
                top.push(Straggler { name: uname, category: cat, ref_ms, ..Straggler::default() });
            }
        }
        for t in &mut top {
            t.delta_ms = t.target_ms - t.ref_ms;
            t.delta_pct = if t.ref_ms > 0.0 { Some(100.0 * t.delta_ms / t.ref_ms) } else { None };
        }
        top.retain(|t| t.target_ms > 0.0 || t.ref_ms > 0.0);
        // Among those that did not change, the longest first.
        top.sort_by(|a, b| b.delta_ms.total_cmp(&a.delta_ms).then(b.target_ms.total_cmp(&a.target_ms)));
        let cross = other_profile.step != self.step || ref_run.is_some();
        let ref_label = match (cross, ref_run) {
            (false, _) => raw_ref_label,
            (true, Some(r)) => format!("{raw_ref_label}@{r}@step_{}", other_profile.step),
            (true, None) => format!("{raw_ref_label}@step_{}", other_profile.step),
        };
        Ok(Flame {
            step: self.step,
            ref_step: cross.then_some(other_profile.step),
            ref_run: ref_run.map(str::to_owned),
            target: target_label,
            reference: ref_label,
            target_ms: ms(total[0]),
            ref_ms: ms(ref_total[0]),
            delta_ms: ms(total[0] - ref_total[0]),
            delta_pct: percent(total[0] - ref_total[0], ref_total[0]),
            nodes,
            top,
        })
    }
}

/// A difference below one part in this many of the step is noise, whatever its percentage.
const NEGLIGIBLE: i64 = 1000;

fn percent(delta: i64, reference: i64) -> Option<f64> {
    (reference > 0).then(|| 100.0 * delta as f64 / reference as f64)
}

/// One stacked bar of the rank strip.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RankTime {
    #[serde(flatten)]
    pub facts: RankFacts,
    pub label: String,
    pub compute_ms: f64,
    pub nccl_comm_ms: f64,
    pub h2d_ms: f64,
    pub ckpt_idle_ms: f64,
    /// Work: the sum of the four. Work done at the same time counts in full.
    pub total_ms: f64,
    /// See [`Profile::elapsed_ns`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<f64>,
}

impl RankTime {
    /// In the order of [`Category::ALL`].
    pub fn parts(&self) -> [f64; 4] {
        [self.compute_ms, self.nccl_comm_ms, self.h2d_ms, self.ckpt_idle_ms]
    }

    /// What ranks are compared by: the elapsed time, or the work if that is all there is.
    pub fn took_ms(&self) -> f64 {
        self.elapsed_ms.unwrap_or(self.total_ms)
    }

    /// A bar as long as the rank took, divided the way its work was.
    pub fn bar(&self) -> [f64; 4] {
        let scale = if self.total_ms > 0.0 { self.took_ms() / self.total_ms } else { 0.0 };
        self.parts().map(|ms| ms * scale)
    }
}

/// Answer of `GET …/traces/summary`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TraceSummary {
    /// The run that recorded the profile: an ancestor, for steps before the fork.
    pub run: String,
    pub step: i64,
    pub spans: i64,
    /// What `p50_ms`, `p99_ms` and the straggler are about.
    #[serde(default)]
    pub ranked_by: Basis,
    pub p50_ms: f64,
    pub p99_ms: f64,
    pub straggler_rank: i32,
    /// By rank.
    pub ranks: Vec<RankTime>,
}

/// One frame of the flame graph. `target_ms` and `ref_ms` include callees, `self_*` do not.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct FlameNode {
    pub id: u32,
    pub parent_id: Option<u32>,
    pub name: String,
    pub category: Category,
    pub target_ms: f64,
    pub ref_ms: f64,
    pub delta_ms: f64,
    /// None when the reference never got here.
    pub delta_pct: Option<f64>,
    pub self_target_ms: f64,
    pub self_ref_ms: f64,
    pub self_delta_ms: f64,
    pub self_delta_pct: Option<f64>,
    /// The own time differs by 2% and by a thousandth of the step.
    pub changed: bool,
    pub calls: u32,
    pub depth: u32,
    pub start_frac: f64,
    pub width_frac: f64,
}

/// Own time of one function, wherever it was called from.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Straggler {
    pub name: String,
    pub category: Category,
    pub target_ms: f64,
    pub ref_ms: f64,
    pub delta_ms: f64,
    pub delta_pct: Option<f64>,
    /// Its frames in the flame graph.
    pub nodes: Vec<u32>,
}

/// Answer of `GET …/traces/flame`. Its times are work, see [`RankTime::total_ms`]: a rank can be
/// the slowest and still have done less than the others.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Flame {
    pub step: i64,
    /// Set when comparing against a different step (or run).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ref_step: Option<i64>,
    /// Set when comparing against a different run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ref_run: Option<String>,
    pub target: String,
    #[serde(rename = "ref")]
    pub reference: String,
    pub target_ms: f64,
    pub ref_ms: f64,
    pub delta_ms: f64,
    pub delta_pct: Option<f64>,
    /// Callers before callees; the first is the step.
    pub nodes: Vec<FlameNode>,
    /// By how much longer they took, most first.
    pub top: Vec<Straggler>,
}

/// One line of `GET …/traces`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TraceInfo {
    pub step: i64,
    pub run: String,
    /// Another one whenever the step is profiled again.
    #[serde(default)]
    pub revision: i64,
    pub ranks: i64,
    pub spans: i64,
    pub bytes: i64,
    /// As in [`TraceSummary`].
    #[serde(default)]
    pub ranked_by: Basis,
    pub p50_ms: f64,
    pub max_ms: f64,
    pub straggler_rank: i32,
}

/// A profile of one rank as Chrome Trace Event JSON, which Perfetto opens.
pub fn perfetto(run: &str, step: i64, r: &RankTrace) -> Vec<u8> {
    use serde_json::json;
    let mut tracks: Vec<&str> = vec![];
    for s in &r.spans {
        if !tracks.contains(&s.track.as_str()) {
            tracks.push(&s.track);
        }
    }
    let thread = |t: &str| tracks.iter().position(|x| *x == t).unwrap_or(0) + 1;
    let pid = r.rank;
    let title = [gpu(r.rank), r.node.clone()].into_iter().filter(|s| !s.is_empty()).collect::<Vec<_>>().join(" · ");
    let mut events = vec![json!({ "ph": "M", "name": "process_name", "pid": pid, "args": { "name": title } })];
    for t in &tracks {
        let name = if t.is_empty() { "main" } else { t };
        let (tid, args) = (thread(t), json!({ "name": name }));
        events.push(json!({ "ph": "M", "name": "thread_name", "pid": pid, "tid": tid, "args": args }));
        events.push(json!({
            "ph": "M", "name": "thread_sort_index", "pid": pid, "tid": tid, "args": { "sort_index": tid }
        }));
    }
    // The format counts in microseconds; three decimals keep the nanoseconds.
    let us = |ns: i64| ns as f64 / 1e3;
    events.extend(r.spans.iter().map(|s| {
        json!({
            "ph": "X", "name": s.name, "cat": s.category.short(), "pid": pid, "tid": thread(&s.track),
            "ts": us(s.start_ns), "dur": us(s.dur_ns)
        })
    }));
    let mut about = json!({ "run": run, "step": step, "rank": r.rank, "node": r.node, "throttled": r.throttled });
    if let Some(t) = r.temp_c {
        about["temp_c"] = json!(t);
    }
    if let Some(c) = r.clock_mhz {
        about["clock_mhz"] = json!(c);
    }
    let all = json!({ "traceEvents": events, "displayTimeUnit": "ms", "otherData": about });
    serde_json::to_vec(&all).unwrap_or_default()
}

/// Name for a downloaded profile.
pub fn file_name(run: &str, step: i64, rank: i32) -> String {
    format!("{run}-step{step}-gpu{rank:02}.perfetto.json")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span(name: &str, category: Category, parent: Option<u32>, start: i64, dur: i64) -> Span {
        Span { name: name.into(), category, start_ns: start, dur_ns: dur, parent, track: "main".into() }
    }

    /// Two layers with a collective each, in milliseconds.
    fn rank(rank: i32, comm: i64) -> RankTrace {
        let ms = 1_000_000;
        let mut spans = vec![span("step", Category::Ckpt, None, 0, (20 + 2 * comm) * ms)];
        for l in 0..2u32 {
            let at = i64::from(l) * (10 + comm) * ms;
            spans.push(span(&format!("layer_{l}"), Category::Compute, Some(0), at, (9 + comm) * ms));
            spans.push(span("gemm", Category::Compute, Some(1 + 3 * l), at, 8 * ms));
            spans.push(span("all_to_all", Category::Comm, Some(1 + 3 * l), at + 8 * ms, comm * ms));
        }
        RankTrace { rank, node: format!("node-{}", rank / 4), spans, ..RankTrace::default() }
    }

    #[test]
    fn spans_merge_by_call_path_and_add_up() {
        let ranks: Vec<RankTrace> = (0..5).rev().map(|r| rank(r, if r == 3 { 30 } else { 5 })).collect();
        let p = Profile::fold(7, &ranks).unwrap();
        let names: Vec<&str> = p.frames.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["step", "layer_N", "gemm", "all_to_all"]);
        assert_eq!((p.ranks[3].rank, p.spans()), (3, 5 * 7));

        let s = p.summary();
        assert_eq!((s.p50_ms, s.p99_ms, s.straggler_rank), (30.0, 80.0, 3));
        assert_eq!(s.ranks[3].parts(), [18.0, 60.0, 0.0, 2.0]);
        assert!(s.ranks.iter().all(|r| (r.parts().iter().sum::<f64>() - r.total_ms).abs() < 1e-9));

        let f = p.flame(Pick::Slowest, Pick::Median).unwrap();
        assert_eq!((f.target.as_str(), f.reference.as_str()), ("gpu_03", "median"));
        assert_eq!((f.target_ms, f.ref_ms, f.delta_ms), (80.0, 30.0, 50.0));
        // Only the collective changed; its callers took longer because of it, not on their own.
        assert_eq!(f.nodes.iter().map(|n| n.changed).collect::<Vec<_>>(), [false, false, false, true]);
        assert_eq!((f.nodes[1].delta_ms, f.nodes[1].self_delta_ms), (50.0, 0.0));
        assert_eq!((f.nodes[3].calls, f.nodes[3].depth, f.nodes[3].delta_pct), (2, 2, Some(500.0)));
        assert_eq!((f.nodes[3].start_frac, f.nodes[3].width_frac), (16.0 / 80.0, 60.0 / 80.0));
        assert_eq!((f.top[0].name.as_str(), f.top[0].delta_ms, &f.top[0].nodes[..]), ("all_to_all", 50.0, &[3][..]));
        // The other way round the same rank is faster.
        let f = p.flame(Pick::Median, Pick::Rank(3)).unwrap();
        assert_eq!((f.delta_ms, f.top.last().unwrap().delta_ms), (-50.0, -50.0));
        assert!(matches!(p.flame(Pick::Rank(9), Pick::Median), Err(Error::NotFound(_))));
    }

    #[test]
    fn the_slowest_rank_is_the_one_that_took_longest() {
        use Category::{Ckpt, Comm, Compute};
        let ms = 1_000_000;
        let of = |rank, spans: &[(Category, Option<u32>, i64, i64)]| RankTrace {
            rank,
            spans: spans.iter().map(|(c, parent, at, dur)| span("x", *c, *parent, at * ms, dur * ms)).collect(),
            ..RankTrace::default()
        };
        let ranks = [
            // 140 ms of work in a step of 100 ms.
            of(0, &[(Ckpt, None, 0, 100), (Compute, Some(0), 0, 80), (Comm, Some(0), 20, 60)]),
            // Waits for 40 ms between two calls, and is the last to finish.
            of(1, &[(Ckpt, None, 0, 120), (Compute, Some(0), 0, 40), (Comm, Some(0), 80, 40)]),
            // Starts late, and its kernel ends 15 ms after the step that started it.
            of(2, &[(Ckpt, None, 5, 90), (Compute, Some(0), 10, 100)]),
        ];
        let p = Profile::fold(7, &ranks).unwrap();
        let s = p.summary();
        assert_eq!(s.ranks.iter().map(|r| r.total_ms).collect::<Vec<_>>(), [140.0, 120.0, 100.0]);
        assert_eq!(s.ranks.iter().map(|r| r.elapsed_ms.unwrap()).collect::<Vec<_>>(), [100.0, 120.0, 105.0]);
        assert_eq!((s.ranked_by, s.straggler_rank, s.p50_ms, s.p99_ms), (Basis::Elapsed, 1, 105.0, 120.0));
        assert_eq!(p.flame(Pick::Slowest, Pick::Median).unwrap().target, "gpu_01");
        // A bar is as long as the rank took, whatever it did at the same time.
        assert!(s.ranks.iter().all(|r| (r.bar().iter().sum::<f64>() - r.took_ms()).abs() < 1e-9));

        // A profile from before says what it can, and that it is something else.
        let old = Profile { elapsed_ns: vec![], ..p }.summary();
        assert_eq!((old.ranked_by, old.straggler_rank, old.p50_ms), (Basis::Work, 0, 120.0));
        assert!(old.ranks.iter().all(|r| r.elapsed_ms.is_none() && r.took_ms() == r.total_ms));
        let v = serde_json::to_value(&old).unwrap();
        assert!(v["ranked_by"] == "work" && v["ranks"][0].get("elapsed_ms").is_none(), "{v}");
        let line = r#"{"step":1,"run":"","ranks":3,"spans":9,"bytes":1,"p50_ms":1,"max_ms":2,"straggler_rank":0}"#;
        assert_eq!(serde_json::from_str::<TraceInfo>(line).unwrap().ranked_by, Basis::Work);
    }

    #[test]
    fn only_whole_numbers_fold() {
        for (from, to) in [
            ("layer_31", "layer_N"),
            ("blocks.7.attn", "blocks.N.attn"),
            ("stream_7a", "stream_7a"),
            ("conv2d", "conv2d"),
            ("step_352318", "step_N"),
            ("7", "7"),
            ("é_12", "é_N"),
        ] {
            assert_eq!(folded(from), to);
        }
    }

    #[test]
    fn broken_profiles_are_refused() {
        let ok = rank(0, 5);
        let with = |f: &dyn Fn(&mut RankTrace)| {
            let mut r = ok.clone();
            f(&mut r);
            Profile::fold(1, &[r]).unwrap_err().to_string()
        };
        assert!(with(&|r| r.spans[1].parent = None).contains("only the first span"));
        assert!(with(&|r| r.spans[1].parent = Some(4)).contains("callers come before"));
        assert!(with(&|r| r.spans[1].dur_ns = -1).contains("nanoseconds"));
        assert!(with(&|r| r.spans[1].start_ns = i64::MAX).contains("nanoseconds"));
        assert!(with(&|r| r.spans.clear()).contains("no spans"));
        assert!(with(&|r| r.rank = -1).contains("not a rank"));
        assert!(Profile::fold(1, &[ok.clone(), ok.clone()]).unwrap_err().to_string().contains("twice"));
        assert!(Profile::fold(1, &[]).is_err());
    }

    #[test]
    fn picks_have_names() {
        for (s, p) in [("7", Pick::Rank(7)), ("gpu:7", Pick::Rank(7)), ("gpu_07", Pick::Rank(7))] {
            assert_eq!(Pick::parse(s).unwrap(), p);
        }
        assert_eq!(Pick::parse("slowest").unwrap(), Pick::Slowest);
        assert_eq!(Pick::parse(&Pick::Median.to_string()).unwrap(), Pick::Median);
        assert!(Pick::parse("fastest").is_err());
    }

    #[test]
    fn perfetto_gets_complete_events_on_named_threads() {
        let mut r = rank(7, 5);
        r.spans[3].track = "stream 13 (nccl)".into();
        r.temp_c = Some(83.0);
        let v: serde_json::Value = serde_json::from_slice(&perfetto("hero", 9, &r)).unwrap();
        let events = v["traceEvents"].as_array().unwrap();
        let spans: Vec<_> = events.iter().filter(|e| e["ph"] == "X").collect();
        assert_eq!(spans.len(), 7);
        assert_eq!((&spans[3]["ts"], &spans[3]["dur"], &spans[3]["tid"]), (&8000.0.into(), &5000.0.into(), &2.into()));
        assert!(spans.iter().all(|e| e["pid"] == 7 && e["name"].is_string()));
        let named = |n: &str| events.iter().any(|e| e["name"] == "thread_name" && e["args"]["name"] == n);
        assert!(named("main") && named("stream 13 (nccl)"));
        assert_eq!((&v["otherData"]["temp_c"], &v["otherData"]["step"]), (&83.0.into(), &9.into()));
        assert_eq!(file_name("hero", 9, 7), "hero-step9-gpu07.perfetto.json");
    }

    #[test]
    fn cross_step_flame_aligns_paths_and_accounts_for_added_and_removed_spans() {
        let ms = 1_000_000;
        let fast = Profile::fold(100, &[rank(0, 5)]).unwrap();
        // Step 200 has slower all_to_all (25ms vs 5ms) plus a new `extra_sync` span.
        let mut slow_rank = rank(0, 25);
        slow_rank.spans[0].dur_ns += 10 * ms;
        slow_rank.spans.push(span("extra_sync", Category::Ckpt, Some(0), 60 * ms, 10 * ms));
        let slow = Profile::fold(200, &[slow_rank]).unwrap();

        let f = slow.flame_against(Pick::Rank(0), &fast, Pick::Rank(0), None).unwrap();
        assert_eq!((f.step, f.ref_step, f.ref_run.as_deref()), (200, Some(100), None));
        assert_eq!(f.reference, "gpu_00@step_100");
        assert!((f.target_ms - 80.0).abs() < 1e-6);
        assert!((f.ref_ms - 30.0).abs() < 1e-6);
        assert!((f.delta_ms - 50.0).abs() < 1e-6);
        assert_eq!(f.top[0].name, "all_to_all");
        assert!((f.top[0].delta_ms - 40.0).abs() < 1e-6);
        assert!(f.top.iter().any(|t| t.name == "extra_sync" && (t.delta_ms - 10.0).abs() < 1e-6));

        // Reverse direction: `extra_sync` disappeared in fast step and must show as -10ms in `top`.
        let rev = fast.flame_against(Pick::Rank(0), &slow, Pick::Rank(0), Some("slow-run")).unwrap();
        assert_eq!(rev.ref_run.as_deref(), Some("slow-run"));
        assert_eq!(rev.reference, "gpu_00@slow-run@step_200");
        assert!((rev.delta_ms - (-50.0)).abs() < 1e-6);
        assert!(rev.top.iter().any(|t| t.name == "extra_sync" && (t.delta_ms - (-10.0)).abs() < 1e-6));
    }
}
