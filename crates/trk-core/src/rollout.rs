//! Episodes of a reinforcement-learning run: what the policy was asked, what it answered, and what
//! the verifier made of it.

use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, ops::Range};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Pass,
    #[default]
    Fail,
    /// Cut off at the token limit.
    Trunc,
}

impl Status {
    pub const ALL: [Self; 3] = [Self::Pass, Self::Fail, Self::Trunc];
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
            Self::Trunc => "trunc",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|x| x.as_str() == s)
    }
}

/// One episode as logged. Several turns are one completion with control tokens in between.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Rollout {
    pub episode_id: i64,
    /// Same prompt, same hash. Computed from the prompt when missing.
    #[serde(default)]
    pub prompt_hash: String,
    #[serde(default)]
    pub env_id: String,
    #[serde(with = "crate::float", default)]
    pub reward: f64,
    #[serde(with = "crate::float::opt", default, skip_serializing_if = "Option::is_none")]
    pub kl_mean: Option<f64>,
    /// Tokens of the completion.
    #[serde(default)]
    pub tokens: i64,
    #[serde(default)]
    pub prompt_tokens: i64,
    /// Worked out from `tokens` and `reward` when missing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<Status>,
    /// One word for the verdict, such as `ok`, `wrong_ans` or `boxed_parse`.
    #[serde(default)]
    pub verifier: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verifier_ms: Option<f64>,
    #[serde(default)]
    pub prompt: String,
    #[serde(default)]
    pub completion: String,
    #[serde(default)]
    pub verifier_output: String,
    /// Per token of the completion; empty when it was not logged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub token_kl: Vec<f32>,
    /// Byte offset in the completion at which each token starts; empty when not logged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub token_at: Vec<u32>,
}

/// Body of `POST …/rollouts`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RolloutUpload {
    pub step: i64,
    /// Token limit of a completion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<i64>,
    pub episodes: Vec<Rollout>,
}

impl RolloutUpload {
    /// Fills in what follows from the rest and refuses what a table could not hold.
    pub fn finish(mut self) -> Result<Self> {
        if self.episodes.is_empty() {
            return Err(Error::invalid("an upload needs at least one episode"));
        }
        for e in &mut self.episodes {
            let bad = |why: &str| Err(Error::Invalid(format!("episode {}: {why}", e.episode_id)));
            if !e.token_at.is_empty() && e.token_at.len() != e.token_kl.len() {
                return bad("token_at and token_kl describe the same tokens");
            }
            if e.token_at.last().is_some_and(|at| *at as usize > e.completion.len()) || !e.token_at.is_sorted() {
                return bad("token_at holds ascending byte offsets into the completion");
            }
            if e.tokens < 0 || e.prompt_tokens < 0 {
                return bad("token counts are not negative");
            }
            if e.tokens == 0 {
                e.tokens = e.token_kl.len() as i64;
            }
            if e.kl_mean.is_none() && !e.token_kl.is_empty() {
                let sum: f64 = e.token_kl.iter().map(|v| f64::from(*v)).sum();
                e.kl_mean = Some(sum / e.token_kl.len() as f64);
            }
            if e.prompt_hash.is_empty() {
                e.prompt_hash = blake3::hash(e.prompt.as_bytes()).to_hex()[..8].to_owned();
            }
            e.status.get_or_insert(match self.max_tokens {
                Some(max) if max > 0 && e.tokens >= max => Status::Trunc,
                _ if e.reward > 0.0 => Status::Pass,
                _ => Status::Fail,
            });
        }
        self.episodes.sort_by_key(|e| e.episode_id);
        if let Some(w) = self.episodes.windows(2).find(|w| w[0].episode_id == w[1].episode_id) {
            return Err(Error::Invalid(format!("episode {} appears twice", w[0].episode_id)));
        }
        Ok(self)
    }
}

/// A phrase the policy said again and again.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Repeat {
    /// Bytes of the completion, from the first time to the last.
    pub start: usize,
    pub end: usize,
    pub count: usize,
    /// Token at which the second time starts, if tokens were logged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<usize>,
    /// Mean over the repetitions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kl: Option<f64>,
}

/// Fewer than this is style: a table, a list, or an argument that comes back to its point.
const REPEATS: usize = 4;
/// Words of the shortest stretch worth reporting.
const STRETCH: usize = 12;
const LONGEST: usize = 64;

/// Consecutive repetitions of the same words, longest stretch first come, first served.
pub fn repeats(text: &str) -> Vec<Range<usize>> {
    loops(text).into_iter().map(|l| l.0).collect()
}

fn loops(text: &str) -> Vec<(Range<usize>, usize, usize)> {
    let mut words: Vec<(u32, usize, usize)> = vec![];
    let mut ids: HashMap<&str, u32> = HashMap::new();
    let mut at = 0;
    for part in text.split_ascii_whitespace() {
        // `split_ascii_whitespace` yields slices in order, so the search never looks back.
        let start = at + text[at..].find(part).unwrap_or(0);
        at = start + part.len();
        let next = ids.len() as u32;
        words.push((*ids.entry(part).or_insert(next), start, at));
    }
    let mut out = vec![];
    let mut i = 0;
    while i < words.len() {
        // The shortest period that holds long enough explains the longer ones.
        let mut best = None;
        for period in 1..=LONGEST.min((words.len() - i) / REPEATS) {
            if words[i].0 != words[i + period].0 {
                continue;
            }
            let same = words[i..].iter().zip(&words[i + period..]).take_while(|(a, b)| a.0 == b.0).count();
            let (count, length) = (same / period + 1, same + period);
            if count >= REPEATS && length >= STRETCH {
                best = Some((count, period, length));
                break;
            }
        }
        match best {
            Some((count, period, length)) => {
                out.push((words[i].1..words[i + length - 1].2, count, words[i + period].1));
                i += length;
            }
            None => i += 1,
        }
    }
    out
}

impl Rollout {
    pub fn repeats(&self) -> Vec<Repeat> {
        let of = |(range, count, second): (Range<usize>, usize, usize)| {
            let token = |at: usize| self.token(at);
            let kl = token(second).zip(token(range.end)).and_then(|(a, b)| {
                let part = self.token_kl.get(a..b.max(a + 1).min(self.token_kl.len()))?;
                Some(part.iter().map(|v| f64::from(*v)).sum::<f64>() / part.len().max(1) as f64)
            });
            Repeat { start: range.start, end: range.end, count, token: token(second), kl }
        };
        loops(&self.completion).into_iter().map(of).collect()
    }

    /// The token that holds byte `at` of the completion.
    pub fn token(&self, at: usize) -> Option<usize> {
        (!self.token_at.is_empty()).then(|| self.token_at.partition_point(|t| *t as usize <= at).saturating_sub(1))
    }

    /// Where a token starts. Without logged offsets, as far into the text as into the tokens.
    pub fn byte(&self, token: usize) -> usize {
        match self.token_at.get(token) {
            Some(at) => *at as usize,
            None => {
                let n = self.token_kl.len().max(1);
                let mut at = self.completion.len() * token.min(n) / n;
                while !self.completion.is_char_boundary(at) {
                    at -= 1;
                }
                at
            }
        }
    }
}

/// Query of `GET …/rollouts` and of the export.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RolloutQuery {
    /// The newest one with rollouts, when missing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<i64>,
    /// `all`, `pass`, `fail` or `trunc`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    /// Text that any column or the transcript contains, ignoring case.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub q: Option<String>,
    /// `id`, `reward`, `kl`, `len`, each with `_asc` or `_desc`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<String>,
    /// Episode ids, separated by commas.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ids: Option<String>,
    /// `meta` leaves out transcripts and token arrays.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

/// What orders the episodes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Sort {
    #[default]
    Id,
    Reward,
    Kl,
    Len,
}

impl Sort {
    pub fn parse(s: &str) -> Option<(Self, bool)> {
        let (key, desc) = match s.rsplit_once('_') {
            Some((key, "asc")) => (key, false),
            Some((key, "desc")) => (key, true),
            _ => (s, false),
        };
        let key = match key {
            "id" | "ep" => Self::Id,
            "reward" => Self::Reward,
            "kl" => Self::Kl,
            "len" => Self::Len,
            _ => return None,
        };
        Some((key, desc))
    }
}

/// The parts of a [`RolloutQuery`] that pick rows, checked.
#[derive(Clone, Debug, Default)]
pub struct Filter {
    pub status: Option<Status>,
    pub needle: String,
    pub ids: Option<Vec<i64>>,
    pub sort: (Sort, bool),
}

impl RolloutQuery {
    pub fn filter(&self) -> Result<Filter> {
        let status = match self.status.as_deref() {
            None | Some("" | "all") => None,
            Some(s) => Some(
                Status::parse(s)
                    .ok_or_else(|| Error::Invalid(format!("status '{s}' is not all, pass, fail or trunc")))?,
            ),
        };
        let ids = match self.ids.as_deref() {
            None | Some("") => None,
            Some(s) => Some(
                s.split(',')
                    .map(|n| n.trim().parse())
                    .collect::<Result<Vec<i64>, _>>()
                    .map_err(|_| Error::invalid("ids are episode numbers separated by commas"))?,
            ),
        };
        let sort = match self.sort.as_deref() {
            None | Some("") => (Sort::Id, false),
            Some(s) => Sort::parse(s)
                .ok_or_else(|| Error::Invalid(format!("cannot sort by '{s}'; use id, reward, kl or len")))?,
        };
        Ok(Filter { status, needle: self.q.as_deref().unwrap_or("").trim().to_lowercase(), ids, sort })
    }
}

/// Name for an exported file, which says what was picked.
pub fn file_name(run: &str, step: i64, q: &RolloutQuery) -> String {
    let status = q.status.as_deref().filter(|s| !matches!(*s, "" | "all")).map_or(String::new(), |s| format!("-{s}"));
    let some = q.ids.is_some() || q.q.as_deref().is_some_and(|q| !q.trim().is_empty());
    format!("{run}-rollouts-step{step}{status}{}.parquet", if some { "-selection" } else { "" })
}

/// One episode in an answer.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Episode {
    pub step: i64,
    #[serde(flatten)]
    pub rollout: Rollout,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repeats: Vec<Repeat>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusCounts {
    pub all: usize,
    pub pass: usize,
    pub fail: usize,
    pub trunc: usize,
}

impl StatusCounts {
    pub fn add(&mut self, s: Status) {
        self.all += 1;
        match s {
            Status::Pass => self.pass += 1,
            Status::Fail => self.fail += 1,
            Status::Trunc => self.trunc += 1,
        }
    }
    pub fn of(&self, s: Option<Status>) -> usize {
        match s {
            None => self.all,
            Some(Status::Pass) => self.pass,
            Some(Status::Fail) => self.fail,
            Some(Status::Trunc) => self.trunc,
        }
    }
}

/// One step with rollouts, in lists of them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RolloutInfo {
    pub step: i64,
    /// The run that logged them.
    pub run: String,
    /// Another one whenever the step is logged again.
    #[serde(default)]
    pub revision: i64,
    #[serde(flatten)]
    pub counts: StatusCounts,
}

/// Answer of `GET …/rollouts`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RolloutPage {
    /// The run that logged them: an ancestor, for steps before a fork.
    pub run: String,
    /// The step shown, if the run has rollouts at all.
    pub step: Option<i64>,
    /// Every step with rollouts, ascending.
    pub steps: Vec<i64>,
    pub max_tokens: Option<i64>,
    /// Of the whole step, whatever the filter.
    pub total: StatusCounts,
    /// Of the rows the text filter leaves.
    pub counts: StatusCounts,
    /// Means over the whole step.
    #[serde(with = "crate::float", default)]
    pub reward_mean: f64,
    #[serde(with = "crate::float::opt", default)]
    pub kl_mean: Option<f64>,
    #[serde(default)]
    pub tokens_mean: f64,
    /// Rows that match; `episodes` holds fewer when a limit was given.
    pub matched: usize,
    pub episodes: Vec<Episode>,
}

/// Answer of `GET …/rollouts/healthy`: the nearest earlier episode that passed.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Healthy {
    /// `prompt_hash` for the same prompt, `env_id` for another prompt of the same environment.
    pub matched_by: String,
    pub episode: Episode,
}

/// A line of a unified diff, by position in either text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Edit {
    Same(usize, usize),
    /// Only in the old text.
    Gone(usize),
    /// Only in the new one.
    New(usize),
}

/// The smallest set of whole-line edits that turns `old` into `new`.
pub fn diff(old: &[&str], new: &[&str]) -> Vec<Edit> {
    let head = old.iter().zip(new).take_while(|(a, b)| a == b).count();
    let tail = old[head..].iter().rev().zip(new[head..].iter().rev()).take_while(|(a, b)| a == b).count();
    let (a, b) = (&old[head..old.len() - tail], &new[head..new.len() - tail]);
    let mut out: Vec<Edit> = (0..head).map(|i| Edit::Same(i, i)).collect();
    // Longest common subsequence. Texts this long are rare, and then their middles count as replaced.
    const CELLS: usize = 16 << 20;
    let (n, m) = (a.len(), b.len());
    let (mut i, mut j) = (0, 0);
    if n > 0 && m > 0 && (n + 1).saturating_mul(m + 1) <= CELLS {
        let w = m + 1;
        let mut lcs = vec![0u32; (n + 1) * w];
        for i in (0..n).rev() {
            for j in (0..m).rev() {
                lcs[i * w + j] = if a[i] == b[j] {
                    lcs[(i + 1) * w + j + 1] + 1
                } else {
                    lcs[(i + 1) * w + j].max(lcs[i * w + j + 1])
                };
            }
        }
        while i < n && j < m {
            if a[i] == b[j] {
                out.push(Edit::Same(head + i, head + j));
                (i, j) = (i + 1, j + 1);
            } else if lcs[(i + 1) * w + j] >= lcs[i * w + j + 1] {
                out.push(Edit::Gone(head + i));
                i += 1;
            } else {
                out.push(Edit::New(head + j));
                j += 1;
            }
        }
    }
    out.extend((i..n).map(|i| Edit::Gone(head + i)));
    out.extend((j..m).map(|j| Edit::New(head + j)));
    out.extend((0..tail).map(|k| Edit::Same(old.len() - tail + k, new.len() - tail + k)));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn episode(id: i64) -> Rollout {
        Rollout { episode_id: id, prompt: "2+2?".into(), completion: "4".into(), ..Rollout::default() }
    }

    #[test]
    fn loops_are_found_where_they_start() {
        let phrase = "wait, let me recheck the sum. ";
        let text = format!("Therefore x = 3.\n{}done", phrase.repeat(14));
        let at = |n: usize| "Therefore x = 3.\n".len() + n * phrase.len();
        let e = Rollout {
            token_at: (0..text.len() as u32).step_by(4).collect(),
            token_kl: (0..text.len()).step_by(4).map(|i| if i < at(1) { 0.02 } else { 0.5 }).collect(),
            completion: text.clone(),
            ..episode(1)
        };
        let r = e.repeats();
        assert_eq!(r.len(), 1, "{r:?}");
        assert_eq!((r[0].start, r[0].end, r[0].count), (at(0), at(14) - 1, 14));
        assert_eq!(r[0].token, Some(at(1) / 4));
        assert!((r[0].kl.unwrap() - 0.5).abs() < 0.02);
        assert_eq!(repeats(&text), vec![at(0)..at(14) - 1]);
        // Without offsets there is nothing honest to say about tokens.
        assert_eq!(Rollout { token_at: vec![], ..e }.repeats()[0].token, None);
    }

    #[test]
    fn ordinary_text_has_no_loops() {
        for text in [
            "",
            "one",
            "the cat and the dog and the bird and the fish went home",
            "1 1 1 1",
            "a b c d e f g h i j k l m n o p q r s t u v w x y z",
            "x = 1\nx = 2\nx = 3\nx = 4\nx = 5\nx = 6\nx = 7",
        ] {
            assert!(repeats(text).is_empty(), "{text}");
        }
        // One word over and over is a loop too, and so is text that is not ASCII.
        assert_eq!(repeats(&"no ".repeat(20)).len(), 1);
        assert_eq!(loops(&"noch einmal prüfen: ".repeat(9))[0].1, 9);
    }

    #[test]
    fn tokens_and_bytes_map_both_ways() {
        let e =
            Rollout { completion: "naïve text".into(), token_at: vec![0, 4, 6], token_kl: vec![0.0; 3], ..episode(1) };
        assert_eq!((e.token(0), e.token(5), e.token(99)), (Some(0), Some(1), Some(2)));
        assert_eq!(e.byte(1), 4);
        // Estimated, but never inside a character.
        let e = Rollout { token_at: vec![], token_kl: vec![0.0; 4], ..e };
        assert!((0..=4).all(|t| e.completion.is_char_boundary(e.byte(t))));
    }

    #[test]
    fn uploads_are_completed_and_checked() {
        let long = Rollout { tokens: 64, reward: 1.0, ..episode(2) };
        let good = Rollout { token_kl: vec![0.1, 0.3], reward: 0.5, ..episode(1) };
        let up = RolloutUpload { step: 5, max_tokens: Some(64), episodes: vec![long, good, episode(3)] };
        let done = up.clone().finish().unwrap();
        let e = &done.episodes;
        assert_eq!(
            e.iter().map(|e| e.status.unwrap()).collect::<Vec<_>>(),
            [Status::Pass, Status::Trunc, Status::Fail]
        );
        assert!(e[0].tokens == 2 && (e[0].kl_mean.unwrap() - 0.2).abs() < 1e-6 && e[1].kl_mean.is_none());
        assert!(e[0].prompt_hash.len() == 8 && e.iter().all(|x| x.prompt_hash == e[0].prompt_hash));
        let bad = |f: &dyn Fn(&mut RolloutUpload)| {
            let mut u = up.clone();
            f(&mut u);
            u.finish().unwrap_err().to_string()
        };
        assert!(bad(&|u| u.episodes.clear()).contains("at least one"));
        assert!(bad(&|u| u.episodes[0].episode_id = 1).contains("twice"));
        assert!(bad(&|u| u.episodes[1].token_at = vec![0]).contains("same tokens"));
        assert!(bad(&|u| u.episodes[1].token_at = vec![0, 9]).contains("offsets"));
        assert!(bad(&|u| u.episodes[1].tokens = -1).contains("not negative"));
    }

    #[test]
    fn queries_are_checked() {
        let q = |f: &dyn Fn(&mut RolloutQuery)| {
            let mut q = RolloutQuery::default();
            f(&mut q);
            q.filter()
        };
        assert_eq!(q(&|q| q.status = Some("trunc".into())).unwrap().status, Some(Status::Trunc));
        assert_eq!(q(&|q| q.status = Some("all".into())).unwrap().status, None);
        assert_eq!(q(&|q| q.ids = Some("3, 1".into())).unwrap().ids, Some(vec![3, 1]));
        assert_eq!(q(&|q| q.sort = Some("kl_desc".into())).unwrap().sort, (Sort::Kl, true));
        assert_eq!(q(&|q| q.sort = Some("reward".into())).unwrap().sort, (Sort::Reward, false));
        assert!(q(&|q| q.status = Some("bad".into())).is_err());
        assert!(q(&|q| q.ids = Some("x".into())).is_err());
        assert!(q(&|q| q.sort = Some("env".into())).is_err());
    }

    fn apply(old: &[&str], new: &[&str]) -> (Vec<String>, usize) {
        let edits = diff(old, new);
        let (mut a, mut b) = (vec![], vec![]);
        for e in &edits {
            match e {
                Edit::Same(i, j) => {
                    assert_eq!(old[*i], new[*j]);
                    a.push(*i);
                    b.push(*j);
                }
                Edit::Gone(i) => a.push(*i),
                Edit::New(j) => b.push(*j),
            }
        }
        // Every line of either text appears once and in order.
        assert_eq!((a, b), ((0..old.len()).collect(), (0..new.len()).collect()));
        let changed = edits.iter().filter(|e| !matches!(e, Edit::Same(..))).count();
        (new.iter().map(|s| (*s).to_owned()).collect(), changed)
    }

    #[test]
    fn diffs_are_complete_and_small() {
        assert_eq!(apply(&[], &[]).1, 0);
        assert_eq!(apply(&["a"], &["a"]).1, 0);
        assert_eq!(apply(&["a", "b", "c"], &["a", "x", "c"]).1, 2);
        assert_eq!(apply(&["a", "b", "c", "d"], &["b", "c", "d", "e"]).1, 2);
        assert_eq!(apply(&["a", "a", "a"], &["a"]).1, 2);
        assert_eq!(apply(&[], &["a", "b"]).1, 2);
        // A removed line comes before the one that took its place.
        assert_eq!(diff(&["b"], &["x"]), [Edit::Gone(0), Edit::New(0)]);
    }
}
