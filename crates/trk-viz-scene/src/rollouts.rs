//! Screen 6: the episodes of a step as a list, and one of them as numbered lines of plain text.

use crate::format;
use std::{cmp::Ordering, collections::BTreeSet, ops::Range};
use trk_core::{
    api::RunDetail,
    rollout::{Edit, Episode, Healthy, RolloutPage, RolloutQuery, Sort, Status, diff},
};

/// Divergence from which an episode or a token is worth a color.
pub const KL_HIGH: f64 = 0.20;
/// Unchanged lines kept on either side of a change.
const CONTEXT: usize = 3;
/// Lines that only one side has are folded as well when there are more of them in a row than this: a
/// policy that rambles must not bury the place where it got stuck.
const LONG: usize = 24;

#[derive(Clone, Debug, PartialEq)]
pub struct Rollouts {
    /// The newest step with rollouts, when missing.
    pub step: Option<i64>,
    pub status: Option<Status>,
    pub filter: String,
    pub sort: (Sort, bool),
    /// The first row, when missing.
    pub episode: Option<i64>,
    pub diff: bool,
    /// `(step, episode)`, picked for the export.
    pub marked: BTreeSet<(i64, i64)>,
}

impl Default for Rollouts {
    fn default() -> Self {
        Self {
            step: None,
            status: None,
            filter: String::new(),
            sort: (Sort::Reward, false),
            episode: None,
            diff: false,
            marked: BTreeSet::new(),
        }
    }
}

/// The orders offered: the worst first, whatever the column.
pub const SORTS: [(Sort, bool); 6] = [
    (Sort::Reward, false),
    (Sort::Reward, true),
    (Sort::Kl, true),
    (Sort::Len, true),
    (Sort::Len, false),
    (Sort::Id, false),
];

/// `reward_asc`, as links and queries write it.
pub fn sort_word((key, descending): (Sort, bool)) -> String {
    let key = ["id", "reward", "kl", "len"][key as usize];
    format!("{key}_{}", if descending { "desc" } else { "asc" })
}
/// `reward ↑`
pub fn sort_label((key, descending): (Sort, bool)) -> String {
    let key = ["ep", "reward", "kl", "len"][key as usize];
    format!("{key} {}", if descending { "↓" } else { "↑" })
}

impl Rollouts {
    pub fn open(&mut self, step: i64) {
        self.step = Some(step);
        self.episode = None;
    }
    pub fn filter_by(&mut self, status: Option<Status>) {
        self.status = status;
    }
    pub fn step_of(&self, d: &RunDetail) -> Option<i64> {
        self.step.or(d.rollouts.last().map(|r| r.step))
    }
    /// The logged step before or after the one on screen.
    pub fn neighbor(&self, d: &RunDetail, forward: bool) -> Option<i64> {
        let now = self.step_of(d)?;
        let mut steps = d.rollouts.iter().map(|r| r.step);
        if forward { steps.find(|s| *s > now) } else { steps.rfind(|s| *s < now) }
    }
    /// The logged step a spike at `step` belongs to: the first one from there on, or else the last.
    pub fn nearest(d: &RunDetail, step: i64) -> Option<i64> {
        let all = &d.rollouts;
        all.iter().map(|r| r.step).min_by_key(|s| ((s - step).abs(), *s < step))
    }
    /// The logged step with the episodes behind a jump of `metric`, if it is a signal of theirs.
    pub fn behind(d: &RunDetail, metric: &str, step: i64) -> Option<i64> {
        let name = metric.rsplit('/').next().unwrap_or(metric);
        let signal = ["reward", "kl", "trunc", "response_len", "completion_len"].iter().any(|s| name.contains(s));
        if signal { Self::nearest(d, step) } else { None }
    }
    pub fn mark(&mut self, step: i64, episode: i64) {
        if !self.marked.remove(&(step, episode)) {
            self.marked.insert((step, episode));
        }
    }
    pub fn marks(&self, step: i64) -> Vec<i64> {
        self.marked.iter().filter(|m| m.0 == step).map(|m| m.1).collect()
    }
    /// What the export holds: the marked episodes, or without any the rows on screen.
    pub fn export(&self, step: i64) -> RolloutQuery {
        let ids = self.marks(step);
        if !ids.is_empty() {
            let ids = ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
            return RolloutQuery { ids: Some(ids), ..RolloutQuery::default() };
        }
        RolloutQuery {
            status: self.status.map(|s| s.as_str().to_owned()),
            q: Some(self.filter.trim().to_owned()).filter(|q| !q.is_empty()),
            sort: Some(sort_word(self.sort)),
            ..RolloutQuery::default()
        }
    }
    /// Finds the marked episodes in the SQL drawer.
    pub fn sql(&self, step: i64) -> String {
        let ids = self.marks(step);
        let picked = match (ids.is_empty(), self.status) {
            (false, _) => {
                format!(" AND episode_id IN ({})", ids.iter().map(i64::to_string).collect::<Vec<_>>().join(", "))
            }
            (true, Some(s)) => format!(" AND status = '{}'", s.as_str()),
            (true, None) => String::new(),
        };
        format!(
            "SELECT env_id, verifier, count(*) AS n, avg(kl_mean) AS kl, avg(tokens) AS len\nFROM rollouts\n\
             WHERE step = {step}{picked}\nGROUP BY env_id, verifier ORDER BY n DESC"
        )
    }

    /// Rows of `page` in view, as positions in its episodes.
    pub fn rows(&self, page: &RolloutPage) -> Vec<u32> {
        let all = page.episodes.iter().enumerate();
        let shown = all.filter(|(_, e)| self.status.is_none_or(|s| e.rollout.status == Some(s)));
        let mut out: Vec<u32> = shown.map(|(i, _)| i as u32).collect();
        let (key, descending) = self.sort;
        let of = |i: u32| -> Option<f64> {
            let r = &page.episodes[i as usize].rollout;
            match key {
                Sort::Id => Some(r.episode_id as f64),
                Sort::Reward => Some(r.reward),
                Sort::Kl => r.kl_mean,
                Sort::Len => Some(r.tokens as f64),
            }
        };
        out.sort_by(|a, b| match (of(*a), of(*b)) {
            (Some(x), Some(y)) if descending => y.total_cmp(&x).then(a.cmp(b)),
            (Some(x), Some(y)) => x.total_cmp(&y).then(a.cmp(b)),
            // What was not logged comes last in either direction.
            (a, b) => match (a.is_some(), b.is_some()) {
                (true, false) => Ordering::Less,
                (false, true) => Ordering::Greater,
                _ => Ordering::Equal,
            },
        });
        out
    }
    /// Row of the episode on screen. One that is filtered out gives way to the first.
    pub fn row(&self, page: &RolloutPage, rows: &[u32]) -> Option<usize> {
        let at = |id: i64| rows.iter().position(|i| page.episodes[*i as usize].rollout.episode_id == id);
        self.episode.and_then(at).or((!rows.is_empty()).then_some(0))
    }
}

/// `✓`, `×` or `✂`
pub fn glyph(s: Option<Status>) -> &'static str {
    match s {
        Some(Status::Pass) => "✓",
        Some(Status::Trunc) => "✂",
        _ => "×",
    }
}

/// `pass=35.9% · trunc=17.0% · kl=0.142 · len=3,812`
pub fn aggregates(p: &RolloutPage) -> String {
    let share = |n: usize| 100.0 * n as f64 / p.total.all.max(1) as f64;
    let kl = p.kl_mean.map_or(String::new(), |v| format!(" · kl={v:.3}"));
    format!(
        "pass={:.1}% · trunc={:.1}%{kl} · len={}",
        share(p.total.pass),
        share(p.total.trunc),
        format::steps(p.tokens_mean.round() as i64)
    )
}

// ------------------------------------------------------------------------------------ transcript

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ink {
    /// `<think>`, `<tool_call>`, `\boxed{…}`
    Tag,
    /// Said before, again.
    Loop,
    Bad,
    Good,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// Title of a section, drawn on a hairline.
    Head,
    Text,
    /// Something trk says about the line above.
    Note,
    /// Only the healthy episode has it.
    Gone,
    /// Only this one has it.
    New,
    /// Unchanged lines left out.
    Fold,
}

/// One line on screen. A long line of text takes several, and only the first has a number.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub kind: Kind,
    pub number: Option<u32>,
    pub text: String,
    /// Byte ranges of `text`, in order and apart.
    pub inks: Vec<(Range<usize>, Ink)>,
    /// Marked in the gutter: cut off, stuck, or rejected.
    pub bad: bool,
    /// Where in the completion it starts.
    pub byte: Option<usize>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Transcript {
    pub rows: Vec<Row>,
    /// Lines only the healthy episode has, and lines only this one has, folded ones included.
    pub changes: (usize, usize),
}

/// A line of a section before it is wrapped.
struct Line<'a> {
    text: &'a str,
    inks: Vec<(Range<usize>, Ink)>,
    bad: bool,
    note: Option<String>,
    byte: Option<usize>,
}

/// Lines on screen for `text`, none wider than `columns` characters. Breaks after a space, if any.
pub fn wrap(text: &str, columns: usize) -> Vec<Range<usize>> {
    let columns = columns.max(8);
    let mut out = vec![];
    let (mut start, mut count, mut space) = (0, 0, None);
    for (i, c) in text.char_indices() {
        if count == columns {
            let end = space.filter(|s| *s > start).unwrap_or(i);
            out.push(start..end);
            count = text[end..i].chars().count();
            (start, space) = (end, None);
        }
        count += 1;
        if c == ' ' {
            space = Some(i + 1);
        }
    }
    out.push(start..text.len());
    out
}

const TAGS: [&str; 9] =
    ["think", "tool_call", "tool_response", "tool_result", "answer", "scratchpad", "code", "output", "reasoning"];

/// Control tokens and answers. A `\boxed{` that is never closed is what verifiers trip over.
pub fn tags(text: &str) -> Vec<(Range<usize>, Ink)> {
    let mut out = vec![];
    let mut at = 0;
    while let Some(i) = text[at..].find(['<', '\\']).map(|i| i + at) {
        let rest = &text[i..];
        at = i + 1;
        if let Some(body) = rest.strip_prefix("\\boxed{") {
            let mut depth = 1;
            let close = body.char_indices().find(|(_, c)| {
                depth += i32::from(*c == '{') - i32::from(*c == '}');
                depth == 0
            });
            let (end, ink) = match close {
                Some((n, _)) => (i + 7 + n + 1, Ink::Tag),
                None => (text.len(), Ink::Bad),
            };
            out.push((i..end, ink));
            at = end;
        } else if rest.starts_with('<')
            && let Some(end) = rest.find('>')
        {
            let name = rest[1..end].trim_start_matches('/');
            let special = name.len() > 2 && name.starts_with('|') && name.ends_with('|');
            if special || TAGS.contains(&name) {
                out.push((i..i + end + 1, Ink::Tag));
                at = i + end + 1;
            }
        }
    }
    out
}

/// Lays `over` on top of `inks`, keeping them in order and apart.
fn overlay(inks: Vec<(Range<usize>, Ink)>, over: Range<usize>, ink: Ink) -> Vec<(Range<usize>, Ink)> {
    let mut out = vec![];
    for (r, i) in inks {
        for part in [r.start..r.end.min(over.start), r.start.max(over.end)..r.end] {
            if part.start < part.end {
                out.push((part, i));
            }
        }
    }
    out.push((over, ink));
    out.sort_by_key(|(r, _)| r.start);
    out
}

fn completion(e: &Episode) -> Vec<Line<'_>> {
    let text = &e.rollout.completion;
    let mut out: Vec<Line> = vec![];
    let mut at = 0;
    for line in text.split('\n') {
        let range = at..at + line.len();
        at = range.end + 1;
        let mut inks = tags(line);
        let mut bad = inks.iter().any(|i| i.1 == Ink::Bad);
        let mut note = None;
        for r in &e.repeats {
            let (a, b) = (r.start.max(range.start), r.end.min(range.end));
            if a < b {
                inks = overlay(inks, a - range.start..b - range.start, Ink::Loop);
                bad = true;
            }
            if range.contains(&r.start) {
                let token = r.token.map_or(String::new(), |t| format!(" @ tok {}", format::steps(t as i64)));
                let kl = r.kl.map_or(String::new(), |v| format!(" · kl={v:.2}"));
                note = Some(format!("[▲ repeat ×{}{token}{kl}]", r.count));
            }
        }
        out.push(Line { text: line, inks, bad, note, byte: Some(range.start) });
    }
    // A trailing newline is not a line.
    if out.len() > 1 && out.last().is_some_and(|l| l.text.is_empty()) {
        out.pop();
    }
    if e.rollout.status == Some(Status::Trunc)
        && let Some(last) = out.last_mut()
    {
        last.bad = true;
    }
    out
}

fn plain(text: &str, bad: bool) -> Vec<Line<'_>> {
    text.trim_end_matches('\n')
        .split('\n')
        .map(|text| Line { text, inks: tags(text), bad, note: None, byte: None })
        .collect()
}

fn push(out: &mut Vec<Row>, l: &Line<'_>, kind: Kind, number: usize, columns: usize) {
    for (i, r) in wrap(l.text, columns).into_iter().enumerate() {
        let inside = |(x, ink): &(Range<usize>, Ink)| {
            let (a, b) = (x.start.max(r.start), x.end.min(r.end));
            (a < b).then(|| (a - r.start..b - r.start, *ink))
        };
        out.push(Row {
            kind,
            number: (i == 0).then_some(number as u32),
            text: l.text[r.clone()].to_owned(),
            inks: l.inks.iter().filter_map(inside).collect(),
            bad: l.bad,
            byte: l.byte.filter(|_| kind != Kind::Gone).map(|b| b + r.start),
        });
    }
    if let Some(note) = l.note.as_ref().filter(|_| kind != Kind::Gone) {
        out.push(aside(Kind::Note, note.clone()));
    }
}

fn aside(kind: Kind, text: String) -> Row {
    Row { kind, number: None, text, inks: vec![], bad: kind == Kind::Note, byte: None }
}

/// A title whose `loud` part stands out.
fn head(text: String, loud: &str, ink: Ink) -> Row {
    let at = Some(loud).filter(|l| !l.is_empty()).and_then(|l| text.find(l).map(|i| i..i + l.len()));
    Row { inks: at.map(|r| (r, ink)).into_iter().collect(), ..aside(Kind::Head, text) }
}

fn about_completion(e: &Episode, max: Option<i64>) -> Row {
    let tokens = format::steps(e.rollout.tokens);
    let cut = match (e.rollout.status, max) {
        (Some(Status::Trunc), Some(m)) => format!("TRUNCATED @ {}", format::steps(m)),
        (Some(Status::Trunc), None) => "TRUNCATED".into(),
        _ => String::new(),
    };
    let sep = if cut.is_empty() { "" } else { " · " };
    head(format!("COMPLETION ({tokens} tok{sep}{cut})"), &cut, Ink::Bad)
}

fn about_verifier(e: &Episode) -> Row {
    let r = &e.rollout;
    let exit = r.exit_code.map(|c| format!("exit={c}"));
    let ms = r.verifier_ms.map(|v| if v < 10.0 { format!("{v:.1}ms") } else { format!("{v:.0}ms") });
    let facts = [exit.clone(), ms].into_iter().flatten().collect::<Vec<_>>().join(" · ");
    let facts = if facts.is_empty() { facts } else { format!(" ({facts})") };
    let bad = r.exit_code.is_some_and(|c| c != 0);
    head(format!("VERIFIER OUTPUT{facts}"), if bad { exit.as_deref().unwrap_or("") } else { "" }, Ink::Bad)
}

fn about_prompt(e: &Episode) -> Row {
    let r = &e.rollout;
    let tokens =
        if r.prompt_tokens > 0 { format!("{} tok · ", format::steps(r.prompt_tokens)) } else { String::new() };
    head(format!("PROMPT ({tokens}env={} · hash={})", r.env_id, r.prompt_hash), "", Ink::Tag)
}

impl Transcript {
    /// Prompt, completion and verdict, wrapped at `columns` characters.
    pub fn read(e: &Episode, max_tokens: Option<i64>, columns: usize) -> Self {
        let mut rows = vec![about_prompt(e)];
        let all = |rows: &mut Vec<Row>, lines: &[Line]| {
            lines.iter().enumerate().for_each(|(i, l)| push(rows, l, Kind::Text, i + 1, columns));
        };
        all(&mut rows, &plain(&e.rollout.prompt, false));
        rows.push(about_completion(e, max_tokens));
        all(&mut rows, &completion(e));
        if !e.rollout.verifier_output.is_empty() {
            rows.push(about_verifier(e));
            all(&mut rows, &plain(&e.rollout.verifier_output, e.rollout.status != Some(Status::Pass)));
        }
        Self { rows, changes: (0, 0) }
    }

    /// What this episode did differently from one that passed: `-` lines are the healthy ones.
    pub fn compare(e: &Episode, healthy: &Healthy, max_tokens: Option<i64>, columns: usize) -> Self {
        let h = &healthy.episode;
        // The sign takes two characters.
        let columns = columns.saturating_sub(2);
        let (mut rows, mut changes) = (vec![], (0, 0));
        let mut section = |title: Row, old: Vec<Line>, new: Vec<Line>| {
            rows.push(title);
            let (gone, more) = unified(&mut rows, &old, &new, columns);
            changes = (changes.0 + gone, changes.1 + more);
        };
        let title = |r: Row, what: &str| Row { text: format!("{}{what}", r.text), ..r };
        section(about_prompt(e), plain(&h.rollout.prompt, false), plain(&e.rollout.prompt, false));
        let was = format!("  was {} tok", format::steps(h.rollout.tokens));
        section(title(about_completion(e, max_tokens), &was), completion(h), completion(e));
        let was = h.rollout.exit_code.map_or(String::new(), |c| format!("  was exit={c}"));
        section(
            title(about_verifier(e), &was),
            plain(&h.rollout.verifier_output, false),
            plain(&e.rollout.verifier_output, e.rollout.status != Some(Status::Pass)),
        );
        Self { rows, changes }
    }

    /// The row that shows byte `at` of the completion.
    pub fn row_at(&self, at: usize) -> Option<usize> {
        let here = self.rows.iter().enumerate().filter_map(|(i, r)| Some((i, r.byte?)));
        here.take_while(|(_, b)| *b <= at).last().map(|(i, _)| i)
    }
    /// The first change of a comparison.
    pub fn first_change(&self) -> Option<usize> {
        self.rows.iter().position(|r| matches!(r.kind, Kind::Gone | Kind::New))
    }
}

/// Which of `n` lines in a row are worth showing: the first few, the last, and those around a note.
fn telling(lines: &[&Line<'_>]) -> Vec<bool> {
    let n = lines.len();
    let noted = |i: usize| (i..(i + 2).min(n)).any(|j| lines[j].note.is_some());
    (0..n).map(|i| n <= LONG || i < 2 * CONTEXT || i + 1 == n || noted(i)).collect()
}

/// Returns how many lines went and how many came.
fn unified(out: &mut Vec<Row>, old: &[Line<'_>], new: &[Line<'_>], columns: usize) -> (usize, usize) {
    let (a, b): (Vec<&str>, Vec<&str>) =
        (old.iter().map(|l| l.text.trim_end()).collect(), new.iter().map(|l| l.text.trim_end()).collect());
    let edits = diff(&a, &b);
    let near = |i: usize| {
        let from = i.saturating_sub(CONTEXT);
        edits[from..(i + CONTEXT + 1).min(edits.len())].iter().any(|e| !matches!(e, Edit::Same(..)))
    };
    let mut i = 0;
    while i < edits.len() {
        match edits[i] {
            Edit::Gone(_) | Edit::New(_) => {
                let kind = if matches!(edits[i], Edit::Gone(_)) { Kind::Gone } else { Kind::New };
                let run: Vec<(usize, &Line)> = edits[i..]
                    .iter()
                    .map_while(|e| match (e, kind) {
                        (Edit::Gone(k), Kind::Gone) => Some((*k, &old[*k])),
                        (Edit::New(k), Kind::New) => Some((*k, &new[*k])),
                        _ => None,
                    })
                    .collect();
                let shown = telling(&run.iter().map(|r| r.1).collect::<Vec<_>>());
                let mut j = 0;
                while j < run.len() {
                    let hidden = shown[j..].iter().take_while(|s| !**s).count();
                    if hidden > 0 {
                        let word = if kind == Kind::Gone { "healthy" } else { "new" };
                        let s = if hidden == 1 { "" } else { "s" };
                        out.push(aside(Kind::Fold, format!("… {hidden} more {word} line{s}")));
                        j += hidden;
                        continue;
                    }
                    push(out, run[j].1, kind, run[j].0 + 1, columns);
                    j += 1;
                }
                i += run.len();
                continue;
            }
            Edit::Same(_, k) => {
                let hidden = (i..edits.len()).take_while(|j| matches!(edits[*j], Edit::Same(..)) && !near(*j)).count();
                if hidden > 1 {
                    let word = if hidden == edits.len() { "identical" } else { "unchanged" };
                    out.push(aside(Kind::Fold, format!("… {hidden} {word} lines")));
                    i += hidden;
                    continue;
                }
                push(out, &new[k], Kind::Text, k + 1, columns);
            }
        }
        i += 1;
    }
    let of = |f: fn(&Edit) -> bool| edits.iter().filter(|e| f(e)).count();
    (of(|e| matches!(e, Edit::Gone(_))), of(|e| matches!(e, Edit::New(_))))
}

// ------------------------------------------------------------------------------------- sparkstrip

/// The strongest divergence of the tokens behind each of `n` columns.
pub fn spark(kl: &[f32], n: usize) -> Vec<f32> {
    let n = n.min(kl.len());
    let at = |i: usize| i * kl.len() / n.max(1);
    (0..n).map(|i| kl[at(i)..at(i + 1).max(at(i) + 1)].iter().copied().fold(0.0, f32::max)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use trk_core::rollout::{Rollout, RolloutInfo, RolloutUpload};

    fn episode(id: i64, reward: f64, completion: &str) -> Episode {
        let kl: Vec<f32> = (0..completion.len() / 4).map(|i| i as f32 / 100.0).collect();
        let r = Rollout {
            episode_id: id,
            env_id: "math-500".into(),
            reward,
            prompt: "Find x.\nShow your work.".into(),
            prompt_tokens: 12,
            completion: completion.into(),
            token_at: (0..kl.len() as u32).map(|i| i * 4).collect(),
            token_kl: kl,
            verifier: if reward > 0.0 { "ok" } else { "boxed_parse" }.into(),
            verifier_output: if reward > 0.0 { "ok: 4" } else { "ParseError: missing \\boxed{...}" }.into(),
            exit_code: Some(i32::from(reward == 0.0)),
            verifier_ms: Some(12.0),
            ..Rollout::default()
        };
        let mut up = RolloutUpload { step: 40, max_tokens: Some(4096), episodes: vec![r] }.finish().unwrap();
        let rollout = up.episodes.remove(0);
        Episode { step: 40, repeats: rollout.repeats(), rollout }
    }

    #[test]
    fn long_lines_break_at_spaces_and_lose_nothing() {
        let text = "Let us substitute u = x^2 - 1 and then solvetheresultingquadraticequation for u — carefully";
        let parts = wrap(text, 24);
        assert!(parts.len() > 3 && parts.iter().all(|r| text[r.clone()].chars().count() <= 24), "{parts:?}");
        assert_eq!(parts.iter().map(|r| &text[r.clone()]).collect::<String>(), text);
        assert_eq!(&text[parts[0].clone()], "Let us substitute u = ");
        assert_eq!(
            ["", "ab"].map(|s| wrap(s, 24).iter().map(|r| (r.start, r.end)).collect::<Vec<_>>()),
            [[(0, 0)], [(0, 2)]]
        );
    }

    #[test]
    fn control_tokens_and_answers_are_found() {
        let t = "<think>a < b</think> so \\boxed{\\frac{1}{2}} <int> <|eot|>";
        let found: Vec<&str> = tags(t).into_iter().map(|(r, _)| &t[r]).collect();
        assert_eq!(found, ["<think>", "</think>", "\\boxed{\\frac{1}{2}}", "<|eot|>"]);
        assert_eq!(tags("so \\boxed{4"), [(3..11, Ink::Bad)]);
        assert!(tags("a \\frac < 3").is_empty());
    }

    #[test]
    fn a_comparison_folds_what_rambles_and_keeps_where_it_got_stuck() {
        let healthy = episode(1, 1.0, "<think>\nfirst\n</think>\nso \\boxed{4}");
        let checks: String = (0..60).map(|i| format!("check {i} is fine\n")).collect();
        let stuck = "Wait, let me recheck the sign of this term.\n".repeat(14);
        let e = episode(2, 0.0, &format!("<think>\nfirst\n{checks}{stuck}"));
        let healthy = Healthy { matched_by: "prompt_hash".into(), episode: healthy };
        let t = Transcript::compare(&e, &healthy, None, 80);
        assert_eq!(t.changes, (3, 75), "{:#?}", t.rows);
        let text: Vec<&str> = t.rows.iter().map(|r| r.text.as_str()).collect();
        assert!(text.contains(&"… 53 more new lines") && text.contains(&"check 59 is fine"), "{text:#?}");
        assert!(text.iter().any(|t| t.starts_with("[▲ repeat ×14")) && text.contains(&"… 12 more new lines"));
        assert!(t.rows.len() < 40);
    }

    #[test]
    fn a_loop_is_marked_where_it_starts() {
        let e = episode(1, 0.0, &format!("<think>\nSo far so good.\nTherefore {}", "wait let me recheck ".repeat(14)));
        let t = Transcript::read(&e, Some(4096), 60);
        let notes: Vec<&Row> = t.rows.iter().filter(|r| r.kind == Kind::Note).collect();
        assert_eq!(notes.len(), 1);
        assert!(
            notes[0].text.starts_with("[▲ repeat ×14 @ tok ") && notes[0].text.contains(" · kl="),
            "{}",
            notes[0].text
        );
        let heads: Vec<&str> = t.rows.iter().filter(|r| r.kind == Kind::Head).map(|r| r.text.as_str()).collect();
        assert_eq!(heads[0], format!("PROMPT (12 tok · env=math-500 · hash={})", e.rollout.prompt_hash));
        assert_eq!(heads[2], "VERIFIER OUTPUT (exit=1 · 12ms)");
        // Line numbers start over in each section, and a wrapped line has one.
        let numbers: Vec<u32> = t.rows.iter().filter_map(|r| r.number).collect();
        assert_eq!(numbers, [1, 2, 1, 2, 3, 1]);
        let stuck: Vec<&Row> = t.rows.iter().filter(|r| r.inks.iter().any(|i| i.1 == Ink::Loop)).collect();
        assert!(stuck.len() > 3 && stuck.iter().all(|r| r.bad));
        for r in &t.rows {
            assert!(r.inks.iter().all(|(i, _)| r.text.get(i.clone()).is_some()), "{r:?}");
            assert!(r.inks.windows(2).all(|w| w[0].0.end <= w[1].0.start), "{r:?}");
        }
        // A click on the strip finds the line of the token.
        let at = e.rollout.byte(e.repeats[0].token.unwrap());
        let row = &t.rows[t.row_at(at).unwrap()];
        assert!(row.text.contains("wait let me") && row.kind == Kind::Text);
    }

    #[test]
    fn the_healthy_episode_shows_what_broke() {
        let same: String = (0..12).map(|i| format!("step {i}\n")).collect();
        let good = episode(1, 1.0, &format!("<think>\n{same}</think>\nThe answer is \\boxed{{4}}."));
        let bad = episode(2, 0.0, &format!("<think>\n{same}</think>\n**Final Answer:** 4"));
        let h = Healthy { matched_by: "prompt_hash".into(), episode: good };
        let t = Transcript::compare(&bad, &h, None, 80);
        assert_eq!(t.changes, (2, 2));
        let line = |k: Kind| t.rows.iter().find(|r| r.kind == k).unwrap().text.clone();
        assert_eq!(
            (line(Kind::Gone), line(Kind::New)),
            ("The answer is \\boxed{4}.".into(), "**Final Answer:** 4".into())
        );
        let folds: Vec<&str> = t.rows.iter().filter(|r| r.kind == Kind::Fold).map(|r| r.text.as_str()).collect();
        assert_eq!(folds, ["… 2 identical lines", "… 11 unchanged lines"]);
        assert_eq!(t.rows[t.first_change().unwrap()].kind, Kind::Gone);
    }

    #[test]
    fn rows_follow_the_filter_and_the_order() {
        let e = |id, reward, tokens, kl: Option<f64>| Episode {
            step: 40,
            rollout: Rollout {
                episode_id: id,
                reward,
                tokens,
                kl_mean: kl,
                status: Some(if reward > 0.0 { Status::Pass } else { Status::Fail }),
                ..Rollout::default()
            },
            repeats: vec![],
        };
        let episodes = vec![e(1, 1.0, 9, Some(0.1)), e(2, 0.0, 30, None), e(3, 0.0, 20, Some(0.4))];
        let page = RolloutPage { step: Some(40), episodes, ..RolloutPage::default() };
        let ids = |r: &Rollouts| -> Vec<i64> {
            r.rows(&page).iter().map(|i| page.episodes[*i as usize].rollout.episode_id).collect()
        };
        let mut r = Rollouts::default();
        assert_eq!(ids(&r), [2, 3, 1]);
        r.sort = (Sort::Kl, true);
        assert_eq!(ids(&r), [3, 1, 2]);
        r.status = Some(Status::Pass);
        r.episode = Some(3);
        assert_eq!((ids(&r), r.row(&page, &r.rows(&page))), (vec![1], Some(0)));
        assert_eq!(r.row(&page, &[]), None);
        assert_eq!((r.export(40).status.as_deref(), r.export(40).sort.as_deref()), (Some("pass"), Some("kl_desc")));
        r.mark(40, 3);
        r.mark(40, 1);
        r.mark(41, 8);
        assert_eq!((r.export(40).ids.as_deref(), r.export(40).status), (Some("1,3"), None));
        assert!(r.sql(40).contains("episode_id IN (1, 3)"));
        r.mark(40, 3);
        assert_eq!(r.marks(40), [1]);
        assert!(SORTS.iter().all(|s| Sort::parse(&sort_word(*s)) == Some(*s)));
    }

    #[test]
    fn steps_come_from_the_run() {
        let info = |step| RolloutInfo { step, ..RolloutInfo::default() };
        let d = RunDetail { rollouts: vec![info(10), info(20), info(30)], ..crate::panels::tests::detail(&[]) };
        let mut r = Rollouts::default();
        assert_eq!((r.step_of(&d), r.neighbor(&d, false), r.neighbor(&d, true)), (Some(30), Some(20), None));
        r.open(10);
        assert_eq!((r.neighbor(&d, false), r.neighbor(&d, true)), (None, Some(20)));
        assert_eq!(
            (Rollouts::nearest(&d, 24), Rollouts::nearest(&d, 25), Rollouts::nearest(&d, 99)),
            (Some(20), Some(30), Some(30))
        );
    }

    #[test]
    fn a_strip_keeps_every_spike() {
        let mut kl = vec![0.01f32; 4096];
        kl[3000] = 1.5;
        let s = spark(&kl, 300);
        assert_eq!((s.len(), s.iter().filter(|v| **v > 1.0).count()), (300, 1));
        assert_eq!((spark(&[0.1, 0.2], 300), spark(&[], 300)), (vec![0.1, 0.2], vec![]));
    }
}
