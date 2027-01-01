//! Loads profiles, rollouts, and the files made from them.

use super::{Answer, Failure, Key, Memo, Meta, Pace, Session, Slot, Tag};
use crate::{
    link::Screen,
    scene::{FAVORITE_RUN, Scene},
};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use trk_core::{
    api::{RunDetail, RunSteps, TableList},
    rollout::{Episode, Healthy, RolloutPage, RolloutQuery},
    trace::{Flame, TraceSummary},
};
use trk_viz_data::{Ask, File, Of};

/// Other runs may log profiles at any time; the list of them is this old at most, in seconds.
const LIST_REFRESH: f64 = 10.0;
/// Slow safety poll while the live control plane is connected, so nothing stays stale permanently.
const LIVE_LIST_REFRESH: f64 = 30.0;
/// Transcripts are fetched this many rows ahead, and more of them once this few are left.
const AHEAD: usize = 24;
const LOW: usize = 8;
/// Transcripts kept.
const KEPT: usize = 400;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    List,
    Summary,
    Flame,
    Page,
    Texts,
    Healthy,
    File,
}

/// `None` once it is known that no earlier episode passed.
type Counterpart = Option<Arc<Healthy>>;

#[derive(Default)]
pub(super) struct Files {
    list: Slot<TableList>,
    round: u64,
    dirty: bool,
    summary: Slot<TraceSummary>,
    flame: Slot<Flame>,
    page: Slot<RolloutPage>,
    /// These two only say what was asked; the answers go into the maps below.
    texts: Slot<()>,
    healthy: Slot<()>,
    /// By step and episode.
    read: HashMap<(i64, i64), Arc<Episode>>,
    counterparts: HashMap<(i64, i64), Counterpart>,
    rows: Memo<Arc<Vec<u32>>>,
    fetching: Vec<u64>,
    ready: Vec<Result<File, Failure>>,
}

impl Files {
    pub fn forget_run(&mut self) {
        *self = Self {
            list: std::mem::take(&mut self.list),
            round: self.round,
            dirty: self.dirty,
            fetching: std::mem::take(&mut self.fetching),
            ready: std::mem::take(&mut self.ready),
            ..Self::default()
        };
    }
    pub fn failure(&self) -> Option<(&Failure, f64)> {
        fn of<T>(s: &Slot<T>) -> Option<(&Failure, f64)> {
            s.failed.as_ref().map(|(_, f, at)| (f, *at))
        }
        let all = [of(&self.summary), of(&self.flame), of(&self.page), of(&self.texts), of(&self.list)];
        all.into_iter().flatten().next()
    }
    pub fn retry(&mut self) {
        self.list.failed = None;
        self.summary.failed = None;
        self.flame.failed = None;
        self.page.failed = None;
        self.texts.failed = None;
        self.healthy.failed = None;
    }
    pub fn bump(&mut self) {
        self.dirty = true;
    }
    pub fn is_loading(&self) -> bool {
        self.summary.sent.is_some()
            || self.flame.sent.is_some()
            || self.page.sent.is_some()
            || self.texts.sent.is_some()
            || !self.fetching.is_empty()
    }

    pub fn receive(&mut self, part: Part, seq: u64, meta: Meta, answer: Result<Answer, Failure>, now: f64) {
        macro_rules! file {
            ($slot:ident, $kind:ident $(, $open:tt)?) => {{
                let answer = answer.map(|a| match a {
                    Answer::$kind(v) => $($open)? v,
                    other => unreachable!("asked for {part:?}, got {other:?}"),
                });
                self.$slot.receive(seq, meta, answer, now);
            }};
        }
        match part {
            Part::List => file!(list, Tables),
            Part::Summary => file!(summary, Summary, *),
            Part::Flame => file!(flame, Flame, *),
            Part::Page => file!(page, Rollouts, *),
            Part::Texts => {
                if let Ok(Answer::Rollouts(p)) = &answer {
                    // One that is no longer waited for still holds transcripts worth keeping.
                    let all = p.episodes.iter().map(|e| ((e.step, e.rollout.episode_id), Arc::new(e.clone())));
                    self.read.extend(all.filter(|(k, _)| self.page.value().is_some_and(|p| p.step == Some(k.0))));
                }
                self.texts.receive(seq, meta, answer.map(|_| ()), now);
            }
            Part::Healthy => {
                let Some([step, episode]) = self.healthy.sent.as_ref().filter(|s| s.0 == seq).and_then(|s| s.1.range)
                else {
                    return;
                };
                let found = match answer {
                    Ok(Answer::Healthy(h)) => Some(Arc::new(*h)),
                    // Nothing to compare with is an answer as well.
                    Err(e) if !e.is_temporary() => None,
                    answer => {
                        self.healthy.receive(seq, meta, answer.map(|_| ()), now);
                        return;
                    }
                };
                self.counterparts.insert((step, episode), found);
                self.healthy.sent = None;
            }
            Part::File => {
                let Some(i) = self.fetching.iter().position(|f| *f == seq) else { return };
                self.fetching.swap_remove(i);
                let file = answer.map(|a| match a {
                    Answer::File(f) => f,
                    other => unreachable!("asked for {part:?}, got {other:?}"),
                });
                self.ready.push(file);
            }
        }
    }
}

impl Session {
    /// Steps of the open run that the screen can show, or a run that has some.
    fn has_steps(&self, scene: &mut Scene, d: &RunDetail) -> bool {
        let on_traces = scene.screen == Screen::Traces;
        if if on_traces { !d.traces.is_empty() } else { !d.rollouts.is_empty() } {
            return true;
        }
        if let Some(l) = self.files.list.value() {
            let runs = if on_traces { &l.traces } else { &l.rollouts };
            let pick = runs.iter().find(|r| r.run == FAVORITE_RUN).or(runs.first());
            if let Some(r) = pick {
                scene.stand_in(&r.run);
            }
        }
        false
    }

    pub(super) fn ask_table_list(&mut self, project: &str, now: f64, wake: &mut f64) {
        if self.files.dirty && self.files.list.sent.is_none() {
            self.files.dirty = false;
            self.files.round += 1;
        } else if let Some(h) = &self.files.list.have
            && self.files.list.sent.is_none()
        {
            let period = if self.client.live_status() == trk_viz_data::LiveStatus::Live {
                LIVE_LIST_REFRESH
            } else {
                LIST_REFRESH
            };
            let due = h.at + period;
            if now >= due && h.key.refresh == self.files.round {
                self.files.round += 1;
            } else if now < due {
                *wake = wake.min(due - now);
            }
        }
        let key = Key { project: project.into(), refresh: self.files.round, ..Key::default() };
        if self.files.list.due(&key, Pace::Now, now, wake) {
            let seq = self.next();
            self.files.list.send(seq, key, now);
            self.client.ask((super::Part::File(Part::List), seq), Ask::Tables { project: project.into() });
        }
    }

    pub(super) fn ask_files(&mut self, scene: &mut Scene, now: f64, wake: &mut f64) {
        if !matches!(scene.screen, Screen::Traces | Screen::Rollouts) {
            return;
        }
        let Some(project) = scene.project.clone() else { return };
        self.ask_table_list(&project, now, wake);
        let Some(d) = self.detail().cloned() else { return };
        if !self.has_steps(scene, &d) {
            if scene.run.as_ref() != Some(&d.run.name) {
                // Another run stands in from here on; its data has to be asked for.
                *wake = 0.0;
            }
            return;
        }
        let base = Key { project, run: d.run.name.clone(), ..Key::default() };
        if scene.screen == Screen::Traces {
            self.ask_profile(scene, &d, base, now, wake);
        } else {
            self.ask_rollouts(scene, &d, base, now, wake);
        }
    }

    fn send_of(&mut self, part: Part, key: &Key, of: Of) -> u64 {
        let seq = self.next();
        let tag: Tag = (super::Part::File(part), seq);
        self.client.ask(tag, Ask::Of { project: key.project.clone(), run: key.run.clone(), of });
        seq
    }

    fn ask_profile(&mut self, scene: &Scene, d: &RunDetail, base: Key, now: f64, wake: &mut f64) {
        let Some(step) = scene.traces.step_of(&d.traces) else { return };
        // A profile logged again for the same step has another size.
        let size = d.traces.iter().find(|t| t.step == step).map_or(0, |t| t.bytes as u64);
        let base = Key { range: Some([step, step]), refresh: size, ..base };
        if self.files.summary.due(&base, Pace::Now, now, wake) {
            let seq = self.send_of(Part::Summary, &base, Of::Summary { step });
            self.files.summary.send(seq, base.clone(), now);
        }
        let (target, reference) = (scene.traces.target, scene.traces.reference);
        let key = Key { more: vec![target.to_string(), reference.to_string()], ..base };
        if self.files.flame.due(&key, Pace::Now, now, wake) {
            let seq = self.send_of(Part::Flame, &key, Of::Flame { step, target, reference });
            self.files.flame.send(seq, key, now);
        }
    }

    fn ask_rollouts(&mut self, scene: &Scene, d: &RunDetail, base: Key, now: f64, wake: &mut f64) {
        let Some(step) = scene.rollouts.step_of(d) else { return };
        let q = scene.rollouts.filter.trim().to_owned();
        let size = d.rollouts.iter().find(|r| r.step == step).map_or(0, |r| r.counts.all as u64);
        let base = Key { range: Some([step, step]), refresh: size, ..base };
        let key = Key { more: vec![q.clone()], ..base.clone() };
        let typing = self.files.page.have.as_ref().is_some_and(|h| h.key.more != key.more);
        if self.files.page.due(&key, if typing { Pace::Settle } else { Pace::Now }, now, wake) {
            let query = RolloutQuery {
                step: Some(step),
                q: Some(q).filter(|q| !q.is_empty()),
                fields: Some("meta".into()),
                ..RolloutQuery::default()
            };
            let seq = self.send_of(Part::Page, &key, Of::Rollouts(query));
            self.files.page.send(seq, key, now);
        }
        let Some(page) = self.files.page.value().cloned().filter(|p| p.step == Some(step)) else { return };
        let rows = self.rollout_rows(scene);
        let Some(row) = scene.rollouts.row(&page, &rows) else { return };
        let id = |i: usize| page.episodes[rows[i] as usize].rollout.episode_id;
        let episode = id(row);

        // The transcript on screen, and those that `j` and `k` get to next.
        let missing = |files: &Files, reach: usize| -> Vec<i64> {
            let mut near: Vec<usize> = (row.saturating_sub(reach)..(row + reach + 1).min(rows.len())).collect();
            near.sort_by_key(|i| i.abs_diff(row));
            near.into_iter().map(id).filter(|e| !files.read.contains_key(&(step, *e))).collect()
        };
        let low = missing(&self.files, LOW);
        let coming = |e: &i64| {
            let sent = self.files.texts.sent.as_ref();
            sent.is_some_and(|(_, k, _)| k.range == base.range && k.more.contains(&e.to_string()))
        };
        let open = low.first() == Some(&episode);
        if !low.is_empty() && (self.files.texts.sent.is_none() || (open && !coming(&episode))) {
            let ids: Vec<String> = missing(&self.files, AHEAD).iter().map(i64::to_string).collect();
            let key = Key { more: ids.clone(), ..base.clone() };
            if self.files.texts.due(&key, Pace::Now, now, wake) {
                if self.files.read.len() > KEPT {
                    let near: HashSet<i64> =
                        (row.saturating_sub(AHEAD)..(row + AHEAD + 1).min(rows.len())).map(id).collect();
                    self.files.read.retain(|(s, e), _| *s == step && near.contains(e));
                }
                let query = RolloutQuery { step: Some(step), ids: Some(ids.join(",")), ..RolloutQuery::default() };
                let seq = self.send_of(Part::Texts, &key, Of::Rollouts(query));
                self.files.texts.send(seq, key, now);
            }
        }

        let key = Key { range: Some([step, episode]), refresh: 0, ..base };
        if !self.files.counterparts.contains_key(&(step, episode))
            && self.files.healthy.due(&key, Pace::Settle, now, wake)
        {
            let seq = self.send_of(Part::Healthy, &key, Of::Healthy { step, episode });
            self.files.healthy.send(seq, key, now);
        }
    }

    // --------------------------------------------------------------------------------- reading

    /// Runs of the project that logged profiles, or rollouts.
    pub fn runs_with(&self, screen: Screen) -> &[RunSteps] {
        let list = self.files.list.value();
        list.map_or(&[], |l| if screen == Screen::Traces { &l.traces } else { &l.rollouts })
    }
    /// Whether it is known which runs those are.
    pub fn knows_files(&self) -> bool {
        self.files.list.have.is_some()
    }
    pub fn profile(&self) -> Option<&Arc<TraceSummary>> {
        self.files.summary.value()
    }
    pub fn flame(&self) -> Option<&Arc<Flame>> {
        self.files.flame.value()
    }
    pub fn flame_version(&self) -> u64 {
        self.files.flame.version()
    }
    /// Why the profile or the rollouts asked for are not here.
    pub fn file_failure(&self) -> Option<&Failure> {
        self.files.failure().map(|f| f.0)
    }
    /// The episodes of a step without their transcripts.
    pub fn page(&self) -> Option<&Arc<RolloutPage>> {
        self.files.page.value()
    }
    pub fn page_version(&self) -> u64 {
        self.files.page.version()
    }
    /// Rows of the list, as positions in the page.
    pub fn rollout_rows(&mut self, scene: &Scene) -> Arc<Vec<u32>> {
        let Some(page) = self.files.page.value() else { return Arc::default() };
        let r = &scene.rollouts;
        let status = r.status.map_or(0, |s| s as u64 + 1);
        let inputs = [self.files.page.version(), status, r.sort.0 as u64, u64::from(r.sort.1)];
        self.files.rows.get(0, &inputs, || Arc::new(r.rows(page)))
    }
    pub fn transcript(&self, step: i64, episode: i64) -> Option<&Arc<Episode>> {
        self.files.read.get(&(step, episode))
    }
    /// The healthy episode to compare with, and whether that is known already.
    pub fn counterpart(&self, step: i64, episode: i64) -> Option<Option<&Arc<Healthy>>> {
        self.files.counterparts.get(&(step, episode)).map(Option::as_ref)
    }

    /// Fetches a file. It turns up in [`Self::take_files`].
    pub fn fetch(&mut self, scene: &Scene, of: Of) {
        let (Some(project), Some(run)) = (scene.project.clone(), scene.run.clone()) else { return };
        let key = Key { project, run, ..Key::default() };
        let seq = self.send_of(Part::File, &key, of);
        self.files.fetching.push(seq);
    }
    pub fn take_files(&mut self) -> Vec<Result<File, Failure>> {
        std::mem::take(&mut self.files.ready)
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{drive, seeded};
    use super::*;
    use crate::Link;
    use std::time::Instant;
    use trk_core::{
        rollout::Status,
        trace::{Pick, gpu},
    };
    use trk_viz_data::Client;

    #[test]
    fn a_profile_loads_and_follows_the_ranks_picked() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("screen=traces&run=marin-535b-hero"));
        let start = Instant::now();
        drive(&mut s, &mut scene, start, |s, _| s.profile().is_some() && s.flame().is_some());
        let d = s.detail().unwrap().clone();
        // The run's own profile and the one its parent recorded before the rewind.
        assert_eq!((d.traces.len(), s.profile().unwrap().step), (2, d.traces[1].step));
        scene.traces.open(d.traces[0].step);
        drive(&mut s, &mut scene, start, |s, _| s.flame().is_some_and(|f| f.step == d.traces[0].step));
        let f = s.flame().unwrap();
        assert_eq!(
            (f.target.as_str(), f.reference.as_str(), f.top[0].name.as_str()),
            ("gpu_07", "median", "ncclKernel_AllToAll")
        );
        scene.traces.compare(Pick::Rank(12), Pick::Rank(3));
        drive(&mut s, &mut scene, start, |s, _| s.flame().is_some_and(|f| f.target == gpu(12)));
        assert_eq!(s.flame().unwrap().reference, gpu(3));
        s.fetch(&scene, Of::Perfetto { step: d.traces[0].step, rank: 7 });
        let mut files = vec![];
        drive(&mut s, &mut scene, start, |s, _| {
            files.extend(s.take_files());
            !files.is_empty()
        });
        let file = files.remove(0).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&file.bytes).unwrap();
        assert!(file.name.ends_with("gpu07.perfetto.json") && json["traceEvents"].as_array().unwrap().len() > 3000);
    }

    #[test]
    fn a_run_without_rollouts_shows_those_of_another() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("screen=rollouts&run=marin-535b-hero&status=fail&diff=1"));
        let start = Instant::now();
        let open = |s: &mut Session, scene: &Scene| -> Option<(i64, i64)> {
            let page = s.page()?.clone();
            let rows = s.rollout_rows(scene);
            let row = scene.rollouts.row(&page, &rows)?;
            Some((page.step?, page.episodes[rows[row] as usize].rollout.episode_id))
        };
        drive(&mut s, &mut scene, start, |s, scene| {
            open(s, scene)
                .is_some_and(|(step, id)| s.transcript(step, id).is_some() && s.counterpart(step, id).is_some())
        });
        assert_eq!((scene.run.as_deref(), scene.stands_in_for()), (Some("prime-rl-grpo-32b"), Some("marin-535b-hero")));
        assert_eq!(s.runs_with(Screen::Rollouts).len(), 1);
        let (step, id) = open(&mut s, &scene).unwrap();
        let rows = s.rollout_rows(&scene);
        let page = s.page().unwrap().clone();
        assert!(rows.iter().all(|r| page.episodes[*r as usize].rollout.status == Some(Status::Fail)));
        // The list comes without texts, the open episode with them, and so do those `j` gets to next.
        assert!(page.episodes[0].rollout.completion.is_empty());
        assert!(!s.transcript(step, id).unwrap().rollout.completion.is_empty());
        let next = page.episodes[rows[5] as usize].rollout.episode_id;
        assert!(s.transcript(step, next).is_some());
        let h = s.counterpart(step, id).flatten().unwrap();
        assert_eq!((h.matched_by.as_str(), h.episode.rollout.status), ("prompt_hash", Some(Status::Pass)));
        assert!(h.episode.step < step);

        s.fetch(&scene, Of::Export { step, query: scene.rollouts.export(step) });
        let mut files = vec![];
        drive(&mut s, &mut scene, start, |s, _| {
            files.extend(s.take_files());
            !files.is_empty()
        });
        let file = files.remove(0).unwrap();
        assert!(file.name.ends_with(".parquet") && file.bytes.starts_with(b"PAR1") && file.bytes.ends_with(b"PAR1"));

        // Back on the curves, the run that was open before is open again.
        scene.go(Screen::Run);
        drive(&mut s, &mut scene, start, |s, _| s.detail().is_some_and(|d| d.run.name == "marin-535b-hero"));
    }
}
