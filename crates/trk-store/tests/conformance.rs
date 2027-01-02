//! Every read path against a naive reference, in both storage modes.

use arrow_array::{cast::AsArray, types::*};
use std::{collections::BTreeMap, path::Path, sync::Arc};
use trk_core::{
    AttemptSpec, FixedCountsBatch, MetricSpec, ProjectId, RunId, ScalarColumns, WriterSpec, api::*, frame::Key,
    ingest::MetricRef,
};
use trk_store::{Mode, Store, StoreConfig, check, testing::PgSchema};

fn config(mode: Mode, dir: &Path) -> StoreConfig {
    StoreConfig { background: false, ..StoreConfig::new(mode, dir) }
}

/// Rounds per stage; a stage cycles through every kind of query.
const ROUNDS: usize = 140;

async fn suite(cfg: StoreConfig, seed: u64) {
    let compared = check::conformance(&cfg, seed, ROUNDS).await.unwrap();
    assert!(compared > ROUNDS * 10);
    plain_history(&cfg, seed).await;
    let store = Store::open(cfg).await.unwrap();
    let report = check::integrity(&store).await.unwrap();
    assert!(report.segments > 0 && report.problems.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn file_mode_matches_the_reference() {
    // TRK_SEEDS=100..140 explores other histories.
    let seeds = std::env::var("TRK_SEEDS").ok().and_then(|s| {
        let (a, b) = s.split_once("..")?;
        Some(a.parse().ok()?..b.parse().ok()?)
    });
    let tasks: Vec<_> = seeds
        .unwrap_or(0..4)
        .map(|seed| {
            tokio::spawn(async move {
                let dir = tempfile::tempdir().unwrap();
                suite(config(Mode::File, dir.path()), seed).await;
            })
        })
        .collect();
    let mut failed = vec![];
    for (i, t) in tasks.into_iter().enumerate() {
        if let Err(e) = t.await {
            failed.push((i, e.to_string()));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

/// The same answers from byte ranges in S3 as from local files, live, sealed, compacted and reopened.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cluster_mode_matches_the_reference() {
    let Some(pg) = PgSchema::cluster("conformance").await else { return };
    let dir = tempfile::tempdir().unwrap();
    suite(pg.node(dir.path()), 12).await;
    pg.close_cluster(dir.path()).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn sqlite_mode_matches_the_reference() {
    let dir = tempfile::tempdir().unwrap();
    suite(config(Mode::Sqlite, dir.path()), 7).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_mode_matches_the_reference() {
    let Some(pg) = PgSchema::new("conformance").await else { return };
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig {
        database_url: pg.url.clone(),
        database_schema: Some(pg.schema.clone()),
        ..config(Mode::Local, dir.path())
    };
    suite(cfg, 11).await;
    pg.close().await;
}

/// An attempt owns the steps from where it starts to where a later one takes over.
struct Attempt {
    id: i32,
    from: i64,
    until: i64,
}

/// A run as a plain table: what it shows now, and what it showed after each change.
struct Table {
    name: String,
    id: RunId,
    writer: i32,
    seq: i64,
    base: i64,
    attempts: Vec<Attempt>,
    shown: BTreeMap<i64, f64>,
    past: Vec<(i64, BTreeMap<i64, f64>)>,
}

struct History {
    store: Arc<Store>,
    project: ProjectId,
    metric: i32,
    random: u64,
    runs: Vec<Table>,
}

impl History {
    fn below(&mut self, n: i64) -> i64 {
        // A linear congruential generator; its upper bits are good enough here.
        self.random = self.random.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.random >> 33) as i64 % n
    }

    async fn start(&mut self, fork: Option<(usize, i64)>) {
        let name = format!("plain-{}", self.runs.len());
        let history_parent = fork.map(|(parent, step)| ForkSpec {
            parent_run: self.runs[parent].name.clone(),
            fork_step_inclusive: step,
            pinned_snapshot: None,
        });
        let new = CreateRun { name: name.clone(), history_parent, ..CreateRun::default() };
        let id = RunId(self.store.create_run(self.project, new).await.unwrap().run_id);
        let spec = WriterSpec { label: "r0".into(), ..WriterSpec::default() };
        let writer = self.store.runs.register_writer(id, &spec).await.unwrap().id.0;
        let (base, shown) = fork.map_or((0, BTreeMap::new()), |(parent, step)| {
            (step + 1, self.runs[parent].shown.range(..=step).map(|(s, v)| (*s, *v)).collect())
        });
        self.runs.push(Table { name, id, writer, seq: 0, base, attempts: vec![], shown, past: vec![] });
        self.restart(self.runs.len() - 1, None).await;
    }

    async fn restart(&mut self, run: usize, resume_step: Option<i64>) {
        let t = &mut self.runs[run];
        let made = self.store.create_attempt(t.id, AttemptSpec { resume_step, ..AttemptSpec::default() }).await;
        let from = resume_step.unwrap_or(0).max(t.base);
        t.attempts.iter_mut().for_each(|a| a.until = a.until.min(from));
        t.attempts.push(Attempt { id: made.unwrap().attempt_id, from, until: i64::MAX });
        t.shown.retain(|s, _| *s < from);
        self.remember(run).await;
    }

    async fn log(&mut self, run: usize, attempt: usize, steps: std::ops::Range<i64>) {
        let (salt, t) = (self.below(1 << 20) as f64, &mut self.runs[run]);
        t.seq += 1;
        let a = &t.attempts[attempt];
        let mut c = ScalarColumns::default();
        for s in steps {
            let value = salt + s as f64 / 1024.0;
            c.push(self.metric, Some(s), None, None, value);
            if (a.from..a.until).contains(&s) {
                t.shown.insert(s, value);
            }
        }
        let key = Key { attempt: a.id, writer: t.writer, seq: t.seq };
        self.store.append_columns(self.project, t.id, key, c, FixedCountsBatch::default()).await.unwrap();
        self.remember(run).await;
    }

    async fn remember(&mut self, run: usize) {
        let t = &mut self.runs[run];
        t.past.push((self.store.metrics.head(t.id).await.unwrap(), t.shown.clone()));
    }

    /// Asks every run what it shows now, and what it showed at some earlier time.
    async fn compare(&mut self, after: &str) {
        for run in 0..self.runs.len() {
            let floor = self.store.runs.run_head(self.runs[run].id).await.unwrap().snapshot_floor;
            let known = self.runs[run].past.iter().filter(|p| p.0 >= floor).count();
            let old = self.runs[run].past.len() - 1 - self.below(known as i64) as usize;
            let t = &self.runs[run];
            for (snapshot, want) in [(None, &t.shown), (Some(t.past[old].0), &t.past[old].1)] {
                let metrics = vec![MetricRef::Id(self.metric)];
                let q = QueryRequest { metrics, snapshot, ..QueryRequest::new(QueryKind::Scan) };
                let b = self.store.query(t.id, &q).await.unwrap().1.batch;
                let steps = b.column_by_name("step").unwrap().as_primitive::<Int64Type>().values();
                let values = b.column_by_name("value").unwrap().as_primitive::<Float64Type>().values();
                let got: Vec<(i64, f64)> = steps.iter().copied().zip(values.iter().copied()).collect();
                let want: Vec<(i64, f64)> = want.iter().map(|(s, v)| (*s, *v)).collect();
                let first = got.iter().zip(&want).find(|(g, w)| g != w);
                assert!(
                    got == want,
                    "{} after {after}, snapshot {snapshot:?}: {} rows, expected {}, first difference {first:?}",
                    t.name,
                    got.len(),
                    want.len()
                );
            }
        }
    }
}

/// Forks, rewinds and late rows against a table that is edited as they happen. Unlike the suite, it
/// takes nothing from the store: neither which attempt owns a step nor what a fork inherits.
async fn plain_history(cfg: &StoreConfig, seed: u64) {
    let store = Store::open(cfg.clone()).await.unwrap();
    let project = store.runs.ensure_project("local", "plain").await.unwrap().id;
    let metric = store.runs.intern_metrics(project, &[MetricSpec::scalar("loss")]).await.unwrap()[0].id.0;
    let mut h = History { store, project, metric, random: seed, runs: vec![] };
    h.start(None).await;
    for i in 0..48 {
        let run = h.below(h.runs.len() as i64) as usize;
        let (id, base, attempts) = (h.runs[run].id, h.runs[run].base, h.runs[run].attempts.len());
        let end = h.runs[run].shown.keys().next_back().map_or(base, |s| s + 1);
        let what = match h.below(12) {
            0 if h.runs.len() < 4 && end > 0 => {
                // Also from before the run itself began, which is its parent's history.
                let step = h.below(end);
                h.start(Some((run, step))).await;
                "a fork"
            }
            1 => {
                let step = h.below(end + 1);
                h.restart(run, Some(step)).await;
                "a rewind"
            }
            2 | 3 => {
                // Whoever was replaced may still be writing, and below its own start too.
                let (attempt, from) = (h.below(attempts as i64) as usize, h.below(end + 1));
                h.log(run, attempt, from..from + 40).await;
                "late rows"
            }
            4 | 5 => {
                h.store.seal(id).await.unwrap();
                "a seal"
            }
            6 => {
                h.store.seal(id).await.unwrap();
                h.store.metrics.compact(id, 2).await.unwrap();
                "a merge"
            }
            7 if i > 20 => {
                // Only after this, so that in a cluster no lease is left to wait for.
                h.store.close().await.unwrap();
                drop(h.store);
                h.store = Store::open(cfg.clone()).await.unwrap();
                "a restart"
            }
            _ => {
                let length = 1 + h.below(300);
                h.log(run, attempts - 1, end..end + length).await;
                "new rows"
            }
        };
        h.compare(&format!("{what} ({i})")).await;
    }
    h.store.close().await.unwrap();
}
