//! The sample project tells the story it promises, and the runs table agrees with the data.

use arrow_array::{cast::AsArray, types::*};
use std::sync::Arc;
use trk_core::{
    AttemptSpec, FixedCountsBatch, MetricSpec, RunId, RunRecordV4, RunState, ScalarColumns, ViewMode,
    api::*,
    filter::is_stale,
    frame::Key,
    ingest::MetricRef,
    rollout::{RolloutQuery, StatusCounts},
    trace::Pick,
};
use trk_store::{
    Mode, Store, StoreConfig,
    seed::{self, FORK, HERO, PARENT, POLICY, PROJECT, SeedConfig},
    testing::PgSchema,
};

async fn hits(store: &Arc<Store>, run: RunId, view: ViewName, test: Test) -> usize {
    let q = QueryRequest { view, test: Some(test), limit: Some(MAX_FIND), ..QueryRequest::new(QueryKind::Find) };
    store.query(run, &q).await.unwrap().1.batch.num_rows()
}

/// `(metric, step, writer, attempt)` of every hit.
async fn found(store: &Arc<Store>, run: RunId, q: &QueryRequest) -> Vec<(i32, i64, i32, i32)> {
    let b = store.query(run, q).await.unwrap().1.batch;
    let small = |n: &str| b.column_by_name(n).unwrap().as_primitive::<Int32Type>().values().to_vec();
    let step = b.column_by_name("step").unwrap().as_primitive::<Int64Type>().values().to_vec();
    let (metric, writer, attempt) = (small("metric"), small("writer"), small("attempt"));
    (0..step.len()).map(|i| (metric[i], step[i], writer[i], attempt[i])).collect()
}

/// Live, stale and finished runs in a mix like a real project's, with the hero in good health.
async fn check_states(store: &Arc<Store>, cfg: SeedConfig) {
    let project = store.project(PROJECT).await.unwrap().id;
    let runs = store.runs.all_runs(project).await.unwrap();
    let now = trk_store::now_ms();
    let stale = |r: &RunRecordV4| is_stale(r.state, r.last_visible_ms, now);
    let count = |f: &dyn Fn(&RunRecordV4) -> bool| runs.iter().filter(|r| f(r)).count();
    let share = |f: &dyn Fn(&RunRecordV4) -> bool| count(f) as f64 / runs.len() as f64;
    assert_eq!(count(&|r| r.state == RunState::Running && !stale(r)), 2 + 12);
    assert!((0.015..0.055).contains(&share(&stale)), "{} are stale", share(&stale));
    let is = |s: RunState| share(&move |r| r.state == s);
    assert!(is(RunState::Finished) > 0.6, "{}", is(RunState::Finished));
    for s in [RunState::Failed, RunState::Crashed, RunState::Preempted] {
        assert!((0.03..0.15).contains(&is(s)), "{} are {s:?}", is(s));
    }
    let hero = store.run(PROJECT, HERO).await.unwrap();
    let beats = |d: &RunDetail| {
        let own = d.writers.iter().filter(|w| w.record.run == d.run.id);
        own.map(|w| w.record.last_heartbeat_at.unwrap()).collect::<Vec<_>>()
    };
    let before = beats(&store.run_detail(hero.id).await.unwrap());
    assert!(before.len() == 64 && before.iter().all(|at| now - at < 30_000));
    // A server keeps the live ones alive and leaves the others alone.
    let quiet = store.run(PROJECT, "marin-535b-moe-rebal").await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    store.runs.touch_samples().await;
    let after = beats(&store.run_detail(hero.id).await.unwrap());
    assert!(after.iter().zip(&before).all(|(a, b)| a > b));
    assert!(store.run(PROJECT, HERO).await.unwrap().last_visible_ms > hero.last_visible_ms);
    assert_eq!(store.run(PROJECT, "marin-535b-moe-rebal").await.unwrap(), quiet);
    assert_eq!(runs.len(), cfg.runs + 6);
}

/// The fork leaves the hero at the hero's own first step, with other settings and a better loss.
async fn check_fork(store: &Arc<Store>, cfg: SeedConfig) {
    let run = async |name| store.run_detail(store.run(PROJECT, name).await.unwrap().id).await.unwrap();
    let (hero, fork) = (run(HERO).await, run(FORK).await);
    let link = &fork.parent.as_ref().unwrap();
    let at = hero.parent.as_ref().unwrap().link.fork_step;
    assert_eq!((link.name.as_str(), link.link.fork_step), (HERO, at));
    let last = fork.run.last_step.unwrap();
    assert!(last > cfg.steps, "it went further than the hero: {last}");
    // Same history up to the fork, down to the attempt.
    let shown = |d: &RunDetail| {
        let ranges = d.pieces.iter().filter_map(|p| Some((p.run, p.attempt, p.step_range.clone()?)));
        ranges.filter(|p| p.2.start < p.2.end).collect::<Vec<_>>()
    };
    let (a, b) = (shown(&hero), shown(&fork));
    assert_eq!(a[..5], b[..5]);
    assert_eq!((a.len(), b.len(), a[4].2.end, b[5].2.start), (6, 6, at + 1, at + 1));
    assert_eq!((fork.run.spike_count, fork.run.nan_count), (3, 14), "inherited");

    let config = |d: &RunDetail| d.run.config.clone();
    assert_eq!(config(&fork)["optim"]["learning_rate"], 2e-4);
    let mut same = config(&fork);
    same["optim"]["learning_rate"] = 3e-4.into();
    assert_eq!(same, config(&hero), "the learning rate is the only setting that differs");
    assert!(fork.run.git_sha != hero.run.git_sha && !fork.run.git_dirty && hero.run.git_dirty);
    assert_eq!(hero.run.host_meta[trk_core::GIT_DIRTY_FILES].as_array().unwrap().len(), 3);

    // Medians over the last tenth both have: lower loss, lower bits per byte, same throughput.
    let mean = async |d: &RunDetail, metric: &str, range: [i64; 2]| {
        let q = QueryRequest {
            metrics: vec![MetricRef::Name(metric.into())],
            step_range: Some(range),
            ..QueryRequest::new(QueryKind::Bands)
        };
        let b = store.query(d.run.id, &q).await.unwrap().1.batch;
        let v = b.column_by_name("median").unwrap();
        let v: Vec<f64> = match v.as_primitive_opt::<Float32Type>() {
            Some(v) => v.values().iter().map(|v| f64::from(*v)).collect(),
            None => v.as_primitive::<Float64Type>().values().to_vec(),
        };
        v.iter().sum::<f64>() / v.len() as f64
    };
    let end = [cfg.steps - (cfg.steps - at) / 4, cfg.steps + 1];
    for (metric, lo, hi) in
        [("train/loss", 0.95, 0.985), ("eval_dropless/bpb", 0.95, 0.99), ("throughput/mfu", 0.99, 1.01)]
    {
        let ratio = mean(&fork, metric, end).await / mean(&hero, metric, end).await;
        assert!((lo..hi).contains(&ratio), "{metric}: {ratio}");
    }
    let before = [at - 256, at + 1];
    assert_eq!(mean(&fork, "train/loss", before).await, mean(&hero, "train/loss", before).await);
}

/// The ledger finds what was planted and nothing else.
async fn check_health(store: &Arc<Store>, _: SeedConfig) {
    let of = async |name| {
        let id = store.run(PROJECT, name).await.unwrap().id;
        (store.health(id, None).await.unwrap(), store.run_detail(id).await.unwrap().run)
    };
    let (h, run) = of(HERO).await;
    assert_eq!((h.nans.count, h.nans.attempts.as_slice()), (14, &[1, 2, 4][..]));
    let top = h.spikes.top.as_ref().unwrap();
    assert_eq!((h.spikes.count, top.metric.as_str()), (3, "train/grad_norm"));
    assert!((top.value - 84.21).abs() < 1e-4, "{}", top.value);
    let loss = h.loss.as_ref().unwrap();
    assert!(!loss.frozen && (0.005..0.05).contains(&loss.sigma), "{loss:?}");
    assert_eq!(h.layers.as_ref().map(|l| (l.layers, l.dead.len())), Some((48, 0)));
    assert!(h.gaps.is_empty() && h.live, "{:?}", h.gaps);
    // NaNs, spikes and uncommitted files.
    assert_eq!(h.verdict(&run, trk_store::now_ms()), (Verdict::Anomaly, 3));
    let (h, _) = of("marin-535b-moe-rebal").await;
    assert!(h.gaps.is_empty() && h.layers.is_some_and(|l| l.layers == 48 && l.dead.is_empty()), "{:?}", h.gaps);
}

/// The profiles explain the dip before the rewind, and the RL run explains its lost reward.
async fn check_tables(store: &Arc<Store>, cfg: SeedConfig) {
    let id = async |name| store.run(PROJECT, name).await.unwrap().id;
    let (hero, parent) = (id(HERO).await, id(PARENT).await);
    let detail = store.run_detail(hero).await.unwrap();
    let rewind = detail.events.iter().find(|e| e.kind == "rewind").unwrap().step.unwrap();
    let all = store.traces(hero).await.unwrap();
    let list: Vec<(i64, &str, i64)> = all.iter().map(|t| (t.step, t.run.as_str(), t.ranks)).collect();
    assert_eq!(list, [(rewind - 3, PARENT, 64), (cfg.steps, HERO, 64)]);
    let (steps, runs) =
        (|t: &RunSteps| t.steps.clone(), |l: &[RunSteps]| l.iter().map(|r| r.run.clone()).collect::<Vec<_>>());
    assert_eq!(detail.traces.iter().map(|t| t.step).collect::<Vec<_>>(), [rewind - 3, cfg.steps]);
    let project = store.project(PROJECT).await.unwrap().id;
    let tables = store.table_list(project).await.unwrap();
    assert_eq!(runs(&tables.rollouts), [POLICY]);
    assert_eq!(steps(&tables.rollouts[0]), [11_200, 11_800, 12_400]);
    assert_eq!(tables.traces.len(), 3, "{tables:?}");
    let slow = store.trace_flame(hero, Some(rewind - 3), Pick::Slowest, Pick::Median).await.unwrap();
    assert_eq!((slow.target.as_str(), slow.top[0].name.as_str()), ("gpu_07", "ncclKernel_AllToAll"));
    assert!((slow.top[0].delta_ms - 168.3).abs() < 1e-3 && (slow.delta_ms - 224.0).abs() < 1e-3);
    let calm = store.trace_summary(hero, None).await.unwrap();
    assert!((calm.p99_ms - calm.p50_ms).abs() < 4.0);
    assert_eq!(store.trace_summary(id(FORK).await, None).await.unwrap().ranks.len(), 256);
    // Throughput of the rank that overheated drops against the others at the same time.
    let q = QueryRequest {
        metrics: vec![MetricRef::Name("throughput/mfu".into())],
        step_range: Some([rewind - 64, rewind]),
        max_buckets: 1,
        ..QueryRequest::new(QueryKind::Bands)
    };
    let b = store.query(parent, &q).await.unwrap().1.batch;
    let of = |n: &str| f64::from(b.column_by_name(n).unwrap().as_primitive::<Float32Type>().value(0));
    assert!(of("min") < 0.87 * of("median"), "{} {}", of("min"), of("median"));

    let rl = id(POLICY).await;
    let page = store.rollouts(rl, &RolloutQuery::default()).await.unwrap();
    assert_eq!((page.step, &page.steps[..]), (Some(12_400), &[11_200, 11_800, 12_400][..]));
    assert_eq!(page.total, StatusCounts { all: 512, pass: 184, fail: 241, trunc: 87 });
    for e in page.episodes.iter().filter(|e| e.rollout.verifier != "ok").take(4) {
        let h = store.healthy_rollout(rl, 12_400, e.rollout.episode_id).await.unwrap();
        assert_eq!((h.matched_by.as_str(), h.episode.step), ("prompt_hash", 11_200));
    }
    // The curve says what the episodes add up to.
    let q = QueryRequest {
        metrics: vec![MetricRef::Name("train/reward".into())],
        step_range: Some([12_400, 12_401]),
        ..QueryRequest::new(QueryKind::Bands)
    };
    let b = store.query(rl, &q).await.unwrap().1.batch;
    let logged = b.column_by_name("max").unwrap().as_primitive::<Float32Type>().value(0);
    assert!((f64::from(logged) - page.reward_mean).abs() < 1e-3, "{logged} {}", page.reward_mean);
}

async fn check(store: Arc<Store>, cfg: SeedConfig) {
    let done = seed::marin(&store, cfg).await.unwrap();
    eprintln!("{done:?}");
    assert_eq!(done.runs, cfg.runs + 6);
    let project = store.project(PROJECT).await.unwrap().id;
    let hero = store.run(PROJECT, HERO).await.unwrap();
    let parent = store.run(PROJECT, PARENT).await.unwrap();

    // The table's counters are the engine's, and the engine finds exactly what was planted.
    let spike = Test::Spike(Spike::default());
    assert_eq!((hero.spike_count, hero.nan_count), (3, 14));
    assert_eq!(hits(&store, hero.id, ViewName::Lineage, spike).await, 3);
    // The abandoned attempt must not hide a spike of the lineage, however far it diverged.
    let of =
        |view| QueryRequest { view, test: Some(spike), limit: Some(MAX_FIND), ..QueryRequest::new(QueryKind::Find) };
    let (shown, all) = (
        found(&store, hero.id, &of(ViewName::Lineage)).await,
        found(&store, hero.id, &of(ViewName::AllAttempts)).await,
    );
    assert!(shown.iter().all(|h| all.contains(h)), "{shown:?} is not part of {all:?}");
    // That attempt holds many more NaNs, and only `all_attempts` shows them.
    assert!(hits(&store, hero.id, ViewName::AllAttempts, Test::Nan).await > 1000);
    assert_eq!(hero.last_step, Some(cfg.steps));

    let detail = store.run_detail(hero.id).await.unwrap();
    assert_eq!(detail.metrics.len(), 3806 + seed::EVAL_BENCHMARKS.len() + 48);
    assert_eq!(
        detail.groups.iter().filter(|g| !g.key.contains("expert_counts")).count(),
        257 + seed::EVAL_BENCHMARKS.len()
    );
    assert_eq!(detail.parent.as_ref().unwrap().weights_averaged, 11);
    assert_eq!((detail.attempts.len(), detail.writers.len()), (6, 128));
    assert!(detail.attempts[3].abandoned_from.is_some());
    let kinds: Vec<&str> = detail.events.iter().map(|e| e.kind.as_str()).collect();
    assert_eq!(kinds.iter().filter(|k| **k == "rewind").count(), 1);
    assert_eq!(kinds.iter().filter(|k| **k == "fork").count(), 1);

    // Every step of every rank is there, once.
    let q = QueryRequest { metrics: vec![MetricRef::Name("train/loss".into())], ..QueryRequest::new(QueryKind::Bands) };
    let (r, a) = store.query(hero.id, &q).await.unwrap();
    assert_eq!(r.scope.view, ViewMode::Lineage);
    let counts = a.batch.column_by_name("count").unwrap().as_primitive::<Int64Type>().values().iter().sum::<i64>();
    assert_eq!(counts, (cfg.steps + 1) * 64);
    assert_eq!(a.path.as_str(), "pyramid_band");

    // Layer 31 towers over its group right before the rewind.
    let rewind = detail.events.iter().find(|e| e.kind == "rewind").unwrap().step.unwrap();
    let q = QueryRequest {
        groups: vec!["grad/norm/stacked_blocks.N.attn.w_o".into()],
        step_range: Some([rewind - 256, rewind]),
        max_buckets: 1,
        ..QueryRequest::new(QueryKind::Heatmap)
    };
    let b = store.query(hero.id, &q).await.unwrap().1.batch;
    let max = b.column_by_name("max").unwrap().as_primitive::<Float32Type>().values().to_vec();
    let layer = b.column_by_name("layer").unwrap().as_primitive::<Int32Type>().values().to_vec();
    let peak = |l: i32| max.iter().zip(&layer).filter(|(_, x)| **x == l).map(|(v, _)| *v).fold(0.0, f32::max);
    assert!((peak(31) - 14.82).abs() < 1e-5 && peak(30) < 2.5, "{} {}", peak(31), peak(30));

    // Two placement epochs, one logical answer: a dead expert stays dead, the hot one stays hot.
    let q = QueryRequest {
        metrics: vec![MetricRef::Name("moe/layer_19/expert_counts".into())],
        ..QueryRequest::new(QueryKind::RoutingSum)
    };
    let a = store.query(hero.id, &q).await.unwrap().1;
    let count = a.batch.column_by_name("count").unwrap().as_primitive::<UInt64Type>().values().to_vec();
    let mean = count.iter().sum::<u64>() as f64 / 384.0;
    assert_eq!(count[102], 0);
    assert!((count[214] as f64 / mean - 4.81).abs() < 0.05, "{}", count[214] as f64 / mean);
    let epochs = &a.metadata.iter().find(|(k, _)| k == "placement_epochs").unwrap().1;
    assert_eq!(epochs, &format!("[[{0},2],[{0},3],[{1},3]]", parent.id, hero.id));
    // The spans say where each epoch starts: at the top, at a restart, and at the fork.
    let spans = &a.metadata.iter().find(|(k, _)| k == "placement_spans").unwrap().1;
    let spans: Vec<(i64, i64, u32)> = serde_json::from_str(spans).unwrap();
    assert_eq!(
        spans.iter().map(|s| (s.1, s.2)).collect::<Vec<_>>(),
        [(parent.id.0, 2), (parent.id.0, 3), (hero.id.0, 3)]
    );
    let fork = detail.parent.as_ref().unwrap().link.fork_step;
    assert!(spans[0].0 == 0 && spans[0].0 < spans[1].0 && spans[1].0 < fork && spans[2].0 > fork, "{spans:?}");

    // Small runs carry the numbers a query over their own data gives.
    let q = RunsTableQuery { limit: Some(100_000), cols: Some("train/loss:lst".into()), ..RunsTableQuery::default() };
    let page = store.runs.query_runs_columns(project, &q).await.unwrap();
    assert_eq!(page.total, cfg.runs + 6);
    let id = page.batch.column_by_name("run_id").unwrap().as_primitive::<Int64Type>().values().to_vec();
    let of = |n: &str| page.batch.column_by_name(n).unwrap().as_primitive::<Int32Type>().values().to_vec();
    let (spikes, nans) = (of("spike_count"), of("nan_count"));
    let light: Vec<usize> = (0..id.len()).filter(|i| id[*i] > parent.id.0 + 4).collect();
    assert!(light.iter().any(|i| spikes[*i] > 0) && light.iter().any(|i| nans[*i] > 0));
    for i in light.into_iter().step_by(cfg.runs.div_ceil(150)) {
        let run = RunId(id[i]);
        let found =
            (hits(&store, run, ViewName::Lineage, spike).await, hits(&store, run, ViewName::Lineage, Test::Nan).await);
        assert_eq!(found, (spikes[i] as usize, nans[i] as usize), "run {run}");
    }

    check_states(&store, cfg).await;
    check_fork(&store, cfg).await;
    check_health(&store, cfg).await;
    check_tables(&store, cfg).await;

    // Seeding again replaces the runs and their files, and nothing else.
    let files = store.engine().io().list("segments").unwrap().len();
    assert_eq!(store.engine().io().list("tables").unwrap().len(), 6);
    let again = seed::marin(&store, cfg).await.unwrap();
    assert_eq!((again.runs, again.replaced), (cfg.runs + 6, cfg.runs + 6));
    assert_eq!(store.engine().io().list("segments").unwrap().len(), files);
    assert_eq!(store.engine().io().list("tables").unwrap().len(), 6);
    let fresh = store.run(PROJECT, HERO).await.unwrap();
    assert!(fresh.id > hero.id && (fresh.spike_count, fresh.nan_count) == (3, 14));
    assert!(store.runs.get_run_by_id(hero.id).await.is_err());
    // Not when somebody keeps work of their own there.
    store.create_run(project, CreateRun { name: "mine".into(), ..CreateRun::default() }).await.unwrap();
    let refused = seed::marin(&store, cfg).await.unwrap_err().to_string();
    assert!(refused.contains("'mine'"), "{refused}");
    assert_eq!(store.run(PROJECT, HERO).await.unwrap(), fresh);
    let report = trk_store::check::integrity(&store).await.unwrap();
    assert!(report.problems.is_empty(), "{:?}", report.problems);
}

/// Whatever somebody adds to the project is theirs, while an untouched sample is replaced.
#[tokio::test(flavor = "multi_thread")]
async fn seeding_again_never_deletes_what_somebody_added() {
    let cfg = SeedConfig { runs: 1, steps: 4096 };
    for what in ["a name like a sample's", "a note", "a batch", "a fork made while generating"] {
        let dir = tempfile::tempdir().unwrap();
        let open = || Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) });
        let store = open().await.unwrap();
        seed::marin(&store, cfg).await.unwrap();
        // A restart changes nothing about it.
        store.close().await.unwrap();
        drop(store);
        let store = open().await.unwrap();
        assert_eq!(seed::marin(&store, cfg).await.unwrap().replaced, 7);
        let hero = store.run(PROJECT, HERO).await.unwrap();
        let files = |store: &Store| store.engine().io().list("").unwrap().len();
        let before = files(&store);

        let create = async |new| RunId(store.create_run(hero.project, new).await.unwrap().run_id);
        let (run, refused) = match what {
            "a batch" => {
                // The client says it continues a run of that name, and this one has it.
                let run = create(CreateRun { name: HERO.into(), ..CreateRun::default() }).await;
                let detail = store.run_detail(run).await.unwrap();
                let (attempt, writer) = (detail.attempts.last().unwrap(), detail.writers.first().unwrap());
                let key = Key { attempt: attempt.record.id.0, writer: writer.record.id.0, seq: 1 << 20 };
                let loss = store.runs.metrics(hero.project).await.unwrap().by_name["train/loss"].0;
                let mut c = ScalarColumns::default();
                c.push(loss, Some(cfg.steps + 1), None, None, 0.375);
                store.append_columns(hero.project, run, key, c, FixedCountsBatch::default()).await.unwrap();
                (run, seed::marin(&store, cfg).await)
            }
            "a note" => {
                let patch = PatchRun { notes: Some("keep this one".into()), ..PatchRun::default() };
                store.patch_run(hero.id, patch, None).await.unwrap();
                (hero.id, seed::marin(&store, cfg).await)
            }
            "a fork made while generating" => {
                let mut seeding = Box::pin(seed::marin(&store, cfg));
                // It is generating by now, and has seen nothing but its own runs.
                assert!(futures::poll!(&mut seeding).is_pending());
                let history_parent =
                    Some(ForkSpec { parent_run: HERO.into(), fork_step_inclusive: cfg.steps, pinned_snapshot: None });
                let run = create(CreateRun { name: "mine".into(), history_parent, ..CreateRun::default() }).await;
                (run, seeding.await)
            }
            _ => {
                let group = Some("lr-sweep".into());
                let run = create(CreateRun { name: "lr-sweep-00042".into(), group, ..CreateRun::default() }).await;
                (run, seed::marin(&store, cfg).await)
            }
        };
        let (name, e) = (store.runs.get_run_by_id(run).await.unwrap().name, refused.unwrap_err().to_string());
        assert!(e.contains(&format!("'{name}'")) && e.contains("--data"), "{what}: {e}");
        // The sample and all of its files are as they were, and nothing new was left behind.
        assert_eq!(store.run(PROJECT, HERO).await.unwrap().id, hero.id, "{what}");
        assert_eq!(files(&store), before, "{what}");
        drop(store);
        let store = open().await.unwrap();
        let detail = store.run_detail(run).await.unwrap();
        match what {
            "a batch" => assert_eq!(detail.attempts.last().unwrap().steps.unwrap()[1], cfg.steps + 1),
            "a fork made while generating" => assert_eq!(detail.parent.unwrap().link.parent_run, hero.id),
            _ => {}
        }
    }
}

/// A heartbeat that nobody sent needs more than what a client can write into its own metadata.
#[tokio::test]
async fn only_samples_look_alive_without_a_writer() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await.unwrap();
    let project = store.runs.ensure_project("local", "lab").await.unwrap().id;
    let host_meta = serde_json::json!({ "sample": "live" });
    let new = CreateRun { name: "mine".into(), host_meta, ..CreateRun::default() };
    let run = RunId(store.create_run(project, new).await.unwrap().run_id);
    store.create_attempt(run, AttemptSpec::default()).await.unwrap();
    let before = store.runs.get_run_by_id(run).await.unwrap();
    store.runs.touch_samples().await;
    assert_eq!(store.runs.get_run_by_id(run).await.unwrap(), before);
}

/// A name that is already there keeps its id, so the layers' ids need not be in order.
#[tokio::test(flavor = "multi_thread")]
async fn routing_counts_belong_to_their_layer_whatever_its_id() {
    let mut answers = vec![];
    for known in [vec![], vec!["moe/layer_40/expert_counts", "moe/layer_1/expert_counts"]] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.unwrap();
        let project = store.runs.ensure_project("marin", PROJECT).await.unwrap().id;
        let specs: Vec<MetricSpec> = known.into_iter().map(MetricSpec::fixed_counts).collect();
        store.runs.intern_metrics(project, &specs).await.unwrap();
        seed::marin(&store, SeedConfig { runs: 0, steps: 4096 }).await.unwrap();
        let hero = store.run(PROJECT, HERO).await.unwrap().id;
        let q = QueryRequest {
            groups: vec!["moe/layer_N/expert_counts".into()],
            ..QueryRequest::new(QueryKind::RoutingSum)
        };
        let b = store.query(hero, &q).await.unwrap().1.batch;
        let layer = b.column_by_name("layer").unwrap().as_primitive::<Int32Type>().values().to_vec();
        let count = b.column_by_name("count").unwrap().as_primitive::<UInt64Type>().values().to_vec();
        assert_eq!((layer.len(), layer.iter().filter(|l| **l == 1).count()), (48 * 384, 384));
        answers.push(layer.into_iter().zip(count).collect::<Vec<_>>());
        let report = trk_store::check::integrity(&store).await.unwrap();
        assert!(report.problems.is_empty(), "{:?}", report.problems);
    }
    assert!(answers[0] == answers[1], "every layer has the counts it has in an empty store");
}

#[tokio::test(flavor = "multi_thread")]
async fn file_mode_seeds_a_queryable_project() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.unwrap();
    check(store, SeedConfig { runs: 600, steps: 65_536 }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_mode_seeds_a_queryable_project() {
    let Some(pg) = PgSchema::new("seed").await else { return };
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig {
        database_url: pg.url.clone(),
        database_schema: Some(pg.schema.clone()),
        ..StoreConfig::new(Mode::Local, dir.path())
    };
    let store = Store::open(cfg.clone()).await.unwrap();
    check(store.clone(), SeedConfig { runs: 300, steps: 32_768 }).await;
    drop(store);
    // A restart reads the same project back from the database.
    let store = Store::open(StoreConfig { read_only: true, ..cfg }).await.unwrap();
    assert_eq!(store.run(PROJECT, HERO).await.unwrap().nan_count, 14);
    drop(store);
    pg.close().await;
}
