//! The virtual tables. Each is built from the query the UI would send for the same facts, so the
//! two cannot disagree.

use crate::rollouts::Files;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int32Type, Int64Type, UInt64Type},
};
use std::{
    collections::{BTreeSet, HashMap},
    hash::{DefaultHasher, Hash, Hasher},
    sync::Arc,
};
use trk_core::{
    Clock, Error, MetricId, MetricKind, Result, RunId,
    api::{CountKind, DEAD_BELOW, QueryKind, QueryRequest, RunDetail, RunsTableQuery, Spike, SqlRequest, Test},
};
use trk_store::Store;

/// Tables of the project, then those of one run.
pub const NAMES: [&str; 5] = ["runs", "anomalies", "routing", "metrics", "rollouts"];
/// Those without a history. They show what there is now, whatever the snapshot of a query.
pub const LIVE: [&str; 2] = ["runs", "rollouts"];

pub struct Loaded {
    /// Without `rollouts`, which are read while the query runs.
    pub tables: Vec<(&'static str, RecordBatch)>,
    pub run: Option<RunId>,
    pub snapshot: Option<i64>,
}

/// Run, snapshot, lineage epoch, names of the writers and table.
type Key = (RunId, i64, i64, u64, &'static str);

/// Tables of runs, kept per snapshot, and of files of rollouts, which do not follow snapshots. `runs`
/// itself changes all the time and is built each time.
#[derive(Clone)]
pub struct Tables {
    enabled: bool,
    of_runs: moka::sync::Cache<Key, RecordBatch>,
    pub(crate) of_files: Files,
}

impl Tables {
    pub fn new(enabled: bool) -> Self {
        fn cache<K: std::hash::Hash + Eq + Send + Sync + 'static>(enabled: bool) -> moka::sync::Cache<K, RecordBatch> {
            let weigh = |_: &K, b: &RecordBatch| u32::try_from(b.get_array_memory_size()).unwrap_or(u32::MAX);
            let cap = if enabled { 64 << 20 } else { 0 };
            moka::sync::Cache::builder().max_capacity(cap).weigher(weigh).build()
        }
        Self { enabled, of_runs: cache(enabled), of_files: cache(enabled) }
    }
}

impl Default for Tables {
    fn default() -> Self {
        Self::new(true)
    }
}

pub(crate) fn table(columns: Vec<(&str, ArrayRef)>) -> Result<RecordBatch> {
    Ok(RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, true)))?)
}

pub(crate) fn floats(values: impl IntoIterator<Item = Option<f64>>) -> ArrayRef {
    Arc::new(values.into_iter().collect::<Float64Array>())
}
pub(crate) fn longs(values: impl IntoIterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(values.into_iter().collect::<Int64Array>())
}
fn ints(values: impl IntoIterator<Item = i32>) -> ArrayRef {
    Arc::new(Int32Array::from_iter_values(values))
}

impl Tables {
    /// Builds the tables a query reads, all but those in [`LIVE`] from one snapshot.
    pub async fn load(&self, store: &Store, request: &SqlRequest, wanted: &BTreeSet<String>) -> Result<Loaded> {
        let project = match &request.project {
            Some(p) => store.project(p).await?,
            None => {
                let mut all = store.runs.list_projects().await?;
                match (all.pop(), all.is_empty()) {
                    (Some((p, _)), true) => p,
                    (None, _) => return Err(Error::NotFound("the store holds no project yet".into())),
                    _ => return Err(Error::invalid("the store holds several projects; name one")),
                }
            }
        };
        let of_run_builtin = NAMES[1..4].iter().copied().find(|n| wanted.contains(*n));
        let of_run_any = wanted.iter().find(|n| n.as_str() != NAMES[0]).map(String::as_str);
        let run = match (&request.run, of_run_any) {
            (Some(name), _) => Some(store.run(&project.slug, name).await?.id),
            (None, Some(t)) if NAMES[1..].contains(&t) => {
                return Err(Error::Invalid(format!("table '{t}' describes one run; name it")));
            }
            (None, Some(t)) => {
                let names = NAMES.join(", ");
                return Err(Error::Invalid(format!(
                    "table '{t}' not found; there are {names} (or name a run to query custom tables)"
                )));
            }
            (None, None) if request.snapshot.is_some() => {
                return Err(Error::invalid("a snapshot is one of a run; name the run as well"));
            }
            (None, None) => None,
        };
        let mut out = Loaded { tables: vec![], run, snapshot: None };
        let detail = match (run, of_run_builtin) {
            (Some(run), Some(_)) => Some(store.run_detail_at(run, request.snapshot).await?),
            (Some(run), None) => {
                let q = QueryRequest { snapshot: request.snapshot, ..QueryRequest::new(QueryKind::Summary) };
                out.snapshot = Some(store.resolve(run, &q).await?.scope.snapshot);
                None
            }
            _ => None,
        };
        if wanted.contains(NAMES[0]) {
            out.tables.push((NAMES[0], runs(store, &project).await?));
        }
        let Some(d) = detail else { return Ok(out) };
        out.snapshot = Some(d.snapshot);
        let named = names(&d);
        let use_cache = self.enabled && store.cache_enabled();
        for name in NAMES[1..4].iter().copied().filter(|n| wanted.contains(*n)) {
            let key = (d.run.id, d.snapshot, d.lineage_epoch, named, name);
            let batch = match use_cache.then(|| self.of_runs.get(&key)).flatten() {
                Some(b) => b,
                None => {
                    let b = match name {
                        "anomalies" => anomalies(store, &d).await?,
                        "routing" => routing(store, &d).await?,
                        _ => metrics(&d)?,
                    };
                    if use_cache {
                        self.of_runs.insert(key, b.clone());
                    }
                    b
                }
            };
            out.tables.push((name, batch));
        }
        Ok(out)
    }
}

/// Every run of the project, with the numbers the runs table shows.
async fn runs(store: &Store, project: &trk_core::ProjectRecord) -> Result<RecordBatch> {
    const COLS: &str = "group,loss,bpb,grad_max,lr,mfu,parent,created_at,last_visible_ms";
    let q = RunsTableQuery {
        sort: Some("run_id:asc".into()),
        limit: Some(usize::MAX),
        cols: Some(COLS.into()),
        ..RunsTableQuery::default()
    };
    let b = store.runs.query_runs_columns(project.id, &q).await?.batch;
    let column = |name: &str| b.column_by_name(name).cloned().ok_or_else(|| Error::Corrupt(format!("no '{name}'")));
    let id = column("run_id")?;
    let id = id.as_primitive::<Int64Type>();
    let name = column("name")?;
    let names: HashMap<i64, &str> = id.values().iter().copied().zip(name.as_string::<i32>().iter().flatten()).collect();
    let parent = column("parent")?;
    let parent = parent.as_primitive_opt::<Int64Type>();
    let forked: StringArray = (0..b.num_rows())
        .map(|i| parent.filter(|p| p.is_valid(i)).and_then(|p| names.get(&p.value(i)).copied()))
        .collect();
    // A project whose runs have no group at all gets an untyped empty column.
    let text = |a: ArrayRef| -> ArrayRef {
        if a.as_string_opt::<i32>().is_some() { a } else { Arc::new(StringArray::new_null(a.len())) }
    };
    let (group, bpb) = (text(column("group")?), column("bpb")?);
    table(vec![
        ("name", name.clone()),
        ("group", group.clone()),
        ("state", column("state")?),
        ("step", column("step")?),
        ("loss", column("loss")?),
        ("bpb", bpb.clone()),
        ("grad_max", column("grad_max")?),
        ("lr", column("lr")?),
        ("spikes", column("spike_count")?),
        ("nans", column("nan_count")?),
        ("forked_from", Arc::new(forked)),
        ("mfu", column("mfu")?),
        ("created_ms", column("created_at")?),
        ("seen_ms", column("last_visible_ms")?),
        // Other names for the same columns. `group` alone is a keyword.
        ("run_id", name),
        ("run_group", group),
        ("eval_bpb", bpb),
    ])
}

/// Label by any id a writer goes by.
fn writers(d: &RunDetail) -> HashMap<i32, String> {
    d.writers.iter().map(|w| (w.record.id.0, w.record.spec.label.clone())).collect()
}

/// Changes with what the writers are called, which registering one again does without a new snapshot.
fn names(d: &RunDetail) -> u64 {
    let mut h = DefaultHasher::new();
    d.writers.iter().for_each(|w| (w.record.id.0, w.canonical, &w.record.spec.label).hash(&mut h));
    h.finish()
}

/// Most spikes and NaNs of a run that fit in a table, at some 150 bytes each.
const MAX_ANOMALIES: usize = 500_000;

/// Every spike and NaN the lineage shows. Sums over a part of them would be wrong without a sign of
/// it, so a run with too many has no such table.
async fn anomalies(store: &Store, d: &RunDetail) -> Result<RecordBatch> {
    let test = Test::Anomaly(Spike::default());
    let q = QueryRequest { snapshot: Some(d.snapshot), test: Some(test), ..QueryRequest::new(QueryKind::Find) };
    let scope = store.resolve(d.run.id, &q).await?.scope;
    let b = store.metrics.find(&scope, test, MAX_ANOMALIES + 1).await?.batch;
    if b.num_rows() > MAX_ANOMALIES {
        return Err(Error::TooLarge(format!(
            "the run has more than {MAX_ANOMALIES} spikes and NaNs, too many for the table 'anomalies'; \
             'runs' counts them, and 'metrics' counts the NaNs of every metric"
        )));
    }
    let bad = || Error::Corrupt("unexpected columns in a find result".into());
    let get = |n: &str| b.column_by_name(n).ok_or_else(bad);
    let small = |n: &str| -> Result<Vec<i32>> {
        Ok(get(n)?.as_primitive_opt::<Int32Type>().ok_or_else(bad)?.values().to_vec())
    };
    let (metric, writer, attempt) = (small("metric")?, small("writer")?, small("attempt")?);
    let is_nan = get("is_nan")?.as_boolean_opt().ok_or_else(bad)?.clone();
    let value = get("value")?;
    let value = |i: usize| match (value.as_primitive_opt::<Float64Type>(), value.as_primitive_opt::<Float32Type>()) {
        // Logged as NaN and shown as NaN: NULL would read as "no value".
        _ if is_nan.value(i) => f64::NAN,
        (Some(v), _) => v.value(i),
        (_, Some(v)) => f64::from(v.value(i)),
        _ => f64::NAN,
    };
    let names: HashMap<MetricId, &str> = d.metrics.iter().map(|m| (m.id, m.name.as_str())).collect();
    let labels = writers(d);
    let attempts: HashMap<i32, (i32, &str)> =
        d.attempts.iter().map(|a| (a.record.id.0, (a.record.number, a.run_name.as_str()))).collect();
    let rows = 0..b.num_rows();
    table(vec![
        (
            "kind",
            Arc::new(StringArray::from_iter_values(
                rows.clone().map(|i| if is_nan.value(i) { "nan" } else { "spike" }),
            )),
        ),
        ("step", get("step")?.clone()),
        ("attempt", ints(attempt.iter().map(|a| attempts.get(a).map_or(*a, |a| a.0)))),
        ("metric", Arc::new(metric.iter().map(|m| names.get(&MetricId(*m)).copied()).collect::<StringArray>())),
        ("writer", Arc::new(writer.iter().map(|w| labels.get(w).map(String::as_str)).collect::<StringArray>())),
        ("value", floats(rows.clone().map(|i| Some(value(i))))),
        ("is_nan", Arc::new(BooleanArray::from_iter(rows.map(|i| Some(is_nan.value(i)))))),
        // The run that logged it: an ancestor, for steps before the fork.
        ("run", Arc::new(attempt.iter().map(|a| attempts.get(a).map(|a| a.1)).collect::<StringArray>())),
    ])
}

/// Tokens per layer and logical expert over all steps of the lineage. Groups of metrics that count
/// experts stay apart: two of them may number their layers alike.
async fn routing(store: &Store, d: &RunDetail) -> Result<RecordBatch> {
    let counts: BTreeSet<MetricId> = d
        .metrics
        .iter()
        .filter(|m| m.kind == MetricKind::FixedCounts && m.counts != Some(CountKind::Histogram))
        .map(|m| m.id)
        .collect();
    let (mut group, mut layer, mut expert, mut tokens) = (vec![], vec![], vec![], vec![]);
    for g in d.groups.iter().filter(|g| g.metrics.iter().any(|m| counts.contains(m))) {
        let groups = vec![g.key.clone()];
        let q = QueryRequest { snapshot: Some(d.snapshot), groups, ..QueryRequest::new(QueryKind::RoutingSum) };
        let b = store.query(d.run.id, &q).await?.1.batch;
        let bad = || Error::Corrupt("unexpected columns in a routing result".into());
        let get = |n: &str| b.column_by_name(n).ok_or_else(bad);
        layer.extend_from_slice(get("layer")?.as_primitive_opt::<Int32Type>().ok_or_else(bad)?.values());
        expert.extend_from_slice(get("expert")?.as_primitive_opt::<Int32Type>().ok_or_else(bad)?.values());
        tokens.extend_from_slice(get("count")?.as_primitive_opt::<UInt64Type>().ok_or_else(bad)?.values());
        group.resize(layer.len(), g.key.as_str());
    }
    let mut totals: HashMap<(&str, i32), (f64, f64)> = HashMap::new();
    for (i, t) in tokens.iter().enumerate() {
        let e = totals.entry((group[i], layer[i])).or_default();
        *e = (e.0 + *t as f64, e.1 + 1.0);
    }
    // A layer that saw no tokens at all was not routed to; its experts are not dead.
    let total = |i: usize| totals.get(&(group[i], layer[i])).filter(|t| t.0 > 0.0);
    let ratio = |i: usize| total(i).map(|t| tokens[i] as f64 / (t.0 / t.1));
    let share = |i: usize| total(i).map(|t| 100.0 * tokens[i] as f64 / t.0);
    let rows = 0..layer.len();
    table(vec![
        ("layer", ints(layer.iter().copied())),
        ("expert", ints(expert)),
        // Signed, so that differences may be negative.
        ("tokens", longs(tokens.iter().map(|t| i64::try_from(*t).ok()))),
        ("ratio_to_layer_mean", floats(rows.clone().map(ratio))),
        ("share_pct", floats(rows.clone().map(share))),
        ("is_dead", Arc::new(BooleanArray::from_iter(rows.map(|i| Some(ratio(i).is_some_and(|r| r < DEAD_BELOW)))))),
        ("metric_group", Arc::new(StringArray::from_iter_values(&group))),
    ])
}

/// Everything the run logged.
fn metrics(d: &RunDetail) -> Result<RecordBatch> {
    let m = &d.metrics;
    let kind = |k: MetricKind| match k {
        MetricKind::FixedCounts => "fixed_counts",
        MetricKind::Scalar => "scalar",
        MetricKind::Media => "media",
        MetricKind::Table => "table",
    };
    let step =
        |of: fn(&trk_core::api::MetricInfo) -> i64| longs(m.iter().map(|m| (m.clock == Clock::Step).then(|| of(m))));
    table(vec![
        ("name", Arc::new(StringArray::from_iter_values(m.iter().map(|m| &m.name)))),
        ("kind", Arc::new(StringArray::from_iter_values(m.iter().map(|m| kind(m.kind))))),
        ("samples", longs(m.iter().map(|m| Some(m.samples)))),
        ("nan_count", longs(m.iter().map(|m| Some(m.nan_count)))),
        ("first_step", step(|m| m.first)),
        ("last_step", step(|m| m.last)),
        ("writers", ints(m.iter().map(|m| m.writers as i32))),
        ("unit", Arc::new(m.iter().map(|m| m.unit.as_deref()).collect::<StringArray>())),
    ])
}
