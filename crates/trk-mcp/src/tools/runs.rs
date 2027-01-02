//! Runs from their metrics: the list, the integrity ledger, anomalies, and two runs side by side.

use super::Scope;
use crate::answer::{Answer, clip, exact, rounded};
use serde_json::{Value, json};
use std::{cmp::Reverse, collections::BTreeMap, sync::Arc};
use trk_core::{
    Error, GIT_DIRTY_FILES, Result, RunId,
    api::{Health, MAX_FIND, QueryKind, QueryRequest, RunDetail, RunsTableQuery, Spike, Test, Verdict},
    filter::is_stale,
    ingest::MetricRef,
    table::{Cell, cell},
};
use trk_store::{Spot, Tally, now_ms};
use trk_viz_data::{Bands, Hit, Meta};
use trk_viz_scene::{
    anomaly::{self, Row},
    compare::{self, Axis, Delta},
    link::Align,
    panels::Strip,
    scene::last_step,
};

pub fn word(v: Verdict) -> &'static str {
    match v {
        Verdict::Verified => "VERIFIED",
        Verdict::Warn => "WARN",
        Verdict::Anomaly => "ANOMALY",
    }
}

/// Waits up to `timeout_s` for `run` to advance past `since_snapshot` (or end), using incremental
/// store tailing + event subscriptions, then returns a compact status + health verdict.
pub async fn watch(s: &Scope<'_>) -> Result<String> {
    let store = &s.open.store;
    let id = s.run("run").await?;
    let initial = store.metrics.head(id).await?;
    let since = s.args.int("since_snapshot").unwrap_or(initial);
    // Default 8 s fits cleanly inside RPC's 10 s shutdown drain grace window.
    let timeout_s = s.args.int("timeout_s").unwrap_or(8).clamp(1, 60) as u64;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(timeout_s);
    let mut rx = store.subscribe_events();
    let mut tick = tokio::time::interval(std::time::Duration::from_millis(200));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        let head = store.metrics.head(id).await?;
        let rec = store.runs.get_run_by_id(id).await?;
        if head > since
            || rec.state.is_terminal()
            || rec.deleted_at.is_some()
            || tokio::time::Instant::now() >= deadline
        {
            let h = store.health(id, Some(head)).await?;
            let (verdict, findings) = h.verdict(&rec, now_ms());
            let watermarks = store.metrics.watermarks(id).await?;
            let mut out = Answer::default();
            out.put("project", s.slug.clone())
                .put("run", rec.name.clone())
                .put("changed", head > since)
                .put("state", rec.state.as_str())
                .put("snapshot", head)
                .put("step", watermarks.visible_step.or(rec.last_step))
                .put("verdict", word(verdict))
                .put("findings", findings)
                .put("nans", h.nans.count)
                .put("spikes", h.spikes.count);
            let hint = if rec.state.is_terminal() {
                s.call("run_health", &[("run", json!(rec.name)), ("snapshot", json!(head))])
            } else {
                s.call("watch_run", &[("run", json!(rec.name)), ("since_snapshot", json!(head))])
            };
            out.put("next_hint", hint);
            return Ok(out.finish(crate::answer::BRIEF));
        }
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => {}
            _ = tick.tick() => {
                let _ = store.sync_tail().await;
            }
            _ = rx.recv() => {}
        }
    }
}

pub async fn list(s: &Scope<'_>) -> Result<String> {
    let store = &s.open.store;
    let (rows, most) = s.args.limit(10);
    let q = RunsTableQuery {
        filter: s.args.text("filter").unwrap_or_default().to_owned(),
        sort: s.args.text("sort").map(str::to_owned),
        limit: Some(rows.min(1_000)),
        cols: Some("loss,grad_max,lr,parent".into()),
        ..RunsTableQuery::default()
    };
    let page = store.runs.query_runs_columns(s.project, &q).await?;
    let get = |name: &str, row: usize| page.batch.column_by_name(name).map_or(Cell::Null, |c| cell(c, row));
    let value = |c: Cell<'_>| match c {
        Cell::Text(t) => json!(t),
        Cell::Int(i) => json!(i),
        c => c.number().map_or(Value::Null, exact),
    };
    let mut table: Vec<Vec<Value>> = vec![];
    for r in 0..page.batch.num_rows() {
        let Cell::Int(id) = get("run_id", r) else { continue };
        let snapshot = store.metrics.head(RunId(id)).await?;
        let parent = match get("parent", r) {
            Cell::Int(p) => json!(store.runs.get_run_by_id(RunId(p)).await?.name),
            _ => Value::Null,
        };
        let mut row: Vec<Value> = ["name", "state", "step", "loss", "grad_max", "lr", "spike_count", "nan_count"]
            .map(|n| value(get(n, r)))
            .into();
        row.extend([json!(snapshot), parent]);
        table.push(row);
    }
    let mut out = Answer::default();
    out.put("project", s.slug.clone()).put("runs", page.total).put("matched", page.matched);
    // The first with NaNs deserves the first look.
    let next = table.iter().find(|r| r[7].as_i64() > Some(0)).or(table.first());
    let hint = match next {
        Some(r) => s.call("run_health", &[("run", r[0].clone()), ("snapshot", r[8].clone())]),
        None => "no run matches; filter takes `column<number`, `state:finished` and words of the name".into(),
    };
    let columns = ["run", "state", "step", "loss", "grad_max", "lr", "spikes", "nans", "snapshot", "forked_from"];
    out.table(&columns, table, page.matched).put("next_hint", hint);
    Ok(out.finish(most))
}

/// Spikes and NaNs of the lineage that pass `test`, in the order they happened. A query gives no more
/// than [`MAX_FIND`]; the rest of a longer list belongs to other metrics or later steps.
async fn hits(s: &Scope<'_>, d: &RunDetail, test: Test) -> Result<Vec<Row>> {
    let q = QueryRequest {
        snapshot: Some(d.snapshot),
        test: Some(test),
        limit: Some(MAX_FIND),
        ..QueryRequest::new(QueryKind::Find)
    };
    let hits = Hit::decode(&s.open.store.query(d.run.id, &q).await?.1.batch)?;
    let mut rows = anomaly::rows(d, &hits);
    rows.sort_by(|a, b| (a.hit.step, &a.metric, &a.writer).cmp(&(b.hit.step, &b.metric, &b.writer)));
    Ok(rows)
}

/// `[step, writer, metric, value]`
fn place(d: &RunDetail, s: Spot) -> Value {
    let metric = d.metrics.iter().find(|m| m.id.0 == s.metric).map(|m| &m.name);
    json!([s.step, anomaly::writer_label(d, s.writer), metric, exact(s.value)])
}

async fn detail_and_health(s: &Scope<'_>, run: RunId) -> Result<(RunDetail, Health)> {
    let snapshot = s.args.int("snapshot");
    let d = s.open.store.run_detail_at(run, snapshot).await?;
    let h = s.open.store.health(run, Some(d.snapshot)).await?;
    Ok((d, h))
}

pub async fn health(s: &Scope<'_>) -> Result<String> {
    let (d, h) = detail_and_health(s, s.run("run").await?).await?;
    let now = now_ms();
    let (verdict, findings) = h.verdict(&d.run, now);
    let all = match h.nans.count + h.spikes.count {
        0 => Tally::default(),
        _ => s.open.store.tally(d.run.id, Some(d.snapshot)).await?,
    };

    let name = json!(d.run.name);
    let mut out = Answer::default();
    out.put("project", s.slug.clone()).put("run", name.clone()).put("snapshot", d.snapshot);
    out.put("verdict", word(verdict)).put("findings", findings);
    out.put("state", d.run.state.as_str());
    out.put("steps", json!({ "visible": d.watermarks.visible_step, "durable": d.watermarks.durable_step }));
    if is_stale(d.run.state, d.run.last_visible_ms, now) {
        out.put_some("silent_for_s", d.run.last_visible_ms.map(|t| (now - t) / 1000));
    }
    let files = d.run.host_meta.get(GIT_DIRTY_FILES).and_then(Value::as_array).map(Vec::len);
    out.put(
        "git",
        json!({
            "sha": d.run.git_sha.as_deref().map(|s| s.chars().take(7).collect::<String>()),
            "dirty": d.run.git_dirty,
            "dirty_files": files,
        }),
    );
    if let Some(p) = &d.parent {
        out.put("fork", json!({ "from": p.name, "step": p.link.fork_step }));
    }
    let check = |bad: bool, status: &str| json!({ "status": if bad { status } else { "pass" } });
    let mut nans = check(h.nans.count > 0, "fail");
    if let Some(r) = all.first_nan {
        (nans["count"], nans["attempts"], nans["first"]) = (json!(h.nans.count), json!(h.nans.attempts), place(&d, r));
    }
    let mut spikes = check(h.spikes.count > 0, "warn");
    if let Some(r) = all.top {
        (spikes["count"], spikes["largest"]) = (json!(h.spikes.count), place(&d, r));
    }
    let loss = h.loss.as_ref().map_or(json!({ "status": "not_logged" }), |l| {
        let mut c = check(l.frozen, "fail");
        (c["metric"], c["sigma"]) = (json!(l.metric), rounded(l.sigma));
        c
    });
    let layers = h.layers.as_ref().map_or(json!({ "status": "not_logged" }), |l| {
        let mut c = check(!l.dead.is_empty(), "fail");
        c["layers"] = json!(l.layers);
        if !l.dead.is_empty() {
            (c["dead"], c["dead_count"]) = (json!(&l.dead[..l.dead.len().min(12)]), json!(l.dead.len()));
        }
        c
    });
    let mut gaps = check(!h.gaps.is_empty(), "fail");
    if !h.gaps.is_empty() {
        (gaps["count"], gaps["first"]) = (json!(h.gaps.len()), json!(&h.gaps[..h.gaps.len().min(4)]));
    }
    out.put("coordinates", json!(["step", "writer", "metric", "value"]));
    out.put("nan_samples", nans).put("spikes", spikes).put("frozen_loss", loss);
    out.put("dead_layers", layers).put("skipped_steps", gaps);

    let at = ("snapshot", json!(d.snapshot));
    let hint = match (h.nans.count, h.spikes.count, &d.parent) {
        (0, 0, Some(p)) => s.call("compare_runs", &[("run_a", json!(p.name)), ("run_b", name)]),
        (0, 0, None) if !d.traces.is_empty() => s.call("straggler_summary", &[("run", name)]),
        (0, 0, None) if !d.rollouts.is_empty() => s.call("rollout_failures", &[("run", name)]),
        (0, 0, None) => s.call("query_sql", &[("run", name), ("sql", json!("SELECT * FROM metrics LIMIT 10")), at]),
        (0, _, _) => s.call("find_anomalies", &[("run", name), ("kind", json!("spike")), at]),
        _ => s.call("find_anomalies", &[("run", name), ("kind", json!("nan")), at]),
    };
    out.put("next_hint", hint);
    Ok(out.finish(crate::BRIEF))
}

pub async fn anomalies(s: &Scope<'_>) -> Result<String> {
    let (d, h) = detail_and_health(s, s.run("run").await?).await?;
    let (nans, spikes) = (h.nans.count, h.spikes.count);
    let kind = s.args.text("kind").unwrap_or("all");
    let (test, total) = match kind {
        "nan" => (Test::Nan, nans),
        "spike" => (Test::Spike(Spike::default()), spikes),
        _ => (Test::Anomaly(Spike::default()), nans + spikes),
    };
    let rows = hits(s, &d, test).await?;
    let (limit, most) = s.args.limit(20);

    let name = json!(d.run.name);
    let mut out = Answer::default();
    out.put("project", s.slug.clone()).put("run", name.clone()).put("snapshot", d.snapshot);
    out.put("verdict", word(h.verdict(&d.run, now_ms()).0));
    out.put("counts", json!({ "nan": nans, "spike": spikes }));
    if rows.len() < total {
        let known =
            format!("rows and groups come from {} of {total}, metric by metric; counts are complete", rows.len());
        out.put("partial", known);
    }
    let line = |r: &Row| {
        let kind = if r.hit.is_nan { "nan" } else { "spike" };
        vec![json!(r.hit.step), json!(r.writer), json!(r.metric), exact(r.hit.value), json!(kind), json!(r.attempt)]
    };
    let shown = rows.iter().take(limit).map(line).collect();
    out.table(&["step", "writer", "metric", "value", "kind", "attempt"], shown, total);
    let at = ("snapshot", json!(d.snapshot));
    if out.is_cut(most) {
        // Where the rest is, without the rest.
        let mut groups: BTreeMap<(&str, bool), (usize, i64, i64)> = BTreeMap::new();
        for r in &rows {
            let g = groups.entry((&r.metric, r.hit.is_nan)).or_insert((0, r.hit.step, r.hit.step));
            *g = (g.0 + 1, g.1, r.hit.step);
        }
        let mut groups: Vec<_> = groups.into_iter().collect();
        groups.sort_by_key(|g| Reverse(g.1.0));
        let line = |((metric, nan), (n, first, last)): &((&str, bool), (usize, i64, i64))| {
            json!([metric, if *nan { "nan" } else { "spike" }, n, first, last])
        };
        out.put("groups", json!(["metric", "kind", "n", "first_step", "last_step"]));
        out.put("largest_groups", groups.iter().take(3).map(line).collect::<Vec<_>>());
        let more = (rows.len().min(200)).max(limit + 1);
        out.put(
            "next_hint",
            s.call("find_anomalies", &[("run", name), ("kind", json!(kind)), ("limit", json!(more)), at]),
        );
        return Ok(out.finish(most));
    }
    let step = rows.first().map(|r| r.hit.step);
    let near = |steps: Vec<i64>| step.and_then(|at| steps.into_iter().min_by_key(|s| (s - at).abs()));
    let trace = near(d.traces.iter().map(|t| t.step).collect());
    let hint = match (rows.is_empty(), trace, &d.parent) {
        (false, Some(t), _) => s.call("straggler_summary", &[("run", name), ("step", json!(t))]),
        (_, _, Some(p)) => s.call("compare_runs", &[("run_a", json!(p.name)), ("run_b", name)]),
        _ => s.call("run_health", &[("run", name), at]),
    };
    out.put("next_hint", hint);
    Ok(out.finish(most))
}

/// Buckets over the whole of a run, and over the part near a fork: what Screen 4 asks for.
const WHOLE: u32 = 2048;
const NEAR: u32 = 4096;

async fn bands(s: &Scope<'_>, d: &RunDetail, metrics: Vec<i32>, range: Option<[i64; 2]>) -> Result<Bands> {
    let q = QueryRequest {
        snapshot: Some(d.snapshot),
        metrics: metrics.into_iter().map(MetricRef::Id).collect(),
        step_range: range,
        max_buckets: if range.is_some() { NEAR } else { WHOLE },
        ..QueryRequest::new(QueryKind::Bands)
    };
    let a = s.open.store.query(d.run.id, &q).await?.1;
    Bands::decode(&a.batch, &Meta { snapshot: Some(d.snapshot), width: a.width, ..Meta::default() })
}

pub async fn compare(s: &Scope<'_>) -> Result<String> {
    let [a, b] = [s.run("run_a").await?, s.run("run_b").await?];
    if a == b {
        return Err(Error::invalid("run_a and run_b are the same run"));
    }
    let ((da, ha), (db, hb)) = tokio::try_join!(detail_and_health(s, a), detail_and_health(s, b))?;
    let verdicts = [(&da, ha), (&db, hb)].map(|(d, h)| word(h.verdict(&d.run, now_ms()).0));
    let runs = [Arc::new(da), Arc::new(db)];
    let wanted = match s.args.text("align") {
        Some("step") => Align::Step,
        Some("tokens") => Align::Tokens,
        _ => Align::Fork,
    };
    let axis = Axis::new(wanted, &runs);
    if s.args.text("align") == Some("tokens") && axis.align != Align::Tokens {
        return Err(Error::invalid("these runs do not say how many tokens a step has; align by fork or step"));
    }
    let last = runs.iter().map(|d| last_step(d)).max().unwrap_or(0);
    let range = axis.fork.map(|f| [(f - compare::BEFORE).max(0), (last + 1).max(f + 1)]);
    let panels = compare::overview(&runs);
    let ids = |run: usize| panels.iter().filter_map(|p| p.metrics[run]).collect::<Vec<i32>>();
    let (left, right) = tokio::try_join!(bands(s, &runs[0], ids(0), range), bands(s, &runs[1], ids(1), range))?;
    let strip = |b: &Bands, metric: i32| Strip::build(b, metric, &[], |_| None);

    let mut rows = vec![];
    let mut between = vec![];
    let mut first: Option<(i64, &str)> = None;
    for p in &panels {
        let (Some(x), Some(y)) = (p.metrics[0], p.metrics[1]) else { continue };
        let (a, b) = (strip(&left, x), strip(&right, y));
        let delta = Delta::new(&a, &b, axis.own_step(1, 1.0));
        let after = &delta.points[axis.fork.map_or(0, |f| delta.points.partition_point(|p| p.0 <= f as f64))..];
        let Some(last) = after.last().and_then(|p| delta.at(p.0)) else { continue };
        let parted = axis.fork.and_then(|f| compare::divergence(&a, &b, f));
        if let Some(step) = parted.filter(|s| first.is_none_or(|f| *s < f.0)) {
            first = Some((step, &p.name));
        }
        let mean = after.iter().map(|p| p.1).sum::<f64>() / after.len() as f64;
        // Noise makes no run better.
        let real = if axis.fork.is_some() { parted.is_some() } else { mean.abs() > 2.0 * compare::noise(&a) };
        let better = compare::improves(p.goal, mean).filter(|_| real).map(|b| if b { "b" } else { "a" });
        if last.interpolated {
            between.push(p.name.as_str());
        }
        rows.push(vec![
            json!(p.name),
            json!(last.step.floor() as i64),
            rounded(last.a),
            rounded(last.b),
            rounded(last.delta()),
            rounded(mean),
            json!(better),
            json!(parted),
        ]);
    }

    let diff = compare::diff(&runs);
    let config: Vec<Value> = diff
        .changed
        .iter()
        .map(|i| {
            let r = &diff.rows[*i];
            let mut row = vec![json!(r.key)];
            row.extend(r.cells.iter().map(|c| json!(clip(&c.text, 48))));
            row.extend(r.cells[1].change.as_deref().map(|c| json!(c.trim_matches(['(', ')']))));
            Value::Array(row)
        })
        .collect();
    let side = |i: usize| json!({ "run": runs[i].run.name, "snapshot": runs[i].snapshot, "verdict": verdicts[i] });
    let mut out = Answer::default();
    out.put("project", s.slug.clone()).put("a", side(0)).put("b", side(1));
    out.put("align", axis.align.word()).put("fork_step", axis.fork);
    out.put("first_divergence", first.map_or(Value::Null, |(step, metric)| json!({ "step": step, "metric": metric })));
    let total = config.len();
    out.put("config_columns", json!(["key", "a", "b", "change"])).list("config", config, total);
    out.put("bucket_steps", left.width.max(right.width));
    out.put("columns", json!(["metric", "step", "a", "b", "b_minus_a", "mean_after_fork", "better", "diverged_at"]));
    out.put("rows", rows.into_iter().map(Value::Array).collect::<Vec<_>>());
    // B logged nothing at that step: its value is read between two that it did log.
    if !between.is_empty() {
        out.put("b_interpolated", between);
    }
    let worse = usize::from(verdicts[1] != "VERIFIED" || verdicts[0] == "VERIFIED");
    let (name, snapshot) = (json!(runs[worse].run.name), json!(runs[worse].snapshot));
    out.put("next_hint", s.call("run_health", &[("run", name), ("snapshot", snapshot)]));
    Ok(out.finish(crate::BRIEF))
}
