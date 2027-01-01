//! `eval_matrix`: anti-cherry-picking checkpoint eval scorecard across downstream & held-out suites.

use super::Scope;
use crate::answer::{Answer, BRIEF, clip, rounded};
use arrow_array::{
    Array,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int32Type, Int64Type},
};
use futures::future::try_join_all;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};
use trk_core::{
    Error, Result, RunId,
    api::{QueryKind, QueryRequest, RunDetail},
    ingest::MetricRef,
};
use trk_viz_data::{Bands, Meta};
use trk_viz_scene::{
    evals::{self, EvalMatrix, ExactSamples, RunRef},
    scene::last_step,
};

const EVAL_BUCKETS: u32 = 2048;

/// Resolves a raw run specifier against the store: tries the literal string as a run name first,
/// then falls back to strict `run@step` parsing.
async fn resolve_run_ref(s: &Scope<'_>, raw: &str) -> Result<(RunId, RunRef)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Error::invalid("every entry in `runs` must be a non-empty run name (optionally `run@step`)"));
    }
    if let Ok((rec, _)) = s.open.store.runs.get_run(s.project, trimmed).await {
        return Ok((rec.id, RunRef::new(rec.name, None)));
    }
    if trimmed.contains('@') {
        let rref = RunRef::parse(trimmed).ok_or_else(|| {
            Error::Invalid(format!("invalid run@step '{trimmed}'; expected non-negative integer step"))
        })?;
        let (rec, _) = s.open.store.runs.get_run(s.project, &rref.name).await?;
        return Ok((rec.id, RunRef::new(rec.name, rref.at_step)));
    }
    let (rec, _) = s.open.store.runs.get_run(s.project, trimmed).await?;
    Ok((rec.id, RunRef::new(rec.name, None)))
}

fn median_f64(vals: &mut [f64]) -> f64 {
    vals.sort_by(f64::total_cmp);
    let mid = vals.len() / 2;
    if vals.len().is_multiple_of(2) { (vals[mid - 1] + vals[mid]) * 0.5 } else { vals[mid] }
}

async fn fetch_eval_bands_and_exact(
    s: &Scope<'_>,
    col_idx: usize,
    d: &RunDetail,
    at_step: Option<i64>,
    pinned_snapshot: bool,
) -> Result<(Option<Arc<Bands>>, ExactSamples)> {
    let ids = evals::eval_metric_ids(d);
    if ids.is_empty() {
        return Ok((None, ExactSamples::new()));
    }
    let step_range = at_step.map(|st| [0, st.saturating_add(1)]);
    let q = QueryRequest {
        snapshot: Some(d.snapshot),
        step_range,
        metrics: ids.iter().copied().map(MetricRef::Id).collect(),
        max_buckets: EVAL_BUCKETS,
        ..QueryRequest::new(QueryKind::Bands)
    };
    let a = s.open.store.query(d.run.id, &q).await?.1;
    let b = Bands::decode(&a.batch, &Meta { snapshot: Some(d.snapshot), width: a.width, ..Meta::default() })?;
    let mut exact = ExactSamples::new();

    // Resolve the exact last logged point at or before `at_step` whenever a final bucket aggregates
    // multiple samples (either when pinned to `@step`/`snapshot` or when `run.summary` lacks the metric).
    let id_to_name: HashMap<i32, &str> = d.metrics.iter().map(|m| (m.id.0, m.name.as_str())).collect();
    let mut scan_groups: BTreeMap<(i64, i64), Vec<i32>> = BTreeMap::new();
    for ser in &b.series {
        let need_exact = at_step.is_some()
            || pinned_snapshot
            || id_to_name.get(&ser.metric).is_none_or(|name| !d.run.summary.contains_key(*name));
        if !need_exact {
            continue;
        }
        if let Some(pos) = ser.median.iter().rposition(|v| v.is_finite())
            && ser.count.get(pos).copied().unwrap_or(1) > 1
        {
            let bkt = ser.bucket[pos];
            let hi = match at_step {
                Some(st) => bkt.saturating_add(b.width).min(st.saturating_add(1)),
                None => bkt.saturating_add(b.width),
            };
            if hi > bkt {
                scan_groups.entry((bkt, hi)).or_default().push(ser.metric);
            }
        }
    }

    for ((lo, hi), metrics) in scan_groups {
        let scan_q = QueryRequest {
            snapshot: Some(d.snapshot),
            step_range: Some([lo, hi]),
            metrics: metrics.into_iter().map(MetricRef::Id).collect(),
            ..QueryRequest::new(QueryKind::Scan)
        };
        let scan = s.open.store.query(d.run.id, &scan_q).await?.1.batch;
        if scan.num_rows() == 0 {
            continue;
        }
        let Some(mids) = scan.column_by_name("metric").and_then(|c| c.as_primitive_opt::<Int32Type>()) else {
            continue;
        };
        let Some(steps) = scan.column_by_name("step").and_then(|c| c.as_primitive_opt::<Int64Type>()) else {
            continue;
        };
        let Some(val_col) = scan.column_by_name("value") else {
            continue;
        };
        let vals_f64 = val_col.as_primitive_opt::<Float64Type>();
        let vals_f32 = val_col.as_primitive_opt::<Float32Type>();
        if vals_f64.is_none() && vals_f32.is_none() {
            continue;
        }

        // Group finite samples at the maximum step <= `at_step` per metric so multi-rank evals take
        // the exact single-step median and single-rank evals return the exact value.
        let mut best: HashMap<i32, (i64, Vec<f64>)> = HashMap::new();
        for r in 0..scan.num_rows() {
            if steps.is_null(r) || val_col.is_null(r) {
                continue;
            }
            let st = steps.value(r);
            let v = match (vals_f64, vals_f32) {
                (Some(a), _) => a.value(r),
                (None, Some(a)) => f64::from(a.value(r)),
                (None, None) => unreachable!(),
            };
            if !v.is_finite() || at_step.is_some_and(|cap| st > cap) {
                continue;
            }
            let mid = mids.value(r);
            match best.get_mut(&mid) {
                Some((prev, list)) if st > *prev => {
                    *prev = st;
                    list.clear();
                    list.push(v);
                }
                Some((prev, list)) if st == *prev => list.push(v),
                None => {
                    best.insert(mid, (st, vec![v]));
                }
                _ => {}
            }
        }
        for (mid, (_, mut list)) in best {
            if !list.is_empty()
                && let Some(&name) = id_to_name.get(&mid)
            {
                exact.insert((col_idx, name.to_owned()), median_f64(&mut list));
            }
        }
    }

    Ok((Some(Arc::new(b)), exact))
}

pub async fn matrix(s: &Scope<'_>) -> Result<String> {
    let raw_runs = s.args.texts("runs");
    let raw_snaps = s.args.ints("snapshots");
    if let Some(snaps) = &raw_snaps
        && snaps.len() != raw_runs.len()
    {
        return Err(Error::Invalid(format!(
            "snapshots has {} entries but runs has {}; pass one snapshot per run",
            snaps.len(),
            raw_runs.len()
        )));
    }

    let mut resolved: Vec<(RunId, RunRef, Option<i64>)> = Vec::with_capacity(raw_runs.len());
    for (idx, raw) in raw_runs.iter().enumerate() {
        let (id, rref) = resolve_run_ref(s, raw).await?;
        let snap = raw_snaps.as_ref().and_then(|v| v.get(idx).copied());
        resolved.push((id, rref, snap));
    }

    if let Some(base) = s.args.text("baseline") {
        let (base_id, base_ref) = resolve_run_ref(s, base).await?;
        // Match exact `(name, at_step)` first; only match by name when baseline itself has no `@step`
        // AND the existing entry also has no `@step`.
        let pos = resolved.iter().position(|(_, r, _)| *r == base_ref).or_else(|| {
            base_ref
                .at_step
                .is_none()
                .then(|| resolved.iter().position(|(_, r, _)| r.name == base_ref.name && r.at_step.is_none()))
                .flatten()
        });
        if let Some(pos) = pos {
            if pos > 0 {
                resolved[..=pos].rotate_right(1);
            }
        } else if raw_snaps.is_some() {
            return Err(Error::invalid("when `snapshots` is given, `baseline` must be one of `runs`"));
        } else {
            resolved.insert(0, (base_id, base_ref, None));
        }
    }

    if resolved.len() < 2 {
        return Err(Error::invalid("eval_matrix needs at least two runs to compare"));
    }
    if resolved.len() > evals::MOST {
        return Err(Error::invalid(format!("eval_matrix accepts at most {} runs at once", evals::MOST)));
    }
    for i in 0..resolved.len() {
        if resolved[i + 1..].iter().any(|(_, r, _)| *r == resolved[i].1) {
            return Err(Error::invalid(format!("duplicate run '{}'", resolved[i].1.format())));
        }
    }

    let detail_futs = resolved.iter().map(|(id, rref, snap)| {
        let id = *id;
        let at_step = rref.at_step;
        let snap = *snap;
        async move {
            let d = s.open.store.run_detail_at(id, snap).await?;
            if let Some(step) = at_step {
                let last = if snap.is_some() { evals::snapshot_last_step(&d).unwrap_or(0) } else { last_step(&d) };
                if step > last {
                    return Err(Error::Invalid(format!(
                        "step {step} is past the end of '{}' (last step {last})",
                        d.run.name
                    )));
                }
            }
            Ok::<Arc<RunDetail>, Error>(Arc::new(d))
        }
    });
    let details: Vec<Arc<RunDetail>> = try_join_all(detail_futs).await?;

    let band_futs = details
        .iter()
        .enumerate()
        .map(|(i, d)| fetch_eval_bands_and_exact(s, i, d, resolved[i].1.at_step, resolved[i].2.is_some()));
    let fetched = try_join_all(band_futs).await?;
    let mut bands = Vec::with_capacity(fetched.len());
    let mut exact = ExactSamples::new();
    for (b, ex) in fetched {
        bands.push(b);
        exact.extend(ex);
    }

    let at_steps: Vec<Option<i64>> = resolved.iter().map(|(_, r, _)| r.at_step).collect();
    let allow_summary: Vec<bool> = resolved.iter().map(|(_, r, snap)| r.at_step.is_none() && snap.is_none()).collect();
    let m = EvalMatrix::build_with_options(&details, &at_steps, &bands, &allow_summary, &exact);

    let snapshots: Vec<i64> = details.iter().map(|d| d.snapshot).collect();
    let col0 = &m.columns[0];
    let baseline_full = json!({
        "run": col0.name,
        "step": col0.step,
        "snapshot": details[0].snapshot,
        "provenance": col0.provenance,
    });

    let build_compared = |clip_name: Option<usize>| -> Vec<Value> {
        (1..m.columns.len())
            .map(|i| {
                let col = &m.columns[i];
                let sc = &m.scorecards[i];
                let run_name = match clip_name {
                    Some(max_c) => clip(&col.name, max_c),
                    None => col.name.clone(),
                };
                json!({
                    "run": run_name,
                    "step": col.step,
                    "snapshot": details[i].snapshot,
                    "provenance": col.provenance,
                    "summary": {
                        "wins": sc.wins,
                        "ties": sc.ties,
                        "losses": sc.losses,
                        "missing": sc.missing,
                        "unscored": sc.unscored,
                        "mean_z_delta": rounded(sc.mean_z_delta),
                        "heldout": sc.heldout.as_str(),
                        "hash_drifts": sc.hash_drifts,
                        "unverified": sc.unverified_hashes,
                    }
                })
            })
            .collect()
    };

    let mut entries: Vec<(f64, usize, usize)> = vec![];
    for (r_idx, row) in m.rows.iter().enumerate() {
        for c_idx in 1..row.cells.len() {
            if let Some(z) = row.cells[c_idx].z_delta {
                entries.push((z, r_idx, c_idx));
            }
        }
    }
    entries.sort_by(|a, b| a.0.total_cmp(&b.0));

    let entry_json = |&(z, r_idx, c_idx): &(f64, usize, usize)| -> Value {
        let row = &m.rows[r_idx];
        let cell = &row.cells[c_idx];
        let col = &m.columns[c_idx];
        let mut arr = vec![
            json!(col.tag),
            json!(row.short_name),
            cell.value.map_or(Value::Null, rounded),
            cell.delta.map_or(Value::Null, rounded),
            rounded(z),
        ];
        if cell.hash_drift {
            arr.push(json!("drift"));
        }
        Value::Array(arr)
    };

    let all_regs: Vec<Value> =
        entries.iter().filter(|(z, _, _)| *z < -evals::TIE_SIGMA).take(4).map(entry_json).collect();
    let total_regs = entries.iter().filter(|(z, _, _)| *z < -evals::TIE_SIGMA).count();
    let all_gains: Vec<Value> =
        entries.iter().rev().filter(|(z, _, _)| *z > evals::TIE_SIGMA).take(4).map(entry_json).collect();
    let total_gains = entries.iter().filter(|(z, _, _)| *z > evals::TIE_SIGMA).count();

    // Never suggest `compare_runs(run_a=X, run_b=X)` when comparing two `@step`s of the same run.
    let diff_col = (1..m.columns.len())
        .find(|&i| m.columns[i].name != col0.name && (m.scorecards[i].losses > 0 || m.scorecards[i].hash_drifts > 0))
        .or_else(|| (1..m.columns.len()).find(|&i| m.columns[i].name != col0.name));
    let hint = match diff_col {
        Some(i) => s.call("compare_runs", &[("run_a", json!(col0.name)), ("run_b", json!(m.columns[i].name))]),
        None => s.call("run_health", &[("run", json!(col0.name))]),
    };

    let build_answer =
        |base: &Value, compared: &[Value], regs: &[Value], gains: &[Value], include_hint: bool| -> String {
            let mut out = Answer::default();
            out.put("project", s.slug.clone())
                .put("snapshots", snapshots.clone())
                .put("evals", m.rows.len())
                .put("baseline", base.clone())
                .put("compared", compared.to_vec())
                .put("cols", json!(["run", "bench", "val", "delta", "z"]))
                .put("top_regressions", regs);
            if regs.len() < total_regs {
                out.put("top_regressions_more", total_regs - regs.len());
            }
            out.list("top_gains", gains.to_vec(), total_gains);
            if include_hint {
                out.put("next_hint", hint.clone());
            }
            out.finish(BRIEF)
        };

    let compared_full = build_compared(None);
    let mut text = build_answer(&baseline_full, &compared_full, &all_regs, &all_gains, true);
    if text.len() > BRIEF {
        // Trim gains first (already handled by `Answer::list`), then regressions with explicit
        // `top_regressions_more`, then compact long run names so `BRIEF` (1,500 B) is never exceeded.
        for r_keep in (0..=all_regs.len()).rev() {
            text = build_answer(&baseline_full, &compared_full, &all_regs[..r_keep], &[], true);
            if text.len() <= BRIEF {
                return Ok(text);
            }
        }
        for max_c in [32usize, 20, 14] {
            let base_c = json!({
                "run": clip(&col0.name, max_c),
                "step": col0.step,
                "snapshot": details[0].snapshot,
                "provenance": col0.provenance,
            });
            let comp_c = build_compared(Some(max_c));
            text = build_answer(&base_c, &comp_c, &[], &[], false);
            if text.len() <= BRIEF {
                return Ok(text);
            }
        }
    }
    Ok(text)
}
