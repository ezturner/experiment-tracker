//! `eval_matrix`: anti-cherry-picking checkpoint eval scorecard across downstream & held-out suites.

use super::Scope;
use crate::answer::{Answer, BRIEF, rounded};
use arrow_array::{Array, cast::AsArray};
use futures::future::try_join_all;
use serde_json::{Value, json};
use std::sync::Arc;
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

/// Resolves a raw run specifier against the store: tries the literal string as a run name first
/// (supporting runs whose names contain `@`), then falls back to strict `run@step` parsing.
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

    // When pinned to `@step` or a historical `snapshot`, resolve the exact last logged point at or
    // before `step` whenever a final bucket aggregates multiple samples so a bucket median never leaks.
    if at_step.is_some() || pinned_snapshot {
        let id_to_name: std::collections::HashMap<i32, &str> =
            d.metrics.iter().map(|m| (m.id.0, m.name.as_str())).collect();
        let mut need_scan: Vec<(i32, i64, i64)> = Vec::new();
        for ser in &b.series {
            if let Some(pos) = ser.median.iter().rposition(|v| v.is_finite()) {
                let bkt = ser.bucket[pos];
                if ser.count.get(pos).copied().unwrap_or(1) > 1 {
                    let hi = match at_step {
                        Some(st) => (bkt.saturating_add(b.width)).min(st.saturating_add(1)),
                        None => bkt.saturating_add(b.width),
                    };
                    if hi > bkt {
                        need_scan.push((ser.metric, bkt, hi));
                    }
                }
            }
        }
        if !need_scan.is_empty() {
            let lo = need_scan.iter().map(|x| x.1).min().unwrap_or(0);
            let hi = need_scan.iter().map(|x| x.2).max().unwrap_or(lo + 1);
            let scan_q = QueryRequest {
                snapshot: Some(d.snapshot),
                step_range: Some([lo, hi]),
                metrics: need_scan.iter().map(|(id, _, _)| MetricRef::Id(*id)).collect(),
                ..QueryRequest::new(QueryKind::Scan)
            };
            let scan = s.open.store.query(d.run.id, &scan_q).await?.1.batch;
            if scan.num_rows() > 0
                && let (Some(mids), Some(steps), Some(vals)) = (
                    scan.column_by_name("metric_id")
                        .and_then(|c| c.as_primitive_opt::<arrow_array::types::Int32Type>()),
                    scan.column_by_name("step").and_then(|c| c.as_primitive_opt::<arrow_array::types::Int64Type>()),
                    scan.column_by_name("value").and_then(|c| c.as_primitive_opt::<arrow_array::types::Float64Type>()),
                )
            {
                let mut best: std::collections::HashMap<i32, (i64, f64)> = std::collections::HashMap::new();
                for r in 0..scan.num_rows() {
                    if vals.is_null(r) || steps.is_null(r) {
                        continue;
                    }
                    let st = steps.value(r);
                    let v = vals.value(r);
                    if !v.is_finite() || at_step.is_some_and(|cap| st > cap) {
                        continue;
                    }
                    let mid = mids.value(r);
                    let replace = best.get(&mid).is_none_or(|&(prev, _)| st >= prev);
                    if replace {
                        best.insert(mid, (st, v));
                    }
                }
                for (mid, (_, v)) in best {
                    if let Some(&name) = id_to_name.get(&mid) {
                        exact.insert((col_idx, name.to_owned()), v);
                    }
                }
            }
        }
    }

    Ok((Some(Arc::new(b)), exact))
}

pub async fn matrix(s: &Scope<'_>) -> Result<String> {
    let raw_runs = s.args.texts("runs");
    let mut resolved: Vec<(RunId, RunRef)> = Vec::with_capacity(raw_runs.len());
    for raw in &raw_runs {
        resolved.push(resolve_run_ref(s, raw).await?);
    }

    if let Some(base) = s.args.text("baseline") {
        let (base_id, base_ref) = resolve_run_ref(s, base).await?;
        // Match exact `(name, at_step)` first; only match by name when baseline itself has no `@step`
        // AND the existing entry also has no `@step`.
        let pos = resolved.iter().position(|(_, r)| *r == base_ref).or_else(|| {
            base_ref
                .at_step
                .is_none()
                .then(|| resolved.iter().position(|(_, r)| r.name == base_ref.name && r.at_step.is_none()))
                .flatten()
        });
        if let Some(pos) = pos {
            if pos > 0 {
                resolved[..=pos].rotate_right(1);
            }
        } else {
            resolved.insert(0, (base_id, base_ref));
        }
    }

    if resolved.len() < 2 {
        return Err(Error::invalid("eval_matrix needs at least two runs to compare"));
    }
    if resolved.len() > evals::MOST {
        return Err(Error::invalid(format!("eval_matrix accepts at most {} runs at once", evals::MOST)));
    }
    for i in 0..resolved.len() {
        if resolved[i + 1..].iter().any(|(_, r)| *r == resolved[i].1) {
            return Err(Error::invalid(format!("duplicate run '{}'", resolved[i].1.format())));
        }
    }

    let snapshot = s.args.int("snapshot");
    let detail_futs = resolved.iter().map(|(id, rref)| {
        let id = *id;
        let at_step = rref.at_step;
        async move {
            let d = s.open.store.run_detail_at(id, snapshot).await?;
            if let Some(step) = at_step {
                let last = last_step(&d);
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
        .map(|(i, d)| fetch_eval_bands_and_exact(s, i, d, resolved[i].1.at_step, snapshot.is_some()));
    let fetched = try_join_all(band_futs).await?;
    let mut bands = Vec::with_capacity(fetched.len());
    let mut exact = ExactSamples::new();
    for (b, ex) in fetched {
        bands.push(b);
        exact.extend(ex);
    }

    let at_steps: Vec<Option<i64>> = resolved.iter().map(|(_, r)| r.at_step).collect();
    let allow_summary: Vec<bool> = at_steps.iter().map(|at| at.is_none() && snapshot.is_none()).collect();
    let m = EvalMatrix::build_with_options(&details, &at_steps, &bands, &allow_summary, &exact);

    let col0 = &m.columns[0];
    let baseline = json!({
        "run": col0.name,
        "step": col0.step,
        "snapshot": details[0].snapshot,
        "provenance": col0.provenance,
    });

    let compared: Vec<Value> = (1..m.columns.len())
        .map(|i| {
            let col = &m.columns[i];
            let sc = &m.scorecards[i];
            json!({
                "run": col.name,
                "step": col.step,
                "snapshot": details[i].snapshot,
                "provenance": col.provenance,
                "summary": {
                    "wins": sc.wins,
                    "ties": sc.ties,
                    "losses": sc.losses,
                    "missing": sc.missing,
                    "mean_z_delta": rounded(sc.mean_z_delta),
                    "heldout": sc.heldout.as_str(),
                    "hash_drifts": sc.hash_drifts,
                }
            })
        })
        .collect();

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
    let all_gains: Vec<Value> =
        entries.iter().rev().filter(|(z, _, _)| *z > evals::TIE_SIGMA).take(4).map(entry_json).collect();

    let worst_col =
        (1..m.scorecards.len()).find(|&i| m.scorecards[i].losses > 0 || m.scorecards[i].hash_drifts > 0).unwrap_or(1);
    let hint =
        s.call("compare_runs", &[("run_a", json!(m.columns[0].name)), ("run_b", json!(m.columns[worst_col].name))]);

    // Ensure the full payload stays under `BRIEF` even with 6 long run names by trimming gains first,
    // then regressions if needed.
    let build_answer = |regs: &[Value], gains: &[Value]| -> String {
        let mut out = Answer::default();
        out.put("project", s.slug.clone())
            .put("snapshot", details[0].snapshot)
            .put("evals", m.rows.len())
            .put("baseline", baseline.clone())
            .put("compared", compared.clone())
            .put("cols", json!(["run", "bench", "val", "delta", "z"]))
            .put("top_regressions", regs)
            .list("top_gains", gains.to_vec(), all_gains.len())
            .put("next_hint", hint.clone());
        out.finish(BRIEF)
    };

    let mut text = build_answer(&all_regs, &all_gains);
    if text.len() > BRIEF {
        for r_keep in (0..=all_regs.len()).rev() {
            text = build_answer(&all_regs[..r_keep], &[]);
            if text.len() <= BRIEF {
                break;
            }
        }
    }
    Ok(text)
}
