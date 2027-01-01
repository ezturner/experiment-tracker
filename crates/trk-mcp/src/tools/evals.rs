//! `eval_matrix`: anti-cherry-picking checkpoint eval scorecard across downstream & held-out suites.

use super::Scope;
use crate::answer::{Answer, BRIEF, rounded};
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
    evals::{self, EvalMatrix, ExactSample, ExactSamples, RunRef},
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

/// Lower median matching `trk-store`'s band aggregation so Screen 7 and MCP agree for even writer counts.
fn lower_median_f64(vals: &mut [f64]) -> f64 {
    vals.sort_by(f64::total_cmp);
    vals[(vals.len() - 1) / 2]
}

/// Middle-eliding clip (`head…tail`) so both leading hyperparams and trailing suffixes stay visible.
fn clip_middle(text: &str, most: usize) -> String {
    let chars: Vec<char> = text.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
    if chars.len() <= most {
        return chars.into_iter().collect();
    }
    let avail = most.saturating_sub(1);
    let head = avail.div_ceil(2);
    let tail = avail - head;
    let mut out = String::with_capacity(most + 2);
    for ch in &chars[..head] {
        out.push(*ch);
    }
    out.push('…');
    for ch in &chars[chars.len() - tail..] {
        out.push(*ch);
    }
    out
}

/// Shortens column display names to fit `max_chars` while guaranteeing every column stays distinct:
/// keeps both head and tail of `col.name`, and prefixes colliding entries with `A:`..`F:`.
fn compact_names(columns: &[evals::ColumnMeta], max_chars: usize) -> Vec<String> {
    let mut names: Vec<String> = columns.iter().map(|c| clip_middle(&c.name, max_chars)).collect();
    let mut counts: HashMap<String, usize> = HashMap::new();
    for n in &names {
        *counts.entry(n.clone()).or_default() += 1;
    }
    for (i, name) in names.iter_mut().enumerate() {
        if counts.get(name.as_str()).copied().unwrap_or(0) > 1 {
            let letter = (b'A' + i as u8) as char;
            *name = format!("{letter}:{}", clip_middle(&columns[i].name, max_chars.saturating_sub(2)));
        }
    }
    names
}

async fn fetch_eval_bands_and_exact(
    s: &Scope<'_>,
    col_idx: usize,
    d: &RunDetail,
    at_step: Option<i64>,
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

    // Always resolve the exact last logged step & value whenever a final wide bucket aggregates
    // multiple samples, so both pinned and unpinned calls return the true last step and lower median.
    let id_to_name: HashMap<i32, &str> = d.metrics.iter().map(|m| (m.id.0, m.name.as_str())).collect();
    let mut scan_groups: BTreeMap<(i64, i64), Vec<i32>> = BTreeMap::new();
    if b.width > 1 {
        for ser in &b.series {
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

        // Group finite samples at the maximum step <= `at_step` per metric.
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
        for (mid, (st, mut list)) in best {
            if !list.is_empty()
                && let Some(&name) = id_to_name.get(&mid)
            {
                exact.insert((col_idx, name.to_owned()), ExactSample { step: st, value: lower_median_f64(&mut list) });
            }
        }
    }

    Ok((Some(Arc::new(b)), exact))
}

pub async fn matrix(s: &Scope<'_>) -> Result<String> {
    let raw_runs = s.args.texts("runs");
    let raw_snaps = s.args.ints("snapshots");
    let base_snap_arg = s.args.int("baseline_snapshot");
    if let Some(snaps) = &raw_snaps
        && snaps.len() != raw_runs.len()
    {
        return Err(Error::Invalid(format!(
            "snapshots has {} entries but runs has {}; pass one snapshot per run",
            snaps.len(),
            raw_runs.len()
        )));
    }

    // Track `orig_idx` (index in caller's `runs`) so top-level `snapshots` is always returned in
    // the caller's exact `runs` order even when `baseline` is rotated to column 0.
    let mut resolved: Vec<(RunId, RunRef, Option<i64>, Option<usize>)> = Vec::with_capacity(raw_runs.len() + 1);
    for (idx, raw) in raw_runs.iter().enumerate() {
        let (id, rref) = resolve_run_ref(s, raw).await?;
        let snap = raw_snaps.as_ref().and_then(|v| v.get(idx).copied());
        resolved.push((id, rref, snap, Some(idx)));
    }

    let mut extra_baseline = false;
    if let Some(base) = s.args.text("baseline") {
        let (base_id, base_ref) = resolve_run_ref(s, base).await?;
        let pos = resolved.iter().position(|(_, r, _, _)| *r == base_ref).or_else(|| {
            base_ref
                .at_step
                .is_none()
                .then(|| resolved.iter().position(|(_, r, _, _)| r.name == base_ref.name && r.at_step.is_none()))
                .flatten()
        });
        if let Some(pos) = pos {
            if let Some(bs) = base_snap_arg {
                resolved[pos].2 = Some(bs);
            }
            if pos > 0 {
                resolved[..=pos].rotate_right(1);
            }
        } else {
            if raw_snaps.is_some() && base_snap_arg.is_none() {
                return Err(Error::invalid(
                    "when `snapshots` is given and `baseline` is not in `runs`, also pass `baseline_snapshot`",
                ));
            }
            extra_baseline = true;
            resolved.insert(0, (base_id, base_ref, base_snap_arg, None));
        }
    }

    if resolved.len() < 2 {
        return Err(Error::invalid("eval_matrix needs at least two runs to compare"));
    }
    if resolved.len() > evals::MOST {
        return Err(Error::invalid(format!("eval_matrix accepts at most {} runs at once", evals::MOST)));
    }
    for i in 0..resolved.len() {
        if resolved[i + 1..].iter().any(|(_, r, _, _)| *r == resolved[i].1) {
            return Err(Error::invalid(format!("duplicate run '{}'", resolved[i].1.format())));
        }
    }

    let detail_futs = resolved.iter().map(|(id, rref, snap, _)| {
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

    let band_futs = details.iter().enumerate().map(|(i, d)| fetch_eval_bands_and_exact(s, i, d, resolved[i].1.at_step));
    let fetched = try_join_all(band_futs).await?;
    let mut bands = Vec::with_capacity(fetched.len());
    let mut exact = ExactSamples::new();
    for (b, ex) in fetched {
        bands.push(b);
        exact.extend(ex);
    }

    let at_steps: Vec<Option<i64>> = resolved.iter().map(|(_, r, _, _)| r.at_step).collect();
    let m = EvalMatrix::build_with_exact(&details, &at_steps, &bands, &exact);

    // Emit `snapshots` in the caller's exact `runs` order so repeating the call with the returned
    // `snapshots` (and `baseline_snapshot` when `baseline` wasn't in `runs`) always pins identically.
    let mut caller_snapshots = vec![0_i64; raw_runs.len()];
    for (col_idx, (_, _, _, orig)) in resolved.iter().enumerate() {
        if let Some(orig_idx) = *orig {
            caller_snapshots[orig_idx] = details[col_idx].snapshot;
        }
    }

    let col0 = &m.columns[0];
    let baseline_full = json!({
        "run": col0.name,
        "step": col0.step,
        "snapshot": details[0].snapshot,
        "provenance": col0.provenance,
    });

    let build_compared = |names: &[String]| -> Vec<Value> {
        (1..m.columns.len())
            .map(|i| {
                let col = &m.columns[i];
                let sc = &m.scorecards[i];
                json!({
                    "run": names[i],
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
            out.put("project", s.slug.clone()).put("snapshots", caller_snapshots.clone());
            if extra_baseline {
                out.put("baseline_snapshot", details[0].snapshot);
            }
            out.put("evals", m.rows.len())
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

    let full_names: Vec<String> = m.columns.iter().map(|c| c.name.clone()).collect();
    let compared_full = build_compared(&full_names);
    let mut text = build_answer(&baseline_full, &compared_full, &all_regs, &all_gains, true);
    if text.len() > BRIEF {
        // Trim gains first (via `Answer::list`), then regressions with explicit `top_regressions_more`,
        // then middle-elide long names (with column-letter disambiguation if any collide) so runs
        // differing at the start, middle, or end all stay distinct within `BRIEF` (1,500 B).
        for r_keep in (0..=all_regs.len()).rev() {
            text = build_answer(&baseline_full, &compared_full, &all_regs[..r_keep], &[], true);
            if text.len() <= BRIEF {
                return Ok(text);
            }
        }
        for (max_c, include_hint) in [(28usize, true), (28, false), (20, false), (14, false)] {
            let names = compact_names(&m.columns, max_c);
            let base_c = json!({
                "run": names[0],
                "step": col0.step,
                "snapshot": details[0].snapshot,
                "provenance": col0.provenance,
            });
            let comp_c = build_compared(&names);
            for r_keep in (0..=all_regs.len()).rev() {
                text = build_answer(&base_c, &comp_c, &all_regs[..r_keep], &[], include_hint);
                if text.len() <= BRIEF {
                    return Ok(text);
                }
            }
        }
    }
    Ok(text)
}
