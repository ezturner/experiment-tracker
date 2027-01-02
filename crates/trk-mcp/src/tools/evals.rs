//! `eval_matrix`: anti-cherry-picking checkpoint eval scorecard across downstream & held-out suites.

use super::Scope;
use crate::answer::{Answer, BRIEF, rounded};
use futures::future::try_join_all;
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc};
use trk_core::{
    Error, Result, RunId,
    api::{QueryKind, QueryRequest, RunDetail},
};
use trk_viz_data::{Bands, Meta, series::Ranks};
use trk_viz_scene::evals::{self, Endpoints, EvalMatrix, RunRef};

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

/// Middle-eliding clip (`head…tail`) to about `most` bytes, so both leading hyperparams and trailing
/// suffixes stay visible.
fn clip_middle(text: &str, most: usize) -> String {
    let text = text.replace(char::is_control, " ");
    if text.len() <= most {
        return text;
    }
    let tail = most.saturating_sub(1) / 2;
    let head = text.floor_char_boundary(most.saturating_sub(1) - tail);
    format!("{}…{}", &text[..head], &text[text.ceil_char_boundary(text.len() - tail)..])
}

/// Shortens column display names to about `most` bytes while guaranteeing every column stays distinct:
/// keeps both head and tail of `col.name`, and prefixes colliding entries with `A:`..`F:`.
fn compact_names(columns: &[evals::ColumnMeta], most: usize) -> Vec<String> {
    let mut names: Vec<String> = columns.iter().map(|c| clip_middle(&c.name, most)).collect();
    let mut counts: HashMap<String, usize> = HashMap::new();
    for n in &names {
        *counts.entry(n.clone()).or_default() += 1;
    }
    for (i, name) in names.iter_mut().enumerate() {
        if counts.get(name.as_str()).copied().unwrap_or(0) > 1 {
            let letter = (b'A' + i as u8) as char;
            *name = format!("{letter}:{}", clip_middle(&columns[i].name, most.saturating_sub(2)));
        }
    }
    names
}

async fn ends(s: &Scope<'_>, d: &RunDetail, at_step: Option<i64>) -> Result<Endpoints> {
    let q = evals::endpoint_query(d, at_step);
    if q.metrics.is_empty() {
        return Ok(Endpoints::new());
    }
    let a = s.open.store.query(d.run.id, &q).await?.1;
    Ok(evals::endpoints(&Ranks::decode(&a.batch, &Meta { snapshot: q.snapshot, width: a.width, ..Meta::default() })?))
}

/// The baseline's history: how far its scores scatter.
async fn curve(s: &Scope<'_>, d: &RunDetail, at_step: Option<i64>) -> Result<Option<Bands>> {
    let ends = evals::endpoint_query(d, at_step);
    if ends.metrics.is_empty() {
        return Ok(None);
    }
    let q = QueryRequest { kind: QueryKind::Bands, max_buckets: EVAL_BUCKETS, ..ends };
    let a = s.open.store.query(d.run.id, &q).await?.1;
    Ok(Some(Bands::decode(&a.batch, &Meta { snapshot: q.snapshot, width: a.width, ..Meta::default() })?))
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
                let last = evals::end_step(&d);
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

    let at_steps: Vec<Option<i64>> = resolved.iter().map(|(_, r, _, _)| r.at_step).collect();
    let scores = try_join_all(details.iter().zip(&at_steps).map(|(d, at)| ends(s, d, *at)));
    let (scores, curve) = futures::try_join!(scores, curve(s, &details[0], at_steps[0]))?;
    let m = EvalMatrix::build(&details, &at_steps, &scores, curve.as_ref());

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

    // `names` is how many bytes are left for one.
    let entry_json = |&(z, r_idx, c_idx): &(f64, usize, usize), names: Option<usize>| -> Value {
        let row = &m.rows[r_idx];
        let cell = &row.cells[c_idx];
        let col = &m.columns[c_idx];
        let mut arr = vec![
            json!(names.map_or_else(|| col.tag.clone(), |most| clip_middle(&col.tag, most))),
            json!(names.map_or_else(|| row.short_name.clone(), |_| clip_middle(&row.short_name, 40))),
            cell.value.map_or(Value::Null, rounded),
            cell.delta.map_or(Value::Null, rounded),
            rounded(z),
        ];
        if cell.hash_drift {
            arr.push(json!("drift"));
        }
        Value::Array(arr)
    };

    let regressions = |names| -> Vec<Value> {
        entries.iter().filter(|(z, _, _)| *z < -evals::TIE_SIGMA).take(4).map(|e| entry_json(e, names)).collect()
    };
    let total_regs = entries.iter().filter(|(z, _, _)| *z < -evals::TIE_SIGMA).count();
    let all_gains: Vec<Value> =
        entries.iter().rev().filter(|(z, _, _)| *z > evals::TIE_SIGMA).take(4).map(|e| entry_json(e, None)).collect();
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
            // What gives way is decided below: two cut names may look the same.
            out.finish(usize::MAX)
        };

    let full_names: Vec<String> = m.columns.iter().map(|c| c.name.clone()).collect();
    let mut text = String::new();
    let (compared, regs) = (build_compared(&full_names), regressions(None));
    for keep in (0..=all_gains.len()).rev() {
        text = build_answer(&baseline_full, &compared, &regs, &all_gains[..keep], true);
        if text.len() <= BRIEF {
            return Ok(text);
        }
    }
    // Gains go first, then regressions, which `top_regressions_more` counts. The worst one stays as long
    // as shorter names make room for it (with column-letter disambiguation if any collide, so runs
    // differing at the start, middle, or end all stay distinct), and then the hint.
    for least in [1, 0] {
        for (most, hint) in [(None, true), (Some(28), true), (Some(28), false), (Some(20), false), (Some(14), false)] {
            let names = most.map_or_else(|| full_names.clone(), |n| compact_names(&m.columns, n));
            let mut base = baseline_full.clone();
            base["run"] = json!(names[0]);
            let (compared, regs) = (build_compared(&names), regressions(most));
            for keep in (least..=regs.len()).rev() {
                text = build_answer(&base, &compared, &regs[..keep], &[], hint);
                if text.len() <= BRIEF {
                    return Ok(text);
                }
            }
        }
    }
    Ok(text)
}
