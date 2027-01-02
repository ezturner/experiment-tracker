//! Profiles and rollouts, which runs keep as one file per step.

use super::{Scope, runs::word};
use crate::answer::{Answer, clip, exact, rounded};
use serde_json::{Value, json};
use std::{cmp::Reverse, collections::BTreeMap};
use trk_core::{
    Error, Result,
    api::Verdict,
    rollout::{self, Edit, Rollout, RolloutQuery, Status, StatusCounts},
    trace::{Pick, TraceInfo},
};
use trk_viz_scene::traces::{Outlier, outlier};

const SPANS: usize = 5;

pub async fn stragglers(s: &Scope<'_>) -> Result<String> {
    let (store, run) = (&s.open.store, s.run("run").await?);
    let step = s.args.int("step");
    let ref_step = s.args.int("ref_step");
    let ref_run = match s.args.text("ref_run").filter(|r| Some(*r) != s.args.text("run")) {
        Some(name) => Some((s.run("ref_run").await?, name.to_owned())),
        None => None,
    };
    let target_given = s.args.text("target").is_some();
    let ref_given = s.args.text("ref").is_some();
    let target = match s.args.text("target") {
        Some(v) => Pick::parse(v)?,
        None => Pick::Slowest,
    };
    let reference = match s.args.text("ref") {
        Some(v) => Pick::parse(v)?,
        None => Pick::Median,
    };
    let sum = store.trace_summary(run, step).await?;
    let flame = store.trace_flame_against(run, Some(sum.step), target, ref_run, ref_step, reference).await?;
    let Some(slow) = sum.ranks.iter().find(|r| r.facts.rank == sum.straggler_rank) else {
        return Err(Error::Corrupt("the profile lacks its slowest rank".into()));
    };
    let custom_cmp = target_given || ref_given || flame.ref_step.is_some() || flame.ref_run.is_some();
    let verdict = if custom_cmp {
        match outlier(flame.target_ms, flame.ref_ms.max(1e-9)) {
            Outlier::No => Verdict::Verified,
            Outlier::Slow => Verdict::Warn,
            Outlier::Bad => Verdict::Anomaly,
        }
    } else {
        match outlier(slow.took_ms(), sum.p50_ms) {
            Outlier::No => Verdict::Verified,
            Outlier::Slow => Verdict::Warn,
            Outlier::Bad => Verdict::Anomaly,
        }
    };
    // Metrics know the rank by the label it logs under.
    let mut writer = None;
    if let Ok((r, _)) = store.runs.get_run(s.project, &sum.run).await {
        let graph = store.runs.graph(r.id).await?;
        writer = graph.writers.iter().find(|w| w.spec.rank == Some(slow.facts.rank)).map(|w| w.spec.label.clone());
    }
    let profiles = store.traces(run).await?;
    let over = |t: &TraceInfo| 100.0 * (t.max_ms / t.p50_ms - 1.0);
    let worst = profiles.iter().max_by(|a, b| over(a).total_cmp(&over(b)));
    let name = json!(s.args.text("run"));

    let mut out = Answer::default();
    out.put("project", s.slug.clone()).put("run", name.clone()).put("snapshot", store.metrics.head(run).await?);
    if Some(sum.run.as_str()) != s.args.text("run") {
        out.put("recorded_by", sum.run.clone());
    }
    out.put("step", sum.step).put("verdict", word(verdict));
    out.put_some("ref_step", flame.ref_step.map(|v| json!(v)));
    out.put_some("ref_run", flame.ref_run.as_ref().map(|v| json!(v)));
    if target_given {
        out.put(
            "target",
            json!({
                "gpu": flame.target.clone(),
                "ms": rounded(flame.target_ms),
                "delta_ms": rounded(flame.delta_ms),
            }),
        );
    }
    let mut slowest = json!({
        "writer": writer,
        "gpu": slow.label,
        "rank": slow.facts.rank,
        "ms": rounded(slow.took_ms()),
        "over_p50_pct": rounded(100.0 * (slow.took_ms() / sum.p50_ms - 1.0)),
        "work_ms": rounded(slow.total_ms),
    });
    if slow.facts.throttled {
        slowest["throttled"] = json!(true);
    }
    if let Some(t) = slow.facts.temp_c {
        slowest["temp_c"] = exact(f64::from(t));
    }
    // Times are elapsed, except in a profile from before that was kept.
    out.put("ranked_by", json!(sum.ranked_by))
        .put("slowest", slowest)
        .put("p50_ms", rounded(sum.p50_ms))
        .put("p99_ms", rounded(sum.p99_ms));
    out.put("gpus", sum.ranks.len()).put("against", flame.reference.clone());
    let spans: Vec<Vec<Value>> = flame
        .top
        .iter()
        .take(SPANS)
        .map(|t| {
            let pct = t.delta_pct.map_or(Value::Null, rounded);
            let ms = [t.target_ms, t.ref_ms, t.delta_ms].map(rounded);
            let mut row = vec![json!(clip(&t.name, 60)), json!(t.category.short())];
            row.extend(ms);
            row.push(pct);
            row
        })
        .collect();
    let total = spans.len();
    let same_step_median = reference == Pick::Median && flame.ref_step.is_none() && flame.ref_run.is_none();
    let ref_col = if same_step_median { "median_ms" } else { "ref_ms" };
    out.table(&["span", "kind", "ms", ref_col, "delta_ms", "delta_pct"], spans, total);
    // The worst one first. After that, whether it was slow before as well: a broken node stays slow.
    let worst = worst.filter(|t| t.step != sum.step);
    out.put_some("worst_profile", worst.map(|t| json!({ "step": t.step, "over_p50_pct": rounded(over(t)) })));
    let before = profiles.iter().rev().find(|t| t.step < sum.step);
    let other = worst.or(before).map(|t| t.step);
    out.put(
        "next_hint",
        match other {
            Some(other) => s.call("straggler_summary", &[("run", name), ("step", json!(other))]),
            None => s.call("run_health", &[("run", name)]),
        },
    );
    Ok(out.finish(crate::BRIEF))
}

fn pass_rate(c: &StatusCounts) -> f64 {
    c.pass as f64 / c.all.max(1) as f64
}

/// Earlier steps that a step is judged by: a collapse lasts longer than one.
const BEFORE: usize = 10;
/// Reasons listed one by one; the others are counted together.
const VERIFIERS: usize = 8;

pub async fn rollouts(s: &Scope<'_>) -> Result<String> {
    let (store, run) = (&s.open.store, s.run("run").await?);
    let all = RolloutQuery { step: s.args.int("step"), fields: Some("meta".into()), ..RolloutQuery::default() };
    let page = store.rollouts(run, &all).await?;
    let Some(step) = page.step else { return Err(Error::NotFound("this run has no rollouts".into())) };
    let status = s.args.text("status");
    let wanted = |r: &Rollout| match status {
        None => r.status != Some(Status::Pass),
        Some("all") => true,
        Some(x) => r.status == Status::parse(x),
    };
    let mut found: Vec<&Rollout> = page.episodes.iter().map(|e| &e.rollout).filter(|r| wanted(r)).collect();
    // The worst first: least reward, then furthest from the reference policy.
    let kl = |r: &Rollout| r.kl_mean.unwrap_or(f64::NEG_INFINITY);
    found.sort_by(|a, b| {
        a.reward.total_cmp(&b.reward).then(kl(b).total_cmp(&kl(a))).then(a.episode_id.cmp(&b.episode_id))
    });
    let mut verifiers: BTreeMap<(&str, &str), usize> = BTreeMap::new();
    for r in &found {
        *verifiers.entry((&r.verifier, r.status.unwrap_or_default().as_str())).or_default() += 1;
    }
    let mut verifiers: Vec<_> = verifiers.into_iter().collect();
    verifiers.sort_by_key(|v| Reverse(v.1));

    let steps = store.rollout_steps(run).await?;
    let earlier: Vec<_> = steps.iter().filter(|i| i.step < step).rev().take(BEFORE).collect();
    let best = earlier.iter().max_by(|a, b| pass_rate(&a.counts).total_cmp(&pass_rate(&b.counts)));
    let rate = pass_rate(&page.total);
    let verdict = best.map(|b| match pass_rate(&b.counts) - rate {
        d if d >= 0.20 => Verdict::Anomaly,
        d if d >= 0.05 => Verdict::Warn,
        _ => Verdict::Verified,
    });

    let (limit, most) = s.args.limit(3);
    let name = json!(s.args.text("run"));
    let mut out = Answer::default();
    out.put("project", s.slug.clone()).put("run", name.clone()).put("snapshot", store.metrics.head(run).await?);
    out.put("step", step).put_some("verdict", verdict.map(word));
    let c = page.total;
    out.put("episodes", json!({ "all": c.all, "pass": c.pass, "fail": c.fail, "trunc": c.trunc }));
    out.put("pass_rate", rounded(rate));
    out.put_some("best_before", best.map(|b| json!({ "step": b.step, "pass_rate": rounded(pass_rate(&b.counts)) })));
    out.put("reward_mean", rounded(page.reward_mean)).put_some("kl_mean", page.kl_mean.map(rounded));
    let line = |((v, status), n): &((&str, &str), usize)| json!([v, status, n]);
    out.put("verifiers", verifiers.iter().take(VERIFIERS).map(line).collect::<Vec<_>>());
    let rest = verifiers.get(VERIFIERS..).unwrap_or_default();
    if !rest.is_empty() {
        out.put("other_verifiers", json!({ "kinds": rest.len(), "episodes": rest.iter().map(|v| v.1).sum::<usize>() }));
    }
    let row = |r: &&Rollout| {
        vec![
            json!(r.episode_id),
            json!(r.status.unwrap_or_default().as_str()),
            json!(r.verifier),
            exact(r.reward),
            r.kl_mean.map_or(Value::Null, rounded),
            json!(r.tokens),
            json!(clip(&r.env_id, 40)),
        ]
    };
    let columns = ["episode", "status", "verifier", "reward", "kl", "tokens", "env"];
    out.table(&columns, found.iter().take(limit).map(row).collect(), found.len());
    if let Some(r) = found.iter().find(|r| r.status != Some(Status::Pass)) {
        out.example("example", example(s, run, step, r.episode_id).await?);
    }
    let sql = "SELECT step, verifier, count(*) AS n FROM rollouts WHERE status <> 'pass' GROUP BY step, verifier \
               ORDER BY step DESC, n DESC";
    let hint = match best {
        Some(b) if verdict > Some(Verdict::Verified) => {
            s.call("rollout_failures", &[("run", name), ("step", json!(b.step))])
        }
        _ => s.call("query_sql", &[("run", name), ("sql", json!(sql))]),
    };
    out.put("next_hint", hint);
    Ok(out.finish(most))
}

/// What one failed episode did differently from the last one that passed on the same prompt.
async fn example(s: &Scope<'_>, run: trk_core::RunId, step: i64, episode: i64) -> Result<Value> {
    const LINES: usize = 3;
    const WIDTH: usize = 90;
    let store = &s.open.store;
    let q = RolloutQuery { step: Some(step), ids: Some(episode.to_string()), ..RolloutQuery::default() };
    let page = store.rollouts(run, &q).await?;
    let Some(bad) = page.episodes.first() else { return Ok(Value::Null) };
    let mut out = json!({ "episode": episode, "verifier_says": clip(bad.rollout.verifier_output.trim(), 140) });
    if let Some(r) = bad.repeats.iter().max_by_key(|r| r.count) {
        let text = &bad.rollout.completion[r.start..r.end];
        out["repeats"] = json!({ "times": r.count, "text": clip(text, 60) });
    }
    let good = match store.healthy_rollout(run, step, episode).await {
        Ok(g) => g,
        Err(Error::NotFound(_)) => return Ok(out),
        Err(e) => return Err(e),
    };
    let old: Vec<&str> = good.episode.rollout.completion.lines().collect();
    let new: Vec<&str> = bad.rollout.completion.lines().collect();
    let (mut gone, mut added) = (vec![], vec![]);
    for e in rollout::diff(&old, &new) {
        match e {
            Edit::Gone(i) => gone.push(format!("-{}", clip(old[i], WIDTH))),
            Edit::New(i) => added.push(format!("+{}", clip(new[i], WIDTH))),
            Edit::Same(..) => {}
        }
    }
    out["passed"] = json!({
        "step": good.episode.step,
        "episode": good.episode.rollout.episode_id,
        "same_prompt": good.matched_by == "prompt_hash",
    });
    out["changed_lines"] = json!({ "gone": gone.len(), "new": added.len() });
    out["diff"] = gone.iter().take(LINES).chain(added.iter().take(LINES)).map(|l| json!(l)).collect();
    Ok(out)
}

pub async fn console_logs(s: &Scope<'_>) -> Result<String> {
    let (store, run) = (&s.open.store, s.run("run").await?);
    let tail = s.args.int("tail").map_or(40usize, |n| usize::try_from(n).unwrap_or(200).clamp(1, 200));
    let q_str = s.args.text("q").map(str::to_owned);
    let q = trk_core::console::ConsoleLogQuery {
        tail: Some(tail),
        q: q_str.clone(),
        stream: s.args.text("stream").map(str::to_owned),
        writer: s.args.text("writer").map(str::to_owned),
        ..trk_core::console::ConsoleLogQuery::default()
    };
    let page = store.console_logs(run, &q).await?;
    let name = json!(s.args.text("run"));
    let mut out = Answer::default();
    out.put("project", s.slug.clone())
        .put("run", name.clone())
        .put("total_chunks", page.total_chunks)
        .put("total_lines", page.total_lines)
        .put("matched_lines", page.matched_lines)
        .put("truncated", page.truncated);
    let rows: Vec<Vec<Value>> = page
        .lines
        .iter()
        .map(|l| vec![json!(l.line_no), json!(l.stream.as_str()), json!(l.writer.as_str()), json!(clip(&l.text, 160))])
        .collect();
    let table_total = if q_str.as_deref().is_some_and(|s| !s.trim().is_empty()) {
        if page.truncated { page.matched_lines.max(rows.len()).saturating_add(1) } else { page.matched_lines }
    } else {
        page.total_lines
    };
    out.table(&["line", "stream", "writer", "text"], rows, table_total);
    let already_error = q_str.as_deref().is_some_and(|v| v.trim().eq_ignore_ascii_case("error"));
    let hint = if page.lines.is_empty() {
        s.call("run_health", &[("run", name)])
    } else if page.truncated && !already_error {
        s.call("console_logs", &[("run", name), ("q", json!("ERROR"))])
    } else {
        s.call("run_health", &[("run", name)])
    };
    out.put("next_hint", hint);
    Ok(out.finish(if s.args.int("tail").is_some() { crate::WIDE } else { crate::BRIEF }))
}
