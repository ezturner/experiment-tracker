//! The run integrity ledger: everything that decides whether a run can be trusted, in short lines.

use crate::{format, link::Kinds};
use trk_core::{
    CheckpointInput, CheckpointRole, GIT_DIRTY_FILES, RunState,
    api::{Health, RunDetail, Verdict},
};

/// The server stores a rank's heartbeat every 30 s, so this is two missed ones and some slack.
pub const SILENT_AFTER_MS: i64 = 90_000;

/// What `[Copy SQL]` puts on the clipboard: the anomalies behind the verdict, worst first.
pub const CHECK: &str = "SELECT kind, metric, writer, count(*) AS n, min(step) AS first_step, max(step) AS last_step \
                         FROM anomalies GROUP BY kind, metric, writer ORDER BY kind, n DESC";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tone {
    #[default]
    Plain,
    Good,
    Warn,
    Bad,
    /// Nothing to say, or nothing yet.
    Quiet,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Line {
    pub label: &'static str,
    pub text: String,
    /// Follows `text` in ordinary ink.
    pub note: String,
    pub tone: Tone,
    /// Anomalies that `[Inspect →]` opens.
    pub inspect: Option<Kinds>,
}

/// Checkpoints of one role, blended or alone.
#[derive(Clone, Debug, PartialEq)]
pub struct Blend {
    pub role: &'static str,
    /// `11-avg` or `1.00`
    pub weight: String,
    pub step: String,
    pub uri: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Ledger {
    /// `None` while the checks are on their way.
    pub verdict: Option<(Verdict, usize)>,
    pub provenance: Vec<Line>,
    pub writers: Vec<Line>,
    pub checks: Vec<Line>,
    pub fork: Option<String>,
    pub blend: Vec<Blend>,
    /// The command that checks the same thing from a shell.
    pub cli: String,
    /// The call that lets an agent do it through `trk mcp`.
    pub mcp: String,
}

/// Where the ledger is being read.
#[derive(Clone, Copy, Debug)]
pub struct Place<'a> {
    pub snapshot: i64,
    /// Not pinned to a snapshot.
    pub live: bool,
    /// Mode of the server, `local`, `file`, or `cluster`.
    pub mode: &'a str,
    /// Data directory path when reading a store directly (`--dir`).
    pub data_dir: Option<&'a str>,
    pub project: &'a str,
    /// The store holds other projects too.
    pub several: bool,
    pub now_ms: i64,
}

/// `PG+Local`
pub fn mode_name(mode: &str) -> &'static str {
    match mode {
        "local" => "PG+Local",
        "cluster" => "Cluster",
        _ => "Mem/File",
    }
}

fn age(ms: i64) -> String {
    match ms.max(0) {
        ms if ms < 10_000 => format!("{:.1}s", ms as f64 / 1e3),
        ms => format::age(ms),
    }
}

/// Ranks of the run itself that were heard of lately, and all of them. `None` if the client sends no
/// heartbeats at all, which says nothing about its ranks.
pub fn alive(d: &RunDetail, now_ms: i64) -> (Option<usize>, usize) {
    let beats: Vec<Option<i64>> =
        d.writers.iter().filter(|w| w.record.run == d.run.id).map(|w| w.record.last_heartbeat_at).collect();
    let known = d.run.state == RunState::Running && beats.iter().any(Option::is_some);
    let live = beats.iter().flatten().filter(|at| now_ms - **at <= SILENT_AFTER_MS).count();
    (known.then_some(live), beats.len())
}

fn blend(inputs: &[CheckpointInput]) -> Vec<Blend> {
    let roles = [
        (CheckpointRole::Weights, "weights"),
        (CheckpointRole::Optimizer, "optimizer"),
        (CheckpointRole::Dataloader, "dataloader"),
        (CheckpointRole::EnvState, "env state"),
    ];
    let of = |(role, name)| {
        let all: Vec<&CheckpointInput> = inputs.iter().filter(|c| c.role == role).collect();
        // The newest stands for all of them.
        let newest = all.iter().max_by_key(|c| c.source_step)?;
        Some(Blend {
            role: name,
            weight: match all.len() {
                1 => format!("{:.2}", newest.weight.unwrap_or(1.0)),
                n => format!("{n}-avg"),
            },
            step: newest.source_step.map_or("—".into(), format::steps),
            uri: newest.uri.clone(),
        })
    };
    roles.into_iter().filter_map(of).collect()
}

fn checks(h: Option<&Health>) -> Vec<Line> {
    let line = |label, tone, text: String| Line { label, tone, text, ..Line::default() };
    let labels = ["NaN samples", "Loss / grad spikes", "Frozen loss (>500st)", "Dead / zero-grad", "Skipped step gaps"];
    let Some(h) = h else { return labels.map(|l| line(l, Tone::Quiet, "checking…".into())).to_vec() };
    let count = |n: usize| format::steps(n as i64);
    let nans = match h.nans.count {
        0 => line(labels[0], Tone::Good, "✓ 0".into()),
        n => {
            let shown: Vec<String> = h.nans.attempts.iter().take(3).map(|a| format!("#{a}")).collect();
            let more = if h.nans.attempts.len() > 3 { ", …" } else { "" };
            Line {
                note: if shown.is_empty() { String::new() } else { format!(" (att {}{more})", shown.join(", ")) },
                inspect: Some(Kinds::Nans),
                ..line(labels[0], Tone::Bad, format!("⚠ {}", count(n)))
            }
        }
    };
    let spikes = match h.spikes.count {
        0 => line(labels[1], Tone::Good, "✓ 0".into()),
        n => {
            let top = h.spikes.top.as_ref();
            let note = top.map(|t| format!(" (max {} @ {})", format::short(t.value), format::steps(t.step)));
            Line {
                note: note.unwrap_or_default(),
                inspect: Some(Kinds::Spikes),
                ..line(labels[1], Tone::Warn, format!("▲ {}", count(n)))
            }
        }
    };
    let pass = |label, note: String| Line { note, ..line(label, Tone::Good, "✓ pass".into()) };
    let loss = match &h.loss {
        None => line(labels[2], Tone::Quiet, "— no loss for 500 steps".into()),
        Some(l) if l.frozen => {
            Line { note: format!(" {}", l.metric), ..line(labels[2], Tone::Bad, "× frozen".into()) }
        }
        Some(l) => pass(labels[2], format!(" (σ={})", format::brief(l.sigma))),
    };
    let layers = match &h.layers {
        None => line(labels[3], Tone::Quiet, "— no gradients per layer".into()),
        Some(l) if l.dead.is_empty() => pass(labels[3], format!(" ({0}/{0} layers updating)", l.layers)),
        Some(l) => {
            let shown: Vec<String> = l.dead.iter().take(4).map(|l| format!("L{l:02}")).collect();
            let more = if l.dead.len() > 4 { " …" } else { "" };
            Line {
                note: format!(" {}{more}", shown.join(" ")),
                ..line(labels[3], Tone::Bad, format!("× {} of {}", l.dead.len(), l.layers))
            }
        }
    };
    let gaps = match &h.gaps[..] {
        [] => Line { note: " in Lineage".into(), ..line(labels[4], Tone::Good, "✓ 0 gaps".into()) },
        [[a, b], rest @ ..] => {
            let more = if rest.is_empty() { "" } else { " …" };
            let text = format!("× {}", count(h.gaps.len()));
            let note = format!(" ({}..{}{more})", format::steps(*a), format::steps(*b));
            Line { note, ..line(labels[4], Tone::Bad, text) }
        }
    };
    vec![nans, spikes, loss, layers, gaps]
}

pub fn build(d: &RunDetail, h: Option<&Health>, at: Place<'_>) -> Ledger {
    let line = |label, tone, text: String, note: String| Line { label, tone, text, note, inspect: None };
    let sha: String = d.run.git_sha.as_deref().unwrap_or("—").chars().take(7).collect();
    let files = d.run.host_meta.get(GIT_DIRTY_FILES).and_then(|f| f.as_array()).map(Vec::len);
    let (tone, tree) = match (&d.run.git_sha, d.run.git_dirty, files) {
        (None, false, _) => (Tone::Quiet, "not recorded".to_owned()),
        (_, true, Some(n)) => (Tone::Warn, format!("DIRTY (+{n} file{})", if n == 1 { "" } else { "s" })),
        (_, true, None) => (Tone::Warn, "DIRTY".into()),
        _ => (Tone::Good, "clean".into()),
    };
    let state = if at.live { "live" } else { "pinned" };
    let command = d.run.command.clone();
    let provenance = vec![
        line("git_sha", tone, tree, sha),
        line(
            "snapshot",
            Tone::Plain,
            format!("snap={}", at.snapshot),
            format!(" ({state}) · mode={}", mode_name(at.mode)),
        ),
        match command {
            Some(c) => line("command", Tone::Plain, c, String::new()),
            None => line("command", Tone::Quiet, "not recorded".into(), String::new()),
        },
    ];

    let own = d.writers.iter().filter(|w| w.record.run == d.run.id);
    let last = own.filter_map(|w| w.record.last_heartbeat_at).max();
    let heard = last.map_or(String::new(), |b| format!(" (last hb {} ago)", age(at.now_ms - b)));
    let ranks = match alive(d, at.now_ms) {
        (Some(n), all) if n == all => line("writers", Tone::Good, format!("● {n} / {all} active"), heard),
        (Some(n), all) => line("writers", Tone::Warn, format!("▲ {n} / {all} active"), heard),
        (None, all) => line("writers", Tone::Plain, all.to_string(), format!(" ({})", d.run.state.as_str())),
    };
    let w = &d.watermarks;
    let step = |s: Option<i64>| s.map_or("—".into(), format::steps);
    let lag = w.visible_step.unwrap_or(0) - w.durable_step.unwrap_or(0);
    let marks = format!("dur={} · vis={}", step(w.durable_step), step(w.visible_step));
    let writers =
        vec![ranks, line("watermarks", Tone::Plain, marks, format!(" · lag={} steps", format::steps(lag.max(0))))];

    let mut cli_parts = vec!["trk query".to_owned()];
    if let Some(dir) = at.data_dir {
        let effective_mode = if at.mode.is_empty() { "file" } else { at.mode };
        cli_parts.push(format!("--mode={}", shell_quote(effective_mode)));
        cli_parts.push(format!("--data={}", shell_quote(dir)));
    } else if !at.mode.is_empty() && at.mode != "local" {
        cli_parts.push(format!("--mode={}", shell_quote(at.mode)));
    }
    if at.several {
        cli_parts.push(format!("--project={}", shell_quote(at.project)));
    }
    cli_parts.push(format!("--run={}", shell_quote(&d.run.name)));
    cli_parts.push(format!("--snap={}", at.snapshot));
    cli_parts.push("health".to_owned());
    // As JSON, so that no name can end the string early.
    let quoted = |s: &str| serde_json::Value::from(s).to_string();
    Ledger {
        verdict: h.map(|h| h.verdict(&d.run, at.now_ms)),
        provenance,
        writers,
        checks: checks(h),
        fork: d.parent.as_ref().map(|p| format!("{} @ {}", p.name, format::steps(p.link.fork_step))),
        blend: blend(&d.run.checkpoint_inputs),
        cli: cli_parts.join(" "),
        // Always with its project: whoever reads it may talk to a store with several.
        mcp: format!(
            "run_health(project={}, run={}, snapshot={})",
            quoted(at.project),
            quoted(&d.run.name),
            at.snapshot
        ),
    }
}

/// MCP tool names emitted by [`env_mcp_call`], kept in sync with `trk-mcp`.
pub const ENV_MCP_TOOLS: [&str; 2] = ["run_health", "list_runs"];

/// Minimal POSIX shell quoting: leaves safe tokens unquoted and wraps anything else in single quotes.
pub fn shell_quote(s: &str) -> String {
    if !s.is_empty()
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/' | b':' | b'@' | b'+'))
    {
        s.to_owned()
    } else {
        format!("'{}'", s.replace('\'', "'\\''"))
    }
}

/// Builds a reproducible `trk query` command for the Settings → Environment pane.
///
/// Preserves the active store's real mode (falling back to `file` only when mode is empty), emits
/// `--data=<dir>` when reading a directory directly, omits `--mode` only for non-direct `local`
/// stores (the CLI default), and uses `--flag=<quoted>` so values starting with `-` or containing
/// whitespace/quotes parse safely.
pub fn env_cli_command(
    mode: &str,
    data_dir: Option<&str>,
    project: &str,
    run: Option<&str>,
    snap: Option<i64>,
) -> String {
    let mut parts = vec!["trk query".to_owned()];
    if let Some(dir) = data_dir {
        let effective_mode = if mode.is_empty() { "file" } else { mode };
        parts.push(format!("--mode={}", shell_quote(effective_mode)));
        parts.push(format!("--data={}", shell_quote(dir)));
    } else if !mode.is_empty() && mode != "local" {
        parts.push(format!("--mode={}", shell_quote(mode)));
    }
    parts.push(format!("--project={}", shell_quote(project)));
    if let Some(r) = run {
        parts.push(format!("--run={}", shell_quote(r)));
    }
    if let Some(s) = snap {
        parts.push(format!("--snap={s}"));
    }
    if run.is_some() {
        parts.push("\"SELECT * FROM runs LIMIT 20\"".to_owned());
    } else {
        parts.push("\"SELECT name, state, step FROM runs LIMIT 20\"".to_owned());
    }
    parts.join(" ")
}

/// Builds a reproducible MCP tool call for the Settings → Environment pane using registered `trk-mcp` tool names.
pub fn env_mcp_call(project: &str, run: Option<&str>, snap: Option<i64>) -> String {
    let quoted = |s: &str| serde_json::Value::from(s).to_string();
    match run {
        Some(r) => match snap {
            Some(s) => format!("run_health(project={}, run={}, snapshot={s})", quoted(project), quoted(r)),
            None => format!("run_health(project={}, run={})", quoted(project), quoted(r)),
        },
        None => format!("list_runs(project={}, limit=20)", quoted(project)),
    }
}

/// Summary for the Screen 2 context bar's clickable trust/ledger pill.
///
/// Only reports `"● Healthy · Ledger"` when `/health` has returned [`Verdict::Verified`],
/// anomaly hits have finished loading, and no spikes or NaNs are present in the active view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrustPill {
    pub label: String,
    pub tone: Tone,
}

pub fn trust_pill(
    d: &RunDetail,
    health: Result<Option<&Health>, ()>,
    hits_loaded: bool,
    spikes: usize,
    nans: usize,
    now_ms: i64,
) -> TrustPill {
    let has_hits = hits_loaded && (spikes > 0 || nans > 0);
    match health {
        Ok(Some(h)) => {
            let (verdict, issues) = h.verdict(&d.run, now_ms);
            match verdict {
                Verdict::Anomaly => {
                    let extra = issues.saturating_sub(usize::from(h.spikes.count > 0) + usize::from(h.nans.count > 0));
                    let label = if has_hits && extra == 0 {
                        "× Ledger".into()
                    } else {
                        format!("× Anomaly ({issues}) · Ledger")
                    };
                    TrustPill { label, tone: Tone::Bad }
                }
                Verdict::Warn => {
                    let extra = issues.saturating_sub(usize::from(h.spikes.count > 0));
                    let label = if has_hits && extra == 0 {
                        "▲ Ledger".into()
                    } else {
                        format!("▲ Warn ({issues}) · Ledger")
                    };
                    TrustPill { label, tone: Tone::Warn }
                }
                Verdict::Verified => {
                    if has_hits {
                        TrustPill { label: "Ledger".into(), tone: Tone::Plain }
                    } else if !hits_loaded {
                        TrustPill { label: "Checking… · Ledger".into(), tone: Tone::Quiet }
                    } else {
                        TrustPill { label: "● Healthy · Ledger".into(), tone: Tone::Good }
                    }
                }
            }
        }
        Ok(None) => {
            if has_hits {
                TrustPill { label: "Ledger".into(), tone: Tone::Plain }
            } else {
                TrustPill { label: "Checking… · Ledger".into(), tone: Tone::Quiet }
            }
        }
        Err(()) => TrustPill { label: "Ledger".into(), tone: if has_hits { Tone::Plain } else { Tone::Quiet } },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::panels::tests::detail;
    use trk_core::api::{LayerCheck, LossCheck, NanCheck, SpikeCheck, TopSpike};

    const AT: Place<'_> = Place {
        snapshot: 4,
        live: true,
        mode: "local",
        data_dir: None,
        project: "east",
        several: false,
        now_ms: 1_000_000,
    };

    fn healthy() -> Health {
        Health {
            loss: Some(LossCheck { metric: "train/loss".into(), sigma: 0.0141, samples: 501, frozen: false }),
            layers: Some(LayerCheck { layers: 48, dead: vec![] }),
            ..Health::default()
        }
    }
    fn texts(lines: &[Line]) -> Vec<String> {
        lines.iter().map(|l| format!("{}{}", l.text, l.note)).collect()
    }

    #[test]
    fn five_checks_say_what_they_found() {
        let mut d = detail(&["train/loss"]);
        (d.run.name, d.run.git_sha) = ("hero".into(), Some("8f3a2c1dd".into()));
        let l = build(&d, Some(&healthy()), AT);
        assert_eq!(l.verdict, Some((Verdict::Verified, 0)));
        assert_eq!(
            texts(&l.checks),
            ["✓ 0", "✓ 0", "✓ pass (σ=0.014)", "✓ pass (48/48 layers updating)", "✓ 0 gaps in Lineage"]
        );
        assert!(l.checks.iter().all(|c| c.tone == Tone::Good && c.inspect.is_none()));
        assert_eq!(l.cli, "trk query --run=hero --snap=4 health");
        assert_eq!(l.mcp, r#"run_health(project="east", run="hero", snapshot=4)"#);

        d.run.git_dirty = true;
        d.run.host_meta = serde_json::json!({ GIT_DIRTY_FILES: ["a", "b", "c"] });
        let spike = TopSpike { metric: "train/grad_norm".into(), step: 352_318, value: 84.21 };
        let h = Health { spikes: SpikeCheck { count: 3, top: Some(spike) }, ..healthy() };
        let l = build(&d, Some(&h), AT);
        assert_eq!(l.verdict, Some((Verdict::Warn, 2)));
        assert_eq!(
            (texts(&l.checks)[1].as_str(), l.checks[1].inspect),
            ("▲ 3 (max 84.21 @ 352,318)", Some(Kinds::Spikes))
        );
        assert_eq!((l.provenance[0].text.as_str(), l.provenance[0].note.as_str()), ("DIRTY (+3 files)", "8f3a2c1"));

        let bad = Health {
            nans: NanCheck { count: 1400, attempts: vec![1, 2, 4, 5] },
            loss: Some(LossCheck { metric: "loss".into(), sigma: 0.0, samples: 501, frozen: true }),
            layers: Some(LayerCheck { layers: 48, dead: vec![2, 31] }),
            gaps: vec![[1000, 4999], [6000, 6100]],
            ..Health::default()
        };
        let l = build(&d, Some(&bad), Place { mode: "file", several: true, live: false, ..AT });
        assert_eq!(l.verdict.unwrap().0, Verdict::Anomaly);
        assert_eq!(
            texts(&l.checks),
            ["⚠ 1,400 (att #1, #2, #4, …)", "✓ 0", "× frozen loss", "× 2 of 48 L02 L31", "× 2 (1,000..4,999 …)"]
        );
        assert_eq!(l.checks[0].inspect, Some(Kinds::Nans));
        assert_eq!(l.cli, "trk query --mode=file --project=east --run=hero --snap=4 health");
        assert_eq!(texts(&l.provenance)[1], "snap=4 (pinned) · mode=Mem/File");

        // Direct --dir stores include --data=<quoted> and preserve real mode + POSIX quoting for special names.
        let mut tricky = d.clone();
        tricky.run.name = "-dash run".into();
        let l_file_dir = build(
            &tricky,
            Some(&bad),
            Place { mode: "file", data_dir: Some("/tmp/my store"), project: "east's proj", several: true, ..AT },
        );
        assert_eq!(
            l_file_dir.cli,
            "trk query --mode=file --data='/tmp/my store' --project='east'\\''s proj' --run='-dash run' --snap=4 health"
        );
        let l_local_dir = build(
            &tricky,
            Some(&bad),
            Place { mode: "local", data_dir: Some("/tmp/local-store"), several: false, ..AT },
        );
        assert_eq!(l_local_dir.cli, "trk query --mode=local --data=/tmp/local-store --run='-dash run' --snap=4 health");

        // A run that logs neither is not reported as sound.
        let l = build(&d, Some(&Health::default()), AT);
        assert_eq!((l.checks[2].tone, l.checks[3].tone), (Tone::Quiet, Tone::Quiet));
        // Nothing is claimed before the answer is here.
        let l = build(&d, None, AT);
        assert!(l.verdict.is_none() && l.checks.len() == 5 && l.checks.iter().all(|c| c.tone == Tone::Quiet));
    }

    #[test]
    fn averaged_checkpoints_take_one_row() {
        let input = |role, step, weight| CheckpointInput {
            uri: format!("gs://b/ckpt-{step}"),
            role,
            weight,
            source_step: Some(step),
        };
        let mut all: Vec<_> =
            (0..11).map(|i| input(CheckpointRole::Weights, 380_250 + i * 1000, Some(1.0 / 11.0))).collect();
        all.push(input(CheckpointRole::Optimizer, 390_250, None));
        let rows = blend(&all);
        assert_eq!(rows.len(), 2);
        assert_eq!(
            (rows[0].weight.as_str(), rows[0].step.as_str(), rows[0].uri.as_str()),
            ("11-avg", "390,250", "gs://b/ckpt-390250")
        );
        assert_eq!((rows[1].role, rows[1].weight.as_str()), ("optimizer", "1.00"));
        assert!(blend(&[]).is_empty());
    }

    #[test]
    fn trust_pill_never_claims_healthy_without_verified_health_and_loaded_hits() {
        let mut d = detail(&["train/loss"]);
        let ok = healthy();
        // Before health arrives, never claim Healthy.
        let p = trust_pill(&d, Ok(None), true, 0, 0, AT.now_ms);
        assert_eq!((p.label.as_str(), p.tone), ("Checking… · Ledger", Tone::Quiet));
        // Even with Verified health, never claim Healthy before hits finish loading.
        let p = trust_pill(&d, Ok(Some(&ok)), false, 0, 0, AT.now_ms);
        assert_eq!((p.label.as_str(), p.tone), ("Checking… · Ledger", Tone::Quiet));
        // If health failed to fetch, show neutral Ledger.
        let p = trust_pill(&d, Err(()), true, 0, 0, AT.now_ms);
        assert_eq!((p.label.as_str(), p.tone), ("Ledger", Tone::Quiet));
        // Verified + loaded + 0 spikes/NaNs => Healthy.
        let p = trust_pill(&d, Ok(Some(&ok)), true, 0, 0, AT.now_ms);
        assert_eq!((p.label.as_str(), p.tone), ("● Healthy · Ledger", Tone::Good));
        // Frozen loss + dirty git with 0 spikes & 0 NaNs => Anomaly (2), never Healthy!
        d.run.git_dirty = true;
        let frozen = Health {
            loss: Some(LossCheck { metric: "train/loss".into(), sigma: 0.0, samples: 501, frozen: true }),
            ..ok.clone()
        };
        let p = trust_pill(&d, Ok(Some(&frozen)), true, 0, 0, AT.now_ms);
        assert_eq!((p.label.as_str(), p.tone), ("× Anomaly (2) · Ledger", Tone::Bad));
        // Dirty git alone with 0 spikes & 0 NaNs => Warn (1), never Healthy!
        let p = trust_pill(&d, Ok(Some(&ok)), true, 0, 0, AT.now_ms);
        assert_eq!((p.label.as_str(), p.tone), ("▲ Warn (1) · Ledger", Tone::Warn));
        // Spikes & NaNs present with matching Anomaly => compact "× Ledger" alongside counts.
        d.run.git_dirty = false;
        let with_hits = Health {
            spikes: SpikeCheck { count: 3, top: None },
            nans: NanCheck { count: 14, attempts: vec![1] },
            ..ok
        };
        let p = trust_pill(&d, Ok(Some(&with_hits)), true, 3, 14, AT.now_ms);
        assert_eq!((p.label.as_str(), p.tone), ("× Ledger", Tone::Bad));
    }

    #[test]
    fn env_cli_and_mcp_snippets_emit_valid_flags_and_quoting() {
        // File store via direct --dir emits --mode=file --data=... and quotes paths/names with spaces or quotes.
        let cli = env_cli_command("file", Some("/tmp/my store"), "east's proj", Some("run 1"), Some(7));
        assert_eq!(
            cli,
            "trk query --mode=file --data='/tmp/my store' --project='east'\\''s proj' --run='run 1' --snap=7 \"SELECT * FROM runs LIMIT 20\""
        );
        // Local store opened directly with --dir must keep --mode=local (never rewrite to file).
        assert_eq!(
            env_cli_command("local", Some("/tmp/local-store"), "east", Some("-dash-run"), None),
            "trk query --mode=local --data=/tmp/local-store --project=east --run=-dash-run \"SELECT * FROM runs LIMIT 20\""
        );
        // Empty mode with --dir falls back to --mode=file.
        assert_eq!(
            env_cli_command("", Some("/tmp/store"), "east", None, None),
            "trk query --mode=file --data=/tmp/store --project=east \"SELECT name, state, step FROM runs LIMIT 20\""
        );
        // Cluster mode emits --mode=cluster without --data.
        assert_eq!(
            env_cli_command("cluster", None, "east", None, None),
            "trk query --mode=cluster --project=east \"SELECT name, state, step FROM runs LIMIT 20\""
        );
        // Local mode without --dir is the CLI default and omits --mode.
        assert_eq!(
            env_cli_command("local", None, "east", Some("hero"), None),
            "trk query --project=east --run=hero \"SELECT * FROM runs LIMIT 20\""
        );
        // MCP snippets use registered tool names with JSON-escaped arguments.
        assert_eq!(
            env_mcp_call("east \"prod\"", Some("hero"), Some(12)),
            "run_health(project=\"east \\\"prod\\\"\", run=\"hero\", snapshot=12)"
        );
        assert_eq!(env_mcp_call("east", None, None), "list_runs(project=\"east\", limit=20)");
    }
}
