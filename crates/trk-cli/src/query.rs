//! `trk query`: SQL and health checks from a shell, over a store no server needs to have open.

use crate::StoreArgs;
use clap::{Args, ValueEnum};
use std::time::Instant;
use trk_core::{
    Error, GIT_DIRTY_FILES, Result, RunState,
    api::{Health, MAX_SQL_ROWS, SqlRequest, Verdict},
    table::{self, Cell, cell},
};
use trk_store::{Store, StoreConfig, now_ms};

#[derive(Args)]
pub struct Query {
    /// One SELECT or WITH statement over `runs`, `anomalies`, `routing` and `metrics`, or the word
    /// `health` to check a run for silent failures.
    #[arg(value_name = "SQL|health")]
    what: String,
    #[command(flatten)]
    store: StoreArgs,
    /// May be left out if the store holds only one.
    #[arg(long)]
    project: Option<String>,
    /// The run that `anomalies`, `routing`, `metrics` and `health` describe.
    #[arg(long)]
    run: Option<String>,
    /// Read the run at this snapshot instead of its head.
    #[arg(long, value_name = "SNAPSHOT")]
    snap: Option<i64>,
    #[arg(long, value_enum, default_value_t = Format::Table)]
    format: Format,
}

#[derive(Clone, Copy, ValueEnum)]
enum Format {
    Table,
    Tsv,
    Json,
}

/// `false` if the run's health shows an anomaly.
pub async fn run(q: Query) -> Result<bool> {
    // Neither takes the lock nor changes anything, so a server may have the store open.
    let store = Store::open(StoreConfig { read_only: true, background: false, ..q.store.config()? }).await?;
    // As a server does, so both say the same about the sample.
    store.runs.touch_samples().await;
    if q.what.eq_ignore_ascii_case("health") {
        return health(&store, &q).await;
    }
    let request = SqlRequest { sql: q.what, project: q.project, run: q.run, snapshot: q.snap };
    let start = Instant::now();
    let engine = trk_sql::open(store, q.store.sql_config()?)?;
    let a = engine.query(&request).await?;
    let took = start.elapsed().as_secs_f64() * 1e3;
    match q.format {
        Format::Tsv => {
            // `say!` ends the last line again. Any newline before that one is an empty row.
            let t = table::tsv(&a.batch);
            say!("{}", t.strip_suffix('\n').unwrap_or(&t));
        }
        Format::Json => say!("{:#}", serde_json::Value::Array(table::json(&a.batch))),
        Format::Table => print(&a.batch),
    }
    // Beside the data, so that a pipe gets the data alone.
    let rows = a.batch.num_rows();
    let snap = match (a.snapshot, &a.live[..]) {
        (None, _) => String::new(),
        (Some(s), []) => format!(" · snap={s}"),
        (Some(s), live) => format!(" · snap={s}, but {} as of now", live.join(" and ")),
    };
    let more = if a.truncated { format!(" (stopped at the cap of {MAX_SQL_ROWS})") } else { String::new() };
    eprintln!("{rows} rows · {took:.1}ms{snap} · RO{more}");
    Ok(true)
}

/// Columns side by side, numbers flush right.
fn print(b: &arrow_array::RecordBatch) {
    let schema = b.schema();
    let text = |c: Cell<'_>| match c {
        Cell::Null => "—".to_owned(),
        Cell::Float(v) if v.is_finite() && v.fract() != 0.0 => short(v),
        Cell::Single(v) if v.is_finite() && v.fract() != 0.0 => short(f64::from(v)),
        c => c.to_string().replace(['\n', '\r', '\t'], " "),
    };
    let columns: Vec<(Vec<String>, bool)> = schema
        .fields()
        .iter()
        .zip(b.columns())
        .map(|(f, c)| {
            let cells = (0..b.num_rows()).map(|r| text(cell(c, r)));
            (std::iter::once(f.name().clone()).chain(cells).collect(), table::is_number(f.data_type()))
        })
        .collect();
    let widths: Vec<usize> = columns.iter().map(|c| c.0.iter().map(|s| s.chars().count()).max().unwrap_or(0)).collect();
    for row in 0..=b.num_rows() {
        let cells = columns.iter().zip(&widths).map(|((cells, number), w)| match number {
            true => format!("{:>w$}", cells[row]),
            false => format!("{:<w$}", cells[row]),
        });
        say!("{}", cells.collect::<Vec<_>>().join("  ").trim_end());
    }
}

/// Six significant digits.
fn short(v: f64) -> String {
    let digits = (5 - v.abs().log10().floor() as i32).clamp(0, 12) as usize;
    if v.abs() < 1e-3 || v.abs() >= 1e9 { format!("{v:.3e}") } else { format!("{v:.digits$}") }
}

/// The same without trailing zeros.
fn brief(v: f64) -> String {
    let s = short(v);
    if s.contains('.') && !s.contains('e') { s.trim_end_matches('0').trim_end_matches('.').into() } else { s }
}

fn grouped(n: i64) -> String {
    let digits = n.abs().to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    if n < 0 { format!("-{out}") } else { out }
}

async fn health(store: &std::sync::Arc<Store>, q: &Query) -> Result<bool> {
    let project = match &q.project {
        Some(p) => p.clone(),
        None => {
            let all = store.runs.list_projects().await?;
            match &all[..] {
                [(p, _)] => p.slug.clone(),
                [] => return Err(Error::NotFound("the store holds no project yet".into())),
                _ => return Err(Error::invalid("the store holds several projects; pass --project")),
            }
        }
    };
    let name = q.run.as_ref().ok_or_else(|| Error::invalid("health checks one run; pass --run"))?;
    let id = store.run(&project, name).await?.id;
    let h: Health = store.health(id, q.snap).await?;
    let d = store.run_detail_at(id, q.snap).await?;
    let (verdict, findings) = h.verdict(&d.run, now_ms());
    match q.format {
        Format::Json => {
            let mut v = serde_json::to_value(&h).map_err(|e| Error::Corrupt(e.to_string()))?;
            v["verdict"] = serde_json::json!(verdict);
            v["findings"] = findings.into();
            say!("{v:#}");
        }
        format => {
            let (sep, pad) = if matches!(format, Format::Tsv) { ("\t", 0) } else { ("  ", 20) };
            let row = |k: &str, v: String| say!("{k:<pad$}{sep}{v}");
            let word = match verdict {
                Verdict::Verified => "● VERIFIED",
                Verdict::Warn => "▲ WARN",
                Verdict::Anomaly => "× ANOMALY",
            };
            let count = if findings > 0 { format!(" ({findings})") } else { String::new() };
            row("run", h.run.clone());
            row("verdict", format!("{word}{count}"));
            row("snapshot", format!("{}{}", h.snapshot, if h.live { " (live)" } else { "" }));
            let sha = d.run.git_sha.as_deref().map_or("—", |s| &s[..s.len().min(7)]);
            let files = d.run.host_meta.get(GIT_DIRTY_FILES).and_then(|f| f.as_array()).map(Vec::len);
            let dirty = match (d.run.git_dirty, files) {
                (false, _) => " clean".into(),
                (true, None) => " DIRTY".into(),
                (true, Some(n)) => format!(" DIRTY (+{n} files)"),
            };
            row("git_sha", format!("{sha}{dirty}"));
            row("command", d.run.command.clone().unwrap_or_else(|| "—".into()));
            let own = d.writers.iter().filter(|w| w.record.run == d.run.id);
            let beats: Vec<Option<i64>> = own.map(|w| w.record.last_heartbeat_at).collect();
            let fresh = beats.iter().flatten().filter(|at| now_ms() - **at < 30_000).count();
            let running = d.run.state == RunState::Running;
            row(
                "writers",
                match running {
                    true => format!("{fresh} / {} active", beats.len()),
                    false => format!("{} ({})", beats.len(), d.run.state.as_str()),
                },
            );
            let step = |s: Option<i64>| s.map_or("—".into(), grouped);
            let w = &d.watermarks;
            row("watermarks", format!("dur={} vis={}", step(w.durable_step), step(w.visible_step)));
            let attempts: Vec<String> = h.nans.attempts.iter().map(|a| format!("#{a}")).collect();
            row(
                "nan_samples",
                match h.nans.count {
                    0 => "✓ 0".into(),
                    n => format!("⚠ {n} (att {})", attempts.join(", ")),
                },
            );
            row(
                "spikes",
                match &h.spikes.top {
                    None => "✓ 0".into(),
                    Some(t) => {
                        let (n, at) = (h.spikes.count, grouped(t.step));
                        format!("▲ {n} (max {} @ {at} in {})", brief(t.value), t.metric)
                    }
                },
            );
            row(
                "frozen_loss",
                match &h.loss {
                    None => "— no loss over 500 steps yet".into(),
                    Some(l) if l.frozen => format!("× {} has not moved for 500 steps", l.metric),
                    Some(l) => format!("✓ pass (σ={})", brief(l.sigma)),
                },
            );
            row(
                "dead_layers",
                match &h.layers {
                    None => "— no gradient norms per layer".into(),
                    Some(l) if l.dead.is_empty() => format!("✓ pass ({0}/{0} layers updating)", l.layers),
                    Some(l) => format!("× {} of {}: {:?}", l.dead.len(), l.layers, l.dead),
                },
            );
            row(
                "step_gaps",
                match &h.gaps[..] {
                    [] => "✓ 0 gaps in Lineage".into(),
                    g => {
                        let shown = g.iter().take(3).map(|[a, b]| format!("{}..{}", grouped(*a), grouped(*b)));
                        format!("× {}: {}", g.len(), shown.collect::<Vec<_>>().join(", "))
                    }
                },
            );
        }
    }
    Ok(verdict != Verdict::Anomaly)
}
