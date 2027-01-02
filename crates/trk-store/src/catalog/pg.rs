//! The catalog in PostgreSQL 17, for Modes 2 and 3.
//!
//! Every commit is one transaction of bulk upserts. In Mode 2 an instance epoch fences it: when a
//! second `trk` opens the same database, the first one's next commit fails instead of interleaving.
//! In Mode 3 many nodes write, and [`crate::cluster`] orders and fences them.

use super::{Journal, Lease, LineageRef, Op, RunHead, State, Turn};
use crate::traits::{ConsoleChunkRecord, PartKind, ReceiptBlock, ReceiptEntry, SegmentPart, TableFile, TableKind};
use async_trait::async_trait;
use serde::{Serialize, de::DeserializeOwned};
use sqlx::{
    PgConnection, PgPool, Postgres, Row, Transaction,
    postgres::{PgConnectOptions, PgPoolOptions, PgRow, PgSslMode},
    types::Json as Jsonb,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    hash::Hash,
    str::FromStr,
    sync::Arc,
    time::Duration,
};
use trk_core::{
    AttemptRecord, Error, Event, GlobalAttemptId, HistoryParent, MetricDef, MetricId, ProjectId, ProjectRecord, Result,
    RunId, RunRecordV4, RunState, WriterId, WriterRecord, WriterRole, WriterSpec,
    artifact::{
        ArtifactAlias, ArtifactEdge, ArtifactEdgeDirection, ArtifactId, ArtifactKind, ArtifactRecord,
        ArtifactVersionId, ArtifactVersionRecord, BlobRecord, SweepRecord,
    },
    auth::{ApiKeyId, ApiKeyRecord, ProjectMembership, Role, SessionRecord, UserId, UserRecord},
};

/// Versioned, forward-only.
const MIGRATIONS: [(i32, &str); 8] = [
    (1, include_str!("schema.sql")),
    (2, include_str!("schema2.sql")),
    (3, include_str!("schema3.sql")),
    (4, include_str!("schema4.sql")),
    (5, include_str!("schema5.sql")),
    (6, include_str!("schema6.sql")),
    (7, include_str!("schema7.sql")),
    (8, include_str!("schema8.sql")),
];
const MIGRATION_LOCK: i64 = 0x74726b5f6d696772;

pub(crate) fn db(e: sqlx::Error) -> Error {
    tracing::error!("postgres: {e}");
    match &e {
        sqlx::Error::Database(d) if d.is_unique_violation() => Error::Conflict("the record already exists".into()),
        _ => Error::Unavailable("the catalog database is unavailable".into()),
    }
}

/// Starts a transaction, in a task that goes on when the caller is cancelled, as a request is when its
/// client hangs up. Without that, sqlx 0.8 does not roll back a transaction that was cancelled during
/// its `BEGIN`. The next user of the connection would write into it, and nobody would commit that.
pub(crate) async fn begin(pool: &PgPool) -> Result<Transaction<'static, Postgres>> {
    let pool = pool.clone();
    let started = tokio::spawn(async move { pool.begin().await }).await;
    started.map_err(|_| Error::Unavailable("the catalog database is unavailable".into()))?.map_err(db)
}

pub struct PgJournal {
    pool: PgPool,
    epoch: i64,
}

pub struct Opened {
    pub state: State,
    pub pool: PgPool,
    /// Identity of the data directory this catalog belongs to, once it has one.
    pub store_id: Option<String>,
}

/// Connects, migrates and loads the catalog. `schema` selects a namespace; tests use their own.
pub async fn load(url: &str, schema: Option<&str>, migrate: bool) -> Result<Opened> {
    let pool = connect(url, schema, migrate).await?;
    let store_id = sqlx::query_scalar("SELECT store_id FROM trk_instance").fetch_one(&pool).await.map_err(db)?;
    let state = read_state(&mut *pool.acquire().await.map_err(db)?).await?;
    Ok(Opened { state, pool, store_id })
}

fn is_loopback_host(host: &str) -> bool {
    let trimmed = host.trim().trim_start_matches('[').trim_end_matches(']');
    trimmed.is_empty()
        || trimmed.starts_with('/')
        || trimmed.eq_ignore_ascii_case("localhost")
        || trimmed == "127.0.0.1"
        || trimmed == "::1"
}

fn has_explicit_sslmode(url: &str) -> bool {
    if let Some((_, query)) = url.split_once('?') {
        let query = query.split('#').next().unwrap_or(query);
        if query.split('&').any(|pair| pair.split_once('=').is_some_and(|(k, _)| k.eq_ignore_ascii_case("sslmode"))) {
            return true;
        }
    }
    url.split_whitespace().any(|tok| tok.split_once('=').is_some_and(|(k, _)| k.eq_ignore_ascii_case("sslmode")))
}

/// Parses a PostgreSQL connection URL and enforces verified TLS (`sslmode=verify-full`) by default
/// for non-loopback hosts unless the caller explicitly specified `sslmode=...`.
pub(crate) fn connect_options(url: &str, schema: Option<&str>) -> Result<PgConnectOptions> {
    let mut options = PgConnectOptions::from_str(url)
        .map_err(|_| Error::invalid("the database URL is not a valid postgres:// URL"))?;
    let host = options.get_host().to_owned();
    if !is_loopback_host(&host) {
        if !has_explicit_sslmode(url) {
            options = options.ssl_mode(PgSslMode::VerifyFull);
        } else if matches!(options.get_ssl_mode(), PgSslMode::Disable | PgSslMode::Allow | PgSslMode::Prefer) {
            tracing::warn!(
                host = %host,
                sslmode = ?options.get_ssl_mode(),
                "connecting to non-loopback PostgreSQL without verified TLS; use sslmode=verify-full for remote hosts"
            );
        }
    }
    if let Some(schema) = schema {
        trk_core::check_slug("schema", schema)?;
        options = options.options([("search_path", schema)]);
    }
    Ok(options)
}

pub(crate) async fn connect(url: &str, schema: Option<&str>, migrate: bool) -> Result<PgPool> {
    let options = connect_options(url, schema)?;
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(options)
        .await
        .map_err(|e| {
            tracing::error!("postgres: {e}");
            Error::Unavailable("cannot reach Postgres; start it with `docker compose up -d postgres`".into())
        })?;
    if migrate {
        let mut tx = begin(&pool).await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(MIGRATION_LOCK).execute(&mut *tx).await.map_err(db)?;
        if let Some(schema) = schema {
            let create = format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\"");
            sqlx::query(&create).execute(&mut *tx).await.map_err(db)?;
        }
        for table in [
            "CREATE TABLE IF NOT EXISTS trk_schema_migrations (version INTEGER PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "CREATE TABLE IF NOT EXISTS trk_instance (id INTEGER PRIMARY KEY, epoch BIGINT NOT NULL, store_id TEXT)",
            "INSERT INTO trk_instance VALUES (1, 0, NULL) ON CONFLICT DO NOTHING",
        ] {
            sqlx::query(table).execute(&mut *tx).await.map_err(db)?;
        }
        let have: Option<i32> = sqlx::query_scalar("SELECT max(version) FROM trk_schema_migrations")
            .fetch_one(&mut *tx)
            .await
            .map_err(db)?;
        let newest = MIGRATIONS.last().map_or(0, |m| m.0);
        if have.unwrap_or(0) > newest {
            return Err(Error::Unsupported("the catalog was written by a newer trk".into()));
        }
        for (version, sql) in MIGRATIONS {
            if version <= have.unwrap_or(0) {
                continue;
            }
            sqlx::Executor::execute(&mut *tx, sqlx::raw_sql(sql)).await.map_err(db)?;
            sqlx::query("INSERT INTO trk_schema_migrations (version) VALUES ($1)")
                .bind(version)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
        tx.commit().await.map_err(db)?;
    }
    Ok(pool)
}

impl PgJournal {
    /// Takes over the catalog: any older instance is fenced off from here on.
    pub async fn take_over(pool: PgPool, store_id: &str) -> Result<Self> {
        let epoch = sqlx::query_scalar("UPDATE trk_instance SET epoch = epoch + 1, store_id = $1 RETURNING epoch")
            .bind(store_id)
            .fetch_one(&pool)
            .await
            .map_err(db)?;
        Ok(Self { pool, epoch })
    }
}

#[async_trait]
impl Journal for PgJournal {
    async fn commit(&self, _: Option<Turn>, ops: Arc<Vec<Op>>) -> Result<()> {
        let mut tx = begin(&self.pool).await?;
        let current: i64 =
            sqlx::query_scalar("SELECT epoch FROM trk_instance FOR SHARE").fetch_one(&mut *tx).await.map_err(db)?;
        if current != self.epoch {
            return Err(Error::Unavailable("another trk instance took over this catalog".into()));
        }
        write_ops(&mut tx, &ops).await?;
        tx.commit().await.map_err(db)
    }

    async fn now_ms(&self) -> Result<i64> {
        sqlx::query_scalar("SELECT (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT")
            .fetch_one(&self.pool)
            .await
            .map_err(db)
    }

    async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1").execute(&self.pool).await.map(drop).map_err(db)
    }
}

// ----------------------------------------------------------------------------------------- write

/// Keeps the last op per key, since one `INSERT ... ON CONFLICT` may not touch a row twice.
fn latest<'a, T, K: Hash + Eq>(items: impl Iterator<Item = &'a T>, key: impl Fn(&T) -> K) -> Vec<&'a T> {
    let mut out: Vec<Option<&T>> = vec![];
    let mut at: HashMap<K, usize> = HashMap::new();
    for item in items {
        if let Some(old) = at.insert(key(item), out.len()) {
            out[old] = None;
        }
        out.push(Some(item));
    }
    out.into_iter().flatten().collect()
}

/// Writes a list of columns as one statement: `$1..$n` are arrays, one per column.
macro_rules! upsert {
    ($tx:expr, $rows:expr, $table:literal, $conflict:literal, { $($col:literal: $ty:literal => $value:expr),* $(,)? }) => {{
        let rows = $rows;
        if !rows.is_empty() {
            let columns: &[(&str, &str)] = &[$(($col, $ty)),*];
            let mut query = sqlx::query(statement($table, $conflict, columns));
            $( query = query.bind(rows.iter().map($value).collect::<Vec<_>>()); )*
            query.execute(&mut *$tx).await.map_err(db)?;
        }
    }};
}

/// Statement text is built once per table and kept, which also lets sqlx reuse the prepared plan.
fn statement(table: &'static str, conflict: &'static str, columns: &[(&str, &str)]) -> &'static str {
    static CACHE: parking_lot::Mutex<BTreeMap<&'static str, &'static str>> = parking_lot::Mutex::new(BTreeMap::new());
    CACHE.lock().entry(table).or_insert_with(|| {
        let keys: Vec<&str> = conflict.split(',').map(str::trim).collect();
        let list = |f: &dyn Fn(usize, &(&str, &str)) -> String| {
            columns.iter().enumerate().map(|(i, c)| f(i, c)).collect::<Vec<_>>().join(", ")
        };
        let names = list(&|_, (n, _)| (*n).to_owned());
        // JSON travels as text, which Postgres parses once on the way in.
        let arrays = list(&|i, (_, ty)| format!("${}::{}[]", i + 1, if *ty == "jsonb" { "text" } else { ty }));
        let values = list(&|_, (n, ty)| if *ty == "jsonb" { format!("{n}::jsonb") } else { (*n).to_owned() });
        let updates: Vec<String> =
            columns.iter().filter(|(n, _)| !keys.contains(n)).map(|(n, _)| format!("{n} = EXCLUDED.{n}")).collect();
        let sql = format!(
            "INSERT INTO {table} ({names}) SELECT {values} FROM unnest({arrays}) AS t({names}) \
             ON CONFLICT ({conflict}) DO UPDATE SET {}",
            updates.join(", ")
        );
        Box::leak(sql.into_boxed_str())
    })
}

fn json<T: Serialize>(v: &T) -> String {
    serde_json::to_string(v).unwrap_or_else(|_| "null".into())
}

macro_rules! pick {
    ($ops:expr, $variant:ident) => {
        $ops.iter().filter_map(|op| if let Op::$variant(v) = op { Some(v) } else { None })
    };
}

/// Everything that refers to a run, before the run itself. `$1` is the list of runs.
const PURGE: &[&str] = &[
    "DELETE FROM trk_artifact_edges WHERE run_id = ANY($1)",
    "UPDATE trk_artifact_versions SET producer_run_id = NULL WHERE producer_run_id = ANY($1)",
    "DELETE FROM trk_receipts WHERE attempt_id IN (SELECT attempt_id FROM trk_attempts WHERE run_id = ANY($1))",
    "DELETE FROM trk_receipt_marks WHERE run_id = ANY($1)",
    "DELETE FROM trk_run_leases WHERE run_id = ANY($1)",
    "DELETE FROM trk_wal WHERE run_id = ANY($1)",
    "DELETE FROM trk_live WHERE run_id = ANY($1)",
    "DELETE FROM trk_console_chunks WHERE run_id = ANY($1)",
    "DELETE FROM trk_tables WHERE run_id = ANY($1)",
    "DELETE FROM trk_lineage_refs WHERE parent_run_id = ANY($1) OR child_run_id = ANY($1)",
    "DELETE FROM trk_parts WHERE run_id = ANY($1)",
    "DELETE FROM trk_events WHERE run_id = ANY($1)",
    "DELETE FROM trk_schemas WHERE run_id = ANY($1)",
    "DELETE FROM trk_heads WHERE run_id = ANY($1)",
    "DELETE FROM trk_writers WHERE run_id = ANY($1)",
    "DELETE FROM trk_attempts WHERE run_id = ANY($1)",
    "UPDATE trk_runs SET history_parent_id = NULL WHERE history_parent_id = ANY($1)",
    "DELETE FROM trk_runs WHERE run_id = ANY($1)",
];

pub(crate) async fn write_ops(tx: &mut PgConnection, ops: &[Op]) -> Result<()> {
    for op in ops {
        if let Op::Purge { runs } = op {
            let runs: Vec<i64> = runs.iter().map(|r| r.0).collect();
            for sql in PURGE {
                sqlx::query(sql).bind(&runs).execute(&mut *tx).await.map_err(db)?;
            }
        }
    }
    upsert!(tx, latest(pick!(ops, Project), |p| p.id), "trk_projects", "project_id", {
        "project_id": "bigint" => |p| p.id.0,
        "org_id": "text" => |p| p.org.as_str(),
        "slug": "text" => |p| p.slug.as_str(),
        "created_at": "bigint" => |p| p.created_at,
        "external_name": "text" => |p| p.external_name.as_deref(),
    });
    let runs: Vec<&RunRecordV4> =
        ops.iter().filter_map(|op| if let Op::Run(r) = op { Some(&**r) } else { None }).collect();
    upsert!(tx, latest(runs.into_iter(), |r| r.id), "trk_runs", "run_id", {
        "run_id": "bigint" => |r| r.id.0,
        "project_id": "bigint" => |r| r.project.0,
        "name": "text" => |r| r.name.as_str(),
        "external_name": "text" => |r| r.external_name.as_deref(),
        "display_name": "text" => |r| r.display_name.as_deref(),
        "group_name": "text" => |r| r.group.as_deref(),
        "tags": "jsonb" => |r| json(&r.tags),
        "notes": "text" => |r| r.notes.as_deref(),
        "state": "text" => |r| r.state.as_str(),
        "version": "bigint" => |r| r.version,
        "config": "jsonb" => |r| json(&r.config),
        "git_sha": "text" => |r| r.git_sha.as_deref(),
        "git_dirty": "boolean" => |r| r.git_dirty,
        "command": "text" => |r| r.command.as_deref(),
        "host_meta": "jsonb" => |r| json(&r.host_meta),
        "history_parent_id": "bigint" => |r| r.history_parent.map(|h| h.parent_run.0),
        "fork_step": "bigint" => |r| r.history_parent.map(|h| h.fork_step),
        "fork_pinned_snapshot": "bigint" => |r| r.history_parent.map(|h| h.pinned_snapshot),
        "checkpoint_inputs": "jsonb" => |r| json(&r.checkpoint_inputs),
        "summary": "jsonb" => |r| json(&r.summary),
        "last_step": "bigint" => |r| r.last_step,
        "spike_count": "integer" => |r| r.spike_count,
        "nan_count": "integer" => |r| r.nan_count,
        "created_at": "bigint" => |r| r.created_at,
        "updated_at": "bigint" => |r| r.updated_at,
        "last_visible_ms": "bigint" => |r| r.last_visible_ms,
        "finished_at": "bigint" => |r| r.finished_at,
        "deleted_at": "bigint" => |r| r.deleted_at,
        "stop_requested": "boolean" => |r| r.stop_requested,
    });
    upsert!(tx, latest(pick!(ops, Attempt), |a| a.id), "trk_attempts", "attempt_id", {
        "attempt_id": "integer" => |a| a.id.0,
        "run_id": "bigint" => |a| a.run.0,
        "number": "integer" => |a| a.number,
        "client_token": "text" => |a| a.client_token.as_deref(),
        "resume_step": "bigint" => |a| a.resume_step,
        "created_rev": "bigint" => |a| a.created_rev,
        "started_at": "bigint" => |a| a.started_at,
        "ended_at": "bigint" => |a| a.ended_at,
        "exit_reason": "text" => |a| a.exit_reason.as_deref(),
        "checkpoint_inputs": "jsonb" => |a| json(&a.checkpoint_inputs),
        "deleted": "boolean" => |a| a.deleted,
    });
    upsert!(tx, latest(pick!(ops, Writer), |w| w.id), "trk_writers", "writer_id", {
        "writer_id": "integer" => |w| w.id.0,
        "run_id": "bigint" => |w| w.run.0,
        "logical_slot": "bigint" => |w| w.logical_slot as i64,
        "label": "text" => |w| w.spec.label.as_str(),
        "cluster": "text" => |w| w.spec.cluster.as_deref(),
        "node": "text" => |w| w.spec.node.as_deref(),
        "rank": "integer" => |w| w.spec.rank,
        "local_rank": "integer" => |w| w.spec.local_rank,
        "gpu": "integer" => |w| w.spec.gpu,
        "role": "text" => |w| w.spec.role.as_str(),
        "last_heartbeat_at": "bigint" => |w| w.last_heartbeat_at,
        "step_finalized": "bigint" => |w| w.step_finalized,
    });
    upsert!(tx, latest(pick!(ops, Metric), |m| m.id), "trk_metrics", "metric_id", {
        "metric_id": "integer" => |m| m.id.0,
        "project_id": "bigint" => |m| m.project.0,
        "name": "text" => |m| m.spec.name.as_str(),
        "spec": "jsonb" => |m| json(&m.spec),
    });
    let schemas: Vec<_> = ops
        .iter()
        .filter_map(|op| if let Op::Schema { run, id, spec } = op { Some((*run, *id, spec)) } else { None })
        .collect();
    upsert!(tx, latest(schemas.iter(), |s| (s.0, s.1)), "trk_schemas", "run_id, schema_id", {
        "run_id": "bigint" => |s| s.0.0,
        "schema_id": "integer" => |s| s.1 as i32,
        "spec": "jsonb" => |s| json(s.2),
    });
    let events: Vec<_> = ops
        .iter()
        .filter_map(|op| if let Op::Event { run, event } = op { Some((*run, event)) } else { None })
        .collect();
    upsert!(tx, latest(events.iter(), |e| e.1.id), "trk_events", "event_id", {
        "event_id": "bigint" => |e| e.1.id,
        "run_id": "bigint" => |e| e.0.0,
        "attempt_id": "integer" => |e| e.1.attempt.map(|a| a.0),
        "time_ms": "bigint" => |e| e.1.time_ms,
        "step": "bigint" => |e| e.1.step,
        "kind": "text" => |e| e.1.kind.as_str(),
        "detail": "jsonb" => |e| json(&e.1.detail),
    });
    upsert!(tx, latest(pick!(ops, LineageRef), |r| (r.parent, r.child)), "trk_lineage_refs", "parent_run_id, child_run_id", {
        "parent_run_id": "bigint" => |r| r.parent.0,
        "child_run_id": "bigint" => |r| r.child.0,
        "pinned_snapshot": "bigint" => |r| r.pinned_snapshot,
    });
    upsert!(tx, latest(pick!(ops, Part), |p| p.path.clone()), "trk_parts", "path", {
        "path": "text" => |p| p.path.as_str(),
        "run_id": "bigint" => |p| p.run.0,
        "attempt_id": "integer" => |p| p.attempt.0,
        "kind": "text" => |p| if p.is_scalars() { "scalars" } else { "fixed_counts" },
        "level": "smallint" => |p| p.level,
        "format": "text" => |p| p.format.as_str(),
        "schema_version": "smallint" => |p| p.schema_version,
        "bytes": "bigint" => |p| p.bytes,
        "sidecar": "text" => |p| p.sidecar.as_deref(),
        "sidecar_bytes": "bigint" => |p| p.sidecar_bytes,
        "crc32c": "bigint" => |p| i64::from(p.crc32c),
        "row_count": "bigint" => |p| p.rows,
        "rev_lo": "bigint" => |p| p.rev_lo,
        "rev_hi": "bigint" => |p| p.rev_hi,
        "step_lo": "bigint" => |p| p.steps.map(|s| s[0]),
        "step_hi": "bigint" => |p| p.steps.map(|s| s[1]),
        "single": "boolean" => |p| p.single,
        "created_at": "bigint" => |p| p.created_at,
        "retired_at": "bigint" => |p| p.retired_at,
    });
    let heads: Vec<_> =
        ops.iter().filter_map(|op| if let Op::Head { run, head } = op { Some((*run, *head)) } else { None }).collect();
    upsert!(tx, latest(heads.iter(), |h| h.0), "trk_heads", "run_id", {
        "run_id": "bigint" => |h| h.0.0,
        "head": "bigint" => |h| h.1.head,
        "covered_rev": "bigint" => |h| h.1.covered_rev,
        "snapshot_floor": "bigint" => |h| h.1.snapshot_floor,
        "recount": "boolean" => |h| h.1.recount,
    });
    // Batch all receipt upserts and trims across every writer into 2 queries instead of 2*N.
    let flat_receipts: Vec<(i32, i32, i64, i64, &[u8])> = pick!(ops, Receipts)
        .flat_map(|b| b.entries.iter().map(move |e| (b.attempt.0, b.writer.0, e.seq, e.snapshot, &e.digest[..])))
        .collect();
    upsert!(tx, latest(flat_receipts.iter(), |r| (r.0, r.1, r.2)), "trk_receipts", "attempt_id, writer_id, seq", {
        "attempt_id": "integer" => |r| r.0,
        "writer_id": "integer" => |r| r.1,
        "seq": "bigint" => |r| r.2,
        "snapshot": "bigint" => |r| r.3,
        "digest": "bytea" => |r| r.4,
    });
    let trims: Vec<&ReceiptBlock> = latest(pick!(ops, Receipts), |b| (b.attempt, b.writer))
        .into_iter()
        .filter(|b| b.min_retained_seq > 0)
        .collect();
    if !trims.is_empty() {
        let attempts: Vec<i32> = trims.iter().map(|b| b.attempt.0).collect();
        let writers: Vec<i32> = trims.iter().map(|b| b.writer.0).collect();
        let mins: Vec<i64> = trims.iter().map(|b| b.min_retained_seq).collect();
        sqlx::query(
            "DELETE FROM trk_receipts r \
             USING unnest($1::integer[], $2::integer[], $3::bigint[]) AS m(attempt_id, writer_id, min_seq) \
             WHERE r.attempt_id = m.attempt_id AND r.writer_id = m.writer_id AND r.seq < m.min_seq",
        )
        .bind(attempts)
        .bind(writers)
        .bind(mins)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    }
    upsert!(tx, latest(pick!(ops, Receipts), |b| (b.attempt, b.writer)), "trk_receipt_marks", "attempt_id, writer_id", {
        "attempt_id": "integer" => |b| b.attempt.0,
        "writer_id": "integer" => |b| b.writer.0,
        "run_id": "bigint" => |b| b.run.0,
        "min_retained_seq": "bigint" => |b| b.min_retained_seq,
    });
    upsert!(tx, latest(pick!(ops, Lease), |l| l.run), "trk_run_leases", "run_id", {
        "run_id": "bigint" => |l| l.run.0,
        "owner_id": "text" => |l| l.owner.as_str(),
        "lease_epoch": "bigint" => |l| l.epoch,
        "expires_at_ms": "bigint" => |l| l.until_ms,
    });
    upsert!(tx, latest(pick!(ops, Table), |t| t.path.clone()), "trk_tables", "path", {
        "path": "text" => |t| t.path.as_str(),
        "run_id": "bigint" => |t| t.run.0,
        "kind": "text" => |t| t.kind.as_str(),
        "name": "text" => |t| t.name.as_deref(),
        "step": "bigint" => |t| t.step,
        "row_count": "bigint" => |t| t.rows,
        "bytes": "bigint" => |t| t.bytes,
        "facts": "jsonb" => |t| json(&t.facts),
        "created_at": "bigint" => |t| t.created_at,
        "retired_at": "bigint" => |t| t.retired_at,
    });
    for c in latest(pick!(ops, ConsoleChunk), |c| (c.run, c.attempt, c.writer, c.stream, c.chunk_seq)) {
        // Console chunks are immutable once written; DO NOTHING prevents concurrent cluster overwrites.
        sqlx::query(
            "INSERT INTO trk_console_chunks \
             (run_id, attempt_id, writer_id, writer_label, stream, chunk_seq, ingest_seq, base_line, \
              path, line_count, bytes, time_ms, blake3, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) \
             ON CONFLICT (run_id, attempt_id, writer_id, stream, chunk_seq) DO NOTHING",
        )
        .bind(c.run.0)
        .bind(c.attempt.0)
        .bind(c.writer.0)
        .bind(c.writer_label.as_str())
        .bind(c.stream.as_str())
        .bind(c.chunk_seq)
        .bind(c.ingest_seq)
        .bind(c.base_line)
        .bind(c.path.as_str())
        .bind(c.lines)
        .bind(c.bytes)
        .bind(c.time_ms)
        .bind(c.blake3.as_str())
        .bind(c.created_at)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    }
    upsert!(tx, latest(pick!(ops, Blob), |b| (b.org.clone(), b.blake3.clone())), "trk_blobs", "org_id, blake3", {
        "org_id": "text" => |b| b.org.as_str(),
        "blake3": "text" => |b| b.blake3.as_str(),
        "size": "bigint" => |b| b.size as i64,
        "content_type": "text" => |b| b.content_type.as_deref(),
        "created_at": "bigint" => |b| b.created_at,
        "pending_until_ms": "bigint" => |b| b.pending_until_ms,
    });
    upsert!(tx, latest(pick!(ops, Artifact), |a| a.id), "trk_artifacts", "artifact_id", {
        "artifact_id": "bigint" => |a| a.id.0,
        "project_id": "bigint" => |a| a.project.0,
        "name": "text" => |a| a.name.as_str(),
        "kind": "text" => |a| a.kind.as_str(),
        "description": "text" => |a| a.description.as_deref(),
        "created_at": "bigint" => |a| a.created_at,
        "updated_at": "bigint" => |a| a.updated_at,
    });
    upsert!(tx, latest(pick!(ops, ArtifactVersion), |v| v.id), "trk_artifact_versions", "version_id", {
        "version_id": "bigint" => |v| v.id.0,
        "artifact_id": "bigint" => |v| v.artifact.0,
        "project_id": "bigint" => |v| v.project.0,
        "version_num": "integer" => |v| v.version_num,
        "digest_blake3": "text" => |v| v.digest_blake3.as_str(),
        "manifest_blob": "text" => |v| v.manifest_blob.as_deref(),
        "files": "jsonb" => |v| json(&v.files),
        "producer_run_id": "bigint" => |v| v.producer_run.map(|r| r.0),
        "producer_step": "bigint" => |v| v.producer_step,
        "metadata": "jsonb" => |v| json(&v.metadata),
        "description": "text" => |v| v.description.as_deref(),
        "state": "text" => |v| v.state.as_str(),
        "created_at": "bigint" => |v| v.created_at,
    });
    upsert!(tx, latest(pick!(ops, ArtifactAlias), |a| (a.artifact, a.alias.clone())), "trk_artifact_aliases", "artifact_id, alias", {
        "artifact_id": "bigint" => |a| a.artifact.0,
        "alias": "text" => |a| a.alias.as_str(),
        "version_num": "integer" => |a| a.version_num,
        "updated_at": "bigint" => |a| a.updated_at,
    });
    for op in ops {
        if let Op::ArtifactAliasRemove { artifact, alias } = op {
            sqlx::query("DELETE FROM trk_artifact_aliases WHERE artifact_id = $1 AND alias = $2")
                .bind(artifact.0)
                .bind(alias)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
    }
    upsert!(tx, latest(pick!(ops, ArtifactEdge), |e| (e.run, e.version, e.direction)), "trk_artifact_edges", "run_id, version_id, direction", {
        "run_id": "bigint" => |e| e.run.0,
        "version_id": "bigint" => |e| e.version.0,
        "direction": "text" => |e| e.direction.as_str(),
        "created_at": "bigint" => |e| e.created_at,
    });
    upsert!(tx, latest(pick!(ops, Sweep), |sw| sw.id), "trk_sweeps", "sweep_id", {
        "sweep_id": "bigint" => |sw| sw.id,
        "project_id": "bigint" => |sw| sw.project.0,
        "name": "text" => |sw| sw.name.as_str(),
        "state": "text" => |sw| sw.state.as_str(),
        "config": "jsonb" => |sw| json(&sw.config),
        "description": "text" => |sw| sw.description.as_deref(),
        "run_count": "bigint" => |sw| sw.run_count,
        "created_at": "bigint" => |sw| sw.created_at,
        "updated_at": "bigint" => |sw| sw.updated_at,
    });
    upsert!(tx, latest(pick!(ops, User), |u| u.id), "trk_users", "user_id", {
        "user_id": "bigint" => |u| u.id.0,
        "email": "text" => |u| u.email.as_str(),
        "name": "text" => |u| u.name.as_deref(),
        "picture": "text" => |u| u.picture.as_deref(),
        "provider": "text" => |u| u.provider.as_str(),
        "provider_sub": "text" => |u| u.provider_sub.as_deref(),
        "role": "text" => |u| u.role.as_str(),
        "disabled": "bool" => |u| u.disabled,
        "created_at": "bigint" => |u| u.created_at,
        "updated_at": "bigint" => |u| u.updated_at,
        "last_login_at": "bigint" => |u| u.last_login_at,
    });
    let mut final_members: BTreeMap<(&str, UserId), Option<&ProjectMembership>> = BTreeMap::new();
    for op in ops {
        match op {
            Op::ProjectMember(m) => {
                final_members.insert((m.project.as_str(), m.user_id), Some(m));
            }
            Op::ProjectMemberRemove { project, user_id } => {
                final_members.insert((project.as_str(), *user_id), None);
            }
            _ => {}
        }
    }
    let upsert_members: Vec<&ProjectMembership> = final_members.values().filter_map(|v| *v).collect();
    upsert!(tx, upsert_members, "trk_project_members", "project, user_id", {
        "project": "text" => |m| m.project.as_str(),
        "user_id": "bigint" => |m| m.user_id.0,
        "role": "text" => |m| m.role.as_str(),
        "updated_at": "bigint" => |m| m.updated_at,
    });
    for ((project, user_id), state) in final_members {
        if state.is_none() {
            sqlx::query("DELETE FROM trk_project_members WHERE project = $1 AND user_id = $2")
                .bind(project)
                .bind(user_id.0)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
    }
    upsert!(tx, latest(pick!(ops, ApiKey), |k| k.id), "trk_api_keys", "api_key_id", {
        "api_key_id": "bigint" => |k| k.id.0,
        "user_id": "bigint" => |k| k.user_id.0,
        "name": "text" => |k| k.name.as_str(),
        "prefix": "text" => |k| k.prefix.as_str(),
        "key_hash": "text" => |k| k.key_hash.as_str(),
        "role": "text" => |k| k.role.as_str(),
        "projects": "jsonb" => |k| json(&k.projects),
        "created_at": "bigint" => |k| k.created_at,
        "expires_at": "bigint" => |k| k.expires_at,
        "last_used_at": "bigint" => |k| k.last_used_at,
        "revoked_at": "bigint" => |k| k.revoked_at,
    });
    upsert!(tx, latest(pick!(ops, Session), |sess| sess.id.clone()), "trk_sessions", "session_id", {
        "session_id": "text" => |sess| sess.id.as_str(),
        "user_id": "bigint" => |sess| sess.user_id.0,
        "token_hash": "text" => |sess| sess.token_hash.as_str(),
        "created_at": "bigint" => |sess| sess.created_at,
        "expires_at": "bigint" => |sess| sess.expires_at,
        "last_seen_at": "bigint" => |sess| sess.last_seen_at,
        "revoked_at": "bigint" => |sess| sess.revoked_at,
    });
    for op in ops {
        if let Op::SessionPrune { before_ms } = op {
            sqlx::query(
                "DELETE FROM trk_sessions WHERE expires_at <= $1 OR (revoked_at IS NOT NULL AND revoked_at <= $1)",
            )
            .bind(before_ms)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        }
    }
    for op in ops {
        if let Op::Sample { runs, ours } = op {
            let runs: Vec<i64> = runs.iter().map(|r| r.0).collect();
            let sql = "UPDATE trk_runs SET sample = $2 WHERE run_id = ANY($1)";
            sqlx::query(sql).bind(runs).bind(ours).execute(&mut *tx).await.map_err(db)?;
        }
    }
    if let Some(next) = pick!(ops, Next).next_back() {
        sqlx::query("UPDATE trk_instance SET next_ids = $1::jsonb")
            .bind(json(next))
            .execute(&mut *tx)
            .await
            .map_err(db)?;
    }
    Ok(())
}

// ------------------------------------------------------------------------------------------ read

pub(crate) fn col<'r, T: sqlx::Decode<'r, sqlx::Postgres> + sqlx::Type<sqlx::Postgres>>(
    r: &'r PgRow,
    name: &str,
) -> Result<T> {
    r.try_get(name).map_err(db)
}
fn doc<T: DeserializeOwned + Send + Unpin + 'static>(r: &PgRow, name: &str) -> Result<T> {
    col::<Jsonb<T>>(r, name).map(|j| j.0)
}

async fn each(conn: &mut PgConnection, sql: &str, mut f: impl FnMut(&PgRow) -> Result<()>) -> Result<()> {
    let rows = sqlx::query(sql).fetch_all(conn).await.map_err(db)?;
    rows.iter().try_for_each(&mut f)
}

pub(crate) async fn read_state(conn: &mut PgConnection) -> Result<State> {
    let mut s = State::default();
    each(conn, "SELECT * FROM trk_projects ORDER BY project_id", |r| {
        s.apply(Op::Project(ProjectRecord {
            id: ProjectId(col(r, "project_id")?),
            org: col(r, "org_id")?,
            slug: col(r, "slug")?,
            created_at: col(r, "created_at")?,
            external_name: r.try_get("external_name").unwrap_or_default(),
        }));
        Ok(())
    })
    .await?;
    each(conn, "SELECT * FROM trk_metrics ORDER BY metric_id", |r| {
        s.apply(Op::Metric(MetricDef {
            id: MetricId(col(r, "metric_id")?),
            project: ProjectId(col(r, "project_id")?),
            spec: doc(r, "spec")?,
        }));
        Ok(())
    })
    .await?;
    let mut samples = vec![];
    each(conn, "SELECT * FROM trk_runs ORDER BY run_id", |r| {
        // Missing if this only inspects a catalog that an older version wrote.
        if r.try_get("sample").unwrap_or(false) {
            samples.push(RunId(col(r, "run_id")?));
        }
        let state: String = col(r, "state")?;
        let parent = (
            col::<Option<i64>>(r, "history_parent_id")?,
            col::<Option<i64>>(r, "fork_step")?,
            col::<Option<i64>>(r, "fork_pinned_snapshot")?,
        );
        let history_parent = match parent {
            (Some(p), Some(fork_step), Some(pinned_snapshot)) => {
                Some(HistoryParent { parent_run: RunId(p), fork_step, pinned_snapshot })
            }
            _ => None,
        };
        s.apply(Op::Run(Box::new(RunRecordV4 {
            id: RunId(col(r, "run_id")?),
            project: ProjectId(col(r, "project_id")?),
            name: col(r, "name")?,
            external_name: r.try_get("external_name").unwrap_or_default(),
            display_name: col(r, "display_name")?,
            group: col(r, "group_name")?,
            tags: doc(r, "tags")?,
            notes: col(r, "notes")?,
            state: RunState::parse(&state).ok_or_else(|| Error::Corrupt(format!("run state '{state}'")))?,
            version: col(r, "version")?,
            config: doc(r, "config")?,
            git_sha: col(r, "git_sha")?,
            git_dirty: col(r, "git_dirty")?,
            command: col(r, "command")?,
            host_meta: doc(r, "host_meta")?,
            history_parent,
            checkpoint_inputs: doc(r, "checkpoint_inputs")?,
            summary: doc(r, "summary")?,
            last_step: col(r, "last_step")?,
            spike_count: col(r, "spike_count")?,
            nan_count: col(r, "nan_count")?,
            created_at: col(r, "created_at")?,
            updated_at: col(r, "updated_at")?,
            last_visible_ms: col(r, "last_visible_ms")?,
            finished_at: col(r, "finished_at")?,
            deleted_at: col(r, "deleted_at")?,
            stop_requested: r.try_get("stop_requested").unwrap_or(false),
        })));
        Ok(())
    })
    .await?;
    s.apply(Op::Sample { runs: samples, ours: true });
    each(conn, "SELECT * FROM trk_heads", |r| {
        let head = RunHead {
            head: col(r, "head")?,
            covered_rev: col(r, "covered_rev")?,
            snapshot_floor: col(r, "snapshot_floor")?,
            // Opening a catalog for reading does not upgrade it.
            recount: r.try_get("recount").unwrap_or_default(),
        };
        s.apply(Op::Head { run: RunId(col(r, "run_id")?), head });
        Ok(())
    })
    .await?;
    each(conn, "SELECT * FROM trk_attempts ORDER BY attempt_id", |r| {
        s.apply(Op::Attempt(AttemptRecord {
            id: GlobalAttemptId(col(r, "attempt_id")?),
            run: RunId(col(r, "run_id")?),
            number: col(r, "number")?,
            client_token: col(r, "client_token")?,
            resume_step: col(r, "resume_step")?,
            created_rev: col(r, "created_rev")?,
            started_at: col(r, "started_at")?,
            ended_at: col(r, "ended_at")?,
            exit_reason: col(r, "exit_reason")?,
            checkpoint_inputs: doc(r, "checkpoint_inputs")?,
            deleted: col(r, "deleted")?,
        }));
        Ok(())
    })
    .await?;
    each(conn, "SELECT * FROM trk_writers ORDER BY writer_id", |r| {
        s.apply(Op::Writer(WriterRecord {
            id: WriterId(col(r, "writer_id")?),
            run: RunId(col(r, "run_id")?),
            logical_slot: col::<i64>(r, "logical_slot")? as u64,
            spec: WriterSpec {
                label: col(r, "label")?,
                cluster: col(r, "cluster")?,
                node: col(r, "node")?,
                rank: col(r, "rank")?,
                local_rank: col(r, "local_rank")?,
                gpu: col(r, "gpu")?,
                role: WriterRole::parse(col(r, "role")?),
            },
            last_heartbeat_at: col(r, "last_heartbeat_at")?,
            step_finalized: col(r, "step_finalized")?,
        }));
        Ok(())
    })
    .await?;
    each(conn, "SELECT * FROM trk_schemas ORDER BY run_id, schema_id", |r| {
        s.apply(Op::Schema {
            run: RunId(col(r, "run_id")?),
            id: col::<i32>(r, "schema_id")? as u32,
            spec: doc(r, "spec")?,
        });
        Ok(())
    })
    .await?;
    each(conn, "SELECT * FROM trk_events ORDER BY event_id", |r| {
        let event = Event {
            id: col(r, "event_id")?,
            attempt: col::<Option<i32>>(r, "attempt_id")?.map(GlobalAttemptId),
            time_ms: col(r, "time_ms")?,
            step: col(r, "step")?,
            kind: col(r, "kind")?,
            detail: doc(r, "detail")?,
        };
        s.apply(Op::Event { run: RunId(col(r, "run_id")?), event });
        Ok(())
    })
    .await?;
    each(conn, "SELECT * FROM trk_lineage_refs", |r| {
        s.apply(Op::LineageRef(LineageRef {
            parent: RunId(col(r, "parent_run_id")?),
            child: RunId(col(r, "child_run_id")?),
            pinned_snapshot: col(r, "pinned_snapshot")?,
        }));
        Ok(())
    })
    .await?;
    each(conn, "SELECT * FROM trk_parts", |r| {
        let steps = col::<Option<i64>>(r, "step_lo")?.zip(col::<Option<i64>>(r, "step_hi")?);
        s.apply(Op::Part(SegmentPart {
            path: col(r, "path")?,
            run: RunId(col(r, "run_id")?),
            attempt: GlobalAttemptId(col(r, "attempt_id")?),
            kind: if col::<&str>(r, "kind")? == "scalars" { PartKind::Scalars } else { PartKind::FixedCounts },
            level: col(r, "level")?,
            format: col(r, "format")?,
            schema_version: col(r, "schema_version")?,
            bytes: col(r, "bytes")?,
            sidecar: col(r, "sidecar")?,
            sidecar_bytes: col(r, "sidecar_bytes")?,
            crc32c: col::<i64>(r, "crc32c")? as u32,
            rows: col(r, "row_count")?,
            rev_lo: col(r, "rev_lo")?,
            rev_hi: col(r, "rev_hi")?,
            steps: steps.map(|(a, b)| [a, b]),
            single: col(r, "single")?,
            created_at: col(r, "created_at")?,
            retired_at: col(r, "retired_at")?,
        }));
        Ok(())
    })
    .await?;
    let mut blocks: HashMap<(i32, i32), ReceiptBlock> = HashMap::new();
    each(conn, "SELECT * FROM trk_receipt_marks", |r| {
        let (attempt, writer) = (col(r, "attempt_id")?, col(r, "writer_id")?);
        let block = ReceiptBlock {
            run: RunId(col(r, "run_id")?),
            attempt: GlobalAttemptId(attempt),
            writer: WriterId(writer),
            min_retained_seq: col(r, "min_retained_seq")?,
            entries: vec![],
        };
        blocks.insert((attempt, writer), block);
        Ok(())
    })
    .await?;
    each(conn, "SELECT * FROM trk_receipts ORDER BY attempt_id, writer_id, seq", |r| {
        let digest: &[u8] = col(r, "digest")?;
        let entry = ReceiptEntry {
            seq: col(r, "seq")?,
            snapshot: col(r, "snapshot")?,
            digest: digest.try_into().map_err(|_| Error::Corrupt("receipt digest is not 32 bytes".into()))?,
        };
        if let Some(b) = blocks.get_mut(&(col(r, "attempt_id")?, col(r, "writer_id")?)) {
            b.entries.push(entry);
        }
        Ok(())
    })
    .await?;
    blocks.into_values().for_each(|b| s.apply(Op::Receipts(b)));
    each(conn, "SELECT * FROM trk_run_leases", |r| {
        s.apply(Op::Lease(Lease {
            run: RunId(col(r, "run_id")?),
            owner: col(r, "owner_id")?,
            epoch: col(r, "lease_epoch")?,
            until_ms: col(r, "expires_at_ms")?,
        }));
        Ok(())
    })
    .await?;
    each(conn, "SELECT * FROM trk_tables", |r| {
        let kind: &str = col(r, "kind")?;
        s.apply(Op::Table(TableFile {
            path: col(r, "path")?,
            run: RunId(col(r, "run_id")?),
            kind: TableKind::parse(kind).ok_or_else(|| Error::Corrupt(format!("table kind '{kind}'")))?,
            name: r.try_get("name").unwrap_or_default(),
            step: col(r, "step")?,
            rows: col(r, "row_count")?,
            bytes: col(r, "bytes")?,
            facts: doc(r, "facts")?,
            created_at: col(r, "created_at")?,
            retired_at: col(r, "retired_at")?,
        }));
        Ok(())
    })
    .await?;
    // Migration 7 table: absent only when opening a pre-v7 catalog read-only.
    let has_chunks: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables \
         WHERE table_schema = current_schema() AND table_name = 'trk_console_chunks')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?;
    if has_chunks {
        each(conn, "SELECT * FROM trk_console_chunks ORDER BY run_id, attempt_id, ingest_seq, chunk_seq", |r| {
            let stream_s: &str = col(r, "stream")?;
            s.apply(Op::ConsoleChunk(ConsoleChunkRecord {
                path: col(r, "path")?,
                run: RunId(col(r, "run_id")?),
                attempt: GlobalAttemptId(col(r, "attempt_id")?),
                writer: WriterId(col(r, "writer_id")?),
                writer_label: col(r, "writer_label")?,
                chunk_seq: col(r, "chunk_seq")?,
                ingest_seq: r.try_get("ingest_seq").unwrap_or(0),
                base_line: r.try_get("base_line").unwrap_or(0),
                stream: trk_core::console::ConsoleStream::parse(stream_s)?,
                lines: col(r, "line_count")?,
                bytes: col(r, "bytes")?,
                time_ms: col(r, "time_ms")?,
                blake3: col(r, "blake3")?,
                created_at: col(r, "created_at")?,
            }));
            Ok(())
        })
        .await?;
    }
    // Migration 6 tables: absent only when opening an older catalog read-only.
    let has_v6: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables \
         WHERE table_schema = current_schema() AND table_name = 'trk_artifacts')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?;
    if has_v6 {
        each(conn, "SELECT * FROM trk_blobs", |r| {
            s.apply(Op::Blob(BlobRecord {
                org: col(r, "org_id")?,
                blake3: col(r, "blake3")?,
                size: col::<i64>(r, "size")? as u64,
                content_type: col(r, "content_type")?,
                created_at: col(r, "created_at")?,
                pending_until_ms: col(r, "pending_until_ms")?,
            }));
            Ok(())
        })
        .await?;
        each(conn, "SELECT * FROM trk_artifacts ORDER BY artifact_id", |r| {
            s.apply(Op::Artifact(ArtifactRecord {
                id: ArtifactId(col(r, "artifact_id")?),
                project: ProjectId(col(r, "project_id")?),
                name: col(r, "name")?,
                kind: ArtifactKind::parse(col(r, "kind")?),
                description: col(r, "description")?,
                created_at: col(r, "created_at")?,
                updated_at: col(r, "updated_at")?,
            }));
            Ok(())
        })
        .await?;
        each(conn, "SELECT * FROM trk_artifact_versions ORDER BY version_id", |r| {
            s.apply(Op::ArtifactVersion(ArtifactVersionRecord {
                id: ArtifactVersionId(col(r, "version_id")?),
                artifact: ArtifactId(col(r, "artifact_id")?),
                project: ProjectId(col(r, "project_id")?),
                version_num: col(r, "version_num")?,
                digest_blake3: col(r, "digest_blake3")?,
                manifest_blob: col(r, "manifest_blob")?,
                files: doc(r, "files")?,
                producer_run: col::<Option<i64>>(r, "producer_run_id")?.map(RunId),
                producer_step: col(r, "producer_step")?,
                metadata: doc(r, "metadata")?,
                description: col(r, "description")?,
                state: col(r, "state")?,
                created_at: col(r, "created_at")?,
            }));
            Ok(())
        })
        .await?;
        each(conn, "SELECT * FROM trk_artifact_aliases", |r| {
            s.apply(Op::ArtifactAlias(ArtifactAlias {
                artifact: ArtifactId(col(r, "artifact_id")?),
                alias: col(r, "alias")?,
                version_num: col(r, "version_num")?,
                updated_at: col(r, "updated_at")?,
            }));
            Ok(())
        })
        .await?;
        each(conn, "SELECT * FROM trk_artifact_edges", |r| {
            let dir: &str = col(r, "direction")?;
            let direction = ArtifactEdgeDirection::parse(dir)
                .ok_or_else(|| Error::Corrupt(format!("artifact edge direction '{dir}'")))?;
            s.apply(Op::ArtifactEdge(ArtifactEdge {
                run: RunId(col(r, "run_id")?),
                version: ArtifactVersionId(col(r, "version_id")?),
                direction,
                created_at: col(r, "created_at")?,
            }));
            Ok(())
        })
        .await?;
        each(conn, "SELECT * FROM trk_sweeps ORDER BY sweep_id", |r| {
            s.apply(Op::Sweep(SweepRecord {
                id: col(r, "sweep_id")?,
                project: ProjectId(col(r, "project_id")?),
                name: col(r, "name")?,
                state: col(r, "state")?,
                config: doc(r, "config")?,
                description: col(r, "description")?,
                run_count: col(r, "run_count")?,
                created_at: col(r, "created_at")?,
                updated_at: col(r, "updated_at")?,
            }));
            Ok(())
        })
        .await?;
    }
    // Migration 8 tables: authn/z (absent only when opening a pre-v8 catalog read-only).
    let has_v8: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables \
         WHERE table_schema = current_schema() AND table_name = 'trk_users')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?;
    if has_v8 {
        each(conn, "SELECT * FROM trk_users ORDER BY user_id", |r| {
            let role_s: &str = col(r, "role")?;
            s.apply(Op::User(UserRecord {
                id: UserId(col(r, "user_id")?),
                email: col(r, "email")?,
                name: col(r, "name")?,
                picture: col(r, "picture")?,
                provider: col(r, "provider")?,
                provider_sub: col(r, "provider_sub")?,
                role: Role::parse(role_s).map_err(|_| Error::Corrupt(format!("user role '{role_s}'")))?,
                disabled: col(r, "disabled")?,
                created_at: col(r, "created_at")?,
                updated_at: col(r, "updated_at")?,
                last_login_at: col(r, "last_login_at")?,
            }));
            Ok(())
        })
        .await?;
        each(conn, "SELECT * FROM trk_project_members", |r| {
            let role_s: &str = col(r, "role")?;
            s.apply(Op::ProjectMember(ProjectMembership {
                project: col(r, "project")?,
                user_id: UserId(col(r, "user_id")?),
                role: Role::parse(role_s).map_err(|_| Error::Corrupt(format!("member role '{role_s}'")))?,
                updated_at: col(r, "updated_at")?,
            }));
            Ok(())
        })
        .await?;
        each(conn, "SELECT * FROM trk_api_keys ORDER BY api_key_id", |r| {
            let role_s: &str = col(r, "role")?;
            s.apply(Op::ApiKey(ApiKeyRecord {
                id: ApiKeyId(col(r, "api_key_id")?),
                user_id: UserId(col(r, "user_id")?),
                name: col(r, "name")?,
                prefix: col(r, "prefix")?,
                key_hash: col(r, "key_hash")?,
                role: Role::parse(role_s).map_err(|_| Error::Corrupt(format!("api key role '{role_s}'")))?,
                projects: doc(r, "projects")?,
                created_at: col(r, "created_at")?,
                expires_at: col(r, "expires_at")?,
                last_used_at: col(r, "last_used_at")?,
                revoked_at: col(r, "revoked_at")?,
            }));
            Ok(())
        })
        .await?;
        each(conn, "SELECT * FROM trk_sessions", |r| {
            s.apply(Op::Session(SessionRecord {
                id: col(r, "session_id")?,
                user_id: UserId(col(r, "user_id")?),
                token_hash: col(r, "token_hash")?,
                created_at: col(r, "created_at")?,
                expires_at: col(r, "expires_at")?,
                last_seen_at: col(r, "last_seen_at")?,
                revoked_at: col(r, "revoked_at")?,
            }));
            Ok(())
        })
        .await?;
    }
    each(conn, "SELECT next_ids FROM trk_instance WHERE next_ids IS NOT NULL", |r| {
        s.apply(Op::Next(doc(r, "next_ids")?));
        Ok(())
    })
    .await?;
    Ok(s)
}

/// Used by tests to give each one an empty catalog and clean up after it.
pub async fn drop_schema(url: &str, schema: &str) -> Result<()> {
    trk_core::check_slug("schema", schema)?;
    let options = connect_options(url, None)?;
    let pool = PgPoolOptions::new().max_connections(1).connect_with(options).await.map_err(db)?;
    let known: HashSet<String> = sqlx::query_scalar("SELECT nspname::text FROM pg_namespace")
        .fetch_all(&pool)
        .await
        .map_err(db)?
        .into_iter()
        .collect();
    if known.contains(schema) {
        sqlx::query(&format!("DROP SCHEMA \"{schema}\" CASCADE")).execute(&pool).await.map_err(db)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{catalog::Catalog, testing::PgSchema, traits::*};
    use trk_core::{MetricSpec, SchemaOrPlacementSpec, SummaryValues};

    #[test]
    fn remote_postgres_defaults_to_verify_full_and_honors_explicit_sslmode() {
        let local = connect_options("postgres://trk:trk@localhost:5432/trk", None).unwrap();
        assert!(matches!(local.get_ssl_mode(), PgSslMode::Prefer));
        let loopback = connect_options("postgres://trk:trk@127.0.0.1:5432/trk", None).unwrap();
        assert!(matches!(loopback.get_ssl_mode(), PgSslMode::Prefer));

        let remote = connect_options("postgres://trk:trk@db.prod.example.com:5432/trk", None).unwrap();
        assert!(matches!(remote.get_ssl_mode(), PgSslMode::VerifyFull));

        let explicit_disable = connect_options("postgres://trk:trk@postgres:5432/trk?sslmode=disable", None).unwrap();
        assert!(matches!(explicit_disable.get_ssl_mode(), PgSslMode::Disable));

        let explicit_require =
            connect_options("postgres://trk:trk@db.prod.example.com:5432/trk?sslmode=require", None).unwrap();
        assert!(matches!(explicit_require.get_ssl_mode(), PgSslMode::Require));
    }

    #[tokio::test]
    async fn round_trips_and_fences() {
        let Some(pg) = PgSchema::new("catalog").await else { return };
        let open = || async {
            let o = load(&pg.url, Some(&pg.schema), true).await.unwrap();
            let journal = PgJournal::take_over(o.pool, "store").await.unwrap();
            Catalog::new(o.state, Box::new(journal))
        };
        let c = open().await;
        c.ensure_project("local", "east").await.unwrap();
        let p = c.claim_project("local", "east", "local/é st").await.unwrap();
        let sum = SummaryValues { sum: Some(f64::NAN), min: Some(-1.5), ..SummaryValues::default() };
        let run = RunRecordV4 {
            project: p.id,
            name: "r".into(),
            tags: vec!["a \"quoted\" tag".into()],
            config: serde_json::json!({"lr": 0.1, "nested": {"x": [1, null]}}),
            summary: [("m".to_owned(), sum)].into(),
            ..RunRecordV4::default()
        };
        let (id, _) = c.put_run(&run, None).await.unwrap();
        let spec = trk_core::AttemptSpec { client_attempt_token: Some("t".into()), ..Default::default() };
        let new = NewAttempt { spec, ..NewAttempt::default() };
        let a = c.create_or_join_attempt(id, &new).await.unwrap();
        let spec = WriterSpec { label: "r7".into(), rank: Some(7), ..WriterSpec::default() };
        let w = c.register_writer(id, &spec).await.unwrap();
        let m = c.intern_metrics(p.id, &[MetricSpec::scalar("loss"), MetricSpec::fixed_counts("moe")]).await.unwrap();
        c.register_schema(id, &SchemaOrPlacementSpec::Routing { experts: 384 }).await.unwrap();
        let event = Event { kind: "note".into(), time_ms: 5, ..Event::default() };
        let event = c.add_event(id, &event).await.unwrap();
        let entry = |seq| ReceiptEntry { seq, snapshot: seq, digest: [seq as u8; 32] };
        for (lo, hi) in [(1, 4), (3, 6)] {
            let entries = (lo..=hi).map(entry).collect();
            let block = ReceiptBlock { run: id, attempt: a.id, writer: w.id, min_retained_seq: lo, entries };
            let part =
                SegmentPart { path: format!("p{lo}"), run: id, attempt: a.id, rows: 3, ..SegmentPart::default() };
            let seal = SealCommit {
                run: id,
                covered_rev: hi,
                parts: vec![part],
                receipts: vec![block],
                ..SealCommit::default()
            };
            c.commit_seal(&seal).await.unwrap();
        }
        c.acquire_or_renew_lease(id, "me", Duration::from_secs(60)).await.unwrap();
        c.claim_run(id, "my r").await.unwrap();

        let d = open().await;
        assert_eq!(d.claim_project("x", "east", "x/east").await.unwrap(), p);
        assert_eq!(d.claim_run(id, "r").await.unwrap().external_name.as_deref(), Some("my r"));
        let (r, _) = d.get_run(p.id, "r").await.unwrap();
        assert_eq!((r.tags, r.config), (run.tags, run.config));
        assert!(r.summary["m"].sum.unwrap().is_nan());
        assert_eq!(*d.graph(id).await.unwrap(), *c.graph(id).await.unwrap());
        assert_eq!(d.intern_metrics(p.id, &[MetricSpec::scalar("loss")]).await.unwrap()[0], m[0]);
        assert_eq!(d.events(id).await.unwrap(), [event]);
        assert_eq!(d.list_parts(id).await.unwrap().len(), 2);
        let receipts = d.receipts(id).await.unwrap();
        assert_eq!(receipts[0].entries.iter().map(|e| e.seq).collect::<Vec<_>>(), [3, 4, 5, 6]);
        assert_eq!(receipts[0].min_retained_seq, 3);
        assert!(matches!(
            d.acquire_or_renew_lease(id, "you", Duration::from_secs(60)).await,
            Err(Error::Conflict(_) | Error::Busy(_))
        ));
        // A sample stays one until somebody adds to it. A catalog from before this was recorded can
        // still be inspected, and knows of none.
        let other = d.ensure_project("local", "sample").await.unwrap().id;
        let samples = (50..52).map(|id| RunRecordV4 {
            id: RunId(id),
            project: other,
            name: format!("s{id}"),
            ..RunRecordV4::default()
        });
        d.replace_sample(other, samples.map(|r| Op::Run(Box::new(r))).collect()).await.unwrap();
        let mut of = open().await.sample(other).await.unwrap();
        of.sort_unstable();
        assert_eq!(of, [RunId(50), RunId(51)]);
        let d = open().await;
        d.claim(RunId(51)).await.unwrap();
        let d = open().await;
        assert!(matches!(d.sample(other).await, Err(Error::Conflict(m)) if m.contains("'s51'")));
        for sql in ["ALTER TABLE trk_runs DROP COLUMN sample", "DELETE FROM trk_schema_migrations WHERE version > 2"] {
            sqlx::query(sql).execute(&connect(&pg.url, Some(&pg.schema), false).await.unwrap()).await.unwrap();
        }
        let old = load(&pg.url, Some(&pg.schema), false).await.unwrap().state;
        assert!(matches!(old.sample(other), Err(Error::Conflict(m)) if m.contains("'s50'")));
        let d = open().await;
        // The first instance lost its epoch when the second one opened.
        assert!(matches!(c.ensure_project("local", "other").await, Err(Error::Unavailable(_))));
        assert!(c.get_project("other").await.is_err(), "a refused commit leaves memory alone");
        assert!(d.ensure_project("local", "other").await.is_ok());
        pg.close().await;
    }

    /// A catalog of an earlier release can be read as it is, and is upgraded when it is written.
    #[tokio::test]
    async fn an_older_catalog_is_read_as_it_is_and_then_upgraded() {
        let Some(pg) = PgSchema::new("older").await else { return };
        let open = |migrate| load(&pg.url, Some(&pg.schema), migrate);
        let o = open(true).await.unwrap();
        let c = Catalog::new(o.state, Box::new(PgJournal::take_over(o.pool.clone(), "store").await.unwrap()));
        let p = c.ensure_project("local", "east").await.unwrap().id;
        let run = RunRecordV4 { project: p, name: "r".into(), ..RunRecordV4::default() };
        let id = c.put_run(&run, None).await.unwrap().0;
        let part = SegmentPart { path: "p".into(), run: id, ..SegmentPart::default() };
        let seal = SealCommit { run: id, covered_rev: 2, parts: vec![part], ..SealCommit::default() };
        c.commit_seal(&seal).await.unwrap();
        assert!(open(false).await.unwrap().state.head(id).unwrap().recount);
        let back = "ALTER TABLE trk_heads DROP COLUMN recount;
            ALTER TABLE trk_projects DROP COLUMN external_name;
            ALTER TABLE trk_runs DROP COLUMN external_name;
            DELETE FROM trk_schema_migrations WHERE version > 2";
        sqlx::Executor::execute(&o.pool, sqlx::raw_sql(back)).await.unwrap();

        let head = RunHead { head: 2, covered_rev: 2, ..RunHead::default() };
        assert_eq!(open(false).await.unwrap().state.head(id).unwrap(), head);
        let o = open(true).await.unwrap();
        assert_eq!(o.state.head(id).unwrap(), head);
        let c = Catalog::new(o.state, Box::new(PgJournal::take_over(o.pool, "store").await.unwrap()));
        let part = SegmentPart { path: "q".into(), run: id, ..SegmentPart::default() };
        c.commit_seal(&SealCommit { covered_rev: 3, parts: vec![part], ..seal }).await.unwrap();
        assert!(open(false).await.unwrap().state.head(id).unwrap().recount);
        drop(c);
        pg.close().await;
    }
}
