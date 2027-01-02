//! Embedded SQLite WAL catalog (`--catalog sqlite` / `--mode sqlite`).
//!
//! Single-node ACID alternative to PostgreSQL: zero external daemon, crash-safe WAL mode
//! (`synchronous = FULL`), `BEGIN IMMEDIATE` write transactions (honoring `busy_timeout`),
//! batched multi-row upserts, instance-epoch fencing, and read-only inspection (including
//! read-only directories where `-shm` cannot be created).

use super::{Journal, Lease, LineageRef, Op, RunHead, State, Turn};
use crate::traits::{ConsoleChunkRecord, PartKind, ReceiptBlock, ReceiptEntry, SegmentPart, TableFile, TableKind};
use async_trait::async_trait;
use serde::{Serialize, de::DeserializeOwned};
use sqlx::{
    QueryBuilder, Row, Sqlite, SqliteConnection, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow, SqliteSynchronous},
};
use std::{
    collections::{HashMap, HashSet},
    hash::Hash,
    path::Path,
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

const MIGRATIONS: [(i32, &str); 2] = [(1, include_str!("schema_sqlite.sql")), (2, include_str!("schema_sqlite2.sql"))];

fn db(e: sqlx::Error) -> Error {
    tracing::error!("sqlite: {e}");
    match &e {
        sqlx::Error::Database(d) if d.is_unique_violation() => Error::Conflict("the record already exists".into()),
        _ => Error::Unavailable("the SQLite catalog database is unavailable".into()),
    }
}

/// Starts a `BEGIN IMMEDIATE` transaction on a pooled connection inside a detached task so
/// cancellation cannot return a connection to the single-writer pool mid-transaction, and write
/// contention honors `busy_timeout` instead of failing immediately on deferred lock upgrades.
async fn begin_immediate(pool: &SqlitePool) -> Result<sqlx::Transaction<'static, Sqlite>> {
    let pool = pool.clone();
    tokio::spawn(async move { pool.begin_with("BEGIN IMMEDIATE").await })
        .await
        .map_err(|_| Error::Unavailable("the SQLite catalog database is unavailable".into()))?
        .map_err(db)
}

/// Validates that an existing SQLite database and its sibling `-wal` file agree on page size
/// before SQLite opens them (mitigating CVE-2026-119375 / RUSTSEC-2026-0459 on bundled SQLite).
fn verify_wal_page_size(path: &Path) -> Result<()> {
    use std::io::Read;

    let mut wal_os = path.as_os_str().to_os_string();
    wal_os.push("-wal");
    let wal_path = std::path::PathBuf::from(wal_os);
    if !path.exists() || !wal_path.exists() {
        return Ok(());
    }
    let mut db_hdr = [0u8; 18];
    let mut db_file = std::fs::File::open(path).map_err(crate::io_err("open SQLite database header"))?;
    if db_file.read_exact(&mut db_hdr).is_err() {
        return Ok(());
    }
    let mut wal_hdr = [0u8; 12];
    let mut wal_file = std::fs::File::open(&wal_path).map_err(crate::io_err("open SQLite WAL header"))?;
    if wal_file.read_exact(&mut wal_hdr).is_err() {
        return Ok(());
    }
    let raw_db = u16::from_be_bytes([db_hdr[16], db_hdr[17]]);
    let db_page_size: u32 = if raw_db == 1 { 65_536 } else { u32::from(raw_db) };
    let wal_page_size = u32::from_be_bytes([wal_hdr[8], wal_hdr[9], wal_hdr[10], wal_hdr[11]]);
    if db_page_size != wal_page_size {
        return Err(Error::Corrupt(format!(
            "SQLite WAL page size ({wal_page_size}) does not match database page size ({db_page_size}) at {}",
            path.display()
        )));
    }
    Ok(())
}

pub struct SqliteJournal {
    pool: SqlitePool,
    epoch: i64,
}

pub struct Opened {
    pub state: State,
    pub pool: SqlitePool,
    pub store_id: Option<String>,
}

async fn connect_pool(path: &Path, read_only: bool, immutable: bool) -> std::result::Result<SqlitePool, sqlx::Error> {
    let mut opts = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(!read_only)
        .read_only(read_only)
        .immutable(immutable)
        .busy_timeout(Duration::from_secs(5))
        .foreign_keys(true);
    if !read_only {
        opts = opts.journal_mode(SqliteJournalMode::Wal).synchronous(SqliteSynchronous::Full);
    }
    SqlitePoolOptions::new()
        .max_connections(if read_only { 4 } else { 1 })
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(opts)
        .await
}

/// Opens (or creates) a SQLite WAL catalog file, runs forward-only migrations, and loads [`State`].
pub async fn load(path: &Path, read_only: bool) -> Result<Opened> {
    if read_only && !path.exists() {
        return Err(Error::NotFound(format!("no SQLite catalog at {}", path.display())));
    }
    verify_wal_page_size(path)?;
    if !read_only && let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(crate::io_err("create SQLite catalog directory"))?;
    }

    let pool = match connect_pool(path, read_only, false).await {
        Ok(pool) => {
            if read_only {
                // Verify a read succeeds (opening a WAL DB in a read-only directory can fail
                // on the first query when SQLite tries to create the `-shm` sidecar).
                match sqlx::query_scalar::<_, Option<String>>("SELECT store_id FROM trk_instance WHERE id = 1")
                    .fetch_one(&pool)
                    .await
                {
                    Ok(_) => pool,
                    Err(_) => {
                        pool.close().await;
                        connect_pool(path, true, true).await.map_err(db)?
                    }
                }
            } else {
                pool
            }
        }
        Err(_) if read_only => connect_pool(path, true, true).await.map_err(db)?,
        Err(e) => return Err(db(e)),
    };

    if !read_only {
        let mut tx = begin_immediate(&pool).await?;
        for table in [
            "CREATE TABLE IF NOT EXISTS trk_schema_migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)",
            "CREATE TABLE IF NOT EXISTS trk_instance (id INTEGER PRIMARY KEY, epoch INTEGER NOT NULL, store_id TEXT, next_ids TEXT)",
            "INSERT OR IGNORE INTO trk_instance (id, epoch, store_id) VALUES (1, 0, NULL)",
        ] {
            sqlx::query(table).execute(&mut *tx).await.map_err(db)?;
        }
        // Upgrade any pre-existing SQLite catalog created without `next_ids`.
        let has_next_ids: bool = sqlx::query("PRAGMA table_info(trk_instance)")
            .fetch_all(&mut *tx)
            .await
            .map_err(db)?
            .iter()
            .any(|r| r.try_get::<String, _>("name").is_ok_and(|n| n == "next_ids"));
        if !has_next_ids {
            sqlx::query("ALTER TABLE trk_instance ADD COLUMN next_ids TEXT").execute(&mut *tx).await.map_err(db)?;
        }
        let have: Option<i32> = sqlx::query_scalar("SELECT max(version) FROM trk_schema_migrations")
            .fetch_one(&mut *tx)
            .await
            .map_err(db)?;
        let newest = MIGRATIONS.last().map_or(0, |m| m.0);
        if have.unwrap_or(0) > newest {
            return Err(Error::Unsupported("the SQLite catalog was written by a newer trk".into()));
        }
        for (version, sql) in MIGRATIONS {
            if version <= have.unwrap_or(0) {
                continue;
            }
            sqlx::Executor::execute(&mut *tx, sqlx::raw_sql(sql)).await.map_err(db)?;
            sqlx::query("INSERT INTO trk_schema_migrations (version, applied_at) VALUES (?, ?)")
                .bind(version)
                .bind(crate::now_ms())
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
        tx.commit().await.map_err(db)?;
    }

    let store_id: Option<String> =
        sqlx::query_scalar("SELECT store_id FROM trk_instance WHERE id = 1").fetch_one(&pool).await.map_err(db)?;
    let mut conn = pool.acquire().await.map_err(db)?;
    let state = read_state(&mut conn).await?;
    Ok(Opened { state, pool, store_id })
}

impl SqliteJournal {
    pub async fn take_over(pool: SqlitePool, store_id: &str) -> Result<Self> {
        let mut tx = begin_immediate(&pool).await?;
        sqlx::query("UPDATE trk_instance SET epoch = epoch + 1, store_id = ? WHERE id = 1")
            .bind(store_id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        let epoch: i64 =
            sqlx::query_scalar("SELECT epoch FROM trk_instance WHERE id = 1").fetch_one(&mut *tx).await.map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(Self { pool, epoch })
    }
}

#[async_trait]
impl Journal for SqliteJournal {
    async fn verify_fence(&self, _turn: Option<Turn>, _fence: (RunId, Option<i64>)) -> Result<()> {
        let mut tx = begin_immediate(&self.pool).await?;
        let current: i64 =
            sqlx::query_scalar("SELECT epoch FROM trk_instance WHERE id = 1").fetch_one(&mut *tx).await.map_err(db)?;
        if current != self.epoch {
            return Err(Error::Conflict("another trk process took over the SQLite catalog".into()));
        }
        Ok(())
    }

    async fn commit(&self, _: Option<Turn>, ops: Arc<Vec<Op>>) -> Result<()> {
        let mut tx = begin_immediate(&self.pool).await?;
        let current: i64 =
            sqlx::query_scalar("SELECT epoch FROM trk_instance WHERE id = 1").fetch_one(&mut *tx).await.map_err(db)?;
        if current != self.epoch {
            return Err(Error::Unavailable("another trk instance took over this SQLite catalog".into()));
        }
        write_ops(&mut tx, &ops).await?;
        tx.commit().await.map_err(db)
    }

    async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1").execute(&self.pool).await.map(drop).map_err(db)
    }
}

// ----------------------------------------------------------------------------------------- write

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

fn json<T: Serialize>(v: &T) -> String {
    serde_json::to_string(v).unwrap_or_else(|_| "null".into())
}

macro_rules! pick {
    ($ops:expr, $variant:ident) => {
        $ops.iter().filter_map(|op| if let Op::$variant(v) = op { Some(v) } else { None })
    };
}

const PURGE: &[&str] = &[
    "DELETE FROM trk_artifact_edges WHERE run_id = ?",
    "UPDATE trk_artifact_versions SET producer_run_id = NULL WHERE producer_run_id = ?",
    "DELETE FROM trk_receipts WHERE attempt_id IN (SELECT attempt_id FROM trk_attempts WHERE run_id = ?)",
    "DELETE FROM trk_receipt_marks WHERE run_id = ?",
    "DELETE FROM trk_run_leases WHERE run_id = ?",
    "DELETE FROM trk_console_chunks WHERE run_id = ?",
    "DELETE FROM trk_tables WHERE run_id = ?",
    "DELETE FROM trk_lineage_refs WHERE parent_run_id = ? OR child_run_id = ?",
    "DELETE FROM trk_parts WHERE run_id = ?",
    "DELETE FROM trk_events WHERE run_id = ?",
    "DELETE FROM trk_schemas WHERE run_id = ?",
    "DELETE FROM trk_heads WHERE run_id = ?",
    "DELETE FROM trk_writers WHERE run_id = ?",
    "DELETE FROM trk_attempts WHERE run_id = ?",
    "UPDATE trk_runs SET history_parent_id = NULL, fork_step = NULL, fork_pinned_snapshot = NULL WHERE history_parent_id = ?",
    "DELETE FROM trk_runs WHERE run_id = ?",
];

/// Max bound parameters per multi-row `INSERT` statement (well under SQLite's 32,766 limit).
const MAX_BIND_VARS: usize = 2000;

async fn write_ops(tx: &mut SqliteConnection, ops: &[Op]) -> Result<()> {
    for op in ops {
        if let Op::Purge { runs } = op {
            for r in runs {
                for sql in PURGE {
                    let mut q = sqlx::query(sql).bind(r.0);
                    if sql.contains("OR child_run_id") {
                        q = q.bind(r.0);
                    }
                    q.execute(&mut *tx).await.map_err(db)?;
                }
            }
        }
    }

    let projects = latest(pick!(ops, Project), |p| p.id);
    for chunk in projects.chunks((MAX_BIND_VARS / 5).max(1)) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO trk_projects (project_id, org_id, slug, created_at, external_name) ");
        qb.push_values(chunk, |mut b, p| {
            b.push_bind(p.id.0)
                .push_bind(&p.org)
                .push_bind(&p.slug)
                .push_bind(p.created_at)
                .push_bind(&p.external_name);
        });
        qb.push(
            " ON CONFLICT(project_id) DO UPDATE SET org_id=excluded.org_id, slug=excluded.slug, \
             created_at=excluded.created_at, external_name=excluded.external_name",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let runs: Vec<&RunRecordV4> =
        ops.iter().filter_map(|op| if let Op::Run(r) = op { Some(&**r) } else { None }).collect();
    let runs = latest(runs.into_iter(), |r| r.id);
    for chunk in runs.chunks((MAX_BIND_VARS / 29).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_runs (run_id, project_id, name, external_name, display_name, group_name, tags, notes, \
             state, version, config, git_sha, git_dirty, command, host_meta, history_parent_id, fork_step, \
             fork_pinned_snapshot, checkpoint_inputs, summary, last_step, spike_count, nan_count, created_at, \
             updated_at, last_visible_ms, finished_at, deleted_at, stop_requested) ",
        );
        qb.push_values(chunk, |mut b, r| {
            b.push_bind(r.id.0)
                .push_bind(r.project.0)
                .push_bind(&r.name)
                .push_bind(&r.external_name)
                .push_bind(&r.display_name)
                .push_bind(&r.group)
                .push_bind(json(&r.tags))
                .push_bind(&r.notes)
                .push_bind(r.state.as_str())
                .push_bind(r.version)
                .push_bind(json(&r.config))
                .push_bind(&r.git_sha)
                .push_bind(i32::from(r.git_dirty))
                .push_bind(&r.command)
                .push_bind(json(&r.host_meta))
                .push_bind(r.history_parent.map(|h| h.parent_run.0))
                .push_bind(r.history_parent.map(|h| h.fork_step))
                .push_bind(r.history_parent.map(|h| h.pinned_snapshot))
                .push_bind(json(&r.checkpoint_inputs))
                .push_bind(json(&r.summary))
                .push_bind(r.last_step)
                .push_bind(r.spike_count)
                .push_bind(r.nan_count)
                .push_bind(r.created_at)
                .push_bind(r.updated_at)
                .push_bind(r.last_visible_ms)
                .push_bind(r.finished_at)
                .push_bind(r.deleted_at)
                .push_bind(i32::from(r.stop_requested));
        });
        qb.push(
            " ON CONFLICT(run_id) DO UPDATE SET project_id=excluded.project_id, name=excluded.name, \
             external_name=excluded.external_name, display_name=excluded.display_name, \
             group_name=excluded.group_name, tags=excluded.tags, notes=excluded.notes, state=excluded.state, \
             version=excluded.version, config=excluded.config, git_sha=excluded.git_sha, git_dirty=excluded.git_dirty, \
             command=excluded.command, host_meta=excluded.host_meta, history_parent_id=excluded.history_parent_id, \
             fork_step=excluded.fork_step, fork_pinned_snapshot=excluded.fork_pinned_snapshot, \
             checkpoint_inputs=excluded.checkpoint_inputs, summary=excluded.summary, last_step=excluded.last_step, \
             spike_count=excluded.spike_count, nan_count=excluded.nan_count, created_at=excluded.created_at, \
             updated_at=excluded.updated_at, last_visible_ms=excluded.last_visible_ms, \
             finished_at=excluded.finished_at, deleted_at=excluded.deleted_at, stop_requested=excluded.stop_requested",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let attempts = latest(pick!(ops, Attempt), |a| a.id);
    for chunk in attempts.chunks((MAX_BIND_VARS / 11).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_attempts (attempt_id, run_id, number, client_token, resume_step, created_rev, started_at, \
             ended_at, exit_reason, checkpoint_inputs, deleted) ",
        );
        qb.push_values(chunk, |mut b, a| {
            b.push_bind(a.id.0)
                .push_bind(a.run.0)
                .push_bind(a.number)
                .push_bind(&a.client_token)
                .push_bind(a.resume_step)
                .push_bind(a.created_rev)
                .push_bind(a.started_at)
                .push_bind(a.ended_at)
                .push_bind(&a.exit_reason)
                .push_bind(json(&a.checkpoint_inputs))
                .push_bind(i32::from(a.deleted));
        });
        qb.push(
            " ON CONFLICT(attempt_id) DO UPDATE SET run_id=excluded.run_id, number=excluded.number, \
             client_token=excluded.client_token, resume_step=excluded.resume_step, created_rev=excluded.created_rev, \
             started_at=excluded.started_at, ended_at=excluded.ended_at, exit_reason=excluded.exit_reason, \
             checkpoint_inputs=excluded.checkpoint_inputs, deleted=excluded.deleted",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let writers = latest(pick!(ops, Writer), |w| w.id);
    for chunk in writers.chunks((MAX_BIND_VARS / 12).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_writers (writer_id, run_id, logical_slot, label, cluster, node, rank, local_rank, gpu, \
             role, last_heartbeat_at, step_finalized) ",
        );
        qb.push_values(chunk, |mut b, w| {
            b.push_bind(w.id.0)
                .push_bind(w.run.0)
                .push_bind(w.logical_slot as i64)
                .push_bind(&w.spec.label)
                .push_bind(&w.spec.cluster)
                .push_bind(&w.spec.node)
                .push_bind(w.spec.rank)
                .push_bind(w.spec.local_rank)
                .push_bind(w.spec.gpu)
                .push_bind(w.spec.role.as_str())
                .push_bind(w.last_heartbeat_at)
                .push_bind(w.step_finalized);
        });
        qb.push(
            " ON CONFLICT(writer_id) DO UPDATE SET run_id=excluded.run_id, logical_slot=excluded.logical_slot, \
             label=excluded.label, cluster=excluded.cluster, node=excluded.node, rank=excluded.rank, \
             local_rank=excluded.local_rank, gpu=excluded.gpu, role=excluded.role, \
             last_heartbeat_at=excluded.last_heartbeat_at, step_finalized=excluded.step_finalized",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let metrics = latest(pick!(ops, Metric), |m| m.id);
    for chunk in metrics.chunks((MAX_BIND_VARS / 4).max(1)) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO trk_metrics (metric_id, project_id, name, spec) ");
        qb.push_values(chunk, |mut b, m| {
            b.push_bind(m.id.0).push_bind(m.project.0).push_bind(&m.spec.name).push_bind(json(&m.spec));
        });
        qb.push(" ON CONFLICT(metric_id) DO UPDATE SET project_id=excluded.project_id, name=excluded.name, spec=excluded.spec");
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let schemas: Vec<_> = ops
        .iter()
        .filter_map(|op| if let Op::Schema { run, id, spec } = op { Some((*run, *id, spec)) } else { None })
        .collect();
    let schemas = latest(schemas.iter(), |s| (s.0, s.1));
    for chunk in schemas.chunks((MAX_BIND_VARS / 3).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new("INSERT INTO trk_schemas (run_id, schema_id, spec) ");
        qb.push_values(chunk, |mut b, s| {
            b.push_bind(s.0.0).push_bind(s.1 as i32).push_bind(json(s.2));
        });
        qb.push(" ON CONFLICT(run_id, schema_id) DO UPDATE SET spec=excluded.spec");
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let events: Vec<_> = ops
        .iter()
        .filter_map(|op| if let Op::Event { run, event } = op { Some((*run, event)) } else { None })
        .collect();
    let events = latest(events.iter(), |e| e.1.id);
    for chunk in events.chunks((MAX_BIND_VARS / 7).max(1)) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO trk_events (event_id, run_id, attempt_id, time_ms, step, kind, detail) ");
        qb.push_values(chunk, |mut b, e| {
            b.push_bind(e.1.id)
                .push_bind(e.0.0)
                .push_bind(e.1.attempt.map(|a| a.0))
                .push_bind(e.1.time_ms)
                .push_bind(e.1.step)
                .push_bind(&e.1.kind)
                .push_bind(json(&e.1.detail));
        });
        qb.push(
            " ON CONFLICT(event_id) DO UPDATE SET run_id=excluded.run_id, attempt_id=excluded.attempt_id, \
             time_ms=excluded.time_ms, step=excluded.step, kind=excluded.kind, detail=excluded.detail",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let refs = latest(pick!(ops, LineageRef), |r| (r.parent, r.child));
    for chunk in refs.chunks((MAX_BIND_VARS / 3).max(1)) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO trk_lineage_refs (parent_run_id, child_run_id, pinned_snapshot) ");
        qb.push_values(chunk, |mut b, r| {
            b.push_bind(r.parent.0).push_bind(r.child.0).push_bind(r.pinned_snapshot);
        });
        qb.push(" ON CONFLICT(parent_run_id, child_run_id) DO UPDATE SET pinned_snapshot=excluded.pinned_snapshot");
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let parts = latest(pick!(ops, Part), |p| p.path.clone());
    for chunk in parts.chunks((MAX_BIND_VARS / 19).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_parts (path, run_id, attempt_id, kind, level, format, schema_version, bytes, sidecar, \
             sidecar_bytes, crc32c, row_count, rev_lo, rev_hi, step_lo, step_hi, single, created_at, retired_at) ",
        );
        qb.push_values(chunk, |mut b, p| {
            b.push_bind(&p.path)
                .push_bind(p.run.0)
                .push_bind(p.attempt.0)
                .push_bind(if p.is_scalars() { "scalars" } else { "fixed_counts" })
                .push_bind(i32::from(p.level))
                .push_bind(&p.format)
                .push_bind(i32::from(p.schema_version))
                .push_bind(p.bytes)
                .push_bind(&p.sidecar)
                .push_bind(p.sidecar_bytes)
                .push_bind(i64::from(p.crc32c))
                .push_bind(p.rows)
                .push_bind(p.rev_lo)
                .push_bind(p.rev_hi)
                .push_bind(p.steps.map(|s| s[0]))
                .push_bind(p.steps.map(|s| s[1]))
                .push_bind(i32::from(p.single))
                .push_bind(p.created_at)
                .push_bind(p.retired_at);
        });
        qb.push(
            " ON CONFLICT(path) DO UPDATE SET run_id=excluded.run_id, attempt_id=excluded.attempt_id, \
             kind=excluded.kind, level=excluded.level, format=excluded.format, schema_version=excluded.schema_version, \
             bytes=excluded.bytes, sidecar=excluded.sidecar, sidecar_bytes=excluded.sidecar_bytes, \
             crc32c=excluded.crc32c, row_count=excluded.row_count, rev_lo=excluded.rev_lo, rev_hi=excluded.rev_hi, \
             step_lo=excluded.step_lo, step_hi=excluded.step_hi, single=excluded.single, \
             created_at=excluded.created_at, retired_at=excluded.retired_at",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let heads: Vec<_> =
        ops.iter().filter_map(|op| if let Op::Head { run, head } = op { Some((*run, *head)) } else { None }).collect();
    let heads = latest(heads.iter(), |h| h.0);
    for chunk in heads.chunks((MAX_BIND_VARS / 5).max(1)) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO trk_heads (run_id, head, covered_rev, snapshot_floor, recount) ");
        qb.push_values(chunk, |mut b, h| {
            b.push_bind(h.0.0)
                .push_bind(h.1.head)
                .push_bind(h.1.covered_rev)
                .push_bind(h.1.snapshot_floor)
                .push_bind(i32::from(h.1.recount));
        });
        qb.push(
            " ON CONFLICT(run_id) DO UPDATE SET head=excluded.head, covered_rev=excluded.covered_rev, \
             snapshot_floor=excluded.snapshot_floor, recount=excluded.recount",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    // Flatten and batch all receipt upserts across all writers/blocks.
    let mut flat_receipts: Vec<(i32, i32, i64, i64, &[u8])> = vec![];
    for b in pick!(ops, Receipts) {
        for e in latest(b.entries.iter(), |e| e.seq) {
            flat_receipts.push((b.attempt.0, b.writer.0, e.seq, e.snapshot, &e.digest[..]));
        }
    }
    let flat_receipts = latest(flat_receipts.iter(), |r| (r.0, r.1, r.2));
    for chunk in flat_receipts.chunks((MAX_BIND_VARS / 5).max(1)) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO trk_receipts (attempt_id, writer_id, seq, snapshot, digest) ");
        qb.push_values(chunk, |mut b, r| {
            b.push_bind(r.0).push_bind(r.1).push_bind(r.2).push_bind(r.3).push_bind(r.4);
        });
        qb.push(
            " ON CONFLICT(attempt_id, writer_id, seq) DO UPDATE SET snapshot=excluded.snapshot, digest=excluded.digest",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }
    let marks = latest(pick!(ops, Receipts), |b| (b.attempt, b.writer));
    for b in &marks {
        if b.min_retained_seq > 0 {
            sqlx::query("DELETE FROM trk_receipts WHERE attempt_id = ? AND writer_id = ? AND seq < ?")
                .bind(b.attempt.0)
                .bind(b.writer.0)
                .bind(b.min_retained_seq)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
    }
    for chunk in marks.chunks((MAX_BIND_VARS / 4).max(1)) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO trk_receipt_marks (attempt_id, writer_id, run_id, min_retained_seq) ");
        qb.push_values(chunk, |mut b, m| {
            b.push_bind(m.attempt.0).push_bind(m.writer.0).push_bind(m.run.0).push_bind(m.min_retained_seq);
        });
        qb.push(
            " ON CONFLICT(attempt_id, writer_id) DO UPDATE SET run_id=excluded.run_id, \
             min_retained_seq=excluded.min_retained_seq",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let leases = latest(pick!(ops, Lease), |l| l.run);
    for chunk in leases.chunks((MAX_BIND_VARS / 4).max(1)) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO trk_run_leases (run_id, owner_id, lease_epoch, expires_at_ms) ");
        qb.push_values(chunk, |mut b, l| {
            b.push_bind(l.run.0).push_bind(&l.owner).push_bind(l.epoch).push_bind(l.until_ms);
        });
        qb.push(
            " ON CONFLICT(run_id) DO UPDATE SET owner_id=excluded.owner_id, lease_epoch=excluded.lease_epoch, \
             expires_at_ms=excluded.expires_at_ms",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let tables = latest(pick!(ops, Table), |t| t.path.clone());
    for chunk in tables.chunks((MAX_BIND_VARS / 10).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_tables (path, run_id, kind, name, step, row_count, bytes, facts, created_at, retired_at) ",
        );
        qb.push_values(chunk, |mut b, t| {
            b.push_bind(&t.path)
                .push_bind(t.run.0)
                .push_bind(t.kind.as_str())
                .push_bind(t.name.as_deref())
                .push_bind(t.step)
                .push_bind(t.rows)
                .push_bind(t.bytes)
                .push_bind(json(&t.facts))
                .push_bind(t.created_at)
                .push_bind(t.retired_at);
        });
        qb.push(
            " ON CONFLICT(path) DO UPDATE SET run_id=excluded.run_id, kind=excluded.kind, name=excluded.name, \
             step=excluded.step, row_count=excluded.row_count, bytes=excluded.bytes, facts=excluded.facts, \
             created_at=excluded.created_at, retired_at=excluded.retired_at",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let console_chunks = latest(pick!(ops, ConsoleChunk), |c| (c.run, c.attempt, c.writer, c.stream, c.chunk_seq));
    for chunk in console_chunks.chunks((MAX_BIND_VARS / 14).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_console_chunks (run_id, attempt_id, writer_id, writer_label, stream, chunk_seq, \
             ingest_seq, base_line, path, line_count, bytes, time_ms, blake3, created_at) ",
        );
        qb.push_values(chunk, |mut b, c| {
            b.push_bind(c.run.0)
                .push_bind(c.attempt.0)
                .push_bind(c.writer.0)
                .push_bind(c.writer_label.as_str())
                .push_bind(c.stream.as_str())
                .push_bind(c.chunk_seq)
                .push_bind(c.ingest_seq)
                .push_bind(c.base_line)
                .push_bind(c.path.as_str())
                .push_bind(c.lines)
                .push_bind(c.bytes)
                .push_bind(c.time_ms)
                .push_bind(c.blake3.as_str())
                .push_bind(c.created_at);
        });
        qb.push(" ON CONFLICT(run_id, attempt_id, writer_id, stream, chunk_seq) DO NOTHING");
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let blobs = latest(pick!(ops, Blob), |b| (b.org.clone(), b.blake3.clone()));
    for chunk in blobs.chunks((MAX_BIND_VARS / 6).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_blobs (org_id, blake3, size, content_type, created_at, pending_until_ms) ",
        );
        qb.push_values(chunk, |mut b, bl| {
            b.push_bind(&bl.org)
                .push_bind(&bl.blake3)
                .push_bind(bl.size as i64)
                .push_bind(bl.content_type.as_deref())
                .push_bind(bl.created_at)
                .push_bind(bl.pending_until_ms);
        });
        qb.push(
            " ON CONFLICT(org_id, blake3) DO UPDATE SET size=excluded.size, content_type=excluded.content_type, \
             created_at=excluded.created_at, pending_until_ms=excluded.pending_until_ms",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let artifacts = latest(pick!(ops, Artifact), |a| a.id);
    for chunk in artifacts.chunks((MAX_BIND_VARS / 7).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_artifacts (artifact_id, project_id, name, kind, description, created_at, updated_at) ",
        );
        qb.push_values(chunk, |mut b, a| {
            b.push_bind(a.id.0)
                .push_bind(a.project.0)
                .push_bind(&a.name)
                .push_bind(a.kind.as_str())
                .push_bind(a.description.as_deref())
                .push_bind(a.created_at)
                .push_bind(a.updated_at);
        });
        qb.push(
            " ON CONFLICT(artifact_id) DO UPDATE SET project_id=excluded.project_id, name=excluded.name, \
             kind=excluded.kind, description=excluded.description, created_at=excluded.created_at, \
             updated_at=excluded.updated_at",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let versions = latest(pick!(ops, ArtifactVersion), |v| v.id);
    for chunk in versions.chunks((MAX_BIND_VARS / 13).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_artifact_versions (version_id, artifact_id, project_id, version_num, digest_blake3, \
             manifest_blob, files, producer_run_id, producer_step, metadata, description, state, created_at) ",
        );
        qb.push_values(chunk, |mut b, v| {
            b.push_bind(v.id.0)
                .push_bind(v.artifact.0)
                .push_bind(v.project.0)
                .push_bind(v.version_num)
                .push_bind(&v.digest_blake3)
                .push_bind(v.manifest_blob.as_deref())
                .push_bind(json(&v.files))
                .push_bind(v.producer_run.map(|r| r.0))
                .push_bind(v.producer_step)
                .push_bind(json(&v.metadata))
                .push_bind(v.description.as_deref())
                .push_bind(&v.state)
                .push_bind(v.created_at);
        });
        qb.push(
            " ON CONFLICT(version_id) DO UPDATE SET artifact_id=excluded.artifact_id, project_id=excluded.project_id, \
             version_num=excluded.version_num, digest_blake3=excluded.digest_blake3, \
             manifest_blob=excluded.manifest_blob, files=excluded.files, producer_run_id=excluded.producer_run_id, \
             producer_step=excluded.producer_step, metadata=excluded.metadata, description=excluded.description, \
             state=excluded.state, created_at=excluded.created_at",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let aliases = latest(pick!(ops, ArtifactAlias), |a| (a.artifact, a.alias.clone()));
    for chunk in aliases.chunks((MAX_BIND_VARS / 4).max(1)) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO trk_artifact_aliases (artifact_id, alias, version_num, updated_at) ");
        qb.push_values(chunk, |mut b, a| {
            b.push_bind(a.artifact.0).push_bind(&a.alias).push_bind(a.version_num).push_bind(a.updated_at);
        });
        qb.push(
            " ON CONFLICT(artifact_id, alias) DO UPDATE SET version_num=excluded.version_num, \
             updated_at=excluded.updated_at",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }
    for op in ops {
        if let Op::ArtifactAliasRemove { artifact, alias } = op {
            sqlx::query("DELETE FROM trk_artifact_aliases WHERE artifact_id = ? AND alias = ?")
                .bind(artifact.0)
                .bind(alias)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
    }

    let edges = latest(pick!(ops, ArtifactEdge), |e| (e.run, e.version, e.direction));
    for chunk in edges.chunks((MAX_BIND_VARS / 4).max(1)) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO trk_artifact_edges (run_id, version_id, direction, created_at) ");
        qb.push_values(chunk, |mut b, e| {
            b.push_bind(e.run.0).push_bind(e.version.0).push_bind(e.direction.as_str()).push_bind(e.created_at);
        });
        qb.push(" ON CONFLICT(run_id, version_id, direction) DO UPDATE SET created_at=excluded.created_at");
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let sweeps = latest(pick!(ops, Sweep), |sw| sw.id);
    for chunk in sweeps.chunks((MAX_BIND_VARS / 9).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_sweeps (sweep_id, project_id, name, state, config, description, run_count, created_at, \
             updated_at) ",
        );
        qb.push_values(chunk, |mut b, sw| {
            b.push_bind(sw.id)
                .push_bind(sw.project.0)
                .push_bind(&sw.name)
                .push_bind(&sw.state)
                .push_bind(json(&sw.config))
                .push_bind(sw.description.as_deref())
                .push_bind(sw.run_count)
                .push_bind(sw.created_at)
                .push_bind(sw.updated_at);
        });
        qb.push(
            " ON CONFLICT(sweep_id) DO UPDATE SET project_id=excluded.project_id, name=excluded.name, \
             state=excluded.state, config=excluded.config, description=excluded.description, \
             run_count=excluded.run_count, created_at=excluded.created_at, updated_at=excluded.updated_at",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let users = latest(pick!(ops, User), |u| u.id);
    for chunk in users.chunks((MAX_BIND_VARS / 11).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_users (user_id, email, name, picture, provider, provider_sub, role, disabled, \
             created_at, updated_at, last_login_at) ",
        );
        qb.push_values(chunk, |mut b, u| {
            b.push_bind(u.id.0)
                .push_bind(&u.email)
                .push_bind(u.name.as_deref())
                .push_bind(u.picture.as_deref())
                .push_bind(&u.provider)
                .push_bind(u.provider_sub.as_deref())
                .push_bind(u.role.as_str())
                .push_bind(i32::from(u.disabled))
                .push_bind(u.created_at)
                .push_bind(u.updated_at)
                .push_bind(u.last_login_at);
        });
        qb.push(
            " ON CONFLICT(user_id) DO UPDATE SET email=excluded.email, name=excluded.name, picture=excluded.picture, \
             provider=excluded.provider, provider_sub=excluded.provider_sub, role=excluded.role, \
             disabled=excluded.disabled, created_at=excluded.created_at, updated_at=excluded.updated_at, \
             last_login_at=excluded.last_login_at",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let mut final_members: std::collections::BTreeMap<(&str, UserId), Option<&ProjectMembership>> =
        std::collections::BTreeMap::new();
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
    let members: Vec<&ProjectMembership> = final_members.values().filter_map(|v| *v).collect();
    for chunk in members.chunks((MAX_BIND_VARS / 4).max(1)) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO trk_project_members (project, user_id, role, updated_at) ");
        qb.push_values(chunk, |mut b, m| {
            b.push_bind(&m.project).push_bind(m.user_id.0).push_bind(m.role.as_str()).push_bind(m.updated_at);
        });
        qb.push(" ON CONFLICT(project, user_id) DO UPDATE SET role=excluded.role, updated_at=excluded.updated_at");
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }
    for ((project, user_id), state) in final_members {
        if state.is_none() {
            sqlx::query("DELETE FROM trk_project_members WHERE project = ? AND user_id = ?")
                .bind(project)
                .bind(user_id.0)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
    }

    let api_keys = latest(pick!(ops, ApiKey), |k| k.id);
    for chunk in api_keys.chunks((MAX_BIND_VARS / 11).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_api_keys (api_key_id, user_id, name, prefix, key_hash, role, projects, created_at, \
             expires_at, last_used_at, revoked_at) ",
        );
        qb.push_values(chunk, |mut b, k| {
            b.push_bind(k.id.0)
                .push_bind(k.user_id.0)
                .push_bind(&k.name)
                .push_bind(&k.prefix)
                .push_bind(&k.key_hash)
                .push_bind(k.role.as_str())
                .push_bind(json(&k.projects))
                .push_bind(k.created_at)
                .push_bind(k.expires_at)
                .push_bind(k.last_used_at)
                .push_bind(k.revoked_at);
        });
        qb.push(
            " ON CONFLICT(api_key_id) DO UPDATE SET user_id=excluded.user_id, name=excluded.name, \
             prefix=excluded.prefix, key_hash=excluded.key_hash, role=excluded.role, projects=excluded.projects, \
             created_at=excluded.created_at, expires_at=excluded.expires_at, last_used_at=excluded.last_used_at, \
             revoked_at=excluded.revoked_at",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }

    let sessions = latest(pick!(ops, Session), |sess| sess.id.clone());
    for chunk in sessions.chunks((MAX_BIND_VARS / 7).max(1)) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trk_sessions (session_id, user_id, token_hash, created_at, expires_at, last_seen_at, \
             revoked_at) ",
        );
        qb.push_values(chunk, |mut b, sess| {
            b.push_bind(&sess.id)
                .push_bind(sess.user_id.0)
                .push_bind(&sess.token_hash)
                .push_bind(sess.created_at)
                .push_bind(sess.expires_at)
                .push_bind(sess.last_seen_at)
                .push_bind(sess.revoked_at);
        });
        qb.push(
            " ON CONFLICT(session_id) DO UPDATE SET user_id=excluded.user_id, token_hash=excluded.token_hash, \
             created_at=excluded.created_at, expires_at=excluded.expires_at, last_seen_at=excluded.last_seen_at, \
             revoked_at=excluded.revoked_at",
        );
        qb.build().execute(&mut *tx).await.map_err(db)?;
    }
    for op in ops {
        if let Op::SessionPrune { before_ms } = op {
            sqlx::query(
                "DELETE FROM trk_sessions WHERE expires_at <= ? OR (revoked_at IS NOT NULL AND revoked_at <= ?)",
            )
            .bind(before_ms)
            .bind(before_ms)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        }
    }

    for op in ops {
        if let Op::Sample { runs, ours } = op {
            for chunk in runs.chunks(MAX_BIND_VARS.max(1)) {
                let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new("UPDATE trk_runs SET sample = ");
                qb.push_bind(i32::from(*ours)).push(" WHERE run_id IN (");
                let mut sep = qb.separated(", ");
                for r in chunk {
                    sep.push_bind(r.0);
                }
                sep.push_unseparated(")");
                qb.build().execute(&mut *tx).await.map_err(db)?;
            }
        }
    }

    if let Some(next) = pick!(ops, Next).next_back() {
        sqlx::query("UPDATE trk_instance SET next_ids = ? WHERE id = 1")
            .bind(json(next))
            .execute(&mut *tx)
            .await
            .map_err(db)?;
    }

    Ok(())
}

// ------------------------------------------------------------------------------------------ read

fn col<'r, T: sqlx::Decode<'r, sqlx::Sqlite> + sqlx::Type<sqlx::Sqlite>>(r: &'r SqliteRow, name: &str) -> Result<T> {
    r.try_get(name).map_err(db)
}

fn doc<T: DeserializeOwned>(r: &SqliteRow, name: &str) -> Result<T> {
    let text: String = col(r, name)?;
    serde_json::from_str(&text).map_err(|e| Error::Corrupt(format!("SQLite catalog JSON in '{name}': {e}")))
}

async fn each(conn: &mut SqliteConnection, sql: &str, mut f: impl FnMut(&SqliteRow) -> Result<()>) -> Result<()> {
    let rows = sqlx::query(sql).fetch_all(conn).await.map_err(db)?;
    rows.iter().try_for_each(&mut f)
}

async fn read_state(conn: &mut SqliteConnection) -> Result<State> {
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
        if r.try_get::<i32, _>("sample").unwrap_or(0) != 0 {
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
            state: RunState::parse(&state).ok_or_else(|| Error::Corrupt(format!("unknown state '{state}'")))?,
            version: col(r, "version")?,
            config: doc(r, "config")?,
            git_sha: col(r, "git_sha")?,
            git_dirty: col::<i32>(r, "git_dirty")? != 0,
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
            stop_requested: r.try_get::<i32, _>("stop_requested").unwrap_or(0) != 0,
        })));
        Ok(())
    })
    .await?;
    s.apply(Op::Sample { runs: samples, ours: true });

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
            deleted: col::<i32>(r, "deleted")? != 0,
        }));
        Ok(())
    })
    .await?;

    each(conn, "SELECT * FROM trk_writers ORDER BY writer_id", |r| {
        let role: String = col(r, "role")?;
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
                role: WriterRole::parse(&role),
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
        s.apply(Op::Event {
            run: RunId(col(r, "run_id")?),
            event: Event {
                id: col(r, "event_id")?,
                attempt: col::<Option<i32>>(r, "attempt_id")?.map(GlobalAttemptId),
                time_ms: col(r, "time_ms")?,
                step: col(r, "step")?,
                kind: col(r, "kind")?,
                detail: doc(r, "detail")?,
            },
        });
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

    each(conn, "SELECT * FROM trk_parts ORDER BY created_at, path", |r| {
        let kind: String = col(r, "kind")?;
        let steps = col::<Option<i64>>(r, "step_lo")?.zip(col::<Option<i64>>(r, "step_hi")?).map(|(a, b)| [a, b]);
        s.apply(Op::Part(SegmentPart {
            path: col(r, "path")?,
            run: RunId(col(r, "run_id")?),
            attempt: GlobalAttemptId(col(r, "attempt_id")?),
            kind: match kind.as_str() {
                "scalars" => PartKind::Scalars,
                "fixed_counts" => PartKind::FixedCounts,
                _ => return Err(Error::Corrupt(format!("unknown part kind '{kind}'"))),
            },
            level: col::<i32>(r, "level")? as i16,
            format: col(r, "format")?,
            schema_version: col::<i32>(r, "schema_version")? as i16,
            bytes: col(r, "bytes")?,
            sidecar: col(r, "sidecar")?,
            sidecar_bytes: col(r, "sidecar_bytes")?,
            crc32c: col::<i64>(r, "crc32c")? as u32,
            rows: col(r, "row_count")?,
            rev_lo: col(r, "rev_lo")?,
            rev_hi: col(r, "rev_hi")?,
            steps,
            single: col::<i32>(r, "single")? != 0,
            created_at: col(r, "created_at")?,
            retired_at: col(r, "retired_at")?,
        }));
        Ok(())
    })
    .await?;

    each(conn, "SELECT * FROM trk_heads", |r| {
        s.apply(Op::Head {
            run: RunId(col(r, "run_id")?),
            head: RunHead {
                head: col(r, "head")?,
                covered_rev: col(r, "covered_rev")?,
                snapshot_floor: col(r, "snapshot_floor")?,
                recount: r.try_get::<i32, _>("recount").unwrap_or(0) != 0,
            },
        });
        Ok(())
    })
    .await?;

    let mut marks: HashMap<(i32, i32), (RunId, i64)> = HashMap::new();
    each(conn, "SELECT * FROM trk_receipt_marks", |r| {
        marks.insert(
            (col(r, "attempt_id")?, col(r, "writer_id")?),
            (RunId(col(r, "run_id")?), col(r, "min_retained_seq")?),
        );
        Ok(())
    })
    .await?;
    let mut blocks: HashMap<(i32, i32), ReceiptBlock> = HashMap::new();
    let mut seen: HashSet<(i32, i32)> = HashSet::new();
    each(conn, "SELECT * FROM trk_receipts ORDER BY attempt_id, writer_id, seq", |r| {
        let key = (col::<i32>(r, "attempt_id")?, col::<i32>(r, "writer_id")?);
        let Some(&(run, min)) = marks.get(&key) else { return Ok(()) };
        let digest_bytes: Vec<u8> = col(r, "digest")?;
        let digest: [u8; 32] =
            digest_bytes.try_into().map_err(|_| Error::Corrupt("receipt digest is not 32 bytes".into()))?;
        seen.insert(key);
        blocks
            .entry(key)
            .or_insert_with(|| ReceiptBlock {
                run,
                attempt: GlobalAttemptId(key.0),
                writer: WriterId(key.1),
                min_retained_seq: min,
                entries: vec![],
            })
            .entries
            .push(ReceiptEntry { seq: col(r, "seq")?, snapshot: col(r, "snapshot")?, digest });
        Ok(())
    })
    .await?;
    for ((attempt, writer), (run, min)) in marks {
        if !seen.contains(&(attempt, writer)) {
            s.apply(Op::Receipts(ReceiptBlock {
                run,
                attempt: GlobalAttemptId(attempt),
                writer: WriterId(writer),
                min_retained_seq: min,
                entries: vec![],
            }));
        }
    }
    for block in blocks.into_values() {
        s.apply(Op::Receipts(block));
    }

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

    each(conn, "SELECT * FROM trk_tables ORDER BY created_at, path", |r| {
        let kind: String = col(r, "kind")?;
        s.apply(Op::Table(TableFile {
            path: col(r, "path")?,
            run: RunId(col(r, "run_id")?),
            kind: TableKind::parse(&kind).ok_or_else(|| Error::Corrupt(format!("unknown table kind '{kind}'")))?,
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

    let has_chunks: bool = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'trk_console_chunks'",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?
        > 0;
    if has_chunks {
        each(conn, "SELECT * FROM trk_console_chunks ORDER BY run_id, attempt_id, ingest_seq, chunk_seq", |r| {
            let stream_s: String = col(r, "stream")?;
            s.apply(Op::ConsoleChunk(ConsoleChunkRecord {
                path: col(r, "path")?,
                run: RunId(col(r, "run_id")?),
                attempt: GlobalAttemptId(col(r, "attempt_id")?),
                writer: WriterId(col(r, "writer_id")?),
                writer_label: col(r, "writer_label")?,
                chunk_seq: col(r, "chunk_seq")?,
                ingest_seq: r.try_get("ingest_seq").unwrap_or(0),
                base_line: r.try_get("base_line").unwrap_or(0),
                stream: trk_core::console::ConsoleStream::parse(&stream_s)?,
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

    let has_v6: bool = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'trk_artifacts'",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?
        > 0;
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
            let kind: String = col(r, "kind")?;
            s.apply(Op::Artifact(ArtifactRecord {
                id: ArtifactId(col(r, "artifact_id")?),
                project: ProjectId(col(r, "project_id")?),
                name: col(r, "name")?,
                kind: ArtifactKind::parse(&kind),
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
            let dir: String = col(r, "direction")?;
            let direction = ArtifactEdgeDirection::parse(&dir)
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

    let has_auth: bool =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'trk_users'")
            .fetch_one(&mut *conn)
            .await
            .map_err(db)?
            > 0;
    if has_auth {
        each(conn, "SELECT * FROM trk_users ORDER BY user_id", |r| {
            let role_s: String = col(r, "role")?;
            s.apply(Op::User(UserRecord {
                id: UserId(col(r, "user_id")?),
                email: col(r, "email")?,
                name: col(r, "name")?,
                picture: col(r, "picture")?,
                provider: col(r, "provider")?,
                provider_sub: col(r, "provider_sub")?,
                role: Role::parse(&role_s).map_err(|_| Error::Corrupt(format!("user role '{role_s}'")))?,
                disabled: col::<i32>(r, "disabled")? != 0,
                created_at: col(r, "created_at")?,
                updated_at: col(r, "updated_at")?,
                last_login_at: col(r, "last_login_at")?,
            }));
            Ok(())
        })
        .await?;
        each(conn, "SELECT * FROM trk_project_members", |r| {
            let role_s: String = col(r, "role")?;
            s.apply(Op::ProjectMember(ProjectMembership {
                project: col(r, "project")?,
                user_id: UserId(col(r, "user_id")?),
                role: Role::parse(&role_s).map_err(|_| Error::Corrupt(format!("member role '{role_s}'")))?,
                updated_at: col(r, "updated_at")?,
            }));
            Ok(())
        })
        .await?;
        each(conn, "SELECT * FROM trk_api_keys ORDER BY api_key_id", |r| {
            let role_s: String = col(r, "role")?;
            s.apply(Op::ApiKey(ApiKeyRecord {
                id: ApiKeyId(col(r, "api_key_id")?),
                user_id: UserId(col(r, "user_id")?),
                name: col(r, "name")?,
                prefix: col(r, "prefix")?,
                key_hash: col(r, "key_hash")?,
                role: Role::parse(&role_s).map_err(|_| Error::Corrupt(format!("api key role '{role_s}'")))?,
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

    if let Ok(rows) = sqlx::query("SELECT next_ids FROM trk_instance WHERE id = 1 AND next_ids IS NOT NULL")
        .fetch_all(&mut *conn)
        .await
    {
        for r in &rows {
            s.apply(Op::Next(doc(r, "next_ids")?));
        }
    }

    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Mode, Store, StoreConfig};
    use trk_core::auth::{CreateUserRequest, hash_secret};

    #[tokio::test]
    async fn sqlite_v1_to_v2_upgrade_and_readonly_compat() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("catalog.db");
        std::fs::write(dir.path().join("store_id"), "legacy-v1-store\n").unwrap();

        // Create a pure schema v1 SQLite database (no `trk_users` / auth tables yet) with one project.
        let pool = connect_pool(&db_path, false, false).await.unwrap();
        let mut tx = begin_immediate(&pool).await.unwrap();
        for stmt in [
            "CREATE TABLE trk_schema_migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)",
            "CREATE TABLE trk_instance (id INTEGER PRIMARY KEY, epoch INTEGER NOT NULL, store_id TEXT, next_ids TEXT)",
            "INSERT INTO trk_instance (id, epoch, store_id) VALUES (1, 1, 'legacy-v1-store')",
        ] {
            sqlx::query(stmt).execute(&mut *tx).await.unwrap();
        }
        sqlx::Executor::execute(&mut *tx, sqlx::raw_sql(include_str!("schema_sqlite.sql"))).await.unwrap();
        sqlx::query("INSERT INTO trk_schema_migrations (version, applied_at) VALUES (1, 1000)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO trk_projects (project_id, org_id, slug, created_at) VALUES (1, 'local', 'legacy-proj', 1000)",
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        pool.close().await;

        // 1) Read-only open on a v1 catalog without auth tables must succeed without errors.
        let ro = load(&db_path, true).await.unwrap();
        assert_eq!(ro.store_id.as_deref(), Some("legacy-v1-store"));
        assert!(ro.state.project("legacy-proj").is_ok());
        assert!(ro.state.list_users().is_empty());
        ro.pool.close().await;

        // 2) Opening via Store::open runs migration v2 in place while preserving existing projects.
        let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::Sqlite, dir.path()) };
        let store = Store::open(cfg.clone()).await.unwrap();
        let projects = store.runs.list_projects().await.unwrap();
        assert!(projects.iter().any(|(p, _)| p.slug == "legacy-proj"));

        let u = store
            .runs
            .create_user(&CreateUserRequest {
                email: "upgraded@lab.ai".into(),
                name: Some("Upgraded".into()),
                role: Role::Admin,
                disabled: false,
            })
            .await
            .unwrap();
        let key_hash = hash_secret("trk_k_upgrade_test_secret_123456");
        store
            .runs
            .create_api_key(&ApiKeyRecord {
                id: ApiKeyId(0),
                user_id: u.id,
                name: "k".into(),
                prefix: "trk_k_upgrade".into(),
                key_hash: key_hash.clone(),
                role: Role::Admin,
                projects: vec![],
                created_at: 2_000,
                expires_at: None,
                last_used_at: None,
                revoked_at: None,
            })
            .await
            .unwrap();
        store.close().await.unwrap();
        drop(store);

        // 3) Reopen and verify both legacy project and post-upgrade auth state persisted at schema v2.
        let reopened = Store::open(cfg).await.unwrap();
        assert!(reopened.runs.list_projects().await.unwrap().iter().any(|(p, _)| p.slug == "legacy-proj"));
        assert_eq!(reopened.runs.get_user_by_email("upgraded@lab.ai").await.unwrap().unwrap().id, u.id);
        assert!(reopened.runs.find_api_key_by_hash(&key_hash).await.unwrap().is_some());
        reopened.close().await.unwrap();
    }
}
