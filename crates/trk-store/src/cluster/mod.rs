//! Mode 3: any number of nodes over one PostgreSQL catalog and one bucket.
//!
//! * **Segments** are written once to S3 ([`ObjectIo`]) and only then named in the manifest. Reads are
//!   coalesced `get_ranges` requests behind the same tile cache as in the other modes.
//! * **Batches** become durable in `trk_wal` ([`BatchLog`]) before they are acknowledged, since a node
//!   may lose its disk at any time. The transaction that commits a segment also forgets the batches
//!   in it.
//! * **Leases** decide who writes a run ([`Node`]). `lease_epoch` goes up whenever a run changes
//!   hands. Every commit compares it with the epoch the node was given, under a lock on the lease
//!   row, in the statement or transaction that does the write. A node that was paused, cut off or
//!   replaced can therefore not add anything, however late it wakes up.
//! * **The catalog** is held in memory by every node ([`Shared`]). Commits take turns on one row, and
//!   each leaves its changes in `trk_catalog_log` for the others.
//!
//! Every node answers queries for every run. Writes go to the node that holds the run's lease; the
//! others answer 503 with `Retry-After`, so a load balancer should route a run's writes to one node.

mod objects;

pub use objects::{AzureConfig, GcsConfig, ObjectIo, S3Config};

use crate::{
    catalog::{CommitOutcome, Journal, Missed, Op, RunHead, State, Turn, pg},
    engine::wal::{self, Body, Counters, Job, Outcome},
    events::EventBus,
    now_ms,
    traits::{LiveSummary, MetricStoreV4, RunStoreV4, SegmentPart},
};
use async_trait::async_trait;
use parking_lot::{Mutex, RwLock};
use pg::{begin, col, db};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool, postgres::PgListener};
use std::{
    sync::{
        Arc, Weak,
        atomic::{
            AtomicI64,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    time::Duration,
};
use tokio::sync::mpsc;
use trk_core::{
    Error, Result, RunId,
    float::Float,
    frame::{self, Frame},
};

/// The message of the [`Error::Conflict`] that a node gets for writing under a lease it has lost.
pub const FENCED: &str = "fenced: stale lease epoch";
/// Postgres schema of a cluster, unless the configuration names one. Mode 2 keeps `public`.
pub const DEFAULT_SCHEMA: &str = "trk_cluster";
/// How long a run stays with a node that has gone silent.
pub const LEASE_TTL: Duration = Duration::from_secs(15);
/// Commits kept for nodes that lag behind. One that missed more reads the tables again.
const LOG_ENTRIES: i64 = 10_000;
/// Larger commits, such as a seeded project, are not logged: the tables are read faster.
const LOG_BYTES: usize = 4 << 20;
const NOW: &str = "(extract(epoch FROM clock_timestamp()) * 1000)::BIGINT";

fn fenced() -> Error {
    Error::Conflict(FENCED.into())
}

#[derive(Clone, Copy, Debug)]
struct Held {
    epoch: i64,
    wrote_ms: i64,
}

/// This process as a member of the cluster: the runs it may write, and under which epoch.
pub struct Node {
    pool: PgPool,
    /// Never the same twice, so a restarted node waits for its former leases like any other.
    pub id: String,
    ttl: Duration,
    held: RwLock<FxHashMap<RunId, Held>>,
    /// Per-run acquisition locks so concurrent takeovers of distinct runs proceed in parallel while
    /// callers racing on the same run serialize until its state is loaded.
    acquiring: Mutex<FxHashMap<RunId, Weak<tokio::sync::Mutex<()>>>>,
    /// Newest entry of `trk_live` this node has read, by the clock of the database.
    live_ms: AtomicI64,
    exchanged_ms: AtomicI64,
    /// Runs committed to `trk_wal` waiting to be announced on `<schema>:live` by the trailing notifier.
    live_pending: Mutex<FxHashSet<RunId>>,
    live_wake: Arc<tokio::sync::Notify>,
}

/// Batches of a run that are not in a segment, and the revision up to which the rest are.
pub(crate) struct Tail {
    pub covered: i64,
    pub batches: Vec<TailBatch>,
}
pub(crate) struct TailBatch {
    pub revision: i64,
    pub received_ms: i64,
    pub frame: Option<Frame>,
}

/// [`LiveSummary`] as JSON, which has no NaN of its own.
#[derive(Serialize, Deserialize)]
struct Live {
    step: Option<i64>,
    ms: Option<i64>,
    latest: Vec<(String, Float)>,
    #[serde(default)]
    gone: Vec<String>,
}

fn ids(runs: impl IntoIterator<Item = RunId>) -> Vec<i64> {
    runs.into_iter().map(|r| r.0).collect()
}

impl Node {
    pub fn new(pool: PgPool, ttl: Duration) -> Self {
        let host = std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default();
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos());
        let salt = blake3::hash(format!("{nanos}/{}/{:p}", std::process::id(), &nanos).as_bytes());
        let id = format!("{}-{}-{}", host.trim(), std::process::id(), &salt.to_hex()[..8]);
        Self {
            pool,
            id,
            ttl,
            held: RwLock::default(),
            acquiring: Mutex::default(),
            live_ms: AtomicI64::new(0),
            exchanged_ms: AtomicI64::new(0),
            live_pending: Mutex::default(),
            live_wake: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub(crate) fn queue_live_notify(&self, runs: impl IntoIterator<Item = RunId>) {
        let mut pending = self.live_pending.lock();
        let before = pending.len();
        pending.extend(runs);
        if pending.len() > before || before > 0 {
            drop(pending);
            self.live_wake.notify_one();
        }
    }

    pub(crate) fn acquire_lock(&self, run: RunId) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.acquiring.lock();
        if let Some(lock) = map.get(&run).and_then(Weak::upgrade) {
            return lock;
        }
        if map.len() > 1024 {
            map.retain(|_, w| w.strong_count() > 0);
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        map.insert(run, Arc::downgrade(&lock));
        lock
    }

    pub fn holds(&self, run: RunId) -> bool {
        self.held.read().contains_key(&run)
    }
    pub fn held(&self) -> Vec<RunId> {
        self.held.read().keys().copied().collect()
    }
    pub(crate) fn epoch(&self, run: RunId) -> Option<i64> {
        self.held.read().get(&run).map(|h| h.epoch)
    }
    pub(crate) fn hold(&self, run: RunId, epoch: i64) {
        self.held.write().insert(run, Held { epoch, wrote_ms: now_ms() });
    }
    pub(crate) fn forget(&self, run: RunId) {
        self.held.write().remove(&run);
    }
    /// Forgets `run` only if this node still believes it holds `epoch`, avoiding clobbering a
    /// newly acquired replacement lease when stale work finishes late.
    pub(crate) fn forget_if(&self, run: RunId, epoch: i64) {
        let mut held = self.held.write();
        if held.get(&run).is_some_and(|h| h.epoch == epoch) {
            held.remove(&run);
        }
    }
    /// Runs nobody has written since `before`.
    pub(crate) fn idle(&self, before: i64) -> Vec<RunId> {
        self.held.read().iter().filter(|(_, h)| h.wrote_ms < before).map(|(run, _)| *run).collect()
    }

    /// Takes the run unless another node's lease on it is still good. The epoch goes up unless the
    /// lease was this owner's already. Serialized against unleased `Node::check` commits via a
    /// schema-scoped transaction advisory lock so first-time acquisition cannot race with an
    /// `Exact(None)` fence.
    async fn lease(&self, run: RunId, owner: &str, ttl: Duration) -> Result<Option<i64>> {
        let mut tx = begin(&self.pool).await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':lease:' || $1::text, 0))")
            .bind(run.0)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        let sql = format!(
            "INSERT INTO trk_run_leases AS l (run_id, owner_id, lease_epoch, expires_at_ms) \
             VALUES ($1, $2, 1, {NOW} + $3) \
             ON CONFLICT (run_id) DO UPDATE SET \
                 lease_epoch = l.lease_epoch + CASE WHEN l.owner_id = $2 AND l.expires_at_ms > {NOW} THEN 0 ELSE 1 END, \
                 owner_id = $2, expires_at_ms = {NOW} + $3 \
             WHERE l.owner_id = $2 OR l.expires_at_ms <= {NOW} \
             RETURNING lease_epoch"
        );
        let epoch = sqlx::query_scalar(&sql)
            .bind(run.0)
            .bind(owner)
            .bind(ttl.as_millis() as i64)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(epoch)
    }

    /// The epoch under which this node may now write the run.
    pub(crate) async fn acquire(&self, run: RunId) -> Result<i64> {
        let epoch = self.lease(run, &self.id, self.ttl).await?;
        epoch.ok_or_else(|| Error::Unavailable(format!("run {run} is written by another node; retry there")))
    }

    /// Hands a run back, unless somebody has written it since `before`.
    pub(crate) async fn release(&self, run: RunId, before: i64) -> Result<()> {
        let epoch = {
            let mut held = self.held.write();
            let Some(h) = held.get(&run).copied().filter(|h| h.wrote_ms < before) else { return Ok(()) };
            // Forgotten first: from here on a write has to ask for the run again.
            held.remove(&run);
            h.epoch
        };
        self.expire(run, epoch).await
    }

    /// Releases every lease held by this node in one batched SQL statement, locking lease rows in
    /// `run_id` order to match [`Self::renew`].
    pub(crate) async fn release_all(&self) -> Result<()> {
        let mut drained: Vec<(i64, i64)> = {
            let mut held = self.held.write();
            held.drain().map(|(run, h)| (run.0, h.epoch)).collect()
        };
        if drained.is_empty() {
            return Ok(());
        }
        drained.sort_unstable_by_key(|(run, _)| *run);
        let (runs, epochs): (Vec<i64>, Vec<i64>) = drained.into_iter().unzip();
        let sql = "WITH l AS (SELECT run_id, lease_epoch FROM trk_run_leases WHERE run_id = ANY($1) ORDER BY run_id FOR UPDATE) \
                   UPDATE trk_run_leases t SET expires_at_ms = 0 \
                   FROM l JOIN unnest($1::bigint[], $2::bigint[]) AS mine(run_id, epoch) \
                     ON mine.run_id = l.run_id AND mine.epoch = l.lease_epoch \
                   WHERE t.run_id = l.run_id";
        sqlx::query(sql).bind(runs).bind(epochs).execute(&self.pool).await.map(drop).map_err(db)
    }

    async fn expire(&self, run: RunId, epoch: i64) -> Result<()> {
        sqlx::query("UPDATE trk_run_leases SET expires_at_ms = 0 WHERE run_id = $1 AND lease_epoch = $2")
            .bind(run.0)
            .bind(epoch)
            .execute(&self.pool)
            .await
            .map(drop)
            .map_err(db)
    }

    /// Extends every lease and returns the runs that another node has taken meanwhile.
    pub(crate) async fn renew(&self) -> Result<Vec<RunId>> {
        let held: Vec<(i64, i64)> = self.held.read().iter().map(|(run, h)| (run.0, h.epoch)).collect();
        if held.is_empty() {
            return Ok(vec![]);
        }
        let (runs, epochs): (Vec<i64>, Vec<i64>) = held.iter().copied().unzip();
        // Locks are taken in the order of ids here and wherever several leases are checked.
        let sql = format!(
            "WITH l AS (SELECT run_id, lease_epoch FROM trk_run_leases WHERE run_id = ANY($1) ORDER BY run_id FOR UPDATE) \
             UPDATE trk_run_leases t SET expires_at_ms = {NOW} + $3 \
             FROM l JOIN unnest($1::bigint[], $2::bigint[]) AS mine(run_id, epoch) \
               ON mine.run_id = l.run_id AND mine.epoch = l.lease_epoch \
             WHERE t.run_id = l.run_id RETURNING t.run_id"
        );
        let query = sqlx::query_scalar::<_, i64>(&sql).bind(runs).bind(epochs).bind(self.ttl.as_millis() as i64);
        let kept: FxHashSet<i64> = query.fetch_all(&self.pool).await.map_err(db)?.into_iter().collect();
        let mut lost = vec![];
        let mut map = self.held.write();
        for (run, epoch) in held.into_iter().filter(|h| !kept.contains(&h.0)) {
            // It may have been acquired anew since.
            if map.get(&RunId(run)).is_some_and(|h| h.epoch == epoch) {
                map.remove(&RunId(run));
                lost.push(RunId(run));
            }
        }
        Ok(lost)
    }

    /// What was committed after `applied` and is not in a segment.
    pub(crate) async fn tail(&self, run: RunId, applied: i64) -> Result<Tail> {
        // One statement, so that the head and the batches belong to the same moment.
        let sql = "SELECT h.covered, w.revision, w.received_ms, w.frame \
                   FROM (SELECT COALESCE((SELECT covered_rev FROM trk_heads WHERE run_id = $1), 0) AS covered) h \
                   LEFT JOIN trk_wal w ON w.run_id = $1 AND w.revision > $2 ORDER BY w.revision";
        let rows = sqlx::query(sql).bind(run.0).bind(applied).fetch_all(&self.pool).await.map_err(db)?;
        let mut tail = Tail { covered: 0, batches: vec![] };
        for r in &rows {
            tail.covered = col(r, "covered")?;
            let Some(revision) = col::<Option<i64>>(r, "revision")? else { continue };
            let frame = col::<Option<&[u8]>>(r, "frame")?.map(frame::decode_stored).transpose();
            let frame = frame.map_err(|e| Error::Corrupt(format!("batch {revision} of run {run}: {e}")))?;
            tail.batches.push(TailBatch { revision, received_ms: col(r, "received_ms")?, frame });
        }
        Ok(tail)
    }

    /// Tells the other nodes the newest values of these runs (fenced atomically in SQL by each
    /// run's originating `lease_epoch`) and returns what they told, at most every two seconds.
    pub(crate) async fn exchange(&self, told: Vec<(RunId, i64, LiveSummary)>) -> Result<Vec<(RunId, LiveSummary)>> {
        if !told.is_empty() {
            let (mut runs, mut epochs, mut live) =
                (Vec::with_capacity(told.len()), Vec::with_capacity(told.len()), Vec::with_capacity(told.len()));
            for (run, epoch, l) in told {
                let latest = l.latest.into_iter().map(|(name, v)| (name, Float(v))).collect();
                let entry = Live { step: l.last_step, ms: l.last_visible_ms, latest, gone: l.gone };
                runs.push(run.0);
                epochs.push(epoch);
                live.push(serde_json::to_string(&entry).unwrap_or_default());
            }
            let sql = format!(
                "WITH mine AS (SELECT run_id, lease_epoch FROM trk_run_leases WHERE run_id = ANY($1) \
                               ORDER BY run_id FOR SHARE) \
                 INSERT INTO trk_live (run_id, live, updated_ms) \
                 SELECT t.run_id, t.live::jsonb, {NOW} \
                 FROM unnest($1::bigint[], $2::bigint[], $3::text[]) AS t(run_id, epoch, live) \
                 JOIN mine ON mine.run_id = t.run_id AND mine.lease_epoch = t.epoch \
                 ON CONFLICT (run_id) DO UPDATE SET live = EXCLUDED.live, updated_ms = EXCLUDED.updated_ms"
            );
            sqlx::query(&sql).bind(runs).bind(epochs).bind(live).execute(&self.pool).await.map_err(db)?;
        }
        let now = now_ms();
        if now - self.exchanged_ms.load(Relaxed) < 2_000 {
            return Ok(vec![]);
        }
        self.exchanged_ms.store(now, Relaxed);
        // A second of overlap covers statements that were still running when this last looked.
        let sql = "SELECT run_id, live, updated_ms FROM trk_live WHERE updated_ms > $1 - 1000 AND run_id <> ALL($2)";
        let rows = sqlx::query(sql)
            .bind(self.live_ms.load(Relaxed))
            .bind(ids(self.held()))
            .fetch_all(&self.pool)
            .await
            .map_err(db)?;
        let mut heard = vec![];
        for r in &rows {
            self.live_ms.fetch_max(col(r, "updated_ms")?, Relaxed);
            let sqlx::types::Json(l) = col::<sqlx::types::Json<Live>>(r, "live")?;
            let latest = l.latest.into_iter().map(|(name, v)| (name, v.0)).collect();
            let (last_step, last_visible_ms, gone) = (l.step, l.ms, l.gone);
            let live = LiveSummary { last_step, last_visible_ms, latest, gone, ..LiveSummary::default() };
            heard.push((RunId(col(r, "run_id")?), live));
        }
        Ok(heard)
    }

    /// Fails unless every run these changes touch is this node's, or was never anybody's.
    /// When `fence` is `Some((run, expected))`, `run` must match that exact lease state in
    /// PostgreSQL (`Some(e)` requires epoch `e`; `None` requires never leased) even if this node
    /// acquired or re-acquired the run under a newer epoch meanwhile.
    async fn check(&self, tx: &mut PgConnection, ops: &[Op], fence: Option<(RunId, Option<i64>)>) -> Result<()> {
        let (mut strict, mut lenient, mut purged) = (FxHashSet::default(), FxHashSet::default(), FxHashSet::default());
        for op in ops {
            match op {
                Op::Part(SegmentPart { run, .. }) | Op::Head { run, .. } => drop(strict.insert(*run)),
                Op::Receipts(b) => drop(strict.insert(b.run)),
                // A profile or a file of rollouts can come through any node: it replaces nothing that a
                // lease protects. But one that believes it holds the lease has to be right.
                Op::Table(t) => drop(lenient.insert(t.run)),
                Op::ConsoleChunk(c) => drop(lenient.insert(c.run)),
                Op::Purge { runs } => purged.extend(runs.iter().copied()),
                _ => {}
            }
        }
        if let Some((run, _)) = fence {
            strict.insert(run);
        }
        lenient.retain(|run| !strict.contains(run) && self.holds(*run));
        let runs: Vec<RunId> = strict.into_iter().chain(lenient).filter(|r| !purged.contains(r)).collect();
        if runs.is_empty() {
            return Ok(());
        }
        let expected_for = |run: RunId| match fence {
            Some((r, epoch)) if r == run => epoch,
            _ => self.epoch(run),
        };
        // `SELECT ... FOR SHARE` only locks existing rows. For runs expected to have no lease row
        // yet (`None`), take shared transaction advisory locks before reading `trk_run_leases` so a
        // concurrent first-time `Node::lease` (which takes the matching exclusive lock) cannot
        // insert and commit before this transaction finishes.
        let unleased: Vec<i64> = runs.iter().copied().filter(|r| expected_for(*r).is_none()).map(|r| r.0).collect();
        if !unleased.is_empty() {
            let lock_sql = "SELECT pg_advisory_xact_lock_shared(k) \
                            FROM (SELECT DISTINCT hashtextextended(current_schema() || ':lease:' || r::text, 0) AS k \
                                  FROM unnest($1::bigint[]) AS r ORDER BY k) keys";
            sqlx::query(lock_sql).bind(unleased).execute(&mut *tx).await.map_err(db)?;
        }
        // The lock keeps existing leases where they are until this commit is through.
        let sql = "SELECT run_id, lease_epoch FROM trk_run_leases WHERE run_id = ANY($1) ORDER BY run_id FOR SHARE";
        let rows: Vec<(i64, i64)> =
            sqlx::query_as(sql).bind(ids(runs.iter().copied())).fetch_all(tx).await.map_err(db)?;
        let epochs: FxHashMap<i64, i64> = rows.into_iter().collect();
        if runs.iter().all(|run| epochs.get(&run.0).copied() == expected_for(*run)) { Ok(()) } else { Err(fenced()) }
    }
}

// ----------------------------------------------------------------------------------- commit log

/// Group commit into `trk_wal`. While one statement is on its way, new batches queue up and share the
/// next.
pub(crate) struct BatchLog {
    node: Arc<Node>,
    queue: mpsc::UnboundedSender<Job>,
}

impl BatchLog {
    /// The task ends once this is dropped and everything in the queue is committed.
    pub fn start(node: Arc<Node>, counters: Arc<Counters>, events: Arc<EventBus>) -> Self {
        let (queue, mut jobs) = mpsc::unbounded_channel();
        let own = node.clone();
        tokio::spawn(async move {
            while let Some(first) = jobs.recv().await {
                commit(&own, &counters, &events, wal::group(first, || jobs.try_recv().ok())).await;
            }
        });
        Self { node, queue }
    }

    pub fn submit(&self, job: Job) -> Result<()> {
        // Nobody lets go of a run while a batch for it is on its way.
        if let Some(h) = self.node.held.write().get_mut(&job.hot.run) {
            h.wrote_ms = now_ms();
        }
        self.queue.send(job).map_err(|_| Error::Unavailable("the store is shutting down".into()))
    }
}

/// Minimum gap between cross-pod `<schema>:live` WAL notifications emitted by one node.
const LIVE_NOTIFY_MS: i64 = 150;

async fn commit(node: &Node, counters: &Counters, events: &EventBus, group: Vec<Job>) {
    // Their run was let go of or re-acquired under a different lease epoch while they waited.
    let (group, late): (Vec<Job>, Vec<Job>) = group
        .into_iter()
        .partition(|j| j.epoch.is_some() && j.epoch == node.epoch(j.hot.run) && !j.hot.stale.load(Acquire));
    for mut job in late {
        drop(job._permit.take());
        let _ = job.reply.send(Err(Error::Unavailable("the run is moving to another node; retry".into())));
    }
    let now = now_ms();
    let outcomes = wal::assign(&group);
    let (mut runs, mut revisions, mut epochs, mut frames) = (vec![], vec![], vec![], vec![]);
    let mut sent: FxHashMap<RunId, i64> = FxHashMap::default();
    for (job, outcome) in group.iter().zip(&outcomes) {
        let Outcome::Write(revision) = outcome else { continue };
        let run = job.hot.run;
        *sent.entry(run).or_default() += 1;
        runs.push(run.0);
        revisions.push(*revision);
        epochs.push(job.epoch.unwrap_or(-1));
        frames.push(if let Body::Batch { frame, .. } = &job.body { Some(&frame[..]) } else { None });
    }
    let mut stored: FxHashMap<RunId, i64> = FxHashMap::default();
    let mut failure = None;
    if !sent.is_empty() {
        // Checking the epoch and storing the batch are one statement. A takeover either waits for
        // it and then finds the batch, or comes first and leaves nothing to join with.
        let sql = "WITH mine AS (SELECT run_id, lease_epoch FROM trk_run_leases WHERE run_id = ANY($1) \
                                 ORDER BY run_id FOR SHARE), \
                   stored AS (INSERT INTO trk_wal (run_id, revision, lease_epoch, received_ms, frame) \
                              SELECT b.run_id, b.revision, b.epoch, $4, b.frame \
                              FROM unnest($1::bigint[], $2::bigint[], $3::bigint[], $5::bytea[]) \
                                AS b(run_id, revision, epoch, frame) \
                              JOIN mine ON mine.run_id = b.run_id AND mine.lease_epoch = b.epoch \
                              RETURNING run_id) \
                   SELECT run_id, count(*) FROM stored GROUP BY run_id";
        let query = sqlx::query_as::<_, (i64, i64)>(sql).bind(runs).bind(revisions).bind(epochs).bind(now).bind(frames);
        match query.fetch_all(&node.pool).await {
            Ok(rows) => stored.extend(rows.into_iter().map(|(run, n)| (RunId(run), n))),
            Err(e) => {
                failure = Some(db(e));
                // The connection may have died after the commit. What is in the table decides, so
                // the runs are loaded again before anything else is written to them.
                group.iter().for_each(|j| j.hot.stale.store(true, Release));
            }
        }
        counters.commits.fetch_add(1, Relaxed);
        {
            let mut held = node.held.write();
            for run in stored.keys() {
                if let Some(h) = held.get_mut(run) {
                    h.wrote_ms = now;
                }
            }
        }
        // Queue trailing coalesced `<schema>:live` wakeup off the hot ingest ack path.
        if !stored.is_empty() {
            node.queue_live_notify(stored.keys().copied());
        }
    }
    wal::settle(group, outcomes, counters, events, now, |run| match &failure {
        Some(_) => Err(Error::Unavailable("the commit log is unavailable".into())),
        None if stored.get(&run) != sent.get(&run) => Err(fenced()),
        None => Ok(()),
    });
}

// -------------------------------------------------------------------------------------- catalog

/// The journal of a catalog that many nodes write.
pub(crate) struct Shared {
    node: Arc<Node>,
    /// The last commit that is in memory.
    seen: AtomicI64,
    read_only: bool,
}

/// `(sequence number, encoded changes)`.
type Entry = (i64, Option<Vec<u8>>);

impl Shared {
    /// Reads the whole catalog as of one commit.
    pub async fn load(node: Arc<Node>, read_only: bool) -> Result<(Self, State)> {
        let mut tx = begin(&node.pool).await?;
        snapshot(&mut tx).await?;
        let seen = AtomicI64::new(newest(&mut tx, "").await?);
        let state = pg::read_state(&mut tx).await?;
        drop(tx);
        Ok((Self { node, seen, read_only }, state))
    }

    async fn fetch(&self, tx: &mut PgConnection, newest: i64) -> Result<Missed> {
        let seen = self.seen.load(Relaxed);
        if newest == seen {
            return Ok(Missed::Nothing);
        }
        let sql = "SELECT seq, ops FROM trk_catalog_log WHERE seq > $1 AND seq <= $2 ORDER BY seq";
        let rows: Vec<Entry> = sqlx::query_as(sql).bind(seen).bind(newest).fetch_all(&mut *tx).await.map_err(db)?;
        let complete = rows.len() as i64 == newest - seen && rows.iter().all(|r| r.1.is_some());
        let missed = if complete {
            let mut all = vec![];
            for (seq, ops) in &rows {
                all.extend(unpack(ops.as_deref().unwrap_or_default(), *seq)?);
            }
            Missed::Ops(all)
        } else {
            Missed::Everything(Box::new(pg::read_state(tx).await?))
        };
        self.seen.store(newest, Relaxed);
        Ok(missed)
    }
}

async fn snapshot(tx: &mut PgConnection) -> Result<()> {
    let sql = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY";
    sqlx::query(sql).execute(tx).await.map(drop).map_err(db)
}

async fn newest(tx: &mut PgConnection, lock: &str) -> Result<i64> {
    sqlx::query_scalar(&format!("SELECT catalog_seq FROM trk_instance {lock}")).fetch_one(tx).await.map_err(db)
}

fn pack(ops: &[Op]) -> Option<Vec<u8>> {
    let text = serde_json::to_vec(ops).ok()?;
    if text.len() > LOG_BYTES { None } else { zstd::bulk::compress(&text, 1).ok() }
}

fn unpack(data: &[u8], seq: i64) -> Result<Vec<Op>> {
    let text = zstd::bulk::decompress(data, LOG_BYTES).map_err(|_| Error::Corrupt(format!("catalog entry {seq}")))?;
    serde_json::from_slice(&text).map_err(|e| {
        tracing::error!("catalog entry {seq}: {e}");
        Error::Unsupported("another node runs a newer trk; upgrade this one".into())
    })
}

#[async_trait]
impl Journal for Shared {
    fn shared(&self) -> bool {
        true
    }

    async fn turn(&self) -> Result<Option<Turn>> {
        if self.read_only {
            return Err(Error::Unsupported("the store is open read-only".into()));
        }
        // Read missed commits without locking `trk_instance` globally so planning and no-op
        // idempotent checks never contend with other nodes.
        let mut conn = self.node.pool.acquire().await.map_err(db)?;
        let expected_seq = newest(&mut conn, "").await?;
        let missed = if expected_seq == self.seen.load(Relaxed) {
            Missed::Nothing
        } else {
            drop(conn);
            let mut tx = begin(&self.node.pool).await?;
            snapshot(&mut tx).await?;
            let newest = newest(&mut tx, "").await?;
            let missed = self.fetch(&mut tx, newest).await?;
            return Ok(Some(Turn { expected_seq: newest, missed }));
        };
        Ok(Some(Turn { expected_seq, missed }))
    }

    async fn commit(&self, turn: Option<Turn>, ops: Arc<Vec<Op>>) -> Result<()> {
        match self.try_commit_fenced(turn, ops, None).await? {
            CommitOutcome::Committed => Ok(()),
            CommitOutcome::Retry(_) => Err(Error::Conflict("shared catalog changed during commit".into())),
        }
    }

    async fn verify_fence(&self, _turn: Option<Turn>, fence: (RunId, Option<i64>)) -> Result<()> {
        let mut tx = begin(&self.node.pool).await?;
        self.node.check(&mut tx, &[], Some(fence)).await
    }

    async fn try_commit_fenced(
        &self,
        turn: Option<Turn>,
        ops: Arc<Vec<Op>>,
        fence: Option<(RunId, Option<i64>)>,
    ) -> Result<CommitOutcome> {
        let Some(Turn { expected_seq, .. }) = turn else {
            return Err(Error::Unavailable("a shared catalog commits in turns".into()));
        };
        let mut tx = begin(&self.node.pool).await?;
        let current = newest(&mut tx, "FOR UPDATE").await?;
        if current != expected_seq {
            let missed = self.fetch(&mut tx, current).await?;
            drop(tx);
            return Ok(CommitOutcome::Retry(missed));
        }
        self.node.check(&mut tx, &ops, fence).await?;
        pg::write_ops(&mut tx, &ops).await?;
        let heads = ops.iter().filter_map(|op| match op {
            Op::Head { run, head: RunHead { covered_rev, .. } } => Some((run.0, *covered_rev)),
            _ => None,
        });
        let (runs, covered): (Vec<i64>, Vec<i64>) = heads.unzip();
        if !runs.is_empty() {
            let sql = "DELETE FROM trk_wal w USING unnest($1::bigint[], $2::bigint[]) AS h(run_id, covered) \
                       WHERE w.run_id = h.run_id AND w.revision <= h.covered";
            sqlx::query(sql).bind(runs).bind(covered).execute(&mut *tx).await.map_err(db)?;
        }
        let sql = "UPDATE trk_instance SET catalog_seq = catalog_seq + 1 RETURNING catalog_seq";
        let seq: i64 = sqlx::query_scalar(sql).fetch_one(&mut *tx).await.map_err(db)?;
        sqlx::query("INSERT INTO trk_catalog_log (seq, ops) VALUES ($1, $2)")
            .bind(seq)
            .bind(pack(&ops))
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        if seq % 64 == 0 {
            sqlx::query("DELETE FROM trk_catalog_log WHERE seq <= $1")
                .bind(seq - LOG_ENTRIES)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
        sqlx::query("SELECT pg_notify(current_schema(), $1)")
            .bind(&self.node.id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)?;
        // Had the answer got lost, this commit would come back as one that was missed.
        self.seen.store(seq, Relaxed);
        Ok(CommitOutcome::Committed)
    }

    async fn missed(&self) -> Result<Missed> {
        let mut conn = self.node.pool.acquire().await.map_err(db)?;
        if newest(&mut conn, "").await? == self.seen.load(Relaxed) {
            return Ok(Missed::Nothing);
        }
        drop(conn);
        let mut tx = begin(&self.node.pool).await?;
        snapshot(&mut tx).await?;
        let newest = newest(&mut tx, "").await?;
        self.fetch(&mut tx, newest).await
    }

    async fn lease(&self, run: RunId, owner: &str, ttl: Duration) -> Result<Option<i64>> {
        if self.read_only {
            return Err(Error::Unsupported("the store is open read-only".into()));
        }
        match self.node.lease(run, owner, ttl).await? {
            Some(epoch) => {
                self.node.hold(run, epoch);
                Ok(Some(epoch))
            }
            None => Err(Error::Conflict(format!("run {run} is leased by another node"))),
        }
    }

    async fn release(&self, run: RunId, _owner: &str, epoch: i64) -> Result<Option<()>> {
        if self.node.epoch(run) == Some(epoch) {
            self.node.forget(run);
        }
        self.node.expire(run, epoch).await.map(Some)
    }

    async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1").execute(&self.node.pool).await.map(drop).map_err(db)
    }
}

/// Coalesces `trk_wal` commit notifications into trailing `<schema>:live` `pg_notify` calls
/// spaced by at least `LIVE_NOTIFY_MS` (150 ms), so the final commit in any burst is never lost
/// and the hot ingest commit path never awaits `pg_notify`.
pub(crate) async fn notify_live_loop(node: Weak<Node>) {
    loop {
        let wake = {
            let Some(n) = node.upgrade() else { return };
            n.live_wake.clone()
        };
        wake.notified().await;
        loop {
            let Some(n) = node.upgrade() else { return };
            let batch: Vec<RunId> = n.live_pending.lock().drain().collect();
            if batch.is_empty() {
                break;
            }
            let payload = if batch.len() > 200 {
                "*".to_owned()
            } else {
                batch.iter().map(|r| r.0.to_string()).collect::<Vec<_>>().join(",")
            };
            if sqlx::query("SELECT pg_notify(current_schema() || ':live', $1)")
                .bind(payload)
                .execute(&n.pool)
                .await
                .is_err()
            {
                // Transient DB hiccup: put the batch back so the next wakeup retries it.
                n.live_pending.lock().extend(batch);
            }
            drop(n);
            tokio::time::sleep(Duration::from_millis(LIVE_NOTIFY_MS as u64)).await;
        }
    }
}

/// Applies the commits of other nodes as they are announced, and asks every other second in case an
/// announcement got lost.
pub(crate) async fn listen(runs: Weak<dyn RunStoreV4>, metrics: Weak<dyn MetricStoreV4>, pool: PgPool) {
    let mut listener = None;
    loop {
        if listener.is_none() {
            listener = subscribe(&pool).await.inspect_err(|e| tracing::warn!("cannot listen for changes: {e}")).ok();
        }
        let wait = Duration::from_secs(2);
        let mut live_payload: Option<String> = None;
        match &mut listener {
            Some(l) => match tokio::time::timeout(wait, l.recv()).await {
                Ok(Ok(note)) => {
                    if note.channel().ends_with(":live") {
                        live_payload = Some(note.payload().to_owned());
                    }
                }
                Ok(Err(e)) => {
                    tracing::warn!("stopped hearing of changes: {e}");
                    listener = None;
                }
                Err(_) => {}
            },
            None => tokio::time::sleep(wait).await,
        }
        let Some(runs) = runs.upgrade() else { return };
        if let Some(payload) = live_payload {
            if let Some(metrics) = metrics.upgrade() {
                let ids: Vec<RunId> = if payload == "*" {
                    vec![]
                } else {
                    payload.split(',').filter_map(|s| s.parse::<i64>().ok().map(RunId)).collect()
                };
                metrics.notify_remote(&ids).await;
            }
            continue;
        }
        if let Err(e) = runs.sync_changed().await {
            tracing::warn!("could not read what other nodes changed: {e}");
        }
    }
}

async fn subscribe(pool: &PgPool) -> sqlx::Result<PgListener> {
    let channel: String = sqlx::query_scalar("SELECT current_schema()::text").fetch_one(pool).await?;
    let mut listener = PgListener::connect_with(pool).await?;
    listener.listen(&channel).await?;
    listener.listen(&format!("{channel}:live")).await?;
    Ok(listener)
}

/// Gives the cluster its identity, which is also where its objects live in the bucket.
pub(crate) async fn store_id(pool: &PgPool, new: Option<&str>) -> Result<String> {
    let id: Option<String> = match new {
        Some(new) => {
            let sql = "UPDATE trk_instance SET store_id = COALESCE(store_id, $1) RETURNING store_id";
            sqlx::query_scalar(sql).bind(new).fetch_one(pool).await.map_err(db)?
        }
        None => {
            let sql = "SELECT to_regclass('trk_instance') IS NOT NULL";
            let exists: bool = sqlx::query_scalar(sql).fetch_one(pool).await.map_err(db)?;
            if exists {
                sqlx::query_scalar("SELECT store_id FROM trk_instance").fetch_one(pool).await.map_err(db)?
            } else {
                None
            }
        }
    };
    id.ok_or_else(|| {
        Error::NotFound("this database holds no cluster yet; start one with `trk serve --mode cluster`".into())
    })
}

/// Whether the cluster has a bucket already. From then on it accepts no other.
pub(crate) async fn bound(pool: &PgPool) -> Result<bool> {
    sqlx::query_scalar("SELECT bound FROM trk_instance").fetch_one(pool).await.map_err(db)
}

/// Ties the cluster to a bucket. `mark` looks for the cluster's marker there, may put it if nothing is
/// bound yet, and returns whether it is there now. Nodes that start at once do this one by one, so
/// only the first can choose a bucket.
pub(crate) async fn bind<F>(pool: &PgPool, mark: impl FnOnce(bool) -> F) -> Result<bool>
where
    F: Future<Output = Result<bool>>,
{
    let mut tx = begin(pool).await?;
    let sql = "SELECT bound FROM trk_instance FOR UPDATE";
    let bound: bool = sqlx::query_scalar(sql).fetch_one(&mut *tx).await.map_err(db)?;
    let marked = mark(!bound).await?;
    if marked && !bound {
        sqlx::query("UPDATE trk_instance SET bound = TRUE").execute(&mut *tx).await.map_err(db)?;
        tx.commit().await.map_err(db)?;
    }
    Ok(marked)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Next;

    #[test]
    fn a_node_that_does_not_know_of_cleared_metrics_reports_none() {
        let l: Live = serde_json::from_str(r#"{"step":3,"ms":null,"latest":[["loss",0.5]]}"#).unwrap();
        assert_eq!((l.step, l.latest.len(), l.gone.len()), (Some(3), 1, 0));
    }

    #[test]
    fn catalog_entries_survive_the_log() {
        let next = Next { run: 9, ..Next::default() };
        let ops = vec![Op::Next(next), Op::Purge { runs: vec![RunId(4)] }];
        let back = unpack(&pack(&ops).unwrap(), 1).unwrap();
        assert_eq!(format!("{back:?}"), format!("{ops:?}"));
        assert!(unpack(b"junk", 1).is_err());
        // Too large to be worth replaying.
        assert!(pack(&[Op::Purge { runs: vec![RunId(i64::MAX); 1 << 20] }]).is_none());
    }
}
