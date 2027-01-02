//! `RunStoreV4` for every mode: shared rules in [`state`], persistence in a [`Journal`].
//!
//! With several nodes over one catalog, each keeps the whole of it in memory. A node waits for its
//! turn, applies what the others committed since, and only then plans its own change. All of them
//! thus go through the same states in the same order.

pub mod file;
pub mod pg;
#[cfg(feature = "sqlite")]
pub mod sqlite;
pub mod state;

use crate::traits::*;
use async_trait::async_trait;
use parking_lot::RwLock;
pub use state::{LIVE_SAMPLE, Lease, LineageRef, Next, Op, Replaced, RunGraph, RunHead, State};
use std::{collections::HashMap, fs::File, sync::Arc, time::Duration};
use trk_core::{
    AttemptRecord, Error, Event, GlobalAttemptId, MetricDef, MetricSpec, ProjectId, ProjectRecord, Result, RunId,
    RunRecordV4, RunState, SchemaOrPlacementSpec, Version, WriterId, WriterRecord, WriterSpec,
    api::{PatchRun, RunsTableQuery},
    artifact::{
        ArtifactDetail, ArtifactSummary, ArtifactVersionId, BlobRecord, CreateArtifact, PatchArtifact, SweepRecord,
    },
    auth::{
        ApiKeyId, ApiKeyRecord, CreateUserRequest, PatchUserRequest, ProjectMembership, Role, SessionRecord, UserId,
        UserRecord,
    },
};

/// What other nodes changed.
pub enum Missed {
    Nothing,
    Ops(Vec<Op>),
    /// Too much to list, so here is all of it.
    Everything(Box<State>),
}

/// Optimistic turn token for a shared catalog write.
///
/// Reading missed commits happens without holding the global `trk_instance` lock; the commit
/// verifies `expected_seq` under lock and asks [`Catalog::write`] to re-plan if another node
/// committed in between.
pub struct Turn {
    pub expected_seq: i64,
    pub missed: Missed,
}

/// Result of a journal commit attempt.
pub enum CommitOutcome {
    Committed,
    /// Another node advanced the shared catalog before we acquired the commit lock; apply these
    /// missed changes and re-plan.
    Retry(Missed),
}

/// Commits a list of upserts atomically. Returning `Ok` means they survive a crash.
#[async_trait]
pub trait Journal: Send + Sync {
    /// Reads any missed remote changes before planning a write. `None` when nobody else can write.
    async fn turn(&self) -> Result<Option<Turn>> {
        Ok(None)
    }
    async fn commit(&self, turn: Option<Turn>, ops: Arc<Vec<Op>>) -> Result<()>;
    /// Optimistic fenced commit hook; shared journals verify `expected_seq` under lock and enforce
    /// `fence` `(run, expected_epoch)` inside the same database transaction (`Some(e)` requires epoch
    /// `e`; `None` requires the run to have never been leased). Non-cluster journals ignore `fence`.
    async fn try_commit_fenced(
        &self,
        turn: Option<Turn>,
        ops: Arc<Vec<Op>>,
        _fence: Option<(RunId, Option<i64>)>,
    ) -> Result<CommitOutcome> {
        self.commit(turn, ops).await?;
        Ok(CommitOutcome::Committed)
    }
    /// Asserts that `fence` `(run, expected_epoch)` still matches PostgreSQL's lease state when
    /// planning produced no catalog operations. Non-cluster journals may verify instance fencing.
    async fn verify_fence(&self, _turn: Option<Turn>, _fence: (RunId, Option<i64>)) -> Result<()> {
        Ok(())
    }
    /// Whether other nodes write to the same catalog.
    fn shared(&self) -> bool {
        false
    }
    /// What other nodes committed since the last turn or the last call.
    async fn missed(&self) -> Result<Missed> {
        Ok(Missed::Nothing)
    }
    /// Takes or renews a lease where all nodes see it. `None` leaves it to the catalog in memory.
    async fn lease(&self, _run: RunId, _owner: &str, _ttl: Duration) -> Result<Option<i64>> {
        Ok(None)
    }
    async fn release(&self, _run: RunId, _owner: &str, _epoch: i64) -> Result<Option<()>> {
        Ok(None)
    }
    /// Called after each commit with the applied state; Mode 1 compacts its log here.
    async fn applied(&self, _state: &RwLock<State>) -> Result<()> {
        Ok(())
    }
    /// Current time from the authority that judges leases.
    async fn now_ms(&self) -> Result<i64> {
        Ok(crate::now_ms())
    }
    async fn ping(&self) -> Result<()>;
}

/// Refuses writes: used to inspect a store that a server may be running on.
pub struct ReadOnly;

#[async_trait]
impl Journal for ReadOnly {
    async fn commit(&self, _: Option<Turn>, _: Arc<Vec<Op>>) -> Result<()> {
        Err(Error::Unsupported("the store is open read-only".into()))
    }
    async fn ping(&self) -> Result<()> {
        Ok(())
    }
}

struct Inner {
    state: RwLock<State>,
    journal: Box<dyn Journal>,
    events: RwLock<Option<Arc<crate::events::EventBus>>>,
    /// Keeps other writers out of the data directory for as long as anything here can still commit:
    /// a handle somebody kept after the store was dropped, or a commit whose caller went away.
    _lock: Option<File>,
}

impl Inner {
    fn take(&self, missed: Missed) {
        let bus = self.events.read().clone();
        match missed {
            Missed::Nothing => {}
            Missed::Ops(ops) => {
                let emitted = {
                    let mut state = self.state.write();
                    let mut touched_runs: Vec<(RunId, bool, bool)> = vec![];
                    let mut heartbeats: Vec<RunId> = vec![];
                    let mut run_events: Vec<RunId> = vec![];
                    let mut tables: Vec<(RunId, TableKind, i64)> = vec![];
                    let mut purged = false;
                    for op in ops {
                        if bus.is_some() {
                            match &op {
                                Op::Run(r) => touched_runs.push((r.id, false, r.deleted_at.is_some())),
                                Op::Attempt(a) => touched_runs.push((a.run, true, false)),
                                Op::Writer(w) => heartbeats.push(w.run),
                                Op::Event { run, .. } => run_events.push(*run),
                                Op::Table(t) => tables.push((t.run, t.kind, t.step)),
                                Op::Head { run, .. } | Op::Part(SegmentPart { run, .. }) => {
                                    touched_runs.push((*run, false, false));
                                }
                                Op::Purge { .. } => purged = true,
                                _ => {}
                            }
                        }
                        state.apply(op);
                    }
                    if bus.is_some() {
                        let mut out = vec![];
                        if purged {
                            for (p, _) in state.projects() {
                                out.push(crate::events::StoreEvent::FleetReset { project: p.id });
                            }
                        }
                        let mut seen_runs: HashMap<RunId, (bool, bool)> = HashMap::new();
                        for (run, lineage, deleted) in touched_runs {
                            seen_runs
                                .entry(run)
                                .and_modify(|e| {
                                    e.0 |= lineage;
                                    e.1 |= deleted;
                                })
                                .or_insert((lineage, deleted));
                        }
                        for (run, (lineage_changed, deleted)) in seen_runs {
                            if let Ok(r) = state.run(run) {
                                out.push(crate::events::StoreEvent::RunDetail {
                                    project: r.project,
                                    run,
                                    lineage_changed,
                                    state: r.state,
                                    deleted: deleted || r.deleted_at.is_some(),
                                });
                            }
                        }
                        let now = crate::now_ms();
                        heartbeats.sort_unstable();
                        heartbeats.dedup();
                        for run in heartbeats {
                            if let Ok(r) = state.run(run) {
                                out.push(crate::events::StoreEvent::RunHeartbeat {
                                    project: r.project,
                                    run,
                                    at_ms: now,
                                });
                            }
                        }
                        run_events.sort_unstable();
                        run_events.dedup();
                        for run in run_events {
                            if let Ok(r) = state.run(run) {
                                out.push(crate::events::StoreEvent::RunEvent { project: r.project, run });
                            }
                        }
                        for (run, kind, step) in tables {
                            if let Ok(r) = state.run(run) {
                                out.push(crate::events::StoreEvent::RunTable { project: r.project, run, kind, step });
                            }
                        }
                        out
                    } else {
                        vec![]
                    }
                };
                if let Some(bus) = bus {
                    for ev in emitted {
                        bus.emit(ev);
                    }
                }
            }
            Missed::Everything(mut new) => {
                let projects: Vec<ProjectId> = {
                    let mut state = self.state.write();
                    new.succeed(&state);
                    *state = *new;
                    if bus.is_some() { state.projects().map(|(p, _)| p.id).collect() } else { vec![] }
                };
                if let Some(bus) = bus {
                    for project in projects {
                        bus.emit(crate::events::StoreEvent::FleetReset { project });
                    }
                }
            }
        }
    }
}

/// Write-through catalog. Reads come from memory; every write is durable before it is visible.
pub struct Catalog {
    inner: Arc<Inner>,
    /// Serializes plan → commit → apply.
    writer: Arc<tokio::sync::Mutex<()>>,
}

impl Catalog {
    pub fn new(state: State, journal: Box<dyn Journal>) -> Self {
        Self::locked(state, journal, None)
    }

    /// The writer of a data directory. `lock` is let go with the last handle to the catalog.
    pub fn locked(state: State, journal: Box<dyn Journal>, lock: Option<File>) -> Self {
        Self {
            inner: Arc::new(Inner { state: RwLock::new(state), journal, events: RwLock::new(None), _lock: lock }),
            writer: Arc::default(),
        }
    }

    /// Plans under the state lock, then commits and applies in a detached task. If the caller goes
    /// away mid-commit, memory still ends up matching what the journal accepted.
    async fn write<T: Send + 'static>(&self, plan: impl FnMut(&mut State) -> Result<(T, Vec<Op>)>) -> Result<T> {
        self.write_fenced(None, plan).await
    }

    async fn write_fenced<T: Send + 'static>(
        &self,
        fence: Option<(RunId, Option<i64>)>,
        mut plan: impl FnMut(&mut State) -> Result<(T, Vec<Op>)>,
    ) -> Result<T> {
        let mut guard = self.writer.clone().lock_owned().await;
        for _ in 0..32 {
            let mut turn = self.inner.journal.turn().await?;
            if let Some(t) = &mut turn {
                self.inner.take(std::mem::replace(&mut t.missed, Missed::Nothing));
            }
            let (out, ops, next_before) = {
                let mut state = self.inner.state.write();
                let next_before = state.next;
                let (out, mut ops) = plan(&mut state)?;
                if !ops.is_empty() && (state.next != next_before || ops.iter().any(|op| matches!(op, Op::Purge { .. })))
                {
                    ops.push(Op::Next(state.next));
                }
                (out, ops, next_before)
            };
            if ops.is_empty() {
                if let Some(fence) = fence {
                    self.inner.journal.verify_fence(turn, fence).await?;
                }
                return Ok(out);
            }
            let inner = self.inner.clone();
            let task = tokio::spawn(async move {
                let ops = Arc::new(ops);
                match inner.journal.try_commit_fenced(turn, ops.clone(), fence).await {
                    Ok(CommitOutcome::Committed) => {
                        {
                            let mut state = inner.state.write();
                            Arc::unwrap_or_clone(ops).into_iter().for_each(|op| state.apply(op));
                        }
                        if let Err(e) = inner.journal.applied(&inner.state).await {
                            tracing::warn!("catalog compaction failed and will be retried: {e}");
                        }
                        Ok((guard, None))
                    }
                    Ok(CommitOutcome::Retry(missed)) => {
                        {
                            let mut state = inner.state.write();
                            state.next = next_before;
                        }
                        inner.take(missed);
                        Ok((guard, Some(())))
                    }
                    Err(e) => {
                        {
                            let mut state = inner.state.write();
                            state.next = next_before;
                        }
                        Err(e)
                    }
                }
            });
            let (returned_guard, retry) =
                task.await.map_err(|_| Error::Unavailable("catalog commit was interrupted".into()))??;
            guard = returned_guard;
            if retry.is_none() {
                return Ok(out);
            }
        }
        Err(Error::Conflict("shared catalog kept changing; retry shortly".into()))
    }

    /// Like [`Self::write`], for a change that somebody makes to a run. If that is a sample, the same
    /// commit makes it theirs, and no later seeding deletes it.
    async fn edit<T: Send + 'static>(
        &self,
        run: RunId,
        mut plan: impl FnMut(&mut State) -> Result<(T, Vec<Op>)>,
    ) -> Result<T> {
        self.write(|s| {
            let (out, mut ops) = plan(s)?;
            if !ops.is_empty() {
                ops.extend(s.plan_claim(run));
            }
            Ok((out, ops))
        })
        .await
    }

    fn read<T>(&self, f: impl FnOnce(&State) -> Result<T>) -> Result<T> {
        f(&self.inner.state.read())
    }

    /// Like [`Self::read`]. What this node does not know may have just been created by another, so
    /// it asks before it says so.
    async fn find<T>(&self, f: impl Fn(&State) -> Result<T>) -> Result<T> {
        match self.read(&f) {
            Err(Error::NotFound(_)) => {}
            known => return known,
        }
        self.sync().await?;
        self.read(f)
    }
}

#[async_trait]
impl RunStoreV4 for Catalog {
    async fn ensure_project(&self, org: &str, slug: &str) -> Result<ProjectRecord> {
        if let Ok(p) = self.get_project(slug).await {
            return Ok(p);
        }
        self.write(|s| {
            Ok(match s.plan_project(org, slug)? {
                Ok(found) => (found, vec![]),
                Err(Op::Project(p)) => (p.clone(), vec![Op::Project(p)]),
                Err(_) => return Err(Error::Unavailable("unexpected catalog plan".into())),
            })
        })
        .await
    }

    async fn claim_project(&self, org: &str, slug: &str, external_name: &str) -> Result<ProjectRecord> {
        match self.get_project(slug).await {
            Ok(p) if p.external_name.is_some() => Ok(p),
            _ => self.write(|s| s.plan_claim_project(org, slug, external_name)).await,
        }
    }

    async fn get_project(&self, slug: &str) -> Result<ProjectRecord> {
        self.find(|s| s.project(slug).cloned()).await
    }

    async fn list_projects(&self) -> Result<Vec<(ProjectRecord, usize)>> {
        self.read(|s| Ok(s.projects().map(|(p, n)| (p.clone(), n)).collect()))
    }

    async fn put_run(&self, run: &RunRecordV4, expected: Option<Version>) -> Result<(RunId, Version)> {
        // A new run has no id yet, and nothing to claim.
        self.edit(run.id, |s| s.plan_put_run(run, expected).map(|(id, version, ops)| ((id, version), ops))).await
    }

    async fn patch_run(
        &self,
        run: RunId,
        patch: &PatchRun,
        expected: Option<Version>,
    ) -> Result<(RunState, RunRecordV4)> {
        self.edit(run, |s| s.plan_patch(run, patch, expected)).await
    }

    async fn claim_run(&self, run: RunId, external_name: &str) -> Result<RunRecordV4> {
        match self.get_run_by_id(run).await? {
            r if r.external_name.is_some() => Ok(r),
            _ => self.edit(run, |s| s.plan_claim_run(run, external_name)).await,
        }
    }

    async fn get_run(&self, project: ProjectId, name: &str) -> Result<(RunRecordV4, Version)> {
        self.find(|s| s.run_named(project, name).map(|r| (r.clone(), r.version))).await
    }

    async fn get_run_by_id(&self, run: RunId) -> Result<RunRecordV4> {
        self.find(|s| s.run(run).cloned()).await
    }

    async fn query_runs_columns(&self, project: ProjectId, q: &RunsTableQuery) -> Result<RunsPage> {
        self.read(|s| s.summary(project)?.query(q))
    }

    async fn all_runs(&self, project: ProjectId) -> Result<Vec<RunRecordV4>> {
        self.read(|s| Ok(s.all_runs(project)))
    }

    async fn graph(&self, run: RunId) -> Result<Arc<RunGraph>> {
        self.find(|s| s.graph(run)).await
    }

    async fn create_or_join_attempt(&self, run: RunId, new: &NewAttempt) -> Result<AttemptRecord> {
        self.edit(run, |s| {
            Ok(match s.plan_attempt(run, new)? {
                Ok(found) => (found, vec![]),
                Err(ops) => match &ops[..] {
                    [Op::Attempt(a), ..] => (a.clone(), ops),
                    _ => return Err(Error::Unavailable("unexpected catalog plan".into())),
                },
            })
        })
        .await
    }

    async fn find_attempt(&self, run: RunId, token: &str) -> Result<Option<AttemptRecord>> {
        self.read(|s| s.find_attempt(run, token))
    }

    async fn delete_attempt(&self, run: RunId, attempt: GlobalAttemptId) -> Result<()> {
        self.delete_attempt_fenced(run, attempt, None).await
    }

    async fn delete_attempt_fenced(
        &self,
        run: RunId,
        attempt: GlobalAttemptId,
        expected_epoch: Option<i64>,
    ) -> Result<()> {
        let fence = expected_epoch.map(|e| (run, Some(e)));
        self.write_fenced(fence, |s| {
            let mut ops = s.plan_delete_attempt(run, attempt)?;
            if !ops.is_empty() {
                ops.extend(s.plan_claim(run));
            }
            Ok(((), ops))
        })
        .await
    }

    async fn register_writer(&self, run: RunId, spec: &WriterSpec) -> Result<WriterRecord> {
        self.edit(run, |s| {
            Ok(match s.plan_writer(run, spec)? {
                Ok(found) => (found, vec![]),
                Err(Op::Writer(w)) => (w.clone(), vec![Op::Writer(w)]),
                Err(_) => return Err(Error::Unavailable("unexpected catalog plan".into())),
            })
        })
        .await
    }

    async fn heartbeat(&self, run: RunId, writer: WriterId, step_finalized: Option<i64>) -> Result<()> {
        let op = self.inner.state.write().heartbeat(run, writer, step_finalized)?;
        match op {
            Some(op) => self.write(|_| Ok(((), vec![op.clone()]))).await,
            None => Ok(()),
        }
    }

    async fn intern_metrics(&self, project: ProjectId, specs: &[MetricSpec]) -> Result<Vec<Arc<MetricDef>>> {
        let ids = self.write(|s| s.plan_metrics(project, specs)).await?;
        let dict = self.metrics(project).await?;
        ids.iter()
            .map(|id| dict.by_id.get(id).cloned().ok_or_else(|| Error::Unavailable("metric vanished".into())))
            .collect()
    }

    async fn metrics(&self, project: ProjectId) -> Result<Arc<MetricDict>> {
        self.read(|s| s.metrics(project))
    }

    async fn register_schema(&self, run: RunId, spec: &SchemaOrPlacementSpec) -> Result<u32> {
        self.edit(run, |s| {
            Ok(match s.plan_schema(run, spec)? {
                Ok(found) => (found, vec![]),
                Err((id, op)) => (id, vec![op]),
            })
        })
        .await
    }

    async fn add_event(&self, run: RunId, event: &Event) -> Result<Event> {
        self.edit(run, |s| s.plan_event(run, event).map(|e| (e.clone(), vec![Op::Event { run, event: e }]))).await
    }

    async fn events(&self, run: RunId) -> Result<Vec<Event>> {
        self.read(|s| s.events(run).map(<[_]>::to_vec))
    }

    async fn acquire_or_renew_lease(&self, run: RunId, owner: &str, ttl: Duration) -> Result<i64> {
        self.find(|s| s.run(run).map(drop)).await?;
        if let Some(epoch) = self.inner.journal.lease(run, owner, ttl).await? {
            return Ok(epoch);
        }
        let now = self.inner.journal.now_ms().await?;
        self.write(|s| s.plan_lease(run, owner, ttl, now).map(|l| (l.epoch, vec![Op::Lease(l)]))).await
    }

    async fn release_lease(&self, run: RunId, owner: &str, epoch: i64) -> Result<()> {
        if self.inner.journal.release(run, owner, epoch).await?.is_some() {
            return Ok(());
        }
        self.write(|s| Ok(((), s.plan_release(run, owner, epoch)?.map(Op::Lease).into_iter().collect()))).await
    }

    async fn run_head(&self, run: RunId) -> Result<RunHead> {
        self.read(|s| s.head(run))
    }

    async fn list_parts(&self, run: RunId) -> Result<Vec<SegmentPart>> {
        self.read(|s| s.parts(run))
    }

    async fn receipts(&self, run: RunId) -> Result<Vec<ReceiptBlock>> {
        self.read(|s| s.receipts(run))
    }

    async fn commit_seal(&self, seal: &SealCommit) -> Result<()> {
        let fence = match seal.fence {
            LeaseFence::Current => None,
            LeaseFence::Exact(epoch) => Some((seal.run, epoch)),
        };
        self.write_fenced(fence, |s| Ok(((), s.plan_seal(seal)?))).await
    }

    async fn commit_compaction(&self, run: RunId, swap: &CompactionSwap) -> Result<()> {
        let fence = match swap.fence {
            LeaseFence::Current => None,
            LeaseFence::Exact(epoch) => Some((run, epoch)),
        };
        self.write_fenced(fence, |s| Ok(((), s.plan_compaction(run, swap)?))).await
    }

    async fn update_live(&self, run: RunId, live: &LiveSummary) -> Result<()> {
        self.inner.state.write().update_live(run, live)
    }

    async fn put_table(&self, table: &TableFile) -> Result<()> {
        self.edit(table.run, |s| Ok(((), s.plan_table(table)?))).await
    }

    async fn tables(&self, run: RunId, kind: TableKind) -> Result<Vec<TableFile>> {
        self.read(|s| s.tables(run, kind))
    }

    async fn all_tables(&self) -> Result<Vec<TableFile>> {
        self.read(|s| Ok(s.all_tables()))
    }

    async fn put_console_chunk(&self, chunk: &ConsoleChunkRecord) -> Result<bool> {
        self.edit(chunk.run, |s| s.plan_console_chunk(chunk)).await
    }

    async fn console_chunks(&self, run: RunId) -> Result<Vec<ConsoleChunkRecord>> {
        self.read(|s| s.console_chunks(run))
    }

    async fn all_console_chunks(&self) -> Result<Vec<ConsoleChunkRecord>> {
        self.read(|s| Ok(s.all_console_chunks()))
    }

    async fn sync(&self) -> Result<()> {
        let _ = self.sync_changed().await?;
        Ok(())
    }

    async fn sync_changed(&self) -> Result<bool> {
        let _guard = self.writer.lock().await;
        let missed = self.inner.journal.missed().await?;
        let changed = !matches!(missed, Missed::Nothing);
        self.inner.take(missed);
        Ok(changed)
    }

    async fn manifest_version(&self, run: RunId) -> Result<u64> {
        self.read(|s| s.manifest_version(run))
    }

    async fn touch_samples(&self) {
        // Most stores hold none, and then nobody has to wait for the lock.
        let samples = self.inner.state.read().live_samples();
        if !samples.is_empty() {
            self.inner.state.write().touch(&samples);
        }
    }

    async fn pin_fork_lineage(&self, parent: RunId, child: RunId, pinned_snapshot: i64) -> Result<()> {
        self.write(|s| Ok(((), vec![s.plan_pin(parent, child, pinned_snapshot)?]))).await
    }

    async fn fork_pins(&self, parent: RunId) -> Result<Vec<i64>> {
        self.read(|s| s.fork_pins(parent))
    }

    async fn soft_delete_run(&self, run: RunId, force_detach: bool) -> Result<()> {
        self.write(|s| Ok(((), s.plan_delete_run(run, force_detach)?))).await
    }

    async fn reserve(&self, kind: IdKind, n: i32) -> Result<i64> {
        let shared = self.inner.journal.shared();
        self.write(|s| {
            let next = &mut s.next;
            let full = || Error::Unavailable("identifier space is exhausted".into());
            let take = |at: &mut i32| {
                let end = at.checked_add(n).ok_or_else(full)?;
                Ok::<_, Error>(i64::from(std::mem::replace(at, end)))
            };
            let first = match kind {
                IdKind::Run => {
                    let first = next.run;
                    next.run += i64::from(n);
                    first
                }
                IdKind::Attempt => take(&mut next.attempt)?,
                IdKind::Writer => take(&mut next.writer)?,
            };
            // Alone, a node may forget ids it never used.
            Ok((first, if shared { vec![Op::Next(*next)] } else { vec![] }))
        })
        .await
    }

    async fn import(&self, ops: Vec<Op>) -> Result<()> {
        self.write(|s| Ok(((), s.number_events(ops.clone())))).await
    }

    async fn sample(&self, project: ProjectId) -> Result<Vec<RunId>> {
        self.read(|s| s.sample(project))
    }

    async fn replace_sample(&self, project: ProjectId, new: Vec<Op>) -> Result<Replaced> {
        self.write(|s| s.plan_sample(project, new.clone())).await
    }

    async fn claim(&self, run: RunId) -> Result<()> {
        // A sample that was replaced meanwhile, perhaps through another node, is nobody's any more.
        let claim = |s: &State| s.run(run).map(|_| s.plan_claim(run));
        match self.find(claim).await? {
            None => Ok(()),
            Some(_) => self.write(|s| Ok(((), claim(s)?.into_iter().collect()))).await,
        }
    }

    async fn all_parts(&self) -> Result<Vec<SegmentPart>> {
        self.read(|s| Ok(s.all_parts()))
    }

    async fn all_heads(&self) -> Result<HashMap<RunId, RunHead>> {
        self.read(|s| Ok(s.heads()))
    }

    async fn put_blob(&self, blob: &BlobRecord) -> Result<BlobRecord> {
        let blob = blob.clone();
        self.write(|s| s.plan_put_blob(&blob)).await
    }

    async fn get_blob(&self, org: &str, blake3: &str) -> Result<Option<BlobRecord>> {
        let got = self.read(|s| Ok(s.get_blob(org, blake3)))?;
        if got.is_some() {
            return Ok(got);
        }
        self.sync().await?;
        self.read(|s| Ok(s.get_blob(org, blake3)))
    }

    async fn pin_blob(&self, org: &str, blake3: &str, pending_until_ms: i64) -> Result<Option<BlobRecord>> {
        self.sync().await?;
        let (org, blake3) = (org.to_owned(), blake3.to_owned());
        self.write(|s| s.plan_pin_blob(&org, &blake3, pending_until_ms)).await
    }

    async fn blob_gc_status(&self, now_ms: i64) -> Result<HashMap<String, Option<i64>>> {
        self.sync().await?;
        self.read(|s| Ok(s.blob_gc_status(now_ms)))
    }

    async fn create_artifact_version(&self, project: ProjectId, req: &CreateArtifact) -> Result<ArtifactDetail> {
        let req = req.clone();
        let vid = self.write(|s| s.plan_create_artifact_version(project, &req)).await?;
        self.read(|s| s.get_artifact_by_version_id(vid))
    }

    async fn get_artifact(&self, project: ProjectId, name: &str, version_or_alias: &str) -> Result<ArtifactDetail> {
        self.find(|s| s.get_artifact(project, name, version_or_alias)).await
    }

    async fn get_artifact_by_version_id(&self, id: ArtifactVersionId) -> Result<ArtifactDetail> {
        self.find(|s| s.get_artifact_by_version_id(id)).await
    }

    async fn list_artifacts(&self, project: ProjectId) -> Result<Vec<ArtifactSummary>> {
        self.sync().await?;
        self.read(|s| s.list_artifacts(project))
    }

    async fn patch_artifact(
        &self,
        project: ProjectId,
        name: &str,
        version_or_alias: &str,
        patch: &PatchArtifact,
    ) -> Result<ArtifactDetail> {
        let (name, voa, patch) = (name.to_owned(), version_or_alias.to_owned(), patch.clone());
        let vid = self.write(|s| s.plan_patch_artifact(project, &name, &voa, &patch)).await?;
        self.read(|s| s.get_artifact_by_version_id(vid))
    }

    async fn patch_artifact_by_id(&self, id: ArtifactVersionId, patch: &PatchArtifact) -> Result<ArtifactDetail> {
        let patch = patch.clone();
        let vid = self.write(|s| s.plan_patch_artifact_by_id(id, &patch)).await?;
        self.read(|s| s.get_artifact_by_version_id(vid))
    }

    async fn upsert_sweep(
        &self,
        project: ProjectId,
        name: Option<&str>,
        config: Option<serde_json::Value>,
        description: Option<String>,
        state: Option<String>,
    ) -> Result<SweepRecord> {
        let name = name.map(str::to_owned);
        self.write(|s| {
            s.plan_upsert_sweep(project, name.as_deref(), config.clone(), description.clone(), state.clone())
        })
        .await
    }

    async fn get_sweep(&self, project: ProjectId, name: &str) -> Result<SweepRecord> {
        self.find(|s| s.get_sweep(project, name)).await
    }

    async fn bump_sweep_runs(&self, project: ProjectId, name: &str) -> Result<SweepRecord> {
        let name = name.to_owned();
        self.write(|s| s.plan_bump_sweep_runs(project, &name)).await
    }

    async fn upsert_oauth_user(
        &self,
        provider: &str,
        sub: &str,
        email: &str,
        name: Option<String>,
        picture: Option<String>,
        default_role: Role,
        promote_admin: bool,
    ) -> Result<UserRecord> {
        let (provider, sub, email) = (provider.to_owned(), sub.to_owned(), email.to_owned());
        self.write(|s| {
            s.plan_upsert_oauth_user(
                &provider,
                &sub,
                &email,
                name.clone(),
                picture.clone(),
                default_role,
                promote_admin,
            )
        })
        .await
    }

    async fn create_user(&self, req: &CreateUserRequest) -> Result<UserRecord> {
        let req = req.clone();
        self.write(|s| s.plan_create_user(&req)).await
    }

    async fn patch_user(&self, id: UserId, patch: &PatchUserRequest) -> Result<UserRecord> {
        self.patch_user_guarded(id, patch, false).await
    }

    async fn patch_user_guarded(
        &self,
        id: UserId,
        patch: &PatchUserRequest,
        forbid_last_admin_removal: bool,
    ) -> Result<UserRecord> {
        let patch = patch.clone();
        self.write(|s| s.plan_patch_user(id, &patch, forbid_last_admin_removal)).await
    }

    async fn get_user(&self, id: UserId) -> Result<UserRecord> {
        self.find(|s| s.get_user(id)).await
    }

    async fn get_user_by_email(&self, email: &str) -> Result<Option<UserRecord>> {
        if let Some(u) = self.read(|s| Ok(s.get_user_by_email(email)))? {
            return Ok(Some(u));
        }
        if self.inner.journal.shared() {
            self.sync().await?;
        }
        self.read(|s| Ok(s.get_user_by_email(email)))
    }

    async fn list_users(&self) -> Result<Vec<UserRecord>> {
        if self.inner.journal.shared() {
            self.sync().await?;
        }
        self.read(|s| Ok(s.list_users()))
    }

    async fn set_project_member(&self, project: &str, user_id: UserId, role: Role) -> Result<ProjectMembership> {
        let project = project.to_owned();
        self.write(|s| s.plan_set_project_member(&project, user_id, role)).await
    }

    async fn remove_project_member(&self, project: &str, user_id: UserId) -> Result<()> {
        let project = project.to_owned();
        self.write(|s| Ok(((), s.plan_remove_project_member(&project, user_id)?))).await
    }

    async fn list_project_members(&self, project: &str) -> Result<Vec<ProjectMembership>> {
        if self.inner.journal.shared() {
            self.sync().await?;
        }
        self.read(|s| Ok(s.list_project_members(project)))
    }

    async fn user_memberships(&self, user_id: UserId) -> Result<Vec<ProjectMembership>> {
        if self.inner.journal.shared() {
            self.sync().await?;
        }
        self.read(|s| Ok(s.user_memberships(user_id)))
    }

    async fn create_api_key(&self, key: &ApiKeyRecord) -> Result<ApiKeyRecord> {
        let key = key.clone();
        self.write(|s| s.plan_create_api_key(&key)).await
    }

    async fn revoke_api_key(&self, id: ApiKeyId) -> Result<ApiKeyRecord> {
        self.write(|s| s.plan_revoke_api_key(id)).await
    }

    async fn get_api_key(&self, id: ApiKeyId) -> Result<ApiKeyRecord> {
        self.find(|s| s.get_api_key(id)).await
    }

    async fn find_api_key_by_hash(&self, key_hash: &str) -> Result<Option<ApiKeyRecord>> {
        if let Some(k) = self.read(|s| Ok(s.find_api_key_by_hash(key_hash)))? {
            return Ok(Some(k));
        }
        if self.inner.journal.shared() {
            self.sync().await?;
        }
        self.read(|s| Ok(s.find_api_key_by_hash(key_hash)))
    }

    async fn list_api_keys(&self, user_id: Option<UserId>) -> Result<Vec<ApiKeyRecord>> {
        if self.inner.journal.shared() {
            self.sync().await?;
        }
        self.read(|s| Ok(s.list_api_keys(user_id)))
    }

    async fn touch_api_key(&self, id: ApiKeyId, at_ms: i64) -> Result<()> {
        if !self.read(|s| Ok(s.needs_touch_api_key(id, at_ms)))? {
            return Ok(());
        }
        self.write(|s| Ok(((), s.plan_touch_api_key(id, at_ms)))).await
    }

    async fn create_session(&self, session: &SessionRecord) -> Result<SessionRecord> {
        let session = session.clone();
        self.write(|s| s.plan_create_session(&session)).await
    }

    async fn find_session_by_hash(&self, token_hash: &str) -> Result<Option<SessionRecord>> {
        if let Some(sess) = self.read(|s| Ok(s.find_session_by_hash(token_hash)))? {
            return Ok(Some(sess));
        }
        if self.inner.journal.shared() {
            self.sync().await?;
        }
        self.read(|s| Ok(s.find_session_by_hash(token_hash)))
    }

    async fn get_session(&self, id: &str) -> Result<SessionRecord> {
        self.find(|s| s.get_session(id)).await
    }

    async fn list_sessions(&self, user_id: Option<UserId>) -> Result<Vec<SessionRecord>> {
        if self.inner.journal.shared() {
            self.sync().await?;
        }
        self.read(|s| Ok(s.list_sessions(user_id)))
    }

    async fn revoke_session(&self, id: &str) -> Result<SessionRecord> {
        let id = id.to_owned();
        self.write(|s| s.plan_revoke_session(&id)).await
    }

    async fn touch_session(&self, id: &str, at_ms: i64) -> Result<()> {
        if !self.read(|s| Ok(s.needs_touch_session(id, at_ms)))? {
            return Ok(());
        }
        let id = id.to_owned();
        self.write(|s| Ok(((), s.plan_touch_session(&id, at_ms)))).await
    }

    async fn prune_sessions(&self, before_ms: i64) -> Result<usize> {
        if self.read(|s| Ok(s.count_prunable_sessions(before_ms)))? == 0 {
            return Ok(0);
        }
        self.write(|s| Ok(s.plan_prune_sessions(before_ms))).await
    }

    async fn ping(&self) -> Result<()> {
        self.inner.journal.ping().await
    }

    fn is_shared(&self) -> bool {
        self.inner.journal.shared()
    }

    async fn run_row_patch(&self, run: RunId) -> Result<Option<trk_core::watch::RunRowPatch>> {
        self.read(|s| {
            let Ok(r) = s.run(run) else { return Ok(None) };
            Ok(s.summary(r.project).ok().and_then(|c| c.row_patch(run)))
        })
    }

    async fn apply_tail_ops(&self, ops: Vec<Op>) -> Result<()> {
        if !ops.is_empty() {
            let mut state = self.inner.state.write();
            ops.into_iter().for_each(|op| state.apply(op));
        }
        Ok(())
    }

    async fn replace_catalog_state(&self, mut state: State) -> Result<()> {
        let mut cur = self.inner.state.write();
        state.succeed(&cur);
        *cur = state;
        Ok(())
    }

    async fn project_slug(&self, project: ProjectId) -> Result<Option<String>> {
        self.read(|s| Ok(s.project_slug(project)))
    }

    fn attach_events(&self, events: Arc<crate::events::EventBus>) {
        *self.inner.events.write() = Some(events);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use trk_core::auth::hash_secret;

    struct ToggleFailJournal {
        fail: AtomicBool,
    }

    #[async_trait]
    impl Journal for ToggleFailJournal {
        async fn commit(&self, _: Option<Turn>, _: Arc<Vec<Op>>) -> Result<()> {
            if self.fail.load(Ordering::Relaxed) {
                return Err(Error::Unavailable("injected journal failure".into()));
            }
            Ok(())
        }
        async fn ping(&self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn touch_api_key_and_session_never_mutate_memory_on_journal_failure() {
        let journal = Arc::new(ToggleFailJournal { fail: AtomicBool::new(false) });
        struct Wrap(Arc<ToggleFailJournal>);
        #[async_trait]
        impl Journal for Wrap {
            async fn commit(&self, t: Option<Turn>, ops: Arc<Vec<Op>>) -> Result<()> {
                self.0.commit(t, ops).await
            }
            async fn ping(&self) -> Result<()> {
                self.0.ping().await
            }
        }
        let cat = Catalog::new(State::default(), Box::new(Wrap(journal.clone())));
        let u = cat
            .create_user(&CreateUserRequest {
                email: "durability@lab.ai".into(),
                name: None,
                role: Role::Writer,
                disabled: false,
            })
            .await
            .unwrap();
        let key = cat
            .create_api_key(&ApiKeyRecord {
                id: ApiKeyId(0),
                user_id: u.id,
                name: "k1".into(),
                prefix: "trk_k_12345678".into(),
                key_hash: hash_secret("trk_k_durability_test_1234567890"),
                role: Role::Writer,
                projects: vec![],
                created_at: 1_000,
                expires_at: None,
                last_used_at: None,
                revoked_at: None,
            })
            .await
            .unwrap();
        cat.create_session(&SessionRecord {
            id: "sess_dur".into(),
            user_id: u.id,
            token_hash: hash_secret("trk_s_durability_test_1234567890"),
            created_at: 1_000,
            expires_at: 1_000_000,
            last_seen_at: Some(1_000),
            revoked_at: None,
        })
        .await
        .unwrap();

        // Inject journal failure: touch must fail AND leave in-memory timestamps completely unchanged!
        journal.fail.store(true, Ordering::Relaxed);
        assert!(cat.touch_api_key(key.id, 100_000).await.is_err());
        assert!(cat.touch_session("sess_dur", 100_000).await.is_err());
        assert_eq!(cat.get_api_key(key.id).await.unwrap().last_used_at, None);
        assert_eq!(cat.get_session("sess_dur").await.unwrap().last_seen_at, Some(1_000));

        // Once journal recovers, the same timestamp is NOT suppressed by a stale debounce window.
        journal.fail.store(false, Ordering::Relaxed);
        cat.touch_api_key(key.id, 100_000).await.unwrap();
        cat.touch_session("sess_dur", 100_000).await.unwrap();
        assert_eq!(cat.get_api_key(key.id).await.unwrap().last_used_at, Some(100_000));
        assert_eq!(cat.get_session("sess_dur").await.unwrap().last_seen_at, Some(100_000));
    }
}
