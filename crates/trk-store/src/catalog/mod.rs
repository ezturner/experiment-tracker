//! `RunStoreV4` for the single-node modes: shared rules in [`state`], persistence in a [`Journal`].

pub mod file;
pub mod pg;
pub mod state;

use crate::traits::*;
use async_trait::async_trait;
use parking_lot::RwLock;
pub use state::{LIVE_SAMPLE, Lease, LineageRef, Op, RunGraph, RunHead, State};
use std::{collections::HashMap, sync::Arc, time::Duration};
use trk_core::{
    AttemptRecord, Error, Event, GlobalAttemptId, MetricDef, MetricSpec, ProjectId, ProjectRecord, Result, RunId,
    RunRecordV4, SchemaOrPlacementSpec, Version, WriterId, WriterRecord, WriterSpec, api::RunsTableQuery,
};

/// Commits a list of upserts atomically. Returning `Ok` means they survive a crash.
#[async_trait]
pub trait Journal: Send + Sync {
    async fn commit(&self, ops: Arc<Vec<Op>>) -> Result<()>;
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
    async fn commit(&self, _: Arc<Vec<Op>>) -> Result<()> {
        Err(Error::Unsupported("the store is open read-only".into()))
    }
    async fn ping(&self) -> Result<()> {
        Ok(())
    }
}

struct Inner {
    state: RwLock<State>,
    journal: Box<dyn Journal>,
}

/// Write-through catalog. Reads come from memory; every write is durable before it is visible.
pub struct Catalog {
    inner: Arc<Inner>,
    /// Serializes plan → commit → apply.
    writer: Arc<tokio::sync::Mutex<()>>,
}

impl Catalog {
    pub fn new(state: State, journal: Box<dyn Journal>) -> Self {
        Self { inner: Arc::new(Inner { state: RwLock::new(state), journal }), writer: Arc::default() }
    }

    /// Plans under the state lock, then commits and applies in a detached task. If the caller goes
    /// away mid-commit, memory still ends up matching what the journal accepted.
    async fn write<T: Send + 'static>(&self, plan: impl FnOnce(&mut State) -> Result<(T, Vec<Op>)>) -> Result<T> {
        let guard = self.writer.clone().lock_owned().await;
        let (out, ops) = plan(&mut self.inner.state.write())?;
        if ops.is_empty() {
            return Ok(out);
        }
        let inner = self.inner.clone();
        let task = tokio::spawn(async move {
            let _guard = guard;
            let ops = Arc::new(ops);
            inner.journal.commit(ops.clone()).await?;
            {
                let mut state = inner.state.write();
                Arc::unwrap_or_clone(ops).into_iter().for_each(|op| state.apply(op));
            }
            if let Err(e) = inner.journal.applied(&inner.state).await {
                tracing::warn!("catalog compaction failed and will be retried: {e}");
            }
            Ok::<_, Error>(())
        });
        task.await.map_err(|_| Error::Unavailable("catalog commit was interrupted".into()))??;
        Ok(out)
    }

    fn read<T>(&self, f: impl FnOnce(&State) -> Result<T>) -> Result<T> {
        f(&self.inner.state.read())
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

    async fn get_project(&self, slug: &str) -> Result<ProjectRecord> {
        self.read(|s| s.project(slug).cloned())
    }

    async fn list_projects(&self) -> Result<Vec<(ProjectRecord, usize)>> {
        self.read(|s| Ok(s.projects().map(|(p, n)| (p.clone(), n)).collect()))
    }

    async fn put_run(&self, run: &RunRecordV4, expected: Option<Version>) -> Result<(RunId, Version)> {
        self.write(|s| s.plan_put_run(run, expected).map(|(id, version, ops)| ((id, version), ops))).await
    }

    async fn get_run(&self, project: ProjectId, name: &str) -> Result<(RunRecordV4, Version)> {
        self.read(|s| s.run_named(project, name).map(|r| (r.clone(), r.version)))
    }

    async fn get_run_by_id(&self, run: RunId) -> Result<RunRecordV4> {
        self.read(|s| s.run(run).cloned())
    }

    async fn query_runs_columns(&self, project: ProjectId, q: &RunsTableQuery) -> Result<RunsPage> {
        self.read(|s| s.summary(project)?.query(q))
    }

    async fn all_runs(&self, project: ProjectId) -> Result<Vec<RunRecordV4>> {
        self.read(|s| Ok(s.all_runs(project)))
    }

    async fn graph(&self, run: RunId) -> Result<Arc<RunGraph>> {
        self.read(|s| s.graph(run))
    }

    async fn create_or_join_attempt(&self, run: RunId, new: &NewAttempt) -> Result<AttemptRecord> {
        self.write(|s| {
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
        self.write(|s| Ok(((), s.plan_delete_attempt(run, attempt)?))).await
    }

    async fn register_writer(&self, run: RunId, spec: &WriterSpec) -> Result<WriterRecord> {
        self.write(|s| {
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
            Some(op) => self.write(|_| Ok(((), vec![op]))).await,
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
        self.write(|s| {
            Ok(match s.plan_schema(run, spec)? {
                Ok(found) => (found, vec![]),
                Err((id, op)) => (id, vec![op]),
            })
        })
        .await
    }

    async fn add_event(&self, run: RunId, event: &Event) -> Result<Event> {
        self.write(|s| s.plan_event(run, event).map(|e| (e.clone(), vec![Op::Event { run, event: e }]))).await
    }

    async fn events(&self, run: RunId) -> Result<Vec<Event>> {
        self.read(|s| s.events(run).map(<[_]>::to_vec))
    }

    async fn acquire_or_renew_lease(&self, run: RunId, owner: &str, ttl: Duration) -> Result<i64> {
        let now = self.inner.journal.now_ms().await?;
        self.write(|s| s.plan_lease(run, owner, ttl, now).map(|l| (l.epoch, vec![Op::Lease(l)]))).await
    }

    async fn release_lease(&self, run: RunId, owner: &str, epoch: i64) -> Result<()> {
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
        self.write(|s| Ok(((), s.plan_seal(seal)?))).await
    }

    async fn commit_compaction(&self, run: RunId, swap: &CompactionSwap) -> Result<()> {
        self.write(|s| Ok(((), s.plan_compaction(run, swap)?))).await
    }

    async fn update_live(&self, run: RunId, live: &LiveSummary) -> Result<()> {
        self.inner.state.write().update_live(run, live)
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
        let _guard = self.writer.lock().await;
        let next = &mut self.inner.state.write().next;
        let full = || Error::Unavailable("identifier space is exhausted".into());
        let take = |at: &mut i32| {
            let end = at.checked_add(n).ok_or_else(full)?;
            Ok(i64::from(std::mem::replace(at, end)))
        };
        match kind {
            IdKind::Run => {
                let first = next.run;
                next.run += i64::from(n);
                Ok(first)
            }
            IdKind::Attempt => take(&mut next.attempt),
            IdKind::Writer => take(&mut next.writer),
        }
    }

    async fn import(&self, ops: Vec<Op>) -> Result<()> {
        self.write(|s| {
            let mut ops = ops;
            for op in &mut ops {
                if let Op::Event { event, .. } = op {
                    event.id = s.next.event;
                    s.next.event += 1;
                }
            }
            Ok(((), ops))
        })
        .await
    }

    async fn all_parts(&self) -> Result<Vec<SegmentPart>> {
        self.read(|s| Ok(s.all_parts()))
    }

    async fn all_heads(&self) -> Result<HashMap<RunId, RunHead>> {
        self.read(|s| Ok(s.heads()))
    }

    async fn ping(&self) -> Result<()> {
        self.inner.journal.ping().await
    }
}
