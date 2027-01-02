//! Mode 1 catalog: an append-only CRC32C journal plus a compacted snapshot, switched by `CURRENT`.
//!
//! ```text
//! CURRENT                 {"generation":3}          replaced atomically (tmp, fsync, rename)
//! catalog-000003.snap     the whole catalog when generation 3 began
//! catalog-000003.log      one frame per commit since
//! ```
//!
//! Both files of a generation are on disk before `CURRENT` names it, and the files of the last one
//! are deleted only after that. So whatever `CURRENT` names is complete, and a file missing from it
//! was lost.

use super::{Journal, Op, State, Turn};
use crate::{io_err, log};
use async_trait::async_trait;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use trk_core::{Error, Result};

const MAGIC: [u8; 4] = *b"TRKC";
const COMMIT: u16 = 1;
const COMPACT_AT: u64 = 64 << 20;

#[derive(Serialize, Deserialize)]
struct Current {
    generation: u64,
}

pub struct FileJournal {
    dir: PathBuf,
    log: Arc<Mutex<Log>>,
    compact_at: u64,
}

struct Log {
    generation: u64,
    writer: log::Writer,
    /// The next generation is complete, but it is not certain which of the two a restart would
    /// find. Nothing may be committed to either until it is.
    next: Option<log::Writer>,
}

impl Log {
    /// Makes `CURRENT` name the next generation, and deletes the files of this one.
    fn switch(&mut self, dir: &Path) -> Result<()> {
        if self.next.is_some() {
            point(dir, self.generation + 1)?;
        }
        if let Some(writer) = self.next.take() {
            self.writer = writer;
            self.generation += 1;
            remove(dir, self.generation - 1);
        }
        Ok(())
    }
}

/// What a catalog directory holds.
pub struct Found {
    pub state: State,
    /// What `CURRENT` names; 0 if the directory shows no sign of a commit.
    generation: u64,
    /// `None` if an older version stopped before creating the log.
    log: Option<log::Extent>,
}

impl Found {
    pub fn is_new(&self) -> bool {
        self.generation == 0
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn log_valid(&self) -> u64 {
        self.log.as_ref().map_or(0, |e| e.valid)
    }
}

fn snap(dir: &Path, generation: u64) -> PathBuf {
    dir.join(format!("catalog-{generation:06}.snap"))
}
fn wal(dir: &Path, generation: u64) -> PathBuf {
    dir.join(format!("catalog-{generation:06}.log"))
}

fn encode(ops: &[Op]) -> Result<Vec<u8>> {
    let json = serde_json::to_vec(ops).map_err(|e| Error::Invalid(format!("catalog entry: {e}")))?;
    if json.len() > u32::MAX as usize {
        return Err(Error::TooLarge("catalog commit".into()));
    }
    let mut out = vec![];
    log::push_frame(&mut out, MAGIC, COMMIT, &[&json]);
    Ok(out)
}

/// Applies every commit in a file, and returns how many there were.
fn replay(path: &Path, state: &mut State) -> Result<(usize, log::Extent)> {
    let mut commits = 0;
    let extent = log::read(path, MAGIC, |_, payload| {
        let ops: Vec<Op> = serde_json::from_slice(payload)
            .map_err(|e| Error::Corrupt(format!("catalog entry in {}: {e}", path.display())))?;
        ops.into_iter().for_each(|op| state.apply(op));
        commits += 1;
        Ok(())
    })?;
    Ok((commits, extent))
}

/// The generation `CURRENT` names, or 0 if there is no such file.
fn current(dir: &Path) -> Result<u64> {
    match std::fs::read(dir.join("CURRENT")) {
        Ok(text) => {
            let current = serde_json::from_slice(&text).map(|c: Current| c.generation);
            current.map_err(|_| Error::Corrupt("CURRENT is unreadable".into()))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(io_err("read CURRENT")(e)),
    }
}

/// Reads the current catalog generation from `CURRENT` (0 if none exists yet).
pub fn generation(dir: &Path) -> Result<u64> {
    current(dir)
}

/// Reads catalog operations appended to `generation`'s journal after byte `offset`.
pub fn tail_ops(dir: &Path, generation: u64, offset: u64) -> Result<(Vec<Op>, u64)> {
    let path = wal(dir, generation);
    if !path.exists() {
        return Ok((vec![], offset));
    }
    let mut ops = vec![];
    let extent = log::read_from(&path, offset, MAGIC, |_, payload| {
        let batch: Vec<Op> = serde_json::from_slice(payload)
            .map_err(|e| Error::Corrupt(format!("catalog entry in {}: {e}", path.display())))?;
        ops.extend(batch);
        Ok(())
    })?;
    Ok((ops, extent.valid))
}

/// Loads the catalog without changing anything on disk.
pub fn load(dir: &Path) -> Result<Found> {
    let mut generation = current(dir)?;
    loop {
        let found = if generation == 0 { new(dir) } else { load_generation(dir, generation) };
        // A server may have moved on while this read the files it then deleted.
        let now = if found.is_err() { current(dir)? } else { generation };
        if now == generation {
            return found;
        }
        generation = now;
    }
}

/// An empty catalog, unless the directory shows that there was one. A first start that did not get
/// as far as `CURRENT` leaves at most an empty generation 1.
fn new(dir: &Path) -> Result<Found> {
    let mut state = State::default();
    for entry in std::fs::read_dir(dir).into_iter().flatten() {
        let path = entry.map_err(io_err("list the catalog"))?.path();
        let holds = match path.extension().and_then(|e| e.to_str()) {
            Some("snap") if path == snap(dir, 1) => {
                replay(&path, &mut state)?;
                !state.dump().is_empty()
            }
            Some("log") if path == wal(dir, 1) => path.metadata().map_err(io_err("read the catalog"))?.len() > 0,
            kind => matches!(kind, Some("snap" | "log")),
        };
        if holds {
            return Err(Error::Corrupt(format!(
                "{} is missing, but the catalog it named is not; nothing was changed, restore the store from a backup",
                dir.join("CURRENT").display()
            )));
        }
    }
    Ok(Found { state, generation: 0, log: None })
}

fn load_generation(dir: &Path, generation: u64) -> Result<Found> {
    let (path, older) = (wal(dir, generation), generation - 1);
    if path.exists() {
        let mut state = load_snapshot(dir, generation)?;
        let extent = replay(&path, &mut state)?.1;
        return Ok(Found { state, generation, log: Some(extent) });
    }
    // Older versions created the log after `CURRENT` named it, and went on with the previous
    // generation if that failed. Its files are still there then, and have everything.
    if !snap(dir, older).exists() || !wal(dir, older).exists() {
        // Their first start may have stopped there as well, with nothing in the catalog yet.
        if generation == 1 && load_snapshot(dir, generation)?.dump().is_empty() {
            return Ok(Found { state: State::default(), generation: 0, log: None });
        }
        return Err(Error::Corrupt(format!("{} is missing; restore the store from a backup", path.display())));
    }
    load_snapshot(dir, generation)?;
    let mut state = load_snapshot(dir, older)?;
    replay(&wal(dir, older), &mut state)?;
    Ok(Found { state, generation, log: None })
}

/// Snapshots were written and synced before `CURRENT` named them, so any damage is real.
fn load_snapshot(dir: &Path, generation: u64) -> Result<State> {
    let (path, mut state) = (snap(dir, generation), State::default());
    let damaged = |what: &str| Error::Corrupt(format!("{} is {what}; restore the store from a backup", path.display()));
    if !path.exists() {
        return Err(damaged("missing"));
    }
    let (commits, extent) = replay(&path, &mut state)?;
    if commits != 1 || extent.is_torn() {
        return Err(damaged("incomplete"));
    }
    Ok(state)
}

impl FileJournal {
    /// Continues the catalog that [`load`] found, or starts one. The caller holds `writer.lock`.
    pub fn open(dir: &Path, found: Found) -> Result<(Self, State)> {
        std::fs::create_dir_all(dir).map_err(io_err("create catalog directory"))?;
        let state = found.state;
        let (generation, writer) = match found.log {
            Some(extent) => {
                if extent.is_torn() {
                    tracing::warn!("dropping {} bytes of a torn catalog commit", extent.total - extent.valid);
                }
                (found.generation, log::Writer::open(&wal(dir, found.generation), extent.valid)?)
            }
            None => {
                let generation = found.generation.max(1);
                let writer = start(dir, generation, &state)?;
                point(dir, generation)?;
                remove(dir, generation - 1);
                (generation, writer)
            }
        };
        log::sync_dir(dir)?;
        let log = Arc::new(Mutex::new(Log { generation, writer, next: None }));
        Ok((Self { dir: dir.to_owned(), log, compact_at: COMPACT_AT }, state))
    }

    #[cfg(test)]
    fn with_compact_at(mut self, bytes: u64) -> Self {
        self.compact_at = bytes;
        self
    }
}

/// Writes the snapshot of a generation and its empty log.
fn start(dir: &Path, generation: u64, state: &State) -> Result<log::Writer> {
    log::replace(&snap(dir, generation), &encode(&state.dump())?)?;
    let writer = log::Writer::open(&wal(dir, generation), 0)?;
    log::sync_dir(dir)?;
    Ok(writer)
}

/// Makes `CURRENT` name a generation whose files are complete.
fn point(dir: &Path, generation: u64) -> Result<()> {
    let current = serde_json::to_vec(&Current { generation }).unwrap_or_default();
    log::replace(&dir.join("CURRENT"), &current)
}

/// Deletes the files of a generation that `CURRENT` no longer names.
fn remove(dir: &Path, generation: u64) {
    for path in [snap(dir, generation), wal(dir, generation)] {
        match std::fs::remove_file(&path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                tracing::warn!("could not remove old catalog file: {e}");
            }
            _ => {}
        }
    }
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f).await.map_err(|_| Error::Unavailable("catalog task failed".into()))?
}

#[async_trait]
impl Journal for FileJournal {
    async fn commit(&self, _: Option<Turn>, ops: Arc<Vec<Op>>) -> Result<()> {
        let (dir, log) = (self.dir.clone(), self.log.clone());
        blocking(move || {
            let frame = encode(&ops)?;
            let mut log = log.lock();
            log.switch(&dir)?;
            log.writer.append(&frame)
        })
        .await
    }

    async fn applied(&self, state: &RwLock<State>) -> Result<()> {
        // Commits are serialized by the catalog, so nothing lands between the dump and the switch.
        let mut log = self.log.lock();
        if log.writer.len < self.compact_at {
            return Ok(());
        }
        log.next = Some(start(&self.dir, log.generation + 1, &state.read())?);
        log.switch(&self.dir)
    }

    async fn ping(&self) -> Result<()> {
        std::fs::metadata(self.dir.join("CURRENT")).map(drop).map_err(io_err("read catalog"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        catalog::{Catalog, RunHead},
        traits::{
            CompactionSwap, IdKind, LiveSummary, MOVED, NewAttempt, ReceiptBlock, ReceiptEntry, RunStoreV4, SealCommit,
            SegmentPart, TableFile, TableKind,
        },
    };
    use trk_core::{
        AttemptRecord, Event, GlobalAttemptId, MetricSpec, RunId, RunRecordV4, RunState, SchemaOrPlacementSpec,
        SummaryValues, WriterSpec, api::PatchRun,
    };

    fn open(dir: &Path, compact_at: u64) -> Catalog {
        let (journal, state) = FileJournal::open(dir, load(dir).unwrap()).unwrap();
        Catalog::new(state, Box::new(journal.with_compact_at(compact_at)))
    }

    #[tokio::test]
    async fn everything_survives_reopen_and_compaction() {
        for compact_at in [u64::MAX, 1] {
            let dir = tempfile::tempdir().unwrap();
            let c = open(dir.path(), compact_at);
            let p = c.ensure_project("local", "east").await.unwrap();
            let sum = SummaryValues { sum: Some(f64::INFINITY), lst: Some(f64::NAN), ..SummaryValues::default() };
            let run = RunRecordV4 {
                project: p.id,
                name: "r1".into(),
                summary: [("m".to_owned(), sum)].into(),
                ..RunRecordV4::default()
            };
            let (id, v) = c.put_run(&run, None).await.unwrap();
            assert!(c.put_run(&run, None).await.is_err());
            let a =
                c.create_or_join_attempt(id, &NewAttempt { created_rev: 3, ..NewAttempt::default() }).await.unwrap();
            let spec = WriterSpec { label: "r0".into(), rank: Some(0), ..WriterSpec::default() };
            let w = c.register_writer(id, &spec).await.unwrap();
            let m = c.intern_metrics(p.id, &[MetricSpec::scalar("loss")]).await.unwrap();
            let entry = ReceiptEntry { seq: 5, snapshot: 9, digest: [7; 32] };
            let receipts =
                vec![ReceiptBlock { run: id, attempt: a.id, writer: w.id, min_retained_seq: 5, entries: vec![entry] }];
            c.commit_seal(&SealCommit { run: id, covered_rev: 9, receipts: receipts.clone(), ..SealCommit::default() })
                .await
                .unwrap();
            drop(c);

            let c = open(dir.path(), compact_at);
            let (r, v2) = c.get_run(p.id, "r1").await.unwrap();
            // Creating the attempt moved the run to `running`, one version on.
            assert_eq!((r.id, v2, r.state), (id, v + 1, RunState::Running));
            assert_eq!(r.summary["m"].sum, Some(f64::INFINITY));
            assert!(r.summary["m"].lst.unwrap().is_nan());
            assert_eq!(c.graph(id).await.unwrap().attempts, [a]);
            assert_eq!(c.graph(id).await.unwrap().writers, [w]);
            assert_eq!(c.run_head(id).await.unwrap().covered_rev, 9);
            assert_eq!(c.receipts(id).await.unwrap(), receipts);
            assert_eq!(c.intern_metrics(p.id, &[MetricSpec::scalar("loss")]).await.unwrap(), m);
            // Ids continue rather than restart.
            let next = c.put_run(&RunRecordV4 { name: "r2".into(), ..run }, None).await.unwrap().0;
            assert_eq!(next, RunId(id.0 + 1));
        }
    }

    #[tokio::test]
    async fn an_external_name_stays_with_the_first() {
        // What earlier versions wrote, and still write for whatever has no such name.
        let old = [
            r#"{"op":"project","v":{"id":1,"org":"local","slug":"east","created_at":5}}"#,
            r#"{"op":"run","v":{"id":1,"project":1,"name":"r","state":"created","version":1,"created_at":5,"updated_at":5}}"#,
        ];
        let old: Vec<Op> = old.iter().map(|op| serde_json::from_str(op).unwrap()).collect();
        assert!(old.iter().all(|op| !serde_json::to_string(op).unwrap().contains("external_name")));
        for compact_at in [u64::MAX, 1] {
            let dir = tempfile::tempdir().unwrap();
            let c = open(dir.path(), compact_at);
            c.import(old.clone()).await.unwrap();
            drop(c);
            let c = open(dir.path(), compact_at);
            let (p, run) = (c.get_project("east").await.unwrap(), RunId(1));
            assert_eq!((&p.external_name, c.get_run_by_id(run).await.unwrap().external_name), (&None, None));
            // Two at once: one wins, and both are told who.
            let (a, b) = tokio::join!(c.claim_project("x", "east", "a/b"), c.claim_project("y", "east", "c/d"));
            let owner = a.unwrap();
            assert_eq!((&owner, owner.org.as_str()), (&b.unwrap(), "local"));
            assert!(["a/b", "c/d"].contains(&owner.external_name.as_deref().unwrap()));
            let named = c.claim_run(run, "r é").await.unwrap();
            assert_eq!((named.external_name.as_deref(), named.version), (Some("r é"), 2));
            assert_eq!(c.claim_run(run, "r").await.unwrap(), named);
            // An update by someone who read the record before, or by a version without the field.
            let stale = RunRecordV4 { external_name: Some("other".into()), ..named.clone() };
            c.put_run(&stale, Some(2)).await.unwrap();
            c.import(vec![Op::Run(Box::new(RunRecordV4 { external_name: None, ..named }))]).await.unwrap();
            let made = c.claim_project("new", "new", "new/new").await.unwrap();
            drop(c);

            let c = open(dir.path(), compact_at);
            assert_eq!(c.get_project("east").await.unwrap(), owner);
            assert_eq!(c.ensure_project("other", "new").await.unwrap(), made);
            assert_eq!(c.get_run_by_id(run).await.unwrap().external_name.as_deref(), Some("r é"));
            assert!(matches!(c.claim_run(run, "nul\0").await, Ok(r) if r.external_name.as_deref() == Some("r é")));
            assert!(matches!(c.claim_project("x", "nul", "nul\0").await, Err(Error::Invalid(_))));
            assert!(c.get_project("nul").await.is_err());
        }
    }

    #[tokio::test]
    async fn a_torn_commit_is_dropped_whole() {
        let dir = tempfile::tempdir().unwrap();
        let c = open(dir.path(), u64::MAX);
        c.ensure_project("local", "one").await.unwrap();
        c.ensure_project("local", "two").await.unwrap();
        drop(c);
        let path = wal(dir.path(), 1);
        let bytes = std::fs::read(&path).unwrap();
        std::fs::write(&path, &bytes[..bytes.len() - 3]).unwrap();
        let c = open(dir.path(), u64::MAX);
        assert!(c.get_project("one").await.is_ok());
        assert!(c.get_project("two").await.is_err());
        c.ensure_project("local", "three").await.unwrap();
        drop(c);
        assert!(open(dir.path(), u64::MAX).get_project("three").await.is_ok());
    }

    /// Counts that are due stay due, unless the ones that come in are older than the newest seal.
    #[tokio::test]
    async fn a_seal_is_uncounted_until_its_counts_arrive() {
        // As written before there was a mark for it.
        let old = r#"{"op":"head","v":{"run":1,"head":{"head":7,"covered_rev":7,"snapshot_floor":2}}}"#;
        let head = RunHead { head: 7, covered_rev: 7, snapshot_floor: 2, recount: false };
        assert!(matches!(serde_json::from_str(old).unwrap(), Op::Head { run: RunId(1), head: h } if h == head));

        let dir = tempfile::tempdir().unwrap();
        let c = open(dir.path(), u64::MAX);
        let p = c.ensure_project("local", "east").await.unwrap().id;
        let run = RunRecordV4 { project: p, name: "r".into(), ..RunRecordV4::default() };
        let id = c.put_run(&run, None).await.unwrap().0;
        let seal = |covered_rev: i64, parts: Vec<SegmentPart>| SealCommit {
            run: id,
            covered_rev,
            parts,
            ..SealCommit::default()
        };
        let part = || vec![SegmentPart { path: "p".into(), run: id, ..SegmentPart::default() }];
        let counts = |rev, n| {
            let live = LiveSummary { nan_count: Some(n), ..LiveSummary::default() };
            SealCommit { run: id, live, counted_rev: Some(rev), ..SealCommit::default() }
        };
        c.commit_seal(&seal(1, vec![])).await.unwrap();
        assert!(!c.run_head(id).await.unwrap().recount, "nothing to count");
        c.commit_seal(&seal(2, part())).await.unwrap();
        c.commit_seal(&seal(3, vec![])).await.unwrap();
        c.commit_seal(&counts(2, 5)).await.unwrap();
        drop(c);
        let c = open(dir.path(), 1);
        assert!(c.run_head(id).await.unwrap().recount);
        assert_eq!(c.get_run_by_id(id).await.unwrap().nan_count, 0);
        c.commit_seal(&counts(3, 6)).await.unwrap();
        drop(c);
        let c = open(dir.path(), 1);
        assert!(!c.run_head(id).await.unwrap().recount);
        assert_eq!(c.get_run_by_id(id).await.unwrap().nan_count, 6);
    }

    /// Two copies of a run in the memory of one node may both want to publish its newest rows.
    #[tokio::test]
    async fn revisions_go_into_segments_once() {
        let dir = tempfile::tempdir().unwrap();
        let c = open(dir.path(), u64::MAX);
        let p = c.ensure_project("local", "east").await.unwrap().id;
        let run = RunRecordV4 { project: p, name: "r".into(), ..RunRecordV4::default() };
        let run = c.put_run(&run, None).await.unwrap().0;
        let part = |path: &str| SegmentPart { path: path.into(), run, ..SegmentPart::default() };
        let seal = |from, covered_rev, path| SealCommit {
            run,
            from_rev: Some(from),
            covered_rev,
            parts: vec![part(path)],
            ..SealCommit::default()
        };
        let moved = |r: Result<()>| matches!(r, Err(Error::Conflict(m)) if m == MOVED);
        let paths = async || c.list_parts(run).await.unwrap().into_iter().map(|p| p.path).collect::<Vec<_>>();
        c.commit_seal(&seal(0, 2, "a")).await.unwrap();
        assert!(moved(c.commit_seal(&seal(0, 3, "b")).await));
        // The same seal once more, because its reply got lost.
        c.commit_seal(&seal(0, 2, "a")).await.unwrap();
        assert_eq!((paths().await, c.run_head(run).await.unwrap().covered_rev), (vec!["a".to_owned()], 2));
        c.commit_seal(&seal(2, 3, "b")).await.unwrap();

        let swap = CompactionSwap {
            add: vec![part("ab")],
            retire: vec!["a".into(), "b".into()],
            snapshot_floor: 0,
            ..CompactionSwap::default()
        };
        c.commit_compaction(run, &swap).await.unwrap();
        assert!(moved(c.commit_compaction(run, &CompactionSwap { add: vec![part("ba")], ..swap }).await));
        c.commit_seal(&seal(2, 3, "b")).await.unwrap();
        assert_eq!(paths().await, ["ab"], "a repeated seal does not bring back what a merge has replaced");
    }

    /// Names of the projects a restart would find.
    fn found(dir: &Path) -> Vec<String> {
        load(dir).unwrap().state.projects().map(|(p, _)| p.slug.clone()).collect()
    }

    #[tokio::test]
    async fn a_failed_compaction_never_hides_a_commit() {
        // Creating the next log fails, then naming the next generation does.
        for (blocked, accepts) in [("catalog-000002.log", true), ("CURRENT.tmp", false)] {
            let dir = tempfile::tempdir().unwrap();
            let c = open(dir.path(), u64::MAX);
            c.ensure_project("local", "one").await.unwrap();
            drop(c);
            let blocked = dir.path().join(blocked);
            std::fs::create_dir(&blocked).unwrap();
            let c = open(dir.path(), 1);
            let mut acknowledged = vec!["one".to_owned()];
            for name in ["two", "three", "four"] {
                if c.ensure_project("local", name).await.is_ok() {
                    acknowledged.push(name.into());
                }
                assert_eq!(found(dir.path()), acknowledged, "{}", blocked.display());
            }
            // While it is uncertain which generation is next, commits are refused rather than lost.
            assert_eq!(acknowledged.len(), if accepts { 4 } else { 2 });
            std::fs::remove_dir(&blocked).unwrap();
            c.ensure_project("local", "last").await.unwrap();
            acknowledged.push("last".into());
            assert_eq!(found(dir.path()), acknowledged);
            assert!(!wal(dir.path(), 1).exists() && current(dir.path()).unwrap() > 1, "compaction went on");
            drop(c);
            assert_eq!(open(dir.path(), 1).list_projects().await.unwrap().len(), acknowledged.len());
        }
    }

    #[tokio::test]
    async fn a_generation_without_a_log_falls_back_to_the_one_before() {
        let dir = tempfile::tempdir().unwrap();
        let c = open(dir.path(), u64::MAX);
        c.ensure_project("local", "one").await.unwrap();
        // What older versions left when they could not create the next log: `CURRENT` names it, but
        // commits went on in this one.
        let state = load(dir.path()).unwrap().state;
        log::replace(&snap(dir.path(), 2), &encode(&state.dump()).unwrap()).unwrap();
        point(dir.path(), 2).unwrap();
        c.ensure_project("local", "two").await.unwrap();
        drop(c);
        assert_eq!(found(dir.path()), ["one", "two"]);
        let c = open(dir.path(), u64::MAX);
        c.ensure_project("local", "three").await.unwrap();
        drop(c);
        assert_eq!(found(dir.path()), ["one", "two", "three"]);
        // With nothing to fall back to, the log is lost.
        std::fs::remove_file(wal(dir.path(), 2)).unwrap();
        assert!(matches!(load(dir.path()), Err(Error::Corrupt(m)) if m.contains("catalog-000002.log is missing")));
    }

    #[tokio::test]
    async fn a_sample_that_somebody_changed_is_theirs() {
        for compact_at in [u64::MAX, 1] {
            let dir = tempfile::tempdir().unwrap();
            let c = open(dir.path(), compact_at);
            const EDITS: usize = 11;
            let mut made = vec![];
            for edit in 0..EDITS {
                let p = c.ensure_project("local", &format!("p{edit}")).await.unwrap().id;
                let run = RunId(c.reserve(IdKind::Run, 1).await.unwrap());
                let record =
                    RunRecordV4 { id: run, project: p, name: "sample".into(), version: 1, ..Default::default() };
                let attempt = GlobalAttemptId(c.reserve(IdKind::Attempt, 1).await.unwrap() as i32);
                let attempt = AttemptRecord { id: attempt, run, number: 1, ..Default::default() };
                let ops = vec![Op::Run(Box::new(record.clone())), Op::Attempt(attempt.clone())];
                if edit == 0 {
                    // All that older versions recorded, which might as well be somebody's own run.
                    c.import(ops).await.unwrap();
                } else {
                    c.replace_sample(p, ops).await.unwrap();
                    assert_eq!(c.sample(p).await.unwrap(), [run]);
                }
                // What the store itself does to a run leaves it a sample.
                c.commit_seal(&SealCommit { run, covered_rev: 4, ..SealCommit::default() }).await.unwrap();
                let spec = WriterSpec { label: "r0".into(), ..WriterSpec::default() };
                let table = TableFile {
                    path: format!("t{edit}"),
                    run,
                    kind: TableKind::Trace,
                    name: None,
                    step: 0,
                    rows: 0,
                    bytes: 0,
                    facts: serde_json::Value::Null,
                    created_at: 0,
                    retired_at: None,
                };
                match edit {
                    1 => drop(c.put_run(&record, Some(1)).await.unwrap()),
                    2 => drop(c.create_or_join_attempt(run, &NewAttempt::default()).await.unwrap()),
                    3 => c.delete_attempt(run, attempt.id).await.unwrap(),
                    4 => drop(c.register_writer(run, &spec).await.unwrap()),
                    5 => drop(c.register_schema(run, &SchemaOrPlacementSpec::Routing { experts: 2 }).await.unwrap()),
                    6 => drop(c.add_event(run, &Event { kind: "note".into(), ..Event::default() }).await.unwrap()),
                    7 => c.put_table(&table).await.unwrap(),
                    8 => c.claim(run).await.unwrap(),
                    9 => drop(c.patch_run(run, &PatchRun::default(), None).await.unwrap()),
                    10 => drop(c.claim_run(run, "mine").await.unwrap()),
                    _ => {}
                }
                made.push((p, run));
            }
            let untouched = c.ensure_project("local", "untouched").await.unwrap().id;
            let run = |id| RunRecordV4 { id: RunId(id), project: untouched, name: "s".into(), ..Default::default() };
            c.replace_sample(untouched, vec![Op::Run(Box::new(run(100)))]).await.unwrap();
            drop(c);

            let c = open(dir.path(), compact_at);
            for (edit, (p, run)) in made.into_iter().enumerate() {
                let refused = [c.sample(p).await.err(), c.replace_sample(p, vec![]).await.err()];
                assert!(
                    refused.iter().all(|e| matches!(e, Some(Error::Conflict(m)) if m.contains("'sample'"))),
                    "{edit}"
                );
                assert!(c.get_run_by_id(run).await.is_ok());
            }
            let old = c.replace_sample(untouched, vec![Op::Run(Box::new(run(101)))]).await.unwrap();
            assert_eq!((old.runs, c.sample(untouched).await.unwrap()), (vec![RunId(100)], vec![RunId(101)]));
            assert!(matches!(c.claim(RunId(100)).await, Err(Error::NotFound(_))), "it is gone");
        }
    }

    #[tokio::test]
    async fn type_changes_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let c = open(dir.path(), u64::MAX);
        let p = c.ensure_project("local", "east").await.unwrap().id;
        c.intern_metrics(p, &[MetricSpec::scalar("a")]).await.unwrap();
        for bad in [MetricSpec::fixed_counts("a"), MetricSpec::wall_time("a")] {
            assert!(matches!(c.intern_metrics(p, &[bad]).await, Err(Error::Invalid(_))));
        }
        let both = [MetricSpec::scalar("b"), MetricSpec::fixed_counts("b")];
        assert!(c.intern_metrics(p, &both).await.is_err());
    }
}
