//! Mode 1 catalog: an append-only CRC32C journal plus a compacted snapshot, switched by `CURRENT`.
//!
//! ```text
//! CURRENT                 {"generation":3}          replaced atomically (tmp, fsync, rename)
//! catalog-000003.snap     the whole catalog when generation 3 began
//! catalog-000003.log      one frame per commit since
//! ```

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
    log: Arc<Mutex<(u64, log::Writer)>>,
    compact_at: u64,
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

fn replay(path: &Path, state: &mut State) -> Result<log::Extent> {
    log::read(path, MAGIC, |_, payload| {
        let ops: Vec<Op> = serde_json::from_slice(payload)
            .map_err(|e| Error::Corrupt(format!("catalog entry in {}: {e}", path.display())))?;
        ops.into_iter().for_each(|op| state.apply(op));
        Ok(())
    })
}

/// Loads the catalog without changing anything on disk. Returns the generation and log extent.
pub fn load(dir: &Path) -> Result<(State, u64, log::Extent)> {
    let mut state = State::default();
    let current = dir.join("CURRENT");
    let empty = log::Extent { valid: 0, total: 0 };
    if !current.exists() {
        return Ok((state, 0, empty));
    }
    let text = std::fs::read(&current).map_err(io_err("read CURRENT"))?;
    let Current { generation } =
        serde_json::from_slice(&text).map_err(|_| Error::Corrupt("CURRENT is unreadable".into()))?;
    let snapshot = snap(dir, generation);
    // Written and synced before CURRENT pointed at it, so any damage is real.
    if replay(&snapshot, &mut state)?.is_torn() {
        return Err(Error::Corrupt(format!("{} is damaged", snapshot.display())));
    }
    let path = wal(dir, generation);
    let extent = if path.exists() { replay(&path, &mut state)? } else { empty };
    Ok((state, generation, extent))
}

impl FileJournal {
    /// Opens or creates the catalog. The caller holds `writer.lock`.
    pub fn open(dir: &Path) -> Result<(Self, State)> {
        std::fs::create_dir_all(dir).map_err(io_err("create catalog directory"))?;
        let (state, mut generation, extent) = load(dir)?;
        if extent.is_torn() {
            tracing::warn!("dropping {} bytes of a torn catalog commit", extent.total - extent.valid);
        }
        if generation == 0 {
            generation = 1;
            start(dir, generation, &state)?;
        }
        let writer = log::Writer::open(&wal(dir, generation), extent.valid)?;
        log::sync_dir(dir)?;
        let log = Arc::new(Mutex::new((generation, writer)));
        Ok((Self { dir: dir.to_owned(), log, compact_at: COMPACT_AT }, state))
    }

    #[cfg(test)]
    fn with_compact_at(mut self, bytes: u64) -> Self {
        self.compact_at = bytes;
        self
    }
}

/// Writes the snapshot of a generation and points `CURRENT` at it.
fn start(dir: &Path, generation: u64, state: &State) -> Result<()> {
    log::replace(&snap(dir, generation), &encode(&state.dump())?)?;
    let current = serde_json::to_vec(&Current { generation }).unwrap_or_default();
    log::replace(&dir.join("CURRENT"), &current)
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f).await.map_err(|_| Error::Unavailable("catalog task failed".into()))?
}

#[async_trait]
impl Journal for FileJournal {
    async fn commit(&self, _: Option<Turn>, ops: Arc<Vec<Op>>) -> Result<()> {
        let log = self.log.clone();
        blocking(move || {
            let frame = encode(&ops)?;
            log.lock().1.append(&frame)
        })
        .await
    }

    async fn applied(&self, state: &RwLock<State>) -> Result<()> {
        if self.log.lock().1.len < self.compact_at {
            return Ok(());
        }
        // Commits are serialized by the catalog, so nothing lands between the dump and the switch.
        let dir = self.dir.clone();
        let mut log = self.log.lock();
        let (old, next) = (log.0, log.0 + 1);
        start(&dir, next, &state.read())?;
        *log = (next, log::Writer::open(&wal(&dir, next), 0)?);
        log::sync_dir(&dir)?;
        for path in [snap(&dir, old), wal(&dir, old)] {
            if let Err(e) = std::fs::remove_file(&path) {
                tracing::warn!("could not remove old catalog file: {e}");
            }
        }
        Ok(())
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
        traits::{LiveSummary, NewAttempt, ReceiptBlock, ReceiptEntry, RunStoreV4, SealCommit, SegmentPart},
    };
    use trk_core::{MetricSpec, RunId, RunRecordV4, RunState, SummaryValues, WriterSpec};

    fn open(dir: &Path, compact_at: u64) -> Catalog {
        let (journal, state) = FileJournal::open(dir).unwrap();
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
