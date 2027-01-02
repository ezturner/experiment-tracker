//! Binary write-ahead log with natural group commit.
//!
//! One thread owns the active file. While it waits for `fdatasync`, new batches queue up and share
//! the next one, so 64 ranks logging at once cost a handful of syncs instead of 64.

use super::{Hot, Published};
use crate::{
    events::{EventBus, StoreEvent},
    io_err, log, now_ms,
    wire::{Get, Put},
};
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use std::{
    collections::BTreeMap,
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
        mpsc,
    },
};
use tokio::sync::oneshot;
use trk_core::{
    Error, Receipt, Result, RunId,
    frame::{self, Frame},
};

const MAGIC: [u8; 4] = *b"TRKW";
pub const BATCH: u16 = 1;
pub const BUMP: u16 = 2;
const HEADER: usize = 24;
const MAX_BATCHES: usize = 64;
const MAX_BYTES: usize = 4 << 20;
const ROTATE: u64 = 64 << 20;

/// A record read back at startup. Bumps carry no frame.
pub struct Record<'a> {
    pub run: RunId,
    pub revision: i64,
    pub received_ms: i64,
    pub frame: Option<&'a [u8]>,
}

fn push(out: &mut Vec<u8>, run: RunId, revision: i64, received_ms: i64, frame: Option<&[u8]>) {
    let mut head = Put(Vec::with_capacity(HEADER));
    head.i64(run.0);
    head.i64(revision);
    head.i64(received_ms);
    log::push_frame(out, MAGIC, if frame.is_some() { BATCH } else { BUMP }, &[&head.0, frame.unwrap_or_default()]);
}

fn parse(kind: u16, payload: &[u8]) -> Result<Record<'_>> {
    let mut g = Get(payload);
    let (run, revision, received_ms) = (RunId(g.i64()?), g.i64()?, g.i64()?);
    match kind {
        BATCH => Ok(Record { run, revision, received_ms, frame: Some(g.0) }),
        BUMP => Ok(Record { run, revision, received_ms, frame: None }),
        other => Err(Error::Corrupt(format!("unknown WAL record {other}"))),
    }
}

/// Files that are complete but not yet covered by segments: newest revision per run.
#[derive(Default)]
pub struct Files {
    closed: Vec<(PathBuf, FxHashMap<RunId, i64>, u64)>,
    active: FxHashMap<RunId, i64>,
    active_bytes: u64,
}

impl Files {
    /// Deletes files whose every record is in a segment. `covered` is `None` for a run that no
    /// longer exists.
    pub fn retire(&mut self, covered: impl Fn(RunId) -> Option<i64>) {
        self.closed.retain(|(path, runs, _)| {
            let needed = runs.iter().any(|(run, rev)| covered(*run).is_some_and(|c| c < *rev));
            if !needed && let Err(e) = std::fs::remove_file(path) {
                tracing::warn!("could not remove a retired WAL file: {e}");
                return true;
            }
            needed
        });
    }
    pub fn size(&self) -> (u64, usize) {
        (self.closed.iter().map(|f| f.2).sum::<u64>() + self.active_bytes, self.closed.len() + 1)
    }

    /// Valid byte offsets of every closed WAL file, keyed by file number.
    pub fn offsets(&self) -> BTreeMap<u64, u64> {
        let mut out = BTreeMap::new();
        for (p, _, valid) in &self.closed {
            if let Some(n) =
                p.file_name().and_then(|s| s.to_str()).and_then(|s| s.strip_suffix(".wal")).and_then(|s| s.parse().ok())
            {
                out.insert(n, *valid);
            }
        }
        out
    }
}

pub enum Body {
    Batch { digest: [u8; 32], frame: bytes::Bytes, decoded: Box<Frame> },
    Bump,
}

pub struct Job {
    pub hot: Arc<Hot>,
    pub body: Body,
    /// Lease epoch captured when the job was submitted (used by cluster fencing).
    pub epoch: Option<i64>,
    /// In-flight byte budget permit released automatically once the job settles or drops.
    pub _permit: Option<tokio::sync::OwnedSemaphorePermit>,
    pub reply: oneshot::Sender<Result<Receipt>>,
}

#[derive(Default)]
pub struct Counters {
    pub batches: AtomicU64,
    pub points: AtomicU64,
    pub commits: AtomicU64,
    /// Bytes held by every live table.
    pub live_bytes: std::sync::atomic::AtomicUsize,
}

pub struct Wal {
    queue: Option<mpsc::Sender<Job>>,
    thread: Option<std::thread::JoinHandle<()>>,
    pub files: Arc<Mutex<Files>>,
}

fn path(dir: &Path, n: u64) -> PathBuf {
    dir.join(format!("{n:012}.wal"))
}

fn numbers(dir: &Path) -> Result<Vec<u64>> {
    let mut out = vec![];
    for entry in std::fs::read_dir(dir).map_err(io_err("list WAL directory"))? {
        let name = entry.map_err(io_err("list WAL directory"))?.file_name();
        if let Some(n) = name.to_str().and_then(|n| n.strip_suffix(".wal")).and_then(|n| n.parse().ok()) {
            out.push(n);
        }
    }
    out.sort_unstable();
    Ok(out)
}

/// Replays every record in order. Only the last file may end in a torn frame: earlier ones were
/// synced before the next was started.
pub fn replay(dir: &Path, mut f: impl FnMut(Record<'_>) -> Result<()>) -> Result<(Files, u64)> {
    let (mut files, mut last) = (Files::default(), 0);
    if !dir.exists() {
        return Ok((files, last));
    }
    let numbers = numbers(dir)?;
    for (i, n) in numbers.iter().enumerate() {
        let path = path(dir, *n);
        let mut runs = FxHashMap::default();
        let extent = log::read(&path, MAGIC, |kind, payload| {
            let r = parse(kind, payload)?;
            let newest = runs.entry(r.run).or_insert(r.revision);
            *newest = r.revision.max(*newest);
            f(r)
        })?;
        if extent.is_torn() {
            if i + 1 < numbers.len() {
                return Err(Error::Corrupt(format!("{} is damaged", path.display())));
            }
            tracing::warn!("ignoring {} bytes of a torn WAL group", extent.total - extent.valid);
        }
        files.closed.push((path, runs, extent.valid));
        last = *n;
    }
    Ok((files, last))
}

/// Reads only records appended after `offsets` across all WAL files, updating `offsets` in place.
pub fn tail(dir: &Path, offsets: &mut BTreeMap<u64, u64>, mut f: impl FnMut(Record<'_>) -> Result<()>) -> Result<()> {
    if !dir.exists() {
        return Ok(());
    }
    let nums = numbers(dir)?;
    offsets.retain(|k, _| nums.binary_search(k).is_ok());
    for n in nums {
        let path = path(dir, n);
        let offset = offsets.get(&n).copied().unwrap_or(0);
        let extent = log::read_from(&path, offset, MAGIC, |kind, payload| f(parse(kind, payload)?))?;
        offsets.insert(n, extent.valid);
    }
    Ok(())
}

/// Drops everything after `valid`. The bytes were never acknowledged, but are kept in a `.torn`
/// file next to the log in case the damage has another cause than a crash.
fn cut_tail(path: &Path, valid: u64) -> std::io::Result<()> {
    let mut file = std::fs::OpenOptions::new().read(true).write(true).open(path)?;
    if file.metadata()?.len() <= valid {
        return Ok(());
    }
    let mut tail = vec![];
    file.seek(SeekFrom::Start(valid))?;
    file.read_to_end(&mut tail)?;
    if tail.iter().any(|b| *b != 0) {
        std::fs::write(path.with_extension("torn"), &tail)?;
    }
    file.set_len(valid)?;
    file.sync_all()
}

impl Wal {
    /// Starts a fresh file after `last`. A torn tail is cut off first: only the last file may have
    /// one, and this file is about to stop being the last.
    pub fn start(
        dir: PathBuf,
        files: Files,
        last: u64,
        counters: Arc<Counters>,
        events: Arc<EventBus>,
    ) -> Result<Self> {
        std::fs::create_dir_all(&dir).map_err(io_err("create WAL directory"))?;
        for (path, _, valid) in &files.closed {
            cut_tail(path, *valid).map_err(io_err("repair a torn WAL file"))?;
        }
        let number = last + 1;
        let writer = log::Writer::open(&path(&dir, number), 0)?;
        log::sync_dir(&dir)?;
        let files = Arc::new(Mutex::new(files));
        let (queue, jobs) = mpsc::channel();
        let mut committer = Committer { dir, number, writer, files: files.clone(), counters, events };
        let thread = std::thread::Builder::new()
            .name("trk-wal".into())
            .spawn(move || committer.run(&jobs))
            .map_err(io_err("start WAL thread"))?;
        Ok(Self { queue: Some(queue), thread: Some(thread), files })
    }

    pub fn submit(&self, job: Job) -> Result<()> {
        let stopped = || Error::Unavailable("the store is shutting down".into());
        self.queue.as_ref().ok_or_else(stopped)?.send(job).map_err(|_| stopped())
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        // Closing the queue ends the thread after it commits what is already in it.
        drop(self.queue.take());
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

struct Committer {
    dir: PathBuf,
    number: u64,
    writer: log::Writer,
    files: Arc<Mutex<Files>>,
    counters: Arc<Counters>,
    events: Arc<EventBus>,
}

/// What one job turned into while its group was assembled.
pub(crate) enum Outcome {
    Write(i64),
    /// Already accepted, here or earlier in this group. Acknowledged after the sync either way.
    Duplicate(i64),
    Refused(Error),
}

/// Takes a job and as many more as are already waiting, up to what one commit should hold.
pub(crate) fn group(first: Job, mut more: impl FnMut() -> Option<Job>) -> Vec<Job> {
    let size = |j: &Job| if let Body::Batch { frame, .. } = &j.body { frame.len() } else { 0 };
    let mut bytes = size(&first);
    let mut group = vec![first];
    while group.len() < MAX_BATCHES && bytes < MAX_BYTES {
        let Some(job) = more() else { break };
        bytes += size(&job);
        group.push(job);
    }
    group
}

/// Gives each new batch the next revision of its run and spots the ones that were sent before.
pub(crate) fn assign(group: &[Job]) -> Vec<Outcome> {
    let mut heads: FxHashMap<RunId, i64> = FxHashMap::default();
    let mut fresh: FxHashMap<(RunId, i32, i32, i64), (i64, [u8; 32])> = FxHashMap::default();
    let mut outcomes = Vec::with_capacity(group.len());
    for job in group {
        let run = job.hot.run;
        let mut next = || {
            let head = heads.entry(run).or_insert_with(|| job.hot.head());
            *head += 1;
            *head
        };
        outcomes.push(match &job.body {
            Body::Batch { digest, frame, decoded } => {
                let k = &decoded.key;
                let known = fresh.get(&(run, k.attempt, k.writer, k.seq)).copied();
                match known.map(Ok).or_else(|| job.hot.receipt(k.attempt, k.writer, k.seq).transpose()) {
                    Some(Ok((rev, d))) if d == *digest => Outcome::Duplicate(rev),
                    Some(Ok(_)) => Outcome::Refused(Error::Conflict(format!(
                        "seq {} was already used by this writer for different data",
                        k.seq
                    ))),
                    Some(Err(e)) => Outcome::Refused(e),
                    // Only a batch that is new: older versions accepted larger ones, and a retry of
                    // one of those still gets its receipt.
                    None => match frame::check_size(frame) {
                        Err(e) => Outcome::Refused(e),
                        Ok(()) => {
                            let rev = next();
                            fresh.insert((run, k.attempt, k.writer, k.seq), (rev, *digest));
                            Outcome::Write(rev)
                        }
                    },
                }
            }
            Body::Bump => Outcome::Write(next()),
        });
    }
    outcomes
}

/// Publishes what was written and answers everybody. `written` is the fate of a run's batches.
pub(crate) fn settle(
    group: Vec<Job>,
    outcomes: Vec<Outcome>,
    counters: &Counters,
    events: &EventBus,
    now: i64,
    written: impl Fn(RunId) -> Result<()>,
) {
    let mut advanced: FxHashMap<RunId, (trk_core::ProjectId, i64, trk_core::Watermarks)> = FxHashMap::default();
    for (mut job, outcome) in group.into_iter().zip(outcomes) {
        let result = match (outcome, written(job.hot.run)) {
            (Outcome::Refused(e), _) | (_, Err(e)) => Err(e),
            (Outcome::Duplicate(rev), Ok(())) => Ok(job.hot.receipt_for(rev, true)),
            (Outcome::Write(rev), Ok(())) => {
                if let Body::Batch { digest, decoded, .. } = &job.body {
                    counters.batches.fetch_add(1, Relaxed);
                    counters.points.fetch_add(decoded.scalars.len() as u64, Relaxed);
                    let p = Published { digest: *digest, revision: rev, received_ms: now };
                    job.hot.publish(p, decoded, counters);
                } else {
                    job.hot.publish_bump(rev, now);
                }
                let receipt = job.hot.receipt_for(rev, false);
                advanced
                    .entry(job.hot.run)
                    .and_modify(|e| {
                        if rev > e.1 {
                            e.1 = rev;
                            e.2 = receipt.watermarks;
                        }
                    })
                    .or_insert((job.hot.project, rev, receipt.watermarks));
                Ok(receipt)
            }
        };
        // Release the queue budget before waking the caller so an immediate retry never observes
        // its own just-completed batch still holding permits.
        drop(job._permit.take());
        // The caller may have gone away; the batch is durable regardless.
        let _ = job.reply.send(result);
    }
    for (run, (project, snapshot, watermarks)) in advanced {
        events.emit(StoreEvent::RunMetrics { project, run, snapshot, watermarks, received_ms: now });
    }
}

impl Committer {
    fn run(&mut self, jobs: &mpsc::Receiver<Job>) {
        while let Ok(first) = jobs.recv() {
            self.commit(group(first, || jobs.try_recv().ok()));
        }
    }

    fn commit(&mut self, group: Vec<Job>) {
        let now = now_ms();
        let outcomes = assign(&group);
        let mut heads: FxHashMap<RunId, i64> = FxHashMap::default();
        let mut buf = Vec::with_capacity(4096);
        for (job, outcome) in group.iter().zip(&outcomes) {
            if let Outcome::Write(rev) = outcome {
                heads.insert(job.hot.run, *rev);
                let frame = if let Body::Batch { frame, .. } = &job.body { Some(&frame[..]) } else { None };
                push(&mut buf, job.hot.run, *rev, now, frame);
            }
        }
        let written = if buf.is_empty() { Ok(()) } else { self.write(&buf, &heads) };
        settle(group, outcomes, &self.counters, &self.events, now, |_| {
            written.as_ref().map(drop).map_err(|e| Error::Unavailable(e.to_string()))
        });
    }

    fn write(&mut self, buf: &[u8], heads: &FxHashMap<RunId, i64>) -> Result<()> {
        if self.writer.len >= ROTATE {
            let next = log::Writer::open(&path(&self.dir, self.number + 1), 0)?;
            log::sync_dir(&self.dir)?;
            let bytes = std::mem::replace(&mut self.writer, next).len;
            let mut files = self.files.lock();
            let runs = std::mem::take(&mut files.active);
            files.closed.push((path(&self.dir, self.number), runs, bytes));
            files.active_bytes = 0;
            self.number += 1;
        }
        // Recorded before the write, so a file is never retired while a record is on its way in.
        {
            let mut files = self.files.lock();
            for (run, head) in heads {
                files.active.insert(*run, *head);
            }
        }
        self.writer.append(buf)?;
        self.files.lock().active_bytes = self.writer.len;
        self.counters.commits.fetch_add(1, Relaxed);
        Ok(())
    }
}
