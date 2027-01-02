//! The catalog's rules, independent of where it is persisted.
//!
//! A mutation is planned against [`State`] as a list of [`Op`]s, which are plain upserts. A journal
//! commits them, and only then are they applied here. Both backends therefore enforce the same
//! rules, and memory never runs ahead of the disk or the database.

use crate::{
    now_ms,
    summary::SummaryCache,
    traits::{
        CompactionSwap, ConsoleChunkRecord, LiveSummary, MOVED, MetricDict, NewAttempt, PartKind, ReceiptBlock,
        ReceiptEntry, SealCommit, SegmentPart, TableFile, TableKind,
    },
};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, HashMap, HashSet, hash_map::Entry},
    sync::Arc,
    time::Duration,
};
use trk_core::{
    AttemptRecord, Error, Event, GlobalAttemptId, HistoryParent, MetricDef, MetricId, MetricSpec, ProjectId,
    ProjectRecord, Result, RunId, RunRecordV4, RunState, SchemaOrPlacementSpec, Version, WriterId, WriterRecord,
    WriterSpec,
    api::PatchRun,
    artifact::{
        ArtifactAlias, ArtifactDetail, ArtifactEdge, ArtifactEdgeDirection, ArtifactEdgeInfo, ArtifactFile, ArtifactId,
        ArtifactRecord, ArtifactSummary, ArtifactVersionId, ArtifactVersionRecord, BlobRecord, CreateArtifact,
        PatchArtifact, SweepRecord, check_alias, check_blake3, check_content_type, manifest_digest,
    },
    auth::{
        ApiKeyId, ApiKeyRecord, CreateUserRequest, PatchUserRequest, ProjectMembership, Role, SessionRecord, UserId,
        UserRecord, check_api_key_name, normalize_email, normalize_project_scopes,
    },
    check_slug, check_step, check_text,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunHead {
    /// Highest revision recorded here. The WAL may hold newer ones.
    pub head: i64,
    /// Everything up to this revision is in segments, so recovery skips it.
    pub covered_rev: i64,
    /// Oldest snapshot that still reads exactly.
    pub snapshot_floor: i64,
    /// The newest segments are missing from the counts and extremes in the run's record.
    #[serde(default)]
    pub recount: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LineageRef {
    pub parent: RunId,
    pub child: RunId,
    pub pinned_snapshot: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Lease {
    pub run: RunId,
    pub owner: String,
    pub epoch: i64,
    pub until_ms: i64,
}

/// One upsert. Journals store these; replaying them in order rebuilds the catalog.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", content = "v", rename_all = "snake_case")]
pub enum Op {
    Project(ProjectRecord),
    Run(Box<RunRecordV4>),
    Attempt(AttemptRecord),
    Writer(WriterRecord),
    Metric(MetricDef),
    Schema {
        run: RunId,
        id: u32,
        spec: SchemaOrPlacementSpec,
    },
    Event {
        run: RunId,
        event: Event,
    },
    LineageRef(LineageRef),
    Part(SegmentPart),
    Head {
        run: RunId,
        head: RunHead,
    },
    #[serde(with = "packed_receipts")]
    Receipts(ReceiptBlock),
    Lease(Lease),
    Table(TableFile),
    ConsoleChunk(ConsoleChunkRecord),
    /// Ids below these are taken. Only a shared catalog records it.
    Next(Next),
    /// The one op that is not an upsert: these runs and all that belongs to them are gone. It comes
    /// first in its commit, so that new runs may take their names.
    Purge {
        runs: Vec<RunId>,
    },
    /// Whether these runs are the seeder's alone, see [`RunGraph::sample`].
    Sample {
        runs: Vec<RunId>,
        ours: bool,
    },
    Blob(BlobRecord),
    Artifact(ArtifactRecord),
    ArtifactVersion(ArtifactVersionRecord),
    ArtifactAlias(ArtifactAlias),
    ArtifactAliasRemove {
        artifact: ArtifactId,
        alias: String,
    },
    ArtifactEdge(ArtifactEdge),
    Sweep(SweepRecord),
    User(UserRecord),
    ProjectMember(ProjectMembership),
    ProjectMemberRemove {
        project: String,
        user_id: UserId,
    },
    ApiKey(ApiKeyRecord),
    Session(SessionRecord),
    /// Removes sessions that expired or were revoked at or before `before_ms`.
    SessionPrune {
        before_ms: i64,
    },
}

/// What a new sample took the place of.
#[derive(Debug, Default)]
pub struct Replaced {
    pub runs: Vec<RunId>,
    pub files: Vec<String>,
}

/// `host_meta` of a sample that is to look live: nobody else sends its heartbeats.
pub const LIVE_SAMPLE: (&str, &str) = ("sample", "live");

/// Receipts are 48 bytes each and come by the thousand, so they are packed rather than spelled out.
mod packed_receipts {
    use super::*;
    use serde::{Deserializer, Serializer, de::Error as _};

    #[derive(Serialize, Deserialize)]
    struct Packed {
        run: RunId,
        attempt: GlobalAttemptId,
        writer: WriterId,
        min: i64,
        data: String,
    }

    pub fn serialize<S: Serializer>(b: &ReceiptBlock, s: S) -> Result<S::Ok, S::Error> {
        let mut data = Vec::with_capacity(b.entries.len() * 48);
        for e in &b.entries {
            data.extend_from_slice(&e.seq.to_le_bytes());
            data.extend_from_slice(&e.snapshot.to_le_bytes());
            data.extend_from_slice(&e.digest);
        }
        Packed { run: b.run, attempt: b.attempt, writer: b.writer, min: b.min_retained_seq, data: B64.encode(data) }
            .serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<ReceiptBlock, D::Error> {
        let p = Packed::deserialize(d)?;
        let data = B64.decode(&p.data).map_err(D::Error::custom)?;
        let (rows, rest) = data.as_chunks::<48>();
        if !rest.is_empty() {
            return Err(D::Error::custom("receipt block is truncated"));
        }
        let word = |r: &[u8; 48], at: usize| {
            let mut w = [0; 8];
            w.copy_from_slice(&r[at..at + 8]);
            i64::from_le_bytes(w)
        };
        let entries = rows.iter().map(|r| {
            let mut digest = [0; 32];
            digest.copy_from_slice(&r[16..]);
            ReceiptEntry { seq: word(r, 0), snapshot: word(r, 8), digest }
        });
        Ok(ReceiptBlock {
            run: p.run,
            attempt: p.attempt,
            writer: p.writer,
            min_retained_seq: p.min,
            entries: entries.collect(),
        })
    }
}

/// What queries need to know about a run, behind an `Arc` so a read clones nothing.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RunGraph {
    pub run: RunId,
    pub project: ProjectId,
    pub name: Arc<str>,
    pub parent: Option<HistoryParent>,
    /// Ordered by number, which is also id order.
    pub attempts: Vec<AttemptRecord>,
    /// Ordered by id.
    pub writers: Vec<WriterRecord>,
    pub schemas: BTreeMap<u32, Arc<SchemaOrPlacementSpec>>,
    pub deleted: bool,
    /// Made by the seeder and changed by nobody since. Only such runs are replaced by the next
    /// seeding. Names say nothing about it: anybody may call a run `lr-sweep-00001`.
    pub sample: bool,
}

impl RunGraph {
    pub fn attempt(&self, id: GlobalAttemptId) -> Option<&AttemptRecord> {
        self.attempts.iter().find(|a| a.id == id)
    }
    pub fn writer(&self, id: WriterId) -> Option<&WriterRecord> {
        self.writers.binary_search_by_key(&id, |w| w.id).ok().map(|i| &self.writers[i])
    }
}

#[derive(Default)]
struct RunEntry {
    record: RunRecordV4,
    graph: Arc<RunGraph>,
    events: Vec<Event>,
    parts: BTreeMap<String, SegmentPart>,
    head: RunHead,
    receipts: HashMap<(GlobalAttemptId, WriterId), ReceiptBlock>,
    children: Vec<LineageRef>,
    lease: Option<Lease>,
    tables: BTreeMap<String, TableFile>,
    console_chunks: BTreeMap<(GlobalAttemptId, WriterId, trk_core::console::ConsoleStream, i64), ConsoleChunkRecord>,
    next_console_ingest_seq: i64,
    next_console_line: i64,
    /// Value of [`State::changes`] when the manifest or an attempt last changed.
    version: u64,
    /// Set by [`State::update_live`] (in-memory only) and cleared when `Op::Run` is durably applied.
    live_dirty: bool,
}

#[derive(Default)]
struct ProjectEntry {
    metrics: Arc<MetricDict>,
    summary: SummaryCache,
    names: HashMap<String, RunId>,
}

#[derive(Default)]
pub struct State {
    projects: BTreeMap<ProjectId, (ProjectRecord, ProjectEntry)>,
    slugs: HashMap<String, ProjectId>,
    runs: HashMap<RunId, RunEntry>,
    blobs: BTreeMap<(String, String), BlobRecord>,
    artifacts: BTreeMap<ArtifactId, ArtifactRecord>,
    artifact_names: HashMap<(ProjectId, String), ArtifactId>,
    artifact_versions: BTreeMap<ArtifactVersionId, ArtifactVersionRecord>,
    artifact_version_index: HashMap<(ArtifactId, i32), ArtifactVersionId>,
    artifact_aliases: BTreeMap<(ArtifactId, String), ArtifactAlias>,
    artifact_edges: BTreeMap<(RunId, ArtifactVersionId, ArtifactEdgeDirection), ArtifactEdge>,
    sweeps: BTreeMap<(ProjectId, String), SweepRecord>,
    users: BTreeMap<UserId, UserRecord>,
    user_emails: HashMap<String, UserId>,
    user_subs: HashMap<(String, String), UserId>,
    project_members: BTreeMap<(String, UserId), ProjectMembership>,
    api_keys: BTreeMap<ApiKeyId, ApiKeyRecord>,
    api_key_hashes: HashMap<String, ApiKeyId>,
    sessions: BTreeMap<String, SessionRecord>,
    session_hashes: HashMap<String, String>,
    pub next: Next,
    changes: u64,
}

fn one_i64() -> i64 {
    1
}

/// Next free ids. Either one process owns the store, or nodes plan one at a time and record this.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Next {
    pub project: i64,
    pub run: i64,
    pub attempt: i32,
    pub writer: i32,
    pub metric: i32,
    pub event: i64,
    #[serde(default = "one_i64")]
    pub artifact: i64,
    #[serde(default = "one_i64")]
    pub artifact_version: i64,
    #[serde(default = "one_i64")]
    pub sweep: i64,
    #[serde(default = "one_i64")]
    pub user: i64,
    #[serde(default = "one_i64")]
    pub api_key: i64,
}
impl Default for Next {
    fn default() -> Self {
        Self {
            project: 1,
            run: 1,
            attempt: 1,
            writer: 1,
            metric: 1,
            event: 1,
            artifact: 1,
            artifact_version: 1,
            sweep: 1,
            user: 1,
            api_key: 1,
        }
    }
}

fn no_run(run: RunId) -> Error {
    Error::NotFound(format!("run {run} not found"))
}
fn exhausted() -> Error {
    Error::Unavailable("identifier space is exhausted".into())
}
fn take32(next: &mut i32) -> Result<i32> {
    let id = *next;
    *next = id.checked_add(1).ok_or_else(exhausted)?;
    Ok(id)
}

impl State {
    // ---------------------------------------------------------------------------------- apply

    pub fn apply(&mut self, op: Op) {
        if let Op::Attempt(AttemptRecord { run, .. }) | Op::Part(SegmentPart { run, .. }) | Op::Head { run, .. } = &op
            && let Some(entry) = self.runs.get_mut(run)
        {
            self.changes += 1;
            entry.version = self.changes;
        }
        match op {
            Op::Project(p) => {
                self.next.project = self.next.project.max(p.id.0 + 1);
                self.slugs.insert(p.slug.clone(), p.id);
                match self.projects.entry(p.id) {
                    std::collections::btree_map::Entry::Occupied(mut e) => e.get_mut().0 = p,
                    std::collections::btree_map::Entry::Vacant(e) => {
                        e.insert((p, ProjectEntry::default()));
                    }
                }
            }
            Op::Run(mut r) => {
                self.next.run = self.next.run.max(r.id.0 + 1);
                let entry = self.runs.entry(r.id).or_default();
                // An older node of the cluster does not know this field and leaves it out.
                r.external_name = r.external_name.or(entry.record.external_name.take());
                let graph = Arc::make_mut(&mut entry.graph);
                (graph.run, graph.project, graph.parent) = (r.id, r.project, r.history_parent);
                (graph.name, graph.deleted) = (r.name.as_str().into(), r.deleted_at.is_some());
                if let Some((_, p)) = self.projects.get_mut(&r.project) {
                    if r.deleted_at.is_none() {
                        p.names.insert(r.name.clone(), r.id);
                        p.summary.upsert(&r);
                    } else {
                        if p.names.get(&r.name) == Some(&r.id) {
                            p.names.remove(&r.name);
                        }
                        p.summary.remove(r.id);
                    }
                }
                entry.record = *r;
                entry.live_dirty = false;
            }
            Op::Attempt(a) => {
                self.next.attempt = self.next.attempt.max(a.id.0.saturating_add(1));
                let Some(entry) = self.runs.get_mut(&a.run) else { return };
                entry.head.head = entry.head.head.max(a.created_rev);
                let list = &mut Arc::make_mut(&mut entry.graph).attempts;
                match list.iter_mut().find(|x| x.id == a.id) {
                    Some(old) => *old = a,
                    None => {
                        list.push(a);
                        list.sort_by_key(|a| a.number);
                    }
                }
            }
            Op::Writer(w) => {
                self.next.writer = self.next.writer.max(w.id.0.saturating_add(1));
                let Some(entry) = self.runs.get_mut(&w.run) else { return };
                let list = &mut Arc::make_mut(&mut entry.graph).writers;
                match list.binary_search_by_key(&w.id, |x| x.id) {
                    Ok(i) => list[i] = w,
                    Err(i) => list.insert(i, w),
                }
            }
            Op::Metric(m) => {
                self.next.metric = self.next.metric.max(m.id.0.saturating_add(1));
                let Some((_, p)) = self.projects.get_mut(&m.project) else { return };
                let dict = Arc::make_mut(&mut p.metrics);
                dict.by_name.insert(m.spec.name.as_str().into(), m.id);
                dict.by_id.insert(m.id, Arc::new(m));
            }
            Op::Schema { run, id, spec } => {
                if let Some(entry) = self.runs.get_mut(&run) {
                    Arc::make_mut(&mut entry.graph).schemas.insert(id, Arc::new(spec));
                }
            }
            Op::Event { run, event } => {
                self.next.event = self.next.event.max(event.id + 1);
                if let Some(entry) = self.runs.get_mut(&run) {
                    entry.events.push(event);
                }
            }
            Op::LineageRef(r) => {
                if let Some(entry) = self.runs.get_mut(&r.parent) {
                    entry.children.retain(|c| c.child != r.child);
                    entry.children.push(r);
                }
            }
            Op::Part(p) => {
                if let Some(entry) = self.runs.get_mut(&p.run) {
                    entry.parts.insert(p.path.clone(), p);
                }
            }
            Op::Head { run, head } => {
                if let Some(entry) = self.runs.get_mut(&run) {
                    entry.head = head;
                }
            }
            Op::Receipts(b) => {
                let Some(entry) = self.runs.get_mut(&b.run) else { return };
                match entry.receipts.entry((b.attempt, b.writer)) {
                    Entry::Vacant(e) => {
                        e.insert(b);
                    }
                    Entry::Occupied(mut e) => {
                        let old = e.get_mut();
                        old.min_retained_seq = b.min_retained_seq;
                        // A seal that is repeated brings its receipts again.
                        let again: HashSet<i64> = b.entries.iter().map(|e| e.seq).collect();
                        old.entries.retain(|x| x.seq >= b.min_retained_seq && !again.contains(&x.seq));
                        old.entries.extend(b.entries);
                    }
                }
            }
            Op::Lease(l) => {
                if let Some(entry) = self.runs.get_mut(&l.run) {
                    entry.lease = Some(l);
                }
            }
            Op::Table(t) => {
                if let Some(entry) = self.runs.get_mut(&t.run) {
                    entry.tables.insert(t.path.clone(), t);
                }
            }
            Op::ConsoleChunk(c) => {
                if let Some(entry) = self.runs.get_mut(&c.run) {
                    entry.next_console_ingest_seq = entry.next_console_ingest_seq.max(c.ingest_seq + 1);
                    entry.next_console_line = entry.next_console_line.max(c.base_line + i64::from(c.lines.max(0)));
                    entry.console_chunks.insert((c.attempt, c.writer, c.stream, c.chunk_seq), c);
                }
            }
            Op::Next(n) => {
                let next = &mut self.next;
                next.project = next.project.max(n.project);
                next.run = next.run.max(n.run);
                next.attempt = next.attempt.max(n.attempt);
                next.writer = next.writer.max(n.writer);
                next.metric = next.metric.max(n.metric);
                next.event = next.event.max(n.event);
                next.artifact = next.artifact.max(n.artifact.max(1));
                next.artifact_version = next.artifact_version.max(n.artifact_version.max(1));
                next.sweep = next.sweep.max(n.sweep.max(1));
                next.user = next.user.max(n.user.max(1));
                next.api_key = next.api_key.max(n.api_key.max(1));
            }
            Op::Purge { runs } => {
                let gone: HashSet<RunId> = runs.into_iter().collect();
                for run in &gone {
                    let Some(entry) = self.runs.remove(run) else { continue };
                    let Some((_, p)) = self.projects.get_mut(&entry.record.project) else { continue };
                    if p.names.get(&entry.record.name) == Some(run) {
                        p.names.remove(&entry.record.name);
                    }
                    p.summary.remove(*run);
                }
                self.runs.values_mut().for_each(|r| {
                    r.children.retain(|c| !gone.contains(&c.child));
                    if r.record.history_parent.is_some_and(|p| gone.contains(&p.parent_run)) {
                        r.record.history_parent = None;
                        Arc::make_mut(&mut r.graph).parent = None;
                    }
                });
                self.artifact_edges.retain(|(run, _, _), _| !gone.contains(run));
                for v in self.artifact_versions.values_mut() {
                    if v.producer_run.is_some_and(|r| gone.contains(&r)) {
                        v.producer_run = None;
                    }
                }
            }
            Op::Sample { runs, ours } => {
                for run in runs {
                    if let Some(entry) = self.runs.get_mut(&run) {
                        Arc::make_mut(&mut entry.graph).sample = ours;
                    }
                }
            }
            Op::Blob(b) => {
                self.blobs.insert((b.org.clone(), b.blake3.clone()), b);
            }
            Op::Artifact(a) => {
                self.next.artifact = self.next.artifact.max(a.id.0 + 1);
                self.artifact_names.insert((a.project, a.name.clone()), a.id);
                self.artifacts.insert(a.id, a);
            }
            Op::ArtifactVersion(v) => {
                self.next.artifact_version = self.next.artifact_version.max(v.id.0 + 1);
                self.artifact_version_index.insert((v.artifact, v.version_num), v.id);
                self.artifact_versions.insert(v.id, v);
            }
            Op::ArtifactAlias(al) => {
                self.artifact_aliases.insert((al.artifact, al.alias.clone()), al);
            }
            Op::ArtifactAliasRemove { artifact, alias } => {
                self.artifact_aliases.remove(&(artifact, alias));
            }
            Op::ArtifactEdge(e) => {
                self.artifact_edges.insert((e.run, e.version, e.direction), e);
            }
            Op::Sweep(sw) => {
                self.next.sweep = self.next.sweep.max(sw.id + 1);
                self.sweeps.insert((sw.project, sw.name.clone()), sw);
            }
            Op::User(u) => {
                self.next.user = self.next.user.max(u.id.0 + 1);
                if let Some(old) = self.users.get(&u.id) {
                    if self.user_emails.get(&old.email) == Some(&u.id) {
                        self.user_emails.remove(&old.email);
                    }
                    if let Some(sub) = &old.provider_sub {
                        let key = (old.provider.clone(), sub.clone());
                        if self.user_subs.get(&key) == Some(&u.id) {
                            self.user_subs.remove(&key);
                        }
                    }
                }
                self.user_emails.insert(u.email.clone(), u.id);
                if let Some(sub) = &u.provider_sub {
                    self.user_subs.insert((u.provider.clone(), sub.clone()), u.id);
                }
                self.users.insert(u.id, u);
            }
            Op::ProjectMember(m) => {
                self.project_members.insert((m.project.clone(), m.user_id), m);
            }
            Op::ProjectMemberRemove { project, user_id } => {
                self.project_members.remove(&(project, user_id));
            }
            Op::ApiKey(k) => {
                self.next.api_key = self.next.api_key.max(k.id.0 + 1);
                self.api_key_hashes.insert(k.key_hash.clone(), k.id);
                self.api_keys.insert(k.id, k);
            }
            Op::Session(sess) => {
                self.session_hashes.insert(sess.token_hash.clone(), sess.id.clone());
                self.sessions.insert(sess.id.clone(), sess);
            }
            Op::SessionPrune { before_ms } => {
                self.sessions.retain(|_, s| {
                    let drop = s.expires_at <= before_ms || s.revoked_at.is_some_and(|r| r <= before_ms);
                    if drop && self.session_hashes.get(&s.token_hash).is_some_and(|id| id == &s.id) {
                        self.session_hashes.remove(&s.token_hash);
                    }
                    !drop
                });
            }
        }
    }

    /// The whole catalog as upserts, for a compacted snapshot.
    pub fn dump(&self) -> Vec<Op> {
        let mut ops = vec![];
        for (record, p) in self.projects.values() {
            ops.push(Op::Project(record.clone()));
            let mut metrics: Vec<_> = p.metrics.by_id.values().collect();
            metrics.sort_by_key(|m| m.id);
            ops.extend(metrics.into_iter().map(|m| Op::Metric((**m).clone())));
        }
        let mut runs: Vec<_> = self.runs.values().collect();
        runs.sort_by_key(|r| r.record.id);
        for r in runs {
            let run = r.record.id;
            ops.push(Op::Run(Box::new(r.record.clone())));
            ops.extend(r.graph.attempts.iter().cloned().map(Op::Attempt));
            ops.extend(r.graph.writers.iter().cloned().map(Op::Writer));
            ops.extend(r.graph.schemas.iter().map(|(id, s)| Op::Schema { run, id: *id, spec: (**s).clone() }));
            ops.extend(r.events.iter().cloned().map(|event| Op::Event { run, event }));
            ops.extend(r.parts.values().cloned().map(Op::Part));
            ops.push(Op::Head { run, head: r.head });
            ops.extend(r.receipts.values().cloned().map(Op::Receipts));
            ops.extend(r.children.iter().copied().map(Op::LineageRef));
            ops.extend(r.lease.clone().map(Op::Lease));
            ops.extend(r.tables.values().cloned().map(Op::Table));
            ops.extend(r.console_chunks.values().cloned().map(Op::ConsoleChunk));
        }
        let samples: Vec<RunId> = self.runs.iter().filter(|(_, r)| r.graph.sample).map(|(id, _)| *id).collect();
        if !samples.is_empty() {
            ops.push(Op::Sample { runs: samples, ours: true });
        }
        ops.extend(self.blobs.values().cloned().map(Op::Blob));
        ops.extend(self.artifacts.values().cloned().map(Op::Artifact));
        ops.extend(self.artifact_versions.values().cloned().map(Op::ArtifactVersion));
        ops.extend(self.artifact_aliases.values().cloned().map(Op::ArtifactAlias));
        ops.extend(self.artifact_edges.values().cloned().map(Op::ArtifactEdge));
        ops.extend(self.sweeps.values().cloned().map(Op::Sweep));
        ops.extend(self.users.values().cloned().map(Op::User));
        ops.extend(self.project_members.values().cloned().map(Op::ProjectMember));
        ops.extend(self.api_keys.values().cloned().map(Op::ApiKey));
        ops.extend(self.sessions.values().cloned().map(Op::Session));
        if self.next != Next::default() {
            ops.push(Op::Next(self.next));
        }
        ops
    }

    /// Takes the place of `old`, whose versions must not come back with another meaning.
    pub fn succeed(&mut self, old: &State) {
        self.changes += old.changes;
        self.runs.values_mut().for_each(|r| r.version += old.changes);
        self.apply(Op::Next(old.next));
    }

    // ----------------------------------------------------------------------------------- read

    fn entry(&self, run: RunId) -> Result<&RunEntry> {
        self.runs.get(&run).ok_or_else(|| no_run(run))
    }
    pub fn project(&self, slug: &str) -> Result<&ProjectRecord> {
        let id = self.slugs.get(slug).ok_or_else(|| Error::NotFound(format!("project '{slug}' not found")))?;
        Ok(&self.projects[id].0)
    }
    pub fn project_slug(&self, id: ProjectId) -> Option<String> {
        self.projects.get(&id).map(|(p, _)| p.slug.clone())
    }
    pub fn projects(&self) -> impl Iterator<Item = (&ProjectRecord, usize)> {
        self.projects.values().map(|(r, p)| (r, p.names.len()))
    }
    pub fn summary(&self, project: ProjectId) -> Result<&SummaryCache> {
        let p = self.projects.get(&project).ok_or_else(|| Error::NotFound(format!("project {project} not found")))?;
        Ok(&p.1.summary)
    }
    pub fn run(&self, run: RunId) -> Result<&RunRecordV4> {
        Ok(&self.entry(run)?.record)
    }
    pub fn run_named(&self, project: ProjectId, name: &str) -> Result<&RunRecordV4> {
        let id = self.projects.get(&project).and_then(|(_, p)| p.names.get(name));
        self.run(*id.ok_or_else(|| Error::NotFound(format!("run '{name}' not found")))?)
    }
    pub fn all_runs(&self, project: ProjectId) -> Vec<RunRecordV4> {
        self.runs.values().map(|r| &r.record).filter(|r| r.project == project).cloned().collect()
    }
    /// Running samples the seeder marked with [`LIVE_SAMPLE`].
    pub fn live_samples(&self) -> Vec<RunId> {
        let (key, value) = LIVE_SAMPLE;
        let sample = |r: &RunRecordV4| r.host_meta.get(key).and_then(|v| v.as_str()) == Some(value);
        let ours = self.runs.values().filter(|r| r.graph.sample);
        let running = ours.map(|r| &r.record).filter(|r| r.state == RunState::Running);
        running.filter(|r| r.deleted_at.is_none() && sample(r)).map(|r| r.id).collect()
    }
    pub fn graph(&self, run: RunId) -> Result<Arc<RunGraph>> {
        Ok(self.entry(run)?.graph.clone())
    }
    pub fn metrics(&self, project: ProjectId) -> Result<Arc<MetricDict>> {
        let p = self.projects.get(&project).ok_or_else(|| Error::NotFound(format!("project {project} not found")))?;
        Ok(p.1.metrics.clone())
    }
    pub fn events(&self, run: RunId) -> Result<&[Event]> {
        Ok(&self.entry(run)?.events)
    }
    pub fn head(&self, run: RunId) -> Result<RunHead> {
        Ok(self.entry(run)?.head)
    }
    pub fn heads(&self) -> HashMap<RunId, RunHead> {
        self.runs.iter().map(|(id, r)| (*id, r.head)).collect()
    }
    pub fn parts(&self, run: RunId) -> Result<Vec<SegmentPart>> {
        Ok(self.entry(run)?.parts.values().filter(|p| p.retired_at.is_none()).cloned().collect())
    }
    pub fn all_parts(&self) -> Vec<SegmentPart> {
        self.runs.values().flat_map(|r| r.parts.values().cloned()).collect()
    }
    pub fn manifest_version(&self, run: RunId) -> Result<u64> {
        Ok(self.entry(run)?.version)
    }
    pub fn tables(&self, run: RunId, kind: TableKind) -> Result<Vec<TableFile>> {
        let all = self.entry(run)?.tables.values();
        let mut out: Vec<TableFile> = all.filter(|t| t.kind == kind && t.retired_at.is_none()).cloned().collect();
        out.sort_by_key(|t| t.step);
        Ok(out)
    }
    pub fn all_tables(&self) -> Vec<TableFile> {
        self.runs.values().flat_map(|r| r.tables.values().cloned()).collect()
    }
    pub fn console_chunks(&self, run: RunId) -> Result<Vec<ConsoleChunkRecord>> {
        Ok(self.entry(run)?.console_chunks.values().cloned().collect())
    }
    pub fn all_console_chunks(&self) -> Vec<ConsoleChunkRecord> {
        self.runs.values().flat_map(|r| r.console_chunks.values().cloned()).collect()
    }
    pub fn receipts(&self, run: RunId) -> Result<Vec<ReceiptBlock>> {
        Ok(self.entry(run)?.receipts.values().cloned().collect())
    }
    /// Revisions of `parent` that forks still read.
    pub fn fork_pins(&self, parent: RunId) -> Result<Vec<i64>> {
        Ok(self.live_children(parent)?.map(|c| c.pinned_snapshot).collect())
    }
    /// Forks that somebody can still read, if only through a fork of their own: a hidden run stands
    /// between its forks and `parent`.
    fn live_children(&self, parent: RunId) -> Result<impl Iterator<Item = &LineageRef>> {
        Ok(self.entry(parent)?.children.iter().filter(|c| self.is_read(c.child)))
    }
    fn is_read(&self, run: RunId) -> bool {
        // A fork is younger than its parent, so this ends.
        let mut next = vec![run];
        while let Some(r) = next.pop() {
            let Some(r) = self.runs.get(&r) else { continue };
            if r.record.deleted_at.is_none() {
                return true;
            }
            next.extend(r.children.iter().map(|c| c.child));
        }
        false
    }

    /// The runs of a sample project, which the next seeding may replace. Refused if the project
    /// holds anything else.
    pub fn sample(&self, project: ProjectId) -> Result<Vec<RunId>> {
        let all = self.runs.values().filter(|r| r.record.project == project);
        let (ours, others): (Vec<_>, Vec<_>) = all.partition(|r| r.graph.sample);
        // The first one made, so that the answer is the same every time.
        if let Some(other) = others.iter().map(|r| &r.record).min_by_key(|r| r.id) {
            let slug = self.projects.get(&project).map_or("", |(p, _)| p.slug.as_str());
            return Err(Error::Conflict(format!(
                "project '{slug}' holds '{}', which somebody made or added to, or which an older trk generated without \
                 recording that; nothing was changed. Seed an empty store instead: pass another --data, and another \
                 --database-schema if the catalog is in Postgres",
                other.name
            )));
        }
        Ok(ours.into_iter().map(|r| r.record.id).collect())
    }

    // ----------------------------------------------------------------------------------- plan

    /// Puts generated runs in the place of those the project holds. Checked here, where no other
    /// change can come in between: generating takes a while, and somebody may have forked a run.
    pub fn plan_sample(&mut self, project: ProjectId, new: Vec<Op>) -> Result<(Replaced, Vec<Op>)> {
        let old = self.sample(project)?;
        let mut files = vec![];
        for r in old.iter().filter_map(|run| self.runs.get(run)) {
            files.extend(r.parts.values().flat_map(|p| [Some(p.path.clone()), p.sidecar.clone()]).flatten());
            files.extend(r.tables.keys().cloned());
            files.extend(r.console_chunks.values().map(|c| c.path.clone()));
        }
        let made = new.iter().filter_map(|op| if let Op::Run(r) = op { Some(r.id) } else { None }).collect();
        let mut ops = vec![];
        if !old.is_empty() {
            ops.push(Op::Purge { runs: old.clone() });
        }
        ops.extend(self.number_events(new));
        ops.push(Op::Sample { runs: made, ours: true });
        Ok((Replaced { runs: old, files }, ops))
    }

    /// Gives prepared events their ids.
    pub fn number_events(&mut self, mut ops: Vec<Op>) -> Vec<Op> {
        for op in &mut ops {
            if let Op::Event { event, .. } = op {
                event.id = self.next.event;
                self.next.event += 1;
            }
        }
        ops
    }

    /// Goes with every change that somebody makes to a run: if it was a sample, it is theirs now.
    pub fn plan_claim(&self, run: RunId) -> Option<Op> {
        let sample = self.runs.get(&run).is_some_and(|r| r.graph.sample);
        sample.then(|| Op::Sample { runs: vec![run], ours: false })
    }

    pub fn plan_project(&mut self, org: &str, slug: &str) -> Result<Result<ProjectRecord, Op>> {
        check_slug("project", slug)?;
        check_slug("organization", org)?;
        if let Ok(p) = self.project(slug) {
            return Ok(Ok(p.clone()));
        }
        let id = ProjectId(self.next.project);
        self.next.project += 1;
        let (org, slug) = (org.into(), slug.into());
        Ok(Err(Op::Project(ProjectRecord { id, org, slug, created_at: now_ms(), external_name: None })))
    }

    pub fn plan_claim_project(&mut self, org: &str, slug: &str, name: &str) -> Result<(ProjectRecord, Vec<Op>)> {
        check_text("project name", name, 1 << 20)?;
        let mut p = match self.plan_project(org, slug)? {
            Ok(p) | Err(Op::Project(p)) => p,
            Err(_) => return Err(Error::Unavailable("unexpected catalog plan".into())),
        };
        if p.external_name.is_some() {
            return Ok((p, vec![]));
        }
        p.external_name = Some(name.into());
        Ok((p.clone(), vec![Op::Project(p)]))
    }

    pub fn plan_claim_run(&self, run: RunId, name: &str) -> Result<(RunRecordV4, Vec<Op>)> {
        check_text("run name", name, 1 << 20)?;
        let mut r = self.run(run)?.clone();
        if r.deleted_at.is_some() {
            return Err(no_run(run));
        }
        if r.external_name.is_some() {
            return Ok((r, vec![]));
        }
        r.external_name = Some(name.into());
        (r.version, r.updated_at) = (r.version + 1, now_ms());
        Ok((r.clone(), vec![Op::Run(Box::new(r))]))
    }

    pub fn plan_put_run(&mut self, new: &RunRecordV4, expected: Option<Version>) -> Result<(RunId, Version, Vec<Op>)> {
        check_slug("run", &new.name)?;
        for (kind, text) in [
            ("external name", &new.external_name),
            ("display name", &new.display_name),
            ("group", &new.group),
            ("notes", &new.notes),
            ("command", &new.command),
            ("git sha", &new.git_sha),
        ] {
            text.as_deref().map_or(Ok(()), |t| check_text(kind, t, 1 << 20))?;
        }
        new.tags.iter().try_for_each(|t| check_text("tag", t, 256))?;
        new.summary.keys().try_for_each(|k| check_text("summary key", k, 1024))?;
        let mut r = new.clone();
        trk_core::redact::json(&mut r.config);
        trk_core::redact::json(&mut r.host_meta);
        r.command = r.command.as_deref().map(trk_core::redact::text);
        let now = now_ms();
        r.updated_at = now;
        let mut ops = vec![];
        match expected {
            None => {
                if self.run_named(r.project, &r.name).is_ok() {
                    return Err(Error::Conflict(format!("run '{}' already exists", r.name)));
                }
                if !self.projects.contains_key(&r.project) {
                    return Err(Error::NotFound(format!("project {} not found", r.project)));
                }
                r.id = RunId(self.next.run);
                r.version = 1;
                r.created_at = now;
                if let Some(h) = r.history_parent {
                    check_step(h.fork_step)?;
                    let parent = self.entry(h.parent_run)?;
                    if parent.record.project != r.project || parent.record.deleted_at.is_some() {
                        return Err(Error::NotFound("history parent not found in this project".into()));
                    }
                    if h.pinned_snapshot < parent.head.snapshot_floor {
                        return Err(Error::SnapshotExpired {
                            requested: h.pinned_snapshot,
                            floor: parent.head.snapshot_floor,
                        });
                    }
                }
                self.next.run += 1;
                ops.push(Op::Run(Box::new(r.clone())));
                if let Some(h) = r.history_parent {
                    let averaged = |i: &&trk_core::CheckpointInput| i.role == trk_core::CheckpointRole::Weights;
                    let detail = json!({
                        "parent_run": self.run(h.parent_run)?.name,
                        "pinned_snapshot": h.pinned_snapshot,
                        "weights_averaged": r.checkpoint_inputs.iter().filter(averaged).count(),
                    });
                    ops.push(Op::LineageRef(LineageRef {
                        parent: h.parent_run,
                        child: r.id,
                        pinned_snapshot: h.pinned_snapshot,
                    }));
                    ops.push(self.event(r.id, None, Some(h.fork_step), "fork", detail));
                }
            }
            Some(version) => {
                let old = self.run(r.id)?;
                if old.deleted_at.is_some() {
                    return Err(no_run(r.id));
                }
                if old.version != version {
                    return Err(Error::Conflict(format!("run is at version {}, not {version}", old.version)));
                }
                if (old.name.as_str(), old.project, old.history_parent)
                    != (r.name.as_str(), r.project, r.history_parent)
                {
                    return Err(Error::invalid("a run's name, project and history parent never change"));
                }
                if !old.state.can_become(r.state) {
                    let (a, b) = (old.state.as_str(), r.state.as_str());
                    return Err(Error::Conflict(format!("a {a} run cannot become {b}")));
                }
                r.external_name = old.external_name.clone();
                // Facts that follow from data may have moved since the caller read the record.
                (r.last_step, r.last_visible_ms) = (old.last_step, old.last_visible_ms);
                (r.spike_count, r.nan_count) = (old.spike_count, old.nan_count);
                for (k, v) in &old.summary {
                    if v.lst.is_some() {
                        r.summary.entry(k.clone()).or_default().lst = v.lst;
                    }
                }
                r.version = version + 1;
                r.finished_at = if r.state.is_terminal() { old.finished_at.or(Some(now)) } else { None };
                let changed = (old.state != r.state).then_some((old.state, old.last_step));
                ops.push(Op::Run(Box::new(r.clone())));
                if let Some((from, step)) = changed {
                    let detail = json!({ "from": from.as_str(), "to": r.state.as_str() });
                    ops.push(self.event(r.id, None, step, "state", detail));
                    if r.state.is_terminal() {
                        ops.extend(self.end_attempt(r.id, now, r.state.as_str())?);
                    }
                }
            }
        }
        Ok((r.id, r.version, ops))
    }

    /// Changes only the fields that are in `patch`, in the newest version or in the one that is
    /// `expected`. Returns the state the run was in and the new record.
    pub fn plan_patch(
        &mut self,
        run: RunId,
        patch: &PatchRun,
        expected: Option<Version>,
    ) -> Result<((RunState, RunRecordV4), Vec<Op>)> {
        let old = self.run(run)?;
        let (was, version) = (old.state, expected.unwrap_or(old.version));
        let mut r = old.clone();
        r.state = patch.state.unwrap_or(r.state);
        r.display_name = patch.display_name.clone().or(r.display_name);
        r.group = patch.group.clone().or(r.group);
        r.tags = patch.tags.clone().unwrap_or(r.tags);
        r.notes = patch.notes.clone().or(r.notes);
        match (&mut r.config, &patch.config) {
            (serde_json::Value::Object(old), Some(serde_json::Value::Object(new))) => {
                old.extend(new.iter().map(|(k, v)| (k.clone(), v.clone())));
            }
            (old, Some(new)) => *old = new.clone(),
            _ => {}
        }
        for (k, v) in patch.summary.iter().flatten() {
            r.summary.entry(k.clone()).or_default().merge(v);
        }
        if let Some(stop) = patch.stop_requested {
            r.stop_requested = stop;
        }
        let (_, _, ops) = self.plan_put_run(&r, Some(version))?;
        match &ops[..] {
            [Op::Run(new), ..] => Ok(((was, (**new).clone()), ops)),
            _ => Err(Error::Unavailable("unexpected catalog plan".into())),
        }
    }

    /// Closes the newest attempt if nothing has closed it yet.
    fn end_attempt(&self, run: RunId, at: i64, reason: &str) -> Result<Option<Op>> {
        let open = self.entry(run)?.graph.attempts.iter().rev().find(|a| !a.deleted).filter(|a| a.ended_at.is_none());
        let end = |a: &AttemptRecord| AttemptRecord {
            ended_at: Some(at.max(a.started_at)),
            exit_reason: Some(reason.into()),
            ..a.clone()
        };
        Ok(open.map(|a| Op::Attempt(end(a))))
    }

    fn event(
        &mut self,
        run: RunId,
        attempt: Option<GlobalAttemptId>,
        step: Option<i64>,
        kind: &str,
        detail: serde_json::Value,
    ) -> Op {
        let id = self.next.event;
        self.next.event += 1;
        Op::Event { run, event: Event { id, attempt, time_ms: now_ms(), step, kind: kind.into(), detail } }
    }

    pub fn find_attempt(&self, run: RunId, token: &str) -> Result<Option<AttemptRecord>> {
        let graph = &self.entry(run)?.graph;
        Ok(graph.attempts.iter().find(|a| a.client_token.as_deref() == Some(token)).cloned())
    }

    pub fn plan_attempt(&mut self, run: RunId, new: &NewAttempt) -> Result<Result<AttemptRecord, Vec<Op>>> {
        let entry = self.entry(run)?;
        if entry.record.deleted_at.is_some() {
            return Err(no_run(run));
        }
        if let Some(token) = &new.spec.client_attempt_token {
            check_text("client_attempt_token", token, 256)?;
            if let Some(found) = self.find_attempt(run, token)? {
                return Ok(Ok(found));
            }
        }
        new.spec.resume_step.map_or(Ok(()), check_step)?;
        let number = entry.graph.attempts.last().map_or(1, |a| a.number + 1);
        let mut record = entry.record.clone();
        let id = GlobalAttemptId(take32(&mut self.next.attempt)?);
        let a = AttemptRecord {
            id,
            run,
            number,
            client_token: new.spec.client_attempt_token.clone(),
            resume_step: new.spec.resume_step,
            created_rev: new.created_rev,
            started_at: new.spec.started_at.unwrap_or_else(now_ms),
            ended_at: None,
            exit_reason: None,
            checkpoint_inputs: new.spec.checkpoint_inputs.clone(),
            deleted: false,
        };
        // The caller takes the new attempt from the front.
        let mut ops = vec![Op::Attempt(a.clone())];
        // Nobody reported how the previous attempt ended; it was last heard of with its last data.
        let last_seen = record.last_visible_ms.unwrap_or(a.started_at).min(a.started_at);
        ops.extend(self.end_attempt(run, last_seen, "restarted")?);
        if number > 1 {
            let rewound = a.resume_step.zip(new.previous_last_step).is_some_and(|(resume, last)| resume <= last);
            let kind = if rewound { "rewind" } else { "restart" };
            let detail = json!({ "attempt_number": number, "abandoned_to": new.previous_last_step });
            ops.push(self.event(run, Some(id), a.resume_step, kind, detail));
        }
        if record.state != RunState::Running || record.stop_requested {
            record.state = RunState::Running;
            record.finished_at = None;
            record.stop_requested = false;
            record.version += 1;
            record.updated_at = now_ms();
            ops.push(Op::Run(Box::new(record)));
        }
        Ok(Err(ops))
    }

    pub fn plan_delete_attempt(&self, run: RunId, attempt: GlobalAttemptId) -> Result<Vec<Op>> {
        let entry = self.entry(run)?;
        let Some(a) = entry.graph.attempt(attempt) else {
            return Err(Error::NotFound(format!("attempt {attempt} not found")));
        };
        if a.deleted {
            return Ok(vec![]);
        }
        if self.live_children(run)?.next().is_some() {
            return Err(Error::Conflict("a live fork still reads this run".into()));
        }
        let mut ops = vec![Op::Attempt(AttemptRecord { deleted: true, ..a.clone() })];
        let now = now_ms();
        let parts = entry.parts.values().filter(|p| p.attempt == attempt && p.retired_at.is_none());
        ops.extend(parts.map(|p| Op::Part(SegmentPart { retired_at: Some(now), ..p.clone() })));
        // The runs table still counts its spikes, and its extremes may be among the run's.
        ops.push(Op::Head { run, head: RunHead { recount: true, ..entry.head } });
        Ok(ops)
    }

    pub fn plan_writer(&mut self, run: RunId, spec: &WriterSpec) -> Result<Result<WriterRecord, Op>> {
        if spec.label.is_empty() {
            return Err(Error::invalid("a writer needs a label"));
        }
        for t in [Some(&spec.label), spec.cluster.as_ref(), spec.node.as_ref()].into_iter().flatten() {
            check_text("writer field", t, 256)?;
        }
        check_text("writer role", spec.role.as_str(), 64)?;
        let entry = self.entry(run)?;
        if entry.record.deleted_at.is_some() {
            return Err(no_run(run));
        }
        let logical_slot = spec.logical_slot();
        // One rank is one writer for the whole run. A restart may move it to another host.
        if let Some(w) = entry.graph.writers.iter().find(|w| w.logical_slot == logical_slot) {
            let mut w = w.clone();
            if w.spec == *spec {
                return Ok(Ok(w));
            }
            w.spec = spec.clone();
            return Ok(Err(Op::Writer(w)));
        }
        let id = WriterId(take32(&mut self.next.writer)?);
        let record = WriterRecord { id, run, logical_slot, spec: spec.clone(), ..WriterRecord::default() };
        Ok(Err(Op::Writer(record)))
    }

    /// Returns the op to persist, or `None` when a recent heartbeat is already stored.
    pub fn heartbeat(&mut self, run: RunId, writer: WriterId, step: Option<i64>) -> Result<Option<Op>> {
        step.map_or(Ok(()), check_step)?;
        let entry = self.runs.get_mut(&run).ok_or_else(|| no_run(run))?;
        let graph = Arc::make_mut(&mut entry.graph);
        let at = graph.writers.binary_search_by_key(&writer, |w| w.id);
        let w = &mut graph.writers[at.map_err(|_| Error::NotFound(format!("writer {writer} not found")))?];
        let now = now_ms();
        let persist = w.last_heartbeat_at.is_none_or(|t| now - t > 30_000);
        w.step_finalized = w.step_finalized.max(step);
        if persist {
            w.last_heartbeat_at = Some(now);
        }
        Ok(persist.then(|| Op::Writer(w.clone())))
    }

    pub fn plan_metrics(&mut self, project: ProjectId, specs: &[MetricSpec]) -> Result<(Vec<MetricId>, Vec<Op>)> {
        let dict = self.metrics(project)?;
        let mut fresh: HashMap<&str, (MetricId, &MetricSpec)> = HashMap::new();
        let (mut ids, mut ops) = (Vec::with_capacity(specs.len()), vec![]);
        let clash = |name: &str, old: &MetricSpec, new: &MetricSpec| {
            if old.kind != new.kind {
                Err(Error::Invalid(format!("metric '{name}' is {:?}, not {:?}", old.kind, new.kind)))
            } else if old.clock != new.clock {
                Err(Error::Invalid(format!("metric '{name}' uses the {:?} clock, not {:?}", old.clock, new.clock)))
            } else {
                Ok(())
            }
        };
        let mut next = self.next.metric;
        for spec in specs {
            if spec.name.is_empty() {
                return Err(Error::invalid("a metric needs a name"));
            }
            check_text("metric name", &spec.name, 1024)?;
            if let Some(id) = dict.by_name.get(spec.name.as_str()) {
                clash(&spec.name, &dict.by_id[id].spec, spec)?;
                ids.push(*id);
            } else if let Some((id, first)) = fresh.get(spec.name.as_str()) {
                clash(&spec.name, first, spec)?;
                ids.push(*id);
            } else {
                let id = MetricId(take32(&mut next)?);
                fresh.insert(&spec.name, (id, spec));
                ids.push(id);
                ops.push(Op::Metric(MetricDef { id, project, spec: spec.clone() }));
            }
        }
        self.next.metric = next;
        Ok((ids, ops))
    }

    pub fn plan_schema(&self, run: RunId, spec: &SchemaOrPlacementSpec) -> Result<Result<u32, (u32, Op)>> {
        spec.check()?;
        let schemas = &self.entry(run)?.graph.schemas;
        if let Some((id, _)) = schemas.iter().find(|(_, s)| ***s == *spec) {
            return Ok(Ok(*id));
        }
        // 0 is reserved for "no placement".
        let id = schemas.last_key_value().map_or(1, |(id, _)| id + 1);
        Ok(Err((id, Op::Schema { run, id, spec: spec.clone() })))
    }

    pub fn plan_event(&mut self, run: RunId, event: &Event) -> Result<Event> {
        check_text("event kind", &event.kind, 64)?;
        let entry = self.entry(run)?;
        if event.kind.is_empty() {
            return Err(Error::invalid("an event needs a kind"));
        }
        if event.attempt.is_some_and(|a| entry.graph.attempt(a).is_none()) {
            return Err(Error::NotFound("the event's attempt is not part of this run".into()));
        }
        event.step.map_or(Ok(()), check_step)?;
        let mut event = event.clone();
        trk_core::redact::json(&mut event.detail);
        event.id = self.next.event;
        self.next.event += 1;
        if event.time_ms == 0 {
            event.time_ms = now_ms();
        }
        Ok(event)
    }

    pub fn plan_lease(&self, run: RunId, owner: &str, ttl: Duration, now: i64) -> Result<Lease> {
        let old = &self.entry(run)?.lease;
        let epoch = match old {
            Some(l) if l.owner == owner && l.until_ms > now => l.epoch,
            Some(l) if l.until_ms > now => {
                return Err(Error::Conflict(format!("run {run} is leased by another node")));
            }
            Some(l) => l.epoch + 1,
            None => 1,
        };
        Ok(Lease { run, owner: owner.into(), epoch, until_ms: now + ttl.as_millis() as i64 })
    }

    pub fn plan_release(&self, run: RunId, owner: &str, epoch: i64) -> Result<Option<Lease>> {
        let lease = self.entry(run)?.lease.as_ref();
        Ok(lease.filter(|l| l.owner == owner && l.epoch == epoch).map(|l| Lease { until_ms: 0, ..l.clone() }))
    }

    pub fn plan_seal(&self, seal: &SealCommit) -> Result<Vec<Op>> {
        let entry = self.entry(seal.run)?;
        // A seal whose reply got lost is repeated, and names the same files again.
        let new: Vec<&SegmentPart> = seal.parts.iter().filter(|p| !entry.parts.contains_key(&p.path)).collect();
        if !new.is_empty() && seal.from_rev.is_some_and(|rev| rev < entry.head.covered_rev) {
            return Err(Error::Conflict(MOVED.into()));
        }
        let covered = entry.head.covered_rev.max(seal.covered_rev);
        let recount = match seal.counted_rev {
            // Another seal came in between. Its own count is still to come.
            Some(rev) if rev < covered => return Ok(vec![]),
            Some(_) => false,
            None => entry.head.recount || !new.is_empty(),
        };
        let head = RunHead { head: entry.head.head.max(covered), covered_rev: covered, recount, ..entry.head };
        let mut record = entry.record.clone();
        merge_live(&mut record, &seal.live);
        let new_receipts: Vec<&ReceiptBlock> = seal
            .receipts
            .iter()
            .filter(|b| {
                !entry.receipts.get(&(b.attempt, b.writer)).is_some_and(|old| {
                    old.min_retained_seq == b.min_retained_seq
                        && old.entries.iter().all(|x| x.seq >= b.min_retained_seq)
                        && b.entries.iter().all(|e| old.entries.contains(e))
                })
            })
            .collect();
        // True no-op retry of an already-committed seal: emit zero redundant catalog ops only when
        // no unpersisted `update_live` changes are waiting to be durably written.
        if !entry.live_dirty
            && new.is_empty()
            && new_receipts.is_empty()
            && head == entry.head
            && record == entry.record
        {
            return Ok(vec![]);
        }
        let mut ops: Vec<Op> = new.into_iter().cloned().map(Op::Part).collect();
        ops.extend(new_receipts.into_iter().cloned().map(Op::Receipts));
        ops.push(Op::Head { run: seal.run, head });
        ops.push(Op::Run(Box::new(record)));
        Ok(ops)
    }

    pub fn plan_table(&self, t: &TableFile) -> Result<Vec<Op>> {
        check_step(t.step)?;
        let entry = self.entry(t.run)?;
        if entry.record.deleted_at.is_some() {
            return Err(no_run(t.run));
        }
        let now = now_ms();
        let same = |o: &&TableFile| o.kind == t.kind && o.name == t.name && o.step == t.step && o.retired_at.is_none();
        let old = entry.tables.values().filter(same);
        let mut ops: Vec<Op> = old.map(|o| Op::Table(TableFile { retired_at: Some(now), ..o.clone() })).collect();
        ops.push(Op::Table(t.clone()));
        Ok(ops)
    }

    pub fn plan_console_chunk(&self, c: &ConsoleChunkRecord) -> Result<(bool, Vec<Op>)> {
        if c.chunk_seq < 0 {
            return Err(Error::invalid("chunk_seq must be >= 0"));
        }
        let entry = self.entry(c.run)?;
        if entry.record.deleted_at.is_some() {
            return Err(no_run(c.run));
        }
        let key = (c.attempt, c.writer, c.stream, c.chunk_seq);
        if let Some(prev) = entry.console_chunks.get(&key) {
            if prev.blake3 == c.blake3 {
                return Ok((false, vec![]));
            }
            return Err(Error::Conflict(format!(
                "console chunk ({}, {}, {}, seq {}) already exists with different content",
                c.attempt.0,
                c.writer.0,
                c.stream.as_str(),
                c.chunk_seq
            )));
        }
        let mut record = c.clone();
        record.ingest_seq = entry.next_console_ingest_seq.max(1);
        record.base_line = entry.next_console_line;
        Ok((true, vec![Op::ConsoleChunk(record)]))
    }

    pub fn plan_compaction(&self, run: RunId, swap: &CompactionSwap) -> Result<Vec<Op>> {
        let entry = self.entry(run)?;
        let pins = self.fork_pins(run)?;
        let mut ops: Vec<Op> = swap.add.iter().cloned().map(Op::Part).collect();
        let now = now_ms();
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        for path in &swap.retire {
            match entry.parts.get(path) {
                Some(p) if p.retired_at.is_none() => {
                    (lo, hi) = (lo.min(p.rev_lo), hi.max(p.rev_hi));
                    ops.push(Op::Part(SegmentPart { retired_at: Some(now), ..p.clone() }));
                }
                // Someone else replaced an input: publishing this result would duplicate its rows.
                _ => return Err(Error::Conflict(MOVED.into())),
            }
        }
        // A fork may have been made since the inputs were chosen, here or through another node.
        if self.live_children(run)?.any(|c| (lo..hi).contains(&c.pinned_snapshot)) {
            return Err(Error::Conflict("a fork reads what this merge would replace".into()));
        }
        // Validate atomically that no live fork pin straddles any merged output segment.
        // (Segments strictly after a pin may compact independently because `query.rs` preserves
        // pinned snapshots across earlier segments.)
        let floor = entry.head.snapshot_floor.max(swap.snapshot_floor);
        for &pin in &pins {
            for added in &swap.add {
                if added.rev_lo <= pin && pin < added.rev_hi {
                    return Err(Error::Conflict(format!("compaction output straddles fork pin at snapshot {pin}")));
                }
            }
        }
        ops.push(Op::Head { run, head: RunHead { snapshot_floor: floor, ..entry.head } });
        Ok(ops)
    }

    pub fn plan_delete_run(&self, run: RunId, force_detach: bool) -> Result<Vec<Op>> {
        let record = &self.entry(run)?.record;
        if record.deleted_at.is_some() {
            return Ok(vec![]);
        }
        let children = self.live_children(run)?.count();
        if children > 0 && !force_detach {
            return Err(Error::Conflict(format!("{children} live fork(s) still read this run; use ?force=detach")));
        }
        let mut record = record.clone();
        record.deleted_at = Some(now_ms());
        record.version += 1;
        Ok(vec![Op::Run(Box::new(record))])
    }

    pub fn plan_pin(&self, parent: RunId, child: RunId, pinned_snapshot: i64) -> Result<Op> {
        self.entry(child)?;
        let floor = self.entry(parent)?.head.snapshot_floor;
        if pinned_snapshot < floor {
            return Err(Error::SnapshotExpired { requested: pinned_snapshot, floor });
        }
        Ok(Op::LineageRef(LineageRef { parent, child, pinned_snapshot }))
    }

    pub fn update_live(&mut self, run: RunId, live: &LiveSummary) -> Result<()> {
        let entry = self.runs.get_mut(&run).ok_or_else(|| no_run(run))?;
        let before = entry.record.clone();
        merge_live(&mut entry.record, live);
        if entry.record != before {
            entry.live_dirty = true;
        }
        if entry.record.deleted_at.is_none()
            && let Some((_, p)) = self.projects.get_mut(&entry.record.project)
        {
            p.summary.update_live(&entry.record, live);
        }
        Ok(())
    }

    // ----------------------------------------------------------------- blobs, artifacts & sweeps

    pub fn get_blob(&self, org: &str, blake3: &str) -> Option<BlobRecord> {
        self.blobs.get(&(org.to_owned(), blake3.to_ascii_lowercase())).cloned()
    }

    pub fn plan_put_blob(&self, blob: &BlobRecord) -> Result<(BlobRecord, Vec<Op>)> {
        check_slug("organization", &blob.org)?;
        let blake3 = check_blake3(&blob.blake3)?;
        if let Some(ct) = &blob.content_type {
            check_content_type(ct)?;
        }
        let mut rec = blob.clone();
        rec.blake3 = blake3;
        if rec.created_at == 0 {
            rec.created_at = now_ms();
        }
        if let Some(existing) = self.blobs.get(&(rec.org.clone(), rec.blake3.clone())) {
            if existing.size != rec.size {
                return Err(Error::Conflict(format!(
                    "blob {} already exists with size {}, not {}",
                    rec.blake3, existing.size, rec.size
                )));
            }
            let mut merged = existing.clone();
            merged.pending_until_ms = merged.pending_until_ms.max(rec.pending_until_ms);
            if merged.content_type.is_none() {
                merged.content_type = rec.content_type;
            }
            return Ok((merged.clone(), vec![Op::Blob(merged)]));
        }
        Ok((rec.clone(), vec![Op::Blob(rec)]))
    }

    pub fn plan_pin_blob(
        &self,
        org: &str,
        blake3: &str,
        pending_until_ms: i64,
    ) -> Result<(Option<BlobRecord>, Vec<Op>)> {
        let blake3 = check_blake3(blake3)?;
        let Some(existing) = self.blobs.get(&(org.to_owned(), blake3)) else {
            return Ok((None, vec![]));
        };
        let mut updated = existing.clone();
        updated.pending_until_ms = updated.pending_until_ms.max(Some(pending_until_ms));
        Ok((Some(updated.clone()), vec![Op::Blob(updated)]))
    }

    pub fn blob_gc_status(&self, now_ms: i64) -> HashMap<String, Option<i64>> {
        let mut referenced: HashSet<(&str, &str)> = HashSet::new();
        for v in self.artifact_versions.values() {
            let Some((proj, _)) = self.projects.get(&v.project) else { continue };
            let org = proj.org.as_str();
            if let Some(mb) = &v.manifest_blob {
                referenced.insert((org, mb.as_str()));
            }
            for f in &v.files {
                if f.uri.is_none()
                    && let Some(h) = &f.blake3
                {
                    referenced.insert((org, h.as_str()));
                }
            }
        }
        let mut out = HashMap::with_capacity(self.blobs.len());
        for b in self.blobs.values() {
            let path = crate::blobs::blob_path(&b.org, &b.blake3);
            let live = referenced.contains(&(b.org.as_str(), b.blake3.as_str()))
                || b.pending_until_ms.is_some_and(|until| until > now_ms);
            let status = if live { None } else { Some(b.pending_until_ms.unwrap_or(b.created_at)) };
            out.insert(path, status);
        }
        out
    }

    fn check_artifact_files(
        &self,
        org: &str,
        files: &mut [ArtifactFile],
        manifest_blob: Option<&str>,
        committed: bool,
    ) -> Result<()> {
        let mut seen_paths = HashSet::with_capacity(files.len());
        for f in files.iter_mut() {
            f.check()?;
            if !seen_paths.insert(f.path.clone()) {
                return Err(Error::Invalid(format!("duplicate artifact file path '{}'", f.path)));
            }
            if committed
                && f.uri.is_none()
                && let Some(h) = &f.blake3
            {
                let Some(blob) = self.blobs.get(&(org.to_owned(), h.clone())) else {
                    return Err(Error::NotFound(format!("blob {h} referenced by '{}' has not been uploaded", f.path)));
                };
                if f.size == 0 {
                    f.size = blob.size;
                } else if f.size != blob.size {
                    return Err(Error::Conflict(format!(
                        "file '{}' declares size {}, but blob {h} has size {}",
                        f.path, f.size, blob.size
                    )));
                }
            }
        }
        if committed
            && let Some(mb) = manifest_blob
            && !self.blobs.contains_key(&(org.to_owned(), mb.to_owned()))
        {
            return Err(Error::NotFound(format!("manifest blob {mb} has not been uploaded")));
        }
        Ok(())
    }

    fn resolve_version(&self, artifact: ArtifactId, version_or_alias: &str) -> Result<ArtifactVersionId> {
        if let Some(al) = self.artifact_aliases.get(&(artifact, version_or_alias.to_owned()))
            && let Some(&vid) = self.artifact_version_index.get(&(artifact, al.version_num))
        {
            return Ok(vid);
        }
        let stripped = version_or_alias.strip_prefix('v').unwrap_or(version_or_alias);
        if let Ok(num) = stripped.parse::<i32>()
            && let Some(&vid) = self.artifact_version_index.get(&(artifact, num))
        {
            return Ok(vid);
        }
        Err(Error::NotFound(format!("artifact version or alias '{version_or_alias}' not found")))
    }

    fn build_artifact_detail(&self, vid: ArtifactVersionId) -> Result<ArtifactDetail> {
        let version = self
            .artifact_versions
            .get(&vid)
            .ok_or_else(|| Error::NotFound(format!("artifact version {vid} not found")))?
            .clone();
        let artifact = self
            .artifacts
            .get(&version.artifact)
            .ok_or_else(|| Error::NotFound(format!("artifact {} not found", version.artifact)))?
            .clone();
        let aliases: Vec<String> = self
            .artifact_aliases
            .values()
            .filter(|a| a.artifact == artifact.id && a.version_num == version.version_num)
            .map(|a| a.alias.clone())
            .collect();
        let producer_run_name = version.producer_run.and_then(|r| self.runs.get(&r).map(|e| e.record.name.clone()));
        let mut edges: Vec<ArtifactEdgeInfo> = self
            .artifact_edges
            .values()
            .filter(|e| e.version == vid)
            .map(|e| ArtifactEdgeInfo {
                run_id: e.run.0,
                run_name: self.runs.get(&e.run).map_or_else(|| format!("run-{}", e.run), |r| r.record.name.clone()),
                direction: e.direction,
                created_at: e.created_at,
            })
            .collect();
        edges.sort_by_key(|e| (e.created_at, e.run_id));
        Ok(ArtifactDetail {
            version_label: format!("v{}", version.version_num),
            artifact,
            version,
            aliases,
            producer_run_name,
            edges,
        })
    }

    pub fn get_artifact(&self, project: ProjectId, name: &str, version_or_alias: &str) -> Result<ArtifactDetail> {
        let Some(&aid) = self.artifact_names.get(&(project, name.to_owned())) else {
            return Err(Error::NotFound(format!("artifact '{name}' not found")));
        };
        let vid = self.resolve_version(aid, version_or_alias)?;
        self.build_artifact_detail(vid)
    }

    pub fn get_artifact_by_version_id(&self, vid: ArtifactVersionId) -> Result<ArtifactDetail> {
        self.build_artifact_detail(vid)
    }

    pub fn list_artifacts(&self, project: ProjectId) -> Result<Vec<ArtifactSummary>> {
        if !self.projects.contains_key(&project) {
            return Err(Error::NotFound(format!("project {project} not found")));
        }
        let mut out = vec![];
        for artifact in self.artifacts.values().filter(|a| a.project == project) {
            let versions: Vec<i32> =
                self.artifact_versions.values().filter(|v| v.artifact == artifact.id).map(|v| v.version_num).collect();
            let latest_version = versions.iter().copied().max();
            let aliases: BTreeMap<String, i32> = self
                .artifact_aliases
                .values()
                .filter(|a| a.artifact == artifact.id)
                .map(|a| (a.alias.clone(), a.version_num))
                .collect();
            out.push(ArtifactSummary {
                artifact: artifact.clone(),
                latest_version,
                version_count: versions.len(),
                aliases,
            });
        }
        out.sort_by(|a, b| a.artifact.name.cmp(&b.artifact.name));
        Ok(out)
    }

    pub fn plan_create_artifact_version(
        &mut self,
        project: ProjectId,
        req: &CreateArtifact,
    ) -> Result<(ArtifactVersionId, Vec<Op>)> {
        let Some((proj_rec, _)) = self.projects.get(&project) else {
            return Err(Error::NotFound(format!("project {project} not found")));
        };
        let org = proj_rec.org.clone();
        check_slug("artifact", &req.name)?;
        check_text("artifact kind", req.kind.as_str(), 64)?;
        if let Some(d) = &req.description {
            check_text("description", d, 1 << 20)?;
        }
        if let Some(step) = req.producer_step {
            check_step(step)?;
        }
        let state = match req.state.as_deref() {
            None | Some("committed") => "committed".to_owned(),
            Some("pending") => "pending".to_owned(),
            Some(other) => {
                return Err(Error::Invalid(format!("artifact state must be committed or pending, not '{other}'")));
            }
        };
        let manifest_blob = match &req.manifest_blob {
            Some(b) => Some(check_blake3(b)?),
            None => None,
        };
        let mut files = req.files.clone();
        self.check_artifact_files(&org, &mut files, manifest_blob.as_deref(), state == "committed")?;
        let digest_blake3 = match &req.digest_blake3 {
            Some(d) => check_blake3(d)?,
            None => manifest_digest(&files),
        };
        for alias in &req.aliases {
            check_alias(alias)?;
        }
        let producer_run = match &req.producer_run {
            Some(name) => Some(self.run_named(project, name)?.id),
            None => None,
        };
        let mut consumer_runs = Vec::with_capacity(req.consumer_runs.len());
        for name in &req.consumer_runs {
            consumer_runs.push(self.run_named(project, name)?.id);
        }
        let mut metadata = req.metadata.clone();
        if metadata.is_null() {
            metadata = json!({});
        }
        trk_core::redact::json(&mut metadata);

        let now = now_ms();
        let mut ops = vec![];
        let artifact = match self.artifact_names.get(&(project, req.name.clone())).copied() {
            Some(aid) => {
                let mut a = self.artifacts[&aid].clone();
                a.updated_at = now;
                if req.description.is_some() {
                    a.description = req.description.clone();
                }
                ops.push(Op::Artifact(a.clone()));
                a
            }
            None => {
                let id = ArtifactId(self.next.artifact);
                self.next.artifact += 1;
                let a = ArtifactRecord {
                    id,
                    project,
                    name: req.name.clone(),
                    kind: req.kind.clone(),
                    description: req.description.clone(),
                    created_at: now,
                    updated_at: now,
                };
                ops.push(Op::Artifact(a.clone()));
                a
            }
        };
        let version_num = self
            .artifact_versions
            .values()
            .filter(|v| v.artifact == artifact.id)
            .map(|v| v.version_num)
            .max()
            .unwrap_or(0)
            + 1;
        let vid = ArtifactVersionId(self.next.artifact_version);
        self.next.artifact_version += 1;
        let version = ArtifactVersionRecord {
            id: vid,
            artifact: artifact.id,
            project,
            version_num,
            digest_blake3,
            manifest_blob,
            files,
            producer_run,
            producer_step: req.producer_step,
            metadata,
            description: req.description.clone(),
            state,
            created_at: now,
        };
        ops.push(Op::ArtifactVersion(version));
        if !req.skip_latest {
            ops.push(Op::ArtifactAlias(ArtifactAlias {
                artifact: artifact.id,
                alias: "latest".into(),
                version_num,
                updated_at: now,
            }));
        }
        for alias in &req.aliases {
            ops.push(Op::ArtifactAlias(ArtifactAlias {
                artifact: artifact.id,
                alias: alias.clone(),
                version_num,
                updated_at: now,
            }));
        }
        if let Some(run) = producer_run {
            ops.extend(self.plan_claim(run));
            ops.push(Op::ArtifactEdge(ArtifactEdge {
                run,
                version: vid,
                direction: ArtifactEdgeDirection::Logged,
                created_at: now,
            }));
        }
        for run in consumer_runs {
            ops.extend(self.plan_claim(run));
            ops.push(Op::ArtifactEdge(ArtifactEdge {
                run,
                version: vid,
                direction: ArtifactEdgeDirection::Used,
                created_at: now,
            }));
        }
        Ok((vid, ops))
    }

    pub fn plan_patch_artifact_by_id(
        &mut self,
        vid: ArtifactVersionId,
        patch: &PatchArtifact,
    ) -> Result<(ArtifactVersionId, Vec<Op>)> {
        let mut version = self
            .artifact_versions
            .get(&vid)
            .ok_or_else(|| Error::NotFound(format!("artifact version {vid} not found")))?
            .clone();
        let artifact = self
            .artifacts
            .get(&version.artifact)
            .ok_or_else(|| Error::NotFound(format!("artifact {} not found", version.artifact)))?
            .clone();
        let org = self
            .projects
            .get(&artifact.project)
            .map(|(p, _)| p.org.clone())
            .ok_or_else(|| Error::NotFound(format!("project {} not found", artifact.project)))?;
        for alias in patch.aliases_add.iter().chain(&patch.aliases_remove) {
            check_alias(alias)?;
        }
        if let Some(d) = &patch.description {
            check_text("description", d, 1 << 20)?;
        }
        let mut ops = vec![];
        let mut version_changed = false;
        let is_pending = version.state == "pending";
        let files_replaced = patch.files.is_some();
        if let Some(files) = patch.files.clone() {
            if !is_pending {
                return Err(Error::Conflict("committed artifact version files are immutable".into()));
            }
            version.files = files;
            version_changed = true;
        }
        if let Some(digest) = &patch.digest_blake3 {
            if !is_pending {
                return Err(Error::Conflict("committed artifact version digest is immutable".into()));
            }
            version.digest_blake3 = check_blake3(digest)?;
            version_changed = true;
        } else if files_replaced {
            version.digest_blake3 = manifest_digest(&version.files);
        }
        if let Some(mb) = &patch.manifest_blob {
            if !is_pending {
                return Err(Error::Conflict("committed artifact version manifest is immutable".into()));
            }
            version.manifest_blob = Some(check_blake3(mb)?);
            version_changed = true;
        }
        if let Some(meta) = &patch.metadata {
            let mut clean = meta.clone();
            trk_core::redact::json(&mut clean);
            match (&mut version.metadata, clean) {
                (serde_json::Value::Object(old), serde_json::Value::Object(new)) => old.extend(new),
                (old, new) => *old = new,
            }
            version_changed = true;
        }
        if let Some(desc) = &patch.description {
            version.description = Some(desc.clone());
            version_changed = true;
        }
        if let Some(state) = &patch.state {
            match state.as_str() {
                "committed" => {
                    version.state = "committed".into();
                    version_changed = true;
                }
                "pending" if is_pending => {}
                other => {
                    return Err(Error::Invalid(format!(
                        "cannot transition artifact version from '{}' to '{other}'",
                        version.state
                    )));
                }
            }
        }
        if files_replaced || patch.manifest_blob.is_some() || version.state == "committed" {
            let manifest_blob = version.manifest_blob.clone();
            self.check_artifact_files(
                &org,
                &mut version.files,
                manifest_blob.as_deref(),
                version.state == "committed",
            )?;
            if files_replaced && patch.digest_blake3.is_none() {
                version.digest_blake3 = manifest_digest(&version.files);
            }
        }
        let now = now_ms();
        if let Some(run_name) = &patch.logged_by_run {
            let run = self.run_named(artifact.project, run_name)?.id;
            if version.producer_run.is_none() {
                version.producer_run = Some(run);
                version_changed = true;
            }
            ops.extend(self.plan_claim(run));
            ops.push(Op::ArtifactEdge(ArtifactEdge {
                run,
                version: vid,
                direction: ArtifactEdgeDirection::Logged,
                created_at: now,
            }));
        }
        for run_name in &patch.used_by_runs {
            let run = self.run_named(artifact.project, run_name)?.id;
            ops.extend(self.plan_claim(run));
            ops.push(Op::ArtifactEdge(ArtifactEdge {
                run,
                version: vid,
                direction: ArtifactEdgeDirection::Used,
                created_at: now,
            }));
        }
        for alias in &patch.aliases_add {
            ops.push(Op::ArtifactAlias(ArtifactAlias {
                artifact: artifact.id,
                alias: alias.clone(),
                version_num: version.version_num,
                updated_at: now,
            }));
        }
        for alias in &patch.aliases_remove {
            if self.artifact_aliases.contains_key(&(artifact.id, alias.clone())) {
                ops.push(Op::ArtifactAliasRemove { artifact: artifact.id, alias: alias.clone() });
            }
        }
        if version_changed {
            ops.push(Op::ArtifactVersion(version));
        }
        Ok((vid, ops))
    }

    pub fn plan_patch_artifact(
        &mut self,
        project: ProjectId,
        name: &str,
        version_or_alias: &str,
        patch: &PatchArtifact,
    ) -> Result<(ArtifactVersionId, Vec<Op>)> {
        let Some(&aid) = self.artifact_names.get(&(project, name.to_owned())) else {
            return Err(Error::NotFound(format!("artifact '{name}' not found")));
        };
        let vid = self.resolve_version(aid, version_or_alias)?;
        self.plan_patch_artifact_by_id(vid, patch)
    }

    pub fn get_sweep(&self, project: ProjectId, name: &str) -> Result<SweepRecord> {
        self.sweeps
            .get(&(project, name.to_owned()))
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("sweep '{name}' not found")))
    }

    pub fn plan_upsert_sweep(
        &mut self,
        project: ProjectId,
        name: Option<&str>,
        config: Option<serde_json::Value>,
        description: Option<String>,
        state: Option<String>,
    ) -> Result<(SweepRecord, Vec<Op>)> {
        if !self.projects.contains_key(&project) {
            return Err(Error::NotFound(format!("project {project} not found")));
        }
        let now = now_ms();
        let name = match name.filter(|s| !s.is_empty()) {
            Some(n) => {
                check_slug("sweep", n)?;
                n.to_owned()
            }
            None => {
                let seed = format!("{}/{}/{now}/{}", project.0, self.next.sweep, std::process::id());
                blake3::hash(seed.as_bytes()).to_hex()[..8].to_owned()
            }
        };
        if let Some(d) = &description {
            check_text("description", d, 1 << 20)?;
        }
        let mut sweep = match self.sweeps.get(&(project, name.clone())) {
            Some(existing) => existing.clone(),
            None => {
                let id = self.next.sweep;
                self.next.sweep += 1;
                SweepRecord {
                    id,
                    project,
                    name,
                    state: "RUNNING".into(),
                    config: json!({}),
                    description: None,
                    run_count: 0,
                    created_at: now,
                    updated_at: now,
                }
            }
        };
        if let Some(mut cfg) = config {
            trk_core::redact::json(&mut cfg);
            sweep.config = cfg;
        }
        if let Some(desc) = description {
            sweep.description = Some(desc);
        }
        if let Some(st) = state {
            sweep.state = st.to_ascii_uppercase();
        }
        sweep.updated_at = now;
        Ok((sweep.clone(), vec![Op::Sweep(sweep)]))
    }

    pub fn plan_bump_sweep_runs(&self, project: ProjectId, name: &str) -> Result<(SweepRecord, Vec<Op>)> {
        let mut sw = self.get_sweep(project, name)?;
        sw.run_count += 1;
        sw.updated_at = now_ms();
        Ok((sw.clone(), vec![Op::Sweep(sw)]))
    }

    // ------------------------------------------------------------------------------- auth & rbac

    pub fn get_user(&self, id: UserId) -> Result<UserRecord> {
        self.users.get(&id).cloned().ok_or_else(|| Error::NotFound(format!("user {id} not found")))
    }

    pub fn get_user_by_email(&self, email: &str) -> Option<UserRecord> {
        let norm = email.trim().to_ascii_lowercase();
        self.user_emails.get(&norm).and_then(|id| self.users.get(id)).cloned()
    }

    pub fn list_users(&self) -> Vec<UserRecord> {
        self.users.values().cloned().collect()
    }

    pub fn plan_create_user(&mut self, req: &CreateUserRequest) -> Result<(UserRecord, Vec<Op>)> {
        let email = normalize_email(&req.email)?;
        if self.user_emails.contains_key(&email) {
            return Err(Error::Conflict(format!("user '{email}' already exists")));
        }
        if let Some(name) = &req.name {
            check_text("name", name, 256)?;
        }
        let now = now_ms();
        let id = UserId(self.next.user);
        self.next.user += 1;
        let user = UserRecord {
            id,
            email,
            name: req.name.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_owned),
            picture: None,
            provider: "local".into(),
            provider_sub: None,
            role: req.role,
            disabled: req.disabled,
            created_at: now,
            updated_at: now,
            last_login_at: None,
        };
        Ok((user.clone(), vec![Op::User(user)]))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn plan_upsert_oauth_user(
        &mut self,
        provider: &str,
        sub: &str,
        email: &str,
        name: Option<String>,
        picture: Option<String>,
        default_role: Role,
        promote_admin: bool,
    ) -> Result<(UserRecord, Vec<Op>)> {
        let email = normalize_email(email)?;
        if sub.trim().is_empty() {
            return Err(Error::Invalid("oauth subject must not be empty".into()));
        }
        let now = now_ms();
        let existing = self
            .user_subs
            .get(&(provider.to_owned(), sub.to_owned()))
            .copied()
            .or_else(|| self.user_emails.get(&email).copied());
        let user = match existing.and_then(|id| self.users.get(&id).cloned()) {
            Some(mut u) => {
                if u.disabled {
                    return Err(Error::Forbidden("user account is disabled".into()));
                }
                if let Some(existing_sub) = &u.provider_sub
                    && (u.provider != provider || existing_sub != sub)
                {
                    return Err(Error::Conflict("email is already bound to a different OAuth identity".into()));
                }
                if let Some(&owner_id) = self.user_emails.get(&email)
                    && owner_id != u.id
                {
                    return Err(Error::Conflict(format!("email '{email}' belongs to another user")));
                }
                u.email = email;
                u.provider = provider.to_owned();
                u.provider_sub = Some(sub.to_owned());
                if let Some(n) = name.filter(|s| !s.trim().is_empty()) {
                    u.name = Some(n);
                }
                if let Some(p) = picture.filter(|s| !s.trim().is_empty()) {
                    u.picture = Some(p);
                }
                if promote_admin {
                    u.role = Role::Admin;
                }
                u.updated_at = now;
                u.last_login_at = Some(now);
                u
            }
            None => {
                let id = UserId(self.next.user);
                self.next.user += 1;
                UserRecord {
                    id,
                    email,
                    name: name.filter(|s| !s.trim().is_empty()),
                    picture: picture.filter(|s| !s.trim().is_empty()),
                    provider: provider.to_owned(),
                    provider_sub: Some(sub.to_owned()),
                    role: if promote_admin { Role::Admin } else { default_role },
                    disabled: false,
                    created_at: now,
                    updated_at: now,
                    last_login_at: Some(now),
                }
            }
        };
        Ok((user.clone(), vec![Op::User(user)]))
    }

    pub fn plan_patch_user(
        &self,
        id: UserId,
        patch: &PatchUserRequest,
        forbid_last_admin_removal: bool,
    ) -> Result<(UserRecord, Vec<Op>)> {
        let mut user = self.get_user(id)?;
        let was_active_admin = !user.disabled && user.role == Role::Admin;
        if let Some(name) = &patch.name {
            check_text("name", name, 256)?;
            let trimmed = name.trim();
            user.name = if trimmed.is_empty() { None } else { Some(trimmed.to_owned()) };
        }
        if let Some(role) = patch.role {
            user.role = role;
        }
        if let Some(disabled) = patch.disabled {
            user.disabled = disabled;
        }
        let still_active_admin = !user.disabled && user.role == Role::Admin;
        if forbid_last_admin_removal && was_active_admin && !still_active_admin {
            let other_admins = self.users.values().any(|u| u.id != id && !u.disabled && u.role == Role::Admin);
            if !other_admins {
                return Err(Error::Conflict("cannot demote or disable the last active system admin".into()));
            }
        }
        user.updated_at = now_ms();
        Ok((user.clone(), vec![Op::User(user)]))
    }

    pub fn plan_set_project_member(
        &self,
        project: &str,
        user_id: UserId,
        role: Role,
    ) -> Result<(ProjectMembership, Vec<Op>)> {
        check_slug("project", project)?;
        self.get_user(user_id)?;
        let m = ProjectMembership { project: project.to_owned(), user_id, role, updated_at: now_ms() };
        Ok((m.clone(), vec![Op::ProjectMember(m)]))
    }

    pub fn plan_remove_project_member(&self, project: &str, user_id: UserId) -> Result<Vec<Op>> {
        check_slug("project", project)?;
        if !self.project_members.contains_key(&(project.to_owned(), user_id)) {
            return Err(Error::NotFound(format!("membership for user {user_id} in project '{project}' not found")));
        }
        Ok(vec![Op::ProjectMemberRemove { project: project.to_owned(), user_id }])
    }

    pub fn list_project_members(&self, project: &str) -> Vec<ProjectMembership> {
        self.project_members.iter().filter(|((p, _), _)| p == project).map(|(_, m)| m.clone()).collect()
    }

    pub fn user_memberships(&self, user_id: UserId) -> Vec<ProjectMembership> {
        self.project_members.iter().filter(|((_, u), _)| *u == user_id).map(|(_, m)| m.clone()).collect()
    }

    pub fn plan_create_api_key(&mut self, key: &ApiKeyRecord) -> Result<(ApiKeyRecord, Vec<Op>)> {
        self.get_user(key.user_id)?;
        let name = check_api_key_name(&key.name)?;
        let projects = normalize_project_scopes(&key.projects)?;
        if key.role == Role::None {
            return Err(Error::Invalid("api key role must be viewer, writer, or admin".into()));
        }
        if self.api_key_hashes.contains_key(&key.key_hash) {
            return Err(Error::Conflict("duplicate api key hash".into()));
        }
        let mut rec = key.clone();
        rec.id = ApiKeyId(self.next.api_key);
        self.next.api_key += 1;
        rec.name = name;
        rec.projects = projects;
        Ok((rec.clone(), vec![Op::ApiKey(rec)]))
    }

    pub fn plan_revoke_api_key(&self, id: ApiKeyId) -> Result<(ApiKeyRecord, Vec<Op>)> {
        let mut key = self.get_api_key(id)?;
        if key.revoked_at.is_none() {
            key.revoked_at = Some(now_ms());
            return Ok((key.clone(), vec![Op::ApiKey(key)]));
        }
        Ok((key, vec![]))
    }

    pub fn get_api_key(&self, id: ApiKeyId) -> Result<ApiKeyRecord> {
        self.api_keys.get(&id).cloned().ok_or_else(|| Error::NotFound(format!("api key {id} not found")))
    }

    pub fn find_api_key_by_hash(&self, key_hash: &str) -> Option<ApiKeyRecord> {
        self.api_key_hashes.get(key_hash).and_then(|id| self.api_keys.get(id)).cloned()
    }

    pub fn list_api_keys(&self, user_id: Option<UserId>) -> Vec<ApiKeyRecord> {
        self.api_keys.values().filter(|k| user_id.is_none_or(|uid| k.user_id == uid)).cloned().collect()
    }

    /// Fast-path read check for debounced `last_used_at` update (skips revoked or recently touched keys).
    pub fn needs_touch_api_key(&self, id: ApiKeyId, at_ms: i64) -> bool {
        self.api_keys.get(&id).is_some_and(|k| {
            k.revoked_at.is_none() && k.last_used_at.is_none_or(|prev| at_ms.saturating_sub(prev) >= 60_000)
        })
    }

    /// Plans a debounced `last_used_at` update from synced catalog state (never un-revokes a revoked key).
    pub fn plan_touch_api_key(&self, id: ApiKeyId, at_ms: i64) -> Vec<Op> {
        let Some(key) = self.api_keys.get(&id) else {
            return vec![];
        };
        if key.revoked_at.is_some() || key.last_used_at.is_some_and(|prev| at_ms.saturating_sub(prev) < 60_000) {
            return vec![];
        }
        let mut updated = key.clone();
        updated.last_used_at = Some(at_ms);
        vec![Op::ApiKey(updated)]
    }

    pub fn plan_create_session(&self, session: &SessionRecord) -> Result<(SessionRecord, Vec<Op>)> {
        self.get_user(session.user_id)?;
        if session.id.is_empty() || session.token_hash.is_empty() {
            return Err(Error::Invalid("session id and hash must not be empty".into()));
        }
        if self.sessions.contains_key(&session.id) || self.session_hashes.contains_key(&session.token_hash) {
            return Err(Error::Conflict("duplicate session".into()));
        }
        let mut ops = vec![Op::Session(session.clone())];
        // Piggyback retention pruning of sessions expired or revoked more than 24h ago so
        // catalog memory, snapshots, and DB tables stay bounded automatically.
        let prune_before = session.created_at.saturating_sub(86_400_000);
        if self.count_prunable_sessions(prune_before) > 0 {
            ops.push(Op::SessionPrune { before_ms: prune_before });
        }
        Ok((session.clone(), ops))
    }

    pub fn count_prunable_sessions(&self, before_ms: i64) -> usize {
        self.sessions
            .values()
            .filter(|s| s.expires_at <= before_ms || s.revoked_at.is_some_and(|r| r <= before_ms))
            .count()
    }

    pub fn plan_prune_sessions(&self, before_ms: i64) -> (usize, Vec<Op>) {
        let n = self.count_prunable_sessions(before_ms);
        if n == 0 { (0, vec![]) } else { (n, vec![Op::SessionPrune { before_ms }]) }
    }

    pub fn find_session_by_hash(&self, token_hash: &str) -> Option<SessionRecord> {
        self.session_hashes.get(token_hash).and_then(|id| self.sessions.get(id)).cloned()
    }

    pub fn get_session(&self, id: &str) -> Result<SessionRecord> {
        self.sessions.get(id).cloned().ok_or_else(|| Error::NotFound(format!("session '{id}' not found")))
    }

    pub fn list_sessions(&self, user_id: Option<UserId>) -> Vec<SessionRecord> {
        self.sessions.values().filter(|s| user_id.is_none_or(|uid| s.user_id == uid)).cloned().collect()
    }

    pub fn plan_revoke_session(&self, id: &str) -> Result<(SessionRecord, Vec<Op>)> {
        let mut sess = self.get_session(id)?;
        if sess.revoked_at.is_none() {
            sess.revoked_at = Some(now_ms());
            return Ok((sess.clone(), vec![Op::Session(sess)]));
        }
        Ok((sess, vec![]))
    }

    /// Fast-path read check for debounced `last_seen_at` update (skips revoked or recently touched sessions).
    pub fn needs_touch_session(&self, id: &str, at_ms: i64) -> bool {
        self.sessions.get(id).is_some_and(|s| {
            s.revoked_at.is_none() && s.last_seen_at.is_none_or(|prev| at_ms.saturating_sub(prev) >= 60_000)
        })
    }

    /// Plans a debounced `last_seen_at` update from synced catalog state (never un-revokes a revoked session).
    pub fn plan_touch_session(&self, id: &str, at_ms: i64) -> Vec<Op> {
        let Some(sess) = self.sessions.get(id) else {
            return vec![];
        };
        if sess.revoked_at.is_some() || sess.last_seen_at.is_some_and(|prev| at_ms.saturating_sub(prev) < 60_000) {
            return vec![];
        }
        let mut updated = sess.clone();
        updated.last_seen_at = Some(at_ms);
        vec![Op::Session(updated)]
    }
}

impl State {
    /// As if every writer of these runs had just been heard from. Nothing is written to the
    /// journal: the runs are made up, and the next start does this again.
    pub fn touch(&mut self, runs: &[RunId]) {
        let live = LiveSummary { last_visible_ms: Some(now_ms()), ..LiveSummary::default() };
        for run in runs {
            let Some(entry) = self.runs.get_mut(run) else { continue };
            Arc::make_mut(&mut entry.graph).writers.iter_mut().for_each(|w| w.last_heartbeat_at = live.last_visible_ms);
            let _ = self.update_live(*run, &live);
        }
    }
}

fn merge_live(record: &mut RunRecordV4, live: &LiveSummary) {
    // Not a maximum: after a rewind the visible run is shorter than it was.
    record.last_step = live.last_step.or(record.last_step);
    record.last_visible_ms = record.last_visible_ms.max(live.last_visible_ms);
    record.updated_at = record.updated_at.max(live.last_visible_ms.unwrap_or(0));
    record.spike_count = live.spike_count.unwrap_or(record.spike_count);
    record.nan_count = live.nan_count.unwrap_or(record.nan_count);
    for (name, value) in &live.latest {
        record.summary.entry(name.clone()).or_default().lst = Some(*value);
    }
    for name in &live.gone {
        if let Some(s) = record.summary.get_mut(name) {
            (s.lst, s.min, s.max) = (None, None, None);
        }
    }
    for (name, [min, max]) in &live.extremes {
        let s = record.summary.entry(name.clone()).or_default();
        (s.min, s.max) = (Some(*min), Some(*max));
    }
}

impl SegmentPart {
    pub fn is_scalars(&self) -> bool {
        self.kind == PartKind::Scalars
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use trk_core::HistoryParent;

    #[test]
    fn dump_preserves_next_ids_and_purge_clears_history_parent() {
        let mut s = State::default();
        let p = match s.plan_project("org", "proj").unwrap() {
            Err(op) => {
                s.apply(op);
                s.project("proj").unwrap().id
            }
            Ok(p) => p.id,
        };
        let make_run = |s: &mut State, name: &str, parent: Option<RunId>| -> RunId {
            let rec = RunRecordV4 {
                project: p,
                name: name.into(),
                history_parent: parent.map(|parent_run| HistoryParent { parent_run, fork_step: 1, pinned_snapshot: 0 }),
                ..RunRecordV4::default()
            };
            let (id, _, ops) = s.plan_put_run(&rec, None).unwrap();
            for op in ops {
                s.apply(op);
            }
            id
        };
        let r1 = make_run(&mut s, "r1", None);
        let r2 = make_run(&mut s, "r2", Some(r1));
        let r3 = make_run(&mut s, "r3", None);
        assert_eq!((r1.0, r2.0, r3.0), (1, 2, 3));

        // Purge r1 and r3; r2 survives and must have its dangling history_parent cleared.
        s.apply(Op::Purge { runs: vec![r1, r3] });
        assert!(s.run(r2).unwrap().history_parent.is_none());
        assert!(s.graph(r2).unwrap().parent.is_none());

        // Dumping and replaying into a fresh State must preserve next.run == 4 (no ID reuse).
        let mut replayed = State::default();
        for op in s.dump() {
            replayed.apply(op);
        }
        let r4 = make_run(&mut replayed, "r4", None);
        assert_eq!(r4.0, 4, "RunId must stay strictly monotonic after purge + dump");
    }
}
