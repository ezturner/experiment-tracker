//! Asks a server, or a data directory on native, and delivers decoded answers in the background.

#[cfg(feature = "http")]
use crate::columns::Columns;
#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
use crate::runs::COLUMNS;
#[cfg(feature = "http")]
use crate::runs::RunsTable;
#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
use crate::series::{Bands, Hit, LayerGrid, Ranks, Routing};
#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
use crate::watch::LiveStatus;
#[cfg(feature = "http")]
use crate::watch::{HttpFetcher, HttpWatcher};
#[cfg(feature = "http")]
use arrow_array::RecordBatch;
#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
use std::sync::{Arc, mpsc};
#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
use trk_core::{
    Error, Result,
    api::QueryKind,
    watch::{WatchEvent, WatchRequest},
};
#[cfg(feature = "http")]
use trk_core::{
    api::{ErrorBody, MAX_RUNS, headers},
    ipc,
};
use trk_core::{
    api::{Health, ProjectList, QueryRequest, RunDetail, SqlRequest, TableList},
    rollout::{Healthy, RolloutPage, RolloutQuery},
    trace::{Flame, Pick, TraceSummary},
};
#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
use trk_core::{rollout, trace};
#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
use web_time::Instant;

/// How often the runs are read again because some were deleted meanwhile.
#[cfg(feature = "http")]
const RETRIES: u32 = 3;

#[derive(Clone, Debug)]
pub enum Ask {
    Projects,
    /// `more` names columns besides [`COLUMNS`].
    Runs {
        project: String,
        more: Vec<String>,
    },
    /// The run and its attempts, as of `snapshot` or now.
    Run {
        project: String,
        run: String,
        /// What was known then, instead of now.
        snapshot: Option<i64>,
    },
    Query {
        project: String,
        run: String,
        query: Box<QueryRequest>,
    },
    /// Whether anything failed silently, at `snapshot` or now.
    Health {
        project: String,
        run: String,
        snapshot: Option<i64>,
    },
    Sql(SqlRequest),
    /// Which runs logged profiles or rollouts.
    Tables {
        project: String,
    },
    /// Project artifacts summary list (`GET /v1/projects/{project}/artifacts`).
    Artifacts {
        project: String,
    },
    Of {
        project: String,
        run: String,
        of: Of,
    },
}

/// What a profile or the rollouts of one step can say.
#[derive(Clone, Debug, PartialEq)]
pub enum Of {
    Summary {
        step: i64,
    },
    Flame {
        step: i64,
        target: Pick,
        reference: Pick,
        ref_step: Option<i64>,
    },
    /// One rank's calls, as a file for Perfetto.
    Perfetto {
        step: i64,
        rank: i32,
    },
    Rollouts(RolloutQuery),
    /// The nearest earlier episode on the same prompt that passed.
    Healthy {
        step: i64,
        episode: i64,
    },
    /// Rollouts as a Parquet file.
    Export {
        step: i64,
        query: RolloutQuery,
    },
    /// Append-only redacted console log tail.
    Logs(trk_core::console::ConsoleLogQuery),
    /// Media assets, run files, and logged artifact entries for the run.
    Media,
    /// List of queryable tables (`rollouts` + custom tables) on the run.
    RunTables,
    /// Paginated/sortable Arrow query over one named table on the run.
    TableQuery {
        table: String,
        query: Box<trk_core::api::TableQueryRequest>,
    },
}

#[cfg(feature = "http")]
impl Of {
    /// Below the run's own address.
    fn path(&self) -> String {
        match self {
            Self::Summary { step } => format!("traces/summary?step={step}"),
            Self::Flame { step, target, reference, ref_step } => {
                let mut url = format!("traces/flame?step={step}&target={target}&ref={reference}");
                if let Some(rs) = ref_step {
                    url += &format!("&ref_step={rs}");
                }
                url
            }
            Self::Perfetto { step, rank } => format!("traces/perfetto?step={step}&rank={rank}"),
            Self::Rollouts(q) => format!("rollouts?{}", pairs(q)),
            Self::Healthy { step, episode } => format!("rollouts/healthy?step={step}&ep={episode}"),
            Self::Export { step, query } => {
                format!("rollouts/export.parquet?{}", pairs(&RolloutQuery { step: Some(*step), ..query.clone() }))
            }
            Self::Logs(q) => {
                let mut qs = vec![];
                if let Some(t) = q.tail {
                    qs.push(format!("tail={t}"));
                }
                if let Some(a) = q.attempt {
                    qs.push(format!("attempt={a}"));
                }
                if let Some(s) = q.after_seq {
                    qs.push(format!("after_seq={s}"));
                }
                if let Some(w) = q.writer.as_deref().filter(|s| !s.is_empty()) {
                    qs.push(format!("writer={}", encode(w)));
                }
                if let Some(st) = q.stream.as_deref().filter(|s| !s.is_empty()) {
                    qs.push(format!("stream={}", encode(st)));
                }
                if let Some(pat) = q.q.as_deref().filter(|s| !s.is_empty()) {
                    qs.push(format!("q={}", encode(pat)));
                }
                if qs.is_empty() { "logs".into() } else { format!("logs?{}", qs.join("&")) }
            }
            Self::Media => "media".into(),
            Self::RunTables => "tables".into(),
            Self::TableQuery { table, .. } => format!("tables/{}/query", encode(table)),
        }
    }
}

#[cfg(feature = "http")]
fn pairs(q: &RolloutQuery) -> String {
    let number = |n: Option<i64>| n.map(|n| n.to_string());
    let all = [
        ("step", number(q.step)),
        ("status", q.status.clone()),
        ("q", q.q.clone()),
        ("sort", q.sort.clone()),
        ("ids", q.ids.clone()),
        ("fields", q.fields.clone()),
        ("limit", number(q.limit.map(|n| n as i64))),
    ];
    let set = all.into_iter().filter_map(|(k, v)| Some(format!("{k}={}", encode(&v?))));
    set.collect::<Vec<_>>().join("&")
}

/// Something to save, or to hand to another tool.
#[derive(Clone, Debug, PartialEq)]
pub struct File {
    pub name: String,
    pub mime: &'static str,
    pub bytes: Vec<u8>,
}

#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
impl File {
    pub(crate) fn perfetto(run: &str, step: i64, rank: i32, bytes: Vec<u8>) -> Self {
        Self { name: trace::file_name(run, step, rank), mime: "application/json", bytes }
    }
    pub(crate) fn parquet(run: &str, step: i64, q: &RolloutQuery, bytes: Vec<u8>) -> Self {
        Self { name: rollout::file_name(run, step, q), mime: "application/vnd.apache.parquet", bytes }
    }
}

/// The rows of a SQL query, as they came.
#[derive(Clone, Debug)]
pub struct Rows {
    pub batch: arrow_array::RecordBatch,
    /// The query had more rows than the server gives.
    pub truncated: bool,
    /// The tables of the query that show what there is now, not at the snapshot. Comma-separated.
    pub live: String,
}

/// One page of rows from `POST .../runs/{run}/tables/{table}/query`.
#[derive(Clone, Debug)]
pub struct TablePage {
    pub batch: arrow_array::RecordBatch,
    pub total: usize,
    pub matched: usize,
    pub step: i64,
}

#[derive(Clone, Debug)]
pub enum Answer {
    Projects(ProjectList),
    Runs(Box<crate::runs::RunsTable>),
    Run(Box<RunDetail>),
    Bands(crate::series::Bands),
    Ranks(crate::series::Ranks),
    Grid(crate::series::LayerGrid),
    Routing(crate::series::Routing),
    Hits(Vec<crate::series::Hit>),
    Health(Box<Health>),
    Sql(Rows),
    Tables(TableList),
    Artifacts(Vec<trk_core::artifact::ArtifactSummary>),
    Summary(Box<TraceSummary>),
    Flame(Box<Flame>),
    Rollouts(Box<RolloutPage>),
    Healthy(Box<Healthy>),
    Logs(Box<trk_core::console::ConsoleLogPage>),
    Media(Box<trk_core::artifact::RunMediaList>),
    RunTables(Vec<trk_core::api::RunTableInfo>),
    TableQuery(Box<TablePage>),
    File(File),
}

/// What came with an answer.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Meta {
    pub snapshot: Option<i64>,
    pub lineage_epoch: Option<i64>,
    pub truncate_from: Option<i64>,
    /// Steps per bucket.
    pub width: i64,
    pub path: String,
    /// Time the server spent, as it reports it.
    pub server_us: Option<u64>,
    /// Size of the answer on the wire.
    pub bytes: usize,
    /// From asking to having the decoded answer.
    pub total_ms: f64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    /// HTTP status, or 0 when no answer arrived at all.
    pub status: u16,
    pub message: String,
}

impl Failure {
    /// Trying again may help.
    pub fn is_temporary(&self) -> bool {
        matches!(self.status, 0 | 429 | 502..=504)
    }
    #[cfg(all(feature = "directory", not(target_arch = "wasm32")))]
    fn of(e: &Error) -> Self {
        let status = match e {
            Error::NotFound(_) => 404,
            Error::Invalid(_) => 400,
            Error::Forbidden(_) => 403,
            Error::Conflict(_) => 409,
            Error::TooLarge(_) => 413,
            Error::Busy(_) => 429,
            Error::Unavailable(_) => 503,
            _ => 500,
        };
        Self { status, message: e.to_string() }
    }
    /// `503 Unavailable`, or `offline` when there is no status.
    pub fn title(&self) -> String {
        match self.status {
            0 => "server unreachable".into(),
            400 => "400 Bad Request".into(),
            401 => "401 Unauthorized".into(),
            403 => "403 Forbidden".into(),
            404 => "404 Not Found".into(),
            413 => "413 Too Large".into(),
            429 => "429 Busy".into(),
            503 => "503 Unavailable".into(),
            s => s.to_string(),
        }
    }
}

#[derive(Debug)]
pub struct Reply<T> {
    pub tag: T,
    pub meta: Meta,
    pub answer: std::result::Result<Answer, Failure>,
}

#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
enum Source {
    #[cfg(feature = "http")]
    Http {
        /// Without a trailing slash; empty on the web, where the page and the API share an origin.
        base: String,
        token: Option<String>,
        watcher: HttpWatcher,
    },
    #[cfg(all(feature = "directory", not(target_arch = "wasm32")))]
    Local(crate::local::Local),
}

#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
pub struct Client<T> {
    source: Source,
    send: mpsc::Sender<Reply<T>>,
    replies: mpsc::Receiver<Reply<T>>,
    watch_events: mpsc::Receiver<WatchEvent>,
    /// Called after each reply or watch event lands, so an idle window repaints.
    wake: Arc<dyn Fn() + Send + Sync>,
}

#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
impl<T: Send + 'static> Client<T> {
    #[cfg(feature = "http")]
    pub fn http(base: &str, token: Option<String>, wake: impl Fn() + Send + Sync + 'static) -> Self {
        let base = base.trim_end_matches('/').to_owned();
        let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(wake);
        let (watch_tx, watch_events) = mpsc::channel();
        let watcher = HttpWatcher::new(base.clone(), token.clone(), watch_tx, wake.clone());
        Self::new(Source::Http { base, token, watcher }, watch_events, wake)
    }

    /// Opens a data directory without a server, read-only and without locking it. Needs the
    /// `directory` feature, and says so without it.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn open(dir: &std::path::Path, wake: impl Fn() + Send + Sync + 'static) -> Result<Self> {
        #[cfg(feature = "directory")]
        {
            let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(wake);
            let (watch_tx, watch_events) = mpsc::channel();
            let local = crate::local::Local::open(dir, watch_tx, wake.clone())?;
            Ok(Self::new(Source::Local(local), watch_events, wake))
        }
        #[cfg(not(feature = "directory"))]
        {
            let (_, _) = (dir, wake);
            Err(Error::Unsupported("this program was built to read from a server only; run `trk serve` there".into()))
        }
    }

    fn new(source: Source, watch_events: mpsc::Receiver<WatchEvent>, wake: Arc<dyn Fn() + Send + Sync>) -> Self {
        let (send, replies) = mpsc::channel();
        Self { source, send, replies, watch_events, wake }
    }

    /// Everything that arrived since the last call.
    pub fn replies(&self) -> impl Iterator<Item = Reply<T>> + '_ {
        self.replies.try_iter()
    }

    /// Control-plane live events (`RunTick`, `FleetPatch`, `TablesChanged`) arrived since the last call.
    pub fn watch_events(&self) -> impl Iterator<Item = WatchEvent> + '_ {
        self.watch_events.try_iter()
    }

    /// Sets the desired live watch subscription (or `None` when idle/pinned/sweeping).
    pub fn watch(&self, req: Option<WatchRequest>) {
        match &self.source {
            #[cfg(feature = "http")]
            Source::Http { watcher, .. } => watcher.set_desired(req),
            #[cfg(all(feature = "directory", not(target_arch = "wasm32")))]
            Source::Local(local) => local.set_desired(req),
        }
    }

    /// Temporarily pauses live streaming (e.g. when a browser tab is hidden).
    pub fn set_watch_paused(&self, paused: bool) {
        match &self.source {
            #[cfg(feature = "http")]
            Source::Http { watcher, .. } => watcher.set_paused(paused),
            #[cfg(all(feature = "directory", not(target_arch = "wasm32")))]
            Source::Local(local) => local.set_paused(paused),
        }
    }

    /// Returns a callback that pauses/resumes live SSE streaming from browser lifecycle events.
    #[cfg(all(feature = "http", target_arch = "wasm32"))]
    pub fn watch_pauser(&self) -> std::rc::Rc<dyn Fn(bool)> {
        match &self.source {
            Source::Http { watcher, .. } => watcher.pauser(),
        }
    }

    /// Disables background live streaming (e.g. deterministic headless snapshots).
    pub fn disable_watch(&self) {
        match &self.source {
            #[cfg(feature = "http")]
            Source::Http { watcher, .. } => watcher.disable(),
            #[cfg(all(feature = "directory", not(target_arch = "wasm32")))]
            Source::Local(local) => local.disable(),
        }
    }

    pub fn live_status(&self) -> LiveStatus {
        match &self.source {
            #[cfg(feature = "http")]
            Source::Http { watcher, .. } => watcher.status(),
            #[cfg(all(feature = "directory", not(target_arch = "wasm32")))]
            Source::Local(local) => local.status(),
        }
    }

    pub fn ask(&self, tag: T, ask: Ask) {
        let start = Instant::now();
        let (send, wake) = (self.send.clone(), self.wake.clone());
        let deliver = move |mut meta: Meta, answer| {
            meta.total_ms = start.elapsed().as_secs_f64() * 1e3;
            // Nobody listens once the window is gone.
            let _ = send.send(Reply { tag, meta, answer });
            wake();
        };
        match &self.source {
            #[cfg(feature = "http")]
            Source::Http { base, token, watcher } if matches!(ask, Ask::Runs { .. }) => {
                fetch_runs(watcher.fetcher(), base.clone(), token.clone(), ask, Pages::default(), deliver);
            }
            #[cfg(feature = "http")]
            Source::Http { base, token, watcher } => {
                let request = request(base, token.as_deref(), &ask);
                // Native runs on the shared Tokio + HTTP/2 reqwest pool; WASM uses browser fetch().
                watcher.fetch(request, move |response| {
                    let (meta, answer) = read(&ask, response);
                    deliver(meta, answer);
                });
            }
            #[cfg(all(feature = "directory", not(target_arch = "wasm32")))]
            Source::Local(local) => local.ask(ask, move |r| match r {
                Ok((meta, answer)) => deliver(meta, Ok(answer)),
                Err(e) => deliver(Meta::default(), Err(Failure::of(&e))),
            }),
        }
    }
}

#[cfg(feature = "http")]
type Outcome = std::result::Result<Answer, Failure>;

/// Minimal platform-independent unary HTTP request (backed by `reqwest` on native and `fetch()` on WASM).
#[cfg(feature = "http")]
pub(crate) struct HttpRequest {
    pub method: &'static str,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

#[cfg(feature = "http")]
impl HttpRequest {
    fn get(url: String) -> Self {
        Self { method: "GET", url, headers: vec![], body: vec![] }
    }
    fn post(url: String, body: Vec<u8>) -> Self {
        Self { method: "POST", url, headers: vec![], body }
    }
    #[cfg(test)]
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

/// Minimal platform-independent unary HTTP response.
#[cfg(feature = "http")]
pub(crate) struct HttpResponse {
    pub ok: bool,
    pub status: u16,
    pub status_text: String,
    pub headers: Vec<(String, String)>,
    pub bytes: Vec<u8>,
}

#[cfg(feature = "http")]
impl HttpResponse {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

/// The runs of a project, a page at a time. Each page starts after the last run of the one before,
/// so runs that come and go meanwhile do not shift the others.
#[cfg(feature = "http")]
#[derive(Default)]
struct Pages {
    found: Vec<RecordBatch>,
    last: Option<i64>,
    retries: u32,
    bytes: usize,
    server_us: Option<u64>,
}

#[cfg(feature = "http")]
impl Pages {
    fn request(&self, base: &str, token: Option<&str>, ask: &Ask) -> HttpRequest {
        let mut r = request(base, token, ask);
        if let Some(last) = self.last {
            r.url += &format!("&filter={}", encode(&format!("run_id>{last}")));
        }
        r
    }

    /// The answer once every page is there, `None` while there is more to ask for.
    fn take(&mut self, response: std::result::Result<HttpResponse, String>) -> Option<(Meta, Outcome)> {
        let (mut meta, r) = open(response);
        self.bytes += meta.bytes;
        self.server_us = meta.server_us.map(|us| us + self.server_us.unwrap_or(0)).or(self.server_us);
        (meta.bytes, meta.server_us) = (self.bytes, self.server_us);
        let answer = match r {
            Ok(r) => self.add(&r).map_err(|e| Failure { status: r.status, message: e.to_string() }).transpose()?,
            Err(e) => Err(e),
        };
        Some((meta, answer))
    }

    fn add(&mut self, r: &HttpResponse) -> Result<Option<Answer>> {
        let (batch, _) = ipc::read_file(&r.bytes)?;
        let total = r.header(headers::TOTAL).and_then(|v| v.trim().parse().ok());
        let same = self.found.first().is_none_or(|f| f.schema() == batch.schema());
        self.last = Columns(&batch).i64("run_id")?.last().copied();
        self.found.push(batch);
        if same && self.last.is_some() && r.header(headers::NEXT_CURSOR).is_some() {
            return Ok(None);
        }
        let rows = self.found.iter().map(RecordBatch::num_rows).sum();
        let total = total.unwrap_or(rows);
        // Some of them have been deleted since, or a column got its first value.
        if !(same && rows == total) && self.found.len() > 1 && self.retries < RETRIES {
            (self.found, self.last, self.retries) = (vec![], None, self.retries + 1);
            return Ok(None);
        }
        let all = arrow_select::concat::concat_batches(&self.found[0].schema(), &self.found)?;
        Ok(Some(Answer::Runs(Box::new(RunsTable::decode(&all, total)?))))
    }
}

#[cfg(feature = "http")]
fn fetch_runs(
    fetcher: HttpFetcher,
    base: String,
    token: Option<String>,
    ask: Ask,
    mut pages: Pages,
    deliver: impl FnOnce(Meta, Outcome) + Send + 'static,
) {
    let next = fetcher.clone();
    fetcher.fetch(pages.request(&base, token.as_deref(), &ask), move |response| match pages.take(response) {
        Some((meta, answer)) => deliver(meta, answer),
        None => fetch_runs(next, base, token, ask, pages, deliver),
    });
}

#[cfg(feature = "http")]
fn request(base: &str, token: Option<&str>, ask: &Ask) -> HttpRequest {
    let project = |p: &str| format!("{base}/v1/projects/{}", encode(p));
    let at = |snapshot: &Option<i64>| snapshot.map_or(String::new(), |s| format!("?snapshot={s}"));
    let headers = || vec![("Content-Type".into(), "application/json".into()), ("Accept".into(), ipc::FILE_TYPE.into())];
    let mut r = match ask {
        Ask::Projects => HttpRequest::get(format!("{base}/v1/projects")),
        Ask::Runs { project: p, more } => {
            let cols = columns(more).iter().map(|c| encode(c)).collect::<Vec<_>>().join(",");
            HttpRequest::get(format!("{}/runs/columns?sort=run_id:asc&limit={MAX_RUNS}&cols={cols}", project(p)))
        }
        Ask::Run { project: p, run, snapshot } => {
            HttpRequest::get(format!("{}/runs/{}{}", project(p), encode(run), at(snapshot)))
        }
        Ask::Query { project: p, run, query } => {
            let body = serde_json::to_vec(query).unwrap_or_default();
            let mut r = HttpRequest::post(format!("{}/runs/{}/query", project(p), encode(run)), body);
            r.headers = headers();
            r
        }
        Ask::Health { project: p, run, snapshot } => {
            HttpRequest::get(format!("{}/runs/{}/health{}", project(p), encode(run), at(snapshot)))
        }
        Ask::Sql(sql) => {
            let mut r = HttpRequest::post(format!("{base}/v1/query/sql"), serde_json::to_vec(sql).unwrap_or_default());
            r.headers = headers();
            r
        }
        Ask::Tables { project: p } => HttpRequest::get(format!("{}/tables", project(p))),
        Ask::Artifacts { project: p } => HttpRequest::get(format!("{}/artifacts", project(p))),
        Ask::Of { project: p, run, of } => match of {
            Of::TableQuery { query, .. } => {
                let body = serde_json::to_vec(query).unwrap_or_default();
                let mut r = HttpRequest::post(format!("{}/runs/{}/{}", project(p), encode(run), of.path()), body);
                r.headers = headers();
                r
            }
            _ => HttpRequest::get(format!("{}/runs/{}/{}", project(p), encode(run), of.path())),
        },
    };
    if let Some(token) = token {
        r.headers.push(("Authorization".into(), format!("Bearer {token}")));
    }
    r
}

#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
pub(crate) fn columns(more: &[String]) -> Vec<&str> {
    let mut all: Vec<&str> = COLUMNS.to_vec();
    all.extend(more.iter().map(String::as_str).filter(|c| !COLUMNS.contains(c)));
    all
}

/// Percent-encodes everything outside RFC 3986's unreserved set.
pub fn encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// What the headers say, and the response unless it is an error.
#[cfg(feature = "http")]
fn open(response: std::result::Result<HttpResponse, String>) -> (Meta, std::result::Result<HttpResponse, Failure>) {
    let r = match response {
        Ok(r) => r,
        Err(message) => return (Meta::default(), Err(Failure { status: 0, message })),
    };
    let number = |h: &str| r.header(h).and_then(|v| v.trim().parse::<i64>().ok());
    let meta = Meta {
        snapshot: number(headers::SNAPSHOT),
        lineage_epoch: number(headers::LINEAGE_EPOCH),
        truncate_from: number(headers::TRUNCATE_FROM),
        width: number(headers::WIDTH).unwrap_or(1),
        path: r.header(headers::PATH).unwrap_or_default().to_owned(),
        server_us: number(headers::SERVER_US).map(|v| v.max(0) as u64),
        bytes: r.bytes.len(),
        total_ms: 0.0,
    };
    if !r.ok {
        let message = match serde_json::from_slice::<ErrorBody>(&r.bytes) {
            Ok(e) => e.message,
            Err(_) => r.status_text.clone(),
        };
        return (meta, Err(Failure { status: r.status, message }));
    }
    (meta, Ok(r))
}

#[cfg(feature = "http")]
fn read(ask: &Ask, response: std::result::Result<HttpResponse, String>) -> (Meta, Outcome) {
    let (meta, r) = open(response);
    let r = match r {
        Ok(r) => r,
        Err(e) => return (meta, Err(e)),
    };
    if let Ask::Sql(_) = ask {
        let truncated = r.header(headers::TRUNCATED).is_some();
        let live = r.header(headers::LIVE_TABLES).unwrap_or_default().to_owned();
        let rows = ipc::read_file(&r.bytes).map(|(batch, _)| Answer::Sql(Rows { batch, truncated, live }));
        return (meta, rows.map_err(|e| Failure { status: r.status, message: e.to_string() }));
    }
    if let Ask::Of { of: Of::TableQuery { query, .. }, .. } = ask {
        let total = r.header(headers::TOTAL).and_then(|v| v.trim().parse::<usize>().ok()).unwrap_or(0);
        let matched = r.header(headers::MATCHED).and_then(|v| v.trim().parse::<usize>().ok()).unwrap_or(total);
        let page = ipc::read_file(&r.bytes).map(|(batch, md)| {
            let step = md
                .iter()
                .find_map(|(k, v)| (k == "step").then(|| v.parse::<i64>().ok()).flatten())
                .or(query.step)
                .unwrap_or(0);
            Answer::TableQuery(Box::new(TablePage { batch, total, matched, step }))
        });
        return (meta, page.map_err(|e| Failure { status: r.status, message: e.to_string() }));
    }
    let answer = parse(ask, &r.bytes, &meta).map_err(|e| Failure { status: r.status, message: e.to_string() });
    (meta, answer)
}

#[cfg(feature = "http")]
fn json<T: serde::de::DeserializeOwned>(data: &[u8]) -> Result<T> {
    serde_json::from_slice(data).map_err(|e| Error::Corrupt(format!("unreadable answer: {e}")))
}

#[cfg(feature = "http")]
fn parse(ask: &Ask, data: &[u8], meta: &Meta) -> Result<Answer> {
    Ok(match ask {
        Ask::Projects => Answer::Projects(json(data)?),
        Ask::Run { .. } => Answer::Run(json(data)?),
        Ask::Runs { .. } => return Err(Error::invalid("read a page at a time")),
        Ask::Query { query, .. } => {
            let (batch, metadata) = ipc::read_file(data)?;
            decode(query.kind, &batch, meta, &metadata)?
        }
        Ask::Health { .. } => Answer::Health(json(data)?),
        Ask::Sql(_) => return Err(Error::invalid("decoded with its headers")),
        Ask::Tables { .. } => Answer::Tables(json(data)?),
        Ask::Artifacts { .. } => Answer::Artifacts(json(data)?),
        Ask::Of { run, of, .. } => match of {
            Of::Summary { .. } => Answer::Summary(json(data)?),
            Of::Flame { .. } => Answer::Flame(json(data)?),
            Of::Rollouts(_) => Answer::Rollouts(json(data)?),
            Of::Healthy { .. } => Answer::Healthy(json(data)?),
            Of::Logs(_) => Answer::Logs(json(data)?),
            Of::Media => Answer::Media(json(data)?),
            Of::RunTables => Answer::RunTables(json(data)?),
            Of::TableQuery { .. } => return Err(Error::invalid("decoded with its headers")),
            Of::Perfetto { step, rank } => Answer::File(File::perfetto(run, *step, *rank, data.to_vec())),
            Of::Export { step, query } => Answer::File(File::parquet(run, *step, query, data.to_vec())),
        },
    })
}

#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
pub(crate) fn decode(
    kind: QueryKind,
    batch: &arrow_array::RecordBatch,
    meta: &Meta,
    metadata: &[(String, String)],
) -> Result<Answer> {
    Ok(match kind {
        QueryKind::Bands => Answer::Bands(Bands::decode(batch, meta)?),
        QueryKind::Chart => Answer::Ranks(Ranks::decode(batch, meta)?),
        QueryKind::Heatmap => Answer::Grid(LayerGrid::decode(batch, meta)?),
        QueryKind::RoutingSum => Answer::Routing(Routing::decode(batch, metadata)?),
        QueryKind::Find => Answer::Hits(Hit::decode(batch)?),
        QueryKind::Scan | QueryKind::Summary => return Err(Error::invalid("the UI does not use this kind of query")),
    })
}

#[cfg(all(test, feature = "http"))]
mod tests {
    use super::*;
    use trk_core::api::ViewName;

    #[test]
    fn urls_are_encoded_and_carry_the_token() {
        let runs = Ask::Runs { project: "a b".into(), more: vec!["train/loss:max".into(), "lr".into()] };
        let r = request("http://h:1", Some("s3cret"), &runs);
        assert!(r.url.starts_with("http://h:1/v1/projects/a%20b/runs/columns?sort=run_id:asc&limit=200000&cols="));
        assert!(r.url.ends_with(",lr,train%2Floss%3Amax"), "{}", r.url);
        assert_eq!(r.header("authorization"), Some("Bearer s3cret"));
        assert_eq!(encode("é/%"), "%C3%A9%2F%25");
        assert!(request("", None, &Ask::Projects).header("authorization").is_none());

        let query = Box::new(QueryRequest { view: ViewName::AllAttempts, ..QueryRequest::new(QueryKind::Bands) });
        let r = request("", None, &Ask::Query { project: "p".into(), run: "r/1".into(), query });
        assert_eq!(r.url, "/v1/projects/p/runs/r%2F1/query");
        assert_eq!(serde_json::from_slice::<QueryRequest>(&r.body).unwrap().view, ViewName::AllAttempts);

        let health = |snapshot| Ask::Health { project: "p".into(), run: "r/1".into(), snapshot };
        assert_eq!(request("", None, &health(None)).url, "/v1/projects/p/runs/r%2F1/health");
        assert_eq!(request("", None, &health(Some(4))).url, "/v1/projects/p/runs/r%2F1/health?snapshot=4");
        let detail = |snapshot| Ask::Run { project: "p".into(), run: "r/1".into(), snapshot };
        assert_eq!(request("", None, &detail(None)).url, "/v1/projects/p/runs/r%2F1");
        assert_eq!(request("", None, &detail(Some(4))).url, "/v1/projects/p/runs/r%2F1?snapshot=4");
        let sql = SqlRequest { sql: "SELECT 1".into(), ..SqlRequest::default() };
        let r = request("http://h:1", None, &Ask::Sql(sql));
        assert_eq!((r.url.as_str(), r.method), ("http://h:1/v1/query/sql", "POST"));
        assert_eq!(serde_json::from_slice::<SqlRequest>(&r.body).unwrap().sql, "SELECT 1");
    }

    #[test]
    fn files_are_named_and_queries_leave_out_what_is_not_set() {
        let of = |of| Ask::Of { project: "p".into(), run: "r 1".into(), of };
        let q = RolloutQuery { status: Some("fail".into()), q: Some("a&b".into()), ..RolloutQuery::default() };
        let r = request("", None, &of(Of::Export { step: 40, query: q.clone() }));
        assert_eq!(r.url, "/v1/projects/p/runs/r%201/rollouts/export.parquet?step=40&status=fail&q=a%26b");
        let flame = Of::Flame { step: 9, target: Pick::Rank(7), reference: Pick::Median, ref_step: None };
        assert_eq!(
            request("", None, &of(flame)).url,
            "/v1/projects/p/runs/r%201/traces/flame?step=9&target=7&ref=median"
        );
        let flame_cross = Of::Flame { step: 9, target: Pick::Rank(7), reference: Pick::Median, ref_step: Some(5) };
        assert_eq!(
            request("", None, &of(flame_cross)).url,
            "/v1/projects/p/runs/r%201/traces/flame?step=9&target=7&ref=median&ref_step=5"
        );
        let ask = of(Of::Perfetto { step: 9, rank: 7 });
        let Ok(Answer::File(f)) = read(&ask, Ok(response(200, b"{}", &[]))).1 else { panic!() };
        assert_eq!(
            (f.name.as_str(), f.mime, &f.bytes[..]),
            ("r 1-step9-gpu07.perfetto.json", "application/json", &b"{}"[..])
        );
        let Ok(Answer::Tables(t)) = read(
            &Ask::Tables { project: "p".into() },
            Ok(response(200, br#"{"traces":[],"rollouts":[{"run":"a","steps":[1]}]}"#, &[])),
        )
        .1
        else {
            panic!()
        };
        assert_eq!(t.rollouts[0].steps, [1]);
    }

    fn response(status: u16, body: &[u8], headers: &[(&str, &str)]) -> HttpResponse {
        HttpResponse {
            ok: status < 300,
            status,
            status_text: "Status".into(),
            headers: headers.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect(),
            bytes: body.to_vec(),
        }
    }

    /// What a server that gives `most` runs per page answers.
    #[cfg(all(feature = "directory", not(target_arch = "wasm32")))]
    fn page(runs: &trk_store::summary::SummaryCache, url: &str, most: usize) -> HttpResponse {
        let filter = url.split_once("&filter=run_id%3E").map_or(String::new(), |(_, id)| format!("run_id>{id}"));
        let q = trk_core::api::RunsTableQuery {
            filter,
            sort: Some("run_id:asc".into()),
            limit: Some(most),
            ..Default::default()
        };
        let p = runs.query(&q).unwrap();
        let total = p.total.to_string();
        let mut headers = vec![(headers::TOTAL, total.as_str()), (headers::SERVER_US, "5")];
        headers.extend(p.next_cursor.as_deref().map(|c| (headers::NEXT_CURSOR, c)));
        response(200, &ipc::write_file(&p.batch, ipc::Compression::None, &[]).unwrap(), &headers)
    }

    #[cfg(all(feature = "directory", not(target_arch = "wasm32")))]
    #[test]
    fn runs_are_read_to_the_last_page_whatever_happens_meanwhile() {
        use trk_core::{RunId, RunRecordV4};
        let run = |id| RunRecordV4 { id: RunId(id), name: format!("r{id}"), ..RunRecordV4::default() };
        let ask = Ask::Runs { project: "p".into(), more: vec![] };
        // Before which request a run is deleted, which one, and whether another one is created.
        for (at, gone, new) in [(9, 0, false), (1, 1, false), (1, 1, true), (1, 9, true), (2, 4, false)] {
            let mut runs = trk_store::summary::SummaryCache::default();
            (1..=10).for_each(|id| runs.upsert(&run(id)));
            let (mut pages, mut asked) = (Pages::default(), 0);
            let (meta, answer) = loop {
                if asked == at {
                    runs.remove(RunId(gone));
                    if new {
                        runs.upsert(&run(11));
                    }
                }
                let r = pages.request("", None, &ask);
                asked += 1;
                if let Some(done) = pages.take(Ok(page(&runs, &r.url, 4))) {
                    break done;
                }
            };
            let Ok(Answer::Runs(t)) = answer else { panic!("{answer:?}") };
            let want: Vec<i64> = (1..=10 + i64::from(new)).filter(|id| *id != gone).collect();
            assert_eq!((&t.id, t.is_complete(), meta.server_us), (&want, true, Some(5 * asked)), "{gone} at {at}");
        }
    }

    #[cfg(all(feature = "directory", not(target_arch = "wasm32")))]
    #[test]
    fn a_list_that_never_settles_is_marked() {
        let mut runs = trk_store::summary::SummaryCache::default();
        let run = |id| trk_core::RunRecordV4 { id: trk_core::RunId(id), ..Default::default() };
        (1..=50).for_each(|id| runs.upsert(&run(id)));
        let (mut pages, ask) = (Pages::default(), Ask::Runs { project: "p".into(), more: vec![] });
        let mut first = 1;
        let answer = loop {
            let r = pages.request("", None, &ask);
            if let Some(done) = pages.take(Ok(page(&runs, &r.url, 20))) {
                break done.1;
            }
            runs.remove(trk_core::RunId(first));
            first += 1;
        };
        let Ok(Answer::Runs(t)) = answer else { panic!("{answer:?}") };
        assert!(!t.is_complete() && t.id.len() > t.total);
    }

    #[test]
    fn rows_come_with_whether_there_were_more() {
        use arrow_array::{ArrayRef, Int32Array};
        let one: ArrayRef = std::sync::Arc::new(Int32Array::from(vec![1, 2]));
        let batch = RecordBatch::try_from_iter([("n", one)]).unwrap();
        let body = ipc::write_file(&batch, ipc::Compression::None, &[]).unwrap();
        let ask = Ask::Sql(SqlRequest::default());
        for (header, want) in [(vec![], false), (vec![("x-trk-truncated", "10000")], true)] {
            let Ok(Answer::Sql(r)) = read(&ask, Ok(response(200, &body, &header))).1 else { panic!() };
            assert_eq!((r.batch.num_rows(), r.truncated), (2, want));
        }
        let header = [("x-trk-live-tables", "runs,rollouts")];
        let Ok(Answer::Sql(r)) = read(&ask, Ok(response(200, &body, &header))).1 else { panic!() };
        assert_eq!(r.live, "runs,rollouts");
        let e = response(403, br#"{"error":"Forbidden","message":"read-only"}"#, &[]);
        assert_eq!(read(&ask, Ok(e)).1.unwrap_err().title(), "403 Forbidden");
    }

    #[test]
    fn failures_keep_the_servers_words() {
        let e = response(404, br#"{"error":"not_found","message":"run 'x' not found"}"#, &[]);
        let failure = read(&Ask::Projects, Ok(e)).1.unwrap_err();
        assert_eq!((failure.title().as_str(), failure.message.as_str()), ("404 Not Found", "run 'x' not found"));
        assert!(!failure.is_temporary());
        assert!(read(&Ask::Projects, Ok(response(503, b"", &[]))).1.unwrap_err().is_temporary());
        assert!(read(&Ask::Projects, Ok(response(200, b"garbage", &[]))).1.is_err());
        let query = Box::new(QueryRequest::new(QueryKind::Find));
        let query = Ask::Query { project: "p".into(), run: "r".into(), query };
        let (meta, answer) = read(&query, Ok(response(200, b"ARROW?", &[("x-trk-server-us", "42")])));
        assert!(answer.is_err() && meta.server_us == Some(42));
    }

    #[test]
    fn logs_request_encodes_query_params() {
        let ask = Ask::Of {
            project: "p".into(),
            run: "r".into(),
            of: Of::Logs(trk_core::console::ConsoleLogQuery {
                stream: Some("stderr".into()),
                tail: Some(50),
                q: Some("OOM error".into()),
                ..Default::default()
            }),
        };
        let req = request("http://localhost:8080", None, &ask);
        assert_eq!(req.url, "http://localhost:8080/v1/projects/p/runs/r/logs?tail=50&stream=stderr&q=OOM%20error");
    }
}
