//! Handlers for everything but the queries themselves. They translate HTTP and nothing more.

use crate::{
    MAX_BODY, MAX_UPLOAD, Shared,
    auth::{self, Auth},
    error::{ApiError, ApiResult},
    header, query, watch,
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, FromRequest, FromRequestParts, Path, Query, Request, State, rejection::BytesRejection,
    },
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{
            ACCEPT, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_SECURITY_POLICY, CONTENT_TYPE, ETAG, IF_MATCH,
            X_CONTENT_TYPE_OPTIONS,
        },
        request::Parts,
    },
    response::{IntoResponse, Response},
    routing::{any, delete, get, patch, post, put},
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use trk_core::{
    AttemptSpec, Error, Event, FixedCountsBatch, ProjectId, Receipt, RunId, SchemaOrPlacementSpec, WriterId,
    WriterSpec,
    api::*,
    artifact::{BlobPresignRequest, BlobPresignResponse, BlobUploaded, CreateArtifact, PatchArtifact},
    auth::{Principal, ProjectAction, Role},
    batch::ScalarView,
    console::{ConsoleChunkInfo, ConsoleChunkUpload, ConsoleLogPage, ConsoleLogQuery},
    frame::Key,
    ingest::JsonBatch,
    ipc,
    rollout::{self, RolloutQuery, RolloutUpload},
    trace::{self, Pick, TraceInfo, TraceUpload},
};

pub fn router(expose_metrics_on_main: bool) -> Router<Shared> {
    const RUN: &str = "/v1/projects/{project}/runs/{run}";
    let run = |tail: &str| format!("{RUN}{tail}");
    let metrics_route = if expose_metrics_on_main { get(crate::metrics::scrape) } else { any(not_found) };
    Router::new()
        .route("/livez", get(|| async { "ok" }))
        .route("/readyz", get(readyz))
        .route("/metrics", metrics_route)
        .route("/v1/stats", get(stats))
        .route("/auth/login", get(auth::login_page))
        .route("/v1/auth/providers", get(auth::providers))
        .route("/v1/auth/google/login", get(auth::google_login))
        .route("/v1/auth/google/callback", get(auth::google_callback))
        .route("/v1/auth/logout", post(auth::logout))
        .route("/v1/auth/me", get(auth::me))
        .route("/v1/auth/api-keys", get(auth::list_api_keys).post(auth::create_api_key))
        .route("/v1/auth/api-keys/{id}", delete(auth::revoke_api_key))
        .route("/v1/auth/sessions", get(auth::list_sessions))
        .route("/v1/auth/sessions/{id}", delete(auth::revoke_session))
        .route("/v1/auth/users", get(auth::list_users).post(auth::create_user))
        .route("/v1/auth/users/{id}", patch(auth::patch_user))
        .route("/v1/projects", get(projects))
        .route("/v1/projects/{project}/members", get(auth::list_project_members))
        .route(
            "/v1/projects/{project}/members/{user_id}",
            put(auth::set_project_member).delete(auth::remove_project_member),
        )
        .route("/v1/projects/{project}/metrics:intern", post(intern))
        .route("/v1/projects/{project}/tables", get(table_list))
        .route("/v1/projects/{project}/runs", post(create_run))
        .route("/v1/projects/{project}/runs/columns", get(columns))
        .route(RUN, get(run_detail).patch(patch_run).delete(delete_run))
        .route(&run("/attempts"), post(create_attempt))
        .route(&run("/attempts/{attempt}/writers"), post(create_writer))
        .route(&run("/schemas"), post(create_schema))
        .route(&run("/events"), get(events).post(add_event))
        .route(&run("/batches"), post(batches))
        .route(&run("/heartbeat"), post(heartbeat))
        .route(&run("/stop"), post(request_stop))
        .route(&run("/logs"), get(console_logs).post(add_console_log))
        .route(&run("/seal"), post(seal))
        .route(&run("/query"), post(run_query))
        .route(&run("/health"), get(health))
        .route(&run("/traces"), get(traces).post(add_trace))
        .route(&run("/traces/summary"), get(trace_summary))
        .route(&run("/traces/flame"), get(trace_flame))
        .route(&run("/traces/perfetto"), get(trace_perfetto))
        .route(&run("/traces/{trace}/query"), post(trace_query))
        .route(&run("/rollouts"), get(rollouts).post(add_rollouts))
        .route(&run("/rollouts/healthy"), get(healthy_rollout))
        .route(&run("/rollouts/export.parquet"), get(export_rollouts))
        .route(&run("/tables"), get(run_tables))
        .route(&run("/tables/{table}"), post(add_table))
        .route(&run("/tables/{table}/query"), post(table_query))
        .route(&run("/files/{*name}"), get(get_run_file))
        .route("/perfetto", get(perfetto_page))
        .route("/v1/projects/{project}/blobs/presign", post(blob_presign))
        .route("/v1/projects/{project}/blobs/{blake3}", get(blob_download))
        .route(
            "/v1/blobs/upload/{token}",
            put(blob_upload).layer(DefaultBodyLimit::max(trk_store::blobs::MAX_BLOB_SIZE as usize)),
        )
        .route("/v1/projects/{project}/artifacts", get(list_artifacts).post(create_artifact))
        .route("/v1/projects/{project}/artifacts/{name}/{version_or_alias}", get(get_artifact).patch(patch_artifact))
        .route("/v1/query/sql", post(sql))
        .route("/v1/mcp", post(mcp))
        .route("/v1/watch", post(watch_stream))
        .route(&run("/stream"), get(run_stream).post(run_stream))
        .route("/v1/{*rest}", any(not_found))
        .method_not_allowed_fallback(wrong_method)
}

pub async fn not_found() -> ApiError {
    ApiError::Request(StatusCode::NOT_FOUND, "no such route".into())
}
pub(crate) async fn wrong_method() -> ApiError {
    ApiError::Request(StatusCode::METHOD_NOT_ALLOWED, "this route does not support the method".into())
}

// -------------------------------------------------------------------------------- extractors

/// A request body as JSON. Demands the content type, because a web page elsewhere can send any
/// other one to localhost without asking first.
pub(crate) struct Body<T, const MAX: usize = MAX_BODY>(pub(crate) T);

/// What [`Body`] is for whole files.
type Upload<T> = Body<T, MAX_UPLOAD>;

impl<T: DeserializeOwned + Send + 'static, S: Send + Sync, const MAX: usize> FromRequest<S> for Body<T, MAX> {
    type Rejection = ApiError;
    async fn from_request(mut req: Request, state: &S) -> ApiResult<Self> {
        let kind = content_type(req.headers());
        if kind != "application/json" {
            let message = format!("expected content type application/json, not '{kind}'");
            return Err(ApiError::Request(StatusCode::UNSUPPORTED_MEDIA_TYPE, message));
        }
        DefaultBodyLimit::max(MAX).apply(&mut req);
        let data = body(Bytes::from_request(req, state).await, MAX)?;
        if data.len() <= MAX_BODY {
            return parse(&data).map(Self);
        }
        // Long enough to hold up everybody else.
        let parsed = tokio::task::spawn_blocking(move || parse(&data)).await;
        parsed.map_err(|e| Error::Unavailable(format!("request body: {e}")))?.map(Self)
    }
}

fn content_type(headers: &HeaderMap) -> String {
    let value = headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or("");
    value.split(';').next().unwrap_or("").trim().to_ascii_lowercase()
}

fn body(b: Result<Bytes, BytesRejection>, max: usize) -> ApiResult<Bytes> {
    b.map_err(|e| match e.status() {
        StatusCode::PAYLOAD_TOO_LARGE => {
            ApiError::Request(StatusCode::PAYLOAD_TOO_LARGE, format!("a body holds at most {} MiB", max >> 20))
        }
        status => ApiError::Request(status, e.body_text()),
    })
}

fn parse<T: DeserializeOwned>(body: &[u8]) -> ApiResult<T> {
    serde_json::from_slice(body).map_err(|e| Error::Invalid(format!("request body: {e}")).into())
}

/// Path parameters with the usual error body.
pub(crate) struct Named<T>(pub(crate) T);

impl<T: DeserializeOwned + Send, S: Send + Sync> FromRequestParts<S> for Named<T> {
    type Rejection = ApiError;
    async fn from_request_parts(parts: &mut Parts, state: &S) -> ApiResult<Self> {
        let path = Path::<T>::from_request_parts(parts, state).await;
        path.map(|p| Self(p.0)).map_err(|e| ApiError::Request(e.status(), e.body_text()))
    }
}

pub(crate) struct Params<T>(pub(crate) T);

impl<T: DeserializeOwned, S: Send + Sync> FromRequestParts<S> for Params<T> {
    type Rejection = ApiError;
    async fn from_request_parts(parts: &mut Parts, state: &S) -> ApiResult<Self> {
        let query = Query::<T>::from_request_parts(parts, state).await;
        query.map(|q| Self(q.0)).map_err(|e| ApiError::Request(e.status(), e.body_text()))
    }
}

type RunPath = Named<(String, String)>;

async fn find(app: &Shared, (project, run): &(String, String)) -> ApiResult<(ProjectId, RunId)> {
    let r = app.store.run(project, run).await?;
    Ok((r.project, r.id))
}

// -------------------------------------------------------------------------------- operations

async fn readyz(State(app): State<Shared>) -> ApiResult<&'static str> {
    app.store.runs.ping().await?;
    Ok("ready")
}

async fn stats(State(app): State<Shared>) -> Json<Value> {
    let q = &app.queries;
    let load = |n: &std::sync::atomic::AtomicU64| n.load(std::sync::atomic::Ordering::Relaxed);
    Json(json!({
        "mode": app.store.mode.as_str(),
        "version": env!("CARGO_PKG_VERSION"),
        "instance": app.instance,
        "store_id": app.store.store_id,
        "uptime_ms": app.started.elapsed().as_millis() as u64,
        "engine": app.store.metrics.stats(),
        "queries": {
            "computed": load(&q.computed), "joined": load(&q.joined), "cached": load(&q.hits), "cache_bytes": q.cached_bytes(),
            "listed": load(&app.store.listed),
        },
        "watch": app.watch_stats.snapshot(),
    }))
}

// ------------------------------------------------------------------------------ registration

async fn projects(State(app): State<Shared>, Auth(principal): Auth) -> ApiResult<Json<ProjectList>> {
    let info = |(p, runs): (trk_core::ProjectRecord, usize)| ProjectInfo {
        id: p.id.0,
        org: p.org,
        slug: p.slug,
        runs,
        created_at: p.created_at,
    };
    let projects = app
        .store
        .runs
        .list_projects()
        .await?
        .into_iter()
        .filter(|(p, _)| principal.can_project(&p.slug, ProjectAction::Read))
        .map(info)
        .collect();
    Ok(Json(ProjectList { mode: app.store.mode.as_str().into(), projects }))
}

async fn intern(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(project): Named<String>,
    Body(req): Body<InternRequest>,
) -> ApiResult<Json<InternResponse>> {
    principal.require_project(&project, ProjectAction::Write)?;
    let project = app.store.runs.ensure_project("local", &project).await?.id;
    let defs = app.store.runs.intern_metrics(project, &req.metrics).await?;
    Ok(Json(InternResponse { ids: defs.iter().map(|d| d.id.0).collect() }))
}

async fn create_run(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(project): Named<String>,
    Body(req): Body<CreateRun>,
) -> ApiResult<Response> {
    principal.require_project(&project, ProjectAction::Write)?;
    if req.name == "columns" {
        return Err(Error::invalid("'columns' is a route; pick another run name").into());
    }
    let project = app.store.runs.ensure_project("local", &project).await?.id;
    let made = app.store.create_run(project, req).await?;
    let status = if made.created { StatusCode::CREATED } else { StatusCode::OK };
    Ok((status, Json(made)).into_response())
}

async fn run_detail(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Params(at): Params<At>,
) -> ApiResult<Json<RunDetail>> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let (_, run) = find(&app, &path).await?;
    Ok(Json(app.store.run_detail_at(run, at.snapshot).await?))
}

async fn patch_run(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    headers: HeaderMap,
    Body(patch): Body<PatchRun>,
) -> ApiResult<Json<trk_core::RunRecordV4>> {
    principal.require_project(&path.0, ProjectAction::Write)?;
    let (_, run) = find(&app, &path).await?;
    let expected = match headers.get(IF_MATCH).map(|v| v.to_str().unwrap_or("?").trim_matches('"')) {
        None | Some("*") => None,
        Some(v) => Some(v.parse().map_err(|_| Error::invalid("If-Match must be the run's version number"))?),
    };
    Ok(Json(app.store.patch_run(run, patch, expected).await?))
}

#[derive(Deserialize)]
struct Delete {
    force: Option<String>,
}

async fn delete_run(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Params(p): Params<Delete>,
) -> ApiResult<Json<Value>> {
    principal.require_project(&path.0, ProjectAction::Admin)?;
    let (_, run) = find(&app, &path).await?;
    let force = match p.force.as_deref() {
        None => false,
        Some("detach") => true,
        Some(_) => return Err(Error::invalid("the only force option is 'detach'").into()),
    };
    app.store.delete_run(run, force).await?;
    Ok(Json(json!({ "deleted": true })))
}

async fn create_attempt(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Body(spec): Body<AttemptSpec>,
) -> ApiResult<Json<AttemptCreated>> {
    principal.require_project(&path.0, ProjectAction::Write)?;
    let (_, run) = find(&app, &path).await?;
    Ok(Json(app.store.create_attempt(run, spec).await?))
}

async fn create_writer(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named((project, run, attempt)): Named<(String, String, i32)>,
    Body(spec): Body<WriterSpec>,
) -> ApiResult<Json<WriterCreated>> {
    principal.require_project(&project, ProjectAction::Write)?;
    let (_, run) = find(&app, &(project, run)).await?;
    // A writer belongs to the run; naming the attempt only proves that it exists.
    let graph = app.store.runs.graph(run).await?;
    if graph.attempt(trk_core::GlobalAttemptId(attempt)).is_none_or(|a| a.deleted) {
        return Err(Error::NotFound(format!("attempt {attempt} not found")).into());
    }
    let w = app.store.runs.register_writer(run, &spec).await?;
    Ok(Json(WriterCreated { writer_id: w.id.0, logical_slot: w.logical_slot }))
}

async fn create_schema(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Body(spec): Body<SchemaOrPlacementSpec>,
) -> ApiResult<Json<SchemaCreated>> {
    principal.require_project(&path.0, ProjectAction::Write)?;
    let (_, run) = find(&app, &path).await?;
    let id = Some(app.store.runs.register_schema(run, &spec).await?);
    Ok(Json(match spec {
        SchemaOrPlacementSpec::Placement { .. } => SchemaCreated { placement_id: id, ..SchemaCreated::default() },
        _ => SchemaCreated { schema_id: id, ..SchemaCreated::default() },
    }))
}

async fn events(State(app): State<Shared>, Auth(principal): Auth, Named(path): RunPath) -> ApiResult<Json<Vec<Event>>> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let (_, run) = find(&app, &path).await?;
    Ok(Json(app.store.runs.events(run).await?))
}

async fn add_event(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Body(e): Body<Event>,
) -> ApiResult<Json<Event>> {
    principal.require_project(&path.0, ProjectAction::Write)?;
    let (_, run) = find(&app, &path).await?;
    Ok(Json(app.store.add_event(run, &e).await?))
}

// ------------------------------------------------------------------------------------ ingest

/// Arrow batches carry no key of their own.
#[derive(Deserialize)]
struct BatchKey {
    attempt: Option<i32>,
    writer: Option<i32>,
    seq: Option<i64>,
}

async fn batches(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Params(key): Params<BatchKey>,
    headers: HeaderMap,
    data: Result<Bytes, BytesRejection>,
) -> ApiResult<Json<Receipt>> {
    principal.require_project(&path.0, ProjectAction::Write)?;
    let data = body(data, MAX_BODY)?;
    let waited = tokio::time::timeout(Duration::from_secs(10), app.ingest.acquire()).await;
    let _slot = waited.map_err(|_| Error::Busy("too many batches are waiting".into()))?;
    let (project, run) = find(&app, &path).await?;
    let receipt = match content_type(&headers).as_str() {
        "application/vnd.trk.batch.v1" => app.store.append_frame(project, run, data).await?,
        "application/json" => app.store.append_json(project, run, parse::<JsonBatch>(&data)?).await?,
        ipc::STREAM_TYPE => {
            let BatchKey { attempt: Some(attempt), writer: Some(writer), seq: Some(seq) } = key else {
                return Err(Error::invalid("Arrow batches need ?attempt=, ?writer= and ?seq=").into());
            };
            let parts = ipc::read_stream(&data)?;
            let all = match &parts[..] {
                [] => return Err(Error::invalid("the Arrow stream holds no batch").into()),
                [one] => one.clone(),
                many => arrow_select::concat::concat_batches(&many[0].schema(), many).map_err(Error::from)?,
            };
            let columns = ScalarView::new(&all)?.to_columns();
            let key = Key { attempt, writer, seq };
            app.store.append_columns(project, run, key, columns, FixedCountsBatch::default()).await?
        }
        other => {
            let message = format!("cannot ingest '{other}'");
            return Err(ApiError::Request(StatusCode::UNSUPPORTED_MEDIA_TYPE, message));
        }
    };
    Ok(Json(receipt))
}

async fn heartbeat(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Body(h): Body<Heartbeat>,
) -> ApiResult<Json<HeartbeatResponse>> {
    principal.require_project(&path.0, ProjectAction::Write)?;
    let (_, run) = find(&app, &path).await?;
    app.store.heartbeat(run, WriterId(h.writer), h.step_finalized).await?;
    let watermarks = app.store.metrics.watermarks(run).await?;
    let stop_requested = app.store.runs.get_run_by_id(run).await?.stop_requested;
    Ok(Json(HeartbeatResponse { watermarks, stop_requested }))
}

async fn request_stop(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    headers: HeaderMap,
    data: Result<Bytes, BytesRejection>,
) -> ApiResult<Json<trk_core::RunRecordV4>> {
    principal.require_project(&path.0, ProjectAction::Write)?;
    let (_, run) = find(&app, &path).await?;
    let data = body(data, MAX_BODY)?;
    let req = if data.is_empty() {
        StopRequest::default()
    } else {
        let kind = content_type(&headers);
        if kind != "application/json" {
            let message = format!("expected content type application/json, not '{kind}'");
            return Err(ApiError::Request(StatusCode::UNSUPPORTED_MEDIA_TYPE, message));
        }
        parse::<StopRequest>(&data)?
    };
    Ok(Json(app.store.request_stop(run, req.reason).await?))
}

async fn add_console_log(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Body(chunk): Body<ConsoleChunkUpload>,
) -> ApiResult<Json<ConsoleChunkInfo>> {
    principal.require_project(&path.0, ProjectAction::Write)?;
    let (_, run) = find(&app, &path).await?;
    Ok(Json(app.store.put_console_chunk(run, chunk).await?))
}

async fn console_logs(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Params(q): Params<ConsoleLogQuery>,
) -> ApiResult<Json<ConsoleLogPage>> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let (_, run) = find(&app, &path).await?;
    Ok(Json(app.store.console_logs(run, &q).await?))
}

#[derive(Deserialize)]
struct StreamQuery {
    min_interval_ms: Option<u64>,
}

fn is_trusted_proxy(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => v4.is_loopback() || v4.is_private() || v4.is_link_local(),
        std::net::IpAddr::V6(v6) => {
            v6.is_loopback() || ((v6.segments()[0] & 0xfe00) == 0xfc00) || ((v6.segments()[0] & 0xffc0) == 0xfe80)
        }
    }
}

fn watch_client_key(extensions: &axum::http::Extensions, headers: &HeaderMap) -> String {
    let peer = extensions
        .get::<axum::extract::ConnectInfo<crate::conn::PeerAddr>>()
        .map(|c| c.0.0)
        .or_else(|| extensions.get::<axum::extract::ConnectInfo<std::net::SocketAddr>>().map(|c| c.0));
    if let Some(peer) = peer {
        let ip = peer.ip();
        if is_trusted_proxy(ip) {
            if let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok())
                && let Some(client) = xff.split(',').next().map(str::trim).filter(|s| !s.is_empty())
            {
                return format!("ip:{client}");
            }
            if let Some(real) =
                headers.get("x-real-ip").and_then(|v| v.to_str().ok()).map(str::trim).filter(|s| !s.is_empty())
            {
                return format!("ip:{real}");
            }
        }
        return format!("ip:{ip}");
    }
    "local".into()
}

async fn watch_stream(
    State(app): State<Shared>,
    Auth(principal): Auth,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
    Body(req): Body<trk_core::watch::WatchRequest>,
) -> ApiResult<Response> {
    principal.require_project(&req.project, ProjectAction::Read)?;
    watch::open_watch(app, req, watch_client_key(&extensions, &headers)).await
}

async fn run_stream(
    State(app): State<Shared>,
    Auth(principal): Auth,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
    Named((project, run)): RunPath,
    Params(q): Params<StreamQuery>,
) -> ApiResult<Response> {
    principal.require_project(&project, ProjectAction::Read)?;
    watch::run_stream(app, project, run, q.min_interval_ms, watch_client_key(&extensions, &headers)).await
}

async fn seal(State(app): State<Shared>, Auth(principal): Auth, Named(path): RunPath) -> ApiResult<Json<SealResponse>> {
    principal.require_project(&path.0, ProjectAction::Write)?;
    let (_, run) = find(&app, &path).await?;
    Ok(Json(SealResponse { sealed: app.store.seal(run).await? }))
}

// ----------------------------------------------------------------------------------- queries

async fn run_query(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    headers: HeaderMap,
    Body(q): Body<QueryRequest>,
) -> ApiResult<Response> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let start = Instant::now();
    let (_, run) = find(&app, &path).await?;
    query::run(&app, run, q, &headers, start).await
}

async fn columns(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(project): Named<String>,
    Params(q): Params<RunsTableQuery>,
    request: HeaderMap,
) -> ApiResult<Response> {
    principal.require_project(&project, ProjectAction::Read)?;
    let start = Instant::now();
    let compression = query::compression(&request)?;
    let project = app.store.project(&project).await?.id;
    let q = RunsTableQuery { limit: q.limit.map(|n| n.min(MAX_RUNS)), ..q };
    let page = app.store.runs.query_runs_columns(project, &q).await?;
    let mut response = query::arrow(ipc::write_file(&page.batch, compression, &[])?)?;
    let h = response.headers_mut();
    h.insert(headers::ROWS, header(page.batch.num_rows()));
    h.insert(headers::TOTAL, header(page.total));
    h.insert(headers::MATCHED, header(page.matched));
    if let Some(c) = page.next_cursor {
        h.insert(headers::NEXT_CURSOR, header(c));
    }
    h.insert(headers::PATH, header("cache"));
    h.insert(headers::INSTANCE, header(&app.instance));
    h.insert(headers::SERVER_US, header(start.elapsed().as_micros()));
    Ok(response)
}

#[derive(Deserialize)]
struct At {
    snapshot: Option<i64>,
}

/// [`Health`] with the verdict it amounts to right now.
async fn health(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Params(at): Params<At>,
) -> ApiResult<Response> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let start = Instant::now();
    let (_, run) = find(&app, &path).await?;
    let h = app.store.health(run, at.snapshot).await?;
    let (verdict, findings) = h.verdict(&app.store.runs.get_run_by_id(run).await?, trk_store::now_ms());
    let mut body = serde_json::to_value(&h).map_err(|e| Error::Corrupt(e.to_string()))?;
    body["verdict"] = json!(verdict);
    body["findings"] = json!(findings);
    let mut response = Json(body).into_response();
    let headers = response.headers_mut();
    headers.insert(headers::SNAPSHOT, header(h.snapshot));
    headers.insert(headers::SERVER_US, header(start.elapsed().as_micros()));
    Ok(response)
}

// ------------------------------------------------------------------------- profiles and rollouts

/// JSON with the headers every query has.
fn timed(app: &Shared, body: impl serde::Serialize, rows: usize, start: Instant) -> Response {
    let mut response = Json(body).into_response();
    let h = response.headers_mut();
    h.insert(headers::ROWS, header(rows));
    h.insert(headers::INSTANCE, header(&app.instance));
    h.insert(headers::SERVER_US, header(start.elapsed().as_micros()));
    response
}

/// A file for the browser to save. Run names may hold anything, so only safe characters stay.
fn download(app: &Shared, name: &str, kind: &'static str, body: Vec<u8>, start: Instant) -> Response {
    let safe = |c: char| if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') { c } else { '_' };
    let name: String = name.chars().map(safe).collect();
    let mut response = ([(CONTENT_TYPE, kind)], body).into_response();
    let h = response.headers_mut();
    h.insert(CONTENT_DISPOSITION, header(format!("attachment; filename=\"{name}\"")));
    h.insert(headers::INSTANCE, header(&app.instance));
    h.insert(headers::SERVER_US, header(start.elapsed().as_micros()));
    response
}

async fn table_list(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(project): Named<String>,
) -> ApiResult<Response> {
    principal.require_project(&project, ProjectAction::Read)?;
    let start = Instant::now();
    let list = app.store.table_list(app.store.project(&project).await?.id).await?;
    let rows = list.traces.len() + list.rollouts.len();
    Ok(timed(&app, list, rows, start))
}

#[derive(Deserialize)]
struct TraceQuery {
    /// The newest profile, when missing.
    step: Option<i64>,
    target: Option<String>,
    r#ref: Option<String>,
    /// Optional earlier/other step to compare against.
    ref_step: Option<i64>,
    /// Optional other run (in the same project) to compare against.
    ref_run: Option<String>,
    rank: Option<String>,
}

impl TraceQuery {
    fn pick(value: &Option<String>, or: Pick) -> ApiResult<Pick> {
        Ok(value.as_deref().map(Pick::parse).transpose()?.unwrap_or(or))
    }
}

async fn traces(State(app): State<Shared>, Auth(principal): Auth, Named(path): RunPath) -> ApiResult<Response> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let start = Instant::now();
    let (_, run) = find(&app, &path).await?;
    let all = app.store.traces(run).await?;
    let rows = all.len();
    Ok(timed(&app, all, rows, start))
}

async fn add_trace(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Body(up): Upload<TraceUpload>,
) -> ApiResult<Json<TraceInfo>> {
    principal.require_project(&path.0, ProjectAction::Write)?;
    let (_, run) = find(&app, &path).await?;
    Ok(Json(app.store.put_trace(run, up).await?))
}

async fn trace_summary(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Params(q): Params<TraceQuery>,
) -> ApiResult<Response> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let start = Instant::now();
    let (_, run) = find(&app, &path).await?;
    let s = app.store.trace_summary(run, q.step).await?;
    let rows = s.ranks.len();
    Ok(timed(&app, s, rows, start))
}

async fn trace_flame(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Params(q): Params<TraceQuery>,
) -> ApiResult<Response> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let start = Instant::now();
    let (_, run) = find(&app, &path).await?;
    let (target, reference) = (TraceQuery::pick(&q.target, Pick::Slowest)?, TraceQuery::pick(&q.r#ref, Pick::Median)?);
    let ref_run = match q.ref_run.as_deref().filter(|s| !s.is_empty()) {
        Some(name) if name != path.1 => {
            trk_core::check_slug("ref_run", name)?;
            let id = app.store.run(&path.0, name).await?.id;
            Some((id, name.to_owned()))
        }
        _ => None,
    };
    let f = app.store.trace_flame_against(run, q.step, target, ref_run, q.ref_step, reference).await?;
    let rows = f.nodes.len();
    Ok(timed(&app, f, rows, start))
}

/// The calls of one rank as Chrome Trace Event JSON.
async fn trace_perfetto(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Params(q): Params<TraceQuery>,
) -> ApiResult<Response> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let start = Instant::now();
    let (_, run) = find(&app, &path).await?;
    let (name, step, rank) = app.store.rank_trace(run, q.step, TraceQuery::pick(&q.rank, Pick::Slowest)?).await?;
    let body = trace::perfetto(&name, step, &rank);
    Ok(download(&app, &trace::file_name(&path.1, step, rank.rank), "application/json", body, start))
}

/// `scheme://host[:port]`. It goes into a page as it is, so nothing else may.
pub fn is_origin(s: &str) -> bool {
    let host = s.strip_prefix("https://").or_else(|| s.strip_prefix("http://"));
    host.is_some_and(|h| !h.is_empty() && h.bytes().all(|b| b.is_ascii_alphanumeric() || b".-:[]".contains(&b)))
}

/// A page that fetches one rank's calls and hands them to Perfetto, all inside the browser.
async fn perfetto_page(State(app): State<Shared>) -> Response {
    let origin = &app.options.perfetto;
    let policy = format!(
        "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; \
         frame-src {origin}; base-uri 'none'; form-action 'none'"
    );
    let page = include_str!("perfetto.html").replace("{{PERFETTO}}", origin);
    let mut response = ([(CONTENT_TYPE, "text/html; charset=utf-8")], page).into_response();
    let h = response.headers_mut();
    h.insert("content-security-policy", header(policy));
    h.insert("cross-origin-opener-policy", header("unsafe-none"));
    response
}

async fn rollouts(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Params(q): Params<RolloutQuery>,
) -> ApiResult<Response> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let start = Instant::now();
    let (_, run) = find(&app, &path).await?;
    let page = app.store.rollouts(run, &q).await?;
    let rows = page.episodes.len();
    Ok(timed(&app, page, rows, start))
}

async fn add_rollouts(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Body(up): Upload<RolloutUpload>,
) -> ApiResult<Json<Value>> {
    principal.require_project(&path.0, ProjectAction::Write)?;
    let (_, run) = find(&app, &path).await?;
    Ok(Json(json!({ "step": up.step, "episodes": app.store.put_rollouts(run, up).await? })))
}

#[derive(Deserialize)]
struct EpisodeKey {
    step: i64,
    ep: i64,
}

async fn healthy_rollout(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Params(q): Params<EpisodeKey>,
) -> ApiResult<Response> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let start = Instant::now();
    let (_, run) = find(&app, &path).await?;
    let found = app.store.healthy_rollout(run, q.step, q.ep).await?;
    Ok(timed(&app, found, 1, start))
}

async fn export_rollouts(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(path): RunPath,
    Params(q): Params<RolloutQuery>,
) -> ApiResult<Response> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let start = Instant::now();
    let (_, run) = find(&app, &path).await?;
    let (step, body) = app.store.export_rollouts(run, &q).await?;
    let name = rollout::file_name(&path.1, step, &q);
    Ok(download(&app, &name, "application/vnd.apache.parquet", body, start))
}

/// Resolves and authorizes the project scope for SQL / MCP requests that may omit `project`.
async fn authorize_optional_project(
    app: &Shared,
    principal: &Principal,
    requested: Option<&str>,
) -> ApiResult<Option<String>> {
    if let Some(slug) = requested.filter(|s| !s.is_empty()) {
        principal.require_project(slug, ProjectAction::Read)?;
        return Ok(Some(slug.to_owned()));
    }
    let all = app.store.runs.list_projects().await?;
    if all.is_empty() {
        if principal.is_system_admin
            || (principal.global_role.allows(Role::Viewer) && principal.scoped_projects.is_none())
        {
            return Ok(None);
        }
        return Err(ApiError::Forbidden("no readable projects available"));
    }
    let readable: Vec<String> =
        all.into_iter().map(|(p, _)| p.slug).filter(|slug| principal.can_project(slug, ProjectAction::Read)).collect();
    match readable.as_slice() {
        [] => Err(ApiError::Forbidden("insufficient permissions (read) for any project")),
        [only] => Ok(Some(only.clone())),
        many => {
            const MAX_SHOWN: usize = 12;
            let preview = if many.len() > MAX_SHOWN {
                format!("{} (+{} more)", many[..MAX_SHOWN].join(", "), many.len() - MAX_SHOWN)
            } else {
                many.join(", ")
            };
            Err(Error::Invalid(format!("several projects are available; pass project: {preview}")).into())
        }
    }
}

/// Read-only SQL. Arrow by default, JSON for whoever asks for it.
async fn sql(
    State(app): State<Shared>,
    Auth(principal): Auth,
    request: HeaderMap,
    Body(mut q): Body<SqlRequest>,
) -> ApiResult<Response> {
    let start = Instant::now();
    let compression = query::compression(&request)?;
    if let Some(resolved) = authorize_optional_project(&app, &principal, q.project.as_deref()).await? {
        q.project = Some(resolved);
    }
    let a = app.sql.query(&q).await?;
    let accept = request.get(ACCEPT).and_then(|v| v.to_str().ok()).unwrap_or_default();
    let mut response = if accept.contains("application/json") && !accept.contains(ipc::FILE_TYPE) {
        let rows = trk_core::table::json(&a.batch);
        let columns = trk_core::table::labels(&a.batch.schema());
        let (snapshot, live, truncated) = (a.snapshot, &a.live, a.truncated);
        let body = json!({
            "columns": columns, "rows": rows, "snapshot": snapshot, "live_tables": live, "truncated": truncated,
        });
        Json(body).into_response()
    } else {
        query::arrow(ipc::write_file(&a.batch, compression, &[])?)?
    };
    let h = response.headers_mut();
    if let Some(s) = a.snapshot {
        h.insert(headers::SNAPSHOT, header(s));
    }
    if !a.live.is_empty() {
        h.insert(headers::LIVE_TABLES, header(a.live.join(",")));
    }
    if a.truncated {
        h.insert(headers::TRUNCATED, header(1));
    }
    h.insert(headers::ROWS, header(a.batch.num_rows()));
    h.insert(headers::PATH, header("sql"));
    h.insert(headers::INSTANCE, header(&app.instance));
    h.insert(headers::SERVER_US, header(start.elapsed().as_micros()));
    Ok(response)
}

// ------------------------------------------------------------------ general trace & table queries

async fn trace_query(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named((project, run, trace)): Named<(String, String, String)>,
    request: HeaderMap,
    Body(q): Body<TraceQueryRequest>,
) -> ApiResult<Response> {
    principal.require_project(&project, ProjectAction::Read)?;
    let start = Instant::now();
    let compression = query::compression(&request)?;
    let (project_id, run_id) = find(&app, &(project, run)).await?;
    let a = app.store.query_trace(project_id, run_id, &trace, &q).await?;
    let accept = request.get(ACCEPT).and_then(|v| v.to_str().ok()).unwrap_or_default();
    let mut response = if accept.contains("application/json") && !accept.contains(ipc::FILE_TYPE) {
        let rows = trk_core::table::json(&a.batch);
        let columns = trk_core::table::labels(&a.batch.schema());
        let meta: serde_json::Map<String, Value> = a.metadata.into_iter().map(|(k, v)| (k, json!(v))).collect();
        Json(json!({ "columns": columns, "rows": rows, "metadata": meta })).into_response()
    } else {
        query::arrow(ipc::write_file(&a.batch, compression, &a.metadata)?)?
    };
    let h = response.headers_mut();
    h.insert(headers::ROWS, header(a.batch.num_rows()));
    h.insert(headers::PATH, header("table"));
    h.insert(headers::INSTANCE, header(&app.instance));
    h.insert(headers::SERVER_US, header(start.elapsed().as_micros()));
    Ok(response)
}

async fn run_tables(State(app): State<Shared>, Auth(principal): Auth, Named(path): RunPath) -> ApiResult<Response> {
    principal.require_project(&path.0, ProjectAction::Read)?;
    let start = Instant::now();
    let (_, run) = find(&app, &path).await?;
    let tables = app.store.list_run_tables(run).await?;
    let rows = tables.len();
    Ok(timed(&app, tables, rows, start))
}

#[derive(Deserialize)]
struct StepParam {
    step: Option<i64>,
}

async fn add_table(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named((project, run, table)): Named<(String, String, String)>,
    Params(p): Params<StepParam>,
    headers: HeaderMap,
    mut req: Request,
) -> ApiResult<Json<RunTableInfo>> {
    principal.require_project(&project, ProjectAction::Write)?;
    let (_, run) = find(&app, &(project, run)).await?;
    let kind = content_type(&headers);
    DefaultBodyLimit::max(MAX_UPLOAD).apply(&mut req);
    let data = body(Bytes::from_request(req, &app).await, MAX_UPLOAD)?;
    let step_override = p.step;
    let decode = move |buf: &[u8]| -> ApiResult<_> {
        match kind.as_str() {
            "application/json" => {
                let up: TableUpload = parse(buf)?;
                let step = step_override.unwrap_or(up.step);
                let batch = trk_store::json_table_to_batch(&up.columns, &up.rows)?;
                Ok((step, batch))
            }
            ipc::FILE_TYPE => {
                let (batch, _) = ipc::read_file(buf)?;
                Ok((step_override.unwrap_or(0), batch))
            }
            ipc::STREAM_TYPE => {
                let parts = ipc::read_stream(buf)?;
                let batch = match &parts[..] {
                    [] => return Err(Error::invalid("the Arrow stream holds no batch").into()),
                    [one] => one.clone(),
                    many => arrow_select::concat::concat_batches(&many[0].schema(), many).map_err(Error::from)?,
                };
                Ok((step_override.unwrap_or(0), batch))
            }
            other => {
                let message = format!("expected application/json or Arrow IPC, not '{other}'");
                Err(ApiError::Request(StatusCode::UNSUPPORTED_MEDIA_TYPE, message))
            }
        }
    };
    let (step, batch) = if data.len() <= MAX_BODY {
        decode(&data)?
    } else {
        tokio::task::spawn_blocking(move || decode(&data))
            .await
            .map_err(|e| Error::Unavailable(format!("table body: {e}")))??
    };
    Ok(Json(app.store.put_custom_table(run, &table, step, batch).await?))
}

async fn table_query(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named((project, run, table)): Named<(String, String, String)>,
    request: HeaderMap,
    Body(q): Body<TableQueryRequest>,
) -> ApiResult<Response> {
    principal.require_project(&project, ProjectAction::Read)?;
    let start = Instant::now();
    let compression = query::compression(&request)?;
    let (_, run) = find(&app, &(project, run)).await?;
    let a = app.store.query_table(run, &table, &q).await?;
    let accept = request.get(ACCEPT).and_then(|v| v.to_str().ok()).unwrap_or_default();
    let mut response = if accept.contains("application/json") && !accept.contains(ipc::FILE_TYPE) {
        let rows = trk_core::table::json(&a.batch);
        let columns = trk_core::table::labels(&a.batch.schema());
        Json(json!({
            "columns": columns, "rows": rows, "step": a.step, "total": a.total, "matched": a.matched,
        }))
        .into_response()
    } else {
        let meta = vec![
            ("step".into(), a.step.to_string()),
            ("total".into(), a.total.to_string()),
            ("matched".into(), a.matched.to_string()),
        ];
        query::arrow(ipc::write_file(&a.batch, compression, &meta)?)?
    };
    let h = response.headers_mut();
    h.insert(headers::ROWS, header(a.batch.num_rows()));
    h.insert(headers::TOTAL, header(a.total));
    h.insert(headers::MATCHED, header(a.matched));
    h.insert(headers::PATH, header("table"));
    h.insert(headers::INSTANCE, header(&app.instance));
    h.insert(headers::SERVER_US, header(start.elapsed().as_micros()));
    Ok(response)
}

fn raw_file_response(content_type: &str, bytes: Bytes) -> Response {
    let ct =
        HeaderValue::from_str(content_type).unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    let mut resp = bytes.into_response();
    let h = resp.headers_mut();
    h.insert(CONTENT_TYPE, ct);
    h.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    h.insert(CONTENT_SECURITY_POLICY, HeaderValue::from_static("default-src 'none'; sandbox"));
    resp
}

async fn get_run_file(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named((project, run, name)): Named<(String, String, String)>,
) -> ApiResult<Response> {
    principal.require_project(&project, ProjectAction::Read)?;
    let (_, run) = find(&app, &(project, run)).await?;
    let bytes = app.store.read_file(run, &name).await?;
    let kind = if name.ends_with(".json") || name.ends_with(".jsonl") {
        "application/json"
    } else if name.ends_with(".log") || name.ends_with(".txt") || name.ends_with(".yaml") || name.ends_with(".yml") {
        "text/plain; charset=utf-8"
    } else {
        "application/octet-stream"
    };
    Ok(raw_file_response(kind, bytes))
}

// ------------------------------------------------------------------------ blobs, artifacts & MCP

pub(crate) fn request_base_url(headers: &HeaderMap) -> String {
    let get = |k: &str| headers.get(k).and_then(|v| v.to_str().ok());
    let scheme = match get("x-forwarded-proto").and_then(|v| v.split(',').next()).map(str::trim) {
        Some(s) if s.eq_ignore_ascii_case("https") => "https",
        _ => "http",
    };
    let valid_host = |h: &str| !h.is_empty() && h.bytes().all(|b| b.is_ascii_alphanumeric() || b".-:[]".contains(&b));
    let host = get("host").map(str::trim).filter(|h| valid_host(h)).unwrap_or("127.0.0.1:8080");
    format!("{scheme}://{host}")
}

fn upload_secret(app: &Shared) -> &str {
    &app.auth.signing_secret
}

async fn blob_presign(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(project): Named<String>,
    headers: HeaderMap,
    Body(req): Body<BlobPresignRequest>,
) -> ApiResult<Json<BlobPresignResponse>> {
    principal.require_project(&project, ProjectAction::Write)?;
    let project = app.store.runs.ensure_project("local", &project).await?;
    let base = request_base_url(&headers);
    let resp = app.store.presign_blob(&project, &req, &base, upload_secret(&app)).await?;
    Ok(Json(resp))
}

async fn blob_upload(
    State(app): State<Shared>,
    Named(token): Named<String>,
    data: Result<Bytes, BytesRejection>,
) -> ApiResult<Json<BlobUploaded>> {
    let data = body(data, trk_store::blobs::MAX_BLOB_SIZE as usize)?;
    let uploaded = app.store.upload_blob_with_token(&token, data, upload_secret(&app)).await?;
    Ok(Json(uploaded))
}

async fn blob_download(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named((project, blake3)): Named<(String, String)>,
) -> ApiResult<Response> {
    principal.require_project(&project, ProjectAction::Read)?;
    let project = app.store.project(&project).await?;
    let (rec, bytes) = app.store.get_blob(&project, &blake3).await?;
    let ct = rec.content_type.as_deref().unwrap_or("application/octet-stream");
    let mut resp = raw_file_response(ct, bytes);
    let h = resp.headers_mut();
    h.insert(ETAG, header(format!("\"{}\"", rec.blake3)));
    h.insert(CACHE_CONTROL, HeaderValue::from_static("private, max-age=31536000, immutable"));
    Ok(resp)
}

async fn list_artifacts(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(project): Named<String>,
) -> ApiResult<Response> {
    principal.require_project(&project, ProjectAction::Read)?;
    let start = Instant::now();
    let project = app.store.project(&project).await?;
    let all = app.store.list_artifacts(&project).await?;
    let rows = all.len();
    Ok(timed(&app, all, rows, start))
}

async fn create_artifact(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(project): Named<String>,
    Body(req): Body<CreateArtifact>,
) -> ApiResult<Response> {
    principal.require_project(&project, ProjectAction::Write)?;
    let project = app.store.runs.ensure_project("local", &project).await?;
    let detail = app.store.create_artifact(&project, &req).await?;
    Ok((StatusCode::CREATED, Json(detail)).into_response())
}

async fn get_artifact(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named((project, name, version_or_alias)): Named<(String, String, String)>,
) -> ApiResult<Json<trk_core::artifact::ArtifactDetail>> {
    principal.require_project(&project, ProjectAction::Read)?;
    let project = app.store.project(&project).await?;
    Ok(Json(app.store.get_artifact(&project, &name, &version_or_alias).await?))
}

async fn patch_artifact(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named((project, name, version_or_alias)): Named<(String, String, String)>,
    Body(patch): Body<PatchArtifact>,
) -> ApiResult<Json<trk_core::artifact::ArtifactDetail>> {
    principal.require_project(&project, ProjectAction::Write)?;
    let project = app.store.project(&project).await?;
    Ok(Json(app.store.patch_artifact(&project, &name, &version_or_alias, &patch).await?))
}

async fn authorize_mcp_item(
    app: &Shared,
    principal: &Principal,
    cached_default_project: &mut Option<ApiResult<Option<String>>>,
    item: &mut Value,
) -> ApiResult<()> {
    if item.get("method").and_then(Value::as_str) != Some("tools/call") {
        return Ok(());
    }
    let raw_project = item.get("params").and_then(|p| p.get("arguments")).and_then(|a| a.get("project"));
    let requested = match raw_project {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return Err(Error::invalid("'project' argument must be a string").into()),
    };
    let resolved = if let Some(slug) = requested.as_deref().filter(|s| !s.is_empty()) {
        principal.require_project(slug, ProjectAction::Read)?;
        Some(slug.to_owned())
    } else {
        if cached_default_project.is_none() {
            *cached_default_project = Some(authorize_optional_project(app, principal, None).await);
        }
        match cached_default_project.as_ref().expect("populated above") {
            Ok(opt) => opt.clone(),
            Err(ApiError::Forbidden(msg)) => return Err(ApiError::Forbidden(msg)),
            Err(ApiError::Unauthorized) => return Err(ApiError::Unauthorized),
            Err(ApiError::Store(e)) => return Err(ApiError::Store(e.clone())),
            Err(ApiError::Request(s, m)) => return Err(ApiError::Request(*s, m.clone())),
        }
    };
    if let Some(resolved) = resolved
        && requested.as_deref().is_none_or(str::is_empty)
        && let Some(params) = item.get_mut("params").and_then(Value::as_object_mut)
    {
        let args = params.entry("arguments").or_insert_with(|| json!({}));
        if args.is_null() {
            *args = json!({});
        }
        if let Some(obj) = args.as_object_mut() {
            obj.insert("project".into(), Value::String(resolved));
        }
    }
    Ok(())
}

/// JSON-RPC 2.0 MCP endpoint over HTTP.
async fn mcp(State(app): State<Shared>, Auth(principal): Auth, Body(message): Body<Value>) -> ApiResult<Response> {
    const MAX_MCP_BATCH: usize = 32;
    let bad_request = |msg: String| {
        json!({
            "jsonrpc": "2.0",
            "id": Value::Null,
            "error": { "code": -32600, "message": msg }
        })
    };
    let mut cached_default = None;
    match message {
        Value::Array(items) if items.is_empty() => {
            Ok(Json(bad_request("a batch request must not be empty".into())).into_response())
        }
        Value::Array(items) if items.len() > MAX_MCP_BATCH => {
            Ok(Json(bad_request(format!("a batch holds at most {MAX_MCP_BATCH} requests"))).into_response())
        }
        Value::Array(items) => {
            let mut replies = Vec::with_capacity(items.len());
            for mut item in items {
                // Only JSON-RPC request objects may pass to `app.mcp.handle`; reject nested arrays
                // (`[[...]]`) and primitives directly so a nested batch can never bypass per-item RBAC.
                if !item.is_object() {
                    replies.push(bad_request("a message is an object".into()));
                    continue;
                }
                let id = item.get("id").cloned();
                match authorize_mcp_item(&app, &principal, &mut cached_default, &mut item).await {
                    Ok(()) => {
                        if let Some(reply) = app.mcp.handle(item).await {
                            replies.push(reply);
                        }
                    }
                    Err(err) => {
                        if let Some(id) = id {
                            let msg = match err {
                                ApiError::Forbidden(m) => m.to_owned(),
                                ApiError::Store(e) => e.to_string(),
                                ApiError::Unauthorized => "unauthorized".into(),
                                ApiError::Request(_, m) => m,
                            };
                            replies.push(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": { "code": -32003, "message": msg }
                            }));
                        }
                    }
                }
            }
            if replies.is_empty() {
                Ok(StatusCode::ACCEPTED.into_response())
            } else {
                Ok(Json(Value::Array(replies)).into_response())
            }
        }
        mut single @ Value::Object(_) => {
            authorize_mcp_item(&app, &principal, &mut cached_default, &mut single).await?;
            Ok(match app.mcp.handle(single).await {
                Some(reply) => Json(reply).into_response(),
                None => StatusCode::ACCEPTED.into_response(),
            })
        }
        _ => Ok(Json(bad_request("a message is an object".into())).into_response()),
    }
}
