//! A logging adapter for existing training scripts.
//!
//! Everything known about the client's protocol stays in this crate, and everything it stores goes
//! through [`trk_store::Store`]. The protocol was learned from the MIT-licensed client and from the
//! requests it sends to our own server.

mod api;
mod artifacts;
mod files;
mod graphql;
mod rows;
mod stream;
mod sweeps;
pub mod wire;

use axum::{
    Json, Router,
    body::Bytes,
    extract::DefaultBodyLimit,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{any, get, post, put},
};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use trk_core::{
    Error, GlobalAttemptId, ProjectId, ProjectRecord, Result, RunId, RunRecordV4, WriterRole, WriterSpec, check_slug,
};
use trk_store::Store;

/// Largest request body, before and after decompression.
const MAX_BODY: usize = 64 << 20;
/// The entity of everyone who has not named one.
const LOCAL: &str = "local";
/// Starts the message about a name that leads to somebody else's project or run.
const TAKEN: &str = "this name is taken: ";
/// `host_meta.client` of the runs made here.
const CLIENT: &str = "compat";

struct Adapter {
    store: Arc<Store>,
    /// Warnings already given, so a skipped value is mentioned once and not at every step.
    warned: Mutex<HashSet<(RunId, String)>>,
    /// Active primary writer labels per `(run, attempt)` in shared mode.
    primary_writers: Mutex<HashMap<(RunId, GlobalAttemptId), HashSet<String>>>,
    /// Structured events/tables already recorded for `(run, attempt, writer, seq)` (dedup across retries).
    recorded_structured: Mutex<HashSet<(RunId, GlobalAttemptId, String, i64)>>,
}

type Shared = Arc<Adapter>;

/// Requests protected by the server's existing API token policy.
pub fn is_api_path(path: &str) -> bool {
    path == "/graphql" || path.starts_with("/files/")
}

pub(crate) fn principal_from(ext: &axum::http::Extensions) -> Result<trk_core::auth::Principal> {
    ext.get::<trk_core::auth::Principal>()
        .cloned()
        .ok_or_else(|| Error::Forbidden("authentication context missing".into()))
}

pub fn router(store: Arc<Store>) -> Router {
    Router::new()
        .route("/graphql", post(api::graphql))
        .route("/files/{entity}/{project}/{run}/file_stream", post(stream::file_stream))
        .route("/files/{entity}/{project}/{run}/upload/{*name}", put(files::upload))
        .route("/files/{entity}/{project}/{run}/download/{*name}", get(files::download))
        .route(
            "/files/{entity}/{project}/artifacts/{version_id}/{*name}",
            put(artifacts::upload_artifact_file).get(artifacts::download_artifact_file),
        )
        // The client's telemetry about itself. Nothing here is the user's data, so it is dropped.
        .route("/sdk/otel/{*rest}", any(|| async { StatusCode::OK }))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(Arc::new(Adapter {
            store,
            warned: Mutex::default(),
            primary_writers: Mutex::default(),
            recorded_structured: Mutex::default(),
        }))
}

/// A request the client should see fail. It retries 429 and 5xx, except 501.
struct Failure(Error);

impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        Self(e)
    }
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.0.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let retry = matches!(status, StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE);
        tracing::warn!("compat client: {}", self.0);
        let body: Value =
            json!({ "error": self.0.code(), "message": self.0.to_string(), "retry_after_ms": retry.then_some(1000) });
        let mut response = (status, Json(body)).into_response();
        if retry {
            response.headers_mut().insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
        }
        response
    }
}

/// The client allows names that are not path segments here, such as `my project`. Those become
/// readable names with a hash. Another client may still use such a name literally, so the exact
/// names are kept with the project and the run, and [`check_name`] compares them.
fn slug(raw: &str) -> String {
    if check_slug("", raw).is_ok() && raw != "columns" {
        return raw.to_owned();
    }
    let safe = |c: char| if c.is_ascii_alphanumeric() || "._-".contains(c) { c } else { '-' };
    let readable: String = raw.chars().take(100).map(safe).collect();
    format!("{readable}-{}", &blake3::hash(raw.as_bytes()).to_hex()[..6])
}

pub(crate) fn table_slug(raw: &str) -> String {
    let s = slug(raw);
    if s == "rollouts" { "wandb-rollouts".to_owned() } else { s }
}

pub(crate) fn base_url(headers: &HeaderMap) -> String {
    let h = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    let scheme = match h("x-forwarded-proto").and_then(|v| v.split(',').next()).map(str::trim) {
        Some(s) if s.eq_ignore_ascii_case("https") => "https",
        _ => "http",
    };
    let valid_host = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b".-:[]".contains(&b));
    let host = h("host").map(str::trim).filter(|s| valid_host(s)).unwrap_or("localhost:8080");
    format!("{scheme}://{host}")
}

pub(crate) fn raw_download_response(content_type: &str, bytes: Bytes) -> Response {
    let ct =
        HeaderValue::from_str(content_type).unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    let mut resp = bytes.into_response();
    let h = resp.headers_mut();
    h.insert(header::CONTENT_TYPE, ct);
    h.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    h.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static("default-src 'none'; sandbox"));
    resp
}

fn project_slug(entity: &str, project: &str) -> String {
    match entity_or_local(entity) {
        LOCAL => slug(project),
        entity => slug(&format!("{entity}--{project}")),
    }
}

fn entity_or_local(entity: &str) -> &str {
    if entity.is_empty() { LOCAL } else { entity }
}

/// What tells two projects apart, whatever their slugs are. An entity has no slash in it.
fn full_name(entity: &str, project: &str) -> String {
    format!("{}/{project}", entity_or_local(entity))
}

/// Refuses a project or run that another name already leads to. One without a name, from the
/// native API or an earlier release, is anybody's who finds it.
fn check_name(kind: &str, slug: &str, owner: Option<&str>, name: &str) -> Result<()> {
    match owner {
        Some(owner) if owner != name => Err(Error::Conflict(format!(
            "{TAKEN}{kind} '{name}' would be stored as '{slug}', which holds '{owner}'. Use another name"
        ))),
        _ => Ok(()),
    }
}

fn infer_role(label: &str) -> WriterRole {
    let lower = label.to_ascii_lowercase();
    if lower.contains("orchestrator") {
        WriterRole::Orchestrator
    } else if lower.contains("sampler") || lower.contains("rollout") {
        WriterRole::Sampler
    } else if lower.contains("eval") {
        WriterRole::Evaluator
    } else if lower.contains("hardware") || lower.contains("system") {
        WriterRole::Hardware
    } else {
        WriterRole::Trainer
    }
}

/// Every history line has its own `seq`, so this writer must never carry anything else.
fn history_writer() -> WriterSpec {
    WriterSpec { label: wire::HISTORY_WRITER.into(), ..WriterSpec::default() }
}

fn history_writer_for(label: Option<&str>) -> WriterSpec {
    match label.filter(|s| !s.is_empty()) {
        None => history_writer(),
        Some(l) => WriterSpec { label: format!("wandb:{l}"), role: infer_role(l), ..WriterSpec::default() },
    }
}

fn system_writer() -> WriterSpec {
    WriterSpec { label: wire::SYSTEM_WRITER.into(), role: WriterRole::Hardware, ..WriterSpec::default() }
}

fn system_writer_for(label: Option<&str>) -> WriterSpec {
    match label.filter(|s| !s.is_empty()) {
        None => system_writer(),
        Some(l) => {
            WriterSpec { label: format!("wandb-system:{l}"), role: WriterRole::Hardware, ..WriterSpec::default() }
        }
    }
}

impl Adapter {
    /// The project a client starts in, made or named if need be.
    async fn project(&self, entity: &str, project: &str) -> Result<ProjectId> {
        let (org, slug, name) = (entity_or_local(entity), project_slug(entity, project), full_name(entity, project));
        match self.store.runs.get_project(&slug).await {
            Ok(p) if p.external_name.is_none() => self.check_unnamed(&p, org).await?,
            Ok(_) | Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
        let p = self.store.runs.claim_project(org, &slug, &name).await?;
        check_name("project", &p.slug, p.external_name.as_deref(), &name)?;
        Ok(p.id)
    }

    /// Earlier releases kept the entity but not the name of a project, so its runs may be those of
    /// another one with the same slug. Refuses unless the entity or the slug says otherwise.
    async fn check_unnamed(&self, p: &ProjectRecord, org: &str) -> Result<()> {
        let prefix = format!("{}--", p.org);
        if p.org == org || (org == LOCAL && !p.slug.starts_with(&prefix)) {
            return Ok(());
        }
        let ours = |r: &RunRecordV4| r.deleted_at.is_none() && r.host_meta.get("client") == Some(&CLIENT.into());
        if !self.store.runs.all_runs(p.id).await?.iter().any(ours) {
            return Ok(());
        }
        Err(Error::Conflict(format!(
            "{TAKEN}project '{}' has runs from before full names were kept. To go on with them, use entity '{}' and \
             project '{}'; otherwise use another project name",
            p.slug,
            p.org,
            p.slug.strip_prefix(&prefix).unwrap_or(&p.slug)
        )))
    }

    async fn run(&self, entity: &str, project: &str, run: &str) -> Result<RunRecordV4> {
        let p = self.store.project(&project_slug(entity, project)).await?;
        check_name("project", &p.slug, p.external_name.as_deref(), &full_name(entity, project))?;
        let (r, _) = self.store.runs.get_run(p.id, &slug(run)).await?;
        check_name("run", &r.name, r.external_name.as_deref(), run)?;
        Ok(r)
    }

    fn warn_once(&self, run: &RunRecordV4, message: impl Into<String>) {
        let message = message.into();
        let mut warned = self.warned.lock();
        // Forgetting is harmless; growing without bound is not.
        if warned.len() > 100_000 {
            warned.clear();
        }
        if !warned.contains(&(run.id, message.clone())) {
            tracing::warn!("compat run '{}': {message}", run.name);
            warned.insert((run.id, message));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_map_to_distinct_slugs() {
        assert_eq!(project_slug("local", "demo"), "demo");
        assert_eq!(project_slug("", "demo"), "demo");
        assert_eq!(project_slug("team", "demo"), "team--demo");
        assert_ne!(slug("my project"), slug("my-project"));
        assert_ne!(slug("my project"), slug("my?project"));
        assert!(slug("my project").starts_with("my-project-"));
        assert_ne!(slug("columns"), "columns", "that name is a route");
        for odd in ["", "..", "é/ü", "a b", &"x".repeat(500), "columns"] {
            assert!(check_slug("run", &slug(odd)).is_ok(), "{odd}");
        }
    }
}
