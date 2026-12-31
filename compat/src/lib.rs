//! A scalar logging adapter for existing training scripts.
//!
//! Everything known about the client's protocol stays in this crate, and everything it stores goes
//! through [`trk_store::Store`]. The protocol was learned from the MIT-licensed client and from the
//! requests it sends to our own server.

mod api;
mod files;
mod graphql;
mod rows;
mod stream;
pub mod wire;

use axum::{
    Json, Router,
    extract::DefaultBodyLimit,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{any, post, put},
};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::{collections::HashSet, sync::Arc};
use trk_core::{Error, ProjectId, Result, RunId, RunRecordV4, WriterRole, WriterSpec, check_slug};
use trk_store::Store;

/// Largest request body, before and after decompression.
const MAX_BODY: usize = 64 << 20;
/// The entity of everyone who has not named one.
const LOCAL: &str = "local";

struct Adapter {
    store: Arc<Store>,
    /// Warnings already given, so a skipped image is mentioned once and not at every step.
    warned: Mutex<HashSet<(RunId, String)>>,
}

type Shared = Arc<Adapter>;

/// Requests protected by the server's existing API token policy.
pub fn is_api_path(path: &str) -> bool {
    path == "/graphql" || path.starts_with("/files/")
}

pub fn router(store: Arc<Store>) -> Router {
    Router::new()
        .route("/graphql", post(api::graphql))
        .route("/files/{entity}/{project}/{run}/file_stream", post(stream::file_stream))
        .route("/files/{entity}/{project}/{run}/upload/{*name}", put(files::upload))
        // The client's telemetry about itself. Nothing here is the user's data, so it is dropped.
        .route("/sdk/otel/{*rest}", any(|| async { StatusCode::OK }))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(Arc::new(Adapter { store, warned: Mutex::default() }))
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
/// readable names with a hash, so two different ones never share a run.
fn slug(raw: &str) -> String {
    if check_slug("", raw).is_ok() && raw != "columns" {
        return raw.to_owned();
    }
    let safe = |c: char| if c.is_ascii_alphanumeric() || "._-".contains(c) { c } else { '-' };
    let readable: String = raw.chars().take(100).map(safe).collect();
    format!("{readable}-{}", &blake3::hash(raw.as_bytes()).to_hex()[..6])
}

fn project_slug(entity: &str, project: &str) -> String {
    if entity.is_empty() || entity == LOCAL { slug(project) } else { slug(&format!("{entity}--{project}")) }
}

/// Every history line has its own `seq`, so this writer must never carry anything else.
fn history_writer() -> WriterSpec {
    WriterSpec { label: wire::HISTORY_WRITER.into(), ..WriterSpec::default() }
}
fn system_writer() -> WriterSpec {
    WriterSpec { label: wire::SYSTEM_WRITER.into(), role: WriterRole::Hardware, ..WriterSpec::default() }
}

impl Adapter {
    async fn project(&self, entity: &str, project: &str) -> Result<ProjectId> {
        let org = if entity.is_empty() { LOCAL } else { entity };
        Ok(self.store.runs.ensure_project(org, &project_slug(entity, project)).await?.id)
    }

    async fn run(&self, entity: &str, project: &str, run: &str) -> Result<RunRecordV4> {
        self.store.run(&project_slug(entity, project), &slug(run)).await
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
