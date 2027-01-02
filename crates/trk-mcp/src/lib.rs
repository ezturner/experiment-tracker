//! `trk mcp`: a Model Context Protocol server on stdin and stdout, so that a research agent can
//! check a run without a browser.
//!
//! Seven tools, all of which only read. Their answers are small on purpose: an agent that watches a
//! run for days must not fill its context with rows it never asked for. Every answer names the
//! snapshot it describes, so the next question can be about exactly the same data.

mod answer;
mod rpc;
mod source;
mod tools;

use futures::StreamExt;
use serde_json::Value;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use trk_store::{Store, StoreConfig};

pub use answer::{BRIEF, WIDE};
pub use rpc::{LEGACY, MODERN};

/// In-process JSON-RPC 2.0 MCP handler over an already-open [`Store`], used by `POST /v1/mcp`.
pub struct HttpMcp {
    tools: Arc<tools::Tools>,
}

impl HttpMcp {
    pub fn from_store(store: Arc<Store>, project: Option<String>) -> Self {
        Self { tools: Arc::new(tools::Tools::new(source::Source::from_store(store), project)) }
    }

    pub fn from_store_with_sql(store: Arc<Store>, sql: Arc<dyn trk_sql::SqlEngine>, project: Option<String>) -> Self {
        Self { tools: Arc::new(tools::Tools::new(source::Source::from_store_with_sql(store, sql), project)) }
    }

    /// Evaluates one JSON-RPC 2.0 request object or batch array. Returns `None` for notifications.
    pub async fn handle(&self, message: Value) -> Option<Value> {
        match message {
            Value::Array(all) if all.is_empty() => Some(rpc::bad_request("a batch request must not be empty")),
            Value::Array(all) if all.len() > rpc::MAX_BATCH => {
                Some(rpc::bad_request(&format!("a batch holds at most {} requests", rpc::MAX_BATCH)))
            }
            Value::Array(all) => {
                let answers: Vec<Option<Value>> =
                    futures::stream::iter(all).map(|m| rpc::answer(self.tools.clone(), m)).buffered(8).collect().await;
                let answers: Vec<Value> = answers.into_iter().flatten().collect();
                (!answers.is_empty()).then_some(answers.into())
            }
            single => rpc::answer(self.tools.clone(), single).await,
        }
    }
}

/// Answers requests from `input` until it ends. `project` stands in where a call names none.
///
/// The store is opened for reading only, so a server may be writing to it meanwhile.
pub async fn serve(
    store: StoreConfig,
    project: Option<String>,
    input: impl AsyncRead + Unpin,
    output: impl AsyncWrite + Unpin + Send + 'static,
) -> std::io::Result<()> {
    serve_with_sql(store, trk_sql::SqlConfig::default(), project, input, output).await
}

/// Like [`serve`], configuring the [`trk_sql::SqlEngine`] backend.
pub async fn serve_with_sql(
    store: StoreConfig,
    sql: trk_sql::SqlConfig,
    project: Option<String>,
    input: impl AsyncRead + Unpin,
    output: impl AsyncWrite + Unpin + Send + 'static,
) -> std::io::Result<()> {
    let tools = Arc::new(tools::Tools::new(source::Source::new(store).with_sql(sql), project));
    // The first question need not wait for the store, and a client gets its greeting at once.
    let early = tools.clone();
    let warm = tokio::spawn(async move {
        if let Err(e) = early.open().await {
            tracing::error!("cannot open the store yet: {e}");
        }
    });
    let done = rpc::serve(tools, input, output).await;
    warm.abort();
    done
}
