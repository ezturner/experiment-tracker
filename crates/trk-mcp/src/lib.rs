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

use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use trk_store::StoreConfig;

pub use answer::{BRIEF, WIDE};
pub use rpc::{LEGACY, MODERN};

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
