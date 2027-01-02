//! JSON-RPC 2.0, one message per line, for clients of both generations of the protocol: those that
//! open with `initialize`, and since 2026-07-28 those whose every request says which version it
//! speaks.

use crate::tools::{Fault, Tools};
use futures::{FutureExt, StreamExt};
use serde_json::{Map, Value, json};
use std::{collections::HashMap, io, panic::AssertUnwindSafe, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::mpsc,
    task::{AbortHandle, JoinSet},
};

/// Versions with a handshake, newest first.
pub const LEGACY: [&str; 4] = ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
/// The version without one.
pub const MODERN: &str = "2026-07-28";

const VERSION: &str = "io.modelcontextprotocol/protocolVersion";
const CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";
const SERVER: &str = "io.modelcontextprotocol/serverInfo";

const PARSE: i64 = -32700;
const REQUEST: i64 = -32600;
const METHOD: i64 = -32601;
const PARAMS: i64 = -32602;
const INTERNAL: i64 = -32603;
const UNSUPPORTED: i64 = -32022;
/// Understood, but not allowed for anybody. Outside the range the protocol keeps for itself.
const FORBIDDEN: i64 = 403;

/// How long calls may go on after the last request, when nobody is left to cancel them.
const LAST: Duration = Duration::from_secs(10);

/// Maximum requests in one JSON-RPC batch array.
pub(crate) const MAX_BATCH: usize = 64;

pub(crate) fn bad_request(message: &str) -> Value {
    failed(Value::Null, error(REQUEST, message))
}
/// The list of tools never changes while the server runs.
const HOUR: u64 = 3_600_000;

const INSTRUCTIONS: &str = "trk tracks training runs. All tools only read. Start with list_runs, or run_health if you \
    know the run. Answers are short by default: `more` counts what was left out and `limit` asks for it. Pass the \
    `snapshot` of an answer to ask about exactly the same data again.";

struct RpcError {
    code: i64,
    message: String,
    data: Option<Value>,
}

fn error(code: i64, message: impl Into<String>) -> RpcError {
    RpcError { code, message: message.into(), data: None }
}

fn failed(id: Value, e: RpcError) -> Value {
    let mut out = json!({ "code": e.code, "message": e.message });
    if let Some(data) = e.data {
        out["data"] = data;
    }
    json!({ "jsonrpc": "2.0", "id": id, "error": out })
}

fn identity() -> Value {
    json!({ "name": "trk", "title": "trk experiment tracker", "version": env!("CARGO_PKG_VERSION") })
}

/// Whether the request is one of the generation without a handshake.
fn is_modern(params: &Map<String, Value>) -> Result<bool, RpcError> {
    let meta = params.get("_meta");
    match meta.and_then(|m| m.get(VERSION)) {
        None => Ok(false),
        Some(v) if v == MODERN => match meta.and_then(|m| m.get(CAPABILITIES)) {
            Some(Value::Object(_)) => Ok(true),
            _ => Err(error(PARAMS, format!("_meta lacks '{CAPABILITIES}'"))),
        },
        Some(Value::String(v)) => Err(RpcError {
            data: Some(json!({ "supported": [MODERN], "requested": v })),
            ..error(UNSUPPORTED, "Unsupported protocol version")
        }),
        Some(_) => Err(error(PARAMS, format!("'{VERSION}' is not a string"))),
    }
}

async fn result(tools: &Tools, method: &str, params: &Map<String, Value>) -> Result<Value, RpcError> {
    let modern = is_modern(params)?;
    let mut out = match method {
        "initialize" => {
            let wanted = params.get("protocolVersion").and_then(Value::as_str);
            let version = LEGACY.into_iter().find(|v| Some(*v) == wanted).unwrap_or(LEGACY[0]);
            return Ok(json!({
                "protocolVersion": version,
                "capabilities": { "tools": {} },
                "serverInfo": identity(),
                "instructions": INSTRUCTIONS,
            }));
        }
        "server/discover" if modern => json!({
            "supportedVersions": [MODERN],
            "capabilities": { "tools": {} },
            "instructions": INSTRUCTIONS,
            "ttlMs": HOUR,
            "cacheScope": "public",
        }),
        "server/discover" => return Err(error(PARAMS, format!("_meta lacks '{VERSION}'"))),
        "ping" => json!({}),
        "tools/list" => {
            let mut out = json!({ "tools": crate::tools::list() });
            if modern {
                (out["ttlMs"], out["cacheScope"]) = (json!(HOUR), json!("public"));
            }
            out
        }
        "tools/call" => call(tools, params).await?,
        _ => return Err(error(METHOD, format!("method '{method}' not found"))),
    };
    if modern {
        out["resultType"] = json!("complete");
        out["_meta"] = json!({ SERVER: identity() });
    }
    Ok(out)
}

async fn call(tools: &Tools, params: &Map<String, Value>) -> Result<Value, RpcError> {
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return Err(error(PARAMS, "tools/call needs the name of a tool"));
    };
    let none = Map::new();
    let args = match params.get("arguments") {
        None | Some(Value::Null) => &none,
        Some(Value::Object(o)) => o,
        Some(_) => return Err(error(PARAMS, "arguments is not an object")),
    };
    let text = |text: String, bad: bool| json!({ "content": [{ "type": "text", "text": text }], "isError": bad });
    match tools.call(name, args).await {
        Ok(answer) => Ok(text(answer, false)),
        // What the model can put right by asking differently, it has to see.
        Err(Fault::Failed(why)) => Ok(text(why, true)),
        Err(Fault::Unknown) => Err(error(PARAMS, format!("Unknown tool: {name}"))),
        Err(Fault::Forbidden { message, hint }) => Err(RpcError {
            data: Some(json!({ "error": "Forbidden", "next_hint": hint })),
            ..error(FORBIDDEN, message)
        }),
    }
}

/// The response to one message, or none if it is a notification or somebody's response.
pub async fn answer(tools: Arc<Tools>, message: Value) -> Option<Value> {
    let Value::Object(message) = message else {
        return Some(failed(Value::Null, error(REQUEST, "a message is an object")));
    };
    let id = match message.get("id") {
        Some(id @ (Value::String(_) | Value::Number(_))) => id.clone(),
        // Without a method it is a response, and this server asks nothing.
        None if message.contains_key("method") => return None,
        None if message.contains_key("result") || message.contains_key("error") => return None,
        _ => return Some(failed(Value::Null, error(REQUEST, "id is neither a string nor a number"))),
    };
    let method = message.get("method").and_then(Value::as_str);
    let Some(method) = method.filter(|_| message.get("jsonrpc").is_some_and(|v| v == "2.0")) else {
        if message.contains_key("result") || message.contains_key("error") {
            return None;
        }
        return Some(failed(id, error(REQUEST, "not a JSON-RPC 2.0 request")));
    };
    let none = Map::new();
    let params = match message.get("params") {
        None => &none,
        Some(Value::Object(p)) => p,
        Some(_) => return Some(failed(id, error(PARAMS, "params is not an object"))),
    };
    let work = AssertUnwindSafe(result(&tools, method, params)).catch_unwind().await;
    Some(match work.unwrap_or_else(|_| Err(error(INTERNAL, "the call failed inside trk; see its log"))) {
        Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
        Err(e) => failed(id, e),
    })
}

/// Id of the request that a message cancels.
fn cancels(message: &Value) -> Option<String> {
    (message["method"] == "notifications/cancelled").then(|| message["params"]["requestId"].to_string())
}

pub async fn serve(
    tools: Arc<Tools>,
    input: impl AsyncRead + Unpin,
    mut output: impl AsyncWrite + Unpin + Send + 'static,
) -> io::Result<()> {
    let (send, mut lines) = mpsc::unbounded_channel::<Value>();
    // One task writes, so that no two answers mix.
    let writer = tokio::spawn(async move {
        while let Some(v) = lines.recv().await {
            output.write_all(format!("{v}\n").as_bytes()).await?;
            output.flush().await?;
        }
        io::Result::Ok(())
    });
    let mut calls = JoinSet::new();
    let mut running: HashMap<String, AbortHandle> = HashMap::new();
    let mut input = BufReader::new(input);
    let mut line = vec![];
    while !writer.is_finished() && input.read_until(b'\n', &mut line).await? > 0 {
        let message = match serde_json::from_slice::<Value>(&line) {
            Ok(m) => m,
            Err(_) if line.trim_ascii().is_empty() => {
                line.clear();
                continue;
            }
            Err(e) => {
                line.clear();
                let _ = send.send(failed(Value::Null, error(PARSE, format!("not JSON: {e}"))));
                continue;
            }
        };
        line.clear();
        running.retain(|_, h| !h.is_finished());
        while calls.try_join_next().is_some() {}
        if let Some(id) = cancels(&message) {
            // An aborted call sends nothing any more, as the protocol asks.
            if let Some(h) = running.remove(&id) {
                h.abort();
            }
        } else if let Value::Array(all) = message {
            // Version 2025-03-26 alone allows several messages at once.
            if all.is_empty() {
                let _ = send.send(bad_request("a batch request must not be empty"));
            } else if all.len() > MAX_BATCH {
                let _ = send.send(bad_request(&format!("a batch holds at most {MAX_BATCH} requests")));
            } else {
                let (send, tools) = (send.clone(), tools.clone());
                calls.spawn(async move {
                    let answers: Vec<Option<Value>> =
                        futures::stream::iter(all).map(|m| answer(tools.clone(), m)).buffered(8).collect().await;
                    let answers: Vec<Value> = answers.into_iter().flatten().collect();
                    if !answers.is_empty() {
                        let _ = send.send(answers.into());
                    }
                });
            }
        } else if message["method"] == "tools/call" {
            let (id, send) = (message["id"].to_string(), send.clone());
            let work = answer(tools.clone(), message);
            let handle = calls.spawn(async move {
                if let Some(v) = work.await {
                    let _ = send.send(v);
                }
            });
            running.insert(id, handle);
        } else if let Some(v) = answer(tools.clone(), message).await {
            let _ = send.send(v);
        }
    }
    // Whoever pipes questions in still gets the answers.
    let _ = tokio::time::timeout(LAST, async { while calls.join_next().await.is_some() {} }).await;
    calls.abort_all();
    while calls.join_next().await.is_some() {}
    drop(send);
    writer.await.unwrap_or(Ok(()))
}
