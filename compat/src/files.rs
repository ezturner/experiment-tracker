//! Files the client saves with a run: its config, requirements, summary and console log.

use crate::{Adapter, Failure, Shared};
use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
};
use serde_json::{Value, json};
use trk_core::Result;

fn encode(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for b in segment.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~/".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

impl Adapter {
    /// Tells the client where to upload each file: back to this server, by the name it reached it.
    pub async fn create_files(&self, input: &Value, headers: &HeaderMap) -> Result<Value> {
        let text = |k: &str| input.get(k).and_then(Value::as_str).unwrap_or("");
        let (entity, project, run) = (text("entityName"), text("projectName"), text("runName"));
        let found = self.run(entity, project, run).await?;
        let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
        let scheme = header("x-forwarded-proto").unwrap_or("http");
        let host = header("host").unwrap_or("localhost:8080");
        let entity = if entity.is_empty() { crate::LOCAL } else { entity };
        let part = |s: &str| encode(s).replace('/', "%2F");
        let base = format!("{scheme}://{host}/files/{}/{}/{}/upload", part(entity), part(project), part(run));
        let names = input.get("files").and_then(Value::as_array).into_iter().flatten().filter_map(Value::as_str);
        let files: Vec<Value> = names
            .map(|n| json!({ "id": n, "name": n, "displayName": n, "uploadUrl": format!("{base}/{}", encode(n)) }))
            .collect();
        // Uploads carry no credentials of their own; hand back the ones this request came with.
        let auth = header(header::AUTHORIZATION.as_str()).map(|v| format!("Authorization:{v}"));
        Ok(json!({ "runID": found.name, "uploadHeaders": auth.into_iter().collect::<Vec<_>>(), "files": files }))
    }
}

pub async fn upload(
    State(app): State<Shared>,
    Path((entity, project, run, name)): Path<(String, String, String, String)>,
    body: Bytes,
) -> Result<StatusCode, Failure> {
    let run = app.run(&entity, &project, &run).await?;
    app.store.save_file(run.id, &name, body).await?;
    Ok(StatusCode::OK)
}

#[cfg(test)]
mod tests {
    #[test]
    fn upload_paths_are_escaped() {
        assert_eq!(super::encode("media/a b?#é.png"), "media/a%20b%3F%23%C3%A9.png");
    }
}
