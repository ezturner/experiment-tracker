//! Artifact GraphQL mutations/queries and artifact file upload/download endpoints.

use crate::{
    Adapter, Failure, LOCAL, Shared, base_url, files, full_name, graphql::Field, project_slug, raw_download_response,
    slug,
};
use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::Response,
};
use serde_json::{Value, json};
use trk_core::{
    Error, ProjectRecord, Result,
    artifact::{
        ArtifactDetail, ArtifactFile, ArtifactKind, ArtifactVersionId, CreateArtifact, PatchArtifact, check_rel_path,
        is_reserved_version_alias, manifest_digest,
    },
};

fn text<'a>(input: &'a Value, key: &str) -> Option<&'a str> {
    input.get(key).and_then(Value::as_str).filter(|s| !s.is_empty())
}

fn auth_headers(headers: &HeaderMap) -> Vec<String> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(|v| format!("Authorization:{v}"))
        .into_iter()
        .collect()
}

fn parse_artifact_id(raw: &str) -> Result<ArtifactVersionId> {
    let digits = raw.strip_prefix("artifact-").unwrap_or(raw);
    let id: i64 = digits.parse().map_err(|_| Error::Invalid(format!("invalid artifact id '{raw}'")))?;
    Ok(ArtifactVersionId(id))
}

/// Splits `"entity/project/name:alias"` or `"name:alias"` into `(name, native_version_or_alias)`.
/// `wandb` uses 0-based version labels (`:v0`, `:v1`, ...), which map to native 1-based (`v1`, `v2`, ...).
fn split_artifact_ref(raw: &str) -> (String, String) {
    let tail = raw.rsplit('/').next().unwrap_or(raw);
    match tail.rsplit_once(':') {
        Some((name, ver)) => {
            let native_ver = match ver.strip_prefix(['v', 'V']).and_then(|d| d.parse::<i32>().ok()) {
                Some(idx) if idx >= 0 => format!("v{}", idx.saturating_add(1)),
                _ => ver.to_owned(),
            };
            (name.to_owned(), native_ver)
        }
        None => (tail.to_owned(), "latest".to_owned()),
    }
}

fn artifact_json(detail: &ArtifactDetail, entity: &str, project: &str, base: &str) -> Value {
    let vid = detail.version.id.0;
    // wandb uses 0-based versionIndex (`v0`, `v1`, ...); native uses 1-based (`v1`, `v2`, ...).
    let version_index = (detail.version.version_num - 1).max(0);
    let state = detail.version.state.to_ascii_uppercase();
    let aliases: Vec<Value> = detail
        .aliases
        .iter()
        .map(
            |a| json!({ "id": format!("alias-{vid}-{a}"), "alias": a, "artifactCollectionName": detail.artifact.name }),
        )
        .collect();
    let part = |s: &str| files::encode(s).replace('/', "%2F");
    let dl_base = format!("{base}/files/{}/{}/artifacts/{vid}", part(entity), part(project));
    let manifest_url = format!("{dl_base}/wandb_manifest.json");
    let file_edges: Vec<Value> = detail
        .version
        .files
        .iter()
        .map(|f| {
            let url = format!("{dl_base}/{}", files::encode(&f.path));
            json!({
                "node": {
                    "id": format!("file-{vid}-{}", f.path),
                    "name": f.path,
                    "displayName": f.path,
                    "sizeBytes": f.size,
                    "md5": f.blake3.as_deref().unwrap_or(""),
                    "digest": f.blake3.as_deref().unwrap_or(""),
                    "url": url,
                    "directUrl": url,
                }
            })
        })
        .collect();
    let created_by = detail.producer_run_name.as_ref().map(|r| json!({ "id": r, "name": r }));
    json!({
        "id": format!("artifact-{vid}"),
        "seqIndex": version_index,
        "versionIndex": version_index,
        "digest": detail.version.digest_blake3,
        "commitHash": detail.version.digest_blake3,
        "state": state,
        "description": detail.version.description,
        "metadata": detail.version.metadata.to_string(),
        "size": detail.version.files.iter().map(|f| f.size).sum::<u64>(),
        "createdAt": detail.version.created_at.to_string(),
        "updatedAt": detail.artifact.updated_at.to_string(),
        "aliases": aliases,
        "artifactType": {
            "id": format!("atype-{}", detail.artifact.kind.as_str()),
            "name": detail.artifact.kind.as_str(),
        },
        "artifactSequence": {
            "id": format!("aseq-{}", detail.artifact.id.0),
            "name": detail.artifact.name,
            "project": {
                "id": format!("project-{}", full_name(entity, project)),
                "name": project,
                "entityName": entity,
            },
        },
        "currentManifest": {
            "id": format!("manifest-{vid}"),
            "type": "FULL",
            "file": {
                "id": format!("manifest-file-{vid}"),
                "name": "wandb_manifest.json",
                "displayName": "wandb_manifest.json",
                "url": manifest_url,
                "directUrl": manifest_url,
            }
        },
        "files": { "edges": file_edges },
        "createdBy": created_by,
    })
}

impl Adapter {
    async fn project_record(&self, entity: &str, project: &str) -> Result<ProjectRecord> {
        let _id = self.project(entity, project).await?;
        self.store.project(&project_slug(entity, project)).await
    }

    pub async fn create_artifact_type(&self, principal: &trk_core::auth::Principal, input: &Value) -> Result<Value> {
        let entity = text(input, "entityName").unwrap_or(LOCAL);
        let project = text(input, "projectName").unwrap_or("uncategorized");
        principal.require_project(&project_slug(entity, project), trk_core::auth::ProjectAction::Write)?;
        let name = text(input, "name").unwrap_or("model");
        let _ = self.project(entity, project).await?;
        Ok(json!({
            "artifactType": {
                "id": format!("atype-{name}"),
                "name": name,
                "description": text(input, "description"),
            }
        }))
    }

    pub async fn create_artifact_collection(
        &self,
        principal: &trk_core::auth::Principal,
        input: &Value,
    ) -> Result<Value> {
        let entity = text(input, "entityName").unwrap_or(LOCAL);
        let project = text(input, "projectName").unwrap_or("uncategorized");
        principal.require_project(&project_slug(entity, project), trk_core::auth::ProjectAction::Write)?;
        let name = text(input, "name").unwrap_or("artifact");
        let _ = self.project(entity, project).await?;
        Ok(json!({
            "artifactCollection": {
                "id": format!("acol-{name}"),
                "name": name,
                "description": text(input, "description"),
            }
        }))
    }

    pub async fn create_artifact(
        &self,
        principal: &trk_core::auth::Principal,
        input: &Value,
        headers: &HeaderMap,
    ) -> Result<Value> {
        let entity = text(input, "entityName").unwrap_or(LOCAL);
        let project_name = text(input, "projectName").unwrap_or("uncategorized");
        principal.require_project(&project_slug(entity, project_name), trk_core::auth::ProjectAction::Write)?;
        let project = self.project_record(entity, project_name).await?;
        let raw_name = text(input, "artifactCollectionName")
            .or_else(|| {
                input
                    .get("artifactCollectionNames")
                    .and_then(Value::as_array)
                    .and_then(|a| a.first())
                    .and_then(Value::as_str)
            })
            .or_else(|| text(input, "name"))
            .ok_or_else(|| Error::invalid("createArtifact needs artifactCollectionName"))?;
        let name = slug(raw_name);
        let kind_str = text(input, "artifactTypeName").unwrap_or("model");
        let producer_run = match text(input, "runName") {
            Some(r) => Some(self.run(entity, project_name, r).await?.name),
            None => None,
        };
        let metadata = match input.get("metadata") {
            Some(Value::String(s)) => serde_json::from_str(s).unwrap_or_else(|_| json!({})),
            Some(v @ Value::Object(_)) => v.clone(),
            _ => json!({}),
        };
        let mut aliases: Vec<String> = input
            .get("aliases")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|a| a.get("alias").and_then(Value::as_str).or_else(|| a.as_str()))
            .filter(|a| !a.is_empty())
            .map(slug)
            .filter(|a| !is_reserved_version_alias(a))
            .collect();
        let digest = text(input, "digest").filter(|d| d.len() == 64 && d.bytes().all(|b| b.is_ascii_hexdigit()));
        let req = CreateArtifact {
            name: name.clone(),
            kind: ArtifactKind::parse(kind_str),
            description: text(input, "description").map(str::to_owned),
            metadata,
            files: vec![],
            digest_blake3: digest.map(str::to_owned),
            manifest_blob: None,
            producer_run,
            producer_step: None,
            consumer_runs: vec![],
            aliases: std::mem::take(&mut aliases),
            skip_latest: false,
            state: Some("pending".into()),
        };
        let detail = self.store.create_artifact(&project, &req).await?;
        let base = base_url(headers);
        Ok(json!({ "artifact": artifact_json(&detail, entity, project_name, &base) }))
    }

    pub async fn create_artifact_manifest(
        &self,
        principal: &trk_core::auth::Principal,
        input: &Value,
        headers: &HeaderMap,
    ) -> Result<Value> {
        let entity = text(input, "entityName").unwrap_or(LOCAL);
        let project = text(input, "projectName").unwrap_or("uncategorized");
        principal.require_project(&project_slug(entity, project), trk_core::auth::ProjectAction::Write)?;
        let vid = parse_artifact_id(
            text(input, "artifactID").ok_or_else(|| Error::invalid("createArtifactManifest needs artifactID"))?,
        )?;
        let detail = self.store.get_artifact_by_version_id(vid).await?;
        let slug = self
            .store
            .runs
            .project_slug(detail.artifact.project)
            .await?
            .ok_or_else(|| Error::NotFound("artifact project not found".into()))?;
        principal.require_project(&slug, trk_core::auth::ProjectAction::Write)?;
        let name = text(input, "name").unwrap_or("wandb_manifest.json");
        let part = |s: &str| files::encode(s).replace('/', "%2F");
        let url = format!(
            "{}/files/{}/{}/artifacts/{}/{}",
            base_url(headers),
            part(entity),
            part(project),
            vid.0,
            files::encode(name)
        );
        Ok(json!({
            "artifactManifest": {
                "id": format!("manifest-{}", vid.0),
                "type": text(input, "type").unwrap_or("FULL"),
                "file": {
                    "id": format!("manifest-file-{}", vid.0),
                    "name": name,
                    "displayName": name,
                    "uploadUrl": url,
                    "directUrl": url,
                    "uploadHeaders": auth_headers(headers),
                }
            }
        }))
    }

    pub async fn create_artifact_files(
        &self,
        principal: &trk_core::auth::Principal,
        input: &Value,
        headers: &HeaderMap,
    ) -> Result<Value> {
        let base = base_url(headers);
        let auth = auth_headers(headers);
        let items = input.get("artifactFiles").and_then(Value::as_array).into_iter().flatten();
        let mut edges = vec![];
        for item in items {
            let vid = parse_artifact_id(
                text(item, "artifactID").ok_or_else(|| Error::invalid("artifactFile needs artifactID"))?,
            )?;
            let detail = self.store.get_artifact_by_version_id(vid).await?;
            let proj_list = self.store.runs.list_projects().await?;
            let proj = proj_list
                .into_iter()
                .find(|(p, _)| p.id == detail.artifact.project)
                .map(|(p, _)| p)
                .ok_or_else(|| Error::NotFound("artifact project not found".into()))?;
            principal.require_project(&proj.slug, trk_core::auth::ProjectAction::Write)?;
            let name = text(item, "name").ok_or_else(|| Error::invalid("artifactFile needs name"))?;
            check_rel_path("artifact file", name)?;
            let (entity, proj_name) = match proj.external_name.as_deref().and_then(|s| s.split_once('/')) {
                Some((e, p)) => (e.to_owned(), p.to_owned()),
                None => (proj.org.clone(), proj.slug.clone()),
            };
            let part = |s: &str| files::encode(s).replace('/', "%2F");
            let url = format!(
                "{base}/files/{}/{}/artifacts/{}/{}",
                part(&entity),
                part(&proj_name),
                vid.0,
                files::encode(name)
            );
            edges.push(json!({
                "node": {
                    "id": format!("afile-{}-{name}", vid.0),
                    "name": name,
                    "displayName": name,
                    "storagePath": format!("artifacts/{}/{name}", vid.0),
                    "uploadUrl": url,
                    "uploadHeaders": auth,
                }
            }));
        }
        Ok(json!({ "files": { "edges": edges } }))
    }

    pub async fn commit_artifact(
        &self,
        principal: &trk_core::auth::Principal,
        input: &Value,
        headers: &HeaderMap,
    ) -> Result<Value> {
        let vid = parse_artifact_id(
            text(input, "artifactID").ok_or_else(|| Error::invalid("commitArtifact needs artifactID"))?,
        )?;
        let before = self.store.get_artifact_by_version_id(vid).await?;
        let proj_slug = self
            .store
            .runs
            .project_slug(before.artifact.project)
            .await?
            .ok_or_else(|| Error::NotFound("artifact project not found".into()))?;
        principal.require_project(&proj_slug, trk_core::auth::ProjectAction::Write)?;
        let digest = if before.version.files.is_empty() { None } else { Some(manifest_digest(&before.version.files)) };
        let detail = self
            .store
            .patch_artifact_by_id(
                vid,
                &PatchArtifact { state: Some("committed".into()), digest_blake3: digest, ..PatchArtifact::default() },
            )
            .await?;
        let (entity, project) = self.artifact_names(&detail).await?;
        Ok(json!({ "artifact": artifact_json(&detail, &entity, &project, &base_url(headers)) }))
    }

    pub async fn use_artifact(
        &self,
        principal: &trk_core::auth::Principal,
        input: &Value,
        headers: &HeaderMap,
    ) -> Result<Value> {
        let entity = text(input, "entityName").unwrap_or(LOCAL);
        let project = text(input, "projectName").unwrap_or("uncategorized");
        principal.require_project(&project_slug(entity, project), trk_core::auth::ProjectAction::Write)?;
        let run_name = text(input, "runName").ok_or_else(|| Error::invalid("useArtifact needs runName"))?;
        let vid = parse_artifact_id(
            text(input, "artifactID").ok_or_else(|| Error::invalid("useArtifact needs artifactID"))?,
        )?;
        let before = self.store.get_artifact_by_version_id(vid).await?;
        let proj_slug = self
            .store
            .runs
            .project_slug(before.artifact.project)
            .await?
            .ok_or_else(|| Error::NotFound("artifact project not found".into()))?;
        principal.require_project(&proj_slug, trk_core::auth::ProjectAction::Write)?;
        let run = self.run(entity, project, run_name).await?;
        let detail = self
            .store
            .patch_artifact_by_id(vid, &PatchArtifact { used_by_runs: vec![run.name], ..PatchArtifact::default() })
            .await?;
        Ok(json!({ "artifact": artifact_json(&detail, entity, project, &base_url(headers)) }))
    }

    pub async fn update_aliases(
        &self,
        principal: &trk_core::auth::Principal,
        input: &Value,
        add: bool,
    ) -> Result<Value> {
        let vid = parse_artifact_id(
            text(input, "artifactID").ok_or_else(|| Error::invalid("alias mutation needs artifactID"))?,
        )?;
        let before = self.store.get_artifact_by_version_id(vid).await?;
        let proj_slug = self
            .store
            .runs
            .project_slug(before.artifact.project)
            .await?
            .ok_or_else(|| Error::NotFound("artifact project not found".into()))?;
        principal.require_project(&proj_slug, trk_core::auth::ProjectAction::Write)?;
        let aliases: Vec<String> = input
            .get("aliases")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|a| a.get("alias").and_then(Value::as_str).or_else(|| a.as_str()))
            .filter(|a| !a.is_empty())
            .map(slug)
            .filter(|a| !is_reserved_version_alias(a))
            .collect();
        let patch = if add {
            PatchArtifact { aliases_add: aliases, ..PatchArtifact::default() }
        } else {
            PatchArtifact { aliases_remove: aliases, ..PatchArtifact::default() }
        };
        let detail = self.store.patch_artifact_by_id(vid, &patch).await?;
        Ok(json!({
            "success": true,
            "aliases": detail.aliases.iter().map(|a| json!({ "alias": a })).collect::<Vec<_>>(),
        }))
    }

    pub async fn query_artifact_by_name(
        &self,
        entity: &str,
        project_name: &str,
        raw_ref: &str,
        headers: &HeaderMap,
    ) -> Result<Value> {
        let project = match self.store.project(&project_slug(entity, project_name)).await {
            Ok(p) => p,
            Err(Error::NotFound(_)) => return Ok(Value::Null),
            Err(e) => return Err(e),
        };
        let (name, voa) = split_artifact_ref(raw_ref);
        match self.store.get_artifact(&project, &slug(&name), &voa).await {
            Ok(detail) => Ok(artifact_json(&detail, entity, project_name, &base_url(headers))),
            Err(Error::NotFound(_)) => Ok(Value::Null),
            Err(e) => Err(e),
        }
    }

    pub async fn query_artifact_by_id(
        &self,
        principal: &trk_core::auth::Principal,
        f: &Field,
        headers: &HeaderMap,
    ) -> Result<Value> {
        let Some(raw) = f.text("id") else {
            return Ok(Value::Null);
        };
        let vid = parse_artifact_id(raw)?;
        match self.store.get_artifact_by_version_id(vid).await {
            Ok(detail) => {
                let slug = self
                    .store
                    .runs
                    .project_slug(detail.artifact.project)
                    .await?
                    .ok_or_else(|| Error::NotFound("artifact project not found".into()))?;
                principal.require_project(&slug, trk_core::auth::ProjectAction::Read)?;
                let (entity, project) = self.artifact_names(&detail).await?;
                Ok(artifact_json(&detail, &entity, &project, &base_url(headers)))
            }
            Err(Error::NotFound(_)) => Ok(Value::Null),
            Err(e) => Err(e),
        }
    }

    async fn artifact_names(&self, detail: &ArtifactDetail) -> Result<(String, String)> {
        let proj = self
            .store
            .runs
            .list_projects()
            .await?
            .into_iter()
            .find(|(p, _)| p.id == detail.artifact.project)
            .map(|(p, _)| p);
        Ok(match proj {
            Some(p) => match p.external_name.as_deref().and_then(|s| s.split_once('/')) {
                Some((e, name)) => (e.to_owned(), name.to_owned()),
                None => (p.org, p.slug),
            },
            None => (LOCAL.into(), "uncategorized".into()),
        })
    }
}

pub async fn upload_artifact_file(
    State(app): State<Shared>,
    extensions: axum::http::Extensions,
    Path((entity, project, version_id, name)): Path<(String, String, i64, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, Failure> {
    crate::principal_from(&extensions)?
        .require_project(&project_slug(&entity, &project), trk_core::auth::ProjectAction::Write)?;
    check_rel_path("artifact file", &name)?;
    let proj = app.project_record(&entity, &project).await?;
    let vid = ArtifactVersionId(version_id);
    let detail = app.store.get_artifact_by_version_id(vid).await?;
    if detail.artifact.project != proj.id {
        return Err(Error::NotFound("artifact not found in this project".into()).into());
    }
    if detail.version.state != "pending" {
        return Err(Error::Conflict("committed artifact version files are immutable".into()).into());
    }
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .filter(|s| trk_core::artifact::check_content_type(s).is_ok())
        .map(str::to_owned);
    let blob = app.store.put_blob_direct(&proj.org, body, ct.clone()).await?;
    let mut patch = PatchArtifact::default();
    if name == "wandb_manifest.json" {
        patch.manifest_blob = Some(blob.blake3.clone());
    } else {
        let mut files = detail.version.files.clone();
        files.retain(|f| f.path != name);
        files.push(ArtifactFile {
            path: name,
            blake3: Some(blob.blake3),
            size: blob.size,
            content_type: ct,
            uri: None,
        });
        patch.files = Some(files);
    }
    app.store.patch_artifact_by_id(vid, &patch).await?;
    Ok(StatusCode::OK)
}

pub async fn download_artifact_file(
    State(app): State<Shared>,
    extensions: axum::http::Extensions,
    Path((entity, project, version_id, name)): Path<(String, String, i64, String)>,
) -> Result<Response, Failure> {
    crate::principal_from(&extensions)?
        .require_project(&project_slug(&entity, &project), trk_core::auth::ProjectAction::Read)?;
    check_rel_path("artifact file", &name)?;
    let proj = app.store.project(&project_slug(&entity, &project)).await?;
    let vid = ArtifactVersionId(version_id);
    let detail = app.store.get_artifact_by_version_id(vid).await?;
    if detail.artifact.project != proj.id {
        return Err(Error::NotFound("artifact not found in this project".into()).into());
    }
    let blake3 = if name == "wandb_manifest.json" {
        detail.version.manifest_blob.clone().ok_or_else(|| Error::NotFound("artifact manifest not uploaded".into()))?
    } else {
        detail
            .version
            .files
            .iter()
            .find(|f| f.path == name)
            .and_then(|f| f.blake3.clone())
            .ok_or_else(|| Error::NotFound(format!("artifact file '{name}' not found")))?
    };
    let (rec, bytes) = app.store.get_blob(&proj, &blake3).await?;
    let ct = rec.content_type.as_deref().unwrap_or("application/octet-stream");
    Ok(raw_download_response(ct, bytes))
}
