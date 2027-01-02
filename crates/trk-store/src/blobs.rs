//! Content-addressed blobs, artifacts facade, and run file / console-log helpers.

use crate::{blocking, io_err, now_ms, store::Mode, store::Store};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64URL};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use trk_core::{
    Error, ProjectRecord, Result, RunId,
    artifact::{
        ArtifactDetail, ArtifactSummary, ArtifactVersionId, BlobPresignRequest, BlobPresignResponse, BlobRecord,
        BlobUploaded, CreateArtifact, PatchArtifact, check_blake3, check_content_type, check_rel_path,
    },
};

/// Maximum single content-addressed blob size (256 MiB).
pub const MAX_BLOB_SIZE: u64 = 256 << 20;
/// Signed local upload token lifetime (15 minutes).
const UPLOAD_TOKEN_TTL_MS: i64 = 15 * 60 * 1000;
/// Pending ref pin duration (1 hour) so GC does not reclaim freshly presigned/uploaded blobs.
const PENDING_REF_TTL_MS: i64 = 60 * 60 * 1000;

#[derive(Serialize, Deserialize)]
struct UploadToken {
    org: String,
    project: i64,
    blake3: String,
    size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    content_type: Option<String>,
    exp_ms: i64,
}

pub(crate) fn blob_path(org: &str, blake3: &str) -> String {
    format!("blobs/{org}/{}/{blake3}", &blake3[..2])
}

fn token_key(store_id: &str, secret: &str) -> [u8; 32] {
    let material = format!("{store_id}:{secret}");
    blake3::derive_key("trk-blob-upload-token-v1", material.as_bytes())
}

fn sign_token(payload: &UploadToken, store_id: &str, secret: &str) -> Result<String> {
    let json = serde_json::to_vec(payload).map_err(|e| Error::Invalid(format!("upload token: {e}")))?;
    let encoded = B64URL.encode(json);
    let mac = blake3::keyed_hash(&token_key(store_id, secret), encoded.as_bytes());
    Ok(format!("{encoded}.{}", &mac.to_hex()[..32]))
}

fn verify_token(token: &str, store_id: &str, secret: &str) -> Result<UploadToken> {
    let (encoded, sig) = token.split_once('.').ok_or_else(|| Error::Forbidden("invalid upload token".into()))?;
    let expected = blake3::keyed_hash(&token_key(store_id, secret), encoded.as_bytes());
    let expected_hex = &expected.to_hex()[..32];
    // Constant-time comparison via blake3 hash equality.
    if blake3::hash(sig.as_bytes()) != blake3::hash(expected_hex.as_bytes()) {
        return Err(Error::Forbidden("invalid upload token".into()));
    }
    let bytes = B64URL.decode(encoded).map_err(|_| Error::Forbidden("invalid upload token".into()))?;
    let payload: UploadToken =
        serde_json::from_slice(&bytes).map_err(|_| Error::Forbidden("invalid upload token".into()))?;
    if now_ms() > payload.exp_ms {
        return Err(Error::Forbidden("upload token has expired".into()));
    }
    Ok(payload)
}

impl Store {
    fn check_writable(&self) -> Result<()> {
        if self.is_read_only() { Err(Error::Unsupported("the store is open read-only".into())) } else { Ok(()) }
    }

    /// Checks whether a content-addressed blob already exists in `project`'s org.
    /// If it exists, atomically pins `pending_refs`; otherwise mints a signed upload URL.
    pub async fn presign_blob(
        &self,
        project: &ProjectRecord,
        req: &BlobPresignRequest,
        base_url: &str,
        secret: &str,
    ) -> Result<BlobPresignResponse> {
        self.check_writable()?;
        let blake3 = check_blake3(&req.blake3)?;
        if let Some(ct) = &req.content_type {
            check_content_type(ct)?;
        }
        if req.size > MAX_BLOB_SIZE {
            return Err(Error::TooLarge(format!("a blob holds at most {} MiB", MAX_BLOB_SIZE >> 20)));
        }
        let pin_until = now_ms() + PENDING_REF_TTL_MS;
        if let Some(existing) = self.runs.get_blob(&project.org, &blake3).await? {
            if existing.size != req.size {
                return Err(Error::Conflict(format!(
                    "blob {blake3} exists with size {}, not {}",
                    existing.size, req.size
                )));
            }
            self.runs.pin_blob(&project.org, &blake3, pin_until).await?;
            return Ok(BlobPresignResponse {
                exists: true,
                blake3,
                size: req.size,
                upload_url: None,
                method: None,
                token: None,
                expires_at_ms: None,
            });
        }
        // Also check storage directly in case an out-of-band upload already placed the object,
        // verifying both byte length and BLAKE3 digest before registering in the catalog.
        let path = blob_path(&project.org, &blake3);
        let io = self.engine().io().clone();
        let expected_size = req.size;
        let expected_hash = blake3.clone();
        let verified_on_disk = blocking(move || {
            let Ok(actual_size) = io.size(&path) else { return Ok(false) };
            if actual_size != expected_size {
                return Ok(false);
            }
            if actual_size == 0 {
                return Ok(blake3::hash(&[]).to_hex().as_str() == expected_hash);
            }
            let mut ranges = io.get_ranges(&path, &[0..actual_size])?;
            let data = ranges.pop().unwrap_or_default();
            Ok(blake3::hash(&data).to_hex().as_str() == expected_hash)
        })
        .await?;
        if verified_on_disk {
            self.runs
                .put_blob(&BlobRecord {
                    org: project.org.clone(),
                    blake3: blake3.clone(),
                    size: req.size,
                    content_type: req.content_type.clone(),
                    created_at: now_ms(),
                    pending_until_ms: Some(pin_until),
                })
                .await?;
            return Ok(BlobPresignResponse {
                exists: true,
                blake3,
                size: req.size,
                upload_url: None,
                method: None,
                token: None,
                expires_at_ms: None,
            });
        }

        let exp_ms = now_ms() + UPLOAD_TOKEN_TTL_MS;
        let payload = UploadToken {
            org: project.org.clone(),
            project: project.id.0,
            blake3: blake3.clone(),
            size: req.size,
            content_type: req.content_type.clone(),
            exp_ms,
        };
        let token = sign_token(&payload, &self.store_id, secret)?;
        let upload_url = format!("{}/v1/blobs/upload/{token}", base_url.trim_end_matches('/'));
        Ok(BlobPresignResponse {
            exists: false,
            blake3,
            size: req.size,
            upload_url: Some(upload_url),
            method: Some("PUT".into()),
            token: Some(token),
            expires_at_ms: Some(exp_ms),
        })
    }

    /// Validates a signed upload token, verifies size & BLAKE3 digest, and stores the blob.
    pub async fn upload_blob_with_token(&self, token: &str, body: Bytes, secret: &str) -> Result<BlobUploaded> {
        self.check_writable()?;
        let payload = verify_token(token, &self.store_id, secret)?;
        if body.len() as u64 != payload.size {
            return Err(Error::Invalid(format!(
                "blob size mismatch: expected {} bytes, got {}",
                payload.size,
                body.len()
            )));
        }
        let body_for_hash = body.clone();
        let actual = blocking(move || Ok(blake3::hash(&body_for_hash).to_hex().to_string())).await?;
        if actual != payload.blake3 {
            return Err(Error::Invalid(format!("blob blake3 mismatch: expected {}, got {actual}", payload.blake3)));
        }
        let path = blob_path(&payload.org, &payload.blake3);
        let io = self.engine().io().clone();
        let data = body.clone();
        blocking(move || {
            io.put(&path, &data)?;
            io.sync(&[&path])
        })
        .await?;
        let now = now_ms();
        self.runs
            .put_blob(&BlobRecord {
                org: payload.org,
                blake3: payload.blake3.clone(),
                size: payload.size,
                content_type: payload.content_type,
                created_at: now,
                pending_until_ms: Some(now + PENDING_REF_TTL_MS),
            })
            .await?;
        Ok(BlobUploaded { blake3: payload.blake3, size: payload.size, stored: true })
    }

    /// Stores raw bytes directly as a content-addressed blob under `org`.
    pub async fn put_blob_direct(&self, org: &str, data: Bytes, content_type: Option<String>) -> Result<BlobRecord> {
        self.check_writable()?;
        let content_type = content_type.filter(|ct| check_content_type(ct).is_ok());
        let size = data.len() as u64;
        if size > MAX_BLOB_SIZE {
            return Err(Error::TooLarge(format!("a blob holds at most {} MiB", MAX_BLOB_SIZE >> 20)));
        }
        let for_hash = data.clone();
        let blake3 = blocking(move || Ok(blake3::hash(&for_hash).to_hex().to_string())).await?;
        let path = blob_path(org, &blake3);
        let io = self.engine().io().clone();
        blocking(move || {
            io.put(&path, &data)?;
            io.sync(&[&path])
        })
        .await?;
        let now = now_ms();
        self.runs
            .put_blob(&BlobRecord {
                org: org.to_owned(),
                blake3,
                size,
                content_type,
                created_at: now,
                pending_until_ms: Some(now + PENDING_REF_TTL_MS),
            })
            .await
    }

    /// Downloads a content-addressed blob from `project`'s org.
    pub async fn get_blob(&self, project: &ProjectRecord, blake3: &str) -> Result<(BlobRecord, Bytes)> {
        let blake3 = check_blake3(blake3)?;
        let Some(rec) = self.runs.get_blob(&project.org, &blake3).await? else {
            return Err(Error::NotFound(format!("blob {blake3} not found")));
        };
        if rec.size == 0 {
            return Ok((rec, Bytes::new()));
        }
        let path = blob_path(&project.org, &blake3);
        let size = rec.size;
        let io = self.engine().io().clone();
        let data = blocking(move || {
            let mut ranges = io.get_ranges(&path, &[0..size])?;
            Ok(ranges.pop().unwrap_or_default())
        })
        .await?;
        Ok((rec, data))
    }

    /// Registers an immutable artifact version (verifying referenced local blobs if committed).
    pub async fn create_artifact(&self, project: &ProjectRecord, req: &CreateArtifact) -> Result<ArtifactDetail> {
        self.check_writable()?;
        let pending = req.state.as_deref() == Some("pending");
        if !pending {
            for f in &req.files {
                if let Some(h) = &f.blake3
                    && f.uri.is_none()
                {
                    let h = check_blake3(h)?;
                    if self.runs.get_blob(&project.org, &h).await?.is_none() {
                        return Err(Error::NotFound(format!(
                            "blob {h} referenced by '{}' has not been uploaded",
                            f.path
                        )));
                    }
                }
            }
        }
        self.runs.create_artifact_version(project.id, req).await
    }

    pub async fn get_artifact(
        &self,
        project: &ProjectRecord,
        name: &str,
        version_or_alias: &str,
    ) -> Result<ArtifactDetail> {
        self.runs.get_artifact(project.id, name, version_or_alias).await
    }

    pub async fn get_artifact_by_version_id(&self, id: ArtifactVersionId) -> Result<ArtifactDetail> {
        self.runs.get_artifact_by_version_id(id).await
    }

    pub async fn list_artifacts(&self, project: &ProjectRecord) -> Result<Vec<ArtifactSummary>> {
        self.runs.list_artifacts(project.id).await
    }

    pub async fn patch_artifact(
        &self,
        project: &ProjectRecord,
        name: &str,
        version_or_alias: &str,
        patch: &PatchArtifact,
    ) -> Result<ArtifactDetail> {
        self.check_writable()?;
        self.runs.patch_artifact(project.id, name, version_or_alias, patch).await
    }

    pub async fn patch_artifact_by_id(&self, id: ArtifactVersionId, patch: &PatchArtifact) -> Result<ArtifactDetail> {
        self.check_writable()?;
        self.runs.patch_artifact_by_id(id, patch).await
    }

    /// Reads an uploaded run file (such as `config.yaml` or `output.log`).
    pub async fn read_file(&self, run: RunId, name: &str) -> Result<Bytes> {
        check_rel_path("file name", name)?;
        self.runs.get_run_by_id(run).await?;
        if self.mode == Mode::Cluster {
            let (io, path, name) = (self.engine().io().clone(), format!("files/{run}/{name}"), name.to_owned());
            return blocking(move || {
                let size = io.size(&path).map_err(|_| Error::NotFound(format!("file '{name}' not found")))?;
                if size == 0 {
                    return Ok(Bytes::new());
                }
                let mut chunks = io.get_ranges(&path, &[0..size])?;
                Ok(chunks.pop().unwrap_or_default())
            })
            .await;
        }
        let path = self.data.join("files").join(run.to_string()).join(name);
        let name = name.to_owned();
        blocking(move || match std::fs::read(&path) {
            Ok(bytes) => Ok(Bytes::from(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                Err(Error::NotFound(format!("file '{name}' not found")))
            }
            Err(e) => Err(io_err("read run file")(e)),
        })
        .await
    }

    /// Appends or merges live console output lines into `files/{run}/output.log` idempotently by
    /// 0-based line `offset`. Overlapping retries overwrite the same line indices without duplicating.
    /// Returns the total number of lines now stored.
    pub async fn append_log_lines(&self, run: RunId, offset: i64, lines: &[String]) -> Result<i64> {
        const MAX_LOG_LINES: usize = 1_000_000;
        const MAX_CHUNK_LINES: usize = 100_000;
        const MAX_OFFSET_GAP: usize = 65_536;
        self.check_writable()?;
        if !(0..=MAX_LOG_LINES as i64).contains(&offset) {
            return Err(Error::invalid("log line offset must be between 0 and 1,000,000"));
        }
        if lines.len() > MAX_CHUNK_LINES {
            return Err(Error::TooLarge("a log chunk holds at most 100,000 lines".into()));
        }
        let base = offset as usize;
        if base.saturating_add(lines.len()) > MAX_LOG_LINES {
            return Err(Error::TooLarge("console log holds at most 1,000,000 lines".into()));
        }
        self.runs.get_run_by_id(run).await?;
        self.runs.claim(run).await?;
        let guard = self.log_lock(run);
        let _held = guard.lock().await;

        let existing = match self.read_file(run, "output.log").await {
            Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
            Err(Error::NotFound(_)) => String::new(),
            Err(e) => return Err(e),
        };
        let mut stored: Vec<String> =
            if existing.is_empty() { vec![] } else { existing.split('\n').map(str::to_owned).collect() };
        // Strip trailing empty element caused by final newline.
        if stored.last().is_some_and(String::is_empty) {
            stored.pop();
        }
        if base > stored.len() + MAX_OFFSET_GAP {
            return Err(Error::invalid("log line offset jumps too far ahead of stored log"));
        }
        for (i, raw) in lines.iter().enumerate() {
            let single = raw.trim_end_matches(['\r', '\n']);
            let single = if single.contains(['\r', '\n']) {
                std::borrow::Cow::Owned(single.replace(['\r', '\n'], " "))
            } else {
                std::borrow::Cow::Borrowed(single)
            };
            let clean = trk_core::redact::text(&single);
            let idx = base + i;
            if idx < stored.len() {
                stored[idx] = clean;
            } else {
                if idx > stored.len() {
                    stored.resize(idx, String::new());
                }
                stored.push(clean);
            }
        }
        let count = stored.len() as i64;
        let mut rendered = stored.join("\n");
        if !rendered.is_empty() {
            rendered.push('\n');
        }
        let bytes = Bytes::from(rendered);
        if self.mode == Mode::Cluster {
            let (io, path) = (self.engine().io().clone(), format!("files/{run}/output.log"));
            blocking(move || io.put(&path, &bytes)).await?;
            return Ok(count);
        }
        let path = self.data.join("files").join(run.to_string()).join("output.log");
        static LOG_TMP: AtomicU64 = AtomicU64::new(0);
        let tmp =
            self.data.join("files").join(format!("{}.{}.log.part", std::process::id(), LOG_TMP.fetch_add(1, Relaxed)));
        blocking(move || {
            std::fs::create_dir_all(path.parent().unwrap_or(&path))
                .and_then(|()| std::fs::write(&tmp, &bytes))
                .and_then(|()| std::fs::rename(&tmp, &path))
                .inspect_err(|_| drop(std::fs::remove_file(&tmp)))
                .map_err(io_err("write console log"))
        })
        .await?;
        Ok(count)
    }

    /// Number of lines currently stored in `files/{run}/output.log`.
    pub async fn log_line_count(&self, run: RunId) -> Result<i64> {
        match self.read_file(run, "output.log").await {
            Ok(bytes) => {
                if bytes.is_empty() {
                    return Ok(0);
                }
                let text = String::from_utf8_lossy(&bytes);
                let mut count = text.split('\n').count();
                if text.ends_with('\n') {
                    count = count.saturating_sub(1);
                }
                Ok(count as i64)
            }
            Err(Error::NotFound(_)) => Ok(0),
            Err(e) => Err(e),
        }
    }
}
