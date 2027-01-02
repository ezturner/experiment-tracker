from __future__ import annotations

import http.client
import json
import re
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from trk._errors import InvalidArgumentError, ServerError, TrkError
from trk._flatten import to_json_safe
from trk._native import check_slug
from trk._types import safe_logical_path

_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")


def _validate_digest(digest: str) -> str:
    if not isinstance(digest, str) or not _DIGEST_RE.fullmatch(digest):
        raise InvalidArgumentError(f"Invalid BLAKE3 digest: {digest!r}")
    return digest


class TrkHttpClient:
    """Zero-dependency HTTP client for the `trk-server` `/v1` API (`spec/api.md`).

    Gracefully degrades when optional/planned endpoints (blobs, artifacts, tables) return
    HTTP 405/501 (`Unsupported`) on servers that have not implemented them yet.
    """

    def __init__(
        self,
        server: str,
        token: str | None = None,
        timeout: float = 10.0,
    ) -> None:
        self.base = server.strip().rstrip("/")
        self.token = token.strip() if token and token.strip() else None
        self.timeout = timeout
        self._blobs_supported: bool | None = None
        self._artifacts_supported: bool | None = None
        self._tables_supported: bool | None = None

    def _headers(
        self,
        *,
        content_type: str | None = None,
        accept: str | None = None,
        extra: dict[str, str] | None = None,
    ) -> dict[str, str]:
        hdrs: dict[str, str] = {}
        if content_type:
            hdrs["Content-Type"] = content_type
        if accept:
            hdrs["Accept"] = accept
        if extra:
            hdrs.update(extra)
        return hdrs

    def _url(self, path: str) -> str:
        if path.startswith("http://") or path.startswith("https://"):
            return path
        if not path.startswith("/"):
            path = "/" + path
        return f"{self.base}{path}"

    def _request_raw(
        self,
        method: str,
        path: str,
        *,
        body: bytes | None = None,
        content_type: str | None = None,
        accept: str | None = None,
        extra_headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        url = self._url(path)
        headers = self._headers(content_type=content_type, accept=accept, extra=extra_headers)
        req = urllib.request.Request(url, data=body, headers=headers, method=method)
        # Use unredirected header so Authorization is never forwarded across cross-origin redirects.
        if self.token and "Authorization" not in headers:
            req.add_unredirected_header("Authorization", f"Bearer {self.token}")
        try:
            with urllib.request.urlopen(req, timeout=timeout if timeout is not None else self.timeout) as resp:
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                return resp.status, resp_headers, resp.read()
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            code = exc.reason or f"HTTP {exc.code}"
            msg = raw.decode("utf-8", errors="replace")
            try:
                parsed = json.loads(msg)
                if isinstance(parsed, dict):
                    code = str(parsed.get("error", code))
                    msg = str(parsed.get("message", msg))
            except Exception:
                pass
            err = ServerError(f"server returned HTTP {exc.code} ({code}): {msg}")
            err.status = exc.code  # type: ignore[attr-defined]
            err.code = code  # type: ignore[attr-defined]
            err.server_message = msg  # type: ignore[attr-defined]
            raise err from exc
        except urllib.error.URLError as exc:
            raise TrkError(f"HTTP transport error for {method} {url}: {exc.reason}") from exc
        except (TimeoutError, http.client.HTTPException, OSError) as exc:
            raise TrkError(f"HTTP request failed for {method} {url}: {exc}") from exc

    def request_json(
        self,
        method: str,
        path: str,
        payload: Any = None,
        *,
        extra_headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> Any:
        body: bytes | None = None
        ct: str | None = None
        if payload is not None:
            body = json.dumps(to_json_safe(payload), allow_nan=False).encode("utf-8")
            ct = "application/json"
        _, _, raw = self._request_raw(
            method,
            path,
            body=body,
            content_type=ct,
            accept="application/json",
            extra_headers=extra_headers,
            timeout=timeout,
        )
        if not raw:
            return None
        return json.loads(raw.decode("utf-8"))

    @staticmethod
    def _is_endpoint_unsupported(exc: ServerError) -> bool:
        """True only when the server explicitly signals an unimplemented endpoint (405/501/Unsupported)."""
        status = getattr(exc, "status", 0)
        code = str(getattr(exc, "code", "")).lower()
        return status in (405, 501) or code == "unsupported"

    @staticmethod
    def _is_not_found(exc: ServerError) -> bool:
        return getattr(exc, "status", 0) == 404

    # ------------------------------------------------------------------ core /v1 endpoints

    def stats(self, *, timeout: float | None = None) -> dict[str, Any]:
        return self.request_json("GET", "/v1/stats", timeout=timeout)

    def readyz(self) -> bool:
        try:
            status, _, _ = self._request_raw("GET", "/readyz")
            return 200 <= status < 300
        except Exception:
            return False

    def list_projects(self) -> dict[str, Any]:
        return self.request_json("GET", "/v1/projects")

    def create_run(
        self,
        project: str,
        name: str,
        *,
        display_name: str | None = None,
        group: str | None = None,
        tags: list[str] | None = None,
        notes: str | None = None,
        config: dict[str, Any] | None = None,
        git_sha: str | None = None,
        git_dirty: bool = False,
        command: str | None = None,
        host_meta: dict[str, Any] | None = None,
        history_parent: dict[str, Any] | None = None,
        checkpoint_inputs: list[dict[str, Any]] | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", name)
        body: dict[str, Any] = {"name": name}
        if display_name is not None:
            body["display_name"] = display_name
        if group is not None:
            body["group"] = group
        if tags:
            body["tags"] = list(tags)
        if notes is not None:
            body["notes"] = notes
        if config is not None:
            body["config"] = config
        if git_sha is not None:
            body["git_sha"] = git_sha
        if git_dirty:
            body["git_dirty"] = True
        if command is not None:
            body["command"] = command
        if host_meta:
            body["host_meta"] = host_meta
        if history_parent is not None:
            body["history_parent"] = history_parent
        if checkpoint_inputs:
            body["checkpoint_inputs"] = checkpoint_inputs
        return self.request_json("POST", f"/v1/projects/{project}/runs", body, timeout=timeout)

    def get_run(
        self,
        project: str,
        run: str,
        *,
        snapshot: int | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        q = f"?snapshot={int(snapshot)}" if snapshot is not None else ""
        return self.request_json("GET", f"/v1/projects/{project}/runs/{run}{q}", timeout=timeout)

    def patch_run(
        self,
        project: str,
        run: str,
        *,
        state: str | None = None,
        display_name: str | None = None,
        group: str | None = None,
        tags: list[str] | None = None,
        notes: str | None = None,
        config: dict[str, Any] | None = None,
        summary: dict[str, Any] | None = None,
        if_match: int | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        body: dict[str, Any] = {}
        if state is not None:
            body["state"] = state
        if display_name is not None:
            body["display_name"] = display_name
        if group is not None:
            body["group"] = group
        if tags is not None:
            body["tags"] = list(tags)
        if notes is not None:
            body["notes"] = notes
        if config is not None:
            body["config"] = config
        if summary is not None:
            body["summary"] = summary
        extra = {"If-Match": str(if_match)} if if_match is not None else None
        return self.request_json(
            "PATCH",
            f"/v1/projects/{project}/runs/{run}",
            body,
            extra_headers=extra,
            timeout=timeout,
        )

    def delete_run(self, project: str, run: str, *, force_detach: bool = False) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        q = "?force=detach" if force_detach else ""
        return self.request_json("DELETE", f"/v1/projects/{project}/runs/{run}{q}")

    def intern_metrics(
        self,
        project: str,
        metrics: list[dict[str, Any]],
        *,
        timeout: float | None = None,
    ) -> list[int]:
        check_slug("project", project)
        resp = self.request_json("POST", f"/v1/projects/{project}/metrics:intern", {"metrics": metrics}, timeout=timeout)
        return list(resp.get("ids", []))

    def create_attempt(
        self,
        project: str,
        run: str,
        *,
        client_attempt_token: str | None = None,
        resume_step: int | None = None,
        started_at: int | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        body: dict[str, Any] = {}
        if client_attempt_token is not None:
            body["client_attempt_token"] = client_attempt_token
        if resume_step is not None:
            body["resume_step"] = resume_step
        if started_at is not None:
            body["started_at"] = started_at
        return self.request_json("POST", f"/v1/projects/{project}/runs/{run}/attempts", body, timeout=timeout)

    def create_writer(
        self,
        project: str,
        run: str,
        attempt_id: int,
        *,
        label: str,
        role: str = "trainer",
        rank: int | None = None,
        local_rank: int | None = None,
        node: str | None = None,
        gpu: int | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        body: dict[str, Any] = {"label": label, "role": role}
        if rank is not None:
            body["rank"] = rank
        if local_rank is not None:
            body["local_rank"] = local_rank
        if node is not None:
            body["node"] = node
        if gpu is not None:
            body["gpu"] = gpu
        return self.request_json(
            "POST",
            f"/v1/projects/{project}/runs/{run}/attempts/{int(attempt_id)}/writers",
            body,
            timeout=timeout,
        )

    def register_schema(
        self,
        project: str,
        run: str,
        spec: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        return self.request_json("POST", f"/v1/projects/{project}/runs/{run}/schemas", spec, timeout=timeout)

    def append_json_batch(
        self,
        project: str,
        run: str,
        batch: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        return self.request_json("POST", f"/v1/projects/{project}/runs/{run}/batches", batch, timeout=timeout)

    def add_event(
        self,
        project: str,
        run: str,
        kind: str,
        detail: dict[str, Any],
        *,
        step: int | None = None,
        time_ms: int | None = None,
        attempt: int | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        body: dict[str, Any] = {"kind": kind, "detail": detail}
        if step is not None:
            body["step"] = step
        if time_ms is not None:
            body["time_ms"] = time_ms
        if attempt is not None:
            body["attempt"] = attempt
        return self.request_json("POST", f"/v1/projects/{project}/runs/{run}/events", body, timeout=timeout)

    def list_events(self, project: str, run: str) -> list[dict[str, Any]]:
        check_slug("project", project)
        check_slug("run", run)
        return self.request_json("GET", f"/v1/projects/{project}/runs/{run}/events")

    def heartbeat(self, project: str, run: str, writer: int, step_finalized: int | None = None) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        body: dict[str, Any] = {"writer": writer}
        if step_finalized is not None:
            body["step_finalized"] = step_finalized
        return self.request_json("POST", f"/v1/projects/{project}/runs/{run}/heartbeat", body)

    def seal(self, project: str, run: str) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        return self.request_json("POST", f"/v1/projects/{project}/runs/{run}/seal", {})

    def health(self, project: str, run: str, *, snapshot: int | None = None) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        q = f"?snapshot={int(snapshot)}" if snapshot is not None else ""
        return self.request_json("GET", f"/v1/projects/{project}/runs/{run}/health{q}")

    def query(
        self,
        project: str,
        run: str,
        request: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> tuple[dict[str, str], bytes]:
        """Executes `POST /v1/projects/{project}/runs/{run}/query`, returning `(headers, arrow_ipc_bytes)`."""
        check_slug("project", project)
        check_slug("run", run)
        body = json.dumps(to_json_safe(request), allow_nan=False).encode("utf-8")
        _, hdrs, raw = self._request_raw(
            "POST",
            f"/v1/projects/{project}/runs/{run}/query",
            body=body,
            content_type="application/json",
            timeout=timeout,
        )
        return hdrs, raw

    def query_sql(
        self,
        sql: str,
        *,
        project: str | None = None,
        run: str | None = None,
        snapshot: int | None = None,
    ) -> dict[str, Any]:
        if project is not None:
            check_slug("project", project)
        if run is not None:
            check_slug("run", run)
        body: dict[str, Any] = {"sql": sql}
        if project is not None:
            body["project"] = project
        if run is not None:
            body["run"] = run
        if snapshot is not None:
            body["snapshot"] = snapshot
        return self.request_json("POST", "/v1/query/sql", body)

    def query_sql_arrow(
        self,
        sql: str,
        *,
        project: str | None = None,
        run: str | None = None,
        snapshot: int | None = None,
        timeout: float | None = None,
    ) -> bytes:
        if project is not None:
            check_slug("project", project)
        if run is not None:
            check_slug("run", run)
        body: dict[str, Any] = {"sql": sql}
        if project is not None:
            body["project"] = project
        if run is not None:
            body["run"] = run
        if snapshot is not None:
            body["snapshot"] = snapshot
        raw_body = json.dumps(to_json_safe(body), allow_nan=False).encode("utf-8")
        _, _, raw = self._request_raw(
            "POST",
            "/v1/query/sql",
            body=raw_body,
            content_type="application/json",
            accept="application/vnd.apache.arrow.file",
            timeout=timeout,
        )
        return raw

    def query_run(
        self,
        project: str,
        run: str,
        query: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> bytes:
        check_slug("project", project)
        check_slug("run", run)
        raw_body = json.dumps(to_json_safe(query), allow_nan=False).encode("utf-8")
        _, _, raw = self._request_raw(
            "POST",
            f"/v1/projects/{project}/runs/{run}/query",
            body=raw_body,
            content_type="application/json",
            accept="application/vnd.apache.arrow.file",
            timeout=timeout,
        )
        return raw

    def query_run_json(
        self,
        project: str,
        run: str,
        query: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        return self.request_json("POST", f"/v1/projects/{project}/runs/{run}/query", query, timeout=timeout)

    def runs_columns_arrow(
        self,
        project: str,
        *,
        limit: int | None = None,
        timeout: float | None = None,
    ) -> bytes:
        check_slug("project", project)
        q = f"?limit={int(limit)}" if limit is not None else ""
        _, _, raw = self._request_raw(
            "GET",
            f"/v1/projects/{project}/runs/columns{q}",
            accept="application/vnd.apache.arrow.file",
            timeout=timeout,
        )
        return raw

    def stop_run(
        self,
        project: str,
        run: str,
        *,
        reason: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        payload = {"reason": reason} if reason is not None else {}
        return self.request_json("POST", f"/v1/projects/{project}/runs/{run}/stop", payload, timeout=timeout)

    def get_logs(
        self,
        project: str,
        run: str,
        *,
        attempt: int | None = None,
        writer: str | None = None,
        stream: str | None = None,
        after_seq: int | None = None,
        tail: int | None = None,
        q: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        check_slug("project", project)
        check_slug("run", run)
        params: dict[str, str] = {}
        if attempt is not None:
            params["attempt"] = str(int(attempt))
        if writer is not None:
            params["writer"] = writer
        if stream is not None:
            params["stream"] = stream
        if after_seq is not None:
            params["after_seq"] = str(int(after_seq))
        if tail is not None:
            params["tail"] = str(int(tail))
        if q is not None:
            params["q"] = q
        qs = f"?{urllib.parse.urlencode(params)}" if params else ""
        return self.request_json("GET", f"/v1/projects/{project}/runs/{run}/logs{qs}", timeout=timeout)

    def list_artifacts(
        self,
        project: str,
        *,
        timeout: float | None = None,
    ) -> list[dict[str, Any]]:
        check_slug("project", project)
        resp = self.request_json("GET", f"/v1/projects/{project}/artifacts", timeout=timeout)
        return list(resp) if isinstance(resp, list) else list(resp.get("artifacts", []))

    def list_traces(self, project: str, run: str, *, timeout: float | None = None) -> list[dict[str, Any]]:
        check_slug("project", project)
        check_slug("run", run)
        resp = self.request_json("GET", f"/v1/projects/{project}/runs/{run}/traces", timeout=timeout)
        return list(resp) if isinstance(resp, list) else []

    def list_rollouts(
        self,
        project: str,
        run: str,
        *,
        step: int | None = None,
        timeout: float | None = None,
    ) -> list[dict[str, Any]]:
        check_slug("project", project)
        check_slug("run", run)
        qs = f"?step={int(step)}" if step is not None else ""
        resp = self.request_json("GET", f"/v1/projects/{project}/runs/{run}/rollouts{qs}", timeout=timeout)
        if isinstance(resp, list):
            return list(resp)
        if isinstance(resp, dict):
            return list(resp.get("episodes", []))
        return []

    def get_run_file(
        self,
        project: str,
        run: str,
        name: str,
        *,
        timeout: float | None = None,
    ) -> bytes:
        check_slug("project", project)
        check_slug("run", run)
        try:
            logical = safe_logical_path(name)
        except ValueError as exc:
            raise InvalidArgumentError(str(exc)) from exc
        safe = urllib.parse.quote(logical, safe="/")
        _, _, raw = self._request_raw("GET", f"/v1/projects/{project}/runs/{run}/files/{safe}", timeout=timeout)
        return raw

    # ------------------------------------------------------- spec/api.md blobs, artifacts & tables
    # Latches unsupported only on 405/501/Unsupported (not 404 for a missing resource).

    def presign_blob(
        self,
        project: str,
        blake3_hex: str,
        size: int,
        *,
        content_type: str = "application/octet-stream",
        timeout: float | None = None,
    ) -> dict[str, Any] | None:
        check_slug("project", project)
        _validate_digest(blake3_hex)
        if self._blobs_supported is False:
            return None
        try:
            resp = self.request_json(
                "POST",
                f"/v1/projects/{project}/blobs/presign",
                {"blake3": blake3_hex, "size": size, "content_type": content_type},
                timeout=timeout,
            )
            self._blobs_supported = True
            return resp
        except ServerError as exc:
            if self._is_endpoint_unsupported(exc):
                self._blobs_supported = False
                return None
            if self._is_not_found(exc):
                return None
            raise

    def upload_blob(
        self,
        project: str,
        data: bytes,
        *,
        blake3_hex: str,
        content_type: str = "application/octet-stream",
        timeout: float | None = None,
    ) -> dict[str, Any] | None:
        """Uploads a content-addressed blob via `/blobs/presign` + `PUT`, or returns `None` if unsupported."""
        presign = self.presign_blob(project, blake3_hex, len(data), content_type=content_type, timeout=timeout)
        if presign is None:
            return None
        if presign.get("exists"):
            return {"blake3": blake3_hex, "size": len(data), "exists": True, "uploaded": False}
        upload_url = presign.get("upload_url") or presign.get("url")
        if not upload_url:
            return {"blake3": blake3_hex, "size": len(data), "exists": False, "uploaded": False}
        target_url = self._url(upload_url)
        parsed_target = urllib.parse.urlparse(target_url)
        parsed_base = urllib.parse.urlparse(self.base)
        same_origin = (parsed_target.scheme, parsed_target.netloc) == (parsed_base.scheme, parsed_base.netloc)
        headers: dict[str, str] = {"Content-Type": content_type}
        if isinstance(presign.get("headers"), dict):
            headers.update({str(k): str(v) for k, v in presign["headers"].items()})
        req = urllib.request.Request(target_url, data=data, headers=headers, method="PUT")
        if same_origin and self.token and "Authorization" not in headers:
            req.add_unredirected_header("Authorization", f"Bearer {self.token}")
        try:
            with urllib.request.urlopen(req, timeout=timeout if timeout is not None else max(self.timeout, 60.0)) as resp:
                resp.read()
        except urllib.error.HTTPError as exc:
            if exc.code in (405, 501):
                self._blobs_supported = False
                return None
            if exc.code == 404:
                return None
            raise ServerError(f"blob PUT failed with HTTP {exc.code}: {exc.read().decode('utf-8', 'replace')}") from exc
        except (urllib.error.URLError, TimeoutError, http.client.HTTPException, OSError) as exc:
            raise TrkError(f"blob PUT transport error: {exc}") from exc
        return {"blake3": blake3_hex, "size": len(data), "exists": False, "uploaded": True}

    def download_blob(self, project: str, blake3_hex: str, *, timeout: float | None = None) -> bytes | None:
        check_slug("project", project)
        _validate_digest(blake3_hex)
        if self._blobs_supported is False:
            return None
        try:
            _, _, raw = self._request_raw("GET", f"/v1/projects/{project}/blobs/{blake3_hex}", timeout=timeout)
            self._blobs_supported = True
            return raw
        except ServerError as exc:
            if self._is_endpoint_unsupported(exc):
                self._blobs_supported = False
                return None
            if self._is_not_found(exc):
                return None
            raise

    def register_artifact(
        self,
        project: str,
        payload: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> dict[str, Any] | None:
        check_slug("project", project)
        if self._artifacts_supported is False:
            return None
        try:
            resp = self.request_json("POST", f"/v1/projects/{project}/artifacts", payload, timeout=timeout)
            self._artifacts_supported = True
            return resp
        except ServerError as exc:
            if self._is_endpoint_unsupported(exc):
                self._artifacts_supported = False
                return None
            if self._is_not_found(exc):
                return None
            raise

    def get_artifact(
        self,
        project: str,
        name: str,
        version_or_alias: str = "latest",
        *,
        timeout: float | None = None,
    ) -> dict[str, Any] | None:
        check_slug("project", project)
        if self._artifacts_supported is False:
            return None
        safe_name = urllib.parse.quote(name, safe="")
        safe_ver = urllib.parse.quote(version_or_alias, safe="")
        try:
            resp = self.request_json(
                "GET",
                f"/v1/projects/{project}/artifacts/{safe_name}/{safe_ver}",
                timeout=timeout,
            )
            self._artifacts_supported = True
            return resp
        except ServerError as exc:
            if self._is_endpoint_unsupported(exc):
                self._artifacts_supported = False
                return None
            if self._is_not_found(exc):
                return None
            raise

    def query_table(
        self,
        project: str,
        run: str,
        table: str,
        query: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> bytes | dict[str, Any] | None:
        check_slug("project", project)
        check_slug("run", run)
        if self._tables_supported is False:
            return None
        safe_table = urllib.parse.quote(table, safe="")
        try:
            body = json.dumps(to_json_safe(query), allow_nan=False).encode("utf-8")
            _, hdrs, raw = self._request_raw(
                "POST",
                f"/v1/projects/{project}/runs/{run}/tables/{safe_table}/query",
                body=body,
                content_type="application/json",
                timeout=timeout,
            )
            self._tables_supported = True
            if "json" in hdrs.get("content-type", ""):
                return json.loads(raw.decode("utf-8"))
            return raw
        except ServerError as exc:
            if self._is_endpoint_unsupported(exc):
                self._tables_supported = False
                return None
            if self._is_not_found(exc):
                return None
            raise
