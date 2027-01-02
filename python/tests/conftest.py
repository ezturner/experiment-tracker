from __future__ import annotations

import json
import os
import socket
import subprocess
import tempfile
import threading
import time
import urllib.request
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Iterator

import pytest

import trk
import trk.wandb as trk_wandb
from trk._native import blake3_bytes
from trk._run import _LOGIN_STATE

REPO_ROOT = Path(__file__).resolve().parents[2]


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _find_trk_binary() -> Path:
    candidates = [
        REPO_ROOT / "target" / "debug" / "trk",
        REPO_ROOT / "target" / "release" / "trk",
    ]
    for path in candidates:
        if path.is_file() and os.access(path, os.X_OK):
            return path
    raise RuntimeError(
        "Could not find `trk` binary in target/debug/trk or target/release/trk. "
        "Run `cargo build -p trk-cli` first."
    )


def _wait_ready(url: str, proc: subprocess.Popen[bytes], stderr_log: Path, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rc = proc.poll()
        if rc is not None:
            tail = stderr_log.read_text(encoding="utf-8", errors="replace")[-4000:] if stderr_log.is_file() else ""
            raise RuntimeError(f"trk server exited early with code {rc}:\n{tail}")
        try:
            with urllib.request.urlopen(f"{url}/readyz", timeout=1.0) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.05)
    tail = stderr_log.read_text(encoding="utf-8", errors="replace")[-4000:] if stderr_log.is_file() else ""
    raise RuntimeError(f"trk server at {url} did not become ready within {timeout}s:\n{tail}")


@dataclass
class ServerFixture:
    url: str
    token: str | None
    data_dir: Path
    proc: subprocess.Popen[bytes]


def _start_trk_server(token: str | None = None) -> Iterator[ServerFixture]:
    binary = _find_trk_binary()
    port = _free_port()
    with tempfile.TemporaryDirectory(prefix="trk-py-test-store-") as tmp:
        data_dir = Path(tmp) / "store"
        stderr_log = Path(tmp) / "trk-server.stderr.log"
        cmd = [
            str(binary),
            "serve",
            "--mode",
            "file",
            "--data",
            str(data_dir),
            "--listen",
            f"127.0.0.1:{port}",
        ]
        if token:
            cmd.extend(["--token", token])
        with open(stderr_log, "wb") as stderr_fh:
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.DEVNULL,
                stderr=stderr_fh,
            )
        url = f"http://127.0.0.1:{port}"
        try:
            _wait_ready(url, proc, stderr_log)
            yield ServerFixture(url=url, token=token, data_dir=data_dir, proc=proc)
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)


@pytest.fixture(scope="session")
def trk_server() -> Iterator[ServerFixture]:
    yield from _start_trk_server(token=None)


@pytest.fixture(scope="session")
def trk_auth_server() -> Iterator[ServerFixture]:
    yield from _start_trk_server(token="trk-py-test-secret-token-9876543210")


@pytest.fixture(autouse=True)
def reset_global_state(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    """Isolates global wandb singleton, login state, credentials path, and env vars per test."""
    trk_wandb.finish()
    trk_wandb.uninstall()
    _LOGIN_STATE.clear()
    monkeypatch.setattr("trk._run._CREDENTIALS_PATH", tmp_path / "creds.json")
    for var in (
        "TRK_SERVER",
        "TRK_TOKEN",
        "TRK_DIR",
        "TRK_PROJECT",
        "TRK_SDK_MODE",
        "TRK_ATTEMPT_TOKEN",
        "WANDB_BASE_URL",
        "WANDB_API_KEY",
        "WANDB_MODE",
        "WANDB_PROJECT",
        "WANDB_ENTITY",
        "WANDB_NAME",
        "WANDB_RUN_ID",
        "WANDB_DIR",
        "WANDB_RUN_GROUP",
        "WANDB_TAGS",
        "WANDB_NOTES",
    ):
        monkeypatch.delenv(var, raising=False)
    yield
    trk_wandb.finish()
    trk_wandb.uninstall()
    _LOGIN_STATE.clear()


@dataclass
class MockSpecServer:
    url: str
    blobs: dict[str, bytes]
    artifacts: dict[tuple[str, str], dict[str, Any]]
    presign_calls: list[dict[str, Any]]
    put_calls: list[str]
    table_queries: list[dict[str, Any]]


@pytest.fixture()
def mock_spec_server() -> Iterator[MockSpecServer]:
    """In-memory server implementing the planned spec/api.md blob, artifact, and table contracts."""
    blobs: dict[str, bytes] = {}
    pending_tokens: dict[str, str] = {}
    artifacts: dict[tuple[str, str], dict[str, Any]] = {}
    aliases: dict[tuple[str, str, str], str] = {}
    version_counts: dict[tuple[str, str], int] = {}
    presign_calls: list[dict[str, Any]] = []
    put_calls: list[str] = []
    table_queries: list[dict[str, Any]] = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, status: int, body: Any) -> None:
            raw = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_body(self) -> bytes:
            length = int(self.headers.get("Content-Length", "0"))
            return self.rfile.read(length) if length > 0 else b""

        def do_GET(self) -> None:
            parts = [p for p in self.path.split("?")[0].split("/") if p]
            if parts == ["v1", "stats"]:
                self._send_json(200, {"mode": "mock", "store_id": "mock-store-1"})
                return
            if len(parts) == 5 and parts[0] == "v1" and parts[1] == "projects" and parts[3] == "blobs":
                digest = parts[4]
                data = blobs.get(digest)
                if data is None:
                    self._send_json(404, {"error": "NotFound", "message": "blob not found"})
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            if len(parts) == 6 and parts[0] == "v1" and parts[1] == "projects" and parts[3] == "artifacts":
                project, name, ver_or_alias = parts[2], parts[4], parts[5]
                ver = aliases.get((project, name, ver_or_alias), ver_or_alias)
                art = artifacts.get((project, f"{name}:{ver}"))
                if art is None:
                    self._send_json(404, {"error": "NotFound", "message": "artifact not found"})
                    return
                self._send_json(200, art)
                return
            self._send_json(404, {"error": "NotFound", "message": f"unknown GET {self.path}"})

        def do_POST(self) -> None:
            parts = [p for p in self.path.split("?")[0].split("/") if p]
            body = self._read_body()
            payload = json.loads(body.decode("utf-8")) if body else {}

            if len(parts) == 5 and parts[0] == "v1" and parts[1] == "projects" and parts[3:] == ["blobs", "presign"]:
                presign_calls.append(payload)
                digest = str(payload["blake3"])
                if digest in blobs:
                    self._send_json(200, {"exists": True, "blake3": digest})
                else:
                    tok = f"tok-{digest[:16]}"
                    pending_tokens[tok] = digest
                    self._send_json(200, {"exists": False, "upload_url": f"/v1/blobs/upload/{tok}"})
                return

            if len(parts) == 4 and parts[0] == "v1" and parts[1] == "projects" and parts[3] == "artifacts":
                project = parts[2]
                name = str(payload["name"])
                idx = version_counts.get((project, name), 0)
                version = f"v{idx}"
                version_counts[(project, name)] = idx + 1
                record = dict(payload)
                record["version"] = version
                artifacts[(project, f"{name}:{version}")] = record
                for alias in payload.get("aliases", ["latest"]):
                    aliases[(project, name, str(alias))] = version
                self._send_json(201, record)
                return

            if (
                len(parts) == 8
                and parts[0] == "v1"
                and parts[1] == "projects"
                and parts[3] == "runs"
                and parts[5] == "tables"
                and parts[7] == "query"
            ):
                table_queries.append({"table": parts[6], "query": payload})
                self._send_json(200, {"table": parts[6], "rows": [{"a": 1}]})
                return

            self._send_json(404, {"error": "NotFound", "message": f"unknown POST {self.path}"})

        def do_PUT(self) -> None:
            parts = [p for p in self.path.split("?")[0].split("/") if p]
            if len(parts) == 4 and parts[:3] == ["v1", "blobs", "upload"]:
                tok = parts[3]
                digest = pending_tokens.get(tok)
                if digest is None:
                    self._send_json(404, {"error": "NotFound", "message": "unknown upload token"})
                    return
                data = self._read_body()
                actual = blake3_bytes(data)
                if actual != digest:
                    self._send_json(400, {"error": "Invalid", "message": "digest mismatch"})
                    return
                blobs[digest] = data
                put_calls.append(digest)
                self._send_json(200, {"blake3": digest, "size": len(data)})
                return
            self._send_json(404, {"error": "NotFound", "message": f"unknown PUT {self.path}"})

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = httpd.server_address[1]
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield MockSpecServer(
            url=f"http://127.0.0.1:{port}",
            blobs=blobs,
            artifacts=artifacts,
            presign_calls=presign_calls,
            put_calls=put_calls,
            table_queries=table_queries,
        )
    finally:
        httpd.shutdown()
        httpd.server_close()
