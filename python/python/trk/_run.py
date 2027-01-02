from __future__ import annotations

import atexit
import contextlib
import datetime
import fnmatch
import glob as glob_mod
import gzip
import io
import json
import math
import os
import queue
import re
import shutil
import sys
import tempfile
import threading
import time
import warnings
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from trk._env import capture_python_env
from trk._errors import InvalidArgumentError, ServerError
from trk._flatten import (
    flatten_log_payload,
    generate_run_id,
    resolve_project_slug,
    to_json_safe,
)
from trk._http import TrkHttpClient
from trk._native import RunHandle, SyncStats, blake3_bytes, blake3_file, check_slug, normalize_slug, sync_spool
from trk._types import (
    AlertLevel,
    Artifact,
    ArtifactEntry,
    Config,
    Histogram,
    Image,
    Routing,
    Settings,
    Summary,
    Table,
    safe_logical_path,
    validate_digest,
)
from trk.wandb._watch import _ModelWatcher

try:
    import fcntl
except ImportError:  # pragma: no cover - non-Unix platforms
    fcntl = None  # type: ignore[assignment]

DEFAULT_SERVER = "http://127.0.0.1:8080"
_CREDENTIALS_PATH = Path.home() / ".trk" / "credentials.json"
_MAX_TIMEOUT_SECS = 86_400.0
_VERSION_RE = re.compile(r"^v(\d+)$")


@dataclass
class _MetricDefinition:
    name: str
    step_metric: str | None = None
    step_sync: bool | None = None
    hidden: bool | None = None
    summary: str | None = None
    goal: str | None = None
    unit: str | None = None


@dataclass
class _LoginState:
    server: str | None = None
    tokens_by_server: dict[str, str] | None = None

    def get_token(self, server: str) -> str | None:
        if self.tokens_by_server and server in self.tokens_by_server:
            return self.tokens_by_server[server]
        return None

    def set(self, server: str | None, token: str | None) -> None:
        if server is not None:
            self.server = server
        if token is not None and server is not None:
            if self.tokens_by_server is None:
                self.tokens_by_server = {}
            self.tokens_by_server[server] = token

    def clear(self) -> None:
        self.server = None
        self.tokens_by_server = None


_LOGIN_STATE = _LoginState()
_OPEN_RUNS_LOCK = threading.RLock()
_OPEN_RUNS: list[Run] = []
_UNCAUGHT_EXCEPTION = False
_PREV_EXCEPTHOOK = sys.excepthook


def _trk_excepthook(exc_type: Any, exc_value: Any, exc_tb: Any) -> None:
    global _UNCAUGHT_EXCEPTION
    if exc_type is not SystemExit or getattr(exc_value, "code", 0) not in (None, 0):
        _UNCAUGHT_EXCEPTION = True
    _PREV_EXCEPTHOOK(exc_type, exc_value, exc_tb)


sys.excepthook = _trk_excepthook


def _atexit_finish_runs() -> None:
    with _OPEN_RUNS_LOCK:
        runs = list(_OPEN_RUNS)
    pid = os.getpid()
    exit_code = 1 if _UNCAUGHT_EXCEPTION else 0
    for run in runs:
        if not run.is_finished:
            try:
                if run._owner_pid != pid or not run._leader:
                    run.close(timeout=2.0)
                else:
                    run.finish(exit_code=exit_code, timeout=2.0)
            except Exception:
                pass


atexit.register(_atexit_finish_runs)


def _after_fork_in_child() -> None:
    """Resets global & per-run Python locks/buffers/queues cleanly in a forked child."""
    global _OPEN_RUNS_LOCK, _OPEN_RUNS
    prev_runs = list(_OPEN_RUNS)
    _OPEN_RUNS_LOCK = threading.RLock()
    _OPEN_RUNS = []
    for run in prev_runs:
        run._reset_after_fork_in_child()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)


def _read_saved_credentials() -> dict[str, Any]:
    try:
        if _CREDENTIALS_PATH.is_file():
            raw = json.loads(_CREDENTIALS_PATH.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                return raw
    except Exception:
        pass
    return {}


def _write_saved_credentials(server: str | None, token: str | None) -> None:
    """Atomically writes server-scoped credentials to a 0600 file inside a 0700 directory."""
    try:
        existing = _read_saved_credentials()
        servers = existing.get("servers")
        if not isinstance(servers, dict):
            servers = {}
        if server:
            existing["server"] = server
            if token:
                servers[server] = token
        if servers:
            existing["servers"] = servers
        # Never persist unscoped legacy top-level tokens that could leak across servers.
        existing.pop("token", None)

        parent = _CREDENTIALS_PATH.parent
        parent.mkdir(parents=True, exist_ok=True)
        with contextlib.suppress(OSError):
            os.chmod(parent, 0o700)

        payload = json.dumps(existing, indent=2).encode("utf-8")
        tmp_file = parent / f".credentials.{os.getpid()}.{time.time_ns()}.tmp"
        fd = os.open(str(tmp_file), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.write(fd, payload)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp_file, _CREDENTIALS_PATH)
    except Exception:
        pass


def _normalize_server_url(url: str) -> str:
    return url.strip().rstrip("/")


def resolve_server_and_token(
    server: str | None = None,
    token: str | None = None,
    settings: Mapping[str, Any] | None = None,
) -> tuple[str, str | None]:
    """Resolves server URL and server-scoped bearer token from explicit args, settings, login, env, or disk."""
    saved = _read_saved_credentials()
    settings_url = settings.get("base_url") if settings else None
    settings_key = settings.get("api_key") if settings else None

    resolved_server = _normalize_server_url(
        str(
            server
            or settings_url
            or _LOGIN_STATE.server
            or os.environ.get("TRK_SERVER")
            or os.environ.get("WANDB_BASE_URL")
            or saved.get("server")
            or DEFAULT_SERVER
        )
    )

    saved_servers = saved.get("servers") if isinstance(saved.get("servers"), dict) else {}
    saved_token = saved_servers.get(resolved_server)
    if saved_token is None and saved.get("server") == resolved_server:
        saved_token = saved.get("token")

    env_server = os.environ.get("TRK_SERVER") or os.environ.get("WANDB_BASE_URL")
    env_token: str | None = None
    if env_server is None or _normalize_server_url(env_server) == resolved_server:
        env_token = os.environ.get("TRK_TOKEN") or os.environ.get("WANDB_API_KEY")

    resolved_token = (
        token
        or settings_key
        or _LOGIN_STATE.get_token(resolved_server)
        or env_token
        or saved_token
    )
    if resolved_token is not None and not str(resolved_token).strip():
        resolved_token = None
    return resolved_server, (str(resolved_token) if resolved_token is not None else None)


def login(
    anonymous: str | None = None,
    key: str | None = None,
    relogin: bool | None = None,
    host: str | None = None,
    force: bool | None = None,
    timeout: int | None = None,
    verify: bool = False,
    referrer: str | None = None,
) -> bool:
    """Configures `trk` authentication token and server URL (drop-in for `wandb.login`)."""
    _ = (anonymous, relogin, force, referrer)
    resolved_host, _ = resolve_server_and_token(server=host, token=None)
    clean_key = key.strip() if key is not None else None
    if host is not None or key is not None:
        _LOGIN_STATE.set(resolved_host, clean_key)
        _write_saved_credentials(resolved_host, clean_key)

    server, token = resolve_server_and_token(server=resolved_host, token=clean_key)
    if verify:
        client = TrkHttpClient(server, token, timeout=float(timeout or 10))
        client.stats()
    return True


def _safe_filename(name: str) -> str:
    return normalize_slug(name)


def _now_ms() -> int:
    return int(time.time() * 1000)


def _validate_timeout(value: float, name: str = "timeout") -> float:
    val = float(value)
    if not math.isfinite(val) or val < 0.0 or val > _MAX_TIMEOUT_SECS:
        raise InvalidArgumentError(f"{name} must be finite and in [0, {_MAX_TIMEOUT_SECS}], got {value!r}")
    return val


def _parse_fork_spec(
    fork_from: tuple[str, int] | str | None,
    fork_step: int | None,
    fork_pinned_snapshot: int | None,
    history_parent: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    """Parses `fork_from`/`fork_step` (including `(parent, step)` and wandb `parent?_step=N`) or `history_parent`."""
    if history_parent is not None:
        if fork_from is not None or fork_step is not None or fork_pinned_snapshot is not None:
            raise InvalidArgumentError("Specify either `history_parent` or `fork_from`/`fork_step`, not both")
        raw_parent = history_parent.get("parent_run")
        raw_step = history_parent.get("fork_step_inclusive")
        if raw_step is None:
            raw_step = history_parent.get("fork_step")
        raw_snap = history_parent.get("pinned_snapshot")
        if not isinstance(raw_parent, str) or not raw_parent.strip():
            raise InvalidArgumentError("history_parent.parent_run must be a non-empty string")
        if raw_step is None or isinstance(raw_step, bool):
            raise InvalidArgumentError("history_parent.fork_step_inclusive must be an integer")
        parent_slug = raw_parent.strip()
        step_int = int(raw_step)
        snap_int = int(raw_snap) if raw_snap is not None else None
    elif fork_from is not None:
        parsed_step = fork_step
        if isinstance(fork_from, (tuple, list)):
            if len(fork_from) != 2:
                raise InvalidArgumentError(
                    f"fork_from tuple/list must have length 2 (parent_run, step), got {fork_from!r}"
                )
            if not isinstance(fork_from[0], str) or not fork_from[0].strip():
                raise InvalidArgumentError(f"fork_from parent must be a non-empty string, got {fork_from[0]!r}")
            if isinstance(fork_from[1], bool) or not isinstance(fork_from[1], int):
                raise InvalidArgumentError(f"fork_from step must be an integer, got {fork_from[1]!r}")
            if parsed_step is not None and int(parsed_step) != fork_from[1]:
                raise InvalidArgumentError("Conflicting step values in fork_from tuple and fork_step")
            parent_slug = fork_from[0].strip()
            parsed_step = fork_from[1]
        elif isinstance(fork_from, str):
            raw = fork_from.strip()
            if not raw:
                raise InvalidArgumentError("fork_from cannot be empty")
            if "?" in raw:
                parent_part, query_part = raw.split("?", 1)
                parent_slug = parent_part.strip()
                for kv in query_part.split("&"):
                    if "=" in kv:
                        k, v = kv.split("=", 1)
                        if k.strip() in ("_step", "step"):
                            if parsed_step is None:
                                try:
                                    parsed_step = int(v.strip())
                                except ValueError as exc:
                                    raise InvalidArgumentError(
                                        f"Invalid step in fork_from {fork_from!r}"
                                    ) from exc
            elif ":" in raw and parsed_step is None:
                parent_part, step_part = raw.rsplit(":", 1)
                parent_slug = parent_part.strip()
                try:
                    parsed_step = int(step_part.strip())
                except ValueError as exc:
                    raise InvalidArgumentError(f"Invalid step in fork_from {fork_from!r}") from exc
            else:
                parent_slug = raw
        else:
            raise InvalidArgumentError(
                f"fork_from must be (parent_run, step) or 'parent?_step=N', got {fork_from!r}"
            )
        if parsed_step is None or isinstance(parsed_step, bool):
            raise InvalidArgumentError(
                "fork_step is required when fork_from is set (or pass fork_from='parent?_step=N')"
            )
        step_int = int(parsed_step)
        snap_int = int(fork_pinned_snapshot) if fork_pinned_snapshot is not None else None
    else:
        if fork_step is not None or fork_pinned_snapshot is not None:
            raise InvalidArgumentError("fork_from is required when fork_step or fork_pinned_snapshot is set")
        return None

    check_slug("parent_run", parent_slug)
    if step_int < 0:
        raise InvalidArgumentError(f"fork_step must be non-negative, got {step_int}")
    out: dict[str, Any] = {"parent_run": parent_slug, "fork_step_inclusive": step_int}
    if snap_int is not None:
        out["pinned_snapshot"] = snap_int
    return out


@contextlib.contextmanager
def _artifact_store_lock(store_dir: Path) -> Any:
    store_dir.mkdir(parents=True, exist_ok=True)
    lock_file = store_dir / ".index.lock"
    fh = open(lock_file, "a+", encoding="utf-8")
    try:
        if fcntl is not None:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        try:
            if fcntl is not None:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        finally:
            fh.close()


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp_path.unlink()
        raise


def _atomic_copy_blob(src: Path, dst: Path, expected_digest: str) -> None:
    if dst.is_file():
        return
    dst.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".blob-", dir=str(dst.parent))
    tmp_path = Path(tmp_name)
    try:
        os.close(fd)
        shutil.copy2(src, tmp_path)
        actual, _ = blake3_file(tmp_path)
        if actual != expected_digest:
            raise ValueError(f"Blob digest mismatch for {src}: expected {expected_digest}, got {actual}")
        os.replace(tmp_path, dst)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp_path.unlink()
        raise


class Run:
    """Active `trk` experiment run backed by the native Rust `trk-client` WAL spool & uploader."""

    def __init__(
        self,
        *,
        project: str | None = None,
        name: str | None = None,
        id: str | None = None,
        entity: str | None = None,
        config: Mapping[str, Any] | Any = None,
        group: str | None = None,
        job_type: str | None = None,
        tags: str | Sequence[str] | None = None,
        notes: str | None = None,
        dir: str | os.PathLike[str] | None = None,
        spool_dir: str | os.PathLike[str] | None = None,
        mode: str | None = None,
        resume: bool | str | None = None,
        reinit: bool | str | None = None,
        settings: Settings | Mapping[str, Any] | None = None,
        server: str | None = None,
        token: str | None = None,
        flush_interval: float = 1.0,
        finish_timeout: float = 10.0,
        max_batch_points: int = 8192,
        writer_label: str = "rank-0",
        client_attempt_token: str | None = None,
        leader: bool = True,
        fork_from: tuple[str, int] | str | None = None,
        fork_step: int | None = None,
        fork_pinned_snapshot: int | None = None,
        history_parent: Mapping[str, Any] | None = None,
        on_finish: Any = None,
        checkpoint_inputs: Sequence[Mapping[str, Any]] | None = None,
        capture_repro: bool = True,
        git_sha: str | None = None,
        git_dirty: bool | None = None,
        command: str | None = None,
        host_meta: Mapping[str, Any] | None = None,
        hardware_interval: float | None = None,
        local_gpu_idx: int = 0,
    ) -> None:
        _ = reinit
        self.settings = Settings(settings) if settings is not None else Settings()
        self._owner_pid: int = os.getpid()
        self._leader: bool = bool(leader)
        self._writer_label: str = writer_label
        self._lock = threading.RLock()
        self._shutdown_lock = threading.Lock()
        self._watched_model_count: int = 0

        # Resolve mode: explicit arg > settings > TRK_SDK_MODE / WANDB_MODE > online
        raw_mode = (
            mode
            or self.settings.get("mode")
            or os.environ.get("TRK_SDK_MODE")
            or os.environ.get("WANDB_MODE")
            or "online"
        )
        normalized_mode = str(raw_mode).strip().lower()
        if normalized_mode == "dryrun":
            normalized_mode = "offline"
        if normalized_mode not in ("online", "offline", "disabled"):
            raise InvalidArgumentError(f"mode must be 'online', 'offline', or 'disabled', got {raw_mode!r}")
        self.mode: str = normalized_mode
        self.disabled: bool = self.mode == "disabled"
        self.offline: bool = self.mode == "offline"

        env_entity = os.environ.get("WANDB_ENTITY")
        env_project = os.environ.get("TRK_PROJECT") or os.environ.get("WANDB_PROJECT")
        env_name = os.environ.get("WANDB_NAME")
        env_run_id = os.environ.get("WANDB_RUN_ID")
        env_group = os.environ.get("WANDB_RUN_GROUP")
        env_notes = os.environ.get("WANDB_NOTES")
        env_tags = os.environ.get("WANDB_TAGS")

        self.entity: str | None = entity if entity is not None else env_entity
        raw_project = project if project is not None else (env_project or "default")
        self.project: str = resolve_project_slug(raw_project, self.entity)

        raw_name = name if name is not None else env_name
        # Never fall back `id` to `name`: display names are not unique in wandb!
        explicit_id = id if id is not None else env_run_id
        self.id: str = normalize_slug(str(explicit_id)) if explicit_id is not None else generate_run_id()
        self.name: str = str(raw_name) if raw_name is not None else self.id
        self.group: str | None = group if group is not None else env_group
        self.job_type: str | None = job_type
        if isinstance(tags, str):
            self.tags: tuple[str, ...] = (tags,)
        elif tags is not None:
            self.tags = tuple(str(t) for t in tags)
        elif env_tags:
            self.tags = tuple(t.strip() for t in env_tags.split(",") if t.strip())
        else:
            self.tags = ()
        self.notes: str | None = notes if notes is not None else env_notes

        resolved_server, resolved_token = resolve_server_and_token(server, token, self.settings)
        self._server: str = resolved_server
        self._token: str | None = resolved_token
        self._finish_timeout: float = _validate_timeout(
            self.settings.get("finish_timeout", finish_timeout), "finish_timeout"
        )
        self._flush_interval: float = _validate_timeout(
            self.settings.get("flush_interval", flush_interval), "flush_interval"
        )
        self._on_finish = on_finish

        self._history_parent: dict[str, Any] | None = _parse_fork_spec(
            fork_from, fork_step, fork_pinned_snapshot, history_parent
        )
        effective_attempt_token = client_attempt_token or os.environ.get("TRK_ATTEMPT_TOKEN")
        if effective_attempt_token is not None and not str(effective_attempt_token).strip():
            effective_attempt_token = None

        # Determine root directory & local spool directory
        base_dir_raw = dir or self.settings.get("root_dir") or os.environ.get("TRK_DIR") or os.environ.get("WANDB_DIR")
        self._root_dir = Path(base_dir_raw).resolve() if base_dir_raw else (Path.cwd() / ".trk").resolve()
        if spool_dir is not None:
            self.spool_dir = Path(spool_dir).resolve()
        elif writer_label != "rank-0" or not self._leader:
            self.spool_dir = self._root_dir / "runs" / self.project / f"{self.id}__{_safe_filename(writer_label)}"
        else:
            self.spool_dir = self._root_dir / "runs" / self.project / self.id
        self.dir: str = str(self.spool_dir)

        self._http: TrkHttpClient | None = (
            TrkHttpClient(self._server, self._token, timeout=10.0) if self.mode == "online" else None
        )

        # Resume validation & step restoration
        self._step: int = 0
        self._last_committed_step: int = -1
        self._apply_resume_policy(resume)
        if self._history_parent is not None and self._step == 0 and self._last_committed_step == -1:
            self._step = int(self._history_parent["fork_step_inclusive"]) + 1

        self._config_dirty = False
        self._summary_dirty = False
        self.config = Config(on_change=self._on_config_change)
        if config is not None:
            self.config.update(config, allow_val_change=True)
        if job_type is not None and "_job_type" not in self.config:
            self.config["_job_type"] = job_type
        self._config_dirty = False

        self.summary = Summary(on_change=self._on_summary_change)

        # Step tracking & partial step buffer
        self._pending_step: int | None = None
        self._pending_scalars: dict[str, float] = {}
        self._pending_media: dict[str, Any] = {}
        self._metric_defs: dict[str, _MetricDefinition] = {}
        self._custom_step_values: dict[str, int] = {}
        self._fractional_step_metrics: set[str] = set()

        # Alert rate limiting: (title, level) -> last_sent_monotonic
        self._alert_timestamps: dict[tuple[str, str], float] = {}

        # Auxiliary background worker for non-blocking media/event HTTP uploads
        self._aux_queue: queue.Queue[Callable[[], None] | None] | None = None
        self._aux_thread: threading.Thread | None = None
        self._run_ensured_remote: bool = False
        self._watchers: list[_ModelWatcher] = []

        self._finished: bool = False
        self._final_stats: SyncStats | None = None
        self._handle: RunHandle | None = None
        self._checkpoint_inputs: list[dict[str, Any]] | None = None
        self._git_sha: str | None = None
        self._git_dirty: bool = False
        self._command: str | None = None
        self._host_meta: dict[str, Any] | None = None

        if isinstance(local_gpu_idx, bool) or not isinstance(local_gpu_idx, int) or local_gpu_idx < 0:
            raise InvalidArgumentError(f"local_gpu_idx must be a non-negative integer, got {local_gpu_idx!r}")

        if not self.disabled:
            merged_host_meta: dict[str, Any] = {}
            if capture_repro:
                merged_host_meta["python_env"] = capture_python_env()
            if host_meta:
                merged_host_meta.update(to_json_safe(dict(host_meta)))
            if checkpoint_inputs:
                self._checkpoint_inputs = to_json_safe(list(checkpoint_inputs))

            config_json = json.dumps(self.config.as_dict(), allow_nan=False)
            ckpt_json = (
                json.dumps(self._checkpoint_inputs, allow_nan=False)
                if self._checkpoint_inputs
                else None
            )
            host_meta_json = (
                json.dumps(to_json_safe(merged_host_meta), allow_nan=False) if merged_host_meta else None
            )
            hw_interval_secs = (
                _validate_timeout(hardware_interval, "hardware_interval")
                if hardware_interval is not None
                else None
            )

            self._handle = RunHandle(
                self._server,
                self.project,
                self.id,
                self.spool_dir,
                token=self._token,
                flush_interval_secs=self._flush_interval,
                finish_timeout_secs=self._finish_timeout,
                max_batch_points=max_batch_points,
                config_json=config_json,
                display_name=self.name if self.name != self.id else None,
                notes=self.notes,
                group=self.group,
                tags=list(self.tags),
                fork_from=self._history_parent["parent_run"] if self._history_parent else None,
                fork_step=self._history_parent["fork_step_inclusive"] if self._history_parent else None,
                fork_pinned_snapshot=self._history_parent.get("pinned_snapshot") if self._history_parent else None,
                writer_label=writer_label,
                client_attempt_token=effective_attempt_token,
                offline=self.offline,
                checkpoint_inputs_json=ckpt_json,
                capture_repro=bool(capture_repro),
                git_sha=git_sha,
                git_dirty=git_dirty,
                command=command,
                host_meta_json=host_meta_json,
                hardware_interval_secs=hw_interval_secs,
                local_gpu_idx=local_gpu_idx,
            )
            # Load the synchronously merged & secret-redacted repro metadata written by Rust's
            # `RunHandle::open` into `meta.json` so `_ensure_remote_run()` never sends raw secrets
            # or drops auto-captured git/SLURM/host provenance if it races the Rust uploader.
            meta_file = self.spool_dir / "meta.json"
            if meta_file.is_file():
                try:
                    spooled_meta = json.loads(meta_file.read_text(encoding="utf-8"))
                    if isinstance(spooled_meta, dict):
                        if isinstance(spooled_meta.get("git_sha"), str):
                            self._git_sha = spooled_meta["git_sha"]
                        if isinstance(spooled_meta.get("git_dirty"), bool):
                            self._git_dirty = spooled_meta["git_dirty"]
                        if isinstance(spooled_meta.get("command"), str):
                            self._command = spooled_meta["command"]
                        if isinstance(spooled_meta.get("host_meta"), dict):
                            self._host_meta = spooled_meta["host_meta"]
                        if isinstance(spooled_meta.get("checkpoint_inputs"), list):
                            self._checkpoint_inputs = spooled_meta["checkpoint_inputs"]
                except Exception:
                    pass
            if self.mode == "online":
                self._start_aux_worker()
            with _OPEN_RUNS_LOCK:
                _OPEN_RUNS.append(self)

    def _apply_resume_policy(self, resume: bool | str | None) -> None:
        if self.disabled or resume is None or resume is False:
            return
        policy = "allow" if resume is True else str(resume).strip().lower()
        local_exists = (self.spool_dir / "meta.json").is_file()
        remote_last_step: int | None = None
        remote_exists = False
        if self._http is not None:
            try:
                detail = self._http.get_run(self.project, self.id, timeout=3.0)
                remote_exists = True
                last_step = detail.get("run", {}).get("last_step")
                if isinstance(last_step, int):
                    remote_last_step = last_step
            except Exception:
                pass

        exists = local_exists or remote_exists
        if policy == "never" and exists:
            raise InvalidArgumentError(f"Run {self.project}/{self.id} already exists and resume='never'")
        if policy == "must" and not exists:
            raise InvalidArgumentError(f"Run {self.project}/{self.id} does not exist and resume='must'")
        if remote_last_step is not None and remote_last_step >= 0:
            self._last_committed_step = remote_last_step
            self._step = remote_last_step + 1
        elif local_exists:
            state_path = self.spool_dir / "step.json"
            if state_path.is_file():
                try:
                    st = json.loads(state_path.read_text(encoding="utf-8"))
                    last = st.get("last_committed_step")
                    if isinstance(last, int) and last >= 0:
                        self._last_committed_step = last
                        self._step = last + 1
                except Exception:
                    pass

    def _start_aux_worker(self) -> None:
        q: queue.Queue[Callable[[], None] | None] = queue.Queue()
        self._aux_queue = q

        def _loop() -> None:
            while True:
                task = q.get()
                try:
                    if task is None:
                        return
                    task()
                except Exception:
                    pass
                finally:
                    q.task_done()

        t = threading.Thread(target=_loop, name=f"trk-aux-{self.id[:8]}", daemon=True)
        t.start()
        self._aux_thread = t

    def _enqueue_aux(self, fn: Callable[[], None]) -> None:
        q = self._aux_queue
        if q is not None:
            q.put(fn)

    def _drain_aux(self, deadline: float, *, stop: bool) -> None:
        q = self._aux_queue
        t = self._aux_thread
        if q is None or t is None:
            return
        if stop:
            q.put(None)
            self._aux_queue = None
            self._aux_thread = None
            remaining = max(0.0, deadline - time.monotonic())
            t.join(timeout=remaining)
            return
        # Non-stopping flush: enqueue a barrier event and wait up to deadline.
        done = threading.Event()
        q.put(done.set)
        remaining = max(0.0, deadline - time.monotonic())
        done.wait(timeout=remaining)

    def _reset_after_fork_in_child(self) -> None:
        self._lock = threading.RLock()
        self._shutdown_lock = threading.Lock()
        self._pending_scalars = {}
        self._pending_media = {}
        self._pending_step = None
        self._aux_queue = None
        self._aux_thread = None

    # ------------------------------------------------------------------ properties

    @property
    def step(self) -> int:
        return self._step

    @property
    def is_finished(self) -> bool:
        return self._finished

    @property
    def url(self) -> str | None:
        if self.disabled or self.offline:
            return None
        return f"{self._server}/#/projects/{self.project}/runs/{self.id}"

    @property
    def path(self) -> str:
        if self.entity:
            ent_slug = normalize_slug(self.entity)
            prefix = f"{ent_slug}--"
            raw_proj = self.project[len(prefix) :] if self.project.startswith(prefix) else self.project
            return f"{self.entity}/{raw_proj}/{self.id}"
        return f"{self.project}/{self.id}"

    @property
    def native_handle(self) -> RunHandle | None:
        return self._handle

    @property
    def attempt_token(self) -> str | None:
        """Active `client_attempt_token` shared across ranks joining the same attempt."""
        return self._handle.active_attempt_token if self._handle is not None else None

    @property
    def history_parent(self) -> dict[str, Any] | None:
        return dict(self._history_parent) if self._history_parent is not None else None

    @property
    def client(self) -> TrkHttpClient | None:
        return self._http

    # ------------------------------------------------------------------ config/summary callbacks

    def _on_config_change(self, changed: dict[str, Any]) -> None:
        _ = changed
        self._config_dirty = True

    def _on_summary_change(self) -> None:
        self._summary_dirty = True

    # ------------------------------------------------------------------ define_metric

    def define_metric(
        self,
        name: str,
        step_metric: str | None = None,
        step_sync: bool | None = None,
        hidden: bool | None = None,
        summary: str | None = None,
        goal: str | None = None,
        overwrite: bool | None = None,
        unit: str | None = None,
    ) -> _MetricDefinition:
        """Defines custom x-axis (`step_metric`), summary aggregation, and optimization `goal`."""
        if not name or not name.strip():
            raise InvalidArgumentError("metric name cannot be empty")
        with self._lock:
            if name in self._metric_defs and overwrite is False:
                return self._metric_defs[name]

            defn = _MetricDefinition(
                name=name,
                step_metric=step_metric,
                step_sync=step_sync,
                hidden=hidden,
                summary=summary,
                goal=goal,
                unit=unit,
            )
            self._metric_defs[name] = defn

        # Persist explicit MetricSpec via WAL v2 (works offline & online) and best-effort intern.
        if not any(ch in name for ch in "*?["):
            spec: dict[str, Any] = {"name": name, "kind": "scalar", "clock": "step"}
            if unit is not None:
                spec["unit"] = unit
            if goal in ("minimize", "maximize"):
                spec["goal"] = goal
            if summary in ("last", "min", "max", "mean", "best"):
                spec["summary"] = summary
            if step_metric is not None:
                spec["step_metric"] = step_metric
            if self._handle is not None and not self._finished and summary != "none":
                try:
                    self._handle.define_metric_json(json.dumps(spec, allow_nan=False))
                except Exception:
                    pass
            if self._http is not None:
                http = self._http

                def _intern() -> None:
                    try:
                        http.intern_metrics(self.project, [spec])
                    except Exception:
                        pass

                self._enqueue_aux(_intern)
        return defn

    def _match_metric_def(self, metric_name: str) -> _MetricDefinition | None:
        exact = self._metric_defs.get(metric_name)
        if exact is not None:
            return exact
        best: _MetricDefinition | None = None
        for pattern, defn in self._metric_defs.items():
            if any(ch in pattern for ch in "*?[") and fnmatch.fnmatchcase(metric_name, pattern):
                if best is None or len(pattern) > len(best.name):
                    best = defn
        return best

    # ------------------------------------------------------------------ logging

    def log(
        self,
        data: Mapping[str, Any],
        step: int | None = None,
        commit: bool | None = None,
        sync: bool | None = None,
        time_ms: int | None = None,
    ) -> None:
        """Logs metrics, nested dicts, and media (`Table`, `Image`, `Histogram`) at `step`.

        Scalar writes append to the native Rust WAL spool and media uploads are queued on a
        background thread so `log()` never blocks training on the network.
        """
        _ = sync
        if not isinstance(data, Mapping):
            raise TypeError(f"log() expects a mapping, got {type(data).__name__}")

        scalars, media, other = flatten_log_payload(data)

        with self._lock:
            if self._finished:
                raise InvalidArgumentError("Cannot call log() on a finished run")

            if step is None:
                effective_commit = True if commit is None else bool(commit)
                target_step = self._step
                self._pending_step = target_step
                self._pending_scalars.update(scalars)
                self._pending_media.update(media)
                for k, v in other.items():
                    self.summary._set_auto(k, v)
                if effective_commit:
                    self._commit_pending(time_ms=time_ms)
                    self._last_committed_step = max(self._last_committed_step, target_step)
                    self._step = target_step + 1
            else:
                step_int = int(step)
                if step_int < 0:
                    raise InvalidArgumentError(f"step must be non-negative, got {step_int}")
                # Check monotonicity against BOTH committed step and buffered pending step
                # BEFORE modifying buffers or routing custom step_metrics.
                min_allowed = max(
                    self._last_committed_step,
                    self._pending_step if self._pending_step is not None else -1,
                )
                if step_int < min_allowed:
                    warnings.warn(
                        f"Step {step_int} is less than previous step {min_allowed}; ignoring out-of-order log.",
                        UserWarning,
                        stacklevel=2,
                    )
                    return
                if self._pending_step is not None and step_int > self._pending_step:
                    prev_step = self._pending_step
                    self._commit_pending(time_ms=time_ms)
                    self._last_committed_step = max(self._last_committed_step, prev_step)

                self._pending_step = step_int
                self._pending_scalars.update(scalars)
                self._pending_media.update(media)
                for k, v in other.items():
                    self.summary._set_auto(k, v)

                if commit is False:
                    self._step = step_int
                else:
                    self._commit_pending(time_ms=time_ms)
                    self._last_committed_step = max(self._last_committed_step, step_int)
                    self._step = step_int + 1

    def _commit_pending(self, *, time_ms: int | None = None) -> None:
        step = self._pending_step if self._pending_step is not None else self._step
        scalars = self._pending_scalars
        media = self._pending_media
        self._pending_scalars = {}
        self._pending_media = {}
        self._pending_step = None

        if scalars:
            # Record integer custom step metric values; if any fractional value is observed for a
            # step metric (e.g. epoch=0.1), permanently disable custom-step routing for it so later
            # logs never collapse onto a stale cached integer step.
            step_metric_names = {d.step_metric for d in self._metric_defs.values() if d.step_metric}
            for sm in step_metric_names:
                if sm in scalars:
                    val = scalars[sm]
                    if math.isfinite(val) and val >= 0:
                        if sm not in self._fractional_step_metrics and val.is_integer():
                            self._custom_step_values[sm] = int(val)
                        else:
                            self._fractional_step_metrics.add(sm)
                            self._custom_step_values.pop(sm, None)

            default_scalars: dict[str, float] = {}
            custom_step_groups: dict[int, dict[str, float]] = {}
            for k, v in scalars.items():
                defn = self._match_metric_def(k)
                if defn is not None and defn.step_metric and defn.step_metric != k:
                    custom_step = self._custom_step_values.get(defn.step_metric)
                    if custom_step is not None and custom_step >= 0:
                        custom_step_groups.setdefault(custom_step, {})[k] = v
                        continue
                default_scalars[k] = v

            for custom_step, group_metrics in custom_step_groups.items():
                self._emit_scalars(custom_step, group_metrics, time_ms=time_ms)
            if default_scalars:
                self._emit_scalars(step, default_scalars, time_ms=time_ms)
        if media:
            hist_batch: list[tuple[str, list[float], list[int]]] = []
            routing_batch: list[tuple[str, list[int], list[int] | None]] = []
            other_media: list[tuple[str, Any]] = []

            def _collect(k: str, obj: Any) -> None:
                if isinstance(obj, list):
                    for idx, item in enumerate(obj):
                        _collect(f"{k}_{idx}", item)
                    return
                if isinstance(obj, Histogram):
                    self.summary._set_auto(k, obj.to_json_dict())
                    hist_batch.append((k, list(obj.bins), list(obj.histogram)))
                elif isinstance(obj, Routing):
                    self.summary._set_auto(k, obj.to_json_dict())
                    routing_batch.append(
                        (k, list(obj.counts), list(obj.placement) if obj.placement is not None else None)
                    )
                else:
                    other_media.append((k, obj))

            for key, obj in media.items():
                _collect(key, obj)

            ts_opt = int(time_ms) if time_ms is not None else None
            if not self.disabled and self._handle is not None:
                if hist_batch:
                    self._handle.log_histogram_batch(step, hist_batch, time_ms=ts_opt)
                if routing_batch:
                    self._handle.log_routing_batch(step, routing_batch, time_ms=ts_opt)
            for key, obj in other_media:
                self._handle_media(step, key, obj)

    def _emit_scalars(self, step: int, scalars: dict[str, float], *, time_ms: int | None = None) -> None:
        for k, v in scalars.items():
            defn = self._match_metric_def(k)
            self.summary._observe_scalar(
                k,
                v,
                summary_rule=defn.summary if defn else None,
                goal=defn.goal if defn else None,
            )
            self._summary_dirty = True

        if self._handle is not None and scalars:
            if time_ms is not None:
                self._handle.log_with_time(step, int(time_ms), scalars)
            else:
                self._handle.log(step, scalars)

    def log_point(self, step: int, metric: str, value: float) -> int:
        """Native fast path for logging a single scalar point at `step`."""
        with self._lock:
            if self._finished:
                raise InvalidArgumentError("Cannot call log_point() on a finished run")
            val = float(value)
            defn = self._match_metric_def(metric)
            self.summary._observe_scalar(
                metric,
                val,
                summary_rule=defn.summary if defn else None,
                goal=defn.goal if defn else None,
            )
            self._summary_dirty = True
            if self._handle is None:
                return 0
            return self._handle.log_point(step, metric, val)

    def log_wall_time(self, time_ms: int, metrics: Mapping[str, float]) -> int:
        """Native fast path for logging wall-time-only metrics (e.g. hardware telemetry)."""
        with self._lock:
            if self._finished:
                raise InvalidArgumentError("Cannot call log_wall_time() on a finished run")
            flat = {str(k): float(v) for k, v in metrics.items()}
            if self._handle is None:
                return 0
            return self._handle.log_wall_time(int(time_ms), flat)

    def log_routing(
        self,
        step: int,
        metric_or_counts: str | Mapping[str, Routing | Sequence[Any]],
        counts: Sequence[Any] | Routing | None = None,
        *,
        placement: Sequence[int] | None = None,
        time_ms: int | None = None,
    ) -> int:
        """Native fast path for logging MoE expert routing counts to the local WAL spool.

        Accepts either a single metric:
            `run.log_routing(step, "moe/layer_0/expert_counts", [12, 8, 15, 9], placement=[...])`
        or a mapping of `{metric_name: counts_or_Routing}` (e.g. all 48 MoE layers in one WAL frame):
            `run.log_routing(step, {"moe/layer_0/expert_counts": counts_0, ...})`
        """
        step_int = int(step)
        if step_int < 0:
            raise InvalidArgumentError(f"step must be non-negative, got {step_int}")

        items: list[tuple[str, list[int], list[int] | None]] = []
        if isinstance(metric_or_counts, Mapping):
            if counts is not None or placement is not None:
                raise InvalidArgumentError(
                    "Do not pass `counts` or `placement` when `metric_or_counts` is a mapping"
                )
            for k, v in metric_or_counts.items():
                r = v if isinstance(v, Routing) else Routing(v)
                items.append((str(k), list(r.counts), list(r.placement) if r.placement is not None else None))
        else:
            if counts is None:
                raise InvalidArgumentError("`counts` is required when logging a single routing metric")
            if isinstance(counts, Routing):
                if placement is not None:
                    r = Routing(counts.counts, placement=placement)
                else:
                    r = counts
            else:
                r = Routing(counts, placement=placement)
            items.append((str(metric_or_counts), list(r.counts), list(r.placement) if r.placement is not None else None))

        if not items:
            raise InvalidArgumentError("at least one routing metric is required")

        with self._lock:
            if self._finished:
                raise InvalidArgumentError("Cannot call log_routing() on a finished run")
            if self._handle is None:
                return 0
            ts_opt = int(time_ms) if time_ms is not None else None
            return self._handle.log_routing_batch(step_int, items, time_ms=ts_opt)

    def log_histogram_counts(
        self,
        step: int,
        metric: str,
        edges: Sequence[float],
        counts: Sequence[int],
        *,
        time_ms: int | None = None,
    ) -> int:
        """Logs fixed-width histogram bin edges and counts via the binary WAL spool."""
        step_int = int(step)
        if step_int < 0:
            raise InvalidArgumentError(f"step must be non-negative, got {step_int}")
        with self._lock:
            if self._finished:
                raise InvalidArgumentError("Cannot call log_histogram_counts() on a finished run")
            if self._handle is None:
                return 0
            ts_opt = int(time_ms) if time_ms is not None else None
            return self._handle.log_histogram(
                step_int,
                str(metric),
                [float(e) for e in edges],
                [int(c) for c in counts],
                time_ms=ts_opt,
            )

    def log_trace(
        self,
        trace: Mapping[str, Any] | bytes | str | os.PathLike[str],
        *,
        step: int | None = None,
        format: str = "auto",
        rank: int | None = None,
    ) -> int:
        """Logs a profiler trace (`TraceUpload` dict, raw JSON/gzip bytes, or file path) via WAL v2."""
        max_bytes = 64 * 1024 * 1024
        with self._lock:
            if self._finished:
                raise InvalidArgumentError("Cannot call log_trace() on a finished run")
            handle = self._handle
            if handle is None:
                return 0

        if isinstance(trace, Mapping):
            payload = dict(trace)
            if step is not None and "step" not in payload:
                payload["step"] = int(step)
            encoded = json.dumps(to_json_safe(payload), allow_nan=False)
            if len(encoded.encode("utf-8")) > max_bytes:
                raise InvalidArgumentError(f"Trace payload exceeds {max_bytes} byte limit")
            with self._lock:
                if self._finished:
                    raise InvalidArgumentError("Cannot call log_trace() on a finished run")
            return handle.log_trace_json(encoded)

        source: str | None = None
        if isinstance(trace, (str, os.PathLike)):
            path = Path(trace)
            source = path.name
            with path.open("rb") as f:
                raw = f.read(max_bytes + 1)
            if len(raw) > max_bytes:
                raise InvalidArgumentError(f"Trace file exceeds {max_bytes} byte limit")
        elif isinstance(trace, (bytes, bytearray)):
            if len(trace) > max_bytes:
                raise InvalidArgumentError(f"Trace bytes exceed {max_bytes} byte limit")
            raw = bytes(trace)
        else:
            raise InvalidArgumentError(f"Unsupported trace input type: {type(trace).__name__}")

        if raw[:2] == b"\x1f\x8b":
            with gzip.GzipFile(fileobj=io.BytesIO(raw)) as gz:
                raw = gz.read(max_bytes + 1)
            if len(raw) > max_bytes:
                raise InvalidArgumentError(f"Decompressed trace exceeds {max_bytes} byte limit")

        step_arg = int(step) if step is not None else None
        rank_arg = int(rank) if rank is not None else None
        with self._lock:
            if self._finished:
                raise InvalidArgumentError("Cannot call log_trace() on a finished run")
        return handle.import_trace_bytes(raw, step_arg, format, rank_arg, source)

    def log_torch_profiler(
        self,
        prof: Any,
        *,
        step: int | None = None,
        rank: int | None = None,
    ) -> int:
        """Exports a `torch.profiler.profile` Chrome trace and spools it into `5:Traces`."""
        export_fn = getattr(prof, "export_chrome_trace", None)
        if not callable(export_fn):
            raise InvalidArgumentError("prof must expose an export_chrome_trace(path) method")
        with self._lock:
            if self._finished:
                raise InvalidArgumentError("Cannot call log_torch_profiler() on a finished run")
            if self._handle is None:
                return 0
            eff_step = step if step is not None else self._step
        with tempfile.TemporaryDirectory(prefix="trk-prof-") as tmp_dir:
            trace_path = Path(tmp_dir) / "kineto_trace.json"
            export_fn(str(trace_path))
            return self.log_trace(trace_path, step=eff_step, format="kineto", rank=rank)

    def log_rollouts(
        self,
        step: int,
        episodes: Sequence[Mapping[str, Any]],
        *,
        max_tokens: int | None = None,
    ) -> int:
        """Spools an RL / agent rollout batch (`RolloutUpload`) at `step` via WAL v2."""
        with self._lock:
            if self._finished:
                raise InvalidArgumentError("Cannot call log_rollouts() on a finished run")
            if self._handle is None:
                return 0
            payload: dict[str, Any] = {"step": int(step), "episodes": [dict(r) for r in episodes]}
            if max_tokens is not None:
                payload["max_tokens"] = int(max_tokens)
            return self._handle.log_rollouts_json(json.dumps(to_json_safe(payload), allow_nan=False))

    def log_console(
        self,
        lines: str | Sequence[str],
        *,
        stream: str = "combined",
    ) -> int:
        """Spools secret-redacted console log lines (`stdout`, `stderr`, or `combined`) via WAL v2."""
        with self._lock:
            if self._finished:
                raise InvalidArgumentError("Cannot call log_console() on a finished run")
            if self._handle is None:
                return 0
            line_list = lines.splitlines() if isinstance(lines, str) else [str(x) for x in lines]
            if not line_list:
                return 0
            return self._handle.log_console(line_list, stream)

    def should_stop(self) -> bool:
        """Lock-free O(1) cooperative remote stop check updated on every background heartbeat."""
        if self._handle is None:
            return False
        return self._handle.should_stop()

    def check_stop(self, timeout: float = 5.0) -> bool:
        """Actively polls the server heartbeat (releasing the GIL) to check stop status."""
        if self._handle is None:
            return False
        return self._handle.check_stop(_validate_timeout(timeout, "timeout"))

    # ------------------------------------------------------------------ media & histograms

    def _ensure_remote_run(self, *, timeout: float | None = None) -> bool:
        if self._http is None:
            return False
        if self._run_ensured_remote:
            return True
        try:
            self._http.create_run(
                self.project,
                self.id,
                display_name=self.name if self.name != self.id else None,
                group=self.group,
                tags=list(self.tags),
                notes=self.notes,
                config=self.config.as_dict(),
                git_sha=self._git_sha,
                git_dirty=self._git_dirty,
                command=self._command,
                host_meta=self._host_meta,
                history_parent=self._history_parent,
                checkpoint_inputs=self._checkpoint_inputs,
                timeout=timeout,
            )
            self._run_ensured_remote = True
            return True
        except Exception:
            return False

    def _handle_media(self, step: int, key: str, obj: Any) -> None:
        if self.disabled:
            return
        if isinstance(obj, list):
            for idx, item in enumerate(obj):
                self._handle_media(step, f"{key}_{idx}", item)
            return
        if isinstance(obj, Histogram):
            self.summary._set_auto(key, obj.to_json_dict())
            if self._handle is not None:
                self._handle.log_histogram(step, key, list(obj.bins), list(obj.histogram))
        elif isinstance(obj, Routing):
            self.summary._set_auto(key, obj.to_json_dict())
            if self._handle is not None:
                self._handle.log_routing(
                    step,
                    key,
                    list(obj.counts),
                    placement=list(obj.placement) if obj.placement is not None else None,
                )
        elif isinstance(obj, Table):
            self._log_table(step, key, obj)
        elif isinstance(obj, Image):
            self._log_image(step, key, obj)
        elif isinstance(obj, Mapping):
            self._save_local_media_json("other", key, step, to_json_safe(obj))

    def _save_local_media_json(self, subdir: str, key: str, step: int, payload: dict[str, Any]) -> Path:
        out_dir = self.spool_dir / "media" / subdir
        out_dir.mkdir(parents=True, exist_ok=True)
        path = out_dir / f"{_safe_filename(key)}_step_{step}.json"
        path.write_text(json.dumps(payload, allow_nan=False), encoding="utf-8")
        return path

    def _log_table(self, step: int, key: str, table: Table) -> None:
        payload = table.to_json_dict()
        raw = json.dumps(payload, allow_nan=False).encode("utf-8")
        digest = blake3_bytes(raw)
        out_dir = self.spool_dir / "media" / "tables"
        out_dir.mkdir(parents=True, exist_ok=True)
        local_file = out_dir / f"{_safe_filename(key)}_step_{step}.table.json"
        local_file.write_bytes(raw)
        self.summary._set_auto(
            key,
            {"_type": "table-file", "nrows": len(table), "ncols": len(table.columns), "blake3": digest},
        )
        # Collect any embedded Image objects inside table cells so their bytes are uploaded too.
        embedded_images: list[Image] = [
            cell for row in table.data for cell in row if isinstance(cell, Image)
        ]
        if self._http is None:
            return
        ts = _now_ms()
        columns = list(table.columns)
        nrows = len(table)

        def _upload() -> None:
            assert self._http is not None
            self._ensure_remote_run()
            for img in embedded_images:
                try:
                    self._http.upload_blob(
                        self.project,
                        img.data,
                        blake3_hex=img.sha256_or_blake3,
                        content_type=img.content_type,
                    )
                except Exception:
                    pass
            try:
                self._http.upload_blob(self.project, raw, blake3_hex=digest, content_type="application/json")
            except Exception:
                pass
            if self._ensure_remote_run():
                try:
                    self._http.add_event(
                        self.project,
                        self.id,
                        "table",
                        {
                            "name": key,
                            "columns": columns,
                            "nrows": nrows,
                            "blake3": digest,
                            "size": len(raw),
                        },
                        step=step,
                        time_ms=ts,
                    )
                except Exception:
                    pass

        self._enqueue_aux(_upload)

    def _log_image(self, step: int, key: str, image: Image) -> None:
        out_dir = self.spool_dir / "media" / "images"
        out_dir.mkdir(parents=True, exist_ok=True)
        local_file = out_dir / f"{_safe_filename(key)}_step_{step}.{image.format}"
        local_file.write_bytes(image.data)
        meta = image.to_json_dict()
        meta["path"] = str(local_file)
        self.summary._set_auto(key, meta)
        if self._http is None:
            return
        ts = _now_ms()

        def _upload() -> None:
            assert self._http is not None
            self._ensure_remote_run()
            try:
                self._http.upload_blob(
                    self.project,
                    image.data,
                    blake3_hex=image.sha256_or_blake3,
                    content_type=image.content_type,
                )
            except Exception:
                pass
            if self._ensure_remote_run():
                try:
                    self._http.add_event(
                        self.project,
                        self.id,
                        "media",
                        {
                            "name": key,
                            "media_type": "image",
                            "format": image.format,
                            "width": image.width,
                            "height": image.height,
                            "size": image.size,
                            "blake3": image.sha256_or_blake3,
                            "caption": image.caption,
                        },
                        step=step,
                        time_ms=ts,
                    )
                except Exception:
                    pass

        self._enqueue_aux(_upload)

    # ------------------------------------------------------------------ artifacts

    def _project_artifact_store(self, project: str | None = None) -> Path:
        return self._root_dir / "artifacts" / (project or self.project)

    def log_artifact(
        self,
        artifact_or_path: Artifact | str | os.PathLike[str],
        name: str | None = None,
        type: str | None = None,
        aliases: str | Sequence[str] | None = None,
        tags: str | Sequence[str] | None = None,
    ) -> Artifact:
        """Logs an `Artifact` (or local file/dir) with content-addressed BLAKE3 blobs."""
        if isinstance(artifact_or_path, Artifact):
            artifact = artifact_or_path
            if name is not None:
                check_slug("artifact", name)
                artifact.name = name
            if type is not None:
                artifact.type = type
        else:
            p = Path(artifact_or_path)
            art_name = normalize_slug(name or p.stem or p.name)
            art_type = type or "dataset"
            artifact = Artifact(name=art_name, type=art_type)
            if p.is_dir():
                artifact.add_dir(p)
            else:
                artifact.add_file(p)

        if tags is not None:
            tag_list = [tags] if isinstance(tags, str) else [str(t) for t in tags]
            artifact.metadata = {**artifact.metadata, "_tags": tag_list}

        if isinstance(aliases, str):
            resolved_aliases = [aliases]
        elif aliases is not None:
            resolved_aliases = [str(a) for a in aliases]
        else:
            resolved_aliases = list(artifact.aliases) or ["latest"]
        if "latest" not in resolved_aliases:
            resolved_aliases.append("latest")
        artifact.aliases = resolved_aliases
        artifact._project = self.project
        artifact._client = self._http

        if self.disabled:
            artifact.version = artifact.version or "v0"
            artifact._state = "COMMITTED"
            return artifact

        # 1. Remote upload (best-effort, ensures remote run/project exists first)
        remote_version: str | None = None
        if self._http is not None:
            self._ensure_remote_run()
            for entry in artifact.files():
                if entry.ref is None and entry.local_path and Path(entry.local_path).is_file():
                    try:
                        data = Path(entry.local_path).read_bytes()
                        self._http.upload_blob(
                            self.project,
                            data,
                            blake3_hex=entry.digest,
                            content_type=entry.content_type,
                        )
                    except Exception:
                        pass
            try:
                resp = self._http.register_artifact(
                    self.project,
                    {
                        "name": artifact.name,
                        "type": artifact.type,
                        "description": artifact.description,
                        "metadata": to_json_safe(artifact.metadata),
                        "aliases": artifact.aliases,
                        "producer_run": self.id,
                        "digest": artifact.digest,
                        "files": [e.to_dict() for e in artifact.files()],
                    },
                )
                if isinstance(resp, dict) and resp.get("version"):
                    cand = str(resp["version"])
                    check_slug("artifact version", cand)
                    remote_version = cand
            except Exception:
                pass

        # 2. Persist locally with advisory lock + atomic temp-file writes + monotonic v{max+1}
        store_dir = self._project_artifact_store()
        blobs_dir = store_dir / "blobs"
        manifests_dir = store_dir / "manifests" / _safe_filename(artifact.name)
        blobs_dir.mkdir(parents=True, exist_ok=True)
        manifests_dir.mkdir(parents=True, exist_ok=True)

        for entry in artifact.files():
            if entry.ref is None and entry.local_path and Path(entry.local_path).is_file():
                validate_digest(entry.digest)
                _atomic_copy_blob(Path(entry.local_path), blobs_dir / entry.digest, entry.digest)

        with _artifact_store_lock(store_dir):
            index_path = store_dir / "index.json"
            index: dict[str, Any] = {}
            if index_path.is_file():
                raw_idx = json.loads(index_path.read_text(encoding="utf-8"))
                if not isinstance(raw_idx, dict):
                    raise ValueError(f"Corrupt artifact index at {index_path}")
                index = raw_idx

            art_idx = index.setdefault(artifact.name, {"versions": [], "aliases": {}})
            if remote_version is not None:
                version = remote_version
            elif artifact.version is not None:
                check_slug("artifact version", artifact.version)
                version = artifact.version
            else:
                max_num = -1
                for v in art_idx.get("versions", []):
                    m = _VERSION_RE.match(str(v))
                    if m:
                        max_num = max(max_num, int(m.group(1)))
                version = f"v{max_num + 1}"

            artifact.version = version
            artifact._local_store_dir = store_dir
            artifact._state = "COMMITTED"

            manifest = artifact.manifest
            manifest["version_label"] = version
            manifest["producer_run"] = self.id
            _atomic_write_text(
                manifests_dir / f"{version}.json",
                json.dumps(manifest, indent=2, allow_nan=False),
            )
            if version not in art_idx["versions"]:
                art_idx["versions"].append(version)
            for alias in artifact.aliases:
                art_idx["aliases"][alias] = version
            _atomic_write_text(index_path, json.dumps(index, indent=2))

        if self._http is not None:
            ts = _now_ms()
            step_now = self._step
            detail = {
                "name": artifact.name,
                "type": artifact.type,
                "version": artifact.version,
                "aliases": list(artifact.aliases),
                "digest": artifact.digest,
                "size": artifact.size,
                "files": len(artifact.files()),
            }

            def _emit_art_event() -> None:
                assert self._http is not None
                if self._ensure_remote_run():
                    try:
                        self._http.add_event(self.project, self.id, "artifact", detail, step=step_now, time_ms=ts)
                    except Exception:
                        pass

            self._enqueue_aux(_emit_art_event)

        return artifact

    def use_artifact(
        self,
        artifact_or_name: Artifact | str,
        type: str | None = None,
        aliases: Sequence[str] | None = None,
        use_as: str | None = None,
    ) -> Artifact:
        """Declares an artifact as an input to this run and returns a validated, downloadable `Artifact`."""
        _ = aliases
        if isinstance(artifact_or_name, Artifact):
            artifact_or_name.use_as = use_as
            return artifact_or_name

        spec = str(artifact_or_name)
        if ":" in spec:
            path_part, ver_or_alias = spec.rsplit(":", 1)
        else:
            path_part, ver_or_alias = spec, "latest"

        # Support `[entity/]project/name[:alias]` as well as bare `name[:alias]`.
        slash_parts = path_part.split("/")
        if len(slash_parts) == 1:
            target_project = self.project
            art_name = slash_parts[0]
        elif len(slash_parts) == 2:
            target_project = resolve_project_slug(slash_parts[0], self.entity)
            art_name = slash_parts[1]
        elif len(slash_parts) == 3:
            target_project = resolve_project_slug(slash_parts[1], slash_parts[0])
            art_name = slash_parts[2]
        else:
            raise InvalidArgumentError(f"Invalid artifact specification: {artifact_or_name!r}")
        check_slug("artifact", art_name)

        # 1. Try remote GET /v1/projects/{p}/artifacts/{name}/{version_or_alias}
        if self._http is not None:
            try:
                remote = self._http.get_artifact(target_project, art_name, ver_or_alias)
                if isinstance(remote, dict):
                    resolved_ver = str(remote.get("version", ver_or_alias))
                    check_slug("artifact version", resolved_ver)
                    art = Artifact(
                        name=str(remote.get("name", art_name)),
                        type=str(remote.get("type", type or "dataset")),
                        description=remote.get("description"),
                        metadata=dict(remote.get("metadata") or {}),
                        aliases=list(remote.get("aliases") or []),
                        version=resolved_ver,
                        use_as=use_as,
                    )
                    art._project = target_project
                    art._client = self._http
                    art._local_store_dir = self._project_artifact_store(target_project)
                    art._state = "COMMITTED"
                    raw_files = remote.get("files") or remote.get("contents") or []
                    if isinstance(raw_files, dict):
                        raw_files = list(raw_files.values())
                    for item in raw_files:
                        if isinstance(item, dict) and "path" in item:
                            logical = safe_logical_path(str(item["path"]))
                            digest = validate_digest(str(item.get("digest", "")))
                            entry = ArtifactEntry(
                                path=logical,
                                digest=digest,
                                size=int(item.get("size", 0)),
                                ref=item.get("ref"),
                                content_type=str(item.get("content_type", "application/octet-stream")),
                            )
                            art._entries[entry.path] = entry
                    self._record_artifact_use_event(art)
                    return art
            except ValueError:
                raise
            except Exception:
                pass

        # 2. Fall back to local content-addressed artifact cache
        store_dir = self._project_artifact_store(target_project)
        index_path = store_dir / "index.json"
        if index_path.is_file():
            index = json.loads(index_path.read_text(encoding="utf-8"))
            art_idx = index.get(art_name)
            if isinstance(art_idx, dict):
                resolved_ver = str(art_idx.get("aliases", {}).get(ver_or_alias, ver_or_alias))
                check_slug("artifact version", resolved_ver)
                manifest_path = store_dir / "manifests" / _safe_filename(art_name) / f"{resolved_ver}.json"
                if manifest_path.is_file():
                    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                    art = Artifact(
                        name=str(manifest.get("name", art_name)),
                        type=str(manifest.get("type", type or "dataset")),
                        description=manifest.get("description"),
                        metadata=dict(manifest.get("metadata") or {}),
                        aliases=list(manifest.get("aliases") or []),
                        version=str(manifest.get("version_label", resolved_ver)),
                        use_as=use_as,
                    )
                    art._project = target_project
                    art._client = self._http
                    art._local_store_dir = store_dir
                    art._state = "COMMITTED"
                    for item in (manifest.get("contents") or {}).values():
                        logical = safe_logical_path(str(item["path"]))
                        digest = validate_digest(str(item["digest"]))
                        art._entries[logical] = ArtifactEntry(
                            path=logical,
                            digest=digest,
                            size=int(item.get("size", 0)),
                            ref=item.get("ref"),
                            content_type=str(item.get("content_type", "application/octet-stream")),
                        )
                    self._record_artifact_use_event(art)
                    return art

        raise FileNotFoundError(f"Artifact {artifact_or_name!r} not found in project {target_project!r}")

    def _record_artifact_use_event(self, art: Artifact) -> None:
        if self._http is None:
            return
        ts = _now_ms()
        step_now = self._step
        detail = {"name": art.name, "version": art.version, "type": art.type, "digest": art.digest}

        def _emit() -> None:
            assert self._http is not None
            if self._ensure_remote_run():
                try:
                    self._http.add_event(self.project, self.id, "artifact_use", detail, step=step_now, time_ms=ts)
                except Exception:
                    pass

        self._enqueue_aux(_emit)

    # ------------------------------------------------------------------ alert, save, watch

    def alert(
        self,
        title: str,
        text: str,
        level: AlertLevel | str | None = None,
        wait_duration: int | float | datetime.timedelta = 300,
    ) -> bool:
        """Emits a rate-limited alert event (`POST /v1/projects/{p}/runs/{r}/events`)."""
        if self.disabled:
            return False
        wait_secs = wait_duration.total_seconds() if isinstance(wait_duration, datetime.timedelta) else float(wait_duration)
        level_str = level.value if isinstance(level, AlertLevel) else str(level or AlertLevel.INFO.value).upper()
        key = (title, level_str)
        with self._lock:
            now_mono = time.monotonic()
            last = self._alert_timestamps.get(key)
            if last is not None and wait_secs > 0 and (now_mono - last) < wait_secs:
                return False
            self._alert_timestamps[key] = now_mono
            step_now = self._step

        ts = _now_ms()
        detail = {"title": title, "text": text, "level": level_str}
        event_record = {"kind": "alert", "step": step_now, "time_ms": ts, "detail": detail}
        try:
            self.spool_dir.mkdir(parents=True, exist_ok=True)
            with open(self.spool_dir / "events.jsonl", "a", encoding="utf-8") as fh:
                fh.write(json.dumps(event_record, allow_nan=False) + "\n")
        except Exception:
            pass

        if self._http is not None:
            def _send_alert() -> None:
                assert self._http is not None
                if self._ensure_remote_run():
                    try:
                        self._http.add_event(
                            self.project,
                            self.id,
                            "alert",
                            detail,
                            step=step_now,
                            time_ms=ts,
                        )
                    except Exception:
                        pass

            self._enqueue_aux(_send_alert)
        return True

    def save(
        self,
        glob_str: str | os.PathLike[str],
        base_path: str | os.PathLike[str] | None = None,
        policy: str = "live",
    ) -> list[str]:
        """Saves matched file(s) into the run spool directory and queues blob upload."""
        _ = policy
        if self.disabled:
            return []
        pattern = os.fspath(glob_str)
        base = Path(base_path).resolve() if base_path is not None else Path.cwd().resolve()
        search = pattern if os.path.isabs(pattern) else str(base / pattern)
        matches = [Path(m) for m in sorted(glob_mod.glob(search, recursive=True)) if Path(m).is_file()]
        if not matches and Path(pattern).is_file():
            matches = [Path(pattern)]

        files_root = (self.spool_dir / "files").resolve()
        files_root.mkdir(parents=True, exist_ok=True)
        saved: list[str] = []
        for src in matches:
            src_resolved = src.resolve()
            try:
                rel = src_resolved.relative_to(base)
            except ValueError:
                rel = Path(src_resolved.name)
            dst = (files_root / rel).resolve()
            if not dst.is_relative_to(files_root):
                dst = files_root / src_resolved.name
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_resolved, dst)
            saved.append(str(dst))
            if self._http is not None:
                dst_copy = dst

                def _upload_saved(p: Path = dst_copy) -> None:
                    assert self._http is not None
                    self._ensure_remote_run()
                    try:
                        digest, _ = blake3_file(p)
                        self._http.upload_blob(self.project, p.read_bytes(), blake3_hex=digest)
                    except Exception:
                        pass

                self._enqueue_aux(_upload_saved)
        return saved

    def watch(
        self,
        models: Any,
        criterion: Any = None,
        log: str | None = "gradients",
        log_freq: int = 1000,
        idx: int | None = None,
        log_graph: bool = False,
    ) -> None:
        """Hooks into PyTorch (or duck-typed) models to log gradient and parameter histograms/norms."""
        _ = (criterion, log_graph)
        if self.disabled:
            return
        with self._lock:
            start_idx = idx if idx is not None else self._watched_model_count
            watcher = _ModelWatcher(self, models, log=log, log_freq=log_freq, idx=start_idx)
            self._watched_model_count = max(self._watched_model_count, start_idx + watcher.model_count)
            self._watchers.append(watcher)

    def unwatch(self, models: Any = None) -> None:
        _ = models
        with self._lock:
            for w in self._watchers:
                w.close()
            self._watchers.clear()

    # ------------------------------------------------------------------ flush, stats, finish

    def _sync_metadata_remote(self, *, state: str | None = None, timeout: float | None = None) -> None:
        if self._http is None:
            return
        if timeout is not None and timeout <= 0.0:
            return
        config_payload = self.config.as_dict() if self._config_dirty else None
        summary_payload = self.summary.to_trk_summary() if self._summary_dirty else None
        if config_payload is None and summary_payload is None and state is None:
            return
        try:
            self._http.patch_run(
                self.project,
                self.id,
                state=state,
                config=config_payload,
                summary=summary_payload,
                timeout=timeout,
            )
            self._config_dirty = False
            self._summary_dirty = False
        except ServerError as exc:
            if getattr(exc, "status", 0) == 404 and self._ensure_remote_run(timeout=timeout):
                try:
                    self._http.patch_run(
                        self.project,
                        self.id,
                        state=state,
                        config=config_payload,
                        summary=summary_payload,
                        timeout=timeout,
                    )
                    self._config_dirty = False
                    self._summary_dirty = False
                except Exception:
                    pass
        except Exception:
            pass

    def flush(self, timeout: float = 10.0) -> SyncStats | None:
        """Flushes any buffered partial step and waits up to `timeout` seconds for server ACK."""
        budget = _validate_timeout(timeout, "timeout")
        deadline = time.monotonic() + budget
        with self._lock:
            if self._pending_scalars or self._pending_media:
                prev_step = self._pending_step if self._pending_step is not None else self._step
                self._commit_pending()
                self._last_committed_step = max(self._last_committed_step, prev_step)
                self._step = max(self._step, prev_step + 1)

        if self._handle is None:
            return None
        stats = self._handle.flush(budget)
        self._drain_aux(deadline, stop=False)
        rem = max(0.0, deadline - time.monotonic())
        if os.getpid() == self._owner_pid and self._leader:
            self._sync_metadata_remote(timeout=min(rem, 5.0) if rem > 0 else 0.0)
        return stats

    def stats(self) -> SyncStats | None:
        """Returns current O(1) local WAL and cursor progress without touching the network."""
        if self._handle is None:
            return None
        return self._handle.stats()

    def close(self, timeout: float | None = None) -> SyncStats | None:
        """Drains pending records up to `timeout` and stops the uploader WITHOUT marking finished."""
        return self._shutdown(timeout=timeout, exit_code=0, mark_finished=False)

    def finish(
        self,
        exit_code: int = 0,
        quiet: bool | None = None,
        timeout: float | None = None,
    ) -> SyncStats | None:
        """Drains pending records up to `timeout`, syncs final config/summary, and finishes the run."""
        _ = quiet
        return self._shutdown(timeout=timeout, exit_code=exit_code, mark_finished=(exit_code == 0))

    def _shutdown(
        self,
        *,
        timeout: float | None,
        exit_code: int,
        mark_finished: bool,
    ) -> SyncStats | None:
        # Validate timeout BEFORE taking shutdown lock or mutating _finished so invalid args never
        # wedge the handle open.
        budget = self._finish_timeout if timeout is None else _validate_timeout(timeout, "timeout")
        is_owner = os.getpid() == self._owner_pid
        can_manage_run = is_owner and self._leader
        if not can_manage_run:
            # Forked children and non-leader ranks must never finish or overwrite leader run metadata.
            mark_finished = False

        # Serialize concurrent finish()/close()/atexit callers so a second caller waits for the
        # in-flight shutdown to complete and observes the real final SyncStats.
        with self._shutdown_lock:
            with self._lock:
                if self._finished:
                    return self._final_stats
                if self._pending_scalars or self._pending_media:
                    prev_step = self._pending_step if self._pending_step is not None else self._step
                    self._commit_pending()
                    self._last_committed_step = max(self._last_committed_step, prev_step)
                    self._step = max(self._step, prev_step + 1)
                self.unwatch()
                self._finished = True

            # Persist local snapshot of config, summary & step state in spool directory
            if not self.disabled and is_owner:
                try:
                    self.spool_dir.mkdir(parents=True, exist_ok=True)
                    _atomic_write_text(
                        self.spool_dir / "config.json",
                        json.dumps(self.config.as_dict(), indent=2, allow_nan=False),
                    )
                    _atomic_write_text(
                        self.spool_dir / "summary.json",
                        json.dumps(self.summary.as_dict(), indent=2, allow_nan=False),
                    )
                    _atomic_write_text(
                        self.spool_dir / "summary_trk.json",
                        json.dumps(self.summary.to_trk_summary(), indent=2, allow_nan=False),
                    )
                    _atomic_write_text(
                        self.spool_dir / "step.json",
                        json.dumps({"last_committed_step": self._last_committed_step, "step": self._step}),
                    )
                except Exception:
                    pass

            stats: SyncStats | None = None
            deadline = time.monotonic() + budget
            try:
                if self._handle is not None:
                    if self.mode == "online" and can_manage_run:
                        # Reserve a bounded slice of `budget` for the final metadata PATCH, and
                        # drain/stop BOTH workers BEFORE patching final state/config/summary so
                        # neither `_aux_thread` (e.g. Histogram -> POST /attempts) nor the Rust
                        # uploader can flip a terminal `failed` state back to `running`.
                        patch_reserve = min(budget * 0.25, 2.0) if budget > 0.1 else 0.0
                        worker_deadline = deadline - patch_reserve

                        aux_rem = max(0.0, worker_deadline - time.monotonic())
                        aux_deadline = time.monotonic() + aux_rem * 0.4
                        self._drain_aux(aux_deadline, stop=True)

                        handle_rem = max(0.0, worker_deadline - time.monotonic())
                        if exit_code != 0 or not mark_finished:
                            stats = self._handle.close(handle_rem)
                        else:
                            stats = self._handle.finish(handle_rem)

                        # Strictly respect `deadline` — never issue HTTP calls past `finish_timeout`.
                        patch_rem = max(0.0, deadline - time.monotonic())
                        if patch_rem > 0.0:
                            self._sync_metadata_remote(
                                state="failed" if exit_code != 0 else None,
                                timeout=patch_rem,
                            )
                    else:
                        aux_rem = max(0.0, deadline - time.monotonic())
                        aux_deadline = time.monotonic() + aux_rem * 0.4
                        self._drain_aux(aux_deadline, stop=True)
                        remaining = max(0.0, deadline - time.monotonic())
                        stats = self._handle.finish(remaining) if mark_finished else self._handle.close(remaining)
            finally:
                if self._handle is not None and not self._handle.is_closed:
                    with contextlib.suppress(Exception):
                        self._handle.close(0.0)
                self._final_stats = stats
                with _OPEN_RUNS_LOCK:
                    if self in _OPEN_RUNS:
                        _OPEN_RUNS.remove(self)
                if self._on_finish is not None and is_owner:
                    with contextlib.suppress(Exception):
                        self._on_finish(self)
            return stats

    def __enter__(self) -> Run:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Literal[False]:
        _ = (exc_val, exc_tb)
        if not self._leader or os.getpid() != self._owner_pid:
            self.close()
        else:
            self.finish(exit_code=1 if exc_type is not None else 0)
        return False

    def __repr__(self) -> str:
        return (
            f"Run(project={self.project!r}, id={self.id!r}, mode={self.mode!r}, "
            f"step={self._step}, finished={self._finished})"
        )


def init(
    *,
    project: str | None = None,
    name: str | None = None,
    id: str | None = None,
    entity: str | None = None,
    config: Mapping[str, Any] | Any = None,
    group: str | None = None,
    job_type: str | None = None,
    tags: str | Sequence[str] | None = None,
    notes: str | None = None,
    dir: str | os.PathLike[str] | None = None,
    spool_dir: str | os.PathLike[str] | None = None,
    mode: str | None = None,
    resume: bool | str | None = None,
    server: str | None = None,
    token: str | None = None,
    flush_interval: float = 1.0,
    finish_timeout: float = 10.0,
    max_batch_points: int = 8192,
    writer_label: str = "rank-0",
    client_attempt_token: str | None = None,
    leader: bool = True,
    fork_from: tuple[str, int] | str | None = None,
    fork_step: int | None = None,
    fork_pinned_snapshot: int | None = None,
    history_parent: Mapping[str, Any] | None = None,
    checkpoint_inputs: Sequence[Mapping[str, Any]] | None = None,
    capture_repro: bool = True,
    git_sha: str | None = None,
    git_dirty: bool | None = None,
    command: str | None = None,
    host_meta: Mapping[str, Any] | None = None,
    hardware_interval: float | None = None,
    local_gpu_idx: int = 0,
) -> Run:
    """Opens a new native `trk.Run` backed by `trk-client`'s WAL spool & background uploader."""
    return Run(
        project=project,
        name=name,
        id=id,
        entity=entity,
        config=config,
        group=group,
        job_type=job_type,
        tags=tags,
        notes=notes,
        dir=dir,
        spool_dir=spool_dir,
        mode=mode,
        resume=resume,
        server=server,
        token=token,
        flush_interval=flush_interval,
        finish_timeout=finish_timeout,
        max_batch_points=max_batch_points,
        writer_label=writer_label,
        client_attempt_token=client_attempt_token,
        leader=leader,
        fork_from=fork_from,
        fork_step=fork_step,
        fork_pinned_snapshot=fork_pinned_snapshot,
        history_parent=history_parent,
        checkpoint_inputs=checkpoint_inputs,
        capture_repro=capture_repro,
        git_sha=git_sha,
        git_dirty=git_dirty,
        command=command,
        host_meta=host_meta,
        hardware_interval=hardware_interval,
        local_gpu_idx=local_gpu_idx,
    )


def sync(
    spool_dir: str | os.PathLike[str],
    *,
    server: str | None = None,
    token: str | None = None,
    finish: bool = False,
    retry_rejected: bool = False,
    max_retries: int = 3,
) -> SyncStats:
    """Replays all unacknowledged records (and saved config/summary) from a local spool directory."""
    spool_path = Path(spool_dir)
    meta: dict[str, Any] = {}
    meta_file = spool_path / "meta.json"
    if meta_file.is_file():
        try:
            parsed = json.loads(meta_file.read_text(encoding="utf-8"))
            if isinstance(parsed, dict):
                meta = parsed
        except Exception:
            pass

    meta_server = meta.get("server") if isinstance(meta.get("server"), str) else None
    env_or_login_server = (
        _LOGIN_STATE.server
        or os.environ.get("TRK_SERVER")
        or os.environ.get("WANDB_BASE_URL")
    )
    # Let explicit `server` or login/env override the placeholder `http://127.0.0.1:8080` stored in
    # offline `meta.json`, while preserving an explicit non-default server recorded in `meta.json`.
    server_override = server
    if server_override is None and env_or_login_server and (
        meta_server is None or _normalize_server_url(meta_server) == DEFAULT_SERVER
    ):
        server_override = _normalize_server_url(env_or_login_server)

    effective_server = server_override or meta_server
    resolved_token = token
    if resolved_token is None and effective_server is not None:
        _, resolved_token = resolve_server_and_token(server=effective_server, token=None)

    stats = sync_spool(
        spool_path,
        server_override,
        resolved_token,
        max_retries=max_retries,
        mark_finished=finish,
        retry_rejected_metrics=retry_rejected,
    )

    # Also replay post-init config & summary snapshots written on offline finish().
    if effective_server and isinstance(meta.get("project"), str) and isinstance(meta.get("run_name"), str):
        cfg_file = spool_path / "config.json"
        sum_file = spool_path / "summary_trk.json"
        cfg_payload: dict[str, Any] | None = None
        sum_payload: dict[str, Any] | None = None
        try:
            if cfg_file.is_file():
                parsed_cfg = json.loads(cfg_file.read_text(encoding="utf-8"))
                if isinstance(parsed_cfg, dict) and parsed_cfg:
                    cfg_payload = parsed_cfg
            if sum_file.is_file():
                parsed_sum = json.loads(sum_file.read_text(encoding="utf-8"))
                if isinstance(parsed_sum, dict) and parsed_sum:
                    sum_payload = parsed_sum
            if cfg_payload is not None or sum_payload is not None:
                http = TrkHttpClient(effective_server, resolved_token, timeout=10.0)
                http.patch_run(meta["project"], meta["run_name"], config=cfg_payload, summary=sum_payload)
        except Exception:
            pass

    return stats
