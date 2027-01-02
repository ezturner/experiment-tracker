from __future__ import annotations

import atexit
import fnmatch
import glob as glob_mod
import json
import os
import re
import shutil
import threading
import time
import warnings
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from trk._errors import InvalidArgumentError, ServerError
from trk._flatten import (
    flatten_log_payload,
    generate_run_id,
    resolve_project_slug,
    to_json_safe,
)
from trk._http import TrkHttpClient
from trk._native import RunHandle, SyncStats, blake3_bytes, blake3_file, normalize_slug, sync_spool
from trk._types import AlertLevel, Artifact, ArtifactEntry, Config, Histogram, Image, Settings, Summary, Table
from trk.wandb._watch import _ModelWatcher

DEFAULT_SERVER = "http://127.0.0.1:8080"
_CREDENTIALS_PATH = Path.home() / ".trk" / "credentials.json"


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
    token: str | None = None


_LOGIN_STATE = _LoginState()
_OPEN_RUNS_LOCK = threading.Lock()
_OPEN_RUNS: list[Run] = []


def _atexit_finish_runs() -> None:
    with _OPEN_RUNS_LOCK:
        runs = list(_OPEN_RUNS)
    for run in runs:
        if not run.is_finished:
            try:
                run.finish(timeout=2.0)
            except Exception:
                pass


atexit.register(_atexit_finish_runs)


def _read_saved_credentials() -> dict[str, str]:
    try:
        if _CREDENTIALS_PATH.is_file():
            raw = json.loads(_CREDENTIALS_PATH.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                return {str(k): str(v) for k, v in raw.items() if isinstance(v, str)}
    except Exception:
        pass
    return {}


def _write_saved_credentials(server: str | None, token: str | None) -> None:
    try:
        existing = _read_saved_credentials()
        if server:
            existing["server"] = server
        if token:
            existing["token"] = token
        _CREDENTIALS_PATH.parent.mkdir(parents=True, exist_ok=True)
        _CREDENTIALS_PATH.write_text(json.dumps(existing, indent=2), encoding="utf-8")
        try:
            os.chmod(_CREDENTIALS_PATH, 0o600)
        except OSError:
            pass
    except Exception:
        pass


def resolve_server_and_token(
    server: str | None = None,
    token: str | None = None,
    settings: Mapping[str, Any] | None = None,
) -> tuple[str, str | None]:
    """Resolves server URL and bearer token from explicit args, settings, login(), env, or credentials."""
    saved = _read_saved_credentials()
    settings_url = settings.get("base_url") if settings else None
    settings_key = settings.get("api_key") if settings else None

    resolved_server = (
        server
        or settings_url
        or _LOGIN_STATE.server
        or os.environ.get("TRK_SERVER")
        or os.environ.get("WANDB_BASE_URL")
        or saved.get("server")
        or DEFAULT_SERVER
    )
    resolved_token = (
        token
        or settings_key
        or _LOGIN_STATE.token
        or os.environ.get("TRK_TOKEN")
        or os.environ.get("WANDB_API_KEY")
        or saved.get("token")
    )
    if resolved_token is not None and not resolved_token.strip():
        resolved_token = None
    return str(resolved_server).strip().rstrip("/"), resolved_token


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
    if host is not None:
        _LOGIN_STATE.server = host.strip().rstrip("/")
    if key is not None:
        _LOGIN_STATE.token = key.strip()
    if host is not None or key is not None:
        _write_saved_credentials(_LOGIN_STATE.server, _LOGIN_STATE.token)

    server, token = resolve_server_and_token()
    if verify:
        client = TrkHttpClient(server, token, timeout=float(timeout or 10))
        client.stats()
    return True


def _safe_filename(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("_")
    return cleaned[:100] or "item"


def _now_ms() -> int:
    return int(time.time() * 1000)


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
        tags: Sequence[str] | None = None,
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
        on_finish: Any = None,
    ) -> None:
        _ = (resume, reinit)
        self.settings = Settings(settings) if settings is not None else Settings()

        # Resolve mode: explicit arg > settings > WANDB_MODE / TRK_MODE > online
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
        env_group = os.environ.get("WANDB_RUN_GROUP")
        env_notes = os.environ.get("WANDB_NOTES")
        env_tags = os.environ.get("WANDB_TAGS")

        self.entity: str | None = entity if entity is not None else env_entity
        raw_project = project if project is not None else (env_project or "default")
        self.project: str = resolve_project_slug(raw_project, self.entity)

        raw_name = name if name is not None else env_name
        raw_id = id if id is not None else (raw_name if raw_name else generate_run_id())
        self.id: str = normalize_slug(str(raw_id))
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
        self._finish_timeout: float = float(self.settings.get("finish_timeout", finish_timeout))
        self._flush_interval: float = float(self.settings.get("flush_interval", flush_interval))
        self._on_finish = on_finish

        # Determine root directory & local spool directory
        base_dir_raw = dir or self.settings.get("root_dir") or os.environ.get("TRK_DIR") or os.environ.get("WANDB_DIR")
        self._root_dir = Path(base_dir_raw).resolve() if base_dir_raw else (Path.cwd() / ".trk").resolve()
        if spool_dir is not None:
            self.spool_dir = Path(spool_dir).resolve()
        else:
            self.spool_dir = self._root_dir / "runs" / self.project / self.id
        self.dir: str = str(self.spool_dir)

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
        self._step: int = 0
        self._last_committed_step: int = -1
        self._pending_step: int | None = None
        self._pending_scalars: dict[str, float] = {}
        self._pending_media: dict[str, Any] = {}
        self._metric_defs: dict[str, _MetricDefinition] = {}
        self._custom_step_values: dict[str, int] = {}

        # Alert rate limiting: (title, level) -> last_sent_monotonic
        self._alert_timestamps: dict[tuple[str, str], float] = {}

        # Auxiliary writers/schemas for histograms & media
        self._hist_attempt_id: int | None = None
        self._hist_writer_id: int | None = None
        self._hist_seq: int = 0
        self._hist_schema_cache: dict[tuple[float, ...], int] = {}
        self._run_ensured_remote: bool = False
        self._watchers: list[_ModelWatcher] = []

        self._finished: bool = False
        self._final_stats: SyncStats | None = None
        self._http: TrkHttpClient | None = (
            TrkHttpClient(self._server, self._token, timeout=10.0) if self.mode == "online" else None
        )
        self._handle: RunHandle | None = None

        if not self.disabled:
            config_json = json.dumps(self.config.as_dict(), allow_nan=False)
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
                writer_label=writer_label,
                client_attempt_token=client_attempt_token,
                offline=self.offline,
            )
            with _OPEN_RUNS_LOCK:
                _OPEN_RUNS.append(self)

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
            return f"{self.entity}/{self.project}/{self.id}"
        return f"{self.project}/{self.id}"

    @property
    def native_handle(self) -> RunHandle | None:
        return self._handle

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

        # Best-effort server interning for concrete (non-glob) metric names in online mode.
        if self._http is not None and not any(ch in name for ch in "*?["):
            spec: dict[str, Any] = {"name": name, "kind": "scalar", "clock": "step"}
            if unit is not None:
                spec["unit"] = unit
            if goal in ("minimize", "maximize"):
                spec["goal"] = goal
            if summary in ("last", "min", "max", "mean", "best"):
                spec["summary"] = summary
            if step_metric is not None:
                spec["step_metric"] = step_metric
            try:
                self._http.intern_metrics(self.project, [spec])
            except Exception:
                pass
        return defn

    def _match_metric_def(self, metric_name: str) -> _MetricDefinition | None:
        exact = self._metric_defs.get(metric_name)
        if exact is not None:
            return exact
        # Check glob patterns (longest pattern wins)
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

        Scalar writes append to the native Rust WAL spool and return immediately without
        blocking on the network.
        """
        _ = sync
        if self._finished:
            raise InvalidArgumentError("Cannot call log() on a finished run")
        if not isinstance(data, Mapping):
            raise TypeError(f"log() expects a mapping, got {type(data).__name__}")

        scalars, media, other = flatten_log_payload(data)

        # Update custom step metric values if present in this log call
        step_metric_names = {d.step_metric for d in self._metric_defs.values() if d.step_metric}
        for sm in step_metric_names:
            if sm in scalars:
                val = scalars[sm]
                if val == val and val >= 0:  # finite / non-NaN non-negative
                    try:
                        self._custom_step_values[sm] = int(val)
                    except OverflowError:
                        pass

        # Separate metrics bound to a custom step_metric from default-step scalars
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

        # Always emit custom-step metrics immediately at their custom x-axis step
        for custom_step, group_metrics in custom_step_groups.items():
            self._emit_scalars(custom_step, group_metrics, time_ms=time_ms)

        # Handle default-step scalars & media with partial/monotonic step semantics
        if step is None:
            effective_commit = True if commit is None else bool(commit)
            target_step = self._step
            self._pending_step = target_step
            self._pending_scalars.update(default_scalars)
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
            if step_int < self._last_committed_step:
                warnings.warn(
                    f"Step {step_int} is less than previous committed step {self._last_committed_step}; "
                    "ignoring out-of-order log.",
                    UserWarning,
                    stacklevel=2,
                )
                return
            if self._pending_step is not None and step_int > self._pending_step:
                prev_step = self._pending_step
                self._commit_pending(time_ms=time_ms)
                self._last_committed_step = max(self._last_committed_step, prev_step)

            self._pending_step = step_int
            self._pending_scalars.update(default_scalars)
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
            self._emit_scalars(step, scalars, time_ms=time_ms)
        if media:
            for key, obj in media.items():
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
        if self._finished:
            raise InvalidArgumentError("Cannot call log_wall_time() on a finished run")
        flat = {str(k): float(v) for k, v in metrics.items()}
        if self._handle is None:
            return 0
        return self._handle.log_wall_time(int(time_ms), flat)

    # ------------------------------------------------------------------ media & histograms

    def _ensure_remote_run(self) -> bool:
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
            )
            self._run_ensured_remote = True
            return True
        except Exception:
            return False

    def _ensure_histogram_writer(self) -> tuple[int, int] | None:
        if self._http is None:
            return None
        if self._hist_attempt_id is not None and self._hist_writer_id is not None:
            return self._hist_attempt_id, self._hist_writer_id
        if not self._ensure_remote_run():
            return None
        try:
            attempt_token = (
                self._handle.active_attempt_token if self._handle is not None else f"trk-hist-{self.id}"
            )
            att = self._http.create_attempt(self.project, self.id, client_attempt_token=attempt_token)
            attempt_id = int(att["attempt_id"])
            writer = self._http.create_writer(
                self.project,
                self.id,
                attempt_id,
                label="histogram",
                role="trainer",
            )
            self._hist_attempt_id = attempt_id
            self._hist_writer_id = int(writer["writer_id"])
            return self._hist_attempt_id, self._hist_writer_id
        except Exception:
            return None

    def _handle_media(self, step: int, key: str, obj: Any) -> None:
        if self.disabled:
            return
        if isinstance(obj, list):
            for idx, item in enumerate(obj):
                self._handle_media(step, f"{key}_{idx}", item)
            return
        if isinstance(obj, Histogram):
            self._log_histogram(step, key, obj)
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

    def _log_histogram(self, step: int, key: str, hist: Histogram) -> None:
        self._save_local_media_json("histograms", key, step, hist.to_json_dict())
        self.summary._set_auto(key, hist.to_json_dict())
        if self._http is None:
            return
        writer_info = self._ensure_histogram_writer()
        if writer_info is None:
            return
        attempt_id, writer_id = writer_info
        try:
            edges_key = tuple(hist.bins)
            schema_id = self._hist_schema_cache.get(edges_key)
            if schema_id is None:
                resp = self._http.register_schema(self.project, self.id, hist.to_schema_spec())
                schema_id = int(resp["schema_id"])
                self._hist_schema_cache[edges_key] = schema_id
            self._hist_seq += 1
            batch = {
                "attempt": attempt_id,
                "writer": writer_id,
                "seq": self._hist_seq,
                "fixed_counts": [
                    {
                        "metric": key,
                        "step": step,
                        "time_ms": _now_ms(),
                        "schema_id": schema_id,
                        "counts": hist.histogram,
                    }
                ],
            }
            self._http.append_json_batch(self.project, self.id, batch)
        except Exception:
            # Never fail training due to histogram schema/upload errors.
            pass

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
        if self._http is None:
            return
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
                        "columns": list(table.columns),
                        "nrows": len(table),
                        "blake3": digest,
                        "size": len(raw),
                    },
                    step=step,
                    time_ms=_now_ms(),
                )
            except Exception:
                pass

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
                    time_ms=_now_ms(),
                )
            except Exception:
                pass

    # ------------------------------------------------------------------ artifacts

    def _project_artifact_store(self) -> Path:
        return self._root_dir / "artifacts" / self.project

    def log_artifact(
        self,
        artifact_or_path: Artifact | str | os.PathLike[str],
        name: str | None = None,
        type: str | None = None,
        aliases: Sequence[str] | None = None,
    ) -> Artifact:
        """Logs an `Artifact` (or local file/dir) with content-addressed BLAKE3 blobs."""
        if isinstance(artifact_or_path, Artifact):
            artifact = artifact_or_path
            if name is not None:
                artifact.name = name
            if type is not None:
                artifact.type = type
        else:
            p = Path(artifact_or_path)
            art_name = name or p.stem or p.name
            art_type = type or "dataset"
            artifact = Artifact(name=art_name, type=art_type)
            if p.is_dir():
                artifact.add_dir(p)
            else:
                artifact.add_file(p)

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

        # 1. Persist locally in content-addressed project store so use_artifact() works offline or
        #    when the server does not yet implement /v1/projects/{p}/artifacts.
        store_dir = self._project_artifact_store()
        blobs_dir = store_dir / "blobs"
        manifests_dir = store_dir / "manifests" / _safe_filename(artifact.name)
        blobs_dir.mkdir(parents=True, exist_ok=True)
        manifests_dir.mkdir(parents=True, exist_ok=True)

        index_path = store_dir / "index.json"
        index: dict[str, Any] = {}
        if index_path.is_file():
            try:
                index = json.loads(index_path.read_text(encoding="utf-8"))
            except Exception:
                index = {}

        art_idx = index.setdefault(artifact.name, {"versions": [], "aliases": {}})
        version = artifact.version or f"v{len(art_idx['versions'])}"

        for entry in artifact.files():
            if entry.ref is None and entry.local_path and Path(entry.local_path).is_file():
                blob_dst = blobs_dir / entry.digest
                if not blob_dst.exists():
                    shutil.copy2(entry.local_path, blob_dst)

        # 2. Attempt remote blob upload + artifact registration per spec/api.md (graceful on 404/501)
        remote_version: str | None = None
        if self._http is not None:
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
                    remote_version = str(resp["version"])
            except Exception:
                pass
            if self._ensure_remote_run():
                try:
                    self._http.add_event(
                        self.project,
                        self.id,
                        "artifact",
                        {
                            "name": artifact.name,
                            "type": artifact.type,
                            "version": remote_version or version,
                            "aliases": artifact.aliases,
                            "digest": artifact.digest,
                            "size": artifact.size,
                            "files": len(artifact.files()),
                        },
                        step=self._step,
                        time_ms=_now_ms(),
                    )
                except Exception:
                    pass

        artifact.version = remote_version or version
        artifact._local_store_dir = store_dir
        artifact._state = "COMMITTED"

        manifest = artifact.manifest
        manifest["version_label"] = artifact.version
        manifest["producer_run"] = self.id
        (manifests_dir / f"{artifact.version}.json").write_text(
            json.dumps(manifest, indent=2, allow_nan=False), encoding="utf-8"
        )
        if artifact.version not in art_idx["versions"]:
            art_idx["versions"].append(artifact.version)
        for alias in artifact.aliases:
            art_idx["aliases"][alias] = artifact.version
        index_path.write_text(json.dumps(index, indent=2), encoding="utf-8")

        return artifact

    def use_artifact(
        self,
        artifact_or_name: Artifact | str,
        type: str | None = None,
        aliases: Sequence[str] | None = None,
        use_as: str | None = None,
    ) -> Artifact:
        """Declares an artifact as an input to this run and returns a downloadable `Artifact`."""
        _ = aliases
        if isinstance(artifact_or_name, Artifact):
            artifact_or_name.use_as = use_as
            return artifact_or_name

        spec = str(artifact_or_name)
        if ":" in spec:
            art_name, ver_or_alias = spec.rsplit(":", 1)
        else:
            art_name, ver_or_alias = spec, "latest"

        # 1. Try remote GET /v1/projects/{p}/artifacts/{name}/{version_or_alias}
        if self._http is not None:
            try:
                remote = self._http.get_artifact(self.project, art_name, ver_or_alias)
                if isinstance(remote, dict):
                    art = Artifact(
                        name=str(remote.get("name", art_name)),
                        type=str(remote.get("type", type or "dataset")),
                        description=remote.get("description"),
                        metadata=dict(remote.get("metadata") or {}),
                        aliases=list(remote.get("aliases") or []),
                        version=str(remote.get("version", ver_or_alias)),
                        use_as=use_as,
                    )
                    art._project = self.project
                    art._client = self._http
                    art._local_store_dir = self._project_artifact_store()
                    art._state = "COMMITTED"
                    raw_files = remote.get("files") or remote.get("contents") or []
                    if isinstance(raw_files, dict):
                        raw_files = list(raw_files.values())
                    for item in raw_files:
                        if isinstance(item, dict) and "path" in item:
                            entry = ArtifactEntry(
                                path=str(item["path"]),
                                digest=str(item.get("digest", "")),
                                size=int(item.get("size", 0)),
                                ref=item.get("ref"),
                                content_type=str(item.get("content_type", "application/octet-stream")),
                            )
                            art._entries[entry.path] = entry
                    self._record_artifact_use_event(art)
                    return art
            except Exception:
                pass

        # 2. Fall back to local content-addressed artifact cache
        store_dir = self._project_artifact_store()
        index_path = store_dir / "index.json"
        if index_path.is_file():
            index = json.loads(index_path.read_text(encoding="utf-8"))
            art_idx = index.get(art_name)
            if isinstance(art_idx, dict):
                resolved_ver = art_idx.get("aliases", {}).get(ver_or_alias, ver_or_alias)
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
                    art._project = self.project
                    art._client = self._http
                    art._local_store_dir = store_dir
                    art._state = "COMMITTED"
                    for logical, item in (manifest.get("contents") or {}).items():
                        art._entries[logical] = ArtifactEntry(
                            path=str(item["path"]),
                            digest=str(item["digest"]),
                            size=int(item.get("size", 0)),
                            ref=item.get("ref"),
                            content_type=str(item.get("content_type", "application/octet-stream")),
                        )
                    self._record_artifact_use_event(art)
                    return art

        raise FileNotFoundError(f"Artifact {artifact_or_name!r} not found in project {self.project!r}")

    def _record_artifact_use_event(self, art: Artifact) -> None:
        if self._http is not None and self._ensure_remote_run():
            try:
                self._http.add_event(
                    self.project,
                    self.id,
                    "artifact_use",
                    {"name": art.name, "version": art.version, "type": art.type, "digest": art.digest},
                    step=self._step,
                    time_ms=_now_ms(),
                )
            except Exception:
                pass

    # ------------------------------------------------------------------ alert, save, watch

    def alert(
        self,
        title: str,
        text: str,
        level: AlertLevel | str | None = None,
        wait_duration: int | float = 300,
    ) -> bool:
        """Emits a rate-limited alert event (`POST /v1/projects/{p}/runs/{r}/events`).

        Returns `True` if the alert was emitted, or `False` if suppressed by `wait_duration` or
        disabled mode.
        """
        if self.disabled:
            return False
        level_str = level.value if isinstance(level, AlertLevel) else str(level or AlertLevel.INFO.value).upper()
        key = (title, level_str)
        now_mono = time.monotonic()
        last = self._alert_timestamps.get(key)
        if last is not None and wait_duration > 0 and (now_mono - last) < wait_duration:
            return False
        self._alert_timestamps[key] = now_mono

        detail = {"title": title, "text": text, "level": level_str}
        event_record = {"kind": "alert", "step": self._step, "time_ms": _now_ms(), "detail": detail}
        try:
            self.spool_dir.mkdir(parents=True, exist_ok=True)
            with open(self.spool_dir / "events.jsonl", "a", encoding="utf-8") as fh:
                fh.write(json.dumps(event_record, allow_nan=False) + "\n")
        except Exception:
            pass

        if self._http is not None and self._ensure_remote_run():
            try:
                self._http.add_event(
                    self.project,
                    self.id,
                    "alert",
                    detail,
                    step=self._step,
                    time_ms=event_record["time_ms"],
                )
            except Exception:
                pass
        return True

    def save(
        self,
        glob_str: str | os.PathLike[str],
        base_path: str | os.PathLike[str] | None = None,
        policy: str = "live",
    ) -> list[str]:
        """Saves matched file(s) into the run spool directory and attempts blob upload."""
        _ = policy
        if self.disabled:
            return []
        pattern = os.fspath(glob_str)
        base = Path(base_path).resolve() if base_path is not None else Path.cwd().resolve()
        search = pattern if os.path.isabs(pattern) else str(base / pattern)
        matches = [Path(m) for m in sorted(glob_mod.glob(search, recursive=True)) if Path(m).is_file()]
        if not matches and Path(pattern).is_file():
            matches = [Path(pattern)]

        files_root = self.spool_dir / "files"
        files_root.mkdir(parents=True, exist_ok=True)
        saved: list[str] = []
        for src in matches:
            src_resolved = src.resolve()
            try:
                rel = src_resolved.relative_to(base)
            except ValueError:
                rel = Path(src_resolved.name)
            dst = files_root / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_resolved, dst)
            saved.append(str(dst))
            if self._http is not None:
                try:
                    digest, _ = blake3_file(dst)
                    self._http.upload_blob(self.project, dst.read_bytes(), blake3_hex=digest)
                except Exception:
                    pass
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
        watcher = _ModelWatcher(self, models, log=log, log_freq=log_freq, idx=idx)
        self._watchers.append(watcher)

    def unwatch(self, models: Any = None) -> None:
        _ = models
        for w in self._watchers:
            w.close()
        self._watchers.clear()

    # ------------------------------------------------------------------ flush, stats, finish

    def _sync_metadata_remote(self, *, state: str | None = None) -> None:
        if self._http is None:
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
            )
            self._config_dirty = False
            self._summary_dirty = False
        except ServerError as exc:
            if getattr(exc, "status", 0) == 404 and self._ensure_remote_run():
                try:
                    self._http.patch_run(
                        self.project,
                        self.id,
                        state=state,
                        config=config_payload,
                        summary=summary_payload,
                    )
                    self._config_dirty = False
                    self._summary_dirty = False
                except Exception:
                    pass
        except Exception:
            pass

    def flush(self, timeout: float = 10.0) -> SyncStats | None:
        """Flushes any buffered partial step and waits up to `timeout` seconds for server ACK."""
        if self._pending_scalars or self._pending_media:
            prev_step = self._pending_step if self._pending_step is not None else self._step
            self._commit_pending()
            self._last_committed_step = max(self._last_committed_step, prev_step)
            self._step = max(self._step, prev_step + 1)

        if self._handle is None:
            return None
        stats = self._handle.flush(timeout)
        self._sync_metadata_remote()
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
        if self._finished:
            return self._final_stats

        # Commit any buffered partial step before draining
        if self._pending_scalars or self._pending_media:
            prev_step = self._pending_step if self._pending_step is not None else self._step
            self._commit_pending()
            self._last_committed_step = max(self._last_committed_step, prev_step)
            self._step = max(self._step, prev_step + 1)

        self.unwatch()
        self._finished = True
        budget = self._finish_timeout if timeout is None else float(timeout)

        # Persist local snapshot of config & summary in spool directory
        if not self.disabled:
            try:
                self.spool_dir.mkdir(parents=True, exist_ok=True)
                (self.spool_dir / "summary.json").write_text(
                    json.dumps(self.summary.as_dict(), indent=2, allow_nan=False), encoding="utf-8"
                )
            except Exception:
                pass

        stats: SyncStats | None = None
        if self._handle is not None:
            deadline = time.monotonic() + budget
            if self.mode == "online":
                # Flush first so the run exists on the server before patching summary/config.
                stats = self._handle.flush(budget)
                if exit_code != 0:
                    self._sync_metadata_remote(state="failed")
                    remaining = max(0.0, deadline - time.monotonic())
                    stats = self._handle.close(remaining)
                else:
                    self._sync_metadata_remote()
                    remaining = max(0.0, deadline - time.monotonic())
                    stats = self._handle.finish(remaining) if mark_finished else self._handle.close(remaining)
            else:
                stats = self._handle.finish(budget) if mark_finished else self._handle.close(budget)

        self._final_stats = stats
        with _OPEN_RUNS_LOCK:
            if self in _OPEN_RUNS:
                _OPEN_RUNS.remove(self)
        if self._on_finish is not None:
            try:
                self._on_finish(self)
            except Exception:
                pass
        return stats

    def __enter__(self) -> Run:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Literal[False]:
        _ = (exc_val, exc_tb)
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
    tags: Sequence[str] | None = None,
    notes: str | None = None,
    dir: str | os.PathLike[str] | None = None,
    spool_dir: str | os.PathLike[str] | None = None,
    mode: str | None = None,
    server: str | None = None,
    token: str | None = None,
    flush_interval: float = 1.0,
    finish_timeout: float = 10.0,
    max_batch_points: int = 8192,
    writer_label: str = "rank-0",
    client_attempt_token: str | None = None,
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
        server=server,
        token=token,
        flush_interval=flush_interval,
        finish_timeout=finish_timeout,
        max_batch_points=max_batch_points,
        writer_label=writer_label,
        client_attempt_token=client_attempt_token,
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
    """Replays all unacknowledged records from a local spool directory to a `trk` server."""
    resolved_server = server
    resolved_token = token
    if resolved_token is None:
        _, resolved_token = resolve_server_and_token(server=server, token=None)
    return sync_spool(
        spool_dir,
        resolved_server,
        resolved_token,
        max_retries=max_retries,
        mark_finished=finish,
        retry_rejected_metrics=retry_rejected,
    )
