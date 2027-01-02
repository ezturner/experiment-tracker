"""Read/write Python query & management API (`trk.Api` and `trk.wandb.Api`)."""

from __future__ import annotations

import io
import math
from collections.abc import Iterator, Mapping, Sequence
from typing import Any

from trk._errors import InvalidArgumentError, ServerError
from trk._flatten import resolve_project_slug
from trk._http import TrkHttpClient
from trk._native import check_slug

_VALID_FORMATS = frozenset({"records", "bytes", "pyarrow", "polars", "pandas"})
_I64_MAX = (1 << 63) - 1
_I64_MIN_SAFE = -(1 << 62)
_SCAN_STEP_CHUNK = 50_000


def _decode_trk_float(value: Any) -> Any:
    """Decodes `trk_core::float` JSON sentinel strings (`'NaN'`, `'Infinity'`, `'-Infinity'`) to Python floats."""
    if isinstance(value, str):
        if value == "NaN":
            return float("nan")
        if value == "Infinity":
            return float("inf")
        if value == "-Infinity":
            return float("-inf")
    return value


def _summary_values_equal(a: Any, b: Any) -> bool:
    if isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b):
        return True
    return bool(a == b)


def _resolve_project_path(path: str) -> str:
    parts = [p for p in path.strip("/").split("/") if p]
    if len(parts) == 1:
        project = resolve_project_slug(parts[0], None)
    elif len(parts) == 2:
        project = resolve_project_slug(parts[1], parts[0])
    else:
        raise InvalidArgumentError(f"Expected 'project' or 'entity/project', got {path!r}")
    check_slug("project", project)
    return project


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _decode_arrow_ipc(raw: bytes, as_format: str) -> Any:
    """Converts Arrow IPC bytes into `pyarrow`, `polars`, `pandas`, or Python `records`."""
    fmt = as_format.strip().lower()
    if fmt == "bytes":
        return raw
    if fmt == "polars":
        try:
            import polars as pl  # type: ignore[import-not-found]
        except ImportError as exc:
            raise ImportError("as_format='polars' requires `polars` to be installed") from exc
        return pl.read_ipc(io.BytesIO(raw))

    try:
        import pyarrow.ipc as pa_ipc  # type: ignore[import-not-found]
    except ImportError as exc:
        raise ImportError(f"Decoding Arrow IPC with as_format={fmt!r} requires `pyarrow`") from exc

    table = pa_ipc.open_file(io.BytesIO(raw)).read_all()
    if fmt == "pyarrow":
        return table
    if fmt == "pandas":
        return table.to_pandas()
    if fmt == "records":
        return table.to_pylist()
    raise InvalidArgumentError(f"Unknown as_format {as_format!r}; expected 'records', 'pyarrow', 'polars', 'pandas', or 'bytes'")


def _rows_to_format(columns: list[str], rows: list[Any], as_format: str, *, decode_value_col: bool = False) -> Any:
    fmt = as_format.strip().lower()
    records: list[dict[str, Any]] = []
    for row in rows:
        rec = dict(row) if isinstance(row, Mapping) else dict(zip(columns, row, strict=False))
        if decode_value_col:
            if "value" in rec:
                val = _decode_trk_float(rec["value"])
                if val is None and rec.get("is_nan") is True:
                    val = float("nan")
                rec["value"] = val
        records.append(rec)
    if fmt == "records":
        return records
    if fmt == "pandas":
        import pandas as pd  # type: ignore[import-not-found]

        return pd.DataFrame(records, columns=columns)
    if fmt == "polars":
        import polars as pl  # type: ignore[import-not-found]

        return pl.DataFrame(records)
    if fmt == "pyarrow":
        import pyarrow as pa  # type: ignore[import-not-found]

        return pa.Table.from_pylist(records)
    raise InvalidArgumentError(f"Unknown as_format {as_format!r}")


class ApiRun:
    """Mutable handle to a persisted `trk` run (compatible with `wandb.Api().run(...)`)."""

    def __init__(self, api: Api, project: str, name: str, detail: dict[str, Any] | None = None) -> None:
        self._api = api
        self.project: str = project
        self.id: str = name
        self.name: str = name
        self._detail: dict[str, Any] = {}
        self.config: dict[str, Any] = {}
        self.summary: dict[str, Any] = {}
        self._loaded_summary: dict[str, Any] = {}
        self.tags: list[str] = []
        self.notes: str | None = None
        self.group: str | None = None
        self.display_name: str | None = None
        self.state: str = "unknown"
        self.stop_requested: bool = False
        self._metrics_meta: list[dict[str, Any]] = []
        self._files_meta: list[dict[str, Any]] = []
        if detail is not None:
            self._load_detail(detail)
        else:
            self.reload()

    def _load_detail(self, detail: dict[str, Any]) -> None:
        self._detail = detail
        run_obj = detail.get("run") if isinstance(detail.get("run"), dict) else detail
        if isinstance(run_obj, dict):
            self.id = str(run_obj.get("name") or self.id)
            self.name = str(run_obj.get("display_name") or run_obj.get("name") or self.name)
            self.display_name = run_obj.get("display_name")
            self.state = str(run_obj.get("state") or self.state)
            self.notes = run_obj.get("notes")
            self.group = run_obj.get("group")
            self.stop_requested = bool(run_obj.get("stop_requested", False))
            raw_tags = run_obj.get("tags")
            self.tags = [str(t) for t in raw_tags] if isinstance(raw_tags, list) else []
            raw_cfg = run_obj.get("config")
            self.config = dict(raw_cfg) if isinstance(raw_cfg, dict) else {}
            raw_sum = run_obj.get("summary")
            if isinstance(raw_sum, dict):
                flat_sum: dict[str, Any] = {}
                for k, v in raw_sum.items():
                    if isinstance(v, dict):
                        if "sum" in v and v["sum"] is not None:
                            flat_sum[k] = _decode_trk_float(v["sum"])
                        elif "lst" in v:
                            flat_sum[k] = _decode_trk_float(v["lst"])
                        elif "last" in v:
                            flat_sum[k] = _decode_trk_float(v["last"])
                        else:
                            flat_sum[k] = v
                    else:
                        flat_sum[k] = _decode_trk_float(v)
                self.summary = flat_sum
                self._loaded_summary = dict(flat_sum)
            else:
                self.summary = {}
                self._loaded_summary = {}
        self._metrics_meta = list(detail.get("metrics", [])) if isinstance(detail.get("metrics"), list) else []
        self._files_meta = list(detail.get("files", [])) if isinstance(detail.get("files"), list) else []

    def reload(self) -> ApiRun:
        detail = self._api._http.get_run(self.project, self.id)
        self._load_detail(detail)
        return self

    def update(self) -> ApiRun:
        """Persists mutated `tags`, `notes`, `group`, `display_name`, `config`, and `summary`."""
        encoded_summary: dict[str, Any] = {}
        for k, v in self.summary.items():
            # Never stamp `sum` overrides onto untouched live `lst` metrics when only tags/notes changed.
            if k in self._loaded_summary and _summary_values_equal(self._loaded_summary[k], v):
                continue
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                encoded_summary[k] = {"sum": float(v)}
            elif isinstance(v, dict):
                encoded_summary[k] = v
        self._api._http.patch_run(
            self.project,
            self.id,
            display_name=self.display_name,
            group=self.group,
            tags=list(self.tags),
            notes=self.notes,
            config=dict(self.config),
            summary=encoded_summary or None,
        )
        return self.reload()

    def stop(self, *, reason: str | None = None) -> dict[str, Any]:
        resp = self._api.stop(self.project, self.id, reason=reason)
        self.stop_requested = bool(resp.get("stop_requested", True))
        return resp

    def delete(self, *, force_detach: bool = False) -> dict[str, Any]:
        return self._api._http.delete_run(self.project, self.id, force_detach=force_detach)

    def health(self) -> dict[str, Any]:
        return self._api.health(self.project, self.id)

    def logs(
        self,
        *,
        attempt: int | None = None,
        writer: str | None = None,
        stream: str | None = None,
        after_seq: int | None = None,
        tail: int = 200,
        q: str | None = None,
    ) -> dict[str, Any]:
        return self._api.logs(
            self.project,
            self.id,
            attempt=attempt,
            writer=writer,
            stream=stream,
            after_seq=after_seq,
            tail=tail,
            q=q,
        )

    def files(self) -> list[dict[str, Any]]:
        self.reload()
        return list(self._files_meta)

    def download_file(self, name: str) -> bytes:
        return self._api._http.get_run_file(self.project, self.id, name)

    def traces(self) -> list[dict[str, Any]]:
        return self._api._http.list_traces(self.project, self.id)

    def rollouts(self, *, step: int | None = None) -> list[dict[str, Any]]:
        return self._api._http.list_rollouts(self.project, self.id, step=step)

    def _scan_metric_window(
        self,
        metric_name: str,
        step_range: list[int] | None,
    ) -> list[dict[str, Any]]:
        """Scans one metric over `step_range`, adaptively bisecting on HTTP 413 (`TooLarge`)."""
        q: dict[str, Any] = {"kind": "scan", "metric": metric_name, "view": "lineage"}
        if step_range is not None:
            q["step_range"] = step_range
        try:
            res = self._api._http.query_run_json(self.project, self.id, q)
            return [r for r in res.get("rows", []) if isinstance(r, Mapping)]
        except ServerError as exc:
            status = getattr(exc, "status", 0)
            if status == 404:
                return []
            if status == 413 and step_range is not None and (step_range[1] - step_range[0]) > 1:
                mid = step_range[0] + (step_range[1] - step_range[0]) // 2
                left = self._scan_metric_window(metric_name, [step_range[0], mid])
                right = self._scan_metric_window(metric_name, [mid, step_range[1]])
                return left + right
            raise

    def scan_history(
        self,
        keys: Sequence[str] | None = None,
        *,
        min_step: int | None = None,
        max_step: int | None = None,
        page_size: int = 1000,
    ) -> Iterator[dict[str, Any]]:
        """Yields step-keyed scalar history rows for this run (compatible with `wandb.Api`)."""
        _ = page_size
        if keys:
            metric_names = [str(k) for k in keys]
        else:
            if not self._metrics_meta:
                self.reload()
            metric_names = [
                str(m["name"])
                for m in self._metrics_meta
                if isinstance(m, Mapping) and m.get("kind") == "scalar" and isinstance(m.get("name"), str)
            ]
        if min_step is not None and max_step is not None and int(min_step) > int(max_step):
            return

        # Build bounded half-open [start, end) step windows so >100k-step runs paginate cleanly.
        run_obj = self._detail.get("run") if isinstance(self._detail.get("run"), dict) else {}
        known_last = run_obj.get("last_step") if isinstance(run_obj, dict) else None
        windows: list[list[int] | None] = []
        if min_step is not None and max_step is not None:
            lo, hi = int(min_step), int(max_step) + 1
            for start in range(lo, hi, _SCAN_STEP_CHUNK):
                windows.append([start, min(start + _SCAN_STEP_CHUNK, hi)])
        elif min_step is not None:
            if int(min_step) >= _I64_MAX:
                return
            if isinstance(known_last, int) and known_last >= int(min_step):
                lo, hi = int(min_step), known_last + 1
                for start in range(lo, hi, _SCAN_STEP_CHUNK):
                    windows.append([start, min(start + _SCAN_STEP_CHUNK, hi)])
            else:
                windows.append([int(min_step), _I64_MAX])
        elif max_step is not None:
            if int(max_step) < _I64_MIN_SAFE:
                return
            lo, hi = (0 if int(max_step) >= 0 else _I64_MIN_SAFE), int(max_step) + 1
            if hi - lo > _SCAN_STEP_CHUNK:
                for start in range(lo, hi, _SCAN_STEP_CHUNK):
                    windows.append([start, min(start + _SCAN_STEP_CHUNK, hi)])
            else:
                windows.append([_I64_MIN_SAFE, hi])
        elif isinstance(known_last, int) and known_last >= _SCAN_STEP_CHUNK:
            hi = known_last + 1
            for start in range(0, hi, _SCAN_STEP_CHUNK):
                windows.append([start, min(start + _SCAN_STEP_CHUNK, hi)])
        else:
            windows.append(None)

        by_step: dict[Any, dict[str, Any]] = {}
        for metric_name in metric_names:
            for win in windows:
                rows = self._scan_metric_window(metric_name, win)
                for row in rows:
                    step_val = row.get("step")
                    val = _decode_trk_float(row.get("value"))
                    if val is None and row.get("is_nan") is True:
                        val = float("nan")
                    if min_step is not None and (step_val is None or step_val < min_step):
                        continue
                    if max_step is not None and (step_val is None or step_val > max_step):
                        continue
                    entry = by_step.setdefault(step_val, {"_step": step_val})
                    entry[metric_name] = val
        for step_key in sorted(by_step, key=lambda s: (-1 if s is None else s)):
            yield by_step[step_key]

    def history(
        self,
        *,
        keys: Sequence[str] | None = None,
        samples: int | None = None,
        pandas: bool = False,
    ) -> Any:
        rows = list(self.scan_history(keys=keys))
        if samples is not None and samples > 0 and len(rows) > samples:
            stride = max(1, len(rows) // samples)
            rows = rows[::stride][:samples]
        if pandas:
            import pandas as pd  # type: ignore[import-not-found]

            return pd.DataFrame(rows)
        return rows

    def __repr__(self) -> str:
        return f"ApiRun(project={self.project!r}, id={self.id!r}, state={self.state!r})"


class Api:
    """Client for reading & managing `trk` runs, metrics (Arrow/SQL), logs, health, and artifacts."""

    def __init__(
        self,
        overrides: Mapping[str, Any] | None = None,
        *,
        server: str | None = None,
        token: str | None = None,
        api_key: str | None = None,
        timeout: float = 15.0,
    ) -> None:
        from trk._run import resolve_server_and_token

        settings_map = dict(overrides) if overrides is not None else None
        resolved_server, resolved_token = resolve_server_and_token(
            server=server,
            token=token if token is not None else api_key,
            settings=settings_map,
        )
        self.server = resolved_server
        self._http = TrkHttpClient(resolved_server, resolved_token, timeout=timeout)

    def projects(self) -> list[dict[str, Any]]:
        resp = self._http.list_projects()
        if isinstance(resp, list):
            return resp
        return list(resp.get("projects", []))

    def runs(
        self,
        path: str,
        *,
        filters: Mapping[str, Any] | None = None,
        order: str | None = None,
        per_page: int = 200,
    ) -> list[ApiRun]:
        """Lists runs in `project` (accepting `'project'` or `'entity/project'`)."""
        project = _resolve_project_path(path)
        limit = int(per_page)
        if limit < 0:
            raise InvalidArgumentError(f"per_page must be >= 0, got {per_page}")
        where_parts: list[str] = []
        if filters:
            for k, v in filters.items():
                if k == "state":
                    if not isinstance(v, str):
                        raise InvalidArgumentError("filters['state'] must be a string")
                    where_parts.append(f"state = {_sql_literal(v)}")
                elif k == "group":
                    if not isinstance(v, str):
                        raise InvalidArgumentError("filters['group'] must be a string")
                    where_parts.append(f"\"group\" = {_sql_literal(v)}")
                else:
                    raise InvalidArgumentError(
                        f"Unsupported filter key {k!r}; supported filters are 'state' and 'group'"
                    )
        where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
        order_sql = " ORDER BY created_ms DESC"
        if order:
            col = order.lstrip("+-")
            direction = "ASC" if order.startswith("+") else "DESC"
            col_map = {
                "created_at": "created_ms",
                "created_ms": "created_ms",
                "name": "name",
                "state": "state",
            }
            if col not in col_map:
                raise InvalidArgumentError(f"Unsupported order column {col!r}")
            order_sql = f" ORDER BY {col_map[col]} {direction}"
        sql = f"SELECT name FROM runs{where_sql}{order_sql} LIMIT {limit}"
        res = self._http.query_sql(sql, project=project)
        out: list[ApiRun] = []
        for row in res.get("rows", []):
            rname = row.get("name") if isinstance(row, Mapping) else (row[0] if row else None)
            if isinstance(rname, str):
                out.append(ApiRun(self, project, rname))
        return out

    def run(self, path_or_project: str, run_name: str | None = None) -> ApiRun:
        """Fetches a run by `(project, run_name)`, `'project/run'`, or `'entity/project/run'`."""
        if run_name is not None:
            project = _resolve_project_path(path_or_project)
            rname = run_name
        else:
            parts = [p for p in path_or_project.strip("/").split("/") if p]
            if len(parts) == 2:
                project = resolve_project_slug(parts[0], None)
                rname = parts[1]
            elif len(parts) == 3:
                project = resolve_project_slug(parts[1], parts[0])
                rname = parts[2]
            else:
                raise InvalidArgumentError(
                    f"Expected 'project/run' or 'entity/project/run', got {path_or_project!r}"
                )
        check_slug("project", project)
        check_slug("run", rname)
        return ApiRun(self, project, rname)

    def query(self, project: str, run: str, query: dict[str, Any], *, as_format: str = "bytes") -> Any:
        raw = self._http.query_run(project, run, query)
        return _decode_arrow_ipc(raw, as_format)

    def scan(
        self,
        project: str,
        run: str,
        metric: str,
        *,
        view: str = "lineage",
        as_format: str = "records",
    ) -> Any:
        """Scans one metric series; uses Arrow IPC for `pyarrow`/`polars`/`pandas` or JSON fallback."""
        fmt = as_format.strip().lower()
        if fmt not in _VALID_FORMATS:
            raise InvalidArgumentError(
                f"Unknown as_format {as_format!r}; expected one of {sorted(_VALID_FORMATS)}"
            )
        if fmt in ("bytes", "pyarrow", "polars", "pandas"):
            raw = self._http.query_run(project, run, {"kind": "scan", "metric": metric, "view": view})
            return _decode_arrow_ipc(raw, fmt)
        # Pure-stdlib records path (works even without pyarrow installed).
        res = self._http.query_run_json(project, run, {"kind": "scan", "metric": metric, "view": view})
        return _rows_to_format(res.get("columns", []), res.get("rows", []), "records", decode_value_col=True)

    def sql(
        self,
        query: str,
        *,
        project: str | None = None,
        run: str | None = None,
        snapshot: int | None = None,
        as_format: str = "records",
    ) -> Any:
        fmt = as_format.strip().lower()
        if fmt == "bytes":
            return self._http.query_sql_arrow(query, project=project, run=run, snapshot=snapshot)
        if fmt in ("pyarrow", "polars", "pandas"):
            try:
                raw = self._http.query_sql_arrow(query, project=project, run=run, snapshot=snapshot)
                return _decode_arrow_ipc(raw, fmt)
            except ImportError:
                pass
        res = self._http.query_sql(query, project=project, run=run, snapshot=snapshot)
        return _rows_to_format(res.get("columns", []), res.get("rows", []), fmt)

    def health(self, project: str, run: str, *, snapshot: int | None = None) -> dict[str, Any]:
        return self._http.health(project, run, snapshot=snapshot)

    def logs(
        self,
        project: str,
        run: str,
        *,
        attempt: int | None = None,
        writer: str | None = None,
        stream: str | None = None,
        after_seq: int | None = None,
        tail: int = 200,
        q: str | None = None,
    ) -> dict[str, Any]:
        return self._http.get_logs(
            project,
            run,
            attempt=attempt,
            writer=writer,
            stream=stream,
            after_seq=after_seq,
            tail=tail,
            q=q,
        )

    def stop(self, project: str, run: str, *, reason: str | None = None) -> dict[str, Any]:
        return self._http.stop_run(project, run, reason=reason)

    def artifacts(self, project: str) -> list[dict[str, Any]]:
        return self._http.list_artifacts(project)

    def artifact(self, project: str, name: str, version_or_alias: str = "latest") -> dict[str, Any] | None:
        return self._http.get_artifact(project, name, version_or_alias)
