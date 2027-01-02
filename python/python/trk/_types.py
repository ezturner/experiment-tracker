from __future__ import annotations

import contextlib
import csv
import enum
import io
import json
import math
import mimetypes
import os
import re
import shutil
import struct
import tempfile
import warnings
import zlib
from collections.abc import Iterable, Iterator, Mapping, MutableMapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Callable

from trk._flatten import coerce_scalar, encode_trk_float, to_json_safe
from trk._native import blake3_bytes, blake3_file, check_slug

_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")


def safe_logical_path(name: str) -> str:
    """Validates and normalizes an artifact-relative logical POSIX path, rejecting traversal."""
    if not isinstance(name, str) or "\0" in name or "\\" in name:
        raise ValueError(f"Unsafe artifact path: {name!r}")
    if name.startswith("/") or PureWindowsPath(name).drive:
        raise ValueError(f"Artifact path must be relative: {name!r}")
    p = PurePosixPath(name)
    if not p.parts or any(part in ("", ".", "..") for part in p.parts):
        raise ValueError(f"Unsafe artifact path: {name!r}")
    return p.as_posix()


def validate_digest(digest: str) -> str:
    if not isinstance(digest, str) or not _DIGEST_RE.fullmatch(digest):
        raise ValueError(f"Invalid BLAKE3 digest: {digest!r}")
    return digest


def _values_equal(a: Any, b: Any) -> bool:
    """Array-safe equality check that never raises ValueError on multi-element numpy/torch arrays."""
    if a is b:
        return True
    try:
        eq = a == b
        if isinstance(eq, bool):
            return eq
        all_fn = getattr(eq, "all", None)
        if callable(all_fn):
            return bool(all_fn())
        return bool(eq)
    except Exception:
        return to_json_safe(a) == to_json_safe(b)


class AlertLevel(str, enum.Enum):
    """Severity levels for `run.alert()` / `wandb.alert()`."""

    INFO = "INFO"
    WARN = "WARN"
    ERROR = "ERROR"


class Settings(dict[str, Any]):
    """Flexible settings container supporting both dict and attribute access."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError as exc:
            raise AttributeError(f"Settings has no attribute {name!r}") from exc

    def __setattr__(self, name: str, value: Any) -> None:
        self[name] = value

    def __delattr__(self, name: str) -> None:
        try:
            del self[name]
        except KeyError as exc:
            raise AttributeError(f"Settings has no attribute {name!r}") from exc


class Config(MutableMapping[str, Any]):
    """Run configuration supporting both dict and attribute access (`config.lr`, `config['lr']`)."""

    def __init__(
        self,
        initial: Mapping[str, Any] | None = None,
        *,
        on_change: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        object.__setattr__(self, "_data", {})
        object.__setattr__(self, "_locked", set())
        object.__setattr__(self, "_on_change", on_change)
        if initial:
            self.update(initial, allow_val_change=True)

    def _notify(self, changed: dict[str, Any]) -> None:
        cb = object.__getattribute__(self, "_on_change")
        if cb is not None and changed:
            cb(changed)

    def __getitem__(self, key: str) -> Any:
        return object.__getattribute__(self, "_data")[key]

    def __setitem__(self, key: str, value: Any) -> None:
        data: dict[str, Any] = object.__getattribute__(self, "_data")
        data[key] = value
        self._notify({key: value})

    def __delitem__(self, key: str) -> None:
        data: dict[str, Any] = object.__getattribute__(self, "_data")
        del data[key]
        self._notify({key: None})

    def __iter__(self) -> Iterator[str]:
        return iter(object.__getattribute__(self, "_data"))

    def __len__(self) -> int:
        return len(object.__getattribute__(self, "_data"))

    def __contains__(self, key: object) -> bool:
        return key in object.__getattribute__(self, "_data")

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        data: dict[str, Any] = object.__getattribute__(self, "_data")
        if name in data:
            return data[name]
        raise AttributeError(f"Config has no attribute {name!r}")

    def __setattr__(self, name: str, value: Any) -> None:
        if name.startswith("_"):
            object.__setattr__(self, name, value)
            return
        self[name] = value

    def __delattr__(self, name: str) -> None:
        if name.startswith("_"):
            object.__delattr__(self, name)
            return
        try:
            del self[name]
        except KeyError as exc:
            raise AttributeError(f"Config has no attribute {name!r}") from exc

    def update(  # type: ignore[override]
        self,
        d: Mapping[str, Any] | Iterable[tuple[str, Any]] | Any = (),
        *,
        allow_val_change: bool | None = None,
        **kwargs: Any,
    ) -> None:
        items: dict[str, Any] = {}
        if isinstance(d, Mapping):
            items.update({str(k): v for k, v in d.items()})
        elif hasattr(d, "__dict__") and not isinstance(d, (list, tuple, set)):
            items.update({str(k): v for k, v in vars(d).items() if not k.startswith("_")})
        else:
            for k, v in d:
                items[str(k)] = v
        items.update(kwargs)

        data: dict[str, Any] = object.__getattribute__(self, "_data")
        locked: set[str] = object.__getattribute__(self, "_locked")
        # Validate all keys atomically BEFORE mutating `data`.
        for k, v in items.items():
            if k in data and not _values_equal(data[k], v):
                if allow_val_change is False or (allow_val_change is None and k in locked):
                    raise ValueError(
                        f"Attempted to change config key {k!r} from {data[k]!r} to {v!r}; "
                        "pass allow_val_change=True to override."
                    )
        changed: dict[str, Any] = {}
        for k, v in items.items():
            data[k] = v
            changed[k] = v
        self._notify(changed)

    def setdefaults(self, d: Mapping[str, Any] | Any) -> None:
        items: dict[str, Any]
        if isinstance(d, Mapping):
            items = {str(k): v for k, v in d.items()}
        elif hasattr(d, "__dict__"):
            items = {str(k): v for k, v in vars(d).items() if not k.startswith("_")}
        else:
            items = dict(d)
        data: dict[str, Any] = object.__getattribute__(self, "_data")
        changed: dict[str, Any] = {}
        for k, v in items.items():
            if k not in data:
                data[k] = v
                changed[k] = v
        self._notify(changed)

    def as_dict(self) -> dict[str, Any]:
        return to_json_safe(dict(object.__getattribute__(self, "_data")))

    def __repr__(self) -> str:
        return repr(object.__getattribute__(self, "_data"))

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Config):
            return object.__getattribute__(self, "_data") == object.__getattribute__(other, "_data")
        if isinstance(other, Mapping):
            return object.__getattribute__(self, "_data") == dict(other)
        return NotImplemented


@dataclass
class _MetricSummaryStats:
    last: float | None = None
    minimum: float | None = None
    maximum: float | None = None
    total: float = 0.0
    count: int = 0
    explicit: float | None = None

    def observe(self, value: float) -> None:
        self.last = value
        if not math.isnan(value):
            if self.minimum is None or value < self.minimum:
                self.minimum = value
            if self.maximum is None or value > self.maximum:
                self.maximum = value
            if math.isfinite(value):
                self.total += value
                self.count += 1

    @property
    def mean(self) -> float | None:
        if self.count == 0:
            return None
        return self.total / self.count


class Summary(MutableMapping[str, Any]):
    """Run summary supporting dict and attribute access plus `trk-core` summary serialization."""

    def __init__(self, *, on_change: Callable[[], None] | None = None) -> None:
        object.__setattr__(self, "_data", {})
        object.__setattr__(self, "_stats", {})
        object.__setattr__(self, "_explicit_keys", set())
        object.__setattr__(self, "_suppressed_keys", set())
        object.__setattr__(self, "_on_change", on_change)

    def _observe_scalar(
        self,
        key: str,
        value: float,
        *,
        summary_rule: str | None = None,
        goal: str | None = None,
    ) -> None:
        raw_rules = [r.strip().lower() for r in (summary_rule or "last").split(",") if r.strip()]
        suppressed: set[str] = object.__getattribute__(self, "_suppressed_keys")
        explicit_keys: set[str] = object.__getattribute__(self, "_explicit_keys")
        if not raw_rules or "none" in raw_rules:
            if key not in explicit_keys:
                suppressed.add(key)
            return
        suppressed.discard(key)

        stats_map: dict[str, _MetricSummaryStats] = object.__getattribute__(self, "_stats")
        st = stats_map.get(key)
        if st is None:
            st = _MetricSummaryStats()
            stats_map[key] = st
        st.observe(value)

        if key in explicit_keys:
            return

        data: dict[str, Any] = object.__getattribute__(self, "_data")
        primary = raw_rules[0]
        if primary == "min":
            data[key] = st.minimum if st.minimum is not None else value
        elif primary == "max":
            data[key] = st.maximum if st.maximum is not None else value
        elif primary == "mean":
            data[key] = st.mean if st.mean is not None else value
        elif primary == "best":
            if goal == "maximize":
                data[key] = st.maximum if st.maximum is not None else value
            else:
                data[key] = st.minimum if st.minimum is not None else value
        else:
            data[key] = value
        # For comma-separated multi-rules like "min,max", also expose companion keys.
        if len(raw_rules) > 1:
            for extra_rule in raw_rules:
                if extra_rule == "min" and st.minimum is not None:
                    data[f"{key}.min"] = st.minimum
                elif extra_rule == "max" and st.maximum is not None:
                    data[f"{key}.max"] = st.maximum
                elif extra_rule == "mean" and st.mean is not None:
                    data[f"{key}.mean"] = st.mean
                elif extra_rule == "last":
                    data[f"{key}.last"] = value

    def _set_auto(self, key: str, value: Any) -> None:
        explicit_keys: set[str] = object.__getattribute__(self, "_explicit_keys")
        if key not in explicit_keys:
            object.__getattribute__(self, "_data")[key] = value

    def __getitem__(self, key: str) -> Any:
        return object.__getattribute__(self, "_data")[key]

    def __setitem__(self, key: str, value: Any) -> None:
        data: dict[str, Any] = object.__getattribute__(self, "_data")
        explicit_keys: set[str] = object.__getattribute__(self, "_explicit_keys")
        suppressed: set[str] = object.__getattribute__(self, "_suppressed_keys")
        stats_map: dict[str, _MetricSummaryStats] = object.__getattribute__(self, "_stats")
        data[key] = value
        explicit_keys.add(key)
        suppressed.discard(key)
        num = coerce_scalar(value)
        st = stats_map.get(key)
        if num is not None:
            if st is None:
                st = _MetricSummaryStats()
                stats_map[key] = st
            st.explicit = num
        elif st is not None:
            st.explicit = None
        cb = object.__getattribute__(self, "_on_change")
        if cb is not None:
            cb()

    def __delitem__(self, key: str) -> None:
        del object.__getattribute__(self, "_data")[key]
        object.__getattribute__(self, "_explicit_keys").discard(key)
        object.__getattribute__(self, "_stats").pop(key, None)
        cb = object.__getattribute__(self, "_on_change")
        if cb is not None:
            cb()

    def __iter__(self) -> Iterator[str]:
        return iter(object.__getattribute__(self, "_data"))

    def __len__(self) -> int:
        return len(object.__getattribute__(self, "_data"))

    def __contains__(self, key: object) -> bool:
        return key in object.__getattribute__(self, "_data")

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        data: dict[str, Any] = object.__getattribute__(self, "_data")
        if name in data:
            return data[name]
        raise AttributeError(f"Summary has no attribute {name!r}")

    def __setattr__(self, name: str, value: Any) -> None:
        if name.startswith("_"):
            object.__setattr__(self, name, value)
            return
        self[name] = value

    def __delattr__(self, name: str) -> None:
        if name.startswith("_"):
            object.__delattr__(self, name)
            return
        try:
            del self[name]
        except KeyError as exc:
            raise AttributeError(f"Summary has no attribute {name!r}") from exc

    def update(self, d: Mapping[str, Any] | Iterable[tuple[str, Any]] = (), **kwargs: Any) -> None:  # type: ignore[override]
        items = dict(d)
        items.update(kwargs)
        data: dict[str, Any] = object.__getattribute__(self, "_data")
        explicit_keys: set[str] = object.__getattribute__(self, "_explicit_keys")
        stats_map: dict[str, _MetricSummaryStats] = object.__getattribute__(self, "_stats")
        for k, v in items.items():
            key = str(k)
            data[key] = v
            explicit_keys.add(key)
            num = coerce_scalar(v)
            st = stats_map.get(key)
            if num is not None:
                if st is None:
                    st = _MetricSummaryStats()
                    stats_map[key] = st
                st.explicit = num
            elif st is not None:
                st.explicit = None
        cb = object.__getattribute__(self, "_on_change")
        if cb is not None and items:
            cb()

    def as_dict(self) -> dict[str, Any]:
        return to_json_safe(dict(object.__getattribute__(self, "_data")))

    def to_trk_summary(self) -> dict[str, dict[str, float | str]]:
        """Serializes numeric summary fields (including flattened nested dicts) into `trk_core::Summary`."""
        stats_map: dict[str, _MetricSummaryStats] = object.__getattribute__(self, "_stats")
        data: dict[str, Any] = object.__getattribute__(self, "_data")

        # Flatten nested mapping entries in `data` so nested summary dicts persist numerically.
        flat_data: dict[str, Any] = {}

        def _flatten(prefix: str, val: Any) -> None:
            if isinstance(val, Mapping) and "_type" not in val:
                for k, v in val.items():
                    _flatten(f"{prefix}.{k}" if prefix else str(k), v)
            else:
                flat_data[prefix] = val

        for k, v in data.items():
            _flatten(str(k), v)

        out: dict[str, dict[str, float | str]] = {}
        suppressed: set[str] = object.__getattribute__(self, "_suppressed_keys")
        all_keys = (set(stats_map.keys()) | set(flat_data.keys())) - suppressed
        for key in sorted(all_keys):
            entry: dict[str, float | str] = {}
            st = stats_map.get(key)
            if st is not None:
                if st.last is not None:
                    entry["lst"] = encode_trk_float(st.last)
                if st.minimum is not None:
                    entry["min"] = encode_trk_float(st.minimum)
                if st.maximum is not None:
                    entry["max"] = encode_trk_float(st.maximum)
                if st.explicit is not None:
                    entry["sum"] = encode_trk_float(st.explicit)
            if "sum" not in entry and key in flat_data:
                num = coerce_scalar(flat_data[key])
                if num is not None and ("lst" not in entry or not _values_equal(flat_data[key], st.last if st else None)):
                    entry["sum"] = encode_trk_float(num)
            if entry:
                out[key] = entry
        return out

    def __repr__(self) -> str:
        return repr(object.__getattribute__(self, "_data"))


def _is_dataframe(obj: Any) -> bool:
    return (
        obj is not None
        and hasattr(obj, "columns")
        and (hasattr(obj, "itertuples") or hasattr(obj, "values"))
        and not isinstance(obj, (Mapping, Sequence))
    )


class Table:
    """Drop-in `wandb.Table` for structured tabular data."""

    _trk_media_type = "table"

    def __init__(
        self,
        columns: Sequence[str] | None = None,
        data: Any = None,
        rows: Sequence[Sequence[Any]] | None = None,
        dataframe: Any = None,
        dtype: Any = None,
        optional: bool = True,
        allow_mixed_types: bool = False,
        log_mode: str = "IMMUTABLE",
    ) -> None:
        self.dtype = dtype
        self.optional = optional
        self.allow_mixed_types = allow_mixed_types
        self.log_mode = log_mode
        self.columns: list[str] = []
        self.data: list[list[Any]] = []

        # Support DataFrame passed either as `dataframe=df` or `data=df`.
        df = dataframe if dataframe is not None else (data if _is_dataframe(data) else None)
        if df is not None:
            cols = getattr(df, "columns", None)
            if cols is None:
                raise TypeError("dataframe must expose a .columns attribute")
            self.columns = [str(c) for c in list(cols)]
            itertuples = getattr(df, "itertuples", None)
            if callable(itertuples):
                raw_rows = list(itertuples(index=False, name=None))
            else:
                values = getattr(df, "values", None)
                raw_rows = values.tolist() if hasattr(values, "tolist") else list(values)
            for row in raw_rows:
                self.add_data(*row)
            return

        if columns is not None:
            self.columns = [str(c) for c in columns]

        initial_rows = data if data is not None else rows
        if initial_rows is not None:
            for row in initial_rows:
                self.add_data(*row)

    def add_data(self, *data: Any) -> None:
        if not self.columns:
            self.columns = [f"col_{i}" for i in range(len(data))]
        if len(data) != len(self.columns):
            raise ValueError(f"Expected {len(self.columns)} values for columns {self.columns}, got {len(data)}")
        self.data.append(list(data))

    def add_column(self, name: str, data: Sequence[Any], optional: bool = False) -> None:
        _ = optional
        values = list(data)
        if self.data and len(values) != len(self.data):
            raise ValueError(f"Column {name!r} has length {len(values)}, expected {len(self.data)}")
        if self.columns and not self.data and values:
            raise ValueError(
                f"Cannot add non-empty column {name!r} (length {len(values)}) to an empty table that already has columns {self.columns}"
            )
        self.columns.append(str(name))
        if not self.data:
            self.data = [[v] for v in values]
        else:
            for row, val in zip(self.data, values):
                row.append(val)

    def get_column(self, name: str, convert_to: str | None = None) -> Any:
        try:
            idx = self.columns.index(name)
        except ValueError as exc:
            raise KeyError(f"Column {name!r} not found in table") from exc
        col = [row[idx] for row in self.data]
        if convert_to == "numpy":
            import numpy as np  # type: ignore[import-not-found]

            return np.array(col)
        return col

    def get_index(self) -> list[int]:
        return list(range(len(self.data)))

    def iterrows(self) -> Iterator[tuple[int, list[Any]]]:
        for idx, row in enumerate(self.data):
            yield idx, list(row)

    def to_json_dict(self) -> dict[str, Any]:
        return {
            "_type": "table",
            "columns": list(self.columns),
            "data": [[to_json_safe(cell) for cell in row] for row in self.data],
            "ncols": len(self.columns),
            "nrows": len(self.data),
        }

    def to_csv(self) -> str:
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(self.columns)
        for row in self.data:
            writer.writerow([to_json_safe(cell) for cell in row])
        return buf.getvalue()

    def __len__(self) -> int:
        return len(self.data)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Table):
            return NotImplemented
        return self.columns == other.columns and self.data == other.data

    def __repr__(self) -> str:
        return f"Table(columns={self.columns!r}, nrows={len(self.data)})"


def _encode_png(width: int, height: int, channels: int, pixels: bytes) -> bytes:
    """Minimal pure-Python PNG encoder (grayscale/RGB/RGBA) requiring zero third-party libraries."""
    color_type_map = {1: 0, 3: 2, 4: 6}
    if channels not in color_type_map:
        raise ValueError(f"Unsupported PNG channel count: {channels}")
    color_type = color_type_map[channels]
    stride = width * channels
    raw_scanlines = bytearray()
    for y in range(height):
        raw_scanlines.append(0)  # Filter type 0 (None)
        raw_scanlines.extend(pixels[y * stride : (y + 1) * stride])

    def chunk(tag: bytes, payload: bytes) -> bytes:
        crc = zlib.crc32(tag + payload) & 0xFFFFFFFF
        return struct.pack(">I", len(payload)) + tag + payload + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, color_type, 0, 0, 0)
    idat = zlib.compress(bytes(raw_scanlines))
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", idat) + chunk(b"IEND", b"")


def _pixel_to_u8(val: Any, *, is_unit_float: bool, is_bool: bool) -> int:
    if is_bool or isinstance(val, bool):
        return 255 if val else 0
    f = float(val)
    if not math.isfinite(f):
        return 0
    scaled = f * 255.0 if is_unit_float else f
    return max(0, min(255, int(round(scaled))))


def _array_to_png(arr: Any) -> tuple[bytes, int, int]:
    """Converts a 2D, 3D (HWC or CHW), or 4D batch array/tensor into PNG bytes without external deps."""
    if hasattr(arr, "detach"):
        arr = arr.detach()
    if hasattr(arr, "cpu"):
        arr = arr.cpu()
    nested = arr.tolist() if hasattr(arr, "tolist") else arr
    if not isinstance(nested, Sequence) or isinstance(nested, (str, bytes)) or not nested:
        raise ValueError("Image array must be a non-empty 2D, 3D, or 4D sequence")

    # Handle 4D batch [B, ...] by taking the first element cleanly
    if (
        isinstance(nested[0], Sequence)
        and nested[0]
        and isinstance(nested[0][0], Sequence)
        and nested[0][0]
        and isinstance(nested[0][0][0], Sequence)
    ):
        nested = nested[0]

    d0 = len(nested)
    first_row = nested[0]
    if not isinstance(first_row, Sequence) or isinstance(first_row, (str, bytes)) or not first_row:
        raise ValueError("Image array must have at least 2 dimensions")
    d1 = len(first_row)
    first_px = first_row[0]

    if isinstance(first_px, Sequence) and not isinstance(first_px, (str, bytes)):
        d2 = len(first_px)
        # Detect CHW layout (e.g. PyTorch [C, H, W] where C in {1, 3, 4} and last dim is not a channel count)
        if d0 in (1, 3, 4) and d2 not in (1, 3, 4):
            # Validate rectangular CHW before transposing to HWC
            for c_plane in nested:
                if not isinstance(c_plane, Sequence) or len(c_plane) != d1:
                    raise ValueError("Image array has ragged rows")
                for row in c_plane:
                    if not isinstance(row, Sequence) or len(row) != d2:
                        raise ValueError("Image array has ragged columns")
            nested = [[[nested[c][y][x] for c in range(d0)] for x in range(d2)] for y in range(d1)]
            height, width, channels = d1, d2, d0
        else:
            height, width, channels = d0, d1, d2
            if channels not in (1, 3, 4):
                raise ValueError(f"Expected 1, 3, or 4 channels per pixel, got {channels}")
            for row in nested:
                if not isinstance(row, Sequence) or len(row) != width:
                    raise ValueError("Image array has ragged rows")
                for px in row:
                    if not isinstance(px, Sequence) or len(px) != channels:
                        raise ValueError("Image array has ragged pixel channels")

        flat_vals = [c for row in nested for px in row for c in px]
        is_bool = all(isinstance(v, bool) for v in flat_vals)
        finite_floats = [float(v) for v in flat_vals if not isinstance(v, bool) and math.isfinite(float(v))]
        is_unit_float = (
            not is_bool
            and any(isinstance(v, float) for v in flat_vals)
            and bool(finite_floats)
            and min(finite_floats) >= 0.0
            and max(finite_floats) <= 1.0
        )
        buf = bytearray(height * width * channels)
        idx = 0
        for row in nested:
            for px in row:
                for c in px:
                    buf[idx] = _pixel_to_u8(c, is_unit_float=is_unit_float, is_bool=is_bool)
                    idx += 1
        return _encode_png(width, height, channels, bytes(buf)), width, height

    height, width = d0, d1
    for row in nested:
        if not isinstance(row, Sequence) or len(row) != width:
            raise ValueError("Image array has ragged rows")
    flat_vals = [v for row in nested for v in row]
    is_bool = all(isinstance(v, bool) for v in flat_vals)
    finite_floats = [float(v) for v in flat_vals if not isinstance(v, bool) and math.isfinite(float(v))]
    is_unit_float = (
        not is_bool
        and any(isinstance(v, float) for v in flat_vals)
        and bool(finite_floats)
        and min(finite_floats) >= 0.0
        and max(finite_floats) <= 1.0
    )
    buf = bytearray(height * width)
    idx = 0
    for row in nested:
        for v in row:
            buf[idx] = _pixel_to_u8(v, is_unit_float=is_unit_float, is_bool=is_bool)
            idx += 1
    return _encode_png(width, height, 1, bytes(buf)), width, height


class Image:
    """Drop-in `wandb.Image` supporting file paths, bytes, PIL images, matplotlib figures, and arrays."""

    _trk_media_type = "image"

    def __init__(
        self,
        data_or_path: str | os.PathLike[str] | bytes | Any,
        mode: str | None = None,
        caption: str | None = None,
        grouping: int | None = None,
        classes: Any = None,
        boxes: dict[str, Any] | None = None,
        masks: dict[str, Any] | None = None,
        file_type: str | None = None,
    ) -> None:
        self.mode = mode
        self.caption = caption
        self.grouping = grouping
        self.classes = classes
        self.boxes = boxes
        self.masks = masks
        self.source_path: Path | None = None
        self.width: int | None = None
        self.height: int | None = None
        self.format: str = (file_type or "png").lower().lstrip(".")
        self._bytes: bytes

        if isinstance(data_or_path, (str, os.PathLike)):
            path = Path(data_or_path)
            if not path.is_file():
                raise FileNotFoundError(f"Image file does not exist: {path}")
            self.source_path = path
            self._bytes = path.read_bytes()
            if file_type is None and path.suffix:
                self.format = path.suffix.lower().lstrip(".")
        elif isinstance(data_or_path, (bytes, bytearray)):
            self._bytes = bytes(data_or_path)
        elif hasattr(data_or_path, "savefig") and callable(data_or_path.savefig):
            # Duck-typed matplotlib Figure
            buf = io.BytesIO()
            fmt = (file_type or "png").lower().lstrip(".")
            self.format = fmt
            data_or_path.savefig(buf, format=fmt)
            self._bytes = buf.getvalue()
        elif hasattr(data_or_path, "save") and callable(data_or_path.save):
            # Duck-typed PIL.Image.Image
            buf = io.BytesIO()
            fmt = (file_type or getattr(data_or_path, "format", None) or "PNG").upper()
            if fmt == "JPG":
                fmt = "JPEG"
            self.format = fmt.lower()
            img = data_or_path.convert(mode) if mode and hasattr(data_or_path, "convert") else data_or_path
            size = getattr(img, "size", None)
            if isinstance(size, tuple) and len(size) == 2:
                self.width, self.height = int(size[0]), int(size[1])
            img.save(buf, format=fmt)
            self._bytes = buf.getvalue()
        else:
            png_bytes, width, height = _array_to_png(data_or_path)
            self._bytes = png_bytes
            self.width = width
            self.height = height
            self.format = "png"

        self.sha256_or_blake3: str = blake3_bytes(self._bytes)

    @property
    def data(self) -> bytes:
        return self._bytes

    @property
    def size(self) -> int:
        return len(self._bytes)

    @property
    def content_type(self) -> str:
        guessed, _ = mimetypes.guess_type(f"image.{self.format}")
        return guessed or "application/octet-stream"

    def to_json_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "_type": "image-file",
            "format": self.format,
            "size": self.size,
            "blake3": self.sha256_or_blake3,
            "width": self.width,
            "height": self.height,
            "caption": self.caption,
        }
        if self.grouping is not None:
            out["grouping"] = self.grouping
        if self.classes is not None:
            out["classes"] = to_json_safe(self.classes)
        if self.boxes is not None:
            out["boxes"] = to_json_safe(self.boxes)
        if self.masks is not None:
            out["masks"] = to_json_safe(self.masks)
        return out

    def __repr__(self) -> str:
        return f"Image(format={self.format!r}, size={self.size}, caption={self.caption!r})"


def _flatten_numeric_sequence(seq: Any) -> list[float]:
    out: list[float] = []

    def walk(item: Any) -> None:
        if item is None or isinstance(item, (str, bytes, bytearray)):
            return
        num = coerce_scalar(item)
        if num is not None:
            if math.isfinite(num):
                out.append(num)
            return
        if hasattr(item, "detach"):
            item = item.detach()
        if hasattr(item, "cpu"):
            item = item.cpu()
        if hasattr(item, "tolist") and callable(item.tolist):
            walk(item.tolist())
            return
        if isinstance(item, Iterable):
            for x in item:
                walk(x)

    walk(seq)
    return out


class Histogram:
    """Drop-in `wandb.Histogram` backed by `trk` `Histogram` schemas and `fixed_counts`."""

    _trk_media_type = "histogram"
    MAX_LENGTH = 512

    def __init__(
        self,
        sequence: Iterable[Any] | None = None,
        np_histogram: tuple[Sequence[Any], Sequence[Any]] | None = None,
        num_bins: int = 64,
    ) -> None:
        if num_bins < 1 or num_bins > self.MAX_LENGTH:
            raise ValueError(f"num_bins must be in [1, {self.MAX_LENGTH}], got {num_bins}")

        if np_histogram is not None:
            raw_counts, raw_bins = np_histogram
            counts_seq = raw_counts.tolist() if hasattr(raw_counts, "tolist") else list(raw_counts)
            bins_seq = raw_bins.tolist() if hasattr(raw_bins, "tolist") else list(raw_bins)
            if len(counts_seq) < 1 or len(bins_seq) != len(counts_seq) + 1:
                raise ValueError(
                    f"np_histogram requires non-empty counts and len(bins) == len(counts) + 1, "
                    f"got {len(bins_seq)} and {len(counts_seq)}"
                )
            edges: list[float] = []
            for b in bins_seq:
                bf = float(b)
                if not math.isfinite(bf):
                    raise ValueError(f"Histogram bin edges must be finite, got {b!r}")
                edges.append(bf)
            for i in range(len(edges) - 1):
                if not (edges[i] < edges[i + 1]):
                    raise ValueError("Histogram bin edges must be strictly increasing")
            counts: list[int] = []
            for c in counts_seq:
                cf = float(c)
                if not math.isfinite(cf) or cf < 0 or not cf.is_integer():
                    raise ValueError(
                        f"Histogram counts must be non-negative integers (density histograms are not supported), got {c!r}"
                    )
                counts.append(int(cf))
            self.histogram: list[int] = counts
            self.bins: list[float] = edges
            return

        if sequence is None:
            raise ValueError("Histogram requires either `sequence` or `np_histogram`")

        values = _flatten_numeric_sequence(sequence)
        if not values:
            self.histogram = [0]
            self.bins = [0.0, 1.0]
            return

        lo = min(values)
        hi = max(values)
        width = (hi - lo) / num_bins
        if lo == hi or width == 0.0 or not math.isfinite(width):
            delta = max(abs(lo) * 1e-6, 0.5)
            self.histogram = [len(values)]
            self.bins = [lo - delta, hi + delta]
            return

        edges = [lo + i * width for i in range(num_bins)]
        edges.append(hi)
        # Guard against floating-point underflow producing duplicate adjacent edges
        if any(not (edges[i] < edges[i + 1]) for i in range(num_bins)):
            delta = max(abs(lo) * 1e-6, 0.5)
            self.histogram = [len(values)]
            self.bins = [lo - delta, hi + delta]
            return

        counts = [0] * num_bins
        for v in values:
            idx = int((v - lo) / width)
            if idx >= num_bins:
                idx = num_bins - 1
            elif idx < 0:
                idx = 0
            counts[idx] += 1
        self.histogram = counts
        self.bins = edges

    def to_schema_spec(self) -> dict[str, Any]:
        """Returns a `trk-core::SchemaOrPlacementSpec::Histogram` JSON payload."""
        return {"type": "histogram", "edges": list(self.bins)}

    def to_json_dict(self) -> dict[str, Any]:
        return {
            "_type": "histogram",
            "values": list(self.histogram),
            "bins": list(self.bins),
        }

    def __repr__(self) -> str:
        return f"Histogram(bins={len(self.histogram)}, total={sum(self.histogram)})"


_MAX_U64 = (1 << 64) - 1


def _coerce_1d_sequence(obj: Any, name: str) -> list[Any]:
    if obj is None or isinstance(obj, (str, bytes, bytearray, Mapping)):
        raise ValueError(f"{name} must be a non-empty 1-D sequence")
    if hasattr(obj, "detach"):
        obj = obj.detach()
    if hasattr(obj, "cpu"):
        obj = obj.cpu()
    if hasattr(obj, "tolist") and callable(obj.tolist):
        obj = obj.tolist()
    if not isinstance(obj, Sequence) or isinstance(obj, (str, bytes, bytearray)):
        raise ValueError(f"{name} must be a non-empty 1-D sequence")
    out = list(obj)
    if not out:
        raise ValueError(f"{name} cannot be empty")
    return out


class Routing:
    """First-class MoE expert routing counts backed by `trk` `Routing` schemas and `fixed_counts`.

    Accepts a 1-D sequence / NumPy array / PyTorch tensor of non-negative integer token counts
    per expert, plus an optional physical-to-logical `placement` permutation (`logical[p]`).
    """

    _trk_media_type = "routing"

    def __init__(
        self,
        counts: Sequence[Any] | Any,
        *,
        placement: Sequence[int] | Any | None = None,
    ) -> None:
        raw_counts = _coerce_1d_sequence(counts, "Routing counts")
        parsed_counts: list[int] = []
        for item in raw_counts:
            if isinstance(item, bool):
                raise ValueError(f"Routing counts must be non-negative integers, got bool {item!r}")
            if isinstance(item, int):
                val = item
            else:
                num = coerce_scalar(item)
                if num is None or not math.isfinite(num) or not num.is_integer():
                    raise ValueError(f"Routing counts must be non-negative integers, got {item!r}")
                val = int(num)
            if val < 0 or val > _MAX_U64:
                raise ValueError(f"Routing count {val} out of uint64 range [0, 2^64 - 1]")
            parsed_counts.append(val)

        self.counts: list[int] = parsed_counts
        self.experts: int = len(parsed_counts)

        if placement is not None:
            raw_plac = _coerce_1d_sequence(placement, "Routing placement")
            if len(raw_plac) != self.experts:
                raise ValueError(
                    f"Routing placement length {len(raw_plac)} must match experts count {self.experts}"
                )
            parsed_plac: list[int] = []
            seen: set[int] = set()
            for item in raw_plac:
                if isinstance(item, bool):
                    raise ValueError(f"Routing placement entries must be integers, got bool {item!r}")
                if isinstance(item, int):
                    idx = item
                else:
                    num = coerce_scalar(item)
                    if num is None or not math.isfinite(num) or not num.is_integer():
                        raise ValueError(f"Routing placement entries must be integers, got {item!r}")
                    idx = int(num)
                if idx < 0 or idx >= self.experts or idx in seen:
                    raise ValueError(
                        f"Routing placement must be a permutation of 0..{self.experts - 1}, got {raw_plac!r}"
                    )
                seen.add(idx)
                parsed_plac.append(idx)
            self.placement: list[int] | None = parsed_plac
        else:
            self.placement = None

    def to_schema_spec(self) -> dict[str, Any]:
        """Returns a `trk-core::SchemaOrPlacementSpec::Routing` JSON payload."""
        return {"type": "routing", "experts": self.experts}

    def to_placement_spec(self) -> dict[str, Any] | None:
        """Returns a `trk-core::SchemaOrPlacementSpec::Placement` JSON payload if set."""
        if self.placement is None:
            return None
        return {"type": "placement", "logical": list(self.placement)}

    def to_json_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "_type": "routing",
            "experts": self.experts,
            "counts": list(self.counts),
        }
        if self.placement is not None:
            out["placement"] = list(self.placement)
        return out

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Routing):
            return NotImplemented
        return self.counts == other.counts and self.placement == other.placement

    def __repr__(self) -> str:
        return f"Routing(experts={self.experts}, total={sum(self.counts)}, placement={self.placement is not None})"


@dataclass
class ArtifactEntry:
    path: str
    digest: str
    size: int
    ref: str | None = None
    local_path: str | None = None
    content_type: str = "application/octet-stream"

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "path": self.path,
            "digest": self.digest,
            "size": self.size,
            "content_type": self.content_type,
        }
        if self.ref is not None:
            out["ref"] = self.ref
        return out


@dataclass
class Artifact:
    """Drop-in `wandb.Artifact` aligned with `spec/api.md` content-addressed blobs & artifacts."""

    name: str
    type: str
    description: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    incremental: bool = False
    use_as: str | None = None
    aliases: list[str] = field(default_factory=list)
    version: str | None = None
    _entries: dict[str, ArtifactEntry] = field(default_factory=dict, repr=False)
    _state: str = field(default="PENDING", repr=False)
    _project: str | None = field(default=None, repr=False)
    _client: Any = field(default=None, repr=False)
    _local_store_dir: Path | None = field(default=None, repr=False)
    _tmp_dir: tempfile.TemporaryDirectory[str] | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if not self.name or not self.name.strip():
            raise ValueError("Artifact name cannot be empty")
        check_slug("artifact", self.name)
        if not self.type or not self.type.strip():
            raise ValueError("Artifact type cannot be empty")
        if self.version is not None:
            check_slug("artifact version", self.version)
        if self.metadata is None:
            self.metadata = {}

    def _ensure_staging_dir(self) -> Path:
        if self._tmp_dir is None:
            self._tmp_dir = tempfile.TemporaryDirectory(prefix="trk-artifact-")
        return Path(self._tmp_dir.name)

    @property
    def state(self) -> str:
        return self._state

    @property
    def size(self) -> int:
        return sum(e.size for e in self._entries.values())

    @property
    def digest(self) -> str:
        canonical = json.dumps(
            {
                "name": self.name,
                "type": self.type,
                "entries": [self._entries[k].to_dict() for k in sorted(self._entries)],
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return blake3_bytes(canonical)

    @property
    def manifest(self) -> dict[str, Any]:
        return {
            "version": 1,
            "name": self.name,
            "type": self.type,
            "description": self.description,
            "metadata": to_json_safe(self.metadata),
            "aliases": list(self.aliases),
            "digest": self.digest,
            "contents": {k: self._entries[k].to_dict() for k in sorted(self._entries)},
        }

    def add_file(
        self,
        local_path: str | os.PathLike[str],
        name: str | None = None,
        is_tmp: bool = False,
        skip_cache: bool = False,
        policy: str = "mutable",
    ) -> ArtifactEntry:
        _ = skip_cache
        raw_path = Path(local_path)
        if not raw_path.is_file():
            raise FileNotFoundError(f"Artifact file does not exist: {raw_path}")
        # Preserve symlink/caller basename rather than resolved target name (e.g. HF cache hashes).
        logical = safe_logical_path(name if name is not None else raw_path.name)
        ct, _ = mimetypes.guess_type(raw_path.name)

        if policy == "mutable" and not is_tmp:
            stage_root = self._ensure_staging_dir()
            staged = stage_root / "staged" / logical
            staged.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(raw_path, staged)
            file_to_hash = staged
        else:
            file_to_hash = raw_path.resolve()

        digest, size = blake3_file(file_to_hash)
        entry = ArtifactEntry(
            path=logical,
            digest=digest,
            size=size,
            local_path=str(file_to_hash),
            content_type=ct or "application/octet-stream",
        )
        self._entries[logical] = entry
        return entry

    def add_dir(
        self,
        local_path: str | os.PathLike[str],
        name: str | None = None,
        skip_cache: bool = False,
        policy: str = "mutable",
    ) -> list[ArtifactEntry]:
        root = Path(local_path).resolve()
        if not root.is_dir():
            raise NotADirectoryError(f"Artifact directory does not exist: {root}")
        prefix = safe_logical_path(name.strip("/")) if name and name.strip("/") else ""
        added: list[ArtifactEntry] = []
        for path in sorted(root.rglob("*")):
            if path.is_file():
                rel = path.relative_to(root).as_posix()
                logical = f"{prefix}/{rel}" if prefix else rel
                added.append(self.add_file(path, name=logical, skip_cache=skip_cache, policy=policy))
        return added

    def add_reference(
        self,
        uri: str,
        name: str | None = None,
        checksum: bool = True,
        max_objects: int | None = None,
    ) -> ArtifactEntry:
        _ = (checksum, max_objects)
        default_name = Path(uri.split("?")[0]).name or "reference"
        logical = safe_logical_path(name if name is not None else default_name)
        digest = blake3_bytes(uri.encode("utf-8"))
        entry = ArtifactEntry(path=logical, digest=digest, size=0, ref=uri)
        self._entries[logical] = entry
        return entry

    @contextlib.contextmanager
    def new_file(
        self,
        name: str,
        mode: str = "w",
        encoding: str | None = None,
    ) -> Iterator[Any]:
        logical = safe_logical_path(name)
        stage_root = self._ensure_staging_dir().resolve()
        target = (stage_root / "new" / logical).resolve()
        if not target.is_relative_to(stage_root):
            raise ValueError(f"Artifact path escapes staging directory: {name!r}")
        target.parent.mkdir(parents=True, exist_ok=True)
        kwargs: dict[str, Any] = {}
        if "b" not in mode and encoding is not None:
            kwargs["encoding"] = encoding
        with open(target, mode, **kwargs) as fh:
            yield fh
        self.add_file(target, name=logical, is_tmp=True)

    def add(self, obj: Any, name: str) -> ArtifactEntry:
        """Adds a `Table`, `Image`, `Histogram`, or JSON-serializable object into the artifact."""
        safe_name = safe_logical_path(name)
        if isinstance(obj, Table):
            logical = safe_name if safe_name.endswith(".table.json") else f"{safe_name}.table.json"
            with self.new_file(logical, mode="w", encoding="utf-8") as fh:
                json.dump(obj.to_json_dict(), fh, allow_nan=False)
            return self._entries[logical]
        if isinstance(obj, Image):
            logical = safe_name if "." in PurePosixPath(safe_name).name else f"{safe_name}.{obj.format}"
            with self.new_file(logical, mode="wb") as fh:
                fh.write(obj.data)
            return self._entries[logical]
        if isinstance(obj, Histogram):
            logical = safe_name if safe_name.endswith(".json") else f"{safe_name}.json"
            with self.new_file(logical, mode="w", encoding="utf-8") as fh:
                json.dump(obj.to_json_dict(), fh, allow_nan=False)
            return self._entries[logical]
        logical = safe_name if safe_name.endswith(".json") else f"{safe_name}.json"
        with self.new_file(logical, mode="w", encoding="utf-8") as fh:
            json.dump(to_json_safe(obj), fh, allow_nan=False)
        return self._entries[logical]

    def files(self) -> list[ArtifactEntry]:
        return [self._entries[k] for k in sorted(self._entries)]

    def get_entry(self, name: str) -> ArtifactEntry:
        return self._entries[safe_logical_path(name)]

    def wait(self, timeout: float | None = None) -> Artifact:
        _ = timeout
        return self

    def download(self, root: str | os.PathLike[str] | None = None) -> str:
        """Materializes artifact files into `root`, validating every path and verifying BLAKE3 digests."""
        check_slug("artifact", self.name)
        ver_label = self.version or "local"
        check_slug("artifact version", ver_label)
        dest_root = Path(root) if root is not None else Path.cwd() / "artifacts" / f"{self.name}-{ver_label}"
        dest_root.mkdir(parents=True, exist_ok=True)
        root_resolved = dest_root.resolve()

        # Pre-validate EVERY entry path and digest before writing any file.
        validated: list[tuple[ArtifactEntry, Path]] = []
        for entry in self.files():
            logical = safe_logical_path(entry.path)
            validate_digest(entry.digest)
            if entry.ref is not None:
                warnings.warn(
                    f"Skipping external reference entry {entry.path!r} ({entry.ref}) during artifact download.",
                    UserWarning,
                    stacklevel=2,
                )
                continue
            target = (root_resolved / logical).resolve()
            if not target.is_relative_to(root_resolved):
                raise ValueError(f"Artifact entry path escapes destination root: {entry.path!r}")
            validated.append((entry, target))

        for entry, target in validated:
            target.parent.mkdir(parents=True, exist_ok=True)
            src_file: Path | None = None
            raw_bytes: bytes | None = None

            if entry.local_path and Path(entry.local_path).is_file():
                src_file = Path(entry.local_path)
            elif self._local_store_dir is not None:
                blob_path = self._local_store_dir / "blobs" / entry.digest
                if blob_path.is_file():
                    src_file = blob_path
            if src_file is None and self._client is not None and self._project is not None:
                raw_bytes = self._client.download_blob(self._project, entry.digest)

            if src_file is None and raw_bytes is None:
                raise FileNotFoundError(
                    f"Cannot materialize artifact entry {entry.path!r} (blake3={entry.digest})"
                )

            if src_file is not None and target.exists():
                try:
                    if os.path.samefile(src_file, target):
                        actual_digest, _ = blake3_file(target)
                        if actual_digest != entry.digest:
                            raise ValueError(
                                f"Digest mismatch for {entry.path!r}: expected {entry.digest}, got {actual_digest}"
                            )
                        continue
                except OSError:
                    pass

            # Write to sibling temp file, verify BLAKE3 digest, then atomically replace target.
            fd, tmp_name = tempfile.mkstemp(prefix=".trk-dl-", dir=str(target.parent))
            tmp_path = Path(tmp_name)
            try:
                os.close(fd)
                if src_file is not None:
                    shutil.copy2(src_file, tmp_path)
                else:
                    assert raw_bytes is not None
                    tmp_path.write_bytes(raw_bytes)
                actual_digest, _ = blake3_file(tmp_path)
                if actual_digest != entry.digest:
                    raise ValueError(
                        f"Digest mismatch for {entry.path!r}: expected {entry.digest}, got {actual_digest}"
                    )
                os.replace(tmp_path, target)
            except BaseException:
                with contextlib.suppress(OSError):
                    tmp_path.unlink()
                raise

        return str(dest_root)

    def save(self) -> Artifact:
        from trk import wandb as trk_wandb

        if trk_wandb.run is None:
            raise RuntimeError("No active run; call wandb.init() before Artifact.save()")
        return trk_wandb.run.log_artifact(self)
