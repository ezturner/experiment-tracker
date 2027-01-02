from __future__ import annotations

import contextlib
import csv
import enum
import io
import json
import math
import mimetypes
import os
import shutil
import struct
import tempfile
import zlib
from collections.abc import Iterable, Iterator, Mapping, MutableMapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from trk._flatten import coerce_scalar, encode_trk_float, to_json_safe
from trk._native import blake3_bytes, blake3_file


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
            # Supports argparse.Namespace and simple config objects just like wandb!
            items.update({str(k): v for k, v in vars(d).items() if not k.startswith("_")})
        else:
            for k, v in d:
                items[str(k)] = v
        items.update(kwargs)

        data: dict[str, Any] = object.__getattribute__(self, "_data")
        locked: set[str] = object.__getattribute__(self, "_locked")
        changed: dict[str, Any] = {}
        for k, v in items.items():
            if k in data and data[k] != v:
                if allow_val_change is False or (allow_val_change is None and k in locked):
                    raise ValueError(
                        f"Attempted to change config key {k!r} from {data[k]!r} to {v!r}; "
                        "pass allow_val_change=True to override."
                    )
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
        object.__setattr__(self, "_on_change", on_change)

    def _observe_scalar(
        self,
        key: str,
        value: float,
        *,
        summary_rule: str | None = None,
        goal: str | None = None,
    ) -> None:
        stats_map: dict[str, _MetricSummaryStats] = object.__getattribute__(self, "_stats")
        st = stats_map.get(key)
        if st is None:
            st = _MetricSummaryStats()
            stats_map[key] = st
        st.observe(value)

        explicit_keys: set[str] = object.__getattribute__(self, "_explicit_keys")
        if key in explicit_keys:
            return

        data: dict[str, Any] = object.__getattribute__(self, "_data")
        rule = (summary_rule or "last").lower()
        if rule == "none":
            return
        if rule == "min":
            data[key] = st.minimum if st.minimum is not None else value
        elif rule == "max":
            data[key] = st.maximum if st.maximum is not None else value
        elif rule == "mean":
            data[key] = st.mean if st.mean is not None else value
        elif rule == "best":
            if goal == "maximize":
                data[key] = st.maximum if st.maximum is not None else value
            else:
                data[key] = st.minimum if st.minimum is not None else value
        else:
            data[key] = value

    def _set_auto(self, key: str, value: Any) -> None:
        explicit_keys: set[str] = object.__getattribute__(self, "_explicit_keys")
        if key not in explicit_keys:
            object.__getattribute__(self, "_data")[key] = value

    def __getitem__(self, key: str) -> Any:
        return object.__getattribute__(self, "_data")[key]

    def __setitem__(self, key: str, value: Any) -> None:
        data: dict[str, Any] = object.__getattribute__(self, "_data")
        explicit_keys: set[str] = object.__getattribute__(self, "_explicit_keys")
        stats_map: dict[str, _MetricSummaryStats] = object.__getattribute__(self, "_stats")
        data[key] = value
        explicit_keys.add(key)
        num = coerce_scalar(value)
        if num is not None:
            st = stats_map.setdefault(key, _MetricSummaryStats())
            st.explicit = num
        cb = object.__getattribute__(self, "_on_change")
        if cb is not None:
            cb()

    def __delitem__(self, key: str) -> None:
        del object.__getattribute__(self, "_data")[key]
        object.__getattribute__(self, "_explicit_keys").discard(key)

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
            if num is not None:
                st = stats_map.setdefault(key, _MetricSummaryStats())
                st.explicit = num
        cb = object.__getattribute__(self, "_on_change")
        if cb is not None and items:
            cb()

    def as_dict(self) -> dict[str, Any]:
        return to_json_safe(dict(object.__getattribute__(self, "_data")))

    def to_trk_summary(self) -> dict[str, dict[str, float | str]]:
        """Serializes numeric summary fields into `trk_core::Summary` wire format."""
        stats_map: dict[str, _MetricSummaryStats] = object.__getattribute__(self, "_stats")
        data: dict[str, Any] = object.__getattribute__(self, "_data")
        out: dict[str, dict[str, float | str]] = {}
        all_keys = set(stats_map.keys()) | set(data.keys())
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
            if "sum" not in entry and key in data:
                num = coerce_scalar(data[key])
                if num is not None and ("lst" not in entry or data[key] != (st.last if st else None)):
                    entry["sum"] = encode_trk_float(num)
            if entry:
                out[key] = entry
        return out

    def __repr__(self) -> str:
        return repr(object.__getattribute__(self, "_data"))


class Table:
    """Drop-in `wandb.Table` for structured tabular data."""

    _trk_media_type = "table"

    def __init__(
        self,
        columns: Sequence[str] | None = None,
        data: Sequence[Sequence[Any]] | None = None,
        rows: Sequence[Sequence[Any]] | None = None,
        dataframe: Any = None,
        optional: bool = True,
        allow_mixed_types: bool = False,
    ) -> None:
        self.optional = optional
        self.allow_mixed_types = allow_mixed_types
        self.columns: list[str] = []
        self.data: list[list[Any]] = []

        if dataframe is not None:
            cols = getattr(dataframe, "columns", None)
            if cols is None:
                raise TypeError("dataframe must expose a .columns attribute")
            self.columns = [str(c) for c in list(cols)]
            values = getattr(dataframe, "values", None)
            raw_rows = values.tolist() if hasattr(values, "tolist") else list(dataframe.itertuples(index=False, name=None))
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


def _array_to_png(arr: Any) -> tuple[bytes, int, int]:
    """Converts a 2D/3D nested sequence or numpy/torch array into PNG bytes without external deps."""
    if hasattr(arr, "detach"):
        arr = arr.detach()
    if hasattr(arr, "cpu"):
        arr = arr.cpu()
    nested = arr.tolist() if hasattr(arr, "tolist") else arr
    if not isinstance(nested, Sequence) or not nested:
        raise ValueError("Image array must be a non-empty 2D or 3D sequence")
    height = len(nested)
    first_row = nested[0]
    if not isinstance(first_row, Sequence) or not first_row:
        raise ValueError("Image array must have at least 2 dimensions")
    width = len(first_row)
    first_px = first_row[0]
    if isinstance(first_px, Sequence) and not isinstance(first_px, (str, bytes)):
        channels = len(first_px)
        if channels not in (1, 3, 4):
            raise ValueError(f"Expected 1, 3, or 4 channels per pixel, got {channels}")
        # Detect float [0, 1] range vs uint8 [0, 255]
        sample_vals = [float(c) for row in nested for px in row for c in px]
        is_unit_float = any(isinstance(c, float) for px in first_row for c in px) and max(sample_vals, default=0.0) <= 1.0
        buf = bytearray(height * width * channels)
        idx = 0
        for row in nested:
            for px in row:
                for c in px:
                    val = float(c) * 255.0 if is_unit_float else float(c)
                    buf[idx] = max(0, min(255, int(round(val))))
                    idx += 1
        return _encode_png(width, height, channels, bytes(buf)), width, height

    sample_vals = [float(v) for row in nested for v in row]
    is_unit_float = any(isinstance(v, float) for v in first_row) and max(sample_vals, default=0.0) <= 1.0
    buf = bytearray(height * width)
    idx = 0
    for row in nested:
        for v in row:
            val = float(v) * 255.0 if is_unit_float else float(v)
            buf[idx] = max(0, min(255, int(round(val))))
            idx += 1
    return _encode_png(width, height, 1, bytes(buf)), width, height


class Image:
    """Drop-in `wandb.Image` supporting file paths, bytes, PIL images, and 2D/3D arrays."""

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
        return {
            "_type": "image-file",
            "format": self.format,
            "size": self.size,
            "blake3": self.sha256_or_blake3,
            "width": self.width,
            "height": self.height,
            "caption": self.caption,
        }

    def __repr__(self) -> str:
        return f"Image(format={self.format!r}, size={self.size}, caption={self.caption!r})"


def _flatten_numeric_sequence(seq: Any) -> list[float]:
    if hasattr(seq, "detach"):
        seq = seq.detach()
    if hasattr(seq, "cpu"):
        seq = seq.cpu()
    if hasattr(seq, "tolist"):
        seq = seq.tolist()

    out: list[float] = []

    def walk(item: Any) -> None:
        if isinstance(item, Sequence) and not isinstance(item, (str, bytes)):
            for x in item:
                walk(x)
            return
        num = coerce_scalar(item)
        if num is not None and math.isfinite(num):
            out.append(num)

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
            if len(bins_seq) != len(counts_seq) + 1:
                raise ValueError(
                    f"np_histogram requires len(bins) == len(counts) + 1, got {len(bins_seq)} and {len(counts_seq)}"
                )
            self.histogram: list[int] = [max(0, int(c)) for c in counts_seq]
            self.bins: list[float] = [float(b) for b in bins_seq]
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
        if lo == hi:
            self.histogram = [len(values)]
            self.bins = [lo - 0.5, hi + 0.5]
            return

        width = (hi - lo) / num_bins
        edges = [lo + i * width for i in range(num_bins)]
        edges.append(hi)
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
        if not self.type or not self.type.strip():
            raise ValueError("Artifact type cannot be empty")
        if self.metadata is None:
            self.metadata = {}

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
        _ = (is_tmp, skip_cache, policy)
        src = Path(local_path).resolve()
        if not src.is_file():
            raise FileNotFoundError(f"Artifact file does not exist: {src}")
        logical = (name or src.name).lstrip("/")
        digest, size = blake3_file(src)
        ct, _ = mimetypes.guess_type(src.name)
        entry = ArtifactEntry(
            path=logical,
            digest=digest,
            size=size,
            local_path=str(src),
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
        prefix = name.strip("/") if name else ""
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
        logical = (name or Path(uri).name or "reference").lstrip("/")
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
        if self._tmp_dir is None:
            self._tmp_dir = tempfile.TemporaryDirectory(prefix="trk-artifact-")
        target = Path(self._tmp_dir.name) / name.lstrip("/")
        target.parent.mkdir(parents=True, exist_ok=True)
        kwargs: dict[str, Any] = {}
        if "b" not in mode and encoding is not None:
            kwargs["encoding"] = encoding
        with open(target, mode, **kwargs) as fh:
            yield fh
        self.add_file(target, name=name, is_tmp=True)

    def add(self, obj: Any, name: str) -> ArtifactEntry:
        """Adds a `Table`, `Image`, or JSON-serializable object as a file inside the artifact."""
        if isinstance(obj, Table):
            logical = name if name.endswith(".table.json") else f"{name}.table.json"
            with self.new_file(logical, mode="w", encoding="utf-8") as fh:
                json.dump(obj.to_json_dict(), fh, allow_nan=False)
            return self._entries[logical.lstrip("/")]
        if isinstance(obj, Image):
            logical = name if "." in Path(name).name else f"{name}.{obj.format}"
            with self.new_file(logical, mode="wb") as fh:
                fh.write(obj.data)
            return self._entries[logical.lstrip("/")]
        logical = name if name.endswith(".json") else f"{name}.json"
        with self.new_file(logical, mode="w", encoding="utf-8") as fh:
            json.dump(to_json_safe(obj), fh, allow_nan=False)
        return self._entries[logical.lstrip("/")]

    def files(self) -> list[ArtifactEntry]:
        return [self._entries[k] for k in sorted(self._entries)]

    def get_entry(self, name: str) -> ArtifactEntry:
        return self._entries[name.lstrip("/")]

    def wait(self, timeout: float | None = None) -> Artifact:
        _ = timeout
        return self

    def download(self, root: str | os.PathLike[str] | None = None) -> str:
        """Materializes artifact files into `root` (or `./artifacts/<name>`)."""
        dest_root = Path(root) if root is not None else Path.cwd() / "artifacts" / f"{self.name}-{self.version or 'local'}"
        dest_root.mkdir(parents=True, exist_ok=True)
        for entry in self.files():
            if entry.ref is not None:
                continue
            target = dest_root / entry.path
            target.parent.mkdir(parents=True, exist_ok=True)
            if entry.local_path and Path(entry.local_path).is_file():
                shutil.copy2(entry.local_path, target)
                continue
            if self._local_store_dir is not None:
                blob_path = self._local_store_dir / "blobs" / entry.digest
                if blob_path.is_file():
                    shutil.copy2(blob_path, target)
                    continue
            if self._client is not None and self._project is not None:
                raw = self._client.download_blob(self._project, entry.digest)
                if raw is not None:
                    target.write_bytes(raw)
                    continue
            raise FileNotFoundError(
                f"Cannot materialize artifact entry {entry.path!r} (blake3={entry.digest})"
            )
        return str(dest_root)

    def save(self) -> Artifact:
        from trk import wandb as trk_wandb

        if trk_wandb.run is not None:
            return trk_wandb.run.log_artifact(self)
        return self
