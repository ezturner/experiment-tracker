from __future__ import annotations

import dataclasses
import math
import os
import secrets
import string
import warnings
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from trk._native import normalize_slug

_INTERNAL_LOG_KEYS = frozenset({"_step", "_timestamp", "_runtime", "_wandb"})
_ID_ALPHABET = string.ascii_lowercase + string.digits
_MAX_METRIC_NAME_BYTES = 512


def generate_run_id(length: int = 8) -> str:
    """Generates a short URL-safe lowercase alphanumeric run ID (matching wandb's 8-char IDs)."""
    return "".join(secrets.choice(_ID_ALPHABET) for _ in range(length))


def resolve_project_slug(project: str | None, entity: str | None = None) -> str:
    """Maps `(entity, project)` to a valid `trk` project slug per `spec/compatibility.md`."""
    proj = (project or "").strip() or "uncategorized"
    ent = (entity or "").strip()
    if ent and ent != "local":
        ent_slug = normalize_slug(ent)
        proj_slug = normalize_slug(proj)
        if proj_slug.startswith(f"{ent_slug}--"):
            return proj_slug
        return normalize_slug(f"{ent}--{proj}")
    return normalize_slug(proj)


def encode_trk_float(value: float) -> float | str:
    """Encodes a float for `trk-core::float` JSON fields (preserving NaN / ±Infinity)."""
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "Infinity" if value > 0 else "-Infinity"
    return value


def coerce_scalar(value: Any) -> float | None:
    """Coerces Python, NumPy, or PyTorch 0-d / 1-element scalar values to `float`, preserving NaN/Inf.

    Returns `None` for non-scalar objects (strings, lists, dicts, media, multi-element tensors).
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float)):
        try:
            return float(value)
        except OverflowError:
            return None
    # Duck-type NumPy scalars, 0-d/1-element ndarrays, and 0-d/1-element PyTorch/JAX tensors.
    item_fn = getattr(value, "item", None)
    if callable(item_fn):
        ndim = getattr(value, "ndim", None)
        numel_fn = getattr(value, "numel", None)
        if callable(numel_fn):
            try:
                size: Any = numel_fn()
            except Exception:
                size = None
        else:
            raw_size = getattr(value, "size", None)
            size = None if callable(raw_size) else raw_size
        if ndim == 0 or size == 1 or (ndim is None and size is None):
            try:
                scalar = item_fn()
            except Exception:
                return None
            if isinstance(scalar, bool):
                return 1.0 if scalar else 0.0
            if isinstance(scalar, (int, float)):
                try:
                    return float(scalar)
                except OverflowError:
                    return None
    return None


def _is_tensor_or_array(value: Any) -> bool:
    return (
        not isinstance(value, (str, bytes, bytearray, Mapping, list, tuple, set, frozenset))
        and (hasattr(value, "detach") or hasattr(value, "tolist"))
    )


def to_json_safe(value: Any) -> Any:
    """Recursively converts Python/NumPy/dataclass/Path/media values into strict RFC-8259 JSON.

    Non-finite floats (`NaN`, `Infinity`, `-Infinity`) are encoded as strings matching
    `trk_core::float` so `serde_json` on `trk-server` never rejects them.
    """
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return encode_trk_float(value)
    if hasattr(value, "_trk_media_type") and hasattr(value, "to_json_dict"):
        return to_json_safe(value.to_json_dict())
    if isinstance(value, (Path, os.PathLike)):
        return os.fspath(value)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: to_json_safe(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, Mapping):
        return {str(k): to_json_safe(v) for k, v in value.items()}
    # Duck-type numpy / torch scalars & arrays (detach/cpu first so autograd/GPU aren't held).
    if hasattr(value, "detach"):
        try:
            value = value.detach()
        except Exception:
            pass
    if hasattr(value, "cpu"):
        try:
            value = value.cpu()
        except Exception:
            pass
    item_fn = getattr(value, "item", None)
    if callable(item_fn) and getattr(value, "ndim", None) == 0:
        try:
            return to_json_safe(item_fn())
        except Exception:
            pass
    tolist_fn = getattr(value, "tolist", None)
    if callable(tolist_fn):
        try:
            return to_json_safe(tolist_fn())
        except Exception:
            pass
    if isinstance(value, (list, tuple, set, frozenset)):
        return [to_json_safe(x) for x in value]
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _is_media_object(value: Any) -> bool:
    if hasattr(value, "_trk_media_type"):
        return True
    if isinstance(value, Mapping) and "_type" in value:
        return True
    return False


def flatten_log_payload(
    data: Mapping[str, Any],
    *,
    sep: str = ".",
) -> tuple[dict[str, float], dict[str, Any], dict[str, Any]]:
    """Flattens a potentially nested logging dict into `(scalars, media, other)`.

    - Nested dictionaries are flattened with `sep` (`.` by default, matching `wandb` and
      `trk-compat`).
    - Scalars (including `bool`, 0-d/1-element numpy/torch values, `NaN`, `+Inf`, `-Inf`) go into `scalars`.
    - Media objects (`Table`, `Image`, `Histogram`, or `{"_type": ...}` dicts) go into `media`.
    - Multi-element tensors/arrays are detached to plain CPU data so GPU memory / autograd graphs
      are never pinned in `summary`.
    - `None` values and internal `_step`/`_timestamp`/`_runtime`/`_wandb` keys are skipped.
    """
    scalars: dict[str, float] = {}
    media: dict[str, Any] = {}
    other: dict[str, Any] = {}

    def walk(prefix: str, val: Any) -> None:
        if val is None:
            return
        if _is_media_object(val):
            media[prefix] = val
            return
        if isinstance(val, Mapping):
            for k, v in val.items():
                key = str(k)
                if not key:
                    continue
                walk(f"{prefix}{sep}{key}" if prefix else key, v)
            return
        if isinstance(val, Sequence) and not isinstance(val, (str, bytes, bytearray)):
            if len(val) > 0 and all(_is_media_object(item) for item in val):
                media[prefix] = list(val)
                return
        num = coerce_scalar(val)
        if num is not None:
            if "\0" in prefix or len(prefix.encode("utf-8")) > _MAX_METRIC_NAME_BYTES:
                warnings.warn(
                    f"Skipping invalid metric name {prefix!r} (exceeds {_MAX_METRIC_NAME_BYTES} UTF-8 bytes or contains NUL).",
                    UserWarning,
                    stacklevel=3,
                )
                return
            scalars[prefix] = num
            return
        if _is_tensor_or_array(val):
            other[prefix] = to_json_safe(val)
        else:
            other[prefix] = val

    for raw_key, raw_val in data.items():
        key = str(raw_key)
        if not key or key in _INTERNAL_LOG_KEYS:
            continue
        walk(key, raw_val)

    return scalars, media, other
