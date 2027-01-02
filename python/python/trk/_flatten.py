from __future__ import annotations

import dataclasses
import math
import os
import secrets
import string
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from trk._native import normalize_slug

_INTERNAL_LOG_KEYS = frozenset({"_step", "_timestamp", "_runtime", "_wandb"})
_ID_ALPHABET = string.ascii_lowercase + string.digits


def generate_run_id(length: int = 8) -> str:
    """Generates a short URL-safe lowercase alphanumeric run ID (matching wandb's 8-char IDs)."""
    return "".join(secrets.choice(_ID_ALPHABET) for _ in range(length))


def resolve_project_slug(project: str | None, entity: str | None = None) -> str:
    """Maps `(entity, project)` to a valid `trk` project slug per `spec/compatibility.md`."""
    proj = (project or "").strip() or "uncategorized"
    ent = (entity or "").strip()
    if ent and ent != "local":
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
    """Coerces Python, NumPy, or PyTorch 0-d scalar values to `float`, preserving NaN/Inf.

    Returns `None` for non-scalar objects (strings, lists, dicts, media, multi-element tensors).
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float)):
        return float(value)
    # Duck-type NumPy scalars, 0-d ndarrays, and 0-d PyTorch/JAX tensors without importing them.
    item_fn = getattr(value, "item", None)
    if callable(item_fn):
        ndim = getattr(value, "ndim", 0)
        size = getattr(value, "size", None)
        if ndim == 0 or size == 1:
            try:
                scalar = item_fn()
            except Exception:
                return None
            if isinstance(scalar, bool):
                return 1.0 if scalar else 0.0
            if isinstance(scalar, (int, float)):
                return float(scalar)
    return None


def to_json_safe(value: Any) -> Any:
    """Recursively converts Python/NumPy/dataclass/Path values into strict RFC-8259 JSON values.

    Non-finite floats (`NaN`, `Infinity`, `-Infinity`) are encoded as strings matching
    `trk_core::float` so `serde_json` on `trk-server` never rejects them.
    """
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return encode_trk_float(value)
    if isinstance(value, (Path, os.PathLike)):
        return os.fspath(value)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return to_json_safe(dataclasses.asdict(value))
    if isinstance(value, Mapping):
        return {str(k): to_json_safe(v) for k, v in value.items()}
    # Duck-type numpy / torch scalars & arrays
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
    - Scalars (including `bool`, 0-d numpy/torch values, `NaN`, `+Inf`, `-Inf`) go into `scalars`.
    - Media objects (`Table`, `Image`, `Histogram`, or `{"_type": ...}` dicts) go into `media`.
    - `None` values and internal `_step`/`_timestamp`/`_runtime`/`_wandb` keys are skipped.
    - Other values (e.g. strings, lists of non-media) go into `other` (for summary tracking).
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
            if len(prefix) <= 512 and "\0" not in prefix:
                scalars[prefix] = num
            return
        other[prefix] = val

    for raw_key, raw_val in data.items():
        key = str(raw_key)
        if not key or key in _INTERNAL_LOG_KEYS:
            continue
        walk(key, raw_val)

    return scalars, media, other
