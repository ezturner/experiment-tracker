from __future__ import annotations

import math
import warnings
from collections.abc import Sequence
from typing import Any

from trk._types import Histogram


def _tensor_l2_norm(tensor: Any) -> float | None:
    """Computes L2 norm using native tensor ops when available, preserving NaN/Inf."""
    t = tensor.detach() if hasattr(tensor, "detach") else tensor
    norm_fn = getattr(t, "norm", None)
    if callable(norm_fn):
        try:
            n = norm_fn()
            if hasattr(n, "item"):
                return float(n.item())
            return float(n)
        except Exception:
            pass
    t = t.cpu() if hasattr(t, "cpu") else t
    vals = t.tolist() if hasattr(t, "tolist") else t
    norm_sq = 0.0
    n_vals = 0
    has_nan = False
    has_inf = False

    def _accum(x: Any) -> None:
        nonlocal norm_sq, n_vals, has_nan, has_inf
        if isinstance(x, (list, tuple)):
            for item in x:
                _accum(item)
        elif isinstance(x, (int, float)):
            f = float(x)
            n_vals += 1
            if math.isnan(f):
                has_nan = True
            elif math.isinf(f):
                has_inf = True
            else:
                norm_sq += f * f

    _accum(vals)
    if n_vals == 0:
        return None
    if has_nan:
        return math.nan
    if has_inf:
        return math.inf
    return math.sqrt(norm_sq)


def _tensor_histogram(tensor: Any, num_bins: int = 64) -> Histogram:
    """Builds a `Histogram` using on-device ops when `torch` is available, falling back to CPU."""
    t = tensor.detach() if hasattr(tensor, "detach") else tensor
    # Fast path for real PyTorch tensors: compute histogram on-device and transfer only bin counts.
    if hasattr(t, "isfinite") and hasattr(t, "float") and hasattr(t, "min") and hasattr(t, "max"):
        try:
            import torch  # type: ignore[import-not-found]

            if isinstance(t, torch.Tensor):
                flat = t.float().reshape(-1)
                finite = flat[torch.isfinite(flat)]
                if finite.numel() == 0:
                    return Histogram([])
                lo = float(finite.min().item())
                hi = float(finite.max().item())
                if lo == hi:
                    return Histogram(np_histogram=([int(finite.numel())], [lo - 0.5, hi + 0.5]))
                counts = torch.histc(finite, bins=num_bins, min=lo, max=hi).to(dtype=torch.int64).cpu().tolist()
                width = (hi - lo) / num_bins
                edges = [lo + i * width for i in range(num_bins)] + [hi]
                return Histogram(np_histogram=(counts, edges))
        except Exception:
            pass
    return Histogram(t, num_bins=num_bins)


class _ModelWatcher:
    """Duck-typed PyTorch `nn.Module` gradient & parameter watcher (no hard torch dependency)."""

    def __init__(
        self,
        run: Any,
        models: Any,
        *,
        log: str | None = "gradients",
        log_freq: int = 1000,
        idx: int = 0,
    ) -> None:
        self._run = run
        self._log = (log or "").lower()
        self._log_freq = max(1, int(log_freq))
        self._handles: list[Any] = []
        self._step_counters: dict[str, int] = {}
        self._warned_error = False

        model_list: Sequence[Any] = models if isinstance(models, (list, tuple)) else [models]
        self.model_count: int = len(model_list)

        if not self._log or self._log == "none":
            return

        use_prefix = len(model_list) > 1 or idx > 0
        for i, model in enumerate(model_list):
            prefix = f"model_{idx + i}." if use_prefix else ""
            self._attach_model(model, prefix)

    def _attach_model(self, model: Any, prefix: str) -> None:
        named_params = getattr(model, "named_parameters", None)
        if not callable(named_params):
            return
        log_grads = self._log in ("gradients", "all")
        log_params = self._log in ("parameters", "all")

        params_list = [(name, p) for name, p in named_params() if getattr(p, "requires_grad", True)]

        if log_grads:
            for name, param in params_list:
                metric_suffix = f"{prefix}{name}"
                if hasattr(param, "register_hook") and callable(param.register_hook):
                    hook = self._make_grad_hook(metric_suffix, param if log_params else None)
                    handle = param.register_hook(hook)
                    if handle is not None:
                        self._handles.append(handle)

        # For log="parameters" (or when no grad hooks ran), register a forward hook on the model
        # so parameter norms/histograms are logged every `log_freq` forward passes without stalling attach.
        if log_params and not log_grads:
            fwd_reg = getattr(model, "register_forward_hook", None)
            if callable(fwd_reg):
                counter_key = f"__fwd__{prefix}"

                def _fwd_hook(_mod: Any, _inp: Any, _out: Any) -> None:
                    c = self._step_counters.get(counter_key, 0) + 1
                    self._step_counters[counter_key] = c
                    if c % self._log_freq != 0:
                        return
                    for name, param in params_list:
                        self._emit_tensor_stats(f"parameters/{prefix}{name}", param, commit=False)

                handle = fwd_reg(_fwd_hook)
                if handle is not None:
                    self._handles.append(handle)
            else:
                # Duck-typed model without register_forward_hook: emit initial parameter snapshot.
                for name, param in params_list:
                    self._emit_tensor_stats(f"parameters/{prefix}{name}", param, commit=False)

    def _make_grad_hook(self, metric_suffix: str, param_ref: Any | None) -> Any:
        def _hook(grad: Any) -> None:
            count = self._step_counters.get(metric_suffix, 0) + 1
            self._step_counters[metric_suffix] = count
            if count % self._log_freq != 0:
                return
            self._emit_tensor_stats(f"gradients/{metric_suffix}", grad, commit=False)
            if param_ref is not None:
                self._emit_tensor_stats(f"parameters/{metric_suffix}", param_ref, commit=False)

        return _hook

    def _emit_tensor_stats(self, key: str, tensor: Any, *, commit: bool) -> None:
        try:
            hist = _tensor_histogram(tensor)
            norm = _tensor_l2_norm(tensor)
            payload: dict[str, Any] = {key: hist}
            if norm is not None:
                payload[f"{key}.norm"] = norm
            self._run.log(payload, commit=commit)
        except Exception as exc:
            if not self._warned_error:
                self._warned_error = True
                warnings.warn(
                    f"trk.wandb.watch() failed while logging {key!r}: {exc}",
                    UserWarning,
                    stacklevel=2,
                )

    def close(self) -> None:
        for handle in self._handles:
            remove = getattr(handle, "remove", None)
            if callable(remove):
                try:
                    remove()
                except Exception:
                    pass
        self._handles.clear()
