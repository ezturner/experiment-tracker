from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any

from trk._types import Histogram


class _ModelWatcher:
    """Duck-typed PyTorch `nn.Module` gradient & parameter watcher (no hard torch dependency)."""

    def __init__(
        self,
        run: Any,
        models: Any,
        *,
        log: str | None = "gradients",
        log_freq: int = 1000,
        idx: int | None = None,
    ) -> None:
        self._run = run
        self._log = (log or "").lower()
        self._log_freq = max(1, int(log_freq))
        self._handles: list[Any] = []
        self._step_counters: dict[str, int] = {}

        if not self._log or self._log == "none":
            return

        model_list: Sequence[Any] = models if isinstance(models, (list, tuple)) else [models]
        for i, model in enumerate(model_list):
            prefix = f"model_{idx if idx is not None else i}." if len(model_list) > 1 or idx is not None else ""
            self._attach_model(model, prefix)

    def _attach_model(self, model: Any, prefix: str) -> None:
        named_params = getattr(model, "named_parameters", None)
        if not callable(named_params):
            return
        log_grads = self._log in ("gradients", "all")
        log_params = self._log in ("parameters", "all")

        for name, param in named_params():
            if not getattr(param, "requires_grad", True):
                continue
            metric_suffix = f"{prefix}{name}"
            if log_params:
                self._emit_tensor_stats(f"parameters/{metric_suffix}", param, commit=False)
            if log_grads and hasattr(param, "register_hook") and callable(param.register_hook):
                hook = self._make_grad_hook(metric_suffix, param if log_params else None)
                handle = param.register_hook(hook)
                if handle is not None:
                    self._handles.append(handle)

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
            hist = Histogram(tensor)
            # Compute L2 norm cleanly via duck-typed values
            data = tensor.detach() if hasattr(tensor, "detach") else tensor
            data = data.cpu() if hasattr(data, "cpu") else data
            vals = data.tolist() if hasattr(data, "tolist") else data
            norm_sq = 0.0
            n_vals = 0

            def _accum(x: Any) -> None:
                nonlocal norm_sq, n_vals
                if isinstance(x, (list, tuple)):
                    for item in x:
                        _accum(item)
                elif isinstance(x, (int, float)) and math.isfinite(x):
                    norm_sq += float(x) * float(x)
                    n_vals += 1

            _accum(vals)
            payload: dict[str, Any] = {key: hist}
            if n_vals > 0:
                payload[f"{key}.norm"] = math.sqrt(norm_sq)
            self._run.log(payload, commit=commit)
        except Exception:
            # Never break training backward pass due to telemetry inspection.
            return

    def close(self) -> None:
        for handle in self._handles:
            remove = getattr(handle, "remove", None)
            if callable(remove):
                try:
                    remove()
                except Exception:
                    pass
        self._handles.clear()
