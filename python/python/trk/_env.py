"""Fast, zero-subprocess Python runtime & package environment provenance capture."""

from __future__ import annotations

import importlib.metadata
import platform
import sys
from pathlib import Path
from typing import Any

from trk._native import blake3_bytes, blake3_file


def _find_uv_lock(start: Path | None = None, max_depth: int = 6) -> Path | None:
    cur = (start or Path.cwd()).resolve()
    for _ in range(max_depth):
        cand = cur / "uv.lock"
        if cand.is_file():
            return cand
        if cur.parent == cur:
            break
        cur = cur.parent
    return None


def capture_python_env(
    *,
    include_packages: bool = True,
    cwd: Path | None = None,
) -> dict[str, Any]:
    """Captures Python, PyTorch/CUDA/NCCL, JAX, and installed package digest provenance.

    All framework checks are lazy/defensive and never import heavy libraries that are not already
    loaded (or probe lightweight version metadata only when installed).
    """
    info: dict[str, Any] = {
        "python_version": platform.python_version(),
        "python_implementation": platform.python_implementation(),
        "platform": platform.platform(),
    }

    # PyTorch / CUDA / cuDNN / NCCL (only inspect torch if already imported or metadata is present).
    torch_mod = sys.modules.get("torch")
    if torch_mod is not None:
        torch_ver = getattr(torch_mod, "__version__", None)
        if torch_ver:
            info["torch_version"] = str(torch_ver)
        torch_ver_obj = getattr(torch_mod, "version", None)
        cuda_ver = getattr(torch_ver_obj, "cuda", None) if torch_ver_obj is not None else None
        if cuda_ver:
            info["cuda_version"] = str(cuda_ver)
        cuda_mod = getattr(torch_mod, "cuda", None)
        if cuda_mod is not None:
            try:
                # Never initialize a CUDA context inside `trk.init()` (doing so breaks `fork()`
                # and claims VRAM on GPU 0 before DDP assigns `local_rank`). Only query CUDA
                # device properties if the caller has already initialized CUDA.
                is_init_fn = getattr(cuda_mod, "is_initialized", None)
                if callable(is_init_fn) and is_init_fn():
                    count = int(cuda_mod.device_count())
                    info["gpu_count"] = count
                    if count > 0:
                        info["gpu_name"] = str(cuda_mod.get_device_name(0))
                    nccl_fn = getattr(cuda_mod, "nccl", None)
                    if nccl_fn is not None and hasattr(nccl_fn, "version"):
                        ver = nccl_fn.version()
                        info["nccl_version"] = (
                            ".".join(str(x) for x in ver) if isinstance(ver, tuple) else str(ver)
                        )
            except Exception:
                pass
    else:
        try:
            info["torch_version"] = importlib.metadata.version("torch")
        except importlib.metadata.PackageNotFoundError:
            pass

    # JAX version (without importing JAX eagerly).
    jax_mod = sys.modules.get("jax")
    if jax_mod is not None and getattr(jax_mod, "__version__", None):
        info["jax_version"] = str(jax_mod.__version__)
    else:
        try:
            info["jax_version"] = importlib.metadata.version("jax")
        except importlib.metadata.PackageNotFoundError:
            pass

    if include_packages:
        try:
            pkgs: list[str] = []
            for dist in importlib.metadata.distributions():
                name = dist.metadata.get("Name") or getattr(dist, "name", None)
                ver = dist.version
                if name and ver:
                    pkgs.append(f"{str(name).lower()}=={ver}")
            pkgs = sorted(set(pkgs))
            freeze_text = "\n".join(pkgs).encode("utf-8")
            info["package_count"] = len(pkgs)
            info["packages_blake3"] = blake3_bytes(freeze_text)
        except Exception:
            pass

    uv_lock = _find_uv_lock(cwd)
    if uv_lock is not None:
        try:
            digest, size = blake3_file(uv_lock)
            info["uv_lock_blake3"] = digest
            info["uv_lock_bytes"] = size
        except Exception:
            pass

    return info
