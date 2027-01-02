"""Drop-in `wandb` compatibility API backed by the native Rust `trk-client` SDK.

Usage:
    import trk.wandb as wandb

    with wandb.init(project="my-project", config={"lr": 3e-4}) as run:
        wandb.log({"train/loss": 0.5, "eval": {"acc": 0.9}})
"""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping, Sequence
from types import ModuleType
from typing import Any

from trk._run import Run, login
from trk._types import AlertLevel, Artifact, Config, Histogram, Image, Settings, Summary, Table

__all__ = [
    "AlertLevel",
    "Artifact",
    "Config",
    "Histogram",
    "Image",
    "Run",
    "Settings",
    "Summary",
    "Table",
    "alert",
    "config",
    "define_metric",
    "finish",
    "init",
    "install",
    "log",
    "log_artifact",
    "login",
    "run",
    "save",
    "summary",
    "uninstall",
    "unwatch",
    "use_artifact",
    "watch",
]

run: Run | None = None
_SAVED_WANDB_MODULE: ModuleType | None = None
_SHIM_INSTALLED: bool = False


class _RunConfigProxy:
    """Module-level `wandb.config` proxy delegating to the active `wandb.run.config`."""

    def _target(self) -> Config:
        if run is None:
            raise RuntimeError("You must call wandb.init() before accessing wandb.config")
        return run.config

    def __getitem__(self, key: str) -> Any:
        return self._target()[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self._target()[key] = value

    def __delitem__(self, key: str) -> None:
        del self._target()[key]

    def __contains__(self, key: object) -> bool:
        return key in self._target()

    def __iter__(self) -> Any:
        return iter(self._target())

    def __len__(self) -> int:
        return len(self._target())

    def __getattr__(self, name: str) -> Any:
        return getattr(self._target(), name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(self._target(), name, value)

    def update(self, *args: Any, **kwargs: Any) -> None:
        self._target().update(*args, **kwargs)

    def setdefaults(self, d: Any) -> None:
        self._target().setdefaults(d)

    def get(self, key: str, default: Any = None) -> Any:
        return self._target().get(key, default)

    def as_dict(self) -> dict[str, Any]:
        return self._target().as_dict()

    def __repr__(self) -> str:
        return repr(run.config) if run is not None else "<wandb.config (no active run)>"


class _RunSummaryProxy:
    """Module-level `wandb.summary` proxy delegating to the active `wandb.run.summary`."""

    def _target(self) -> Summary:
        if run is None:
            raise RuntimeError("You must call wandb.init() before accessing wandb.summary")
        return run.summary

    def __getitem__(self, key: str) -> Any:
        return self._target()[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self._target()[key] = value

    def __delitem__(self, key: str) -> None:
        del self._target()[key]

    def __contains__(self, key: object) -> bool:
        return key in self._target()

    def __iter__(self) -> Any:
        return iter(self._target())

    def __len__(self) -> int:
        return len(self._target())

    def __getattr__(self, name: str) -> Any:
        return getattr(self._target(), name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(self._target(), name, value)

    def update(self, *args: Any, **kwargs: Any) -> None:
        self._target().update(*args, **kwargs)

    def get(self, key: str, default: Any = None) -> Any:
        return self._target().get(key, default)

    def as_dict(self) -> dict[str, Any]:
        return self._target().as_dict()

    def __repr__(self) -> str:
        return repr(run.summary) if run is not None else "<wandb.summary (no active run)>"


config = _RunConfigProxy()
summary = _RunSummaryProxy()


def _clear_active_run(finished_run: Run) -> None:
    global run
    if run is finished_run:
        run = None


def _require_run(fn_name: str) -> Run:
    if run is None:
        raise RuntimeError(f"You must call wandb.init() before calling wandb.{fn_name}()")
    return run


def init(
    job_type: str | None = None,
    dir: str | os.PathLike[str] | None = None,
    config: Mapping[str, Any] | Any = None,
    project: str | None = None,
    entity: str | None = None,
    reinit: bool | str | None = None,
    tags: Sequence[str] | None = None,
    group: str | None = None,
    name: str | None = None,
    notes: str | None = None,
    magic: dict[str, Any] | str | bool | None = None,
    config_exclude_keys: list[str] | None = None,
    config_include_keys: list[str] | None = None,
    anonymous: str | None = None,
    mode: str | None = None,
    allow_val_change: bool | None = None,
    resume: bool | str | None = None,
    force: bool | None = None,
    tensorboard: bool | None = None,
    sync_tensorboard: bool | None = None,
    monitor_gym: bool | None = None,
    save_code: bool | None = None,
    id: str | None = None,
    fork_from: str | None = None,
    resume_from: str | None = None,
    settings: Settings | Mapping[str, Any] | None = None,
    **kwargs: Any,
) -> Run:
    """Starts a new `trk` run with drop-in `wandb.init()` signature and singleton semantics."""
    global run
    _ = (
        magic,
        anonymous,
        allow_val_change,
        force,
        tensorboard,
        sync_tensorboard,
        monitor_gym,
        save_code,
        fork_from,
        resume_from,
    )

    if run is not None and not run.is_finished:
        if reinit in (True, "finish_previous"):
            run.finish()
        elif reinit == "return_previous":
            return run
        else:
            run.finish()

    # Filter config keys if include/exclude specified
    filtered_config: Any = config
    if config is not None and (config_include_keys or config_exclude_keys):
        cfg_dict = dict(config) if isinstance(config, Mapping) else {
            k: v for k, v in vars(config).items() if not k.startswith("_")
        }
        if config_include_keys:
            inc = set(config_include_keys)
            cfg_dict = {k: v for k, v in cfg_dict.items() if k in inc}
        if config_exclude_keys:
            exc = set(config_exclude_keys)
            cfg_dict = {k: v for k, v in cfg_dict.items() if k not in exc}
        filtered_config = cfg_dict

    new_run = Run(
        project=project,
        name=name,
        id=id,
        entity=entity,
        config=filtered_config,
        group=group,
        job_type=job_type,
        tags=tags,
        notes=notes,
        dir=dir,
        mode=mode,
        resume=resume,
        reinit=reinit,
        settings=settings,
        server=kwargs.pop("server", None),
        token=kwargs.pop("token", None),
        flush_interval=kwargs.pop("flush_interval", 1.0),
        finish_timeout=kwargs.pop("finish_timeout", 10.0),
        max_batch_points=kwargs.pop("max_batch_points", 8192),
        writer_label=kwargs.pop("writer_label", "rank-0"),
        client_attempt_token=kwargs.pop("client_attempt_token", None),
        spool_dir=kwargs.pop("spool_dir", None),
        on_finish=_clear_active_run,
    )
    run = new_run
    return new_run


def log(
    data: Mapping[str, Any],
    step: int | None = None,
    commit: bool | None = None,
    sync: bool | None = None,
) -> None:
    _require_run("log").log(data, step=step, commit=commit, sync=sync)


def finish(exit_code: int = 0, quiet: bool | None = None, timeout: float | None = None) -> None:
    global run
    active = run
    if active is None:
        return
    try:
        active.finish(exit_code=exit_code, quiet=quiet, timeout=timeout)
    finally:
        if run is active:
            run = None


def define_metric(
    name: str,
    step_metric: str | None = None,
    step_sync: bool | None = None,
    hidden: bool | None = None,
    summary: str | None = None,
    goal: str | None = None,
    overwrite: bool | None = None,
) -> Any:
    return _require_run("define_metric").define_metric(
        name,
        step_metric=step_metric,
        step_sync=step_sync,
        hidden=hidden,
        summary=summary,
        goal=goal,
        overwrite=overwrite,
    )


def watch(
    models: Any,
    criterion: Any = None,
    log: str | None = "gradients",
    log_freq: int = 1000,
    idx: int | None = None,
    log_graph: bool = False,
) -> None:
    _require_run("watch").watch(
        models,
        criterion=criterion,
        log=log,
        log_freq=log_freq,
        idx=idx,
        log_graph=log_graph,
    )


def unwatch(models: Any = None) -> None:
    if run is not None:
        run.unwatch(models)


def alert(
    title: str,
    text: str,
    level: AlertLevel | str | None = None,
    wait_duration: int | float = 300,
) -> bool:
    return _require_run("alert").alert(title=title, text=text, level=level, wait_duration=wait_duration)


def save(
    glob_str: str | os.PathLike[str],
    base_path: str | os.PathLike[str] | None = None,
    policy: str = "live",
) -> list[str]:
    return _require_run("save").save(glob_str, base_path=base_path, policy=policy)


def log_artifact(
    artifact_or_path: Artifact | str | os.PathLike[str],
    name: str | None = None,
    type: str | None = None,
    aliases: Sequence[str] | None = None,
) -> Artifact:
    return _require_run("log_artifact").log_artifact(artifact_or_path, name=name, type=type, aliases=aliases)


def use_artifact(
    artifact_or_name: Artifact | str,
    type: str | None = None,
    aliases: Sequence[str] | None = None,
    use_as: str | None = None,
) -> Artifact:
    return _require_run("use_artifact").use_artifact(
        artifact_or_name, type=type, aliases=aliases, use_as=use_as
    )


def install() -> ModuleType:
    """Installs `trk.wandb` as `sys.modules['wandb']` so `import wandb` uses `trk` seamlessly."""
    global _SAVED_WANDB_MODULE, _SHIM_INSTALLED
    if not _SHIM_INSTALLED:
        _SAVED_WANDB_MODULE = sys.modules.get("wandb")
        _SHIM_INSTALLED = True
    this_mod = sys.modules[__name__]
    sys.modules["wandb"] = this_mod
    return this_mod


def uninstall() -> None:
    """Restores the previous `sys.modules['wandb']` state after `install()`."""
    global _SAVED_WANDB_MODULE, _SHIM_INSTALLED
    if not _SHIM_INSTALLED:
        return
    if _SAVED_WANDB_MODULE is not None:
        sys.modules["wandb"] = _SAVED_WANDB_MODULE
    else:
        sys.modules.pop("wandb", None)
    _SAVED_WANDB_MODULE = None
    _SHIM_INSTALLED = False
