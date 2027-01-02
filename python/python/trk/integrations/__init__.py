"""Zero-dependency framework & HPO integrations for `trk` (HF Transformers, Lightning, DDP/SLURM, prime-rl, Optuna)."""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from trk._errors import InvalidArgumentError
from trk._flatten import generate_run_id, resolve_project_slug
from trk._native import normalize_slug
from trk._run import Run, init

_PLACEHOLDER_JOB_IDS = frozenset({"", "none", "null", "undefined"})


def _valid_job_id(raw: str | None) -> str | None:
    if raw is None:
        return None
    val = raw.strip()
    if val.lower() in _PLACEHOLDER_JOB_IDS:
        return None
    return val


def _sync_distributed_stop(local_stop: bool) -> bool:
    """Broadcasts rank-0 cooperative stop decision across `torch.distributed` ranks if initialized."""
    torch_mod = sys.modules.get("torch")
    dist = getattr(torch_mod, "distributed", None) if torch_mod is not None else None
    if dist is None:
        return local_stop
    try:
        if not (dist.is_available() and dist.is_initialized() and dist.get_world_size() > 1):
            return local_stop
        payload = [bool(local_stop)]
        dist.broadcast_object_list(payload, src=0)
        return bool(payload[0])
    except Exception:
        return local_stop


def _numeric_only(metrics: Mapping[str, Any]) -> dict[str, float]:
    out: dict[str, float] = {}
    for k, v in metrics.items():
        if isinstance(v, bool):
            continue
        if isinstance(v, (int, float)):
            out[str(k)] = float(v)
        elif hasattr(v, "item"):
            try:
                val = v.item()
                if isinstance(val, (int, float)) and not isinstance(val, bool):
                    out[str(k)] = float(val)
            except Exception:
                pass
    return out


class HuggingFaceCallback:
    """`transformers.TrainerCallback`-compatible callback with cooperative remote stop wiring.

    Automatically sets `control.should_training_stop = True` in `on_step_end` when
    `run.should_stop()` becomes `True`.
    """

    def __init__(
        self,
        run: Run | None = None,
        *,
        finish_on_train_end: bool = False,
        **init_kwargs: Any,
    ) -> None:
        self._run = run
        self._owns_run = run is None
        self._finish_on_train_end = finish_on_train_end or (run is None)
        self._init_kwargs = init_kwargs

    def _ensure_run(self, args: Any = None, state: Any = None) -> Run | None:
        if self._run is None:
            if not getattr(state, "is_world_process_zero", True):
                return None
            kw = dict(self._init_kwargs)
            if args is not None and "config" not in kw and hasattr(args, "to_dict"):
                try:
                    kw["config"] = args.to_dict()
                except Exception:
                    pass
            self._run = init(**kw)
        return self._run

    def on_train_begin(self, args: Any, state: Any, control: Any, **kwargs: Any) -> Any:
        _ = kwargs
        run = self._ensure_run(args, state)
        if run is not None and args is not None and hasattr(args, "to_dict"):
            try:
                cfg = args.to_dict()
                if isinstance(cfg, Mapping):
                    missing = {k: v for k, v in cfg.items() if k not in run.config}
                    if missing:
                        run.config.update(missing, allow_val_change=True)
            except Exception:
                pass
        return control

    def on_log(self, args: Any, state: Any, control: Any, logs: Mapping[str, Any] | None = None, **kwargs: Any) -> Any:
        _ = kwargs
        if not logs:
            return control
        run = self._ensure_run(args, state)
        if run is None:
            return control
        scalars = _numeric_only(logs)
        if scalars:
            step = int(getattr(state, "global_step", run.step))
            run.log(scalars, step=step)
        return control

    def on_evaluate(
        self,
        args: Any,
        state: Any,
        control: Any,
        metrics: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        return self.on_log(args, state, control, logs=metrics, **kwargs)

    def on_step_end(self, args: Any, state: Any, control: Any, **kwargs: Any) -> Any:
        _ = (args, kwargs)
        is_rank0 = bool(getattr(state, "is_world_process_zero", True))
        local_stop = bool(self._run.should_stop()) if (self._run is not None and is_rank0) else False
        if _sync_distributed_stop(local_stop):
            control.should_training_stop = True
        return control

    def on_train_end(self, args: Any, state: Any, control: Any, **kwargs: Any) -> Any:
        _ = (args, state, kwargs)
        if self._run is not None and self._finish_on_train_end and not self._run.is_finished:
            self._run.finish()
        return control


class LightningLogger:
    """PyTorch Lightning / Fabric-compatible logger backed by `trk.Run`."""

    def __init__(
        self,
        *,
        project: str | None = None,
        name: str | None = None,
        run: Run | None = None,
        **init_kwargs: Any,
    ) -> None:
        self._project = project
        self._name = name
        self._init_kwargs = init_kwargs
        self._run: Run | None = run

    @property
    def experiment(self) -> Run:
        if self._run is None:
            self._run = init(project=self._project, name=self._name, **self._init_kwargs)
        return self._run

    @property
    def name(self) -> str:
        return self.experiment.project

    @property
    def version(self) -> str:
        return self.experiment.id

    @property
    def save_dir(self) -> str:
        return self.experiment.dir

    def save(self) -> None:
        """No-op hook expected by PyTorch Lightning's Trainer/checkpoint loop."""
        return None

    def after_save_checkpoint(self, checkpoint_callback: Any) -> None:
        """No-op hook called unconditionally by PyTorch Lightning's `ModelCheckpoint._save_checkpoint`."""
        _ = checkpoint_callback
        return None

    def log_hyperparams(self, params: Any, *args: Any, **kwargs: Any) -> None:
        _ = (args, kwargs)
        if isinstance(params, Mapping):
            self.experiment.config.update(params, allow_val_change=True)
        elif hasattr(params, "__dict__"):
            self.experiment.config.update(vars(params), allow_val_change=True)

    def log_metrics(self, metrics: Mapping[str, Any], step: int | None = None) -> None:
        scalars = _numeric_only(metrics)
        if scalars:
            self.experiment.log(scalars, step=step)

    def finalize(self, status: str = "success") -> None:
        if self._run is not None and not self._run.is_finished:
            exit_code = 0 if status in ("success", "finished") else 1
            self._run.finish(exit_code=exit_code)


def init_distributed(
    *,
    project: str | None = None,
    name: str | None = None,
    id: str | None = None,
    rank: int | None = None,
    local_rank: int | None = None,
    world_size: int | None = None,
    attempt_token: str | None = None,
    env: Mapping[str, str] | None = None,
    **kwargs: Any,
) -> Run:
    """Multi-rank helper for `torch.distributed`, `torchrun`, TorchTitan, and SLURM jobs.

    Automatically resolves `(rank, local_rank, world_size)`, assigns deterministic
    `writer_label="rank-{rank}"`, sets `leader=(rank == 0)`, and derives a shared
    `client_attempt_token` so all ranks write cleanly into the same run attempt without clashes.
    """
    e = env if env is not None else os.environ
    resolved_rank = rank
    if resolved_rank is None:
        for key in ("RANK", "SLURM_PROCID", "PMI_RANK"):
            if key in e:
                resolved_rank = int(e[key])
                break
        else:
            resolved_rank = 0

    resolved_local_rank = local_rank
    if resolved_local_rank is None:
        for key in ("LOCAL_RANK", "SLURM_LOCALID"):
            if key in e:
                resolved_local_rank = int(e[key])
                break
        else:
            resolved_local_rank = resolved_rank
    # CPU / headless torchrun can set LOCAL_RANK=-1; clamp negative local_rank to 0 for GPU probing.
    effective_gpu_idx = max(0, int(resolved_local_rank))

    resolved_world = world_size
    if resolved_world is None:
        for key in ("WORLD_SIZE", "SLURM_NTASKS"):
            if key in e:
                resolved_world = int(e[key])
                break
        else:
            resolved_world = 1

    shared_token = attempt_token
    job_id = _valid_job_id(e.get("SLURM_JOB_ID")) or _valid_job_id(e.get("TORCHELASTIC_RUN_ID"))
    if shared_token is None:
        token_seed = job_id or _valid_job_id(e.get("MASTER_PORT")) or "local"
        restart = e.get("SLURM_RESTART_COUNT") or e.get("TORCHELASTIC_RESTART_COUNT") or "0"
        shared_token = f"ddp-{token_seed}-r{restart}"

    # Derive a shared run id across ranks when omitted and job/run env vars are present.
    # Under world_size > 1, fail fast rather than silently splitting ranks across N random run IDs.
    resolved_id = _valid_job_id(id) or _valid_job_id(e.get("WANDB_RUN_ID")) or (f"ddp-{job_id}" if job_id else None)
    if resolved_id is not None:
        resolved_id = normalize_slug(str(resolved_id))
    elif resolved_world > 1:
        raise InvalidArgumentError(
            "init_distributed() requires an explicit `id` (or WANDB_RUN_ID / SLURM_JOB_ID / "
            "valid TORCHELASTIC_RUN_ID) when world_size > 1 so all ranks join the same run"
        )
    else:
        resolved_id = generate_run_id()

    if "local_gpu_idx" in kwargs:
        raw_gpu_idx = kwargs["local_gpu_idx"]
        if isinstance(raw_gpu_idx, bool) or not isinstance(raw_gpu_idx, int) or raw_gpu_idx < 0:
            raise InvalidArgumentError(f"local_gpu_idx must be a non-negative integer, got {raw_gpu_idx!r}")

    # Scope spool_dir per rank so multiple local ranks sharing `dir` / cwd never hit SpoolLockedError.
    rank_label = f"rank-{resolved_rank}"
    if "spool_dir" in kwargs and kwargs["spool_dir"] is not None:
        sp = Path(kwargs["spool_dir"]).resolve()
        kwargs["spool_dir"] = sp if sp.name == rank_label else (sp / rank_label)
    else:
        base_dir_raw = kwargs.get("dir") or e.get("TRK_DIR") or e.get("WANDB_DIR")
        base_root = Path(base_dir_raw).resolve() if base_dir_raw else (Path.cwd() / ".trk").resolve()
        raw_project = project or e.get("TRK_PROJECT") or e.get("WANDB_PROJECT") or "default"
        resolved_project = resolve_project_slug(raw_project, kwargs.get("entity") or e.get("WANDB_ENTITY"))
        kwargs["spool_dir"] = base_root / "runs" / resolved_project / resolved_id / rank_label

    kwargs.setdefault("writer_label", rank_label)
    kwargs.setdefault("leader", resolved_rank == 0)
    kwargs.setdefault("client_attempt_token", shared_token)
    kwargs.setdefault("local_gpu_idx", effective_gpu_idx)
    host_meta = dict(kwargs.pop("host_meta", None) or {})
    host_meta.update({"rank": resolved_rank, "local_rank": resolved_local_rank, "world_size": resolved_world})
    kwargs["host_meta"] = host_meta

    return init(project=project, name=name, id=resolved_id, **kwargs)


def log_prime_rl_step(
    run: Run,
    step: int,
    episodes: Sequence[Mapping[str, Any]],
    *,
    task: str = "default",
    max_tokens: int | None = None,
    log_scalars: bool = True,
) -> int | None:
    """Logs a `prime-rl` / GRPO rollout batch plus summary reward & pass-rate scalars."""
    if not episodes:
        return None
    rollouts: list[dict[str, Any]] = []
    rewards: list[float] = []
    passes = 0
    for idx, ep in enumerate(episodes):
        reward = float(ep.get("reward", 0.0))
        rewards.append(reward)
        raw_status = ep.get("status")
        is_pass = (str(raw_status) == "pass") if raw_status is not None else (reward > 0)
        if is_pass:
            passes += 1
        ep_id_raw = ep.get("episode_id", idx)
        episode_id = int(ep_id_raw) if isinstance(ep_id_raw, int) else idx
        item: dict[str, Any] = {
            "episode_id": episode_id,
            "env_id": str(ep.get("env_id", ep.get("task", task))),
            "prompt": str(ep.get("prompt", "")),
            "completion": str(ep.get("completion", ep.get("response", ""))),
            "reward": reward,
            "tokens": int(ep.get("tokens", ep.get("tokens_out", 0))),
            "prompt_tokens": int(ep.get("prompt_tokens", ep.get("tokens_in", 0))),
            "verifier": str(ep.get("verifier", "ok" if is_pass else "fail")),
        }
        # Only set `status` when explicitly provided so the server can infer `trunc` from `max_tokens`.
        if raw_status is not None:
            item["status"] = str(raw_status)
        if "latency_ms" in ep or "verifier_ms" in ep:
            item["verifier_ms"] = float(ep.get("verifier_ms", ep.get("latency_ms", 0.0)))
        rollouts.append(item)
    seq = run.log_rollouts(step, rollouts, max_tokens=max_tokens)
    if log_scalars and rewards:
        run.log(
            {
                "rollout/reward_mean": sum(rewards) / len(rewards),
                "rollout/reward_max": max(rewards),
                "rollout/pass_rate": passes / len(rewards),
            },
            step=step,
        )
    return seq


class OptunaCallback:
    """Optuna `study.optimize(..., callbacks=[OptunaCallback(...)])` tracker.

    Logs each completed trial as an individual `trk` run grouped by `study.study_name`,
    keeping HPO orchestration cleanly external to `trk-server`.
    """

    def __init__(
        self,
        *,
        project: str | None = None,
        metric_name: str = "value",
        group: str | None = None,
        **init_kwargs: Any,
    ) -> None:
        self._project = project
        self._metric_name = metric_name
        self._group = group
        self._init_kwargs = init_kwargs

    def __call__(self, study: Any, trial: Any) -> None:
        study_name = str(getattr(study, "study_name", "optuna"))
        trial_num = int(getattr(trial, "number", 0))
        params = dict(getattr(trial, "params", {}) or {})
        state_obj = getattr(trial, "state", None)
        state_name = getattr(state_obj, "name", str(state_obj or "COMPLETE"))
        run_group = self._group or study_name

        run = init(
            project=self._project or study_name,
            name=f"{study_name}-trial-{trial_num}",
            group=run_group,
            config={**params, "_optuna_trial": trial_num, "_optuna_state": state_name},
            **self._init_kwargs,
        )
        exit_code = 1 if state_name.upper() == "FAIL" else 0
        try:
            val = getattr(trial, "value", None)
            if isinstance(val, (int, float)) and not isinstance(val, bool):
                run.log({self._metric_name: float(val)}, step=trial_num)
                run.summary[self._metric_name] = float(val)
            else:
                vals = getattr(trial, "values", None)
                if isinstance(vals, Sequence):
                    metrics = {
                        f"{self._metric_name}_{i}": float(v)
                        for i, v in enumerate(vals)
                        if isinstance(v, (int, float)) and not isinstance(v, bool)
                    }
                    if metrics:
                        run.log(metrics, step=trial_num)
                        run.summary.update(metrics)
        except Exception:
            exit_code = 1
            raise
        finally:
            run.finish(exit_code=exit_code)


__all__ = [
    "HuggingFaceCallback",
    "LightningLogger",
    "OptunaCallback",
    "init_distributed",
    "log_prime_rl_step",
]
