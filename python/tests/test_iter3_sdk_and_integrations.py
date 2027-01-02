"""End-to-end tests for Iteration 3 SDK features: WAL v2, profiler, env capture, Api, and integrations."""

from __future__ import annotations

import json
import math
import sys
import time
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import trk
import trk.wandb as wandb
from trk._errors import InvalidArgumentError
from trk.integrations import (
    HuggingFaceCallback,
    LightningLogger,
    OptunaCallback,
    init_distributed,
    log_prime_rl_step,
)


def _sample_kineto_trace() -> dict[str, Any]:
    return {
        "traceEvents": [
            {"name": "aten::mm", "cat": "cpu_op", "ph": "X", "ts": 1000, "dur": 400, "pid": 1, "tid": 1, "args": {"External id": 7}},
            {"name": "ampere_sgemm", "cat": "kernel", "ph": "X", "ts": 1050, "dur": 350, "pid": 0, "tid": 7, "args": {"correlation": 7}},
            {"name": "ncclKernel_AllReduce", "cat": "kernel", "ph": "X", "ts": 1450, "dur": 120, "pid": 0, "tid": 8, "args": {"correlation": 8}},
        ]
    }


def test_python_env_capture_records_runtime_and_uv_lock_digest(tmp_path: Path) -> None:
    (tmp_path / "uv.lock").write_text("version = 1\n", encoding="utf-8")
    env = trk.capture_python_env(cwd=tmp_path)
    assert env["python_version"]
    assert env["platform"]
    assert isinstance(env.get("packages_blake3"), str) and len(env["packages_blake3"]) == 64
    assert isinstance(env.get("uv_lock_blake3"), str) and len(env["uv_lock_blake3"]) == 64
    assert env["uv_lock_bytes"] == len(b"version = 1\n")


def test_wal_v2_routing_torch_profiler_rollouts_console_fork_stop_and_api(
    trk_server: Any,
    tmp_path: Path,
) -> None:
    base = trk_server.url
    api = trk.Api(server=base)

    # 1. Parent run (to test fork_from)
    with trk.init(
        project="iter3-e2e",
        id="parent-run",
        server=base,
        dir=tmp_path / "parent",
        flush_interval=0.05,
        capture_repro=True,
    ) as parent:
        for s in range(6):
            parent.log({"train/loss": 2.0 - s * 0.1}, step=s)

    # 2. Child run with fork_from, checkpoint_inputs, hardware_interval, WAL v2 methods, and stop check
    child = trk.init(
        project="iter3-e2e",
        id="child-run",
        server=base,
        dir=tmp_path / "child",
        flush_interval=0.05,
        fork_from=("parent-run", 5),
        checkpoint_inputs=[{"uri": "s3://ckpts/parent/step-5", "role": "weights", "source_step": 5}],
        hardware_interval=0.1,
        capture_repro=True,
    )
    child.define_metric("eval/acc", goal="maximize", summary="max")
    child.log({"train/loss": 1.25, "eval/acc": 0.85}, step=6)
    child.log_routing(6, "moe/layer0", [12, 34, 56, 78], placement=[3, 2, 1, 0])
    child.log_histogram_counts(6, "grad/hist", [-1.0, 0.0, 1.0], [10, 20])

    # log_torch_profiler via mock torch.profiler.profile object
    class _FakeTorchProfiler:
        def export_chrome_trace(self, path: str) -> None:
            Path(path).write_text(json.dumps(_sample_kineto_trace()), encoding="utf-8")

    child.log_torch_profiler(_FakeTorchProfiler(), step=6, rank=0)

    # log_rollouts via prime-rl helper
    log_prime_rl_step(
        child,
        step=6,
        episodes=[
            {"id": "ep-1", "prompt": "2+2?", "response": "4", "reward": 1.0, "status": "pass"},
            {"id": "ep-2", "prompt": "3+3?", "response": "7", "reward": 0.0, "status": "fail"},
        ],
        task="math",
    )

    # log_console with secret redaction
    child.log_console(["epoch 6 started", "api_key=sk-supersecret-1234567890123456"], stream="stdout")
    stats = child.flush(timeout=10.0)
    assert stats is not None and stats.is_drained

    # Cooperative stop via Api.stop() -> run.check_stop() / run.should_stop()
    assert not child.should_stop()
    stop_resp = api.stop("iter3-e2e", "child-run", reason="operator early stop")
    assert stop_resp["stop_requested"] is True
    assert child.check_stop(timeout=5.0) is True
    assert child.should_stop() is True

    child.finish(timeout=10.0)

    # 3. Verify via trk.Api() & wandb.Api() read/write parity
    wapi = wandb.Api(server=base)
    runs = wapi.runs("iter3-e2e")
    run_ids = {r.id for r in runs}
    assert {"parent-run", "child-run"} <= run_ids

    fetched = wapi.run("iter3-e2e/child-run")
    assert fetched.stop_requested is True
    # Check python_env provenance landed in host_meta
    host_meta = fetched._detail["run"].get("host_meta", {})
    assert "python_env" in host_meta and host_meta["python_env"].get("python_version")

    # Mutate tags, notes, summary and persist via `.update()`
    fetched.tags.append("verified")
    fetched.notes = "updated via ApiRun"
    fetched.summary["best_acc"] = 0.99
    fetched.update()
    reloaded = api.run("iter3-e2e", "child-run")
    assert "verified" in reloaded.tags
    assert reloaded.notes == "updated via ApiRun"

    # Verify history / scan / sql / logs / traces / rollouts / health
    hist = fetched.history(keys=["train/loss", "eval/acc"])
    assert any(row.get("_step") == 6 and abs(row.get("eval/acc", 0.0) - 0.85) < 1e-6 for row in hist)

    sql_rows = api.sql("SELECT name, state FROM runs ORDER BY name", project="iter3-e2e")
    assert len(sql_rows) >= 2

    logs_page = fetched.logs(tail=50)
    texts = [line["text"] for line in logs_page["lines"]]
    assert any("epoch 6 started" in t for t in texts)
    assert all("sk-supersecret-1234567890123456" not in t for t in texts)
    assert any("[redacted]" in t for t in texts)

    traces = fetched.traces()
    assert len(traces) >= 1 and traces[0]["step"] == 6

    rollouts = fetched.rollouts(step=6)
    assert len(rollouts) == 2

    health = fetched.health()
    assert isinstance(health, dict)


def test_framework_and_hpo_integrations(trk_server: Any, tmp_path: Path) -> None:
    base = trk_server.url
    api = trk.Api(server=base)

    # 1. HuggingFaceCallback + cooperative stop -> control.should_training_stop = True
    hf_run = trk.init(project="iter3-hooks", id="hf-run", server=base, dir=tmp_path / "hf", flush_interval=0.05)
    cb = HuggingFaceCallback(hf_run, finish_on_train_end=True)
    state = SimpleNamespace(global_step=1)
    control = SimpleNamespace(should_training_stop=False)
    args = SimpleNamespace(to_dict=lambda: {"lr": 1e-4})
    cb.on_train_begin(args, state, control)
    cb.on_log(args, state, control, logs={"loss": 1.1, "epoch": 0.5, "non_num": "skip"})
    hf_run.flush(timeout=10.0)

    api.stop("iter3-hooks", "hf-run", reason="hf stop test")
    assert hf_run.check_stop(timeout=5.0) is True
    cb.on_step_end(args, state, control)
    assert control.should_training_stop is True
    cb.on_train_end(args, state, control)
    assert hf_run.is_finished

    # 2. LightningLogger
    ll = LightningLogger(project="iter3-hooks", id="pl-run", server=base, dir=tmp_path / "pl", flush_interval=0.05)
    ll.log_hyperparams({"batch_size": 32})
    ll.log_metrics({"val/loss": 0.42}, step=10)
    ll.finalize("success")
    pl_fetched = api.run("iter3-hooks/pl-run")
    assert pl_fetched.state == "finished"

    # 3. Distributed helper (DDP / SLURM env)
    r0 = init_distributed(
        project="iter3-hooks",
        id="ddp-run",
        server=base,
        dir=tmp_path / "ddp0",
        env={"RANK": "0", "LOCAL_RANK": "0", "WORLD_SIZE": "2", "SLURM_JOB_ID": "999"},
        flush_interval=0.05,
    )
    r1 = init_distributed(
        project="iter3-hooks",
        id="ddp-run",
        server=base,
        dir=tmp_path / "ddp1",
        env={"RANK": "1", "LOCAL_RANK": "1", "WORLD_SIZE": "2", "SLURM_JOB_ID": "999"},
        flush_interval=0.05,
    )
    assert r0._leader is True and r1._leader is False
    assert r0._writer_label == "rank-0" and r1._writer_label == "rank-1"
    r0.log({"loss": 0.9}, step=1)
    r1.log({"gpu_util": 98.0}, step=1)
    r1.close(timeout=10.0)
    r0.finish(timeout=10.0)

    # 4. OptunaCallback
    opt_cb = OptunaCallback(project="iter3-optuna", server=base, dir=tmp_path / "opt", flush_interval=0.05)
    fake_study = SimpleNamespace(study_name="lr-sweep")
    for i, (lr, val) in enumerate([(1e-3, 0.45), (3e-4, 0.31)]):
        trial = SimpleNamespace(number=i, params={"lr": lr}, value=val, state=SimpleNamespace(name="COMPLETE"))
        opt_cb(fake_study, trial)
    opt_runs = api.runs("iter3-optuna")
    assert len(opt_runs) == 2


def test_neon_review_regressions(trk_server: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    base = trk_server.url

    # 1. capture_python_env must NOT touch CUDA device queries when CUDA is not initialized
    called_device_name = False

    def _fail_get_device_name(_idx: int) -> str:
        nonlocal called_device_name
        called_device_name = True
        raise AssertionError("get_device_name must not be called before CUDA is initialized")

    fake_torch = SimpleNamespace(
        __version__="2.5.0",
        version=SimpleNamespace(cuda="12.4"),
        cuda=SimpleNamespace(
            is_available=lambda: True,
            is_initialized=lambda: False,
            device_count=lambda: 1,
            get_device_name=_fail_get_device_name,
        ),
    )
    monkeypatch.setitem(sys.modules, "torch", fake_torch)
    env = trk.capture_python_env(include_packages=False)
    assert env["torch_version"] == "2.5.0"
    assert env["cuda_version"] == "12.4"
    assert "gpu_name" not in env and not called_device_name

    # 2. entity/project slug resolution, scan_history step_range + NaN + SummaryValues.lst
    with trk.init(
        entity="team-alpha",
        project="proj-one",
        id="nan-and-range",
        server=base,
        dir=tmp_path / "ent",
        flush_interval=0.05,
    ) as run:
        run.log({"train/loss": 2.0}, step=0)
        run.log({"train/loss": 1.5}, step=1)
        run.log({"train/loss": float("nan")}, step=2)
        run.log({"train/loss": 1.0}, step=3)
        run_path = run.path

    # Positional overrides + api_key accepted
    api = trk.Api({"base_url": base}, api_key=None)
    assert run_path == "team-alpha/proj-one/nan-and-range"
    fetched = api.run(run_path)
    assert fetched.project == "team-alpha--proj-one"
    assert fetched.id == "nan-and-range"
    assert abs(float(fetched.summary["train/loss"]) - 1.0) < 1e-6

    # Runs list via entity/project
    ent_runs = api.runs("team-alpha/proj-one", filters={"state": "finished"}, per_page=10)
    assert any(r.id == "nan-and-range" for r in ent_runs)

    # scan_history with min_step / max_step uses server step_range and reconstructs NaN
    window = list(fetched.scan_history(keys=["train/loss"], min_step=1, max_step=2))
    assert [r["_step"] for r in window] == [1, 2]
    assert abs(window[0]["train/loss"] - 1.5) < 1e-6
    assert math.isnan(window[1]["train/loss"])

    # Invalid arguments rejected cleanly
    with pytest.raises(InvalidArgumentError):
        api.scan("team-alpha--proj-one", "nan-and-range", "train/loss", as_format="xml")
    with pytest.raises(InvalidArgumentError):
        api.runs("team-alpha/proj-one", per_page=-1)
    with pytest.raises(InvalidArgumentError):
        api.runs("team-alpha/proj-one", filters={"unknown_key": "x"})
    with pytest.raises(InvalidArgumentError):
        fetched.download_file("../escape.txt")

    # 3. POST .../query Accept negotiation & Vary: Accept header
    q_body = json.dumps({"kind": "scan", "metric": "train/loss", "view": "lineage"}).encode("utf-8")
    req_json = urllib.request.Request(
        f"{base}/v1/projects/team-alpha--proj-one/runs/nan-and-range/query",
        data=q_body,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req_json, timeout=10.0) as resp:
        assert "application/json" in resp.headers.get("Content-Type", "")
        assert "Accept" in resp.headers.get("Vary", "")

    req_q0 = urllib.request.Request(
        f"{base}/v1/projects/team-alpha--proj-one/runs/nan-and-range/query",
        data=q_body,
        headers={"Content-Type": "application/json", "Accept": "application/json;q=0"},
        method="POST",
    )
    with urllib.request.urlopen(req_q0, timeout=10.0) as resp:
        assert "application/vnd.apache.arrow.file" in resp.headers.get("Content-Type", "")
        assert "Accept" in resp.headers.get("Vary", "")

    # 4. init_distributed sharing the SAME dir with omitted id derives shared id + per-rank spool_dir
    shared_dir = tmp_path / "shared-ddp"
    d0 = init_distributed(
        project="iter3-shared-ddp",
        server=base,
        dir=shared_dir,
        env={"RANK": "0", "LOCAL_RANK": "0", "WORLD_SIZE": "2", "SLURM_JOB_ID": "4242"},
        flush_interval=0.05,
    )
    d1 = init_distributed(
        project="iter3-shared-ddp",
        server=base,
        dir=shared_dir,
        env={"RANK": "1", "LOCAL_RANK": "1", "WORLD_SIZE": "2", "SLURM_JOB_ID": "4242"},
        flush_interval=0.05,
    )
    assert d0.id == d1.id == "ddp-4242"
    assert d0.spool_dir != d1.spool_dir
    assert d0.spool_dir.name == "rank-0" and d1.spool_dir.name == "rank-1"
    # Empty prime-rl episodes returns None without failing
    assert log_prime_rl_step(d0, step=0, episodes=[]) is None
    d1.close(timeout=10.0)
    d0.finish(timeout=10.0)

    # 5. log_torch_profiler on finished run raises BEFORE calling export_chrome_trace
    exported = False

    class _NeverCallProfiler:
        def export_chrome_trace(self, _path: str) -> None:
            nonlocal exported
            exported = True

    with pytest.raises(InvalidArgumentError):
        d0.log_torch_profiler(_NeverCallProfiler())
    assert not exported

    # 6. LightningLogger exposes save_dir, save(), and after_save_checkpoint()
    ll = LightningLogger(project="iter3-shared-ddp", id="pl-save-check", server=base, dir=tmp_path / "pl2", flush_interval=0.05)
    assert ll.save_dir == ll.experiment.dir
    ll.save()
    ll.after_save_checkpoint(SimpleNamespace(best_model_path="/tmp/ckpt.pt"))
    ll.finalize("success")


def test_carbon_review_regressions(trk_server: Any, tmp_path: Path) -> None:
    base = trk_server.url
    api = trk.Api(server=base)

    # 1. Blocker #1: _ensure_remote_run uses Rust-redacted meta.json (never leaks raw secrets)
    secret = "sk-topsecretvalue1234567890abcd"
    run_secret = trk.init(
        project="carbon-regressions",
        id="redacted-repro",
        server=base,
        dir=tmp_path / "redacted",
        flush_interval=10.0,  # ensure _ensure_remote_run wins race before Rust 10s flush
        command=f"python train.py --api-key={secret}",
        capture_repro=True,
    )
    assert run_secret._command is not None and secret not in run_secret._command
    assert run_secret._ensure_remote_run(timeout=5.0) is True
    detail_secret = api.run("carbon-regressions/redacted-repro")
    assert secret not in str(detail_secret._detail["run"].get("command", ""))
    run_secret.finish(timeout=10.0)

    # 2. Blocker #2: ApiRun.update() does NOT stamp `sum` onto untouched `lst` metrics, and decodes non-finite floats
    with trk.init(
        project="carbon-regressions",
        id="summary-dirty-check",
        server=base,
        dir=tmp_path / "sumdirty",
        flush_interval=0.05,
    ) as r:
        r.log({"train/loss": 1.25, "train/inf": float("inf")}, step=0)

    fetched = api.run("carbon-regressions/summary-dirty-check")
    assert fetched.summary["train/loss"] == pytest.approx(1.25)
    assert math.isinf(float(fetched.summary["train/inf"]))
    fetched.tags.append("tag-only")
    fetched.notes = "notes-only"
    fetched.update()
    raw_loss_sum = fetched._detail["run"]["summary"].get("train/loss", {})
    assert "sum" not in raw_loss_sum, f"untouched metric should not get `sum` override: {raw_loss_sum}"

    # Mutating one summary key DOES write `sum` for that key only
    fetched.summary["custom_score"] = 9.5
    fetched.update()
    assert fetched._detail["run"]["summary"]["custom_score"]["sum"] == pytest.approx(9.5)
    assert "sum" not in fetched._detail["run"]["summary"].get("train/loss", {})

    # Api.scan(..., as_format="records") decodes Infinity cleanly
    scan_recs = api.scan("carbon-regressions", "summary-dirty-check", "train/inf", as_format="records")
    assert len(scan_recs) == 1 and math.isinf(scan_recs[0]["value"])

    # 3. Blocker #3: fork_from sets initial step = fork_step + 1 & eagerly validates invalid inputs
    with trk.init(
        project="carbon-regressions",
        id="fork-parent",
        server=base,
        dir=tmp_path / "fparent",
        flush_interval=0.05,
    ) as fp:
        for s in range(6):
            fp.log({"loss": 2.0 - s * 0.1}, step=s)

    with trk.init(
        project="carbon-regressions",
        id="fork-child",
        server=base,
        dir=tmp_path / "fchild",
        flush_interval=0.05,
        fork_from=("fork-parent", 5),
    ) as fc:
        assert fc.step == 6
        fc.log({"loss": 1.1})  # step-less log must land at step 6, NOT step 0
        assert fc.step == 7

    with pytest.raises(InvalidArgumentError):
        trk.init(project="carbon-regressions", id="bad-fork-1", mode="disabled", fork_from=("fork-parent", -1))
    with pytest.raises(InvalidArgumentError):
        trk.init(project="carbon-regressions", id="bad-fork-2", mode="disabled", fork_from=("fork-parent", True))  # type: ignore[arg-type]
    with pytest.raises(InvalidArgumentError):
        trk.init(project="carbon-regressions", id="bad-fork-3", mode="disabled", fork_from=("bad slug!!", 5))

    # 4. Blocker #4: init_distributed TORCHELASTIC_RUN_ID="none", WORLD_SIZE>1 fail-fast, LOCAL_RANK=-1 clamp
    with pytest.raises(InvalidArgumentError):
        init_distributed(
            project="carbon-regressions",
            mode="disabled",
            env={"RANK": "0", "WORLD_SIZE": "2", "TORCHELASTIC_RUN_ID": "none"},
        )
    with pytest.raises(InvalidArgumentError):
        init_distributed(
            project="carbon-regressions",
            mode="disabled",
            id="bad-gpu",
            local_gpu_idx=-1,
        )
    clamped = init_distributed(
        project="carbon-regressions",
        id="cpu-local-rank",
        server=base,
        dir=tmp_path / "cpu-ddp",
        env={"RANK": "0", "LOCAL_RANK": "-1", "WORLD_SIZE": "1"},
        flush_interval=0.05,
    )
    clamped.finish(timeout=10.0)

    # HuggingFaceCallback: non-rank-0 does not open a run when run=None; explicit run captures args.to_dict()
    non_zero_cb = HuggingFaceCallback(project="carbon-regressions", mode="disabled")
    non_zero_state = SimpleNamespace(global_step=1, is_world_process_zero=False)
    control = SimpleNamespace(should_training_stop=False)
    hf_args = SimpleNamespace(to_dict=lambda: {"learning_rate": 2e-4, "epochs": 3})
    non_zero_cb.on_train_begin(hf_args, non_zero_state, control)
    non_zero_cb.on_log(hf_args, non_zero_state, control, logs={"loss": 1.0})
    assert non_zero_cb._run is None

    explicit_hf = trk.init(project="carbon-regressions", id="hf-cfg", mode="disabled")
    explicit_cb = HuggingFaceCallback(explicit_hf)
    explicit_cb.on_train_begin(hf_args, SimpleNamespace(global_step=0, is_world_process_zero=True), control)
    assert explicit_hf.config["learning_rate"] == pytest.approx(2e-4)
    explicit_hf.finish()

    # OptunaCallback marks FAIL trials as failed state
    opt_cb = OptunaCallback(project="carbon-optuna-fail", server=base, dir=tmp_path / "optfail", flush_interval=0.05)
    fail_trial = SimpleNamespace(number=0, params={"lr": 1.0}, value=None, state=SimpleNamespace(name="FAIL"))
    opt_cb(SimpleNamespace(study_name="fail-study"), fail_trial)
    fail_runs = api.runs("carbon-optuna-fail")
    assert len(fail_runs) == 1
    assert fail_runs[0].name == "fail-study-trial-0"
    assert fail_runs[0].state == "failed"
