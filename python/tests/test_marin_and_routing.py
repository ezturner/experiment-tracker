from __future__ import annotations

import math
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

import trk
import trk.wandb as wandb
from trk._errors import InvalidArgumentError
from trk._native import RunHandle
from trk._types import Histogram, Routing


class _FakeTensor:
    def __init__(self, data: Any) -> None:
        self._data = data

    def detach(self) -> _FakeTensor:
        return self

    def cpu(self) -> _FakeTensor:
        return self

    def tolist(self) -> Any:
        return self._data


# ------------------------------------------------------------------ unit tests


def test_routing_type_validation_and_serialization() -> None:
    r = Routing([10, 0, 5_000_000_000, 42])
    assert r.experts == 4
    assert r.counts == [10, 0, 5_000_000_000, 42]
    assert r.placement is None
    assert r.to_schema_spec() == {"type": "routing", "experts": 4}
    assert r.to_placement_spec() is None
    assert r.to_json_dict() == {"_type": "routing", "experts": 4, "counts": [10, 0, 5_000_000_000, 42]}

    r_plac = Routing(_FakeTensor([100, 200, 300]), placement=_FakeTensor([2, 0, 1]))
    assert r_plac.counts == [100, 200, 300]
    assert r_plac.placement == [2, 0, 1]
    assert r_plac.to_placement_spec() == {"type": "placement", "logical": [2, 0, 1]}
    assert r_plac == Routing([100, 200, 300], placement=[2, 0, 1])

    with pytest.raises(ValueError):
        Routing([])
    with pytest.raises(ValueError):
        Routing([-1, 2])
    with pytest.raises(ValueError):
        Routing([True, False])
    with pytest.raises(ValueError):
        Routing([1.5, 2.0])
    with pytest.raises(ValueError):
        Routing([10, 20, 30], placement=[0, 0, 1])  # duplicate
    with pytest.raises(ValueError):
        Routing([10, 20, 30], placement=[0, 1, 3])  # out of range
    with pytest.raises(ValueError):
        Routing([10, 20, 30], placement=[0, 1])  # wrong length


def test_fork_spec_validation_and_parsing(tmp_path: Path) -> None:
    with pytest.raises(InvalidArgumentError):
        trk.init(project="p", id="c1", dir=tmp_path, mode="offline", fork_from="parent")  # missing step
    with pytest.raises(InvalidArgumentError):
        trk.init(project="p", id="c2", dir=tmp_path, mode="offline", fork_step=10)  # missing parent
    with pytest.raises(InvalidArgumentError):
        trk.init(project="p", id="c3", dir=tmp_path, mode="offline", fork_from="parent", fork_step=-1)

    with trk.init(project="p", id="c4", dir=tmp_path, mode="offline", fork_from="parent-run?_step=49") as run:
        assert run.history_parent == {"parent_run": "parent-run", "fork_step_inclusive": 49}
        assert run.step == 50

    with trk.init(
        project="p",
        id="c5",
        dir=tmp_path,
        mode="offline",
        history_parent={"parent_run": "parent-run", "fork_step": 99, "pinned_snapshot": 12},
    ) as run:
        assert run.history_parent == {
            "parent_run": "parent-run",
            "fork_step_inclusive": 99,
            "pinned_snapshot": 12,
        }
        assert run.step == 100


# ------------------------------------------------------------------ E2E against live trk serve


def test_e2e_routing_and_histogram_online_offline_and_outage_recovery(
    tmp_path: Path, trk_server
) -> None:
    client = trk.Client(trk_server.url)

    # 1. Online mode: batched multi-layer Routing (with placement) + Histogram via WAL -> TRKB
    with trk.init(
        project="moe-e2e",
        id="online-moe",
        dir=tmp_path / "online",
        server=trk_server.url,
        flush_interval=0.05,
    ) as run:
        for step in range(4):
            run.log(
                {
                    "train/loss": 2.5 - step * 0.2,
                    "grad_hist": Histogram([0.1, 0.2, 0.5, 0.8, 0.9], num_bins=4),
                },
                step=step,
            )
            # Log 4 layers of 8-expert MoE routing in one batched WAL frame.
            # Step 0-1 use logical order; step 2-3 use a rotated physical placement.
            plac = [1, 2, 3, 4, 5, 6, 7, 0] if step >= 2 else None
            run.log_routing(
                step,
                {
                    f"moe/layer_{layer}/expert_counts": Routing(
                        [10 + layer + e + step for e in range(8)],
                        placement=plac,
                    )
                    for layer in range(4)
                },
            )
        # Also test logging Routing directly via run.log()
        run.log({"moe/extra/expert_counts": Routing([1, 2, 3, 4])}, step=4)

    detail = client.get_run("moe-e2e", "online-moe")
    assert detail["run"]["state"] == "finished"
    metrics = {m["name"]: m for m in detail["metrics"]}
    assert metrics["grad_hist"]["kind"] == "fixed_counts"
    assert metrics["grad_hist"]["counts"] == "histogram"
    assert metrics["grad_hist"]["samples"] == 4
    for layer in range(4):
        m = metrics[f"moe/layer_{layer}/expert_counts"]
        assert m["kind"] == "fixed_counts"
        assert m["counts"] == "routing"
        assert m["samples"] == 4
    assert metrics["moe/extra/expert_counts"]["counts"] == "routing"

    schema_types = {s["type"] for s in detail["schemas"]}
    assert {"histogram", "routing", "placement"}.issubset(schema_types)

    # Query routing_sum over the folded layer group and verify non-empty Arrow IPC response.
    hdrs, raw = client.query(
        "moe-e2e",
        "online-moe",
        {"kind": "routing_sum", "group": "moe/layer_N/expert_counts"},
    )
    assert int(hdrs["x-trk-rows"]) == 4 * 8
    assert len(raw) > 0

    # 2. Offline mode: Histogram + Routing spooled locally and synced via `trk.sync()`
    with trk.init(
        project="moe-e2e",
        id="offline-moe",
        dir=tmp_path / "offline",
        mode="offline",
    ) as off_run:
        off_spool = off_run.spool_dir
        for step in range(5):
            off_run.log(
                {
                    "train/loss": 3.0 - step * 0.1,
                    "grad_hist": Histogram([0.0, 0.25, 0.5, 0.75, 1.0], num_bins=4),
                    "moe/layer_0/expert_counts": Routing([100, 200, 300, 400]),
                },
                step=step,
            )
            off_run.log_routing(step, "moe/layer_1/expert_counts", [5, 10, 15, 5_000_000_000])

    sync_stats = trk.sync(off_spool, server=trk_server.url, finish=True)
    assert sync_stats.is_drained
    assert sync_stats.run_finished
    off_detail = client.get_run("moe-e2e", "offline-moe")
    off_metrics = {m["name"]: m for m in off_detail["metrics"]}
    assert off_metrics["train/loss"]["samples"] == 5
    assert off_metrics["grad_hist"]["samples"] == 5
    assert off_metrics["moe/layer_0/expert_counts"]["samples"] == 5
    assert off_metrics["moe/layer_1/expert_counts"]["samples"] == 5

    # 3. Transient unreachable server during online mode -> later `trk.sync()` recovers 100% of counts!
    with trk.init(
        project="moe-e2e",
        id="outage-moe",
        dir=tmp_path / "outage",
        server="http://127.0.0.1:1",  # unreachable
        flush_interval=0.05,
        finish_timeout=0.15,
    ) as outage_run:
        outage_spool = outage_run.spool_dir
        for step in range(3):
            outage_run.log(
                {
                    "train/loss": 1.0 + step,
                    "grad_hist": Histogram([0.1, 0.4, 0.9], num_bins=3),
                },
                step=step,
            )
            outage_run.log_routing(step, "moe/layer_0/expert_counts", [7, 8, 9, 10])

    rec_stats = trk.sync(outage_spool, server=trk_server.url, finish=True)
    assert rec_stats.is_drained
    rec_detail = client.get_run("moe-e2e", "outage-moe")
    rec_metrics = {m["name"]: m for m in rec_detail["metrics"]}
    assert rec_metrics["train/loss"]["samples"] == 3
    assert rec_metrics["grad_hist"]["samples"] == 3
    assert rec_metrics["moe/layer_0/expert_counts"]["samples"] == 3


def test_e2e_nan_inf_fork_lineage_and_multi_rank_shared_dir(tmp_path: Path, trk_server) -> None:
    client = trk.Client(trk_server.url)

    # 1. Parent run with NaN, +Inf, -Inf + Marin-style healthy layers with zero router_bias grad
    with trk.init(
        project="marin-lineage",
        id="parent-535b",
        dir=tmp_path / "shared",
        server=trk_server.url,
        flush_interval=0.05,
    ) as parent:
        for step in range(10):
            loss = math.nan if step == 3 else (math.inf if step == 6 else (-math.inf if step == 7 else 2.5 - step * 0.1))
            payload: dict[str, Any] = {"train/loss": loss}
            for layer in range(4):
                payload[f"grad/norm/stacked_blocks.{layer}.attn.w_o"] = 0.5 + layer * 0.01
                payload[f"grad/norm/stacked_blocks.{layer}.mlp.router_bias"] = 0.0
            parent.log(payload, step=step)

    p_detail = client.get_run("marin-lineage", "parent-535b")
    p_metrics = {m["name"]: m for m in p_detail["metrics"]}
    assert p_metrics["train/loss"]["samples"] == 10
    assert p_metrics["train/loss"]["nan_count"] == 1

    # Verify health endpoint reports 0 dead layers despite router_bias == 0.0 and detects the 1 NaN!
    health = client.health("marin-lineage", "parent-535b")
    assert health["nans"]["count"] == 1
    assert health["layers"] == {"layers": 4, "dead": []}

    # 2. Fork child via `wandb.init(fork_from="parent-535b?_step=5")` (steps 0..=5 inherited!)
    with wandb.init(
        project="marin-lineage",
        id="fork-child-online",
        dir=tmp_path / "shared",
        server=trk_server.url,
        fork_from="parent-535b?_step=5",
        flush_interval=0.05,
    ) as child:
        assert child.step == 6
        for _ in range(4):
            wandb.log({"train/loss": 1.2 - (child.step - 6) * 0.05})

    c_detail = client.get_run("marin-lineage", "fork-child-online")
    assert c_detail["parent"]["name"] == "parent-535b"
    assert c_detail["parent"]["fork_step"] == 5
    # Lineage query on child must see parent steps 0..=5 + child steps 6..=9 = 10 rows!
    hdrs, _ = client.query(
        "marin-lineage",
        "fork-child-online",
        {"kind": "scan", "metrics": ["train/loss"]},
    )
    assert int(hdrs["x-trk-rows"]) == 10

    # 3. Fork child created OFFLINE and synced via `trk.sync()` also links history_parent!
    with trk.init(
        project="marin-lineage",
        id="fork-child-offline",
        dir=tmp_path / "shared",
        mode="offline",
        fork_from="parent-535b",
        fork_step=4,
    ) as off_child:
        off_child_spool = off_child.spool_dir
        off_child.log({"train/loss": 1.1}, step=5)
        off_child.log({"train/loss": 1.0}, step=6)

    trk.sync(off_child_spool, server=trk_server.url, finish=True)
    oc_detail = client.get_run("marin-lineage", "fork-child-offline")
    assert oc_detail["parent"]["name"] == "parent-535b"
    assert oc_detail["parent"]["fork_step"] == 4

    # 4. Multi-rank `client_attempt_token` joining sharing the SAME `dir`!
    shared_token = "marin-job-42-attempt-1"
    ranks = [
        trk.init(
            project="marin-lineage",
            id="multi-rank-run",
            dir=tmp_path / "shared-ranks",
            server=trk_server.url,
            writer_label=f"rank-{r}",
            client_attempt_token=shared_token,
            leader=(r == 0),
            flush_interval=0.05,
        )
        for r in range(3)
    ]
    assert len({rk.spool_dir for rk in ranks}) == 3
    for r, rk in enumerate(ranks):
        assert rk.attempt_token == shared_token
        for step in range(5):
            rk.log({"throughput/mfu": 0.45 + r * 0.01}, step=step)
            rk.log_routing(step, "moe/layer_0/expert_counts", [10 + r, 20 + r, 30 + r, 40 + r])

    # Non-leaders finish/close first; leader finishes last.
    for rk in ranks[1:]:
        rk.finish()
    ranks[0].finish()

    mr_detail = client.get_run("marin-lineage", "multi-rank-run")
    assert mr_detail["run"]["state"] == "finished"
    assert len(mr_detail["attempts"]) == 1
    assert len(mr_detail["writers"]) == 3
    mr_metrics = {m["name"]: m for m in mr_detail["metrics"]}
    assert mr_metrics["throughput/mfu"]["samples"] == 15
    assert mr_metrics["moe/layer_0/expert_counts"]["samples"] == 15


def test_e2e_sigkill_crash_recovery_with_trk_sync_cli(tmp_path: Path, trk_server) -> None:
    """SIGKILL mid-stream -> `trk sync` CLI recovers 100% of spooled scalar + routing records."""
    spool_dir = tmp_path / "crash-spool"
    ready_file = tmp_path / "spooled.flag"

    # Spawn a subprocess that logs 50 steps of scalars + MoE routing in offline/long-flush mode
    # (so nothing is uploaded yet), touches ready_file, and sleeps until SIGKILL.
    script = f"""
import pathlib, time, trk
run = trk.init(
    project="crash-e2e",
    id="killed-run",
    spool_dir={str(spool_dir)!r},
    server={trk_server.url!r},
    flush_interval=3600.0,
)
for step in range(50):
    run.log({{"train/loss": 2.0 - step * 0.01, "grad/norm/total": 0.5}}, step=step)
    run.log_routing(step, "moe/layer_0/expert_counts", [step + 1, step + 2, step + 3, step + 4])
pathlib.Path({str(ready_file)!r}).write_text("ready")
time.sleep(60)
"""
    proc = subprocess.Popen([sys.executable, "-c", script])
    try:
        deadline = time.monotonic() + 15.0
        while not ready_file.is_file() and time.monotonic() < deadline:
            assert proc.poll() is None, f"writer exited early with code {proc.returncode}"
            time.sleep(0.02)
        assert ready_file.is_file(), "writer did not finish spooling within timeout"
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    # Recover using the native `trk sync` CLI binary (matching conftest.py's lookup order).
    repo_root = Path(__file__).resolve().parents[2]
    trk_bin = repo_root / "target" / "debug" / "trk"
    if not trk_bin.is_file():
        trk_bin = repo_root / "target" / "release" / "trk"
    res = subprocess.run(
        [str(trk_bin), "sync", str(spool_dir), "--server", trk_server.url, "--finish"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "synced" in res.stdout.lower() or res.returncode == 0

    client = trk.Client(trk_server.url)
    detail = client.get_run("crash-e2e", "killed-run")
    assert detail["run"]["state"] == "finished"
    metrics = {m["name"]: m for m in detail["metrics"]}
    assert metrics["train/loss"]["samples"] == 50
    assert metrics["grad/norm/total"]["samples"] == 50
    assert metrics["moe/layer_0/expert_counts"]["samples"] == 50
    assert metrics["moe/layer_0/expert_counts"]["counts"] == "routing"
