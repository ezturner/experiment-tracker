from __future__ import annotations

import math
import warnings
from pathlib import Path
from typing import Any

import pytest

import trk
import trk.wandb as wandb
from trk._flatten import coerce_scalar, flatten_log_payload, to_json_safe


class _FakeScalarTensor:
    """Duck-typed 0-d PyTorch / NumPy scalar."""

    ndim = 0

    def __init__(self, val: Any) -> None:
        self._val = val

    def item(self) -> Any:
        return self._val


class _FakeArrayTensor:
    """Duck-typed multi-element tensor (not a scalar)."""

    ndim = 2
    size = 4

    def item(self) -> Any:
        raise ValueError("can only convert an array of size 1 to a Python scalar")

    def tolist(self) -> list[list[float]]:
        return [[1.0, 2.0], [3.0, 4.0]]


def test_nested_dict_flattening_and_special_floats() -> None:
    payload = {
        "loss": 0.42,
        "flag": True,
        "none_val": None,
        "nan_val": float("nan"),
        "pos_inf": float("inf"),
        "neg_inf": float("-inf"),
        "tensor_scalar": _FakeScalarTensor(3.25),
        "train": {
            "lr": 1e-4,
            "grad": {"norm": 2.5, "clipped": False},
        },
        "text": "hello",
        "table": wandb.Table(columns=["a"], data=[[1]]),
        "_step": 999,
        "_timestamp": 12345,
        "_runtime": 1.2,
    }
    scalars, media, other = flatten_log_payload(payload)

    assert scalars["loss"] == pytest.approx(0.42)
    assert scalars["flag"] == 1.0
    assert math.isnan(scalars["nan_val"])
    assert math.isinf(scalars["pos_inf"]) and scalars["pos_inf"] > 0
    assert math.isinf(scalars["neg_inf"]) and scalars["neg_inf"] < 0
    assert scalars["tensor_scalar"] == pytest.approx(3.25)
    assert scalars["train.lr"] == pytest.approx(1e-4)
    assert scalars["train.grad.norm"] == pytest.approx(2.5)
    assert scalars["train.grad.clipped"] == 0.0
    assert "none_val" not in scalars
    assert "_step" not in scalars
    assert "table" in media
    assert other["text"] == "hello"

    assert coerce_scalar(_FakeArrayTensor()) is None
    assert to_json_safe({"a": math.nan, "b": math.inf, "c": -math.inf, "t": _FakeArrayTensor()}) == {
        "a": "NaN",
        "b": "Infinity",
        "c": "-Infinity",
        "t": [[1.0, 2.0], [3.0, 4.0]],
    }


def test_partial_steps_and_monotonic_enforcement(tmp_path: Path) -> None:
    run = trk.init(project="steps-proj", name="steps-run", dir=tmp_path, mode="offline")

    # Partial step via commit=False accumulates and commits as a single WAL record on commit=True
    run.log({"train/loss": 1.5}, commit=False)
    assert run.step == 0
    assert run.stats().latest_seq == 0  # type: ignore[union-attr]

    run.log({"train/acc": 0.4}, commit=True)
    assert run.step == 1
    assert run.stats().latest_seq == 1  # type: ignore[union-attr]

    # Auto-increment step
    run.log({"train/loss": 1.2})
    assert run.step == 2
    assert run.stats().latest_seq == 2  # type: ignore[union-attr]

    # Explicit step jumping forward, then partial update at the same explicit step
    run.log({"train/loss": 0.9}, step=10)
    run.log({"eval/loss": 0.85}, step=10)
    assert run.step == 11
    assert run.stats().latest_seq == 4  # type: ignore[union-attr]

    # Out-of-order step (< last committed step 10) emits warning and is dropped
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        run.log({"train/loss": 99.0}, step=5)
    assert len(caught) == 1
    assert "out-of-order" in str(caught[0].message).lower()
    assert run.stats().latest_seq == 4  # type: ignore[union-attr]
    assert run.summary["train/loss"] == pytest.approx(0.9)

    # Uncommitted partial step at the end is flushed cleanly by finish()
    run.log({"final/loss": 0.1}, commit=False)
    assert run.stats().latest_seq == 4  # type: ignore[union-attr]
    fin = run.finish()
    assert fin is not None and fin.latest_seq == 5
    assert run.summary["final/loss"] == pytest.approx(0.1)


def test_define_metric_summary_rules_and_custom_step_metric(tmp_path: Path, trk_server) -> None:
    with wandb.init(
        project="define-metric-proj",
        name="dm-run",
        id="dm-run",
        dir=tmp_path,
        server=trk_server.url,
        flush_interval=0.05,
    ) as run:
        wandb.define_metric("loss", summary="min", goal="minimize")
        wandb.define_metric("acc", summary="max", goal="maximize")
        wandb.define_metric("lr", summary="mean")
        wandb.define_metric("hidden_metric", summary="none")
        wandb.define_metric("eval/*", step_metric="eval/step", summary="best", goal="maximize")

        wandb.log({"loss": 2.0, "acc": 0.5, "lr": 1e-3, "hidden_metric": 7.0})
        wandb.log({"loss": 0.5, "acc": 0.9, "lr": 3e-3, "hidden_metric": 8.0})
        wandb.log({"loss": 1.0, "acc": 0.7, "lr": 2e-3, "hidden_metric": 9.0})

        # Custom x-axis step via eval/step
        wandb.log({"eval/step": 100, "eval/f1": 0.75})
        wandb.log({"eval/step": 200, "eval/f1": 0.88})
        wandb.log({"eval/step": 300, "eval/f1": 0.82})

        assert run.summary["loss"] == pytest.approx(0.5)
        assert run.summary["acc"] == pytest.approx(0.9)
        assert run.summary["lr"] == pytest.approx(2e-3)
        assert "hidden_metric" not in run.summary
        assert run.summary["eval/f1"] == pytest.approx(0.88)

    client = trk.Client(trk_server.url)
    detail = client.get_run("define-metric-proj", "dm-run")
    metrics = {m["name"]: m for m in detail["metrics"]}
    assert metrics["eval/f1"]["first"] == 100
    assert metrics["eval/f1"]["last"] == 300
    assert metrics["loss"]["goal"] == "minimize"
