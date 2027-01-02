from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

import trk
import trk.wandb as trk_wandb

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_disabled_mode_has_zero_disk_or_network_side_effects(tmp_path: Path) -> None:
    target_dir = tmp_path / "should-not-exist"
    with trk_wandb.init(
        project="disabled-proj",
        name="disabled-run",
        dir=target_dir,
        mode="disabled",
        config={"lr": 1e-3},
    ) as run:
        assert run.disabled is True
        assert run.url is None
        trk_wandb.log({"loss": 0.5, "nested": {"acc": 0.9}})
        assert trk_wandb.alert(title="x", text="y") is False
        assert trk_wandb.save("*.py") == []
        art = trk_wandb.Artifact("a", type="dataset")
        logged = trk_wandb.log_artifact(art)
        assert logged.state == "COMMITTED"
        assert trk_wandb.config.lr == 1e-3
        assert trk_wandb.summary["loss"] == 0.5

    assert trk_wandb.run is None
    assert not target_dir.exists()


def test_singleton_proxies_reinit_and_env_mode(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WANDB_MODE", "offline")
    monkeypatch.setenv("WANDB_PROJECT", "env-proj")
    monkeypatch.setenv("WANDB_ENTITY", "ml-team")
    monkeypatch.setenv("WANDB_TAGS", "tag1, tag2")

    with pytest.raises(RuntimeError):
        trk_wandb.log({"a": 1})

    r1 = trk_wandb.init(dir=tmp_path, config={"lr": 3e-4})
    assert trk_wandb.run is r1
    assert r1.offline is True
    assert r1.project == "ml-team--env-proj"
    assert r1.tags == ("tag1", "tag2")
    assert trk_wandb.config["lr"] == 3e-4
    trk_wandb.config.batch_size = 64
    assert r1.config["batch_size"] == 64

    # return_previous keeps the existing run
    r_same = trk_wandb.init(dir=tmp_path, reinit="return_previous")
    assert r_same is r1

    # reinit=True finishes r1 and starts r2
    r2 = trk_wandb.init(dir=tmp_path, name="second-run", reinit=True)
    assert r1.is_finished
    assert trk_wandb.run is r2
    trk_wandb.finish()
    assert trk_wandb.run is None


def test_runtime_install_wandb_shim(tmp_path: Path) -> None:
    trk.install_wandb_shim()
    import wandb  # type: ignore[import-not-found]

    assert wandb is trk_wandb
    with wandb.init(project="shim-proj", name="shim-run", dir=tmp_path, mode="offline") as run:
        wandb.log({"loss": 1.23})
        assert wandb.run is run
        assert trk_wandb.run is run
    assert wandb.run is None

    trk.uninstall_wandb_shim()
    assert "wandb" not in sys.modules


def test_wandb_shim_package_dropin_subprocess(tmp_path: Path) -> None:
    shim_dir = REPO_ROOT / "python" / "wandb_shim"
    env = os.environ.copy()
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{shim_dir}{os.pathsep}{existing_pp}" if existing_pp else str(shim_dir)
    script = f"""
import wandb
with wandb.init(project="dropin-proj", name="dropin-run", dir={str(tmp_path)!r}, mode="offline") as run:
    wandb.log({{"loss": 0.25, "nested": {{"acc": 0.99}}}})
    assert wandb.run is run
    assert wandb.summary["nested.acc"] == 0.99
assert wandb.run is None
print("OK")
"""
    res = subprocess.run(
        [sys.executable, "-c", script],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert res.stdout.strip() == "OK"
