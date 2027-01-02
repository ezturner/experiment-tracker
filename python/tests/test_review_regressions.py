from __future__ import annotations

import datetime
import math
import os
import stat
import sys
import types
import warnings
from pathlib import Path
from typing import Any

import pytest

import trk
import trk.wandb as trk_wandb
from trk import Artifact, Config, Histogram, Image, InvalidArgumentError, RunHandle, Summary, Table
from trk._flatten import coerce_scalar, to_json_safe
from trk._native import blake3_bytes
from trk._types import ArtifactEntry


def test_artifact_path_traversal_and_digest_validation(tmp_path: Path) -> None:
    sample = tmp_path / "ok.txt"
    sample.write_text("safe", encoding="utf-8")

    # Unsafe artifact names rejected
    for bad_name in ("../evil", "a/b", "..", "."):
        with pytest.raises((ValueError, InvalidArgumentError)):
            Artifact(bad_name, type="dataset")

    art = Artifact("safe-art", type="dataset")
    for bad_path in ("../escape.txt", "a/../../escape.txt", "/etc/passwd", "a\\b.txt", "bad\0name"):
        with pytest.raises(ValueError):
            art.add_file(sample, name=bad_path)
        with pytest.raises(ValueError):
            with art.new_file(bad_path):
                pass
        with pytest.raises(ValueError):
            art.add_reference("s3://bucket/x", name=bad_path)

    # Malicious entry injected into manifest is rejected before download writes anything
    evil = Artifact("evil-dl", type="dataset")
    evil._entries["../pwn.txt"] = ArtifactEntry(
        path="../pwn.txt", digest=blake3_bytes(b"x"), size=1, local_path=str(sample)
    )
    out_dir = tmp_path / "dl"
    with pytest.raises(ValueError):
        evil.download(root=out_dir)
    assert not (tmp_path / "pwn.txt").exists()

    # Malformed digest rejected
    bad_dig = Artifact("bad-dig", type="dataset")
    bad_dig._entries["ok.txt"] = ArtifactEntry(
        path="ok.txt", digest="../../etc/passwd", size=4, local_path=str(sample)
    )
    with pytest.raises(ValueError):
        bad_dig.download(root=out_dir)

    # Digest mismatch on tampered blob is rejected
    tampered = Artifact("tampered", type="dataset")
    tampered._entries["ok.txt"] = ArtifactEntry(
        path="ok.txt", digest="0" * 64, size=4, local_path=str(sample)
    )
    with pytest.raises(ValueError, match="Digest mismatch"):
        tampered.download(root=out_dir)


def test_artifact_mutable_snapshot_and_symlink_basename(tmp_path: Path) -> None:
    target = tmp_path / "ckpt_hash_abcdef123456.bin"
    target.write_bytes(b"original-bytes")
    link = tmp_path / "latest.pt"
    link.symlink_to(target)

    art = Artifact("model-snap", type="model")
    entry = art.add_file(link, policy="mutable")
    # Symlink basename preserved, not resolved target hash name
    assert entry.path == "latest.pt"

    # Mutate original file AFTER add_file: mutable snapshot keeps original bytes & digest
    target.write_bytes(b"mutated-later-bytes")
    out = Path(art.download(root=tmp_path / "restored"))
    assert (out / "latest.pt").read_bytes() == b"original-bytes"


def test_reinit_semantics_and_unknown_kwargs(tmp_path: Path) -> None:
    with pytest.raises(TypeError, match="unexpected keyword argument"):
        trk_wandb.init(project="p", dir=tmp_path, mode="disabled", bogus_param=123)

    # Distinct runs with the same display name get unique IDs (not silently reopened)
    r1 = trk_wandb.init(project="p", name="same-name", dir=tmp_path, mode="offline")
    assert r1.name == "same-name"
    assert r1.id != "same-name"

    # Default reinit=None returns the active run (matches wandb outside notebooks)
    r_same = trk_wandb.init(project="p", name="other", dir=tmp_path, mode="offline")
    assert r_same is r1

    # reinit="create_new" creates a detached run without replacing global wandb.run
    r_detached = trk_wandb.init(project="p", name="same-name", dir=tmp_path, mode="offline", reinit="create_new")
    assert r_detached is not r1
    assert r_detached.id != r1.id
    assert trk_wandb.run is r1
    r_detached.finish()
    assert trk_wandb.run is r1

    # reinit=True finishes previous run and creates a new singleton
    r2 = trk_wandb.init(project="p", name="same-name", dir=tmp_path, mode="offline", reinit=True)
    assert r1.is_finished
    assert r2.id != r1.id
    assert trk_wandb.run is r2
    trk_wandb.finish()


def test_proxies_are_mappings_and_shim_restores_submodules(tmp_path: Path) -> None:
    with trk_wandb.init(project="proxy-proj", dir=tmp_path, mode="disabled", config={"lr": 1e-3}):
        cfg = Config()
        cfg.update(trk_wandb.config)
        assert cfg["lr"] == 1e-3

        art = Artifact("meta-art", type="dataset", metadata=dict(trk_wandb.config))
        assert art.metadata["lr"] == 1e-3
        assert to_json_safe(trk_wandb.config) == {"lr": 1e-3}
        del trk_wandb.config.lr
        assert "lr" not in trk_wandb.config

        trk_wandb.summary.score = 1.0
        assert to_json_safe(trk_wandb.summary) == {"score": 1.0}
        del trk_wandb.summary.score
        assert "score" not in trk_wandb.summary

    # Verify install() removes pre-loaded wandb.* submodules and uninstall() restores them
    fake_root = types.ModuleType("wandb")
    fake_sub = types.ModuleType("wandb.sdk")
    sys.modules["wandb"] = fake_root
    sys.modules["wandb.sdk"] = fake_sub
    try:
        trk_wandb.install()
        assert sys.modules["wandb"] is trk_wandb
        assert "wandb.sdk" not in sys.modules
        trk_wandb.uninstall()
        assert sys.modules["wandb"] is fake_root
        assert sys.modules["wandb.sdk"] is fake_sub
    finally:
        sys.modules.pop("wandb", None)
        sys.modules.pop("wandb.sdk", None)


def test_tensors_images_tables_histograms_config_summary_edge_cases() -> None:
    # 1-element torch-like tensor with callable .size() and .numel()
    class _TorchOneElem:
        ndim = 1

        def size(self) -> tuple[int]:
            return (1,)

        def numel(self) -> int:
            return 1

        def item(self) -> float:
            return 2.75

    assert coerce_scalar(_TorchOneElem()) == pytest.approx(2.75)
    assert coerce_scalar(10**400) is None  # OverflowError handled cleanly

    # CHW image tensor, matplotlib figure, boolean mask, NaN pixels, ragged rejection
    chw = [[[0.0, 0.5, 1.0, 0.25, 0.75]] * 2 for _ in range(3)]  # 3x2x5 (C=3, H=2, W=5)
    img_chw = Image(chw)
    assert img_chw.width == 5 and img_chw.height == 2
    assert img_chw.data.startswith(b"\x89PNG\r\n\x1a\n")

    img_bool = Image([[True, False], [False, True]])
    assert img_bool.data.startswith(b"\x89PNG\r\n\x1a\n")

    img_nan = Image([[math.nan, math.inf], [-math.inf, 0.5]])
    assert img_nan.data.startswith(b"\x89PNG\r\n\x1a\n")

    with pytest.raises(ValueError, match="ragged"):
        Image([[1, 2], [3]])

    class _FakeFig:
        def savefig(self, buf: Any, format: str = "png") -> None:
            _ = format
            buf.write(img_bool.data)

    img_fig = Image(_FakeFig())
    assert img_fig.data == img_bool.data

    # Table with DataFrame passed as `data`, image cell serialized cleanly, add_column guard
    class _FakeDF:
        columns = ["id", "val"]

        def itertuples(self, index: bool = False, name: Any = None):
            _ = (index, name)
            return [(1, "a"), (2, "b")]

    t_df = Table(data=_FakeDF())
    assert t_df.columns == ["id", "val"]
    assert t_df.data == [[1, "a"], [2, "b"]]

    t_media = Table(columns=["img"], data=[[img_bool]])
    j = t_media.to_json_dict()
    assert isinstance(j["data"][0][0], dict)
    assert j["data"][0][0]["_type"] == "image-file"

    t_empty = Table(columns=["a", "b"])
    with pytest.raises(ValueError):
        t_empty.add_column("c", [1, 2])

    # Histogram: generator, nested list of arrays, invalid np_histogram density rejected
    h_gen = Histogram((x * 0.5 for x in range(10)), num_bins=5)
    assert sum(h_gen.histogram) == 10
    with pytest.raises(ValueError):
        Histogram(np_histogram=([0.25, 0.75], [0.0, 1.0, 2.0]))
    with pytest.raises(ValueError):
        Histogram(np_histogram=([1, 2], [0.0, 1.0, 1.0]))

    # Config atomic update on conflict (earlier keys NOT mutated)
    cfg = Config({"a": 1, "b": 2})
    with pytest.raises(ValueError):
        cfg.update({"c": 3, "a": 99}, allow_val_change=False)
    assert "c" not in cfg and cfg["a"] == 1

    # Summary: overwriting numeric with string clears explicit float; deleting clears it
    s = Summary()
    s["x"] = 42.0
    assert s.to_trk_summary()["x"]["sum"] == 42.0
    s["x"] = "not-a-number"
    assert "x" not in s.to_trk_summary()
    s["y"] = 7.0
    del s["y"]
    assert "y" not in s.to_trk_summary()


def test_buffered_step_monotonicity_watch_params_and_timedelta_alert(tmp_path: Path) -> None:
    with trk_wandb.init(project="edge-proj", dir=tmp_path, mode="offline") as run:
        # Buffered step=5 then out-of-order step=4 must NOT move step 5's data to step 4
        run.log({"a": 1.0}, step=5, commit=False)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            run.log({"b": 2.0}, step=4)
        assert len(caught) == 1
        assert "a" not in run.summary  # still buffered at step 5
        run.log({"c": 3.0}, step=5, commit=True)
        assert run.summary["a"] == 1.0 and run.summary["c"] == 3.0 and "b" not in run.summary

        # timedelta accepted by alert()
        assert run.alert("t", "msg", wait_duration=datetime.timedelta(seconds=30)) is True
        assert run.alert("t", "msg", wait_duration=datetime.timedelta(seconds=30)) is False

        # watch() with log="parameters" via forward hook + NaN gradient preservation
        class _Handle:
            def __init__(self, lst: list[Any], fn: Any) -> None:
                self._lst = lst
                self._fn = fn

            def remove(self) -> None:
                if self._fn in self._lst:
                    self._lst.remove(self._fn)

        class _Param:
            requires_grad = True

            def __init__(self, vals: list[float]) -> None:
                self._vals = vals
                self.hooks: list[Any] = []

            def tolist(self) -> list[float]:
                return list(self._vals)

            def register_hook(self, fn: Any) -> _Handle:
                self.hooks.append(fn)
                return _Handle(self.hooks, fn)

        class _Model:
            def __init__(self) -> None:
                self.p = _Param([3.0, 4.0])
                self.fwd_hooks: list[Any] = []

            def named_parameters(self):
                return [("w", self.p)]

            def register_forward_hook(self, fn: Any) -> _Handle:
                self.fwd_hooks.append(fn)
                return _Handle(self.fwd_hooks, fn)

            def forward(self) -> None:
                for fn in list(self.fwd_hooks):
                    fn(self, (), None)

        m1, m2 = _Model(), _Model()
        run.watch([m1, m2], log="parameters", log_freq=1)
        m1.forward()
        m2.forward()
        run.flush()
        assert run.summary["parameters/model_0.w.norm"] == pytest.approx(5.0)
        assert run.summary["parameters/model_1.w.norm"] == pytest.approx(5.0)

        m3 = _Model()
        run.watch(m3, log="gradients", log_freq=1)
        for fn in list(m3.p.hooks):
            fn([1.0, math.nan])
        run.flush()
        assert math.isnan(run.summary["gradients/model_2.w.norm"])


def test_native_handle_timeout_cap_close_then_finish_and_credentials_mode(tmp_path: Path) -> None:
    # Huge timeout raises InvalidArgumentError instead of panicking
    h = RunHandle("", "p", "r", tmp_path / "sp", offline=True)
    with pytest.raises(InvalidArgumentError):
        h.flush(timeout_secs=1e20)
    h.close()
    # Calling finish() after close() raises InvalidArgumentError (cannot falsely claim finished)
    with pytest.raises(InvalidArgumentError):
        h.finish()

    # Credentials file is written with 0600 permissions and tokens are server-scoped
    trk_wandb.login(host="http://server-a:8080", key="token-a")
    trk_wandb.login(host="http://server-b:8080", key="token-b")
    creds_path = tmp_path / "creds.json"
    mode = stat.S_IMODE(os.stat(creds_path).st_mode)
    assert mode == 0o600

    from trk._run import resolve_server_and_token

    assert resolve_server_and_token(server="http://server-a:8080") == ("http://server-a:8080", "token-a")
    assert resolve_server_and_token(server="http://server-b:8080") == ("http://server-b:8080", "token-b")
    assert resolve_server_and_token(server="http://other:9999") == ("http://other:9999", None)

    # Switching host without passing a key must NOT leak the previous host's token to the new host
    trk_wandb.login(host="http://server-c:8080")
    assert resolve_server_and_token() == ("http://server-c:8080", None)


def test_non_leader_finish_does_not_finish_run_or_overwrite_summary(tmp_path: Path, trk_server) -> None:
    run_id = "multi-rank-shared"
    # Leader opens run, logs step 0, and stays running
    leader = trk.init(
        project="leader-proj",
        id=run_id,
        dir=tmp_path / "leader",
        server=trk_server.url,
        writer_label="rank-0",
        leader=True,
        flush_interval=0.05,
    )
    leader.log({"loss": 1.0})
    leader.summary["leader_only"] = 42.0
    leader.flush()

    # Non-leader worker calls explicit finish() -> must close only, NOT mark run finished or patch summary
    worker = trk.init(
        project="leader-proj",
        id=run_id,
        dir=tmp_path / "worker",
        server=trk_server.url,
        writer_label="rank-1",
        client_attempt_token=leader.native_handle.active_attempt_token,  # type: ignore[union-attr]
        leader=False,
        flush_interval=0.05,
    )
    worker.log({"worker/loss": 2.0})
    worker.summary["leader_only"] = 999.0
    worker.finish()

    client = trk.Client(trk_server.url)
    mid_detail = client.get_run("leader-proj", run_id)
    assert mid_detail["run"]["state"] == "running"
    assert mid_detail["run"]["summary"]["leader_only"]["sum"] == pytest.approx(42.0)

    leader.finish()
    end_detail = client.get_run("leader-proj", run_id)
    assert end_detail["run"]["state"] == "finished"


def test_fractional_step_metric_permanently_disables_custom_step_routing(tmp_path: Path, trk_server) -> None:
    with trk_wandb.init(
        project="frac-step-proj",
        id="frac-run",
        dir=tmp_path,
        server=trk_server.url,
        flush_interval=0.05,
    ):
        trk_wandb.define_metric("val/*", step_metric="epoch")
        trk_wandb.log({"epoch": 0.0, "val/loss": 2.0})  # step 0
        trk_wandb.log({"epoch": 0.5, "val/loss": 1.5})  # fractional -> default step 1 (NOT stale 0!)
        trk_wandb.log({"epoch": 1.0, "val/loss": 1.0})  # stays on default step 2

    client = trk.Client(trk_server.url)
    detail = client.get_run("frac-step-proj", "frac-run")
    metrics = {m["name"]: m for m in detail["metrics"]}
    assert metrics["val/loss"]["samples"] == 3
    assert metrics["val/loss"]["first"] == 0
    assert metrics["val/loss"]["last"] == 2


def test_aux_backlog_never_starves_final_metadata_patch(tmp_path: Path, trk_server) -> None:
    import time as _time

    with trk_wandb.init(
        project="aux-budget-proj",
        id="aux-budget-run",
        dir=tmp_path,
        server=trk_server.url,
        flush_interval=0.05,
        finish_timeout=1.5,
    ) as run:
        trk_wandb.log({"loss": 0.5})
        trk_wandb.summary["final_metric"] = 7.5
        # Enqueue a slow aux job that exceeds finish_timeout; final PATCH must still succeed!
        run._enqueue_aux(lambda: _time.sleep(3.0))
        run.finish(exit_code=1, timeout=1.5)

    client = trk.Client(trk_server.url)
    detail = client.get_run("aux-budget-proj", "aux-budget-run")
    assert detail["run"]["state"] == "failed"
    assert detail["run"]["summary"]["final_metric"]["sum"] == pytest.approx(7.5)


def test_histogram_then_exception_keeps_failed_state_and_bounds_finish_timeout(tmp_path: Path, trk_server) -> None:
    """Regression: Histogram aux upload -> POST /attempts must NOT flip state='failed' back to 'running'."""
    with pytest.raises(RuntimeError, match="boom after histogram"):
        with trk_wandb.init(
            project="hist-fail-proj",
            id="hist-fail-run",
            dir=tmp_path,
            server=trk_server.url,
            flush_interval=0.05,
        ):
            # Log ONLY a Histogram (no prior flushed scalars) and immediately raise!
            trk_wandb.log({"grads": Histogram([0.1, 0.2, 0.5, 0.9], num_bins=4)})
            trk_wandb.summary["last_note"] = 123.0
            raise RuntimeError("boom after histogram")

    client = trk.Client(trk_server.url)
    detail = client.get_run("hist-fail-proj", "hist-fail-run")
    assert detail["run"]["state"] == "failed"
    assert detail["run"]["summary"]["last_note"]["sum"] == pytest.approx(123.0)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="Unix fork() not available")
def test_fork_child_readonly_and_closed_calls_do_not_spawn_fork_spool(tmp_path: Path) -> None:
    """Regression: repr(handle), handle.spool_dir, stats, flush, close in child must not create fork-<pid>/."""
    spool = tmp_path / "parent-spool"
    handle = RunHandle("http://127.0.0.1:1", "fork-ro-proj", "r1", spool, offline=True)
    handle.log_point(0, "loss", 1.0)

    # Case 1: Live handle forked; child only calls repr / spool_dir / stats / flush / close.
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", category=DeprecationWarning, message=".*multi-threaded.*")
        pid1 = os.fork()
    if pid1 == 0:
        try:
            _ = repr(handle)
            _ = handle.spool_dir
            _ = handle.stats()
            _ = handle.flush(0.1)
            _ = handle.close(0.1)
            os._exit(0)
        except BaseException:
            os._exit(9)
    _, st1 = os.waitpid(pid1, 0)
    assert os.WIFEXITED(st1) and os.WEXITSTATUS(st1) == 0
    assert not (spool / f"fork-{pid1}").exists()

    # Case 2: Parent closes handle BEFORE fork(); child calls repr / stats / flush / finish.
    handle.finish(0.1)
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", category=DeprecationWarning, message=".*multi-threaded.*")
        pid2 = os.fork()
    if pid2 == 0:
        try:
            assert handle.is_closed
            _ = repr(handle)
            _ = handle.spool_dir
            _ = handle.stats()
            _ = handle.flush(0.1)
            _ = handle.finish(0.1)
            os._exit(0)
        except BaseException:
            os._exit(9)
    _, st2 = os.waitpid(pid2, 0)
    assert os.WIFEXITED(st2) and os.WEXITSTATUS(st2) == 0
    assert not (spool / f"fork-{pid2}").exists()


def test_nits_summary_none_delete_step_metric_commit_false_cross_project_artifact_and_sync(
    tmp_path: Path, trk_server, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. summary="none" and del summary[key] do not leak into to_trk_summary()
    with trk_wandb.init(project="nit-proj", id="nit-run", dir=tmp_path, mode="offline") as run:
        trk_wandb.define_metric("suppressed", summary="none")
        trk_wandb.define_metric("eval/*", step_metric="eval/step")
        trk_wandb.log({"suppressed": 1.0, "keep": 2.0, "drop_me": 3.0})
        del run.summary["drop_me"]
        wire = run.summary.to_trk_summary()
        assert "suppressed" not in wire
        assert "drop_me" not in wire
        assert "keep" in wire

        # Custom step_metric respects commit=False and out-of-order rejection
        run.log({"eval/step": 50, "eval/acc": 0.9}, step=10, commit=False)
        assert "eval/acc" not in run.summary  # not emitted yet until commit!
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            run.log({"eval/step": 10, "eval/acc": 0.1}, step=5)
        assert len(caught) == 1
        assert "eval/acc" not in run.summary  # out-of-order step did not leak custom metric!
        run.log({"other": 1.0}, step=10, commit=True)
        assert run.summary["eval/acc"] == pytest.approx(0.9)

        # Log an artifact in project "nit-proj" and update config after init
        f = tmp_path / "data.txt"
        f.write_text("cross-project-payload", encoding="utf-8")
        art = Artifact("shared-ds", type="dataset")
        art.add_file(f)
        run.log_artifact(art, aliases=["v-shared"])
        run.config.update({"post_init_key": "synced-later"})
        spool_dir = run.spool_dir

    # 2. Cross-project `use_artifact("project/name:alias")`
    with trk_wandb.init(project="consumer-proj", id="consumer-run", dir=tmp_path, mode="offline") as consumer:
        used = consumer.use_artifact("nit-proj/shared-ds:v-shared")
        dl = Path(used.download(root=tmp_path / "cross-dl"))
        assert (dl / "data.txt").read_text(encoding="utf-8") == "cross-project-payload"

    # 3. `trk.sync(spool_dir)` picks up TRK_SERVER override for offline spool & patches config/summary
    monkeypatch.setenv("TRK_SERVER", trk_server.url)
    synced = trk.sync(spool_dir, finish=True)
    assert synced.is_drained and synced.run_finished
    client = trk.Client(trk_server.url)
    detail = client.get_run("nit-proj", "nit-run")
    assert detail["run"]["config"]["post_init_key"] == "synced-later"
    # Note: trk-store computes server-side `lst` automatically on ingest; verify SDK summary PATCH
    # did not emit `min`/`max`/`sum` for suppressed or deleted summary keys while patching `keep`.
    for omitted in ("suppressed", "drop_me"):
        entry = detail["run"]["summary"].get(omitted, {})
        assert not ({"min", "max", "sum"} & set(entry.keys())), f"unexpected SDK summary fields for {omitted}: {entry}"
    assert detail["run"]["summary"]["keep"]["lst"] == pytest.approx(2.0)
    assert detail["run"]["summary"]["keep"]["min"] == pytest.approx(2.0)


