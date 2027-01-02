from __future__ import annotations

import math
from pathlib import Path

import pytest

import trk
import trk.wandb as wandb


def test_e2e_dropin_wandb_workflow_against_trk_serve(tmp_path: Path, trk_server) -> None:
    wandb.login(host=trk_server.url)

    data_file = tmp_path / "vocab.txt"
    data_file.write_text("alpha\nbeta\ngamma\n", encoding="utf-8")

    with wandb.init(
        project="e2e-wandb",
        name="Train Run #1",
        id="train-run-1",
        group="sweep-42",
        tags=["llm", "e2e"],
        notes="Drop-in wandb compatibility end-to-end test",
        config={"lr": 3e-4, "layers": 12},
        dir=tmp_path / "trk",
        flush_interval=0.05,
    ) as run:
        assert run.url == f"{trk_server.url}/#/projects/e2e-wandb/runs/train-run-1"
        wandb.define_metric("train.loss", summary="min", goal="minimize")
        wandb.config.update({"optimizer": "adamw", "warmup_steps": 100})

        for step in range(20):
            loss = math.nan if step == 7 else (math.inf if step == 14 else 3.0 / (step + 1))
            # Partial step logging
            wandb.log({"train": {"loss": loss}}, step=step, commit=False)
            wandb.log({"train": {"acc": step / 20.0}, "lr": 3e-4}, step=step, commit=True)

        # Media: Histogram (persisted via /schemas + fixed_counts!), Table, Image (graceful blob fallback)
        hist = wandb.Histogram([0.1, 0.2, 0.25, 0.7, 0.9], num_bins=5)
        tbl = wandb.Table(columns=["prompt", "score"], data=[["hello", 0.9], ["world", 0.8]])
        img = wandb.Image([[0, 255], [128, 64]], caption="attention map")
        wandb.log({"grad_hist": hist, "eval_samples": tbl, "attn": img})

        # Alert -> persisted as run event
        assert wandb.alert(title="Check", text="step 20 ok", level=wandb.AlertLevel.INFO, wait_duration=0) is True

        # Save file
        saved = wandb.save(str(data_file), base_path=tmp_path)
        assert len(saved) == 1

        # Artifact -> persisted locally + event on server (gracefully handles 501 on /artifacts)
        art = wandb.Artifact("tokenizer", type="dataset", metadata={"size": 3})
        art.add_file(data_file)
        logged_art = run.log_artifact(art, aliases=["prod", "latest"]).wait()
        assert logged_art.version == "v0"

        # Explicit summary override
        wandb.summary["final_verdict"] = 1.0

    # Verify everything persisted cleanly on trk-server!
    client = trk.Client(trk_server.url)
    detail = client.get_run("e2e-wandb", "train-run-1")
    run_rec = detail["run"]
    assert run_rec["state"] == "finished"
    assert run_rec["display_name"] == "Train Run #1"
    assert run_rec["group"] == "sweep-42"
    assert run_rec["tags"] == ["llm", "e2e"]
    assert run_rec["notes"] == "Drop-in wandb compatibility end-to-end test"
    assert run_rec["config"]["lr"] == pytest.approx(3e-4)
    assert run_rec["config"]["optimizer"] == "adamw"
    assert run_rec["config"]["warmup_steps"] == 100
    assert run_rec["summary"]["final_verdict"]["sum"] == pytest.approx(1.0)
    assert run_rec["summary"]["train.loss"]["min"] == pytest.approx(3.0 / 20.0)

    metrics = {m["name"]: m for m in detail["metrics"]}
    assert metrics["train.loss"]["samples"] == 20
    assert metrics["train.loss"]["nan_count"] == 1
    assert metrics["train.acc"]["samples"] == 20
    assert metrics["lr"]["samples"] == 20
    # Histogram stored natively via schema + fixed_counts!
    assert metrics["grad_hist"]["kind"] == "fixed_counts"
    assert metrics["grad_hist"]["samples"] == 1
    assert len(detail["schemas"]) >= 1

    # Verify via SQL endpoint
    sql_res = client.query_sql(
        "SELECT name, samples, nan_count FROM metrics WHERE name = 'train.loss'",
        project="e2e-wandb",
        run="train-run-1",
    )
    assert sql_res["rows"][0]["samples"] == 20
    assert sql_res["rows"][0]["nan_count"] == 1

    # Verify events recorded (alert, table, media, artifact)
    events = client.list_events("e2e-wandb", "train-run-1")
    event_kinds = {e["kind"] for e in events}
    assert {"alert", "table", "media", "artifact"}.issubset(event_kinds)

    # Verify a second run can consume and download the artifact seamlessly!
    with wandb.init(
        project="e2e-wandb",
        id="eval-run-2",
        dir=tmp_path / "trk",
        server=trk_server.url,
        flush_interval=0.05,
    ) as eval_run:
        used = eval_run.use_artifact("tokenizer:prod")
        dl = Path(used.download(root=tmp_path / "dl"))
        assert (dl / "vocab.txt").read_text(encoding="utf-8") == "alpha\nbeta\ngamma\n"


def test_e2e_authenticated_server_and_failed_context_exit(tmp_path: Path, trk_auth_server) -> None:
    assert wandb.login(key=trk_auth_server.token, host=trk_auth_server.url, verify=True) is True

    with pytest.raises(RuntimeError, match="training exploded"):
        with wandb.init(
            project="auth-proj",
            id="failing-run",
            dir=tmp_path / "trk",
            flush_interval=0.05,
        ):
            for step in range(5):
                wandb.log({"loss": float(step)})
            raise RuntimeError("training exploded")

    client = trk.Client(trk_auth_server.url, token=trk_auth_server.token)
    detail = client.get_run("auth-proj", "failing-run")
    assert detail["run"]["state"] == "failed"
    metrics = {m["name"]: m for m in detail["metrics"]}
    assert metrics["loss"]["samples"] == 5


def test_e2e_offline_mode_then_trk_sync(tmp_path: Path, trk_server) -> None:
    with wandb.init(
        project="offline-sync-proj",
        id="offline-sync-run",
        dir=tmp_path / "trk",
        mode="offline",
        config={"batch_size": 128},
    ) as run:
        spool_dir = run.spool_dir
        for step in range(15):
            wandb.log({"loss": 2.0 - step * 0.1})

    stats = trk.sync(spool_dir, server=trk_server.url, finish=True)
    assert stats.is_drained
    assert stats.run_finished
    assert stats.uploaded_records == 15

    client = trk.Client(trk_server.url)
    detail = client.get_run("offline-sync-proj", "offline-sync-run")
    assert detail["run"]["state"] == "finished"
    assert detail["run"]["config"]["batch_size"] == 128
    assert detail["metrics"][0]["samples"] == 15


def test_spec_api_blob_artifact_and_table_contract(tmp_path: Path, mock_spec_server) -> None:
    """Verifies full spec/api.md presign -> PUT -> artifact -> GET -> download contract."""
    client = trk.Client(mock_spec_server.url)

    f1 = tmp_path / "model.bin"
    f1.write_bytes(b"binary-model-payload-12345")

    # 1. Run logs artifact via spec/api.md blobs + artifacts endpoints
    with wandb.init(
        project="spec-proj",
        id="producer-run",
        dir=tmp_path / "trk-producer",
        server=mock_spec_server.url,
        mode="online",
        finish_timeout=0.1,
    ) as run:
        art = wandb.Artifact("weights", type="model", metadata={"step": 100})
        art.add_file(f1)
        logged = run.log_artifact(art, aliases=["best"]).wait()
        assert logged.version == "v0"
        assert len(mock_spec_server.presign_calls) == 1
        assert len(mock_spec_server.put_calls) == 1

        # Re-uploading identical content hits presign exists=True (zero duplicate PUT!)
        art2 = wandb.Artifact("weights", type="model", metadata={"step": 200})
        art2.add_file(f1)
        logged2 = run.log_artifact(art2, aliases=["latest"]).wait()
        assert logged2.version == "v1"
        assert len(mock_spec_server.presign_calls) == 2
        assert len(mock_spec_server.put_calls) == 1  # deduplicated!

    # 2. Separate consumer with a completely empty local dir fetches via GET /artifacts + GET /blobs
    with wandb.init(
        project="spec-proj",
        id="consumer-run",
        dir=tmp_path / "trk-consumer",
        server=mock_spec_server.url,
        mode="online",
        finish_timeout=0.1,
    ) as consumer:
        fetched = consumer.use_artifact("weights:best")
        assert fetched.version == "v0"
        assert fetched.metadata["step"] == 100
        out = Path(fetched.download(root=tmp_path / "remote-download"))
        assert (out / "model.bin").read_bytes() == b"binary-model-payload-12345"

    # 3. Table query endpoint contract
    resp = client.query_table("spec-proj", "producer-run", "eval_table", {"limit": 10})
    assert resp == {"table": "eval_table", "rows": [{"a": 1}]}


def test_e2e_metadata_only_run_without_scalar_logs(tmp_path: Path, trk_server) -> None:
    """A run that only sets config, summary, tags, and finishes (0 scalar points) still persists."""
    with wandb.init(
        project="meta-only-proj",
        id="meta-only-run",
        dir=tmp_path / "trk",
        server=trk_server.url,
        tags="eval-only",
        config={"model": "llama-8b"},
        flush_interval=0.05,
    ):
        wandb.summary["eval_score"] = 0.9125

    client = trk.Client(trk_server.url)
    detail = client.get_run("meta-only-proj", "meta-only-run")
    assert detail["run"]["state"] == "finished"
    assert detail["run"]["tags"] == ["eval-only"]
    assert detail["run"]["config"]["model"] == "llama-8b"
    assert detail["run"]["summary"]["eval_score"]["sum"] == pytest.approx(0.9125)

