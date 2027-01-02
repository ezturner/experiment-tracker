from __future__ import annotations

import math
import os
import socket
import time
from pathlib import Path

import pytest

import trk
from trk import (
    Client,
    InvalidArgumentError,
    RunHandle,
    SpoolLockedError,
    blake3_bytes,
    blake3_file,
    check_slug,
    normalize_slug,
    sync_spool,
)


def _unused_local_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    return f"http://127.0.0.1:{port}"


def test_non_blocking_wal_append_and_bounded_finish(tmp_path: Path) -> None:
    dead_url = _unused_local_url()
    spool = tmp_path / "spool"
    handle = RunHandle(
        dead_url,
        "py-perf",
        "fast-run",
        spool,
        flush_interval_secs=0.2,
        finish_timeout_secs=0.25,
    )

    t0 = time.monotonic()
    for step in range(1000):
        seq = handle.log(step, {"loss": 5.0 / (step + 1), "acc": step / 1000.0})
        assert seq == step + 1
    append_elapsed = time.monotonic() - t0
    assert append_elapsed < 5.0, f"1000 local WAL appends took {append_elapsed:.3f}s"

    stats = handle.stats()
    assert stats.latest_seq == 1000
    assert stats.acked_seq == 0
    assert stats.pending_bytes > 0
    assert not stats.is_drained

    t1 = time.monotonic()
    fin = handle.finish(timeout_secs=0.2)
    finish_elapsed = time.monotonic() - t1
    assert finish_elapsed < 5.0, f"finish() exceeded bounded timeout: {finish_elapsed:.3f}s"
    assert handle.is_closed
    assert fin.latest_seq == 1000
    assert not fin.is_drained

    # Calling finish() again is idempotent, and log() after finish raises InvalidArgumentError.
    fin2 = handle.finish(timeout_secs=0.1)
    assert fin2.latest_seq == 1000
    with pytest.raises(InvalidArgumentError):
        handle.log(1001, {"loss": 0.1})


def test_spool_lock_prevents_concurrent_handles(tmp_path: Path) -> None:
    spool = tmp_path / "locked"
    h1 = RunHandle(_unused_local_url(), "proj", "run1", spool, offline=True)
    try:
        with pytest.raises(SpoolLockedError):
            RunHandle(_unused_local_url(), "proj", "run1", spool, offline=True)
    finally:
        h1.finish()


def test_offline_spool_and_torn_tail_sync_to_live_server(tmp_path: Path, trk_server) -> None:
    spool = tmp_path / "offline-spool"
    handle = RunHandle(
        "",
        "py-offline",
        "recovered-run",
        spool,
        offline=True,
        display_name="Recovered Run",
        notes="written offline then synced",
        group="offline-group",
        tags=["offline", "wal"],
        config_json='{"lr": 0.001, "epochs": 5}',
    )
    for step in range(25):
        val = math.nan if step == 10 else (math.inf if step == 15 else (-math.inf if step == 20 else 2.0 / (step + 1)))
        assert handle.log(step, [("loss", val), ("step_f", float(step))]) == step + 1
    assert handle.log_wall_time(1_700_000_000_500, {"sys/gpu_temp": 64.5}) == 26
    fin = handle.finish()
    assert fin.latest_seq == 26
    assert fin.acked_seq == 0

    # Simulate crash torn trailing bytes in spool.wal
    with open(spool / "spool.wal", "ab") as fh:
        fh.write(b"TRKW\xff\x00\x00\x00torn_tail_after_kill_9")

    # Sync offline spool to live trk server
    synced = sync_spool(spool, trk_server.url, mark_finished=True)
    assert synced.is_drained
    assert synced.run_finished
    assert synced.acked_seq == 26
    assert synced.uploaded_records == 26
    assert synced.uploaded_points == 25 * 2 + 1
    assert synced.duplicates == 0

    # Second sync is an idempotent no-op
    synced2 = sync_spool(spool, trk_server.url)
    assert synced2.is_drained
    assert synced2.uploaded_records == 0

    client = Client(trk_server.url)
    detail = client.get_run("py-offline", "recovered-run")
    assert detail["run"]["state"] == "finished"
    assert detail["run"]["display_name"] == "Recovered Run"
    assert detail["run"]["notes"] == "written offline then synced"
    assert detail["run"]["group"] == "offline-group"
    assert detail["run"]["tags"] == ["offline", "wal"]
    assert detail["run"]["config"]["epochs"] == 5

    metrics_by_name = {m["name"]: m for m in detail["metrics"]}
    assert metrics_by_name["loss"]["samples"] == 25
    assert metrics_by_name["loss"]["nan_count"] == 1
    assert metrics_by_name["sys/gpu_temp"]["samples"] == 1


@pytest.mark.skipif(not hasattr(os, "fork"), reason="Unix fork() not available")
def test_real_fork_isolates_child_and_drains_on_parent_finish(tmp_path: Path, trk_server) -> None:
    spool = tmp_path / "fork-spool"
    handle = RunHandle(
        trk_server.url,
        "py-fork",
        "fork-run",
        spool,
        flush_interval_secs=0.05,
    )
    for step in range(10):
        handle.log_point(step, "parent/loss", 1.0 - step * 0.05)
    flushed = handle.flush(timeout_secs=10.0)
    assert flushed.is_drained

    import warnings

    with warnings.catch_warnings():
        # Python 3.12+ warns on os.fork() in multi-threaded processes; testing fork safety while
        # trk-client's Rust background thread is active is the exact purpose of this test.
        warnings.filterwarnings("ignore", category=DeprecationWarning, message=".*multi-threaded.*")
        pid = os.fork()
    if pid == 0:
        try:
            for step in range(15):
                handle.log_point(step, "worker/metric", float(step))
            # Deliberately exit WITHOUT calling finish/flush to verify parent drains fork-<pid>/
            os._exit(0)
        except BaseException:
            os._exit(9)

    _, status = os.waitpid(pid, 0)
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0

    for step in range(10, 20):
        handle.log_point(step, "parent/loss", 1.0 - step * 0.05)

    fin = handle.finish(timeout_secs=10.0)
    assert fin.is_drained
    assert fin.run_finished
    assert fin.last_error is None

    client = Client(trk_server.url)
    detail = client.get_run("py-fork", "fork-run")
    metrics = {m["name"]: m for m in detail["metrics"]}
    assert metrics["parent/loss"]["samples"] == 20
    assert metrics["worker/metric"]["samples"] == 15


def test_blake3_and_slug_helpers(tmp_path: Path) -> None:
    digest = blake3_bytes(b"hello trk")
    assert len(digest) == 64

    p = tmp_path / "blob.bin"
    p.write_bytes(b"hello trk")
    file_digest, file_size = blake3_file(p)
    assert file_digest == digest
    assert file_size == 9

    check_slug("project", "my-project_1.0")
    with pytest.raises(InvalidArgumentError):
        check_slug("project", "../escape")

    assert normalize_slug("valid-slug_1") == "valid-slug_1"
    norm = normalize_slug("My Cool Experiment!")
    check_slug("run", norm)
    assert normalize_slug("columns") != "columns"
    check_slug("run", normalize_slug("columns"))
