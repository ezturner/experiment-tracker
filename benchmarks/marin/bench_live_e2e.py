#!/usr/bin/env python3
"""Live-Streaming + Concurrent Multi-Client E2E Benchmark for `trk` (Marin 48-layer MoE shape).

Drives the native PyO3 spooled Python SDK (`trk`) against a live `trk serve --mode file` process:
  1. Multi-process writers streaming Marin-shaped wide metrics (~300 scalars/step across 48 layers,
     including zero-grad `router_bias`), batched 48-layer MoE `Routing` counts (with placement),
     `Histogram`s, multi-rank `client_attempt_token` joining, and a forked child run.
  2. 12 concurrent dashboard HTTP query workers (`bands`, `heatmap`, `routing_sum`, `find`,
     `health`, `runs/columns`) + concurrent SSE `/v1/watch` streams running continuously DURING
     active live ingestion.
  3. End-to-end write-to-visible lag measurement (from `run.log()` return to SSE `/v1/watch`
     notification and pinned `POST /query` visibility).
  4. Mid-stream `SIGKILL` (`kill -9`) crash recovery verified via `trk sync --finish` with zero
     lost spooled records.
"""

from __future__ import annotations

import argparse
import http.client
import json
import math
import multiprocessing as mp
import os
import platform
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]


def _find_trk_binary() -> Path:
    for rel in ("target/release/trk", "target/debug/trk"):
        p = REPO_ROOT / rel
        if p.is_file() and os.access(p, os.X_OK):
            return p
    raise RuntimeError("Could not find `trk` binary; run `cargo build --release -p trk-cli` first.")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_ready(url: str, proc: subprocess.Popen[bytes], stderr_log: Path, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rc = proc.poll()
        if rc is not None:
            tail = stderr_log.read_text(encoding="utf-8", errors="replace")[-4000:] if stderr_log.is_file() else ""
            raise RuntimeError(f"trk serve exited early ({rc}):\n{tail}")
        try:
            with urllib.request.urlopen(f"{url}/readyz", timeout=1.0) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.05)
    raise RuntimeError(f"trk serve did not become ready within {timeout}s")


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_vals[int(k)]
    return sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f)


def _summarize(values: list[float]) -> dict[str, float | int]:
    if not values:
        return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0, "mean": 0.0}
    s = sorted(values)
    return {
        "count": len(s),
        "p50": round(_percentile(s, 50), 3),
        "p95": round(_percentile(s, 95), 3),
        "p99": round(_percentile(s, 99), 3),
        "max": round(s[-1], 3),
        "mean": round(sum(s) / len(s), 3),
    }


def _build_marin_payload(step: int, n_layers: int, rank: int, plant_anomalies: bool) -> dict[str, float]:
    loss = 2.8 * math.exp(-step / 250.0) + 0.02 * math.sin(step * 0.3 + rank)
    grad_norm = 0.85 + 0.08 * math.cos(step * 0.2)
    if plant_anomalies and rank == 0:
        if step in (45, 115):
            loss = math.nan
        # Spike detection skips bucket 0 ([0, 256)), so plant spikes past step 256.
        if step in (280, 340):
            grad_norm = 64.5
    payload: dict[str, float] = {
        "train/loss": loss,
        "train/cross_entropy_loss": loss if math.isfinite(loss) else 2.0,
        "train/grad_norm": grad_norm,
        "optim/learning_rate": 3e-4 * min(1.0, (step + 1) / 50.0),
        "throughput/mfu": 0.44 + 0.01 * math.sin(step * 0.1 + rank),
        "throughput/tokens_per_second": 410_000.0 + 1500.0 * rank,
        "memory/in_use_gib": 68.4 + 0.1 * rank,
        "moe/drop_fraction": 0.002 + 0.0005 * (step % 5),
        "train/router/load_balancing_loss": 0.011 + 0.001 * math.sin(step * 0.1),
        "train/router/routing_entropy_mean": 4.05 - 0.001 * (step % 20),
    }
    for l in range(n_layers):
        base = 0.15 + 0.004 * l + 0.01 * math.sin(step * 0.1 + l)
        payload[f"grad/norm/stacked_blocks.{l}.attn.w_o"] = base
        payload[f"grad/norm/stacked_blocks.{l}.attn.w_q"] = base * 1.1
        payload[f"grad/norm/stacked_blocks.{l}.mlp.expert_mlp.w_up"] = base * 0.9
        payload[f"grad/norm/stacked_blocks.{l}.mlp.router"] = base * 0.4
        # Auxiliary-loss-free MoE router bias: legitimately 0.0 at every step!
        payload[f"grad/norm/stacked_blocks.{l}.mlp.router_bias"] = 0.0
        payload[f"train/router/layer_{l}/routing_entropy"] = 4.0 + 0.01 * math.cos(l + step * 0.05)
    return payload


def _build_routing_batch(step: int, n_layers: int, n_experts: int, rank: int) -> dict[str, Any]:
    import trk

    plac = [(i + 1) % n_experts for i in range(n_experts)] if (step // 50) % 2 == 1 else None
    out: dict[str, Any] = {}
    for l in range(n_layers):
        counts = [
            128 + ((step * 7 + l * 13 + e * 5 + rank * 3) % 96)
            for e in range(n_experts)
        ]
        out[f"moe/layer_{l}/expert_counts"] = trk.Routing(counts, placement=plac)
    return out


def _writer_worker(
    *,
    server_url: str,
    project: str,
    run_id: str,
    root_dir: str,
    writer_label: str,
    attempt_token: str | None,
    leader: bool,
    n_steps: int,
    start_step: int,
    step_interval_ms: float,
    n_layers: int,
    n_experts: int,
    routing_every: int,
    hist_every: int,
    flush_interval_s: float,
    fork_from: str | None,
    fork_step: int | None,
    plant_anomalies: bool,
    start_barrier: Any,
    lag_queue: Any | None,
    result_queue: Any,
) -> None:
    import trk

    run = trk.init(
        project=project,
        id=run_id,
        dir=root_dir,
        server=server_url,
        writer_label=writer_label,
        client_attempt_token=attempt_token,
        leader=leader,
        flush_interval=flush_interval_s,
        finish_timeout=20.0,
        fork_from=fork_from,
        fork_step=fork_step,
        config={"model": "marin-535b-moe", "layers": n_layers, "experts": n_experts},
        tags=["bench", "live-e2e"],
    )
    rank = int(writer_label.split("-")[-1]) if "-" in writer_label and writer_label.split("-")[-1].isdigit() else 0
    log_lat_us: list[float] = []
    routing_lat_us: list[float] = []
    hist_samples = 0
    routing_steps = 0

    # Wait for all writers to be initialized before starting live streaming.
    start_barrier.wait()

    t_start = time.monotonic()
    for i in range(n_steps):
        step = start_step + i
        payload: dict[str, Any] = _build_marin_payload(step, n_layers, rank, plant_anomalies)
        if hist_every > 0 and i % hist_every == 0:
            payload["grad/hist/total"] = trk.Histogram(
                np_histogram=(
                    [10 + (step + b) % 25 for b in range(32)],
                    [b * 0.05 for b in range(33)],
                )
            )
            hist_samples += 1

        t0 = time.perf_counter_ns()
        run.log(payload, step=step)
        t1 = time.perf_counter_ns()
        log_lat_us.append((t1 - t0) / 1_000.0)

        if lag_queue is not None:
            lag_queue.put((step, time.monotonic_ns()))

        if routing_every > 0 and i % routing_every == 0:
            rb = _build_routing_batch(step, n_layers, n_experts, rank)
            r0 = time.perf_counter_ns()
            run.log_routing(step, rb)
            r1 = time.perf_counter_ns()
            routing_lat_us.append((r1 - r0) / 1_000.0)
            routing_steps += 1

        if step_interval_ms > 0:
            target = t_start + (i + 1) * (step_interval_ms / 1000.0)
            rem = target - time.monotonic()
            if rem > 0:
                time.sleep(rem)

    t_done_log = time.monotonic()
    if leader:
        stats = run.finish(timeout=20.0)
    else:
        stats = run.close(timeout=20.0)
    t_finished = time.monotonic()

    result_queue.put(
        {
            "run_id": run_id,
            "writer_label": writer_label,
            "steps": n_steps,
            "routing_steps": routing_steps,
            "hist_samples": hist_samples,
            "metrics_per_step": len(payload),
            "log_lat_us": log_lat_us,
            "routing_lat_us": routing_lat_us,
            "stream_secs": t_done_log - t_start,
            "drain_secs": t_finished - t_done_log,
            "acked_seq": stats.acked_seq if stats else 0,
            "latest_seq": stats.latest_seq if stats else 0,
            "uploaded_points": stats.uploaded_points if stats else 0,
            "is_drained": stats.is_drained if stats else False,
            "last_error": stats.last_error if stats else None,
        }
    )


@dataclass
class QueryMetrics:
    lat_ms: dict[str, list[float]] = field(default_factory=lambda: defaultdict(list))
    server_us: dict[str, list[float]] = field(default_factory=lambda: defaultdict(list))
    errors: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    dead_layer_failures: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)


def _query_worker(
    *,
    host: str,
    port: int,
    project: str,
    hero_run: str,
    fork_run: str,
    worker_idx: int,
    stop_event: threading.Event,
    metrics: QueryMetrics,
) -> None:
    conn = http.client.HTTPConnection(host, port, timeout=10.0)
    headers_json = {"Content-Type": "application/json", "Accept": "application/vnd.apache.arrow.file"}
    queries: list[tuple[str, str, str, bytes | None]] = [
        (
            "bands",
            "POST",
            f"/v1/projects/{project}/runs/{hero_run}/query",
            json.dumps(
                {
                    "kind": "bands",
                    "metrics": ["train/loss", "train/grad_norm", "throughput/mfu"],
                    "max_buckets": 512,
                }
            ).encode(),
        ),
        (
            "heatmap",
            "POST",
            f"/v1/projects/{project}/runs/{hero_run}/query",
            json.dumps(
                {
                    "kind": "heatmap",
                    "group": "grad/norm/stacked_blocks.N.attn.w_o",
                    "max_buckets": 128,
                }
            ).encode(),
        ),
        (
            "routing_sum",
            "POST",
            f"/v1/projects/{project}/runs/{hero_run}/query",
            json.dumps(
                {
                    "kind": "routing_sum",
                    "group": "moe/layer_N/expert_counts",
                }
            ).encode(),
        ),
        (
            "find",
            "POST",
            f"/v1/projects/{project}/runs/{hero_run}/query",
            json.dumps(
                {
                    "kind": "find",
                    "test": {"kind": "anomaly"},
                }
            ).encode(),
        ),
        (
            "health",
            "GET",
            f"/v1/projects/{project}/runs/{hero_run}/health",
            None,
        ),
        (
            "fork_bands",
            "POST",
            f"/v1/projects/{project}/runs/{fork_run}/query",
            json.dumps(
                {
                    "kind": "bands",
                    "metrics": ["train/loss"],
                    "max_buckets": 256,
                }
            ).encode(),
        ),
        (
            "runs_columns",
            "GET",
            f"/v1/projects/{project}/runs/columns?limit=50",
            None,
        ),
    ]

    idx = worker_idx
    try:
        while not stop_event.is_set():
            name, method, path, body = queries[idx % len(queries)]
            idx += 1
            t0 = time.perf_counter_ns()
            try:
                hdrs = headers_json if body is not None else {}
                conn.request(method, path, body=body, headers=hdrs)
                resp = conn.getresponse()
                raw = resp.read()
                t1 = time.perf_counter_ns()
                status = resp.status
                srv_us = resp.getheader("x-trk-server-us")
                if status == 200:
                    with metrics.lock:
                        metrics.lat_ms[name].append((t1 - t0) / 1_000_000.0)
                        if srv_us is not None:
                            metrics.server_us[name].append(float(srv_us))
                        if name == "health":
                            parsed = json.loads(raw.decode("utf-8"))
                            layers = parsed.get("layers")
                            if isinstance(layers, dict) and layers.get("dead"):
                                metrics.dead_layer_failures += 1
                else:
                    # 404 can briefly happen before the very first batch lands for a run/group;
                    # count non-404 as hard errors.
                    if status != 404:
                        with metrics.lock:
                            metrics.errors[name] += 1
            except Exception:
                with metrics.lock:
                    metrics.errors[name] += 1
                try:
                    conn.close()
                except Exception:
                    pass
                conn = http.client.HTTPConnection(host, port, timeout=10.0)
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _sse_lag_watcher(
    *,
    host: str,
    port: int,
    project: str,
    hero_run: str,
    stop_event: threading.Event,
    lag_queue: Any,
    sse_lag_ms: list[float],
    query_lag_ms: list[float],
    tick_counter: list[int],
) -> None:
    """Subscribes to `POST /v1/watch` SSE and measures write -> SSE tick & write -> query lag."""
    logged_ts: dict[int, int] = {}
    max_measured_step = -1

    def drain_logged_queue() -> None:
        while True:
            try:
                step, ts_ns = lag_queue.get_nowait()
                logged_ts[step] = ts_ns
            except Exception:
                break

    conn = http.client.HTTPConnection(host, port, timeout=2.0)
    q_conn = http.client.HTTPConnection(host, port, timeout=5.0)
    body = json.dumps(
        {
            "project": project,
            "fleet": True,
            "runs": [hero_run],
            "min_interval_ms": 50,
        }
    ).encode()
    try:
        conn.request("POST", "/v1/watch", body=body, headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        if resp.status != 200:
            return
        event_type: str | None = None
        data_lines: list[str] = []
        while not stop_event.is_set():
            try:
                raw_line = resp.readline()
            except TimeoutError:
                continue
            except OSError:
                break
            if not raw_line:
                break
            line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
            if not line:
                if data_lines:
                    payload_str = "\n".join(data_lines)
                    data_lines.clear()
                    ev = event_type
                    event_type = None
                    if ev == "run_tick":
                        recv_ns = time.monotonic_ns()
                        drain_logged_queue()
                        try:
                            tick = json.loads(payload_str)
                        except Exception:
                            continue
                        if tick.get("run") != hero_run:
                            continue
                        tick_counter[0] += 1
                        vis_step = tick.get("watermarks", {}).get("visible_step")
                        snap = tick.get("snapshot")
                        if isinstance(vis_step, int) and vis_step > max_measured_step:
                            # Find the most recent logged step <= vis_step that we haven't measured yet.
                            candidates = [s for s in logged_ts if max_measured_step < s <= vis_step]
                            if candidates:
                                target_step = max(candidates)
                                log_ns = logged_ts[target_step]
                                sse_lag = (recv_ns - log_ns) / 1_000_000.0
                                if sse_lag >= 0.0:
                                    sse_lag_ms.append(sse_lag)
                                # Immediately verify pinned query visibility at `snap`.
                                q_body = json.dumps(
                                    {
                                        "kind": "bands",
                                        "metrics": ["train/loss"],
                                        "snapshot": snap,
                                        "max_buckets": 64,
                                    }
                                ).encode()
                                try:
                                    q_conn.request(
                                        "POST",
                                        f"/v1/projects/{project}/runs/{hero_run}/query",
                                        body=q_body,
                                        headers={"Content-Type": "application/json"},
                                    )
                                    q_resp = q_conn.getresponse()
                                    q_resp.read()
                                    q_done_ns = time.monotonic_ns()
                                    if q_resp.status == 200:
                                        q_lag = (q_done_ns - log_ns) / 1_000_000.0
                                        if q_lag >= 0.0:
                                            query_lag_ms.append(q_lag)
                                except Exception:
                                    pass
                                max_measured_step = vis_step
                else:
                    event_type = None
            elif line.startswith("event:"):
                event_type = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].lstrip(" "))
    finally:
        for c in (conn, q_conn):
            try:
                c.close()
            except Exception:
                pass


def _run_sigkill_crash_recovery(
    *,
    trk_bin: Path,
    server_url: str,
    project: str,
    tmp_dir: Path,
    n_layers: int,
    n_experts: int,
) -> dict[str, Any]:
    """Spawns a live writer, SIGKILLs it mid-stream, recovers via `trk sync`, verifies 0 loss."""
    import trk

    run_id = "marin-535b-crash-recovery"
    spool_dir = tmp_dir / "crash-spool"
    progress_file = tmp_dir / "crash-progress.log"

    writer_code = f"""
import pathlib, time, trk
run = trk.init(
    project={project!r},
    id={run_id!r},
    spool_dir={str(spool_dir)!r},
    server={server_url!r},
    flush_interval=0.25,
)
progress = open({str(progress_file)!r}, "w", buffering=1)
for step in range(250):
    payload = {{"train/loss": 2.5 - step * 0.005, "train/grad_norm": 0.9}}
    for l in range({n_layers}):
        payload[f"grad/norm/stacked_blocks.{{l}}.attn.w_o"] = 0.25 + 0.002 * l
        payload[f"grad/norm/stacked_blocks.{{l}}.mlp.router_bias"] = 0.0
    run.log(payload, step=step)
    routing_logged = 0
    if step % 5 == 0:
        run.log_routing(
            step,
            {{f"moe/layer_{{l}}/expert_counts": [100 + l + e for e in range({n_experts})] for l in range(8)}},
        )
        routing_logged = 1
    progress.write(f"{{step}},{{routing_logged}}\\n")
    time.sleep(0.012)
progress.close()
run.finish()
"""
    proc = subprocess.Popen([sys.executable, "-c", writer_code])
    kill_target = 110
    try:
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            if progress_file.is_file():
                lines = progress_file.read_text(encoding="utf-8").strip().splitlines()
                if len(lines) >= kill_target:
                    break
            assert proc.poll() is None, f"crash-test writer exited early ({proc.returncode})"
            time.sleep(0.01)
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    lines = [ln for ln in progress_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
    logged_steps = len(lines)
    logged_routing_steps = sum(int(ln.split(",")[1]) for ln in lines)

    client = trk.Client(server_url)
    try:
        pre_detail = client.get_run(project, run_id)
        pre_metrics = {m["name"]: m for m in pre_detail["metrics"]}
        pre_visible_steps = int(pre_metrics.get("train/loss", {}).get("samples", 0))
    except Exception:
        pre_visible_steps = 0

    t0 = time.perf_counter_ns()
    res = subprocess.run(
        [str(trk_bin), "sync", str(spool_dir), "--server", server_url, "--finish"],
        capture_output=True,
        text=True,
        check=True,
    )
    sync_ms = (time.perf_counter_ns() - t0) / 1_000_000.0

    post_detail = client.get_run(project, run_id)
    post_metrics = {m["name"]: m for m in post_detail["metrics"]}
    recovered_steps = int(post_metrics["train/loss"]["samples"])
    recovered_routing_steps = int(post_metrics["moe/layer_0/expert_counts"]["samples"])
    lost_scalar_steps = max(0, logged_steps - recovered_steps)
    lost_routing_steps = max(0, logged_routing_steps - recovered_routing_steps)

    return {
        "logged_steps_before_sigkill": logged_steps,
        "pre_sync_visible_steps": pre_visible_steps,
        "post_sync_recovered_steps": recovered_steps,
        "lost_scalar_steps": lost_scalar_steps,
        "logged_routing_steps_before_sigkill": logged_routing_steps,
        "post_sync_recovered_routing_steps": recovered_routing_steps,
        "lost_routing_steps": lost_routing_steps,
        "trk_sync_ms": round(sync_ms, 2),
        "run_state": post_detail["run"]["state"],
        "sync_stdout": res.stdout.strip(),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Live-Streaming + Concurrent Multi-Client E2E Benchmark")
    parser.add_argument("--layers", type=int, default=48, help="Number of transformer layers (default: 48)")
    parser.add_argument("--experts", type=int, default=64, help="Number of MoE experts per layer (default: 64)")
    parser.add_argument("--steps", type=int, default=400, help="Steps per live writer (default: 400)")
    parser.add_argument("--step-ms", type=float, default=20.0, help="Target step cadence in ms (default: 20)")
    parser.add_argument("--flush-ms", type=float, default=50.0, help="SDK background flush_interval in ms (default: 50)")
    parser.add_argument("--query-workers", type=int, default=12, help="Concurrent HTTP query workers (default: 12)")
    parser.add_argument("--routing-every", type=int, default=5, help="Log 48-layer routing every N steps (default: 5)")
    parser.add_argument("--hist-every", type=int, default=10, help="Log Histogram every N steps (default: 10)")
    parser.add_argument("--json-out", type=str, default=None, help="Optional path to write full JSON results")
    args = parser.parse_args()

    import trk

    trk_bin = _find_trk_binary()
    port = _free_port()
    host = "127.0.0.1"
    server_url = f"http://{host}:{port}"
    project = "marin-live-e2e"
    hero_run = "marin-535b-live"
    parent_run = "marin-535b-parent"
    fork_run = "marin-535b-fork"

    with tempfile.TemporaryDirectory(prefix="trk-live-e2e-") as tmp:
        tmp_dir = Path(tmp)
        store_dir = tmp_dir / "store"
        stderr_log = tmp_dir / "trk-serve.stderr.log"

        with open(stderr_log, "wb") as err_fh:
            server_proc = subprocess.Popen(
                [str(trk_bin), "serve", "--mode", "file", "--data", str(store_dir), "--listen", f"{host}:{port}"],
                stdout=subprocess.DEVNULL,
                stderr=err_fh,
            )

        try:
            _wait_ready(server_url, server_proc, stderr_log)
            client = trk.Client(server_url)

            # 1. Pre-seed a short parent run (steps 0..99) so the live forked child inherits real lineage.
            with trk.init(
                project=project,
                id=parent_run,
                dir=tmp_dir / "spools-parent",
                server=server_url,
                flush_interval=0.05,
                config={"model": "marin-535b-moe", "stage": "pretrain"},
            ) as p_run:
                for step in range(100):
                    p_run.log({"train/loss": 3.2 * math.exp(-step / 200.0), "train/grad_norm": 0.9}, step=step)

            # 2. Pre-create hero & fork runs with initial step 0 so queries hit real data immediately.
            hero_token = f"marin-live-attempt-{os.getpid()}"
            with trk.init(
                project=project,
                id=hero_run,
                dir=tmp_dir / "spools-hero-init",
                server=server_url,
                writer_label="rank-0",
                client_attempt_token=hero_token,
                leader=True,
                flush_interval=0.05,
                config={"model": "marin-535b-moe", "layers": args.layers, "experts": args.experts},
            ) as init_run:
                init_run.log(_build_marin_payload(0, args.layers, 0, False), step=0)
                init_run.log_routing(0, _build_routing_batch(0, args.layers, args.experts, 0))
                init_run.close(timeout=10.0)

            # 3. Launch 5 concurrent writer processes:
            #    - hero rank-0 (leader) + hero rank-1 (multi-rank shared attempt_token)
            #    - fork child inheriting parent_run at step 99
            #    - 2 concurrent ablation runs streaming simultaneously
            ctx = mp.get_context("spawn")
            n_writers = 5
            barrier = ctx.Barrier(n_writers)
            lag_queue = ctx.Queue()
            result_queue = ctx.Queue()

            writer_specs = [
                dict(
                    run_id=hero_run,
                    root_dir=str(tmp_dir / "spools-live"),
                    writer_label="rank-0",
                    attempt_token=hero_token,
                    leader=True,
                    start_step=1,
                    fork_from=None,
                    fork_step=None,
                    plant_anomalies=True,
                    lag_queue=lag_queue,
                ),
                dict(
                    run_id=hero_run,
                    root_dir=str(tmp_dir / "spools-live"),
                    writer_label="rank-1",
                    attempt_token=hero_token,
                    leader=False,
                    start_step=1,
                    fork_from=None,
                    fork_step=None,
                    plant_anomalies=False,
                    lag_queue=None,
                ),
                dict(
                    run_id=fork_run,
                    root_dir=str(tmp_dir / "spools-fork"),
                    writer_label="rank-0",
                    attempt_token=None,
                    leader=True,
                    start_step=100,
                    fork_from=parent_run,
                    fork_step=99,
                    plant_anomalies=False,
                    lag_queue=None,
                ),
                dict(
                    run_id="marin-ablation-1",
                    root_dir=str(tmp_dir / "spools-abl1"),
                    writer_label="rank-0",
                    attempt_token=None,
                    leader=True,
                    start_step=0,
                    fork_from=None,
                    fork_step=None,
                    plant_anomalies=False,
                    lag_queue=None,
                ),
                dict(
                    run_id="marin-ablation-2",
                    root_dir=str(tmp_dir / "spools-abl2"),
                    writer_label="rank-0",
                    attempt_token=None,
                    leader=True,
                    start_step=0,
                    fork_from=None,
                    fork_step=None,
                    plant_anomalies=False,
                    lag_queue=None,
                ),
            ]

            # Start SSE /v1/watch lag watcher + concurrent dashboard query workers
            stop_queries = threading.Event()
            q_metrics = QueryMetrics()
            sse_lag_ms: list[float] = []
            query_lag_ms: list[float] = []
            sse_ticks = [0]

            sse_thread = threading.Thread(
                target=_sse_lag_watcher,
                kwargs=dict(
                    host=host,
                    port=port,
                    project=project,
                    hero_run=hero_run,
                    stop_event=stop_queries,
                    lag_queue=lag_queue,
                    sse_lag_ms=sse_lag_ms,
                    query_lag_ms=query_lag_ms,
                    tick_counter=sse_ticks,
                ),
                daemon=True,
            )
            sse_thread.start()

            query_threads = [
                threading.Thread(
                    target=_query_worker,
                    kwargs=dict(
                        host=host,
                        port=port,
                        project=project,
                        hero_run=hero_run,
                        fork_run=fork_run,
                        worker_idx=w,
                        stop_event=stop_queries,
                        metrics=q_metrics,
                    ),
                    daemon=True,
                )
                for w in range(args.query_workers)
            ]

            # Spawn writer processes
            procs = [
                ctx.Process(
                    target=_writer_worker,
                    kwargs=dict(
                        server_url=server_url,
                        project=project,
                        n_steps=args.steps,
                        step_interval_ms=args.step_ms,
                        n_layers=args.layers,
                        n_experts=args.experts,
                        routing_every=args.routing_every,
                        hist_every=args.hist_every,
                        flush_interval_s=args.flush_ms / 1000.0,
                        start_barrier=barrier,
                        result_queue=result_queue,
                        **spec,
                    ),
                )
                for spec in writer_specs
            ]

            t_live_start = time.monotonic()
            for p in procs:
                p.start()
            for qt in query_threads:
                qt.start()

            writer_results: list[dict[str, Any]] = []
            for _ in range(n_writers):
                writer_results.append(result_queue.get(timeout=120))
            for p in procs:
                p.join(timeout=30)
                assert p.exitcode == 0, f"writer process exited with {p.exitcode}"
            t_live_end = time.monotonic()

            # Stop dashboard query & SSE threads after all live writers finish
            stop_queries.set()
            for qt in query_threads:
                qt.join(timeout=5)
            sse_thread.join(timeout=5)

            # 4. Verify live-ingested data integrity & Marin health check
            hero_detail = client.get_run(project, hero_run)
            hero_health = client.health(project, hero_run)
            hero_metrics = {m["name"]: m for m in hero_detail["metrics"]}
            fork_detail = client.get_run(project, fork_run)
            fork_hdrs, _ = client.query(project, fork_run, {"kind": "scan", "metrics": ["train/loss"]})
            routing_hdrs, _ = client.query(
                project, hero_run, {"kind": "routing_sum", "group": "moe/layer_N/expert_counts"}
            )

            # 5. Crash recovery benchmark (SIGKILL mid-stream -> trk sync)
            crash_result = _run_sigkill_crash_recovery(
                trk_bin=trk_bin,
                server_url=server_url,
                project=project,
                tmp_dir=tmp_dir,
                n_layers=args.layers,
                n_experts=args.experts,
            )

            # Aggregate writer latencies
            all_log_us = [v for r in writer_results for v in r["log_lat_us"]]
            all_routing_us = [v for r in writer_results for v in r["routing_lat_us"]]
            total_uploaded_points = sum(r["uploaded_points"] for r in writer_results)
            live_secs = t_live_end - t_live_start

            query_summary: dict[str, Any] = {}
            total_queries = 0
            total_errors = 0
            for qname in sorted(q_metrics.lat_ms.keys()):
                lats = q_metrics.lat_ms[qname]
                errs = q_metrics.errors[qname]
                total_queries += len(lats)
                total_errors += errs
                query_summary[qname] = {
                    "client_ms": _summarize(lats),
                    "server_us": _summarize(q_metrics.server_us[qname]),
                    "errors": errs,
                }

            report = {
                "environment": {
                    "platform": platform.platform(),
                    "cpu_count": os.cpu_count(),
                    "python": platform.python_version(),
                    "trk_binary": str(trk_bin),
                },
                "config": {
                    "layers": args.layers,
                    "experts": args.experts,
                    "steps_per_writer": args.steps,
                    "concurrent_writers": n_writers,
                    "step_interval_ms": args.step_ms,
                    "flush_interval_ms": args.flush_ms,
                    "query_workers": args.query_workers,
                    "routing_every": args.routing_every,
                    "hist_every": args.hist_every,
                    "scalars_per_step": 10 + args.layers * 6,
                },
                "ingestion": {
                    "live_window_secs": round(live_secs, 2),
                    "total_uploaded_points": total_uploaded_points,
                    "effective_points_per_sec": round(total_uploaded_points / max(live_secs, 1e-6), 1),
                    "run_log_append_us": _summarize(all_log_us),
                    "run_log_routing_append_us": _summarize(all_routing_us),
                    "all_writers_drained": all(r["is_drained"] for r in writer_results),
                    "writer_errors": [r["last_error"] for r in writer_results if r["last_error"]],
                },
                "visibility_lag_ms": {
                    "sse_watch_ticks": sse_ticks[0],
                    "write_to_sse_tick_ms": _summarize(sse_lag_ms),
                    "write_to_query_visible_ms": _summarize(query_lag_ms),
                },
                "concurrent_queries": {
                    "total_queries": total_queries,
                    "total_errors": total_errors,
                    "qps": round(total_queries / max(live_secs, 1e-6), 1),
                    "dead_layer_false_positives_during_live": q_metrics.dead_layer_failures,
                    "by_endpoint": query_summary,
                },
                "integrity": {
                    "hero_attempts": len(hero_detail["attempts"]),
                    "hero_writers": len(hero_detail["writers"]),
                    "hero_loss_samples": hero_metrics["train/loss"]["samples"],
                    "hero_expected_loss_samples": 1 + 2 * args.steps,
                    "hero_routing_layer0_samples": hero_metrics["moe/layer_0/expert_counts"]["samples"],
                    "hero_routing_sum_rows": int(routing_hdrs["x-trk-rows"]),
                    "hero_health_layers": hero_health["layers"],
                    "hero_health_nans": hero_health["nans"]["count"],
                    "hero_health_spikes": hero_health["spikes"]["count"],
                    "fork_parent_name": fork_detail["parent"]["name"],
                    "fork_step": fork_detail["parent"]["fork_step"],
                    "fork_lineage_scan_rows": int(fork_hdrs["x-trk-rows"]),
                    "fork_expected_scan_rows": 100 + args.steps,
                },
                "crash_recovery": crash_result,
            }

            print(json.dumps(report, indent=2))
            if args.json_out:
                Path(args.json_out).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

            # Hard assertions so CI / regression runs catch any functional regression immediately.
            assert report["ingestion"]["all_writers_drained"], "All writers must drain cleanly"
            assert report["concurrent_queries"]["total_errors"] == 0, "Zero HTTP errors allowed under live writes"
            assert report["concurrent_queries"]["dead_layer_false_positives_during_live"] == 0
            assert report["integrity"]["hero_attempts"] == 1, "Multi-rank token must join 1 attempt"
            assert report["integrity"]["hero_writers"] == 2, "Multi-rank hero must have 2 writers"
            assert report["integrity"]["hero_loss_samples"] == 1 + 2 * args.steps
            assert report["integrity"]["hero_health_layers"] == {"layers": args.layers, "dead": []}
            assert report["integrity"]["hero_health_nans"] == 2
            if args.steps >= 350:
                assert report["integrity"]["hero_health_spikes"] >= 2
            assert report["integrity"]["fork_lineage_scan_rows"] == 100 + args.steps
            assert report["crash_recovery"]["lost_scalar_steps"] == 0
            assert report["crash_recovery"]["lost_routing_steps"] == 0
            assert report["crash_recovery"]["run_state"] == "finished"
            return 0
        finally:
            server_proc.terminate()
            try:
                server_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server_proc.kill()
                server_proc.wait(timeout=5)


if __name__ == "__main__":
    raise SystemExit(main())
