#!/usr/bin/env python3
"""
Continuous Empirical Benchmark & Regression Loop for `trk`.
Measures real end-to-end latency & throughput across:
  1. 10,005-run columnar filter/sort (`/v1/projects/east/runs/columns`)
  2. 393,216-step Marin 535B band queries (cold vs warm cache, Lineage vs AllAttempts)
  3. 48-layer folded heatmap query (`grad/norm/stacked_blocks.N.attn.w_o`)
  4. 48x384 MoE routing exact range sums (`routing_sum`)
  5. Full-run anomaly search (`find` spikes + NaNs)
  6. Hardware `rust-gpu` vs CPU shader parity & timing (`verify_gpu`)
Writes timestamped JSON snapshots to `benchmarks/continuous/history/` and prints
a table. A run that did not measure the intended workload, such as one over a
smaller sample or with a failed verifier, is reported and not saved.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
HIST_DIR = REPO_ROOT / "benchmarks/continuous/history"
HERO = "projects/east/runs/marin-535b-hero"

# What `trk bench seed-marin` makes by default.
FULL_RUNS, FULL_STEPS = 10_000, 393_216

# Per endpoint: fewest rows over the full sample, and the path that computes the first answer. The
# runs table always comes from memory. Every other repeat must come from the cache of results.
EXPECTED = {
    "runs_columns_10k_all": (10_000, "cache"),
    "runs_columns_filtered_sorted": (1_000, "cache"),
    "hero_bands_overview_6x": (3_000, "pyramid_band"),
    "hero_bands_all_attempts": (1_000, "pyramid_band"),
    "hero_heatmap_48_layers": (48 * 256, "pyramid_writer"),
    "hero_routing_sum_48x384": (48 * 384, "pyramid_writer"),
    "hero_find_anomalies": (1, "byte_range_exact"),
}


def problems(snap: dict) -> list[str]:
    """Why this snapshot is not comparable with the others. Empty when it is."""
    out = []
    fixture = snap["fixture"]
    for what, least in [("runs", FULL_RUNS), ("hero_steps", FULL_STEPS)]:
        if fixture[what] < least:
            out.append(f"the sample has {fixture[what]} {what}, not {least} or more: seed it in full")
    measured = {b["name"]: b for b in snap["endpoints"]}
    if measured.keys() != EXPECTED.keys():
        out.append(f"endpoints {sorted(measured.keys() ^ EXPECTED.keys())} are missing or have no expectation")
    for name, (rows, path) in EXPECTED.items():
        if (b := measured.get(name)) is None:
            continue
        if b["rows"] < rows:
            out.append(f"{name}: {b['rows']} rows, not {rows} or more")
        if b["path"] != path:
            out.append(f"{name}: first answered by {b['path']!r}, not {path!r}")
        if b["warm_paths"] != ["cache"]:
            out.append(f"{name}: repeats answered by {b['warm_paths']}, not by the cache alone")
    gpu = snap["rust_gpu_verify"]
    if gpu["exit_code"] != 0 or not any(ln.startswith("[PASS]") for ln in gpu["lines"]):
        out.append(f"verify_gpu exited with {gpu['exit_code']} after {len(gpu['lines'])} results")
    return out


def save(snap: dict, directory: Path) -> Path:
    """Writes a snapshot, or exits with what is wrong with it."""
    if wrong := problems(snap):
        sys.exit("Not saved, because this is not the workload of a baseline:\n  " + "\n  ".join(wrong))
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{datetime.now(timezone.utc):%Y%m%d_%H%M%S}_{snap['mode']}_{snap['tag']}.json"
    path.write_text(json.dumps(snap, indent=2) + "\n")
    return path


def http_req(url: str, body: dict | None = None):
    t0 = time.perf_counter()
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
    else:
        req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = resp.read()
        dt_ms = (time.perf_counter() - t0) * 1000.0
        headers = {k.lower(): v for k, v in resp.headers.items()}
        return {
            "status": resp.status,
            "bytes": len(payload),
            "client_ms": dt_ms,
            "server_us": int(headers.get("x-trk-server-us", "0")),
            "path": headers.get("x-trk-path", ""),
            "rows": int(headers.get("x-trk-rows", "0")),
        }


def bench_endpoint(name: str, url: str, body: dict | None = None, iters: int = 15):
    cold = http_req(url, body)
    warm_client = []
    warm_server = []
    warm_paths = set()
    for _ in range(iters):
        r = http_req(url, body)
        warm_paths.add(r["path"])
        warm_client.append(r["client_ms"])
        warm_server.append(r["server_us"])
    warm_client.sort()
    warm_server.sort()
    p50_idx = len(warm_client) // 2
    p95_idx = min(len(warm_client) - 1, int(len(warm_client) * 0.95))
    return {
        "name": name,
        "bytes": cold["bytes"],
        "rows": cold["rows"],
        "path": cold["path"],
        "warm_paths": sorted(warm_paths),
        "cold_client_ms": round(cold["client_ms"], 3),
        "cold_server_us": cold["server_us"],
        "warm_client_p50_ms": round(warm_client[p50_idx], 3),
        "warm_client_p95_ms": round(warm_client[p95_idx], 3),
        "warm_server_p50_us": warm_server[p50_idx],
        "warm_server_p95_us": warm_server[p95_idx],
    }


def fixture(base: str) -> dict:
    """How large the sample behind this server is."""
    def get(path):
        with urllib.request.urlopen(f"{base}/v1/{path}", timeout=30) as resp:
            return json.load(resp)

    runs = {p["slug"]: p["runs"] for p in get("projects")["projects"]}.get("east", 0)
    steps = get(HERO)["watermarks"]["visible_step"] if runs else None
    return {"runs": runs, "hero_steps": 0 if steps is None else steps + 1}


def run_verify_gpu():
    proc = subprocess.run(
        ["cargo", "run", "--release", "--bin", "verify_gpu"],
        cwd=REPO_ROOT / "shaders/build-shaders",
        capture_output=True,
        text=True,
        timeout=120,
    )
    out = proc.stdout + "\n" + proc.stderr
    lines = [ln.strip() for ln in out.splitlines() if ln.startswith("GPU Adapter:") or ln.startswith("[PASS]")]
    return {"exit_code": proc.returncode, "lines": lines}


def git_rev():
    p = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=REPO_ROOT, capture_output=True, text=True)
    b = subprocess.run(["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=REPO_ROOT, capture_output=True, text=True)
    return {"branch": b.stdout.strip(), "commit": p.stdout.strip()}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["local", "file"], default="local")
    parser.add_argument("--port", type=int, default=18091)
    parser.add_argument("--tag", default="snapshot")
    args = parser.parse_args()

    base = f"http://127.0.0.1:{args.port}"

    srv = subprocess.Popen(
        [str(REPO_ROOT / "target/release/trk"), "serve", "--mode", args.mode, "--listen", f"127.0.0.1:{args.port}"],
        cwd=REPO_ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(60):
            if srv.poll() is not None:
                raise RuntimeError("trk serve exited: is the port or the data directory in use?")
            try:
                urllib.request.urlopen(f"{base}/readyz", timeout=1).read()
                break
            except Exception:
                time.sleep(0.15)
        else:
            raise RuntimeError("trk serve did not become ready")

        size = fixture(base)
        benches = [
            bench_endpoint("runs_columns_10k_all", f"{base}/v1/projects/east/runs/columns"),
            bench_endpoint(
                "runs_columns_filtered_sorted",
                f"{base}/v1/projects/east/runs/columns?filter="
                + urllib.parse.quote("lr <= 3e-4 loss < 2.2")
                + "&sort=loss:asc",
            ),
            bench_endpoint(
                "hero_bands_overview_6x",
                f"{base}/v1/{HERO}/query",
                {
                    "kind": "bands",
                    "metrics": [
                        "train/loss",
                        "train/grad_norm",
                        "optim/learning_rate",
                        "throughput/mfu",
                        "eval_dropless/bpb",
                        "moe/drop_fraction",
                    ],
                    "max_buckets": 1024,
                },
            ),
            bench_endpoint(
                "hero_bands_all_attempts",
                f"{base}/v1/{HERO}/query",
                {"kind": "bands", "view": "all", "metrics": ["train/loss", "train/grad_norm"], "max_buckets": 1024},
            ),
            bench_endpoint(
                "hero_heatmap_48_layers",
                f"{base}/v1/{HERO}/query",
                {"kind": "heatmap", "groups": ["grad/norm/stacked_blocks.N.attn.w_o"], "max_buckets": 512},
            ),
            bench_endpoint(
                "hero_routing_sum_48x384",
                f"{base}/v1/{HERO}/query",
                {
                    "kind": "routing_sum",
                    "groups": ["moe/layer_N/expert_counts"],
                    "step_range": [380000, 393216],
                },
            ),
            bench_endpoint(
                "hero_find_anomalies",
                f"{base}/v1/{HERO}/query",
                {"kind": "find", "test": {"kind": "anomaly", "ratio": 2.0, "spread": 3.0}, "limit": 500},
                iters=5,
            ),
        ]
    finally:
        srv.terminate()
        srv.wait(timeout=5)

    gpu_res = run_verify_gpu()

    snap = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "git": git_rev(),
        "mode": args.mode,
        "tag": args.tag,
        "fixture": size,
        "endpoints": benches,
        "rust_gpu_verify": gpu_res,
    }
    print(f"\n=== trk Continuous Benchmark ({args.mode}, {snap['git']['branch']}@{snap['git']['commit']}) ===")
    print(f"{'Endpoint':<30} {'Rows':>7} {'Bytes':>8} {'Cold(ms)':>9} {'Warm p50(ms)':>13} {'Srv p50(us)':>12} {'Path'}")
    print("-" * 98)
    for b in benches:
        print(
            f"{b['name']:<30} {b['rows']:>7} {b['bytes']:>8} {b['cold_client_ms']:>9.2f} "
            f"{b['warm_client_p50_ms']:>13.2f} {b['warm_server_p50_us']:>12} {b['path']}"
        )
    print("\n=== Hardware rust-gpu Verification ===")
    for ln in gpu_res["lines"]:
        print(" ", ln)
    print(f"\nSaved snapshot: {save(snap, HIST_DIR)}")


if __name__ == "__main__":
    main()
