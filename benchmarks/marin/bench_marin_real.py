#!/usr/bin/env python3
"""Comprehensive real-data benchmark suite for `trk` on public Marin 535B + 127k catalog datasets.

Measures:
  1. Ingestion throughput (rows/s, values/s, wall time, peak RSS) on:
     - `hero-ctx65k-step372k` standalone (1.74 GB, 4,000 keys)
     - Full 14-run stitched Marin 535B lineage (~37.1 GB raw W&B Parquet)
     - Real `marin` catalog JSONL at 10k and full 127k+ scale
  2. Real compression ratios (raw W&B Snappy Parquet vs trk BSS+Delta+Zstd Parquet + pyramid sidecar)
  3. Cold & warm HTTP query latency (p50/p95/p99 client ms, server us, path, rows, bytes) on:
     - Stitched 393k-step `Lineage` vs `AllAttempts` `bands`
     - Sibling fork comparison (`hero-lce-global184-step390k` vs `hero-lce-log65536sq-step390k`)
     - 48-layer folded `heatmap` (`grad/norm/stacked_blocks.N.attn.w_o`)
     - 48x384 MoE `routing_sum` (range and full stitched lineage)
     - Full-run `find` anomalies & NaNs
     - `Clock::WallTime` hardware telemetry (`system/gpu.0..3.powerWatts`)
     - Real catalog filter/sort at 10k and 127k+ runs
     - `trk serve` cold open / `/readyz` latency
  4. Same-machine synthetic `trk bench seed-marin --mode file` baseline for direct comparison.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]


def find_trk_bin(explicit: Path | None) -> Path:
    if explicit:
        return explicit
    cand = REPO_ROOT / "target/release/trk"
    if not cand.exists():
        raise FileNotFoundError(f"Release binary not found at {cand}; run `cargo build --release -p trk-cli`")
    return cand


def run_timed(cmd: list[str]) -> dict[str, Any]:
    """Run a command under `/usr/bin/time -v` to capture wall time and peak RSS accurately."""
    time_bin = shutil.which("/usr/bin/time") or shutil.which("time")
    t0 = time.perf_counter()
    if time_bin and Path(time_bin).name == "time":
        proc = subprocess.run([time_bin, "-v"] + cmd, capture_output=True, text=True)
    else:
        proc = subprocess.run(cmd, capture_output=True, text=True)
    wall_s = time.perf_counter() - t0
    if proc.returncode != 0:
        raise RuntimeError(
            f"Command failed (rc={proc.returncode}): {' '.join(cmd)}\nSTDOUT:\n{proc.stdout[-2000:]}\nSTDERR:\n{proc.stderr[-2000:]}"
        )
    peak_rss_kb = None
    m = re.search(r"Maximum resident set size \(kbytes\):\s*(\d+)", proc.stderr)
    if m:
        peak_rss_kb = int(m.group(1))
    return {
        "stdout": proc.stdout,
        "stderr": proc.stderr,
        "wall_s": wall_s,
        "peak_rss_mib": round(peak_rss_kb / 1024.0, 1) if peak_rss_kb is not None else None,
    }


def dir_size_bytes(path: Path) -> int:
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            total += (Path(root) / f).stat().st_size
    return total


def http_req(url: str, body: dict | None = None, timeout: float = 120.0) -> dict[str, Any]:
    t0 = time.perf_counter()
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
    else:
        req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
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
            "total": int(headers.get("x-trk-total", "0")),
            "matched": int(headers.get("x-trk-matched", "0")),
        }


def percentile(vals: list[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, int(len(s) * p))
    return s[idx]


def bench_endpoint(name: str, url: str, body: dict | None = None, iters: int = 20) -> dict[str, Any]:
    cold = http_req(url, body)
    warm_client: list[float] = []
    warm_server: list[int] = []
    warm_paths: set[str] = set()
    for _ in range(iters):
        r = http_req(url, body)
        warm_paths.add(r["path"])
        warm_client.append(r["client_ms"])
        warm_server.append(r["server_us"])
    return {
        "name": name,
        "bytes": cold["bytes"],
        "rows": cold["rows"],
        "total": cold["total"],
        "matched": cold["matched"],
        "path": cold["path"],
        "warm_paths": sorted(warm_paths),
        "cold_client_ms": round(cold["client_ms"], 3),
        "cold_server_us": cold["server_us"],
        "warm_client_p50_ms": round(percentile(warm_client, 0.50), 3),
        "warm_client_p95_ms": round(percentile(warm_client, 0.95), 3),
        "warm_client_p99_ms": round(percentile(warm_client, 0.99), 3),
        "warm_server_p50_us": int(percentile([float(x) for x in warm_server], 0.50)),
        "warm_server_p95_us": int(percentile([float(x) for x in warm_server], 0.95)),
        "warm_server_p99_us": int(percentile([float(x) for x in warm_server], 0.99)),
    }


def start_server(trk_bin: Path, store_dir: Path, port: int, extra: list[str] | None = None) -> tuple[subprocess.Popen, float]:
    base = f"http://127.0.0.1:{port}"
    t0 = time.perf_counter()
    cmd = [
        str(trk_bin),
        "serve",
        "--mode",
        "file",
        "--data",
        str(store_dir),
        "--listen",
        f"127.0.0.1:{port}",
    ] + (extra or [])
    srv = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(600):
        if srv.poll() is not None:
            raise RuntimeError(f"trk serve exited early (rc={srv.returncode})")
        try:
            urllib.request.urlopen(f"{base}/readyz", timeout=1).read()
            return srv, (time.perf_counter() - t0) * 1000.0
        except Exception:
            time.sleep(0.05)
    srv.terminate()
    raise RuntimeError("trk serve did not become ready within 30s")


def bench_queries(trk_bin: Path, store_dir: Path, port: int, head_run: str, sibling_run: str | None, extra_flags: list[str] | None = None) -> dict[str, Any]:
    srv, ready_ms = start_server(trk_bin, store_dir, port, extra=extra_flags)
    base = f"http://127.0.0.1:{port}"
    hero_url = f"{base}/v1/projects/marin_moe/runs/{head_run}"
    try:
        endpoints = [
            bench_endpoint("hero_run_detail", hero_url, iters=15),
            bench_endpoint("hero_health", f"{hero_url}/health", iters=10),
            bench_endpoint(
                "hero_bands_overview_6x",
                f"{hero_url}/query",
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
                f"{hero_url}/query",
                {
                    "kind": "bands",
                    "view": "all",
                    "metrics": ["train/loss", "train/grad_norm"],
                    "max_buckets": 1024,
                },
            ),
            bench_endpoint(
                "hero_bands_zoom_ctx65k",
                f"{hero_url}/query",
                {
                    "kind": "bands",
                    "metrics": ["train/loss", "train/grad_norm", "throughput/mfu"],
                    "step_range": [372000, 393500],
                    "max_buckets": 1024,
                },
            ),
            bench_endpoint(
                "hero_heatmap_48_layers",
                f"{hero_url}/query",
                {
                    "kind": "heatmap",
                    "groups": ["grad/norm/stacked_blocks.N.attn.w_o"],
                    "max_buckets": 512,
                },
            ),
            bench_endpoint(
                "hero_routing_sum_48x384_range",
                f"{hero_url}/query",
                {
                    "kind": "routing_sum",
                    "groups": ["train/router/layer_N/routing_hist/histogram"],
                    "step_range": [380000, 390251],
                },
            ),
            bench_endpoint(
                "hero_routing_sum_48x384_full",
                f"{hero_url}/query",
                {
                    "kind": "routing_sum",
                    "groups": ["train/router/layer_N/routing_hist/histogram"],
                },
                iters=10,
            ),
            bench_endpoint(
                "hero_find_anomalies",
                f"{hero_url}/query",
                {"kind": "find", "test": {"kind": "anomaly", "ratio": 2.0, "spread": 3.0}, "limit": 500},
                iters=5,
            ),
            bench_endpoint(
                "hero_find_nans",
                f"{hero_url}/query",
                {"kind": "find", "test": {"kind": "nan"}, "limit": 10000},
                iters=5,
            ),
            bench_endpoint(
                "hero_hardware_gpu_power_4x",
                f"{hero_url}/query",
                {
                    "kind": "bands",
                    "metrics": [
                        "system/gpu.0.powerWatts",
                        "system/gpu.1.powerWatts",
                        "system/gpu.2.powerWatts",
                        "system/gpu.3.powerWatts",
                    ],
                    "max_buckets": 1024,
                },
            ),
        ]
        if sibling_run:
            sib_url = f"{base}/v1/projects/marin_moe/runs/{sibling_run}"
            endpoints.append(
                bench_endpoint(
                    "sibling_fork_bands_overview_6x",
                    f"{sib_url}/query",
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
                )
            )
    finally:
        srv.terminate()
        srv.wait(timeout=10)
    return {"ready_ms": round(ready_ms, 2), "endpoints": endpoints}


def bench_catalog(trk_bin: Path, store_dir: Path, project: str, port: int) -> dict[str, Any]:
    srv, ready_ms = start_server(trk_bin, store_dir, port)
    base = f"http://127.0.0.1:{port}"
    col_url = f"{base}/v1/projects/{project}/runs/columns"
    try:
        endpoints = [
            bench_endpoint("runs_columns_default_10k_page", col_url),
            bench_endpoint(
                "runs_columns_filtered_sorted_lr_loss",
                f"{col_url}?filter=" + urllib.parse.quote("lr <= 3e-4 loss < 2.2") + "&sort=loss:asc",
            ),
            bench_endpoint(
                "runs_columns_state_finished_sort_loss",
                f"{col_url}?filter=" + urllib.parse.quote("state:finished") + "&sort=loss:asc&limit=1000",
            ),
            bench_endpoint(
                "runs_columns_text_search",
                f"{col_url}?filter=" + urllib.parse.quote("scaling") + "&sort=updated_at:desc&limit=1000",
            ),
            bench_endpoint(
                "runs_columns_full_sort_loss_top1000",
                f"{col_url}?sort=loss:asc&limit=1000",
            ),
        ]
    finally:
        srv.terminate()
        srv.wait(timeout=10)
    return {"ready_ms": round(ready_ms, 2), "endpoints": endpoints}


def bench_synthetic_baseline(trk_bin: Path, work_dir: Path, port: int) -> dict[str, Any]:
    syn_dir = work_dir / "synthetic-seed-marin"
    if syn_dir.exists():
        shutil.rmtree(syn_dir)
    seed_res = run_timed([str(trk_bin), "bench", "seed-marin", "--mode", "file", "--data", str(syn_dir)])
    store_bytes = dir_size_bytes(syn_dir)

    srv, ready_ms = start_server(trk_bin, syn_dir, port)
    base = f"http://127.0.0.1:{port}"
    hero = f"{base}/v1/projects/east/runs/marin-535b-hero"
    try:
        endpoints = [
            bench_endpoint("runs_columns_10k_all", f"{base}/v1/projects/east/runs/columns"),
            bench_endpoint(
                "runs_columns_filtered_sorted",
                f"{base}/v1/projects/east/runs/columns?filter="
                + urllib.parse.quote("lr <= 3e-4 loss < 2.2")
                + "&sort=loss:asc",
            ),
            bench_endpoint(
                "hero_bands_overview_6x",
                f"{hero}/query",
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
                f"{hero}/query",
                {"kind": "bands", "view": "all", "metrics": ["train/loss", "train/grad_norm"], "max_buckets": 1024},
            ),
            bench_endpoint(
                "hero_heatmap_48_layers",
                f"{hero}/query",
                {"kind": "heatmap", "groups": ["grad/norm/stacked_blocks.N.attn.w_o"], "max_buckets": 512},
            ),
            bench_endpoint(
                "hero_routing_sum_48x384",
                f"{hero}/query",
                {"kind": "routing_sum", "groups": ["moe/layer_N/expert_counts"], "step_range": [380000, 393216]},
            ),
            bench_endpoint(
                "hero_find_anomalies",
                f"{hero}/query",
                {"kind": "find", "test": {"kind": "anomaly", "ratio": 2.0, "spread": 3.0}, "limit": 500},
                iters=5,
            ),
        ]
    finally:
        srv.terminate()
        srv.wait(timeout=10)
    shutil.rmtree(syn_dir, ignore_errors=True)
    return {
        "seed_wall_s": round(seed_res["wall_s"], 2),
        "seed_peak_rss_mib": seed_res["peak_rss_mib"],
        "seed_stdout": seed_res["stdout"].strip(),
        "store_bytes": store_bytes,
        "ready_ms": round(ready_ms, 2),
        "endpoints": endpoints,
    }


def segment_breakdown(store_dir: Path, run_id: int) -> dict[str, int]:
    seg_dir = store_dir / "segments" / str(run_id)
    out = {"scalars_pq": 0, "scalars_sidecar": 0, "counts_pq": 0, "counts_sidecar": 0}
    if not seg_dir.exists():
        return out
    for f in seg_dir.iterdir():
        if not f.is_file():
            continue
        sz = f.stat().st_size
        n = f.name
        if n.endswith(".scalars.parquet"):
            out["scalars_pq"] += sz
        elif n.endswith(".scalars.parquet.trkp"):
            out["scalars_sidecar"] += sz
        elif n.endswith(".counts.parquet"):
            out["counts_pq"] += sz
        elif n.endswith(".counts.parquet.trkp"):
            out["counts_sidecar"] += sz
    return out


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache-dir", type=Path, default=Path.home() / ".cache/trk-datasets/marin")
    parser.add_argument("--work-dir", type=Path, default=Path.home() / ".cache/trk-datasets/marin-bench-stores")
    parser.add_argument("--out-json", type=Path, default=REPO_ROOT / "benchmarks/marin/results.json")
    parser.add_argument("--trk", type=Path, default=None)
    parser.add_argument("--port", type=int, default=18291)
    parser.add_argument("--skip-synthetic", action="store_true")
    parser.add_argument("--skip-catalog", action="store_true")
    parser.add_argument("--only-catalog", action="store_true")
    parser.add_argument("--reuse-full-store", action="store_true")
    args = parser.parse_args()

    cache_dir = args.cache_dir.expanduser().resolve()
    work_dir = args.work_dir.expanduser().resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    trk_bin = find_trk_bin(args.trk)

    results: dict[str, Any] = {}
    if args.only_catalog and args.out_json.exists():
        results = json.loads(args.out_json.read_text(encoding="utf-8"))
    results["timestamp"] = datetime.now(timezone.utc).isoformat()
    results["cache_dir"] = str(cache_dir)

    # 1. Standalone hero-ctx65k-step372k ingestion + compression benchmark
    ctx_dir = cache_dir / "hero_runs/hero-ctx65k-step372k"
    if not args.only_catalog and (ctx_dir / "history.parquet").exists():
        print("\n=== [1/5] Standalone hero-ctx65k-step372k ingestion & compression ===", flush=True)
        ctx_store = work_dir / "ctx65k_standalone"
        if ctx_store.exists():
            shutil.rmtree(ctx_store)
        cmd = [
            str(trk_bin),
            "import",
            "wandb-parquet",
            "--mode",
            "file",
            "--data",
            str(ctx_store),
            "--project",
            "marin_moe",
            "--run",
            "hero-ctx65k-step372k",
            "--history",
            str(ctx_dir / "history.parquet"),
            "--events",
            str(ctx_dir / "events.parquet"),
            "--meta",
            str(ctx_dir / "meta.json"),
            "--json",
        ]
        res = run_timed(cmd)
        parsed = json.loads(res["stdout"])["runs"][0]
        parsed["wall_s"] = round(res["wall_s"], 3)
        parsed["peak_rss_mib"] = res["peak_rss_mib"]
        parsed["store_total_bytes"] = dir_size_bytes(ctx_store)
        parsed["segment_breakdown"] = segment_breakdown(ctx_store, parsed["run_id"])
        results["ctx65k_standalone"] = parsed
        tot_rows = parsed["scalar_rows"] + parsed["count_rows"] + parsed["hardware_rows"]
        print(
            f"  ctx65k: {tot_rows:,} rows in {res['wall_s']:.2f}s ({tot_rows/res['wall_s']/1e6:.2f}M rows/s), "
            f"RSS={res['peak_rss_mib']} MiB, raw={parsed['raw_bytes']/(1<<20):.1f} MiB -> "
            f"trk={parsed['trk_parquet_bytes']/(1<<20):.1f} MiB pq + {parsed['trk_sidecar_bytes']/(1<<20):.1f} MiB sidecar",
            flush=True,
        )
        shutil.rmtree(ctx_store, ignore_errors=True)

    # 2. Full 14-run stitched Marin 535B lineage ingestion + compression + queries
    full_store = work_dir / "full_marin_535b"
    if not args.only_catalog:
        print("\n=== [2/5] Full stitched Marin 535B lineage ingestion & compression ===", flush=True)
        if not args.reuse_full_store or not full_store.exists():
            if full_store.exists():
                shutil.rmtree(full_store)
            res = run_timed(
                [
                    str(trk_bin),
                    "import",
                    "wandb-parquet",
                    "--mode",
                    "file",
                    "--data",
                    str(full_store),
                    "--project",
                    "marin_moe",
                    "--marin-dir",
                    str(cache_dir),
                    "--json",
                ]
            )
            full_runs = json.loads(res["stdout"])["runs"]
            for r in full_runs:
                r["segment_breakdown"] = segment_breakdown(full_store, r["run_id"])
            results["full_lineage_ingest"] = {
                "wall_s": round(res["wall_s"], 3),
                "peak_rss_mib": res["peak_rss_mib"],
                "store_total_bytes": dir_size_bytes(full_store),
                "runs": full_runs,
            }
            tot_raw = sum(r["raw_bytes"] for r in full_runs)
            tot_pq = sum(r["trk_parquet_bytes"] for r in full_runs)
            tot_sc = sum(r["trk_sidecar_bytes"] for r in full_runs)
            tot_rows = sum(r["scalar_rows"] + r["count_rows"] + r["hardware_rows"] for r in full_runs)
            print(
                f"  Full {len(full_runs)} runs: {tot_rows:,} rows in {res['wall_s']:.2f}s ({tot_rows/res['wall_s']/1e6:.2f}M rows/s), "
                f"RSS={res['peak_rss_mib']} MiB, raw={tot_raw/(1<<30):.2f} GiB -> "
                f"trk={(tot_pq+tot_sc)/(1<<30):.2f} GiB ({tot_raw/(tot_pq+tot_sc):.2f}x)",
                flush=True,
            )

        # 3. Query & dashboard benchmarks on full stitched lineage (warm + cold)
        print("\n=== [3/5] Real Marin 535B query & dashboard benchmarks ===", flush=True)
        head_run = "hero-lce-global184-step390k"
        sibling_run = "hero-lce-log65536sq-step390k"
        results["full_lineage_queries"] = bench_queries(trk_bin, full_store, args.port, head_run, sibling_run)
        for b in results["full_lineage_queries"]["endpoints"]:
            print(
                f"  {b['name']:<32s} rows={b['rows']:>7d} cold={b['cold_client_ms']:>8.2f}ms "
                f"p50={b['warm_client_p50_ms']:>6.2f}ms p95={b['warm_client_p95_ms']:>6.2f}ms path={b['path']}",
                flush=True,
            )

        # Cold SQL CLI checks
        sql_queries = {
            "sql_routing_worst_layers": (
                "SELECT layer, max(ratio_to_layer_mean) AS max_over_mean, "
                "count(*) FILTER (WHERE is_dead) AS dead_experts, sum(tokens) AS tokens "
                "FROM routing GROUP BY layer ORDER BY max_over_mean DESC LIMIT 10"
            ),
            "sql_anomalies_summary": (
                "SELECT metric, count(*) FILTER (WHERE kind = 'nan') AS nans, "
                "max(value) FILTER (WHERE kind = 'spike') AS peak_spike "
                "FROM anomalies GROUP BY metric ORDER BY nans DESC, peak_spike DESC NULLS LAST LIMIT 15"
            ),
        }
        sql_bench = {}
        for qname, sql in sql_queries.items():
            r = run_timed(
                [
                    str(trk_bin),
                    "query",
                    "--mode",
                    "file",
                    "--data",
                    str(full_store),
                    "--project",
                    "marin_moe",
                    "--run",
                    head_run,
                    "--format",
                    "json",
                    sql,
                ]
            )
            rows = json.loads(r["stdout"])
            sql_bench[qname] = {
                "wall_ms": round(r["wall_s"] * 1000.0, 2),
                "peak_rss_mib": r["peak_rss_mib"],
                "rows": len(rows),
            }
            print(f"  {qname:<32s} wall={sql_bench[qname]['wall_ms']:>8.1f}ms rows={len(rows)}", flush=True)
        results["full_lineage_sql"] = sql_bench

    # 4. Real Marin catalog scale benchmarks: 10k vs full 127k+
    cat_marin = cache_dir / "catalog/marin_runs.jsonl"
    if not args.skip_catalog and cat_marin.exists():
        print("\n=== [4/5] Real Marin catalog scale benchmarks (10k vs full 127k+) ===", flush=True)
        catalog_results = {}
        for label, limit in [("10k", 10_000), ("full", 0)]:
            cstore = work_dir / f"catalog_marin_{label}"
            if cstore.exists():
                shutil.rmtree(cstore)
            cmd = [
                str(trk_bin),
                "import",
                "wandb-parquet",
                "--mode",
                "file",
                "--data",
                str(cstore),
                "--project",
                "marin",
                "--catalog-jsonl",
                str(cat_marin),
                "--json",
            ]
            if limit > 0:
                cmd += ["--catalog-limit", str(limit)]
            imp = run_timed(cmd)
            rep = json.loads(imp["stdout"])["catalogs"][0]
            qres = bench_catalog(trk_bin, cstore, "marin", args.port + 1)
            catalog_results[label] = {
                "runs_imported": rep["runs_imported"],
                "runs_skipped": rep["runs_skipped"],
                "ingest_wall_s": round(imp["wall_s"], 3),
                "ingest_peak_rss_mib": imp["peak_rss_mib"],
                "store_bytes": dir_size_bytes(cstore),
                "serve_ready_ms": qres["ready_ms"],
                "endpoints": qres["endpoints"],
            }
            print(
                f"  catalog {label} ({rep['runs_imported']:,} runs): ingest={imp['wall_s']:.2f}s, "
                f"RSS={imp['peak_rss_mib']} MiB, disk={catalog_results[label]['store_bytes']/(1<<20):.1f} MiB, "
                f"ready={qres['ready_ms']:.1f}ms",
                flush=True,
            )
            for b in qres["endpoints"]:
                print(
                    f"    {b['name']:<38s} matched={b['matched']:>7d} cold={b['cold_client_ms']:>7.2f}ms "
                    f"p50={b['warm_client_p50_ms']:>6.2f}ms p95={b['warm_client_p95_ms']:>6.2f}ms",
                    flush=True,
                )
            shutil.rmtree(cstore, ignore_errors=True)
        results["catalog_scale"] = catalog_results

    # 5. Same-machine synthetic seed-marin comparison
    if not args.only_catalog and not args.skip_synthetic:
        print("\n=== [5/5] Same-machine synthetic `seed-marin` baseline ===", flush=True)
        results["synthetic_baseline"] = bench_synthetic_baseline(trk_bin, work_dir, args.port + 2)
        for b in results["synthetic_baseline"]["endpoints"]:
            print(
                f"  {b['name']:<32s} rows={b['rows']:>7d} cold={b['cold_client_ms']:>7.2f}ms "
                f"p50={b['warm_client_p50_ms']:>6.2f}ms path={b['path']}",
                flush=True,
            )

    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(f"\nSaved benchmark results to {args.out_json}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
