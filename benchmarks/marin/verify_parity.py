#!/usr/bin/env python3
"""Real-data E2E parity verifier: compares `trk import wandb-parquet` + `trk query` + `trk serve`
(HTTP/Arrow IPC) bit-for-bit against DuckDB reading the raw W&B Parquet files directly.

Usage:
  uv run --with pyarrow --with duckdb python3 benchmarks/marin/verify_parity.py \
    --cache-dir ~/.cache/trk-datasets/marin
"""

from __future__ import annotations

import argparse
import io
import json
import math
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

import duckdb
import pyarrow.ipc as pa_ipc
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[2]


def find_trk_bin(explicit: Path | None) -> Path:
    if explicit:
        return explicit
    for cand in [REPO_ROOT / "target/release/trk", REPO_ROOT / "target/debug/trk"]:
        if cand.exists():
            return cand
    raise FileNotFoundError("trk binary not found; build with `cargo build --release -p trk-cli`")


def http_json(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=60) as resp:
        return json.load(resp)


def http_arrow(url: str, body: dict):
    data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=120) as resp:
        payload = resp.read()
        headers = {k.lower(): v for k, v in resp.headers.items()}
    reader = pa_ipc.open_file(io.BytesIO(payload))
    return reader.read_all(), headers


def verify_run_parity(base: str, trk_bin: Path, store_dir: Path, run_name: str, run_dir: Path) -> None:
    print(f"\n=== Verifying DuckDB ground-truth parity for {run_name} ===")
    hist_path = run_dir / "history.parquet"
    ev_path = run_dir / "events.parquet"
    con = duckdb.connect()

    pf = pq.ParquetFile(hist_path)
    schema = pf.schema_arrow
    steps_raw = pf.read(columns=["_step"]).column(0).to_pylist()
    has_rewind = any(
        steps_raw[i] is not None and steps_raw[i - 1] is not None and steps_raw[i] < steps_raw[i - 1]
        for i in range(1, len(steps_raw))
    )

    # 1. Verify RunDetail metadata & metric counts
    detail = http_json(f"{base}/v1/projects/marin_moe/runs/{run_name}")
    print(
        f"  RunDetail: attempts={len(detail['attempts'])}, writers={len(detail['writers'])}, "
        f"metrics={len(detail['metrics'])}, groups={len(detail['groups'])}, events={len(detail['events'])}"
    )

    # 2. Verify scalar columns bit-for-bit against DuckDB (only when no rewind inside this single run,
    #    otherwise verify AllAttempts row count + Lineage winning steps!)
    candidate_metrics = [
        "train/loss",
        "throughput/mfu",
        "train/grad_norm",
        "optim/learning_rate",
        "mixture/weight/c34q0",
        "throughput/tokens_per_second",
        "moe/sender_drop_fraction",
    ]
    test_metrics = [m for m in candidate_metrics if m in schema.names]
    assert test_metrics, f"none of {candidate_metrics} found in {hist_path}"

    for metric in test_metrics:
        # DuckDB ground truth (deduplicated by last row per step if no rewind, or per-attempt if rewind)
        if not has_rewind:
            gt_rows = con.execute(
                f"""
                SELECT CAST(ROUND("_step") AS BIGINT) AS step,
                       arg_max("{metric}", file_row_number) AS val
                FROM read_parquet('{hist_path}', file_row_number = true)
                WHERE "_step" IS NOT NULL AND "{metric}" IS NOT NULL
                GROUP BY 1
                ORDER BY 1
                """
            ).fetchall()
            view = "lineage"
        else:
            gt_rows = con.execute(
                f"""
                SELECT CAST(ROUND("_step") AS BIGINT) AS step, "{metric}" AS val
                FROM read_parquet('{hist_path}')
                WHERE "_step" IS NOT NULL AND "{metric}" IS NOT NULL
                ORDER BY 1
                """
            ).fetchall()
            view = "all_attempts"

        # Query trk serve HTTP/Arrow scan (un-inherited execution / run own steps)
        # Note: if run has a parent, restrict step_range to this run's own steps for direct single-file check.
        min_s = int(round(min(s for s in steps_raw if s is not None)))
        max_s = int(round(max(s for s in steps_raw if s is not None)))
        tbl, hdrs = http_arrow(
            f"{base}/v1/projects/marin_moe/runs/{run_name}/query",
            {
                "kind": "scan",
                "view": view,
                "metrics": [metric],
                "step_range": [min_s, max_s + 1],
            },
        )
        trk_steps = tbl["step"].to_pylist()
        trk_vals = tbl["value"].to_pylist()
        trk_nans = tbl["is_nan"].to_pylist()

        assert len(trk_steps) == len(gt_rows), (
            f"{run_name}/{metric}: row count mismatch trk={len(trk_steps)} vs duckdb={len(gt_rows)}"
        )
        gt_nan_count = 0
        trk_nan_count = 0
        for (gs, gv), ts, tv, tn in zip(gt_rows, trk_steps, trk_vals, trk_nans):
            assert gs == ts, f"{run_name}/{metric}: step mismatch trk={ts} vs duckdb={gs}"
            if math.isnan(gv):
                gt_nan_count += 1
                assert tn is True and tv is None, f"{run_name}/{metric}@{ts}: expected NULL+is_nan=true, got {tv}/{tn}"
                trk_nan_count += 1
            else:
                assert tn is False and tv is not None, f"{run_name}/{metric}@{ts}: unexpected nan/null"
                assert tv == gv, f"{run_name}/{metric}@{ts}: f64 bit mismatch trk={tv!r} vs duckdb={gv!r}"
        print(
            f"  [PASS] scalar {metric:<32s}: {len(gt_rows):>6d} rows exact bit-for-bit f64 match "
            f"(NaNs={gt_nan_count}, path={hdrs.get('x-trk-path')})"
        )

    # 3. Verify NaN positions via `find(kind: "nan")` against DuckDB across all float columns
    # Check a subset or all float columns with NaNs in DuckDB
    float_cols = [f.name for f in schema if str(f.type) in ("double", "float") and not f.name.startswith("_")]
    nan_query_parts = [f"SUM(CASE WHEN isnan(\"{c}\") THEN 1 ELSE 0 END)" for c in float_cols[:500]]
    # Exact NaN check via pyarrow across all float columns for 100% coverage on Tier S
    if pf.metadata.num_rows <= 5000:
        gt_nans_total = 0
        tbl_all = pq.read_table(hist_path, columns=float_cols)
        for name in float_cols:
            for chunk in tbl_all[name].chunks:
                for v in chunk.to_pylist():
                    if v is not None and math.isnan(v):
                        gt_nans_total += 1
        nan_tbl, _ = http_arrow(
            f"{base}/v1/projects/marin_moe/runs/{run_name}/query",
            {
                "kind": "find",
                "view": "all_attempts" if has_rewind else "lineage",
                "test": {"kind": "nan"},
                "step_range": [min_s, max_s + 1],
                "limit": 100000,
            },
        )
        assert nan_tbl.num_rows == gt_nans_total, (
            f"{run_name}: NaN count mismatch trk={nan_tbl.num_rows} vs raw={gt_nans_total}"
        )
        print(f"  [PASS] NaN parity across all {len(float_cols)} scalar cols: {gt_nans_total} NaNs exact match")

    # 4. Verify 48x384 MoE histogram routing_sum against DuckDB!
    hist_cols = [f.name for f in schema if f.name.startswith("train/router/layer_") and f.name.endswith("/routing_hist/histogram")]
    if hist_cols and not has_rewind:
        rt_tbl, rt_hdrs = http_arrow(
            f"{base}/v1/projects/marin_moe/runs/{run_name}/query",
            {
                "kind": "routing_sum",
                "groups": ["train/router/layer_N/routing_hist/histogram"],
                "step_range": [min_s, max_s + 1],
            },
        )
        assert rt_tbl.num_rows == len(hist_cols) * 384, f"expected {len(hist_cols)*384} routing rows, got {rt_tbl.num_rows}"
        trk_rt = {}
        for l, e, c, obs in zip(
            rt_tbl["layer"].to_pylist(),
            rt_tbl["expert"].to_pylist(),
            rt_tbl["count"].to_pylist(),
            rt_tbl["observed_steps"].to_pylist(),
        ):
            trk_rt[(l, e)] = (c, obs)

        # Spot-check 4 layers across all 384 experts directly against DuckDB
        for layer_idx in [0, 15, 31, 47]:
            col_name = f"train/router/layer_{layer_idx}/routing_hist/histogram"
            if col_name not in schema.names:
                continue
            rows = con.execute(
                f"""
                SELECT "{col_name}".values AS vals
                FROM read_parquet('{hist_path}')
                WHERE "{col_name}" IS NOT NULL
                """
            ).fetchall()
            sums = [0] * 384
            for (vals,) in rows:
                for e_idx, v in enumerate(vals):
                    sums[e_idx] += int(round(v))
            for e_idx in range(384):
                got_c, got_obs = trk_rt[(layer_idx, e_idx)]
                assert got_obs == len(rows), f"layer {layer_idx} obs mismatch {got_obs} vs {len(rows)}"
                assert got_c == sums[e_idx], (
                    f"layer {layer_idx} expert {e_idx} count mismatch trk={got_c} vs duckdb={sums[e_idx]}"
                )
        print(
            f"  [PASS] 48x384 routing_sum exact parity (4 layers x 384 experts verified against DuckDB, "
            f"path={rt_hdrs.get('x-trk-path')})"
        )

    # 5. Verify hardware events.parquet (Clock::WallTime, WriterRole::Hardware) against DuckDB
    if ev_path.exists():
        ev_schema = pq.ParquetFile(ev_path).schema_arrow
        hw_cand = next((f.name for f in ev_schema if f.name.startswith("system.gpu.0.")), None)
        if hw_cand:
            trk_hw_name = "system/" + hw_cand[len("system."):]
            gt_hw = con.execute(
                f"""
                SELECT CAST(ROUND("_timestamp" * 1000.0) AS BIGINT) AS t_ms, "{hw_cand}" AS val
                FROM read_parquet('{ev_path}')
                WHERE "_timestamp" IS NOT NULL AND "{hw_cand}" IS NOT NULL
                ORDER BY 1
                """
            ).fetchall()
            ev_ts_min = gt_hw[0][0]
            ev_ts_max = gt_hw[-1][0]
            hw_tbl, _ = http_arrow(
                f"{base}/v1/projects/marin_moe/runs/{run_name}/query",
                {
                    "kind": "scan",
                    "metrics": [trk_hw_name],
                    "time_range_ms": [ev_ts_min, ev_ts_max + 1],
                },
            )
            assert hw_tbl.num_rows == len(gt_hw), f"hw rows mismatch {hw_tbl.num_rows} vs {len(gt_hw)}"
            for (gt_t, gt_v), tt, tv in zip(gt_hw, hw_tbl["time_ms"].to_pylist(), hw_tbl["value"].to_pylist()):
                assert gt_t == tt and gt_v == tv, f"hw mismatch ({gt_t},{gt_v}) vs ({tt},{tv})"
            print(f"  [PASS] hardware {trk_hw_name}: {len(gt_hw)} WallTime samples exact match")

    # 6. Verify `trk query` SQL CLI (`metrics` + `routing` tables) against DuckDB (for root/unforked runs;
    #    stitched child runs include inherited ancestor samples and are checked in `verify_fork_stitching`).
    if detail.get("parent") is None:
        sql_proc = subprocess.run(
            [
                str(trk_bin),
                "query",
                "--mode",
                "file",
                "--data",
                str(store_dir),
                "--project",
                "marin_moe",
                "--run",
                run_name,
                "--format",
                "json",
                "SELECT samples, nan_count, first_step, last_step FROM metrics WHERE name = 'train/loss'",
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        sql_rows = json.loads(sql_proc.stdout)
        gt_n, gt_min, gt_max = con.execute(
            f"""
            SELECT COUNT(DISTINCT CAST(ROUND("_step") AS BIGINT)),
                   MIN(CAST(ROUND("_step") AS BIGINT)),
                   MAX(CAST(ROUND("_step") AS BIGINT))
            FROM read_parquet('{hist_path}')
            WHERE "_step" IS NOT NULL AND "train/loss" IS NOT NULL
            """
        ).fetchone()
        assert (
            sql_rows[0]["samples"] == gt_n
            and sql_rows[0]["first_step"] == gt_min
            and sql_rows[0]["last_step"] == gt_max
        ), f"trk query SQL metrics mismatch: {sql_rows[0]} vs ({gt_n}, {gt_min}, {gt_max})"
        print(f"  [PASS] trk query SQL `metrics` parity: samples={gt_n}, step=[{gt_min}, {gt_max}]")

        if hist_cols and not has_rewind:
            rt_sql_proc = subprocess.run(
                [
                    str(trk_bin),
                    "query",
                    "--mode",
                    "file",
                    "--data",
                    str(store_dir),
                    "--project",
                    "marin_moe",
                    "--run",
                    run_name,
                    "--format",
                    "json",
                    "SELECT count(*) AS experts, sum(tokens) AS total_tokens FROM routing WHERE layer = 0",
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            rt_sql_row = json.loads(rt_sql_proc.stdout)[0]
            gt_layer0_tokens = sum(
                int(round(v))
                for (vals,) in con.execute(
                    f"""SELECT "train/router/layer_0/routing_hist/histogram".values FROM read_parquet('{hist_path}') WHERE "train/router/layer_0/routing_hist/histogram" IS NOT NULL"""
                ).fetchall()
                for v in vals
            )
            assert rt_sql_row["experts"] == 384 and rt_sql_row["total_tokens"] == gt_layer0_tokens, (
                f"trk query SQL routing mismatch: {rt_sql_row} vs (384, {gt_layer0_tokens})"
            )
            print(f"  [PASS] trk query SQL `routing` parity: layer 0 experts=384, total_tokens={gt_layer0_tokens:,}")


def verify_fork_stitching(base: str, hero_dir: Path) -> None:
    """Verify parent + sibling forks stitch seamlessly at step 390,250 -> 390,251."""
    parent = "hero-ctx65k-step372k"
    forks = ["hero-lce-global184-step390k", "hero-lce-log65536sq-step390k"]
    if not all((hero_dir / r / "history.parquet").exists() for r in [parent] + forks):
        return
    print(f"\n=== Verifying sibling fork stitching ({parent} -> {forks}) ===")
    con = duckdb.connect()
    p_hist = hero_dir / parent / "history.parquet"
    p_rows = con.execute(
        f"""
        SELECT CAST(ROUND("_step") AS BIGINT) AS step, arg_max("train/loss", file_row_number) AS val
        FROM read_parquet('{p_hist}', file_row_number = true)
        WHERE "_step" IS NOT NULL AND "train/loss" IS NOT NULL AND CAST(ROUND("_step") AS BIGINT) <= 390250
        GROUP BY 1 ORDER BY 1
        """
    ).fetchall()
    for fork in forks:
        f_hist = hero_dir / fork / "history.parquet"
        f_rows = con.execute(
            f"""
            SELECT CAST(ROUND("_step") AS BIGINT) AS step, arg_max("train/loss", file_row_number) AS val
            FROM read_parquet('{f_hist}', file_row_number = true)
            WHERE "_step" IS NOT NULL AND "train/loss" IS NOT NULL AND CAST(ROUND("_step") AS BIGINT) > 390250
            GROUP BY 1 ORDER BY 1
            """
        ).fetchall()
        expected = p_rows + f_rows
        tbl, hdrs = http_arrow(
            f"{base}/v1/projects/marin_moe/runs/{fork}/query",
            {
                "kind": "scan",
                "view": "lineage",
                "metrics": ["train/loss"],
                "step_range": [372000, 393491],
            },
        )
        got_steps = tbl["step"].to_pylist()
        got_vals = tbl["value"].to_pylist()
        assert len(got_steps) == len(expected), (
            f"stitched {fork}: row count mismatch trk={len(got_steps)} vs duckdb={len(expected)}"
        )
        for (es, ev), gs, gv in zip(expected, got_steps, got_vals):
            assert es == gs, f"stitched {fork}: step mismatch {gs} vs {es}"
            if math.isnan(ev):
                assert gv is None
            else:
                assert gv == ev, f"stitched {fork}@{gs}: val mismatch {gv} vs {ev}"
        detail = http_json(f"{base}/v1/projects/marin_moe/runs/{fork}")
        assert detail["parent"]["name"] == parent and detail["parent"]["fork_step"] == 390250
        print(
            f"  [PASS] stitched Lineage {parent} (<=390250) + {fork} (>390250): "
            f"{len(expected):,} rows exact match across fork boundary (path={hdrs.get('x-trk-path')})"
        )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache-dir", type=Path, default=Path.home() / ".cache/trk-datasets/marin")
    parser.add_argument("--trk", type=Path, default=None)
    parser.add_argument("--runs", nargs="*", default=None, help="Specific hero run names to verify (default: Tier S).")
    parser.add_argument("--port", type=int, default=18193)
    args = parser.parse_args()

    cache_dir = args.cache_dir.expanduser().resolve()
    trk_bin = find_trk_bin(args.trk)
    hero_dir = cache_dir / "hero_runs"

    if args.runs:
        target_runs = args.runs
    else:
        target_runs = [
            name
            for name in ["hero-ragged_a2a-ep-step81k", "hero-mix-996f4891-step108k"]
            if (hero_dir / name / "history.parquet").exists()
        ]
    if not target_runs:
        sys.exit(f"No cached hero runs found under {hero_dir}")

    with tempfile.TemporaryDirectory(prefix="trk-marin-parity-") as tmp:
        store_dir = Path(tmp) / "store"
        # Import each target run (or the full cached marin-dir if verifying forks)
        t0 = time.perf_counter()
        for name in target_runs:
            rdir = hero_dir / name
            cmd = [
                str(trk_bin),
                "import",
                "wandb-parquet",
                "--mode",
                "file",
                "--data",
                str(store_dir),
                "--project",
                "marin_moe",
                "--run",
                name,
                "--history",
                str(rdir / "history.parquet"),
            ]
            if (rdir / "events.parquet").exists():
                cmd += ["--events", str(rdir / "events.parquet")]
            if (rdir / "meta.json").exists():
                cmd += ["--meta", str(rdir / "meta.json")]
            subprocess.run(cmd, check=True)
        print(f"Imported {len(target_runs)} run(s) in {time.perf_counter() - t0:.2f}s")

        # Run `trk store check`
        chk = subprocess.run(
            [str(trk_bin), "store", "check", "--mode", "file", "--data", str(store_dir), "--rounds", "10"],
            capture_output=True,
            text=True,
            check=True,
        )
        print(f"[PASS] trk store check: {chk.stdout.strip().splitlines()[0]}")

        # Start trk serve and verify HTTP/Arrow parity
        base = f"http://127.0.0.1:{args.port}"
        srv = subprocess.Popen(
            [str(trk_bin), "serve", "--mode", "file", "--data", str(store_dir), "--listen", f"127.0.0.1:{args.port}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            for _ in range(60):
                if srv.poll() is not None:
                    raise RuntimeError("trk serve exited unexpectedly")
                try:
                    urllib.request.urlopen(f"{base}/readyz", timeout=1).read()
                    break
                except Exception:
                    time.sleep(0.1)
            else:
                raise RuntimeError("trk serve did not become ready")

            for name in target_runs:
                verify_run_parity(base, trk_bin, store_dir, name, hero_dir / name)
            if all(r in target_runs for r in ["hero-ctx65k-step372k", "hero-lce-global184-step390k", "hero-lce-log65536sq-step390k"]):
                verify_fork_stitching(base, hero_dir)
        finally:
            srv.terminate()
            srv.wait(timeout=5)

    print("\nALL DUCKDB <-> TRK REAL-DATA PARITY CHECKS PASSED!")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
