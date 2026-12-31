#!/usr/bin/env python3
"""
Benchmark 1: Storage Formats & Float Encodings on Realistic ML Telemetry
Compares Parquet (PLAIN vs BYTE_STREAM_SPLIT+DELTA), Vortex (ALP/FastLanes),
Lance v2, and Arrow IPC (Zstd/LZ4) on 32M realistic ML rows (500 metrics x 64 writers x 1000 steps)
plus per-distribution compression breakdown (noisy f32, high-entropy f64, decimal hardware, NaN/Inf).
"""
import gc
import json
import os
import shutil
import statistics
import tempfile
import time
from pathlib import Path

import duckdb
import lance
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc
import pyarrow.parquet as pq
import vortex
import vortex.expr as ve
import vortex.io as vio
from datafusion import SessionConfig, SessionContext

OUT_PATH = Path(__file__).parent / "results" / "bench1_formats.json"
OUT_PATH.parent.mkdir(parents=True, exist_ok=True)


def make_realistic_dataset(n_metrics=500, n_writers=64, n_steps=1000, seed=42):
    """Build metric-clustered (metric, writer, step) realistic ML telemetry."""
    rng = np.random.default_rng(seed)
    n = n_metrics * n_writers * n_steps

    # Metric-first order: (metric, writer, step)
    metric = np.repeat(np.arange(n_metrics, dtype=np.int32), n_writers * n_steps)
    writer = np.tile(np.repeat(np.arange(n_writers, dtype=np.int32), n_steps), n_metrics)
    step = np.tile(np.arange(n_steps, dtype=np.int64), n_metrics * n_writers)
    # Realistic millisecond timestamps (~17s/step + jitter)
    time_ms = 1_798_000_000_000 + step * 17_000 + rng.integers(-250, 250, size=n, dtype=np.int64)
    seq = np.ones(n, dtype=np.int64)

    values = np.empty(n, dtype=np.float64)
    is_nan = np.zeros(n, dtype=bool)

    per_m = n_writers * n_steps
    t = np.tile(np.linspace(0.0, 1.0, n_steps), n_writers)

    # Group A (0..250): Realistic noisy f32 training metrics (loss curves, layer grad norms)
    for m in range(0, 250):
        base = 2.5 * np.exp(-3.0 * t) + 0.4 + 0.001 * m
        noise = rng.normal(0.0, 0.03, size=per_m)
        vals = (base + noise).astype(np.float32).astype(np.float64)
        values[m * per_m : (m + 1) * per_m] = vals

    # Group B (250..350): High-entropy true f64 metrics (LR schedules, accumulators, ratios)
    for m in range(250, 350):
        vals = 1e-4 * (0.5 * (1.0 + np.cos(np.pi * t))) + rng.normal(0.0, 1e-9, size=per_m)
        values[m * per_m : (m + 1) * per_m] = vals

    # Group C (350..450): Decimal hardware telemetry (temps, power, util, HBM GB -> 1-2 decimals)
    for m in range(350, 450):
        base = 65.0 + 15.0 * np.sin(6.0 * t) + rng.normal(0.0, 1.2, size=per_m)
        vals = np.round(base, 1)
        values[m * per_m : (m + 1) * per_m] = vals

    # Group D (450..500): Sparse/noisy loss + explicit NaNs (0.1%) + planted spikes
    for m in range(450, 500):
        vals = (1.8 * np.exp(-2.0 * t) + rng.normal(0.0, 0.08, size=per_m)).astype(np.float32).astype(np.float64)
        nan_mask = rng.random(per_m) < 0.001
        vals[nan_mask] = np.nan
        is_nan[m * per_m : (m + 1) * per_m] = nan_mask
        # Plant a known spike at writer 7, step 513
        vals[7 * n_steps + 513] = 9999.5 + m
        is_nan[7 * n_steps + 513] = False
        values[m * per_m : (m + 1) * per_m] = vals

    # Separate nullable value column (NULL where is_nan=True) per spec NaN rule
    val_arrow = pa.array(values, type=pa.float64(), mask=is_nan)

    table = pa.table(
        {
            "metric": pa.array(metric),
            "writer": pa.array(writer),
            "step": pa.array(step),
            "time_ms": pa.array(time_ms),
            "seq": pa.array(seq),
            "value": val_arrow,
            "is_nan": pa.array(is_nan),
        }
    )

    # Also build an f32-only realistic table (Group A/C/D style lossless f32)
    f32_vals = values[: 250 * per_m].astype(np.float32)
    f32_table = pa.table(
        {
            "metric": pa.array(metric[: 250 * per_m]),
            "writer": pa.array(writer[: 250 * per_m]),
            "step": pa.array(step[: 250 * per_m]),
            "time_ms": pa.array(time_ms[: 250 * per_m]),
            "seq": pa.array(seq[: 250 * per_m]),
            "value": pa.array(f32_vals, type=pa.float32()),
            "is_nan": pa.array(is_nan[: 250 * per_m]),
        }
    )

    return table, f32_table


def time_fn(fn, warmup=1, runs=7):
    res = None
    for _ in range(warmup):
        res = fn()
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        res = fn()
        times.append((time.perf_counter() - t0) * 1000.0)
    return {
        "p50_ms": round(statistics.median(times), 3),
        "min_ms": round(min(times), 3),
        "max_ms": round(max(times), 3),
        "samples_ms": [round(x, 3) for x in times],
    }, res


def dir_size(p: Path) -> int:
    if p.is_file():
        return p.stat().st_size
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())


def bench_distribution_breakdown(table: pa.Table, tmp: Path):
    """Measure pure float+column compression by distribution type (A: noisy f32, B: true f64, C: decimal hw, D: NaN+spikes)."""
    per_m = 64 * 1000
    groups = {
        "A_noisy_f32_as_f64": table.slice(0, 50 * per_m),
        "B_true_f64_high_entropy": table.slice(250 * per_m, 50 * per_m),
        "C_decimal_hardware": table.slice(350 * per_m, 50 * per_m),
        "D_noisy_nan_spikes": table.slice(450 * per_m, 50 * per_m),
    }
    # Add pure f32 version of Group A
    ga = groups["A_noisy_f32_as_f64"]
    groups["A_noisy_f32_native"] = ga.set_column(
        ga.schema.get_field_index("value"),
        "value",
        pc.cast(ga["value"], pa.float32()),
    )

    out = {}
    for gname, gtbl in groups.items():
        n = gtbl.num_rows
        res = {}
        # 1. Parquet PLAIN + Zstd(1)
        p1 = tmp / f"{gname}_plain.parquet"
        pq.write_table(gtbl, p1, compression="zstd", compression_level=1, use_dictionary=False, row_group_size=64_000)
        res["parquet_plain_zstd1_bpv"] = round(p1.stat().st_size / n, 3)

        # 2. Parquet BYTE_STREAM_SPLIT + DELTA_BINARY_PACKED + Zstd(1)
        p2 = tmp / f"{gname}_bss.parquet"
        pq.write_table(
            gtbl,
            p2,
            compression="zstd",
            compression_level=1,
            use_dictionary=False,
            use_byte_stream_split=["value"],
            column_encoding={"metric": "DELTA_BINARY_PACKED", "writer": "DELTA_BINARY_PACKED", "step": "DELTA_BINARY_PACKED", "time_ms": "DELTA_BINARY_PACKED", "seq": "DELTA_BINARY_PACKED"},
            row_group_size=64_000,
            write_page_index=True,
        )
        res["parquet_bss_delta_zstd1_bpv"] = round(p2.stat().st_size / n, 3)

        # 3. Parquet BSS + Zstd(3)
        p3 = tmp / f"{gname}_bss3.parquet"
        pq.write_table(
            gtbl,
            p3,
            compression="zstd",
            compression_level=3,
            use_dictionary=False,
            use_byte_stream_split=["value"],
            column_encoding={"metric": "DELTA_BINARY_PACKED", "writer": "DELTA_BINARY_PACKED", "step": "DELTA_BINARY_PACKED", "time_ms": "DELTA_BINARY_PACKED", "seq": "DELTA_BINARY_PACKED"},
            row_group_size=64_000,
            write_page_index=True,
        )
        res["parquet_bss_delta_zstd3_bpv"] = round(p3.stat().st_size / n, 3)

        # 4. Vortex default & compact (ALP / ALP-RD / FastLanes / Zstd)
        pv = tmp / f"{gname}.vortex"
        vio.write(vortex.array(gtbl), str(pv))
        res["vortex_default_bpv"] = round(pv.stat().st_size / n, 3)

        pvc = tmp / f"{gname}_compact.vortex"
        vio.VortexWriteOptions.compact().write(vortex.array(gtbl), str(pvc))
        res["vortex_compact_bpv"] = round(pvc.stat().st_size / n, 3)

        # 5. Lance v2
        pl = tmp / f"{gname}.lance"
        lance.write_dataset(gtbl, str(pl))
        res["lance_bpv"] = round(dir_size(pl) / n, 3)

        # Value-column-only comparison (excluding step/time_ms/seq overhead)
        val_only = pa.table({"value": gtbl["value"]})
        pv_val = tmp / f"{gname}_val.vortex"
        vio.write(vortex.array(val_only), str(pv_val))
        p_val_plain = tmp / f"{gname}_val_plain.parquet"
        pq.write_table(val_only, p_val_plain, compression="zstd", compression_level=1, use_dictionary=False, row_group_size=64_000)
        p_val_bss = tmp / f"{gname}_val_bss.parquet"
        pq.write_table(val_only, p_val_bss, compression="zstd", compression_level=1, use_dictionary=False, use_byte_stream_split=["value"], row_group_size=64_000)
        res["value_only_bpv"] = {
            "parquet_plain_zstd1": round(p_val_plain.stat().st_size / n, 3),
            "parquet_bss_zstd1": round(p_val_bss.stat().st_size / n, 3),
            "vortex_alp": round(pv_val.stat().st_size / n, 3),
        }

        out[gname] = res
        for f in [p1, p2, p3, pv, pvc, pv_val, p_val_plain, p_val_bss]:
            f.unlink(missing_ok=True)
        shutil.rmtree(pl, ignore_errors=True)
    return out


def main():
    tmp = Path(tempfile.mkdtemp(prefix="trk_bench1_"))
    try:
        print("Generating 32M realistic ML telemetry rows (500 metrics x 64 writers x 1000 steps)...")
        t0 = time.perf_counter()
        table, f32_table = make_realistic_dataset()
        print(f"Generated in {time.perf_counter() - t0:.2f}s ({table.num_rows:,} rows)")

        results = {
            "dataset": {
                "rows": table.num_rows,
                "metrics": 500,
                "writers": 64,
                "steps": 1000,
                "columns": table.column_names,
                "distributions": "50% noisy f32-as-f64, 20% true f64, 20% decimal hardware, 10% noisy+0.1% NaN+spikes",
            },
            "formats": {},
            "distribution_breakdown": {},
            "queries": {},
            "correctness": {},
        }

        print("Running per-distribution float encoding breakdown...")
        results["distribution_breakdown"] = bench_distribution_breakdown(table, tmp)

        n = table.num_rows
        paths = {}

        # Write all full 32M-row files
        writers = [
            (
                "parquet_plain_zstd1",
                tmp / "full_plain_zstd1.parquet",
                lambda p: pq.write_table(table, p, compression="zstd", compression_level=1, use_dictionary=False, row_group_size=64_000),
            ),
            (
                "parquet_bss_delta_zstd1",
                tmp / "full_bss_zstd1.parquet",
                lambda p: pq.write_table(
                    table,
                    p,
                    compression="zstd",
                    compression_level=1,
                    use_dictionary=False,
                    use_byte_stream_split=["value"],
                    column_encoding={
                        "metric": "DELTA_BINARY_PACKED",
                        "writer": "DELTA_BINARY_PACKED",
                        "step": "DELTA_BINARY_PACKED",
                        "time_ms": "DELTA_BINARY_PACKED",
                        "seq": "DELTA_BINARY_PACKED",
                    },
                    row_group_size=64_000,
                    write_page_index=True,
                ),
            ),
            (
                "parquet_bss_delta_zstd3",
                tmp / "full_bss_zstd3.parquet",
                lambda p: pq.write_table(
                    table,
                    p,
                    compression="zstd",
                    compression_level=3,
                    use_dictionary=False,
                    use_byte_stream_split=["value"],
                    column_encoding={
                        "metric": "DELTA_BINARY_PACKED",
                        "writer": "DELTA_BINARY_PACKED",
                        "step": "DELTA_BINARY_PACKED",
                        "time_ms": "DELTA_BINARY_PACKED",
                        "seq": "DELTA_BINARY_PACKED",
                    },
                    row_group_size=64_000,
                    write_page_index=True,
                ),
            ),
            (
                "vortex_f64_default",
                tmp / "full_f64_default.vortex",
                lambda p: vio.write(vortex.array(table), str(p)),
            ),
            (
                "vortex_f64_compact",
                tmp / "full_f64_compact.vortex",
                lambda p: vio.VortexWriteOptions.compact().write(vortex.array(table), str(p)),
            ),
            (
                "lance_v2",
                tmp / "full.lance",
                lambda p: lance.write_dataset(table, str(p)),
            ),
            (
                "arrow_ipc_zstd1",
                tmp / "full_zstd1.arrow",
                lambda p: _write_ipc(table, p, "zstd"),
            ),
            (
                "arrow_ipc_lz4",
                tmp / "full_lz4.arrow",
                lambda p: _write_ipc(table, p, "lz4"),
            ),
        ]

        for name, path, fn in writers:
            print(f"Writing {name}...")
            t0 = time.perf_counter()
            fn(path)
            dt = time.perf_counter() - t0
            sz = dir_size(path)
            paths[name] = path
            results["formats"][name] = {
                "size_bytes": sz,
                "size_mb": round(sz / (1024 * 1024), 2),
                "bytes_per_value": round(sz / n, 3),
                "write_s": round(dt, 3),
                "write_m_vals_per_s": round((n / 1e6) / dt, 2),
            }
            print(f"  {name}: {sz / (1024*1024):.2f} MB ({sz/n:.3f} B/val) in {dt:.2f}s ({(n/1e6)/dt:.2f} M/s)")

        # Also measure 16M-row native f32 Parquet BSS vs Vortex
        nf32 = f32_table.num_rows
        pf32_pq = tmp / "f32_bss.parquet"
        t0 = time.perf_counter()
        pq.write_table(
            f32_table,
            pf32_pq,
            compression="zstd",
            compression_level=1,
            use_dictionary=False,
            use_byte_stream_split=["value"],
            column_encoding={"metric": "DELTA_BINARY_PACKED", "writer": "DELTA_BINARY_PACKED", "step": "DELTA_BINARY_PACKED", "time_ms": "DELTA_BINARY_PACKED", "seq": "DELTA_BINARY_PACKED"},
            row_group_size=64_000,
            write_page_index=True,
        )
        dt_pq = time.perf_counter() - t0
        pf32_vx = tmp / "f32.vortex"
        t0 = time.perf_counter()
        vio.write(vortex.array(f32_table), str(pf32_vx))
        dt_vx = time.perf_counter() - t0
        results["formats"]["parquet_bss_f32_native_16M"] = {
            "bytes_per_value": round(pf32_pq.stat().st_size / nf32, 3),
            "write_m_vals_per_s": round((nf32 / 1e6) / dt_pq, 2),
        }
        results["formats"]["vortex_f32_native_16M"] = {
            "bytes_per_value": round(pf32_vx.stat().st_size / nf32, 3),
            "write_m_vals_per_s": round((nf32 / 1e6) / dt_vx, 2),
        }

        del f32_table
        gc.collect()

        # Reference answers for metric 475 (in Group D: has NaNs + planted spike 9999.5 + 475 = 10474.5)
        ref_m475 = table.filter(pc.equal(table["metric"], 475))
        ref_max = pc.max(ref_m475["value"]).as_py()
        ref_nans = pc.sum(ref_m475["is_nan"]).as_py()
        ref_rows = ref_m475.num_rows
        assert abs(ref_max - 10474.5) < 1e-6, f"unexpected ref_max={ref_max}"
        results["correctness"]["reference_m475"] = {"rows": ref_rows, "max": ref_max, "nan_count": ref_nans}

        # Setup query engines (8 threads)
        ddb = duckdb.connect()
        ddb.execute("SET threads=8; INSTALL vortex; LOAD vortex;")

        df_cfg = SessionConfig().with_target_partitions(8).set("datafusion.execution.parquet.pushdown_filters", "true").set("datafusion.execution.parquet.enable_page_index", "true")
        df_ctx = SessionContext(df_cfg)
        df_ctx.register_parquet("pq_plain", str(paths["parquet_plain_zstd1"]))
        df_ctx.register_parquet("pq_bss", str(paths["parquet_bss_delta_zstd1"]))

        lance_ds = lance.dataset(str(paths["lance_v2"]))
        vx_file = vortex.open(str(paths["vortex_f64_default"]))
        vx_compact_file = vortex.open(str(paths["vortex_f64_compact"]))

        # --- Query 1: Selective 1-metric zoom (metric = 475, all 64 writers, 64k rows out of 32M = 0.2%) ---
        print("Running Query 1: Selective 1-metric zoom (0.2% selectivity)...")
        q1 = {}

        def _check_agg(rows, mx, nans, label):
            assert rows == ref_rows and abs(mx - ref_max) < 1e-6 and nans == ref_nans, (
                f"{label} mismatch: got ({rows}, {mx}, {nans}) expected ({ref_rows}, {ref_max}, {ref_nans})"
            )

        # PyArrow Parquet (BSS) with row-group filter
        q1["pyarrow_parquet_bss"], res = time_fn(
            lambda: pq.read_table(paths["parquet_bss_delta_zstd1"], columns=["writer", "step", "value", "is_nan"], filters=[("metric", "=", 475)])
        )
        _check_agg(res.num_rows, pc.max(res["value"]).as_py(), pc.sum(res["is_nan"]).as_py(), "pyarrow_parquet_bss")

        # Vortex scan with filter + projection
        lit_475 = ve.literal(vortex.int_(32), 475)
        q1["vortex_default_native_scan"], res = time_fn(
            lambda: vx_file.scan(projection=["writer", "step", "value", "is_nan"], expr=ve.column("metric") == lit_475).read_all().to_arrow_table()
        )
        _check_agg(res.num_rows, pc.max(res["value"]).as_py(), pc.sum(res["is_nan"]).as_py(), "vortex_default_native_scan")
        q1["vortex_compact_native_scan"], res = time_fn(
            lambda: vx_compact_file.scan(projection=["writer", "step", "value", "is_nan"], expr=ve.column("metric") == lit_475).read_all().to_arrow_table()
        )
        _check_agg(res.num_rows, pc.max(res["value"]).as_py(), pc.sum(res["is_nan"]).as_py(), "vortex_compact_native_scan")

        # Lance scan with filter + projection
        q1["lance_v2_scan"], res = time_fn(
            lambda: lance_ds.to_table(columns=["writer", "step", "value", "is_nan"], filter="metric = 475")
        )
        _check_agg(res.num_rows, pc.max(res["value"]).as_py(), pc.sum(res["is_nan"]).as_py(), "lance_v2_scan")

        # DuckDB on Parquet BSS
        sql_ddb_q1 = """
            SELECT writer, MIN(value) FILTER (WHERE NOT is_nan) AS lo,
                   MAX(value) FILTER (WHERE NOT is_nan) AS hi,
                   COUNT(*) AS n, SUM(CAST(is_nan AS BIGINT)) AS nans
            FROM {src} WHERE metric = 475 GROUP BY writer ORDER BY writer
        """
        q1["duckdb_parquet_bss"], res = time_fn(
            lambda: ddb.sql(sql_ddb_q1.format(src=f"read_parquet('{paths['parquet_bss_delta_zstd1']}')")).to_arrow_table()
        )
        _check_agg(pc.sum(res["n"]).as_py(), pc.max(res["hi"]).as_py(), pc.sum(res["nans"]).as_py(), "duckdb_parquet_bss")

        # DuckDB on Parquet PLAIN
        q1["duckdb_parquet_plain"], res = time_fn(
            lambda: ddb.sql(sql_ddb_q1.format(src=f"read_parquet('{paths['parquet_plain_zstd1']}')")).to_arrow_table()
        )
        _check_agg(pc.sum(res["n"]).as_py(), pc.max(res["hi"]).as_py(), pc.sum(res["nans"]).as_py(), "duckdb_parquet_plain")

        # DuckDB on Vortex!
        q1["duckdb_vortex_default"], res = time_fn(
            lambda: ddb.sql(sql_ddb_q1.format(src=f"read_vortex('{paths['vortex_f64_default']}')")).to_arrow_table()
        )
        _check_agg(pc.sum(res["n"]).as_py(), pc.max(res["hi"]).as_py(), pc.sum(res["nans"]).as_py(), "duckdb_vortex_default")
        q1["duckdb_vortex_compact"], res = time_fn(
            lambda: ddb.sql(sql_ddb_q1.format(src=f"read_vortex('{paths['vortex_f64_compact']}')")).to_arrow_table()
        )
        _check_agg(pc.sum(res["n"]).as_py(), pc.max(res["hi"]).as_py(), pc.sum(res["nans"]).as_py(), "duckdb_vortex_compact")

        # DataFusion on Parquet BSS (persistent SessionContext + pushdown + page index)
        sql_df_q1 = """
            SELECT writer,
                   MIN(CASE WHEN NOT is_nan THEN value END) AS lo,
                   MAX(CASE WHEN NOT is_nan THEN value END) AS hi,
                   COUNT(*) AS n,
                   SUM(CAST(is_nan AS BIGINT)) AS nans
            FROM pq_bss WHERE metric = 475 GROUP BY writer ORDER BY writer
        """
        q1["datafusion_parquet_bss"], res = time_fn(lambda: pa.Table.from_batches(df_ctx.sql(sql_df_q1).collect()))
        _check_agg(pc.sum(res["n"]).as_py(), pc.max(res["hi"]).as_py(), pc.sum(res["nans"]).as_py(), "datafusion_parquet_bss")

        results["queries"]["Q1_selective_1_metric_of_500"] = q1

        # --- Query 2: 50-metric dashboard slice (50 of 500 = 10% = 3.2M rows) ---
        print("Running Query 2: 50-metric slice (10% = 3.2M rows)...")
        q2 = {}
        q2["pyarrow_parquet_bss"], _ = time_fn(
            lambda: pq.read_table(paths["parquet_bss_delta_zstd1"], columns=["metric", "writer", "step", "value", "is_nan"], filters=[("metric", ">=", 450), ("metric", "<", 500)])
        )
        lit_450 = ve.literal(vortex.int_(32), 450)
        lit_500 = ve.literal(vortex.int_(32), 500)
        q2["vortex_default_native_scan"], _ = time_fn(
            lambda: vx_file.scan(projection=["metric", "writer", "step", "value", "is_nan"], expr=(ve.column("metric") >= lit_450) & (ve.column("metric") < lit_500)).read_all().to_arrow_table()
        )
        q2["vortex_compact_native_scan"], _ = time_fn(
            lambda: vx_compact_file.scan(projection=["metric", "writer", "step", "value", "is_nan"], expr=(ve.column("metric") >= lit_450) & (ve.column("metric") < lit_500)).read_all().to_arrow_table()
        )
        q2["lance_v2_scan"], _ = time_fn(
            lambda: lance_ds.to_table(columns=["metric", "writer", "step", "value", "is_nan"], filter="metric >= 450 AND metric < 500")
        )
        sql_ddb_q2 = """
            SELECT metric, writer, MIN(value) FILTER (WHERE NOT is_nan) AS lo, MAX(value) FILTER (WHERE NOT is_nan) AS hi,
                   COUNT(*) AS n, SUM(CAST(is_nan AS BIGINT)) AS nans
            FROM {src} WHERE metric >= 450 AND metric < 500 GROUP BY metric, writer
        """
        q2["duckdb_parquet_bss_agg"], _ = time_fn(
            lambda: ddb.sql(sql_ddb_q2.format(src=f"read_parquet('{paths['parquet_bss_delta_zstd1']}')")).to_arrow_table()
        )
        q2["duckdb_vortex_default_agg"], _ = time_fn(
            lambda: ddb.sql(sql_ddb_q2.format(src=f"read_vortex('{paths['vortex_f64_default']}')")).to_arrow_table()
        )
        q2["duckdb_vortex_compact_agg"], _ = time_fn(
            lambda: ddb.sql(sql_ddb_q2.format(src=f"read_vortex('{paths['vortex_f64_compact']}')")).to_arrow_table()
        )
        sql_df_q2 = """
            SELECT metric, writer, MIN(CASE WHEN NOT is_nan THEN value END) AS lo, MAX(CASE WHEN NOT is_nan THEN value END) AS hi,
                   COUNT(*) AS n, SUM(CAST(is_nan AS BIGINT)) AS nans
            FROM pq_bss WHERE metric >= 450 AND metric < 500 GROUP BY metric, writer
        """
        q2["datafusion_parquet_bss_agg"], _ = time_fn(lambda: pa.Table.from_batches(df_ctx.sql(sql_df_q2).collect()))
        results["queries"]["Q2_50_metrics_of_500"] = q2

        # --- Query 3: Random Point Lookups (100 scattered row indices across 32M rows) ---
        print("Running Query 3: 100 random point lookups across 32M rows...")
        rng = np.random.default_rng(123)
        take_idx = np.sort(rng.choice(n, size=100, replace=False)).tolist()
        q3 = {}
        idx_vx = vortex.array(pa.array(take_idx, type=pa.uint64()))
        q3["vortex_default_random_take_100"], res_vx = time_fn(
            lambda: vx_file.scan(projection=["metric", "writer", "step", "value"], indices=idx_vx).read_all().to_arrow_table()
        )
        q3["vortex_compact_random_take_100"], _ = time_fn(
            lambda: vx_compact_file.scan(projection=["metric", "writer", "step", "value"], indices=idx_vx).read_all().to_arrow_table()
        )
        q3["lance_random_take_100"], res_la = time_fn(
            lambda: lance_ds.take(take_idx, columns=["metric", "writer", "step", "value"])
        )
        # Parquet random access: read only the row groups containing the 100 indices
        pf_pq = pq.ParquetFile(paths["parquet_bss_delta_zstd1"])
        rg_size = 64_000
        def _pq_random_take():
            by_rg = {}
            for idx in take_idx:
                by_rg.setdefault(idx // rg_size, []).append(idx % rg_size)
            batches = []
            for rg, offsets in by_rg.items():
                t = pf_pq.read_row_group(rg, columns=["metric", "writer", "step", "value"])
                batches.append(t.take(offsets))
            return pa.concat_tables(batches)
        q3["parquet_bss_random_take_100"], res_pq = time_fn(_pq_random_take)
        assert res_vx.num_rows == 100 and res_la.num_rows == 100 and res_pq.num_rows == 100
        assert res_vx["step"].to_pylist() == res_la["step"].to_pylist() == res_pq["step"].to_pylist()
        results["queries"]["Q3_random_take_100_of_32M"] = q3

        # --- Query 4: Full 32M-row value+step scan ---
        print("Running Query 4: Full 32M-row 3-column scan...")
        q4 = {}
        q4["parquet_plain_zstd1"], _ = time_fn(lambda: pq.read_table(paths["parquet_plain_zstd1"], columns=["metric", "step", "value"]), warmup=1, runs=5)
        q4["parquet_bss_zstd1"], _ = time_fn(lambda: pq.read_table(paths["parquet_bss_delta_zstd1"], columns=["metric", "step", "value"]), warmup=1, runs=5)
        q4["vortex_f64_default"], _ = time_fn(lambda: vx_file.scan(projection=["metric", "step", "value"]).read_all().to_arrow_table(), warmup=1, runs=5)
        q4["vortex_f64_compact"], _ = time_fn(lambda: vx_compact_file.scan(projection=["metric", "step", "value"]).read_all().to_arrow_table(), warmup=1, runs=5)
        q4["lance_v2"], _ = time_fn(lambda: lance_ds.to_table(columns=["metric", "step", "value"]), warmup=1, runs=5)
        q4["arrow_ipc_lz4"], _ = time_fn(lambda: _read_ipc(paths["arrow_ipc_lz4"]), warmup=1, runs=5)
        q4["arrow_ipc_zstd1"], _ = time_fn(lambda: _read_ipc(paths["arrow_ipc_zstd1"]), warmup=1, runs=5)
        results["queries"]["Q4_full_scan_32M"] = q4

        OUT_PATH.write_text(json.dumps(results, indent=2))
        print(f"\nSaved results to {OUT_PATH}")
        print(json.dumps(results, indent=2))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def _write_ipc(table: pa.Table, path: Path, codec: str):
    opts = ipc.IpcWriteOptions(compression=pa.Codec(codec))
    with pa.OSFile(str(path), "wb") as sink:
        with ipc.new_file(sink, table.schema, options=opts) as w:
            w.write_table(table)


def _read_ipc(path: Path):
    with pa.memory_map(str(path), "r") as src:
        return ipc.open_file(src).read_all()


if __name__ == "__main__":
    main()
