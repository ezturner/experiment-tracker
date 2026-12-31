#!/usr/bin/env python3
"""
Benchmark 3: Honest Query Engine & Concurrency Showdown (1 vs 8 Concurrent Readers)
Compares DuckDB 2.0.1 (Parquet, Vortex, Native), DataFusion 56.0.0 (persistent context + pushdown),
ClickHouse chDB 4.6.0 (Parquet, MergeTree), SQLite WAL, and In-Memory Columnar Cache across:
  T1: Correction-safe sequence deduplication + value predicate + NaN safety
  T2: 13.52M-event GPU profiler trace flame graph & slow-GPU diff (704 GPUs x 19,200 events)
  T3: 127,114-run project summary table filter+sort (Marin project scale)
"""
import concurrent.futures
import json
import shutil
import sqlite3
import statistics
import tempfile
import time
from pathlib import Path

import chdb
import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import vortex
import vortex.io as vio
from datafusion import SessionConfig, SessionContext

OUT_PATH = Path(__file__).parent / "results" / "bench3_engines_concurrency.json"
OUT_PATH.parent.mkdir(parents=True, exist_ok=True)


def run_concurrent(fn, concurrency: int, iters_per_worker: int):
    """Run fn concurrently across `concurrency` threads, returning p50, p95, throughput (qps)."""
    # Warmup
    fn()

    def worker():
        lats = []
        for _ in range(iters_per_worker):
            t0 = time.perf_counter()
            fn()
            lats.append((time.perf_counter() - t0) * 1000.0)
        return lats

    t_wall0 = time.perf_counter()
    if concurrency == 1:
        all_lats = worker()
    else:
        all_lats = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as ex:
            futs = [ex.submit(worker) for _ in range(concurrency)]
            for f in futs:
                all_lats.extend(f.result())
    wall_s = time.perf_counter() - t_wall0
    all_lats.sort()
    p50 = statistics.median(all_lats)
    p95 = all_lats[min(len(all_lats) - 1, int(0.95 * len(all_lats)))]
    return {
        "p50_ms": round(p50, 3),
        "p95_ms": round(p95, 3),
        "qps": round(len(all_lats) / wall_s, 2),
        "n": len(all_lats),
    }


def bench_t1_dedup_corrections(tmp: Path):
    """T1: 8M rows (100 metrics x 64 writers x 1250 steps) with planted late corrections & NaNs."""
    print("T1: Building 8M-row metric fixture with corrections & NaNs...")
    rng = np.random.default_rng(7)
    n_m, n_w, n_s = 100, 64, 1250
    n = n_m * n_w * n_s
    metric = np.repeat(np.arange(n_m, dtype=np.int32), n_w * n_s)
    writer = np.tile(np.repeat(np.arange(n_w, dtype=np.int32), n_s), n_m)
    step = np.tile(np.arange(n_s, dtype=np.int64), n_m * n_w)
    seq = np.ones(n, dtype=np.int64)
    val = (1.5 + rng.normal(0.0, 0.2, size=n)).astype(np.float32).astype(np.float64)
    is_nan = rng.random(n) < 0.001

    # Plant 1 genuine spike on metric 42, writer 5, step 600 (seq=1, val=99.0)
    idx_real = 42 * (n_w * n_s) + 5 * n_s + 600
    val[idx_real] = 99.0
    is_nan[idx_real] = False

    # Plant 1 bogus spike on metric 42, writer 3, step 500 (seq=1, val=88.0) -> corrected to seq=2, val=1.0!
    idx_bad = 42 * (n_w * n_s) + 3 * n_s + 500
    val[idx_bad] = 88.0
    is_nan[idx_bad] = False

    # Append correction row for (42, 3, 500) with seq=2, val=1.0
    metric = np.append(metric, np.int32(42))
    writer = np.append(writer, np.int32(3))
    step = np.append(step, np.int64(500))
    seq = np.append(seq, np.int64(2))
    val = np.append(val, np.float64(1.0))
    is_nan = np.append(is_nan, False)

    # Sort metric-first
    order = np.lexsort((seq, step, writer, metric))
    tbl = pa.table(
        {
            "metric": pa.array(metric[order]),
            "writer": pa.array(writer[order]),
            "step": pa.array(step[order]),
            "seq": pa.array(seq[order]),
            "value": pa.array(val[order], type=pa.float64(), mask=is_nan[order]),
            "is_nan": pa.array(is_nan[order]),
        }
    )

    p_pq = tmp / "t1.parquet"
    pq.write_table(
        tbl,
        p_pq,
        compression="zstd",
        compression_level=1,
        use_dictionary=False,
        use_byte_stream_split=["value"],
        column_encoding={"metric": "DELTA_BINARY_PACKED", "writer": "DELTA_BINARY_PACKED", "step": "DELTA_BINARY_PACKED", "seq": "DELTA_BINARY_PACKED"},
        row_group_size=80_000,
        write_page_index=True,
    )
    p_vx = tmp / "t1.vortex"
    vio.VortexWriteOptions.compact().write(vortex.array(tbl), str(p_vx))

    # DuckDB setup (shared file DB opened read-only for concurrent cursors)
    p_ddb = tmp / "t1.duckdb"
    c = duckdb.connect(str(p_ddb))
    c.execute(f"CREATE TABLE m AS SELECT * FROM read_parquet('{p_pq}')")
    c.close()
    ddb_ro = duckdb.connect(str(p_ddb), read_only=True)
    ddb_ro.execute("SET threads=8; INSTALL vortex; LOAD vortex;")

    # DataFusion persistent context
    df_cfg = SessionConfig().with_target_partitions(8).set("datafusion.execution.parquet.pushdown_filters", "true").set("datafusion.execution.parquet.enable_page_index", "true")
    df_ctx = SessionContext(df_cfg)
    df_ctx.register_parquet("m", str(p_pq))

    sql_dedup = """
        WITH winning AS (
            SELECT writer, step,
                   arg_max(value, seq) AS value,
                   arg_max(is_nan, seq) AS is_nan
            FROM {src}
            WHERE metric = 42
            GROUP BY writer, step
        )
        SELECT writer, step, value FROM winning
        WHERE NOT is_nan AND value > 50.0
        ORDER BY writer, step
    """
    sql_df = """
        WITH ranked AS (
            SELECT writer, step, value, is_nan,
                   ROW_NUMBER() OVER (PARTITION BY writer, step ORDER BY seq DESC) AS rn
            FROM m
            WHERE metric = 42
        )
        SELECT writer, step, value FROM ranked
        WHERE rn = 1 AND NOT is_nan AND value > 50.0
        ORDER BY writer, step
    """

    def check_res(tbl_res, label):
        assert tbl_res.num_rows == 1, f"{label} expected 1 row, got {tbl_res.num_rows}: {tbl_res.to_pydict()}"
        assert tbl_res["writer"][0].as_py() == 5 and tbl_res["step"][0].as_py() == 600, f"{label} wrong hit: {tbl_res.to_pydict()}"

    check_res(ddb_ro.cursor().sql(sql_dedup.format(src=f"read_parquet('{p_pq}')")).to_arrow_table(), "ddb_pq")
    check_res(ddb_ro.cursor().sql(sql_dedup.format(src=f"read_vortex('{p_vx}')")).to_arrow_table(), "ddb_vx")
    check_res(ddb_ro.cursor().sql(sql_dedup.format(src="m")).to_arrow_table(), "ddb_native")
    check_res(pa.Table.from_batches(df_ctx.sql(sql_df).collect()), "df_pq")

    out = {"correctness": "PASS (only genuine spike writer=5,step=600 returned; corrected writer=3,step=500 excluded)"}
    for conc in [1, 8]:
        iters = 7 if conc == 1 else 5
        out[f"c{conc}_duckdb_parquet"] = run_concurrent(
            lambda: ddb_ro.cursor().sql(sql_dedup.format(src=f"read_parquet('{p_pq}')")).to_arrow_table(), conc, iters
        )
        out[f"c{conc}_duckdb_vortex"] = run_concurrent(
            lambda: ddb_ro.cursor().sql(sql_dedup.format(src=f"read_vortex('{p_vx}')")).to_arrow_table(), conc, iters
        )
        out[f"c{conc}_duckdb_native"] = run_concurrent(
            lambda: ddb_ro.cursor().sql(sql_dedup.format(src="m")).to_arrow_table(), conc, iters
        )
        out[f"c{conc}_datafusion_parquet"] = run_concurrent(
            lambda: pa.Table.from_batches(df_ctx.sql(sql_df).collect()), conc, iters
        )
    ddb_ro.close()
    return out


def bench_t2_traces_13_5m(tmp: Path):
    """T2: 13.52M GPU trace events (704 GPUs x 19,200 events) - Flame graph & Slow-GPU Diff under c=1 and c=8."""
    print("T2: Building 13.52M GPU profiler trace events (704 GPUs x 19,200 events)...")
    rng = np.random.default_rng(99)
    n_gpus = 704
    ev_per_gpu = 19_200
    n = n_gpus * ev_per_gpu

    gpu = np.repeat(np.arange(n_gpus, dtype=np.int32), ev_per_gpu)
    # 512 realistic call paths (Zipf-like distribution)
    path_id = np.minimum(511, (rng.zipf(1.4, size=n) - 1)).astype(np.int32)
    start_ns = np.tile(np.cumsum(rng.integers(500, 5000, size=ev_per_gpu, dtype=np.int64)), n_gpus)
    self_ns = rng.integers(200, 4000, size=n, dtype=np.int64)
    # Make GPU 311 slow on path_id 7 (e.g., AllReduce stall)
    slow_mask = (gpu == 311) & (path_id == 7)
    self_ns[slow_mask] *= 8

    tbl = pa.table(
        {
            "gpu": pa.array(gpu),
            "path_id": pa.array(path_id),
            "start_ns": pa.array(start_ns),
            "self_ns": pa.array(self_ns),
        }
    )

    p_pq = tmp / "traces.parquet"
    pq.write_table(
        tbl,
        p_pq,
        compression="zstd",
        compression_level=1,
        use_dictionary=False,
        column_encoding={"gpu": "DELTA_BINARY_PACKED", "path_id": "DELTA_BINARY_PACKED", "start_ns": "DELTA_BINARY_PACKED", "self_ns": "DELTA_BINARY_PACKED"},
        row_group_size=131_072,
        write_page_index=True,
    )
    p_vx = tmp / "traces.vortex"
    vio.VortexWriteOptions.compact().write(vortex.array(tbl), str(p_vx))

    p_ddb = tmp / "traces.duckdb"
    c = duckdb.connect(str(p_ddb))
    c.execute(f"CREATE TABLE traces AS SELECT * FROM read_parquet('{p_pq}')")
    c.close()
    ddb_ro = duckdb.connect(str(p_ddb), read_only=True)
    ddb_ro.execute("SET threads=8; INSTALL vortex; LOAD vortex;")

    df_cfg = SessionConfig().with_target_partitions(8).set("datafusion.execution.parquet.pushdown_filters", "true").set("datafusion.execution.parquet.enable_page_index", "true")
    df_ctx = SessionContext(df_cfg)
    df_ctx.register_parquet("traces", str(p_pq))

    # chDB MergeTree
    ch_dir = tmp / "chdb_traces"
    ch_sess = chdb.session.Session(str(ch_dir))
    ch_sess.query("CREATE DATABASE IF NOT EXISTS trk")
    ch_sess.query(
        f"""
        CREATE TABLE trk.traces (gpu Int32, path_id Int32, start_ns Int64, self_ns Int64)
        ENGINE = MergeTree ORDER BY (gpu, path_id)
        AS SELECT gpu, path_id, start_ns, self_ns FROM file('{p_pq}', Parquet)
        """
    )
    ch_sess.query("OPTIMIZE TABLE trk.traces FINAL")

    sql_flame = "SELECT path_id, SUM(self_ns) AS total_ns, COUNT(*) AS calls FROM {src} GROUP BY path_id ORDER BY total_ns DESC LIMIT 50"
    sql_diff = """
        SELECT path_id,
               SUM(CASE WHEN gpu = 311 THEN self_ns ELSE 0 END) AS slow_ns,
               SUM(CASE WHEN gpu != 311 THEN self_ns ELSE 0 END) / 703.0 AS avg_other_ns
        FROM {src}
        GROUP BY path_id
        ORDER BY (slow_ns - avg_other_ns) DESC
        LIMIT 20
    """

    # Verify parity
    r1 = ddb_ro.cursor().sql(sql_flame.format(src="traces")).to_arrow_table()
    r2 = pa.Table.from_batches(df_ctx.sql(sql_flame.format(src="traces")).collect())
    assert r1["path_id"][0].as_py() == r2["path_id"][0].as_py()
    assert r1["total_ns"][0].as_py() == r2["total_ns"][0].as_py()

    d1 = ddb_ro.cursor().sql(sql_diff.format(src="traces")).to_arrow_table()
    assert d1["path_id"][0].as_py() == 7, f"expected slow path 7, got {d1['path_id'][0].as_py()}"

    out = {
        "sizes_mb": {
            "parquet_zstd1": round(p_pq.stat().st_size / (1024 * 1024), 2),
            "vortex": round(p_vx.stat().st_size / (1024 * 1024), 2),
            "duckdb_native": round(p_ddb.stat().st_size / (1024 * 1024), 2),
        },
        "flame_graph": {},
        "slow_gpu_diff": {},
    }

    for conc in [1, 8]:
        iters = 7 if conc == 1 else 5
        out["flame_graph"][f"c{conc}_duckdb_parquet"] = run_concurrent(
            lambda: ddb_ro.cursor().sql(sql_flame.format(src=f"read_parquet('{p_pq}')")).to_arrow_table(), conc, iters
        )
        out["flame_graph"][f"c{conc}_duckdb_vortex"] = run_concurrent(
            lambda: ddb_ro.cursor().sql(sql_flame.format(src=f"read_vortex('{p_vx}')")).to_arrow_table(), conc, iters
        )
        out["flame_graph"][f"c{conc}_duckdb_native"] = run_concurrent(
            lambda: ddb_ro.cursor().sql(sql_flame.format(src="traces")).to_arrow_table(), conc, iters
        )
        out["flame_graph"][f"c{conc}_datafusion_parquet"] = run_concurrent(
            lambda: pa.Table.from_batches(df_ctx.sql(sql_flame.format(src="traces")).collect()), conc, iters
        )
        if conc == 1:
            # chDB embedded session is single-connection; test c=1 cleanly
            out["flame_graph"]["c1_chdb_mergetree"] = run_concurrent(
                lambda: ch_sess.query(sql_flame.format(src="trk.traces"), "Arrow"), 1, iters
            )
            out["flame_graph"]["c1_chdb_parquet"] = run_concurrent(
                lambda: ch_sess.query(sql_flame.format(src=f"file('{p_pq}', Parquet)"), "Arrow"), 1, iters
            )

        out["slow_gpu_diff"][f"c{conc}_duckdb_parquet"] = run_concurrent(
            lambda: ddb_ro.cursor().sql(sql_diff.format(src=f"read_parquet('{p_pq}')")).to_arrow_table(), conc, iters
        )
        out["slow_gpu_diff"][f"c{conc}_duckdb_vortex"] = run_concurrent(
            lambda: ddb_ro.cursor().sql(sql_diff.format(src=f"read_vortex('{p_vx}')")).to_arrow_table(), conc, iters
        )
        out["slow_gpu_diff"][f"c{conc}_duckdb_native"] = run_concurrent(
            lambda: ddb_ro.cursor().sql(sql_diff.format(src="traces")).to_arrow_table(), conc, iters
        )
        out["slow_gpu_diff"][f"c{conc}_datafusion_parquet"] = run_concurrent(
            lambda: pa.Table.from_batches(df_ctx.sql(sql_diff.format(src="traces")).collect()), conc, iters
        )
        if conc == 1:
            out["slow_gpu_diff"]["c1_chdb_mergetree"] = run_concurrent(
                lambda: ch_sess.query(sql_diff.format(src="trk.traces"), "Arrow"), 1, iters
            )

    ddb_ro.close()
    ch_sess.close()
    return out


def bench_t3_runs_table_127k(tmp: Path):
    """T3: Marin's 127,114-run project summary table: filter on lr & loss, sort by eval_mmlu DESC LIMIT 50."""
    print("T3: Building 127,114-run project summary table...")
    rng = np.random.default_rng(127)
    n_runs = 127_114
    run_id = np.arange(n_runs, dtype=np.int64)
    lr = rng.choice([1e-5, 3e-5, 1e-4, 3e-4, 1e-3, 3e-3], size=n_runs).astype(np.float64)
    loss = (1.5 + rng.exponential(0.8, size=n_runs)).astype(np.float64)
    eval_mmlu = (0.35 + rng.beta(2.0, 5.0, size=n_runs) * 0.55).astype(np.float64)
    grad_norm = rng.lognormal(0.0, 0.5, size=n_runs).astype(np.float64)
    steps = rng.integers(100, 393_000, size=n_runs, dtype=np.int64)

    # Extra 30 hot summary columns to simulate realistic table width
    cols = {"run_id": pa.array(run_id), "lr": pa.array(lr), "loss": pa.array(loss), "eval_mmlu": pa.array(eval_mmlu), "grad_norm": pa.array(grad_norm), "steps": pa.array(steps)}
    for k in range(30):
        cols[f"m_{k}"] = pa.array(rng.normal(0.0, 1.0, size=n_runs).astype(np.float32))
    tbl = pa.table(cols)

    p_pq = tmp / "runs.parquet"
    pq.write_table(tbl, p_pq, compression="zstd", compression_level=1)

    # SQLite WAL (typed summary table + covering index)
    p_sq = tmp / "runs.sqlite"
    sq = sqlite3.connect(str(p_sq))
    sq.execute("PRAGMA journal_mode=WAL")
    sq.execute("CREATE TABLE runs (run_id INTEGER PRIMARY KEY, lr REAL, loss REAL, eval_mmlu REAL, grad_norm REAL, steps INTEGER)")
    sq.executemany(
        "INSERT INTO runs VALUES (?,?,?,?,?,?)",
        zip(run_id.tolist(), lr.tolist(), loss.tolist(), eval_mmlu.tolist(), grad_norm.tolist(), steps.tolist()),
    )
    sq.execute("CREATE INDEX idx_runs_filter ON runs(lr, loss, eval_mmlu DESC)")
    sq.commit()

    # DuckDB
    ddb = duckdb.connect()
    ddb.execute("SET threads=8")
    ddb.execute(f"CREATE TABLE runs AS SELECT * FROM read_parquet('{p_pq}')")

    # DataFusion
    df_ctx = SessionContext(SessionConfig().with_target_partitions(8))
    df_ctx.register_parquet("runs", str(p_pq))

    sql = "SELECT run_id, lr, loss, eval_mmlu FROM runs WHERE lr <= 0.0003 AND loss < 2.2 ORDER BY eval_mmlu DESC LIMIT 50"

    # In-memory columnar cache (NumPy/Arrow equivalent of Rust typed Vec<f64> cache)
    def mem_columnar_query():
        mask = (lr <= 0.0003) & (loss < 2.2)
        idx = np.flatnonzero(mask)
        scores = eval_mmlu[idx]
        if len(idx) > 50:
            top = np.argpartition(scores, -50)[-50:]
            top = top[np.argsort(scores[top])[::-1]]
            res_idx = idx[top]
        else:
            res_idx = idx[np.argsort(scores)[::-1]]
        return run_id[res_idx]

    ref_ids = mem_columnar_query().tolist()
    sq_ids = [r[0] for r in sq.execute(sql).fetchall()]
    ddb_ids = ddb.sql(sql).to_arrow_table()["run_id"].to_pylist()
    df_ids = pa.Table.from_batches(df_ctx.sql(sql).collect())["run_id"].to_pylist()
    assert ref_ids == sq_ids == ddb_ids == df_ids, "runs table top-50 mismatch!"

    out = {
        "correctness": "PASS (exact top-50 parity across all 4 engines)",
        "c1_sqlite_indexed": run_concurrent(lambda: sq.execute(sql).fetchall(), 1, 20),
        "c1_duckdb_native": run_concurrent(lambda: ddb.sql(sql).to_arrow_table(), 1, 20),
        "c1_duckdb_parquet": run_concurrent(lambda: ddb.sql(sql.replace("FROM runs", f"FROM read_parquet('{p_pq}')")).to_arrow_table(), 1, 20),
        "c1_datafusion_parquet": run_concurrent(lambda: pa.Table.from_batches(df_ctx.sql(sql).collect()), 1, 20),
        "c1_in_memory_columnar_cache": run_concurrent(mem_columnar_query, 1, 50),
    }
    sq.close()
    ddb.close()
    return out


def main():
    tmp = Path(tempfile.mkdtemp(prefix="trk_bench3_"))
    try:
        results = {
            "T1_dedup_corrections_8M": bench_t1_dedup_corrections(tmp),
            "T2_gpu_traces_13_5M": bench_t2_traces_13_5m(tmp),
            "T3_runs_table_127k": bench_t3_runs_table_127k(tmp),
        }
        OUT_PATH.write_text(json.dumps(results, indent=2))
        print(f"\nSaved results to {OUT_PATH}")
        print(json.dumps(results, indent=2))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
