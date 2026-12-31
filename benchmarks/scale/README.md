# Scale benchmark: which database, and can a browser keep up?

Run 2026-12-30 on a Ryzen 9 9950X3D and RTX 5070 Ti, btrfs on NVMe. The machine was busy with other work (load average 9 to 27), so treat small differences as noise.

**Data:** 64 writers × 50 metrics × 10,000 steps = 32 million values, arriving in step order from 8 threads. One value is a planted spike.
**One chart:** one metric, all 64 writers, 1,000 buckets with minimum and maximum. Chart answers were compared with the true values for every store, and matched exactly.

## Storing metric history

| Store | Layout | Load, million values/s | Bytes per value | One chart, ms | 50 charts, ms | Find the spike, ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Plain files | Chunks | 24.0 | 4.3 | 0.1 | 1 | under 1 |
| RocksDB 10.4 | Chunks | 27.7 | 4.3 | 0.4 | 2 | 9 |
| Postgres 17.12 | Chunks | 15.7 | 5.1 | 1.2 | 13 | 10 |
| CockroachDB 26.4.3 | Chunks | 9.7 | not measured | 3.2 | 37 | 58 |
| ClickHouse 26.12 | Row per value | 1.6 | 3.5 | 8.6 | 140 | 5 |
| ClickHouse 26.12 | Plus rollup rows | 0.17 | +0.7 | 3.8 | 38 | 1 |
| Postgres 17.12 | Row per value | 1.7 | 88.9 | 116 | 1,184 | 274 |
| Postgres 17.12 | Plus rollup rows | 0.75 | +8.9 | 15 | 158 | 262 |

- **Chunks** hold 1,000 steps of one series, compressed, with minimum and maximum precomputed for every 10 steps. Every chunk store also writes a crash-safe log first.
- **Rollup rows** are the same precomputed values stored as ordinary rows. Their load speed is in rollup rows per second.

CockroachDB refused bulk copy from this driver, so rows were compared separately, using batched inserts and 3.2 million values for both:

| Store | Load, million values/s | One chart, ms | 50 charts, ms | One chart from rollups, ms | 50 from rollups, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Postgres | 0.51 | 138 | 1,281 | 20 | 197 |
| CockroachDB | 0.39 | 142 | 1,568 | 30 | 451 |

**More metrics:** plain files with 1,000 metrics (640 million values, 2.6 GB) took 0.2 ms per chart and 2 ms for 50. Over HTTP a chart took 0.2 to 0.4 ms from memory and 1.3 to 2.4 ms from disk.

## Reading while writing

`src/live.rs`: 64 writers × 1,000 metrics, starting from 3,000 finished steps. Each batch of 10 steps is synced to disk before it counts, and finished steps are packed into chunks in the background. Meanwhile a reader requests 50 charts over and over. It checks that acknowledged values are present and correct, and every check passed.

| | Plain files, 3 runs | RocksDB, 2 runs |
| --- | ---: | ---: |
| 50 charts with no writes, median | 0.5 ms | 0.8–1.6 ms |
| At 10 steps a second (0.64 million values/s), median | 0.5–0.6 ms | 1.2–1.3 ms |
| Same, slowest 1% | 0.6–3.3 ms | 1.7–4.4 ms |
| Writing flat out, median | 0.7 ms | 4.0–4.1 ms |
| Same, slowest 1% | 1.0–1.5 ms | 6.6–12.4 ms |
| Fastest write speed, million values/s | 31–56 | 2.6–3.6 |
| Time to confirm a batch at 10 steps a second, median | 6–12 ms | 21–25 ms |

RocksDB stores one key per series per batch here. Bigger blocks would speed it up, at the cost of building the log and memory buffer that the file version already has. Both stores were called through the same Rust interface, so these times include that layer.

## A very long run

`src/long.rs`: shaped like Marin's 535B run, with 704 GPUs and 393,216 steps. It builds chart files for 50 metrics, which is 13.8 billion values. Chart files keep minimum and maximum per 64, 256 and 1,024 steps. Sampled answers were checked against the true values. Three runs, load average 13 to 17:

| | Result |
| --- | ---: |
| 50 charts, whole run, 704 GPUs each, bands worked out on demand | 31–43 ms |
| 50 charts, 100,000-step zoom, bands worked out on demand | 120–179 ms |
| Either one, bands precomputed and in memory | 0.1–0.2 ms |
| Heatmap of 704 GPUs over the whole run | 0.8–1.2 ms |
| Find the one GPU that ran slow for 600 steps, across 50 metrics | 0.5–0.6 ms |
| 1,000 exact steps from all 704 GPUs, one thread | 4.5–5.1 ms |
| Chart files | 0.16 bytes per value |
| Exact values, measured on one metric | 3.4 bytes per value |

**Restarts:** 12 attempts, each resuming at an arbitrary earlier step. Simply merging their chart files got 282 of 24,192 buckets wrong. Rebuilding each attempt's first bucket from the steps that still count got every one right.

Not covered: 1,000 metrics at once, merging files while the run is live, or files that aren't already in memory.

## Marin's real shape

The template list in `src/marin-groups.txt` comes from public Marin run metadata. It groups numeric indices under `N` and uses a neutral name for a runtime counter.

`src/shape.rs marin` builds that whole run: 3,806 metrics in 257 groups, 24,640 hardware series (140 from each of 176 machines) and 48 histograms of 384 bins, over 393,216 steps. That is 10.2 billion values and 7.2 billion histogram counts. Chart files take 0.55 GB. Three runs:

| | Result |
| --- | ---: |
| All 257 metric groups as bands, whole run | 4–10 ms |
| 50 hardware charts, 176 machines each | 9–18 ms |
| 48 histogram heatmaps, whole run | 3–9 ms |
| Find a one-step spike in any of 28,446 series | 2–7 ms |

**More live series:** `live` again, with far wider runs. Every value checked was correct.

| Live series | 50 charts at 10 steps a second, median | Slowest 1% | Memory |
| --- | ---: | ---: | ---: |
| 704,000 (1,000 metrics × 704 GPUs) | 0.5 ms | 0.7 ms | 0.7 GB |
| 2,816,000 (4,000 metrics × 704 GPUs) | 0.5 ms | 0.7 ms | 2.7 GB |

These two were short: 160 live steps, and the widest one had no finished files behind it.

## A project with 127,114 runs

Marin's main project has that many. I gave them 321 summary values each on average, some with 3,860, based on 120 sampled runs. The query filters on one metric, sorts by another and returns the first 50:

| Where summaries live | Time | Size |
| --- | ---: | ---: |
| One file column per metric | 2.1 ms | 0.33 GB |
| Postgres, one row per value | 16 ms | 3.10 GB |
| Postgres, one JSON per run | 514 ms | 0.49 GB |

## Hardware samples

28 readings from 176 machines every 15 seconds for a week: 197 million samples, one planted spike.

| | Load, million/s | One chart | 50 charts | Find the spike | Bytes per sample |
| --- | ---: | ---: | ---: | ---: | ---: |
| Plain files, 3 runs | not comparable | 0.5–0.9 ms | 5–14 ms | 14–35 ms | 2.13 + 0.20 |
| VictoriaMetrics 1.159 | 12.7 | 25 ms | 617 ms | 95 ms | 0.78 |
| ClickHouse 26.12 | 44.5 | 14 ms | 538 ms | 4 ms | 1.76 |
| ClickHouse with rollups | built in 0.3 s | 5 ms | 56 ms | not tested | +0.16 |

VictoriaMetrics' result cache was turned off, and each chart took three queries. The files were packed in one go, not sent over a connection.

## Trace events

`traces/record.py` records a 12-layer transformer in PyTorch on an RTX 5070 Ti: 19,000 to 30,000 events and 6 to 11 MB of JSON per step (0.5 to 0.9 MB compressed). Recording raised the step time from 12 ms to 22–25 ms.

`traces/events.py` repeats one step for 704 GPUs with small timing changes and one slow GPU: 13.5 million events. Two runs, and both engines gave the same answers:

| | Parquet, DuckDB 2.0 | ClickHouse 26.12 |
| --- | ---: | ---: |
| Flame graph across all GPUs | 70–77 ms | 32 ms |
| Difference between the slow GPU and the rest | 60–80 ms | 30–31 ms |
| Slowest GPU for one kernel | 19–20 ms | 9–10 ms |
| Timeline of one GPU | 11–13 ms | 3 ms |
| Size | 146 MB | 84 MB |

## The runs table

100,000 runs with 50 config keys each, two runs of the test:

| | Postgres | CockroachDB, one node |
| --- | ---: | ---: |
| 50 runs, filtered by config and sorted by loss | 0.2–0.4 ms | 1.9 ms |
| All 10,000 runs in a project | 46–70 ms | 58–65 ms |
| Committed updates per second, 8 connections | 460–479 | 690–709 |

## Drawing in a browser

Chromium on the GPU, 64 lines per panel. "Zoom step" is the median time to redraw the whole dashboard. Memory is the JavaScript heap.

| Data sent | Drawn with | Panels | Download | First drawn | Zoom step | Memory |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Every point | Plotly (SVG) | 50 | 128 MB | 9.7 s | 6,586 ms | 3,129 MB |
| Every point | uPlot (canvas) | 50 | 128 MB | 1.0 s | 410 ms | 140 MB |
| Precomputed | uPlot (canvas) | 50 | 10 MB | 0.30–0.37 s | 105–136 ms | 18–22 MB |
| Precomputed | One shared WebGL canvas | 50 | 10 MB | 0.33–0.40 s | 5.4–5.6 ms | 13–14 MB |
| Precomputed | One shared WebGL canvas | 200, 16 visible | 41 MB | 0.49 s | 2.0 ms | 8 MB |
| Every point | Plotly (SVG) | 12 | 31 MB | 2.7 s | 1,524 ms | 2,089 MB |
| Precomputed | uPlot (canvas) | 12 | 2.5 MB | 0.11–0.29 s | 25–46 ms | 7–10 MB |
| Precomputed | One shared WebGL canvas | 12 | 2.5 MB | 0.27–0.42 s | 1.8–3.6 ms | 5 MB |

**Plotly's WebGL mode is left out because its charts went blank.** It opens three WebGL contexts per chart and the browser keeps about 16 alive. At 12 panels 20 of 36 were lost, and at 50 panels 134 of 150.

## Limits of this test

- Synthetic data, one machine, and mostly data already in memory.
- The WebGL page has no axes, labels or hover. uPlot and Plotly draw axes, and uPlot redraws hidden panels here.
- Zooming only rescales data already loaded. It doesn't fetch finer detail.
- The live test doesn't include the network, client protocol translation or a browser, and packs data as compressed chunks, not Parquet.
- Not tested: object storage, a slow network, integrated graphics, or CockroachDB on several nodes, which is what it is built for.

## Rerun

Needs Rust, libclang, Node, Chromium and about 5 GB of disk. `BIG=1` at build time selects 1,000 metrics, which needs about 6 GB more.

    cargo build --release && T=target/release/dbbench && D=/var/tmp/scale && mkdir -p $D
    $T files $D && $T rocks $D
    BIG=1 cargo build --release && $T live $D files && $T live $D rocks    # then rebuild without BIG
    $T long $D    # 3.2 GB
    $T marin $D; $T runs $D; $T hw $D files    # `runs` needs b-pg
    docker run -d --name b-vm -p 127.0.0.1:18428:8428 victoriametrics/victoria-metrics:latest -retentionPeriod=12
    $T hw $D vm; $T hw $D ch
    BIG=11000 cargo build --release && $T live $D files    # 704,000 series; BIG=44000 for 2.8 million
    python traces/record.py 12 && python traces/events.py tr-12-with_stacks.json $D/ev.parquet    # needs b-ch, torch, duckdb, pyarrow
    docker run -d --name b-pg --shm-size=8g -p 127.0.0.1:15432:5432 -e POSTGRES_PASSWORD=bench postgres:17-alpine -c shared_buffers=4GB -c work_mem=256MB -c max_wal_size=4GB -c effective_cache_size=32GB -c random_page_cost=1.1 -c max_parallel_workers_per_gather=4 -c max_parallel_workers=16 -c max_worker_processes=20 -c jit=off
    docker run -d --name b-cr -p 127.0.0.1:26257:26257 cockroachdb/cockroach:v26.4.3 start-single-node --insecure --cache=4GiB --max-sql-memory=4GiB
    docker run -d --name b-ch -p 127.0.0.1:18123:8123 -e CLICKHOUSE_SKIP_USER_SETUP=1 clickhouse/clickhouse-server:26.12
    $T pg x; $T pgc $D; $T pgmeta; $T crdbc $D; INS=1 $T crdb x 5; INS=1 $T pg x 5; $T ch
    docker exec b-cr ./cockroach sql --insecure -e "create database m2"; $T crdbmeta
    (cd web && npm i playwright-core uplot plotly.js-dist-min) && $T serve $D web &
    cd web && node run.js webgl 50 400 45 3400    # or uplot, uplotraw, plotly, plotlygl
