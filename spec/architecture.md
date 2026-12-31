# Architecture

One Rust binary, `trk`, is the server, the command line tool and the host for the React app. On one machine it needs no other services.

```text
 our client ──► log file on local disk ──► trk server ──► SQLite or Postgres   runs, config, users
 (Rust core)      (survives a crash)         │       ├──► chart files + Parquet  metric history
                                             │       └──► disk or S3             media, artifacts
                                             ▼
                        React app · Rune app · SQL and MCP for agents
```

## Parts

| Crate | Job |
| --- | --- |
| `trk-core` | Data model, log format, chart files, Parquet reading and writing |
| `trk-client` | What training code links to: log, sample hardware, upload |
| `trk-compat` | Translate client logging requests at the HTTP boundary |
| `trk-server` | Storage, queries, live updates, accounts |
| `trk-cli` | `serve`, `sync`, `query`, `import`, `run`, `bench` |
| `trk-ui-rune` | Native app and the WASM test |
| `web/` | React app, built into the binary |

## Data model

- **Project → run → attempt.** Each restart is a new attempt, so resumes are visible rather than blended together.
- **Writer.** One process: its node, rank and label. Every value belongs to a writer, so any metric can be split by rank.
- **Series.** One metric from one writer, stored as step, time and value.
- **Run identity, recorded at start:** git commit and uncommitted changes, config, command, environment, resume point and checkpoint path. Most of this can't be reliably rebuilt later.

## Storage

- **Incoming data** goes to an append-only log first, then the server confirms receipt.
- **Chart files** hold precomputed minimum, maximum, last and NaN counts at several zoom levels, sorted by metric. Every chart reads these. They're a small format of our own.
- **Full history** is Parquet with one row per value, sorted by metric, so DuckDB, pandas and agents can read it directly. Chart files can always be rebuilt from it.
- **The newest steps** are answered from memory until they're written to files, so live charts don't wait.
- **Runs, config and users** are in SQLite locally or Postgres for teams.
- **Media and artifacts** are deduplicated files on disk or in S3-compatible storage.

One server is the v1 limit. Postgres and S3 leave room for several later.

## Which database

I ran the same 32 million values through each candidate ([full results](../benchmarks/scale/README.md)). Time to answer a 50-chart dashboard, 64 lines per chart:

| Store | One row per value | Precomputed chunks |
| --- | ---: | ---: |
| Plain files | | 1 ms |
| RocksDB | | 2 ms |
| Postgres | 1,184 ms | 13 ms |
| CockroachDB | 1,568 ms, on a tenth of the data | 37 ms |
| ClickHouse | 140 ms | not tested |

- **How data is laid out matters far more than which database holds it.**
- **Metric history goes in files.** They were fastest to read, need no service, and keep the disk-only mode possible.
- **Postgres over CockroachDB.** Postgres was faster at charts and at filtering the runs table. CockroachDB committed more small updates per second (about 700 against 470), but both are far above what run heartbeats need. This was one node; CockroachDB is built for many.
- **CockroachDB also isn't open source.** Self-hosting needs its [Enterprise license](https://www.cockroachlabs.com/cockroachdb-enterprise-license), which is a poor default for an MIT project.
- **RocksDB isn't needed.** It's a library, not a server, and it was no faster to read than plain files.

## Reference dashboard

This is the size that has to stay fast. The numbers are assumptions until [real users](motivation.md#how-to-find-out) correct them.

| | Size |
| --- | --- |
| One large run | 64 ranks × 1,000 metrics × 100,000 steps: 6.4 billion values, about 27 GB |
| Dashboard | 50 charts, 64 lines each, all zooming together |
| Workspace | 5,000 metric names, without creating 5,000 charts |
| Project | 10,000 runs |

`trk bench` generates this data and runs the checks below, so anyone can repeat them. CI runs a smaller version on every change and the full size nightly.

## Speed targets

These are proposals. CI should fail when one is missed.

| What | Target | Measured so far |
| --- | --- | --- |
| Caller time to log 1,000 metrics | 0.15 ms | logging prototype 0.13 ms |
| Steps lost after `kill -9` | 0 | Pending |
| Disk per value | 5 bytes | 4.3 in the test layout |
| Server time for 50 charts | 50 ms | 2 ms at 640 million values |
| Reference dashboard, first drawn, on localhost | 500 ms | 0.33–0.40 s in a bare test page |
| Zoom step on the reference dashboard | 16 ms | 5.5 ms in a bare test page; Plotly with every point took 6.6 s |
| Browser memory for the reference dashboard | 300 MB | 14 MB in a bare test page; Plotly 3.1 GB |
| New value visible in an open chart | 2 s | Not measured |
| All of the above while 64 ranks are writing | Same targets | Not measured |
| Filter or sort 10,000 runs | 100 ms | Postgres 0.4 ms for a page of 50 |

The test page had no axes, labels or hover, and the largest data set was a tenth of the reference run. The remaining risk is keeping these numbers in a finished product.

## Running it

| Mode | What runs | Storage |
| --- | --- | --- |
| Disk only | Nothing. Training writes files; open them later with `trk serve <folder>` | Local files |
| Docker | One container | SQLite and a volume |
| k3s | The same image from the Helm chart, with its small settings | SQLite and a volume |
| Team cluster | The Helm chart, with its team settings | Postgres, plus S3 or a volume |

- **Disk only stays a first-class mode.** Not having to run a service is part of what the flight recorder's author liked.
- **SQLite and Postgres pass the same tests** from the first release, so moving up is a setting and an import.
- **Postgres can be your own.** The chart can start one or use an existing server.

## Using it

```sh
trk serve                                    # local server and website
trk query "select ..."                       # read-only SQL, for people and agents
```

- **On one machine:** listens only on localhost and needs no account.
- **For a team:** user accounts, API keys, and share links that can be read-only.
