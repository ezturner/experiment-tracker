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
| `trk-core` | Data model and the log format |
| `trk-store` | The [data access layer](storage.md): SQLite, Postgres, chart files and Parquet |
| `trk-client` | What training code links to: log, sample hardware, upload |
| `trk-compat` | Translate client logging requests at the HTTP boundary |
| `trk-server` | Queries, live updates, accounts |
| `trk-cli` | `serve`, `sync`, `query`, `import`, `run`, `bench` |
| `trk-ui-rune` | Native app and the WASM test |
| `web/` | React app, built into the binary |

## Data model

- **Project → run → attempt.** Each restart is a new attempt, so resumes are visible rather than blended together.
- **Restarts can go back.** Training often resumes from a checkpoint a few hundred steps earlier. Charts show the newest attempt for each step, and the abandoned steps stay available behind a toggle.
- **Runs can fork.** A run can name a parent and the step it started from. Charts follow that line back to the beginning, so a long training effort reads as one curve, and two forks can be compared from where they split.
- **Writer.** One process: its node, rank and label. Every value belongs to a writer, so any metric can be split by rank.
- **Series.** One metric from one writer, stored as step, time and value.
- **Run identity, recorded at start:** git commit and uncommitted changes, config, command, environment, resume point and checkpoint path. Most of this can't be reliably rebuilt later.

## Storage

There are two stores behind one data access layer: a SQL database for runs and users, and a metric store for history. Each can be swapped without touching the rest of the code. [Storage](storage.md) has the interface, the rules and the benchmark results behind the choices.

One server is the v1 limit. Postgres and S3 leave room for several later.

## Reference dashboard

This is the size that has to stay fast. The numbers are assumptions until [real users](motivation.md#how-to-find-out) correct them.

| | Size |
| --- | --- |
| One large run | 64 ranks × 1,000 metrics × 100,000 steps: 6.4 billion values, about 27 GB |
| Dashboard | 50 charts, 64 lines each, all zooming together |
| Workspace | 5,000 metric names, without creating 5,000 charts |
| Project | 10,000 runs |
| Long run, shaped like [Marin's](motivation.md#what-marins-runs-show) | 704 GPUs × 1,000 metrics × 393,000 steps with 12 restarts: 277 billion values, about 1.2 TB |

The long run is mostly a history problem, not a speed one. At about 17 seconds a step it writes only 41,000 values a second.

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
| All of the above while 64 ranks are writing | Same targets | Server time for 50 charts: 0.6 ms, slowest 1% up to 3.3 ms. Browser not measured |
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
- **In public:** a team can open a project to anyone, read-only. Finished chart files never change, so a web cache can serve a large audience without loading the server.
