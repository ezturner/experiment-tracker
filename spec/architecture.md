# Architecture

One Rust binary, `trk`, is the server, the command line tool and the host for the React app. It needs no other services.

```text
 our client ──► log file on local disk ──► trk server ──► SQLite    runs, config, users
 (Rust core)      (survives a crash)         │       ├──► Parquet   metric history
                                             │       └──► files/S3  media, artifacts
                                             ▼
                        React app · Rune app · SQL and MCP for agents
```

## Parts

| Crate | Job |
| --- | --- |
| `trk-core` | Data model, log file format, Parquet reading and writing |
| `trk-client` | What training code links to: log, sample hardware, upload |
| `trk-compat` | Translate client logging requests at the HTTP boundary |
| `trk-server` | Storage, queries, live updates, accounts |
| `trk-cli` | `serve`, `sync`, `query`, `import`, `run` |
| `trk-ui-rune` | Native app and the WASM test |
| `web/` | React app, built into the binary |

## Data model

- **Project → run → attempt.** Each restart is a new attempt, so resumes are visible rather than blended together.
- **Writer.** One process: its node, rank and label. Every value belongs to a writer, so any metric can be split by rank.
- **Series.** One metric from one writer, stored as step, time and value.
- **Run identity, recorded at start:** git commit and uncommitted changes, config, command, environment, resume point and checkpoint path. Most of this can't be reliably rebuilt later.

## Storage

- **Incoming data** goes to an append-only log first, then the server confirms receipt.
- **Metric history** is rewritten in the background as Parquet with one row per value, sorted by metric. In an early storage test this used about 4 bytes per value and stayed fast at 20,000 metrics. One column per metric took 230 ms per write and 1.4 s to search.
- **Zoomed-out charts** read precomputed minimum, maximum, last and NaN counts instead of raw rows.
- **Metadata** is SQLite. **Media and artifacts** are deduplicated files on disk or in S3-compatible storage.
- **No custom database.** DuckDB, pandas and agents can read the Parquet files directly.

A single server is the v1 limit. Running several for availability is out of scope.

## Speed targets

These are proposals. CI should fail when one is missed.

| What | Target | Today |
| --- | --- | --- |
| Caller time to log 1,000 metrics | 0.15 ms | logging prototype 0.13 ms |
| Steps lost after `kill -9` | 0 | Pending |
| Disk per value after compaction | 5 bytes | Pending |
| One metric from 8 ranks × 1,000 steps, server time | 20 ms | 66 ms with DuckDB on uncompacted files |
| Run page to first chart, on localhost | 300 ms | Not measured |
| Chart overlaying 100 runs | 200 ms | Not measured |
| Pan and zoom with 100 lines | 60 frames per second | Not measured |

"Every metric, every rank" sets the scale to design for. 64 ranks logging 1,000 metrics a second is 64,000 values a second, or about 20–25 GB per 100,000 steps.

## Using it

```sh
trk serve                                    # local server and website
trk query "select ..."                       # read-only SQL, for people and agents
```

- **On one machine:** listens only on localhost and needs no account.
- **For a team:** user accounts, API keys, and share links that can be read-only.
- **Disk only:** our own client works with no server. Open the folder later with `trk serve <folder>`.
