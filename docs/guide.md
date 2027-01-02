# User guide

Run commands from the repository root. For examples written as `trk`, use
`target/release/trk` or add `target/release` to your shell's `PATH`.
The [quick start](../README.md) uses a small sample. The examples below use
the full sample unless a size is given. Choose one storage mode at a time
and stop the server before seeding another store.

## Start

For containers and Kubernetes, see the [deployment guide](deployment.md).
The commands below run the server directly on your machine.

```sh
cargo build --release

# Nothing but the binary: the catalog is a local file.
target/release/trk bench seed-marin --mode file
target/release/trk serve --mode file

# The default mode keeps the catalog in Postgres 17.
docker compose up -d --wait
target/release/trk bench seed-marin
target/release/trk serve

# A cluster keeps the data in S3 as well, so that several nodes can serve it.
docker compose --profile cluster up -d --wait
target/release/trk bench seed-marin --mode cluster --runs 200 --steps 4096
target/release/trk serve --mode cluster
```

The server listens on `http://127.0.0.1:8080` and stores data in `./data/<mode>`. `trk serve --help`
lists the flags; each also has a `TRK_...` variable. Listening on anything but loopback needs
`--token`. `--web-dir` serves a built web UI next to the API.

`seed-marin` writes project `east`: `marin-535b-hero` at step 393,216 with 3,806 metrics, the parent it
forked from with its rewind, `marin-535b-fork-lr2e4`, which left the hero at step 390,250 with a lower learning
rate and went on to 396,000, two more relatives, 10,000 small sweep runs, and `prime-rl-grpo-32b`, a reinforcement
learning run whose reward collapses. The hero has traces of 64 GPUs at steps 352,318 and 393,216, the other one has
rollouts at steps 11,200, 11,800 and 12,400. `--runs` and `--steps` make
it smaller. Run it again to replace the sample. It refuses, and changes nothing, if `east` holds anything else: a run
of your own, or a sample run that somebody logged to, edited or added a file to. That also goes for samples made before
trk recorded which runs are samples; seed an empty store instead. The sample has fourteen live runs, the hero among
them. Nothing writes to them, so whatever has the store open keeps their heartbeats fresh, in memory only.

```sh
curl -s localhost:8080/v1/projects/east/runs/marin-535b-hero | jq '.run.state, .attempts'
curl -s localhost:8080/v1/projects/east/runs/marin-535b-hero/query -o loss.arrow \
     -H 'content-type: application/json' -d '{"kind": "bands", "metric": "train/loss"}'
curl -sG localhost:8080/v1/projects/east/runs/columns -o runs.arrow \
     --data-urlencode 'filter=loss < 2.2 state:run' -d sort=loss:asc

# Is this run sound? NaNs, spikes, frozen losses, dead layers, missing steps.
curl -s localhost:8080/v1/projects/east/runs/marin-535b-hero/health | jq

trk store check          # rereads every segment, profile and rollout file, then compares all queries with a naive reference
trk store gc --dry-run   # lists files nothing refers to
```

## Ask with SQL

```sh
trk query "SELECT run_id, eval_bpb FROM runs ORDER BY eval_bpb LIMIT 5" --mode file
trk query "SELECT * FROM anomalies ORDER BY step" --mode file --run marin-535b-hero --format tsv
trk query health --mode file --run marin-535b-hero    # exits with 1 if the run has an anomaly
```

The same goes to a server as `POST /v1/query/sql` with `{"sql": …, "project": …, "run": …, "snapshot": …}`; the
answer is an Arrow file, or JSON for `accept: application/json`. In JSON the second of two columns called `name` is
`name_2`. There are five tables:

| Table | One row for each | Columns |
| --- | --- | --- |
| `runs` | run of the project | see `SELECT * FROM runs LIMIT 1` |
| `anomalies` | spike or NaN of the run | `kind`, `step`, `attempt`, `metric`, `writer`, `value`, `is_nan` |
| `routing` | layer and expert of the run | `layer`, `expert`, `tokens`, `ratio_to_layer_mean`, `share_pct`, `is_dead`, `metric_group` |
| `metrics` | metric of the run | `name`, `kind`, `samples`, `nan_count`, `first_step`, `last_step` |
| `rollouts` | episode of the run | `step`, `episode_id`, `prompt_hash`, `env_id`, `reward`, `kl_mean`, `tokens`, `status`, `verifier` |

`routing` leaves out histograms. A run that logs several groups of routing counts has rows for each of them, told apart
by `metric_group`, and shares add up within a layer of one group.

A table always holds all of its rows. A run with more than 500,000 spikes and NaNs has no table `anomalies`, and asking
for it is an error; `runs` and `metrics` still count them.

`anomalies`, `routing` and `metrics` are read at one snapshot, the run's newest unless you name another. `runs` and
`rollouts` keep no history: they show what there is when the query runs, so the same query at the same snapshot may
answer differently once a run was edited or a step's rollouts were uploaded again. An answer names the ones it used, as
`live_tables` in JSON and in the `x-trk-live-tables` header. A snapshot the run has not reached is an error.

Only a single `SELECT` or `WITH` runs. Anything that writes, sets or reads files is refused with 403. An answer has at
most 10,000 rows, and a query that takes too long or too much memory is stopped. Its ten seconds include building the
tables it reads. Of `rollouts` only the steps are read that a condition on `step` leaves over. `trk query` does not need
the server and may run beside it.

## Let an agent ask

`trk mcp` answers AI agents over the [Model Context Protocol](https://modelcontextprotocol.io) on stdin and stdout. It
only reads, needs no server and may run beside one. In a cluster it takes the same `TRK_...` settings as a node.

```sh
claude mcp add trk -- "$PWD/target/release/trk" mcp --mode file --data "$PWD/data/file" --project east
```

Other clients take the same as JSON:

```json
{"mcpServers": {"trk": {"command": "/path/to/trk", "args": ["mcp", "--mode", "file", "--data", "/path/to/data/file"]}}}
```

| Tool | Answers with |
| --- | --- |
| `list_runs(filter, sort, limit)` | runs, with the filter language of the table of runs |
| `run_health(run)` | `VERIFIED`, `WARN` or `ANOMALY`, and the five checks for silent failures |
| `find_anomalies(run, kind, limit)` | where each spike and NaN is |
| `compare_runs(run_a, run_b, align)` | configuration keys that differ, A, B and B − A at the last step they share after the fork, where they first diverge; `b_interpolated` names the metrics whose B is between two samples |
| `straggler_summary(run, step)` | the GPU that took longest against p50 and p99, and the five spans it did most extra work in |
| `rollout_failures(run, step, status, limit)` | failures by verifier, and one next to an earlier episode that passed |
| `eval_matrix(runs, baseline, snapshots)` | checkpoint eval scorecard across Core, Math/Code, Paloma and held-out suites, with harness drift and top regressions |
| `query_sql(sql, run)` | the tables above; anything that writes is JSON-RPC error 403 |
| `watch_run(run, since_snapshot, timeout_s)` | waits until a live run advances past `since_snapshot` or reaches a terminal state (using incremental WAL tailing), returning updated step and health verdict |

Each takes `project` too, unless the store holds one or `--project` names it. An answer is one JSON object of at most
1,500 bytes of UTF-8, unless `limit` asks for more. To fit, it first shortens the `example`, then leaves out rows, but never the
last one, and then cuts long texts. It names the `snapshot` it was read at, says how many rows it left out, and ends with
`next_hint`, mostly a call worth making next. Pass `snapshot` to keep reading the same state while a run goes on. In the
integrity ledger (`i`), **Copy MCP** copies the call for what is on screen.

Clients with the `initialize` handshake (2024-11-05 to 2025-11-25) and without it (2026-07-28) both work. There is no
MCP over HTTP yet.

## Look at runs

One codebase, `crates/trk-ui`, is both a desktop app and a web page. It has seven screens: all runs, one
run, expert routing with a table of every spike and NaN, a comparison of up to five runs, the traces of a step on
every GPU, the rollouts of a reinforcement learning run, and a checkpoint eval matrix (`7:Evals`) across downstream
and held-out suites.

```sh
# Desktop. --dir reads a data directory without any server; no other trk process may have it open.
cargo build --release -p trk-ui
target/release/trk-ui --server http://127.0.0.1:8080
target/release/trk-ui --dir data/file --screen run --run marin-535b-hero
# Without --dir, and so without the storage engine, SQL or Postgres: a smaller build that only asks servers.
cargo build --release -p trk-ui --no-default-features

# Web: build once with trunk and the wasm32-unknown-unknown target, then let trk serve it.
(cd crates/trk-ui && trunk build --release)
target/release/trk serve --mode file --web-dir crates/trk-ui/dist

# Native desktop (Rune): standalone Rust desktop app sharing trk-viz-scene & trk-shaders across all 7 screens.
(cd apps/trk-rune && cargo run --release -- --dir ../../data/file --screen evals)
# Headless snapshot / tree inspection via Rune's built-in tooling:
(cd apps/trk-rune && cargo run --release -- --dir ../../data/file --scene evals --snap /tmp/evals.png --settle --size 1440x900)
```

The browser's address always holds the current view, and the desktop app takes the same text after `--link`:

| Part | Values |
| --- | --- |
| `screen`, `project`, `run` | `runs`, `run`, `routing`, `compare`, `traces`, `rollouts` or `evals`; a project; a run |
| `view` | `lineage` (default), `exec`, or `all` for abandoned attempts too |
| `step` | `352068..352568`; one step for `rollouts` |
| `trace_step`, `target`, `ref`, `mode` | the step of a trace; a rank such as `7`; a rank or `median`; `diff` or `abs` |
| `status`, `ep`, `diff` | on `rollouts`: `all`, `pass`, `fail` or `trunc`; an episode; `1` compares it with a healthy one |
| `ranks`, `heatmap`, `tree`, `profiler` | `1` or `0` |
| `group`, `layer`, `map` | the heatmap's layer group, its layer, and `inferno`, `viridis` or `logratio` |
| `runs`, `align` | what to compare, baseline first, as in `runs=a,b`; `step`, `fork` or `tokens` |
| `diff`, `config`, `delta` | `changed` or `all` configuration keys; `0` folds them away; `0` hides the differences |
| `ledger` | `1` opens the run's integrity ledger |
| `sql`, `sql_preset` | `1` opens the SQL drawer; `0`, `1` or `2` also runs a preset |
| `kind` | `all`, `spike` or `nan` in the jump table |
| `hover_step` | a step for the crosshair, until the pointer moves over a plot |
| `sweep` | `1` opens the profiler and runs the A/B sweep once the run is on screen |
| `q`, `sort` | the runs filter, and a column as in `loss:asc` |
| `snap` | a pinned snapshot, so every number stays the same |
| `snaps` | on `evals`, a snapshot for each of `runs` as in `snaps=2,,7`; one left empty follows its run |
| `theme`, `compute`, `telemetry`, `renderer` | `dark` or `light`; `auto` (default), `gpu` or `cpu`; `1` shows the developer render telemetry footer; `webgl2` to try the fallback |

`?` shows the keys of a screen. The main ones are `1` to `7` for the screens, `,` / `Ctrl+,` for Settings (theme, heatmap palette, compute backend, snapshot pin, developer telemetry footer), `Shift+S` for SQL, `/` to filter, `v` for the view, `b` for
the five ranks that stray furthest, `h` for the heatmap, `i` for the integrity ledger, `g` to compute on `Auto`, the GPU or the CPU, `Shift+P` for
the profiler, `Shift+T` for the theme and `Ctrl+K` for everything else. The intended UI layout and design tokens are tracked in OpenPencil at [`design/trk-ui.fig`](../design/trk-ui.fig) ([`design/DESIGN.md`](../design/DESIGN.md)).

To compare runs, check them in the table and press `4`. Runs that share history are lined up at their fork, where
`Δ=0`; `a` switches to steps or tokens. Below every plot is `B − A`, green where B is better. The numbers above it are
of one sample of A: `~` before B's says that B logged nothing at that step and this is between its samples on either
side, and without such samples close by there is no difference. `div@` marks where B
leaves A for good: two stretches in a row whose means are more than two standard deviations of A's noise apart. It is
worked out from a fixed window around the fork, so it does not move with the zoom.

**Traces** (`5`) puts every GPU's step side by side, then shows where the time of one of them went compared with the
median, or with another GPU: click for the first, `Shift`+click for the second. Only what differs has a color. `p`
opens the raw trace in [Perfetto](https://ui.perfetto.dev), through a page of this server; the trace goes from your
server to your browser and nowhere else. `--perfetto-url` names another copy of Perfetto. The desktop app opens the
same page, or saves the JSON when it reads a directory or the server wants a token.

**Rollouts** (`6`) lists the episodes of a training step with their prompt, completion and verifier output as plain
text. `d` compares an episode with the nearest earlier one that passed on the same prompt. `[` and `]` change the step,
`0` to `3` filter by outcome (so use `Ctrl+K` or a click for the first three screens there), `x` marks episodes and
`e` saves them as Parquet. A run without rollouts shows those of the newest run that has some, and says so.

A filter is a list of terms that must all hold: `lr<=3e-4 loss<2.2 state:run sweep`. States are `run`, `fin`,
`fail`, `crash`, `pre`, `kill` and `stale` (running, but silent for 30 s); comma-separated lists like `state:run,stale`
or `state:fail,crash` match any listed state. A bare word matches part of a name. Short names such as `loss`, `lr`,
`grad` or `bpb` mean the same here, in the API and over MCP: `bpb` is the score of a checkpoint, or the newest score in
a project that has none. Click **[Active Fleet]** on the runs table (or open `?fleet=1`) to filter to
`state:run,stale`, triage by anomalies → staleness → MFU drop, and show the inline fleet summary strip with `MFU` and
`HB AGE` columns.

The curves, the heatmaps and the differences between runs are computed by the shaders in [`shaders/`](../shaders/), written
in Rust. The same kernels also run on the CPU. `Auto` picks one of them for every frame that has something to compute:

| | GPU | CPU |
| --- | --- | --- |
| Heatmap or `B − A` to compute | always | |
| Curves only, desktop | from 4,096 points | below 2,048 |
| Curves only, browser | from 512 points | below 256 |

In between it stays where it was, so zooming does not flicker. The opt-in render telemetry footer (enable in **Settings → Developer** via `,` / `Ctrl+,`, or pass `?telemetry=1`) shows the choice, as in `Auto→GPU`, and the
profiler (`Shift+P`) the reason, as in `Auto→GPU (47,830 pts >= 4k)`. Its A/B sweep times both on the screen you are on: one
run, or a comparison. Without WebGPU everything runs on the CPU and Settings says so.

The input stays on the GPU: a frame without changes uploads nothing, and a pan only a few hundred bytes per plot. While a run is live, `trk-ui` and `trk-rune` subscribe to the server's multiplexed SSE control plane (`POST /v1/watch`, or incremental WAL tailing in `--dir` mode) and pull snapshot-pinned Arrow IPC deltas immediately on each tick, updating the runs table in place (with `trk-ui` showing a `[Live →]` button whenever new points arrive while zoomed). An open run that is not running is looked at again every 30 seconds, in case it starts or is taken up again. From a terminal or Slurm/CI job, run `trk watch --project <p> --run <r> --until-done --fail-on-anomaly` to stream live ticks in text or `--format jsonl`.

<details><summary>Screenshots without a display</summary>

Headless Chromium cannot show WebGPU canvases on NVIDIA cards: they stay blank. An off-screen gamescope can:

```sh
env -u WAYLAND_DISPLAY -u DISPLAY timeout -k 1 14 gamescope --backend headless -W 1440 -H 900 -- sh -c '
  chromium --kiosk --no-first-run --user-data-dir="$(mktemp -d)" --ozone-platform=x11 \
    --enable-unsafe-webgpu --enable-features=Vulkan --use-angle=vulkan --ignore-gpu-blocklist "$0" &
  sleep 7; gamescopectl screenshot "$1"; sleep 1; kill $!' 'http://127.0.0.1:8080/?screen=run' "$PWD/run.png"
```

</details>

## Traces and rollouts over HTTP

Two times describe a rank. `elapsed_ms` runs from the start of its first call to the end of its last, so calls side by
side count once, waiting between calls counts, and so does a kernel that outlasts the step that started it. Each rank
has one call without a parent, the step itself. `total_ms` is work: the own times of all calls added up, which is more
than the elapsed time when calls overlap. Ranks are compared by elapsed time; the flame graph compares work. Profiles
stored before elapsed time was kept say `"ranked_by": "work"` and have no `elapsed_ms`. Sending such a profile again
adds it.

A training script sends them as JSON, up to 128 MiB at a time. All of this is below `/v1/projects/{project}/runs/{run}`:

| Request | Answer |
| --- | --- |
| `POST /traces` | stores `{"step", "ranks": [{"rank", "node", "spans": [{"name", "category", "start_ns", "dur_ns", "parent"}]}]}` |
| `GET /traces/summary?step=` | elapsed time and work of every rank, work in compute, NCCL, H2D and idle, and p50, p99 and the slowest by elapsed time |
| `GET /traces/flame?step=&target=7&ref=median` | the call tree with the work of both, and the spans with most extra work |
| `GET /traces/perfetto?step=&rank=7` | Chrome Trace Event JSON |
| `POST /rollouts` | stores `{"step", "max_tokens", "episodes": [{"episode_id", "prompt", "completion", "reward", …}]}` |
| `GET /rollouts?step=&status=fail` | episodes with their texts, KL per token and repetitions; `fields=meta` leaves those out |
| `GET /rollouts/healthy?step=&ep=` | the nearest earlier episode that passed on the same prompt |
| `GET /rollouts/export.parquet?step=` | the same episodes as a Parquet file |

Without `step`, the newest is used. `GET /tables` of a project lists which runs have either. Sending a step again replaces it.

## Client compatibility

Build with `cargo build --release -p trk-cli --features compat` to accept scalar logs from existing training scripts. See the [compatibility guide](../spec/compatibility.md).

## Log from Rust & offline sync

`trk-client` provides a disk-backed, non-blocking, crash-safe Rust logging client (`spec/clients.md`). Every `log()` call appends a sequenced, BLAKE3-checksummed frame to an append-only local WAL (`spool.wal`, not compacted automatically) without touching the network, while a dedicated background thread uploads binary `TRKB` batches on the configured `flush_interval` cadence with exponential backoff, `Retry-After` handling, and Unix fork isolation.

Each active writer holds an exclusive `spool.lock` on its directory. For multi-rank jobs writing to the same run, give every rank the **same explicit** `client_attempt_token` (e.g. a job/attempt ID shared across ranks — do not reuse `ClientConfig::new`'s auto-generated token), a **unique** `writer_label` (e.g. `rank-0`, `rank-1`), and its own `spool_dir`, and call `close()` on non-leader ranks so only rank 0 marks the run `finished`:

```rust
use std::time::Duration;
use trk_client::{ClientConfig, RunHandle};

let mut cfg = ClientConfig::new("http://127.0.0.1:8080", "east", "my-run", "./spool/my-run/rank-0");
cfg.client_attempt_token = "job-42-attempt-1".into(); // share across all ranks of one attempt
cfg.writer_label = "rank-0".into();                   // unique per rank
let run = RunHandle::open(cfg)?;
run.log(0, &[("train/loss", 2.45), ("train/lr", 3e-4)])?;
run.finish(Duration::from_secs(10))?;                 // non-leader ranks call run.close(...)
```

If a training process crashes (`kill -9`) or runs offline while the server is unreachable, replay the local spool idempotently with `trk sync`. Passing `--server` (or setting `TRK_SERVER`) overrides the server URL recorded in `meta.json`:

```sh
trk sync ./spool/my-run/rank-0 --server http://127.0.0.1:8080 --finish
```

Two offline attempt-ordering notes:
- If an attempt ran completely offline (never reached the server) and the same spool is later resumed with a new `client_attempt_token` from an earlier checkpoint, the offline backlog is uploaded under the newer attempt token so the older token is never registered after the newer one; any abandoned steps past the rewind point remain visible until the newer attempt passes them.
- When syncing separate spool directories that belong to different attempts of the same run, run `trk sync` on older attempts before newer ones so an older token is not registered after a newer one. Never go back to an earlier `client_attempt_token`. For wall-clock metrics across multiple ranks sharing one token, the first rank to register the attempt sets its `started_at`, so open ranks together (or let the earliest rank register first). For legacy servers that do not return a `store_id`, keep using a single URL for that server.

## Crates

| Crate | What it does |
| --- | --- |
| `trk-core` | Types, the binary batch format, Arrow schemas, metric grouping. Also builds for `wasm32` |
| `trk-client` | Disk-backed, non-blocking, crash-safe Rust logging client (`spool.wal` + `TRKB` uploader + fork recovery) |
| `trk-store` | Catalogs, WAL, Parquet segments, pyramids, queries, seeder, checks. Nothing above it sees SQL or a file |
| `trk-sql` | The read-only SQL engine: DataFusion over tables built from `trk-store`. Never part of the web build |
| `trk-compat` | Client protocol translation for scalar logging |
| `trk-mcp` | The tools for AI agents, and the protocol they are called with |
| `trk-server` | The `/v1` API, access control, the result cache and static files |
| `trk-cli` | The `trk` binary |
| `trk-shaders` | The compute and render shaders as WGSL, and the same kernels on the CPU |
| `trk-viz-data` | What the UI reads: the API or a data directory, decoded; filter and sort for the table of runs |
| `trk-viz-scene` | What the UI shows, without drawing it: state, links, live updates, scales, the A/B sweep |
| `trk-ui` | The desktop app and the web page |

## Run a cluster

`--mode cluster` keeps sealed Parquet segments and pyramids in S3 and everything else in Postgres, so a node has no
state of its own. Reads fetch only the byte ranges they need and keep decoded tiles in memory (`--cache-mib`).

| Setting | Default |
| --- | --- |
| `TRK_S3_ENDPOINT` or `--s3-endpoint` | `http://127.0.0.1:9000` |
| `TRK_S3_BUCKET` or `--s3-bucket` | `trk`, created by the first start if missing |
| `TRK_S3_ACCESS_KEY`, `TRK_S3_SECRET_KEY` | those of the compose file |
| `TRK_DATABASE_SCHEMA` or `--database-schema` | `trk_cluster` |

A cluster belongs to the bucket of its first start. With another one, or without its objects, no node starts, and nothing
is written there. After restoring a backup, check both halves with `trk store check --mode cluster`.

One node at a time writes a run. It holds a lease in `trk_run_leases`; taking the lease over raises its epoch, and every
commit checks the epoch in the same transaction. A node that was paused and lost its lease gets
`fenced: stale lease epoch` and changes nothing. What it had already acknowledged is in Postgres, where the next owner
finds it.

Limits: a node that does not own a run answers writes with 503 and `Retry-After` instead of passing them on, so send
one run's writes to one node. Finished runs are compacted by the node that wrote them, not by others.

## Test

Run `docker compose --profile cluster up -d --wait` for both development services.
Each integration test creates and removes its own database schema and object prefix.

```sh
cargo test --release --locked                             # default workspace
cargo test --release --locked --workspace --all-features   # includes the client adapter
TRK_REQUIRE_PG=1 TRK_REQUIRE_CLUSTER=1 cargo test --release # fail instead of skipping without the servers
TRK_SEEDS=100..140 cargo test --release --test conformance  # other random histories
```

The generated [shaders](../crates/trk-shaders/generated/) are checked in.
The main workspace builds without a shader compiler. To regenerate them,
place a local [rust-gpu](https://github.com/Rust-GPU/rust-gpu) checkout
beside this repository as `../rust-gpu`. The separate shader workspaces use
its `spirv-builder` and `spirv-std` crates. The tested environment used version
`0.11.0` and `nightly-2026-09-25` for the kernels.

Build the compiler backend in that checkout first. The builder looks for
`target/release/librustc_codegen_spirv.so` there. Set `TRK_RUSTGPU_SO` to
an absolute path to use another build of that backend.

```sh
cd shaders/build-shaders
cargo run --release --locked --bin trk-build-shaders
cargo run --release --locked --bin verify_gpu
```
