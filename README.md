# trk

An experiment tracker for training runs that are very long and very wide. One binary, `trk`, takes
metrics in, stores them as Parquet with precomputed pyramids, and answers dashboards over HTTP as
Arrow. The design is in [`spec/`](spec/README.md).

## Start

```sh
cargo build --release

# Nothing but the binary: the catalog is a local file.
target/release/trk bench seed-marin --mode file
target/release/trk serve --mode file

# The default mode keeps the catalog in Postgres 17.
docker compose up -d --wait
target/release/trk bench seed-marin
target/release/trk serve
```

The server listens on `http://127.0.0.1:8080` and stores data in `./data/<mode>`. `trk serve --help`
lists the flags; each also has a `TRK_...` variable. Listening on anything but loopback needs
`--token`. `--web-dir` serves a built web UI next to the API.

`seed-marin` writes project `east`: `marin-535b-hero` at step 393,216 with 3,806 metrics, the parent it
forked from with its rewind, three relatives, and 10,000 small sweep runs. `--runs` and `--steps` make
it smaller. Run it again to replace the sample; it refuses if `east` holds any run of your own. The sample
has fourteen live runs, the hero among them. Nothing writes to them, so whatever has the store open keeps their
heartbeats fresh, in memory only.

```sh
curl -s localhost:8080/v1/projects/east/runs/marin-535b-hero | jq '.run.state, .attempts'
curl -s localhost:8080/v1/projects/east/runs/marin-535b-hero/query -o loss.arrow \
     -H 'content-type: application/json' -d '{"kind": "bands", "metric": "train/loss"}'
curl -sG localhost:8080/v1/projects/east/runs/columns -o runs.arrow \
     --data-urlencode 'filter=loss < 2.2 state:run' -d sort=loss:asc

trk store check          # rereads every segment, then compares all queries with a naive reference
trk store gc --dry-run   # lists files nothing refers to
```

## Look at runs

One codebase, `crates/trk-ui`, is both a desktop app and a web page. It has three screens: all runs, one
run, and expert routing with a table of every spike and NaN.

```sh
# Desktop. --dir reads a data directory without any server; no other trk process may have it open.
cargo build --release -p trk-ui
target/release/trk-ui --server http://127.0.0.1:8080
target/release/trk-ui --dir data/file --screen run --run marin-535b-hero

# Web: build once with trunk and the wasm32-unknown-unknown target, then let trk serve it.
(cd crates/trk-ui && trunk build --release)
target/release/trk serve --mode file --web-dir crates/trk-ui/dist
```

The browser's address always holds the current view, and the desktop app takes the same text after `--link`:

| Part | Values |
| --- | --- |
| `screen`, `project`, `run` | `runs`, `run` or `routing`; a project; a run |
| `view` | `lineage` (default), `exec`, or `all` for abandoned attempts too |
| `step` | `352068..352568` |
| `ranks`, `heatmap`, `tree`, `profiler` | `1` or `0` |
| `group`, `layer`, `map` | the heatmap's layer group, its layer, and `inferno`, `viridis` or `logratio` |
| `kind` | `all`, `spike` or `nan` in the jump table |
| `hover_step` | a step for the crosshair, until the pointer moves over a plot |
| `sweep` | `1` opens the profiler and runs the A/B sweep once the run is on screen |
| `q`, `sort` | the runs filter, and a column as in `loss:asc` |
| `snap` | a pinned snapshot, so every number stays the same |
| `theme`, `compute`, `renderer` | `dark` or `light`; `gpu` or `cpu`; `webgl2` to try the fallback |

`?` shows the keys. The main ones are `1` `2` `3` for the screens, `/` to filter, `v` for the view, `b` for
the five ranks that stray furthest, `h` for the heatmap, `g` to compute on the GPU or the CPU, `Shift+P` for
the profiler, `Shift+T` for the theme and `Ctrl+K` for everything else.

A filter is a list of terms that must all hold: `lr<=3e-4 loss<2.2 state:run sweep`. States are `run`, `fin`,
`fail`, `crash`, `pre`, `kill` and `stale` (running, but silent for 30 s). A bare word matches part of a name.

The curves and the heatmaps are computed by the shaders in [`shaders/`](shaders), written in Rust. Where
there is no WebGPU, the same kernels run on the CPU and the page says so. Their input stays on the GPU: a frame
without changes uploads nothing, and a pan only a few hundred bytes per plot. While a run is live its curves
follow within about two seconds. Its counts and maxima in the table of runs are updated when data is sealed,
at the latest after five minutes.

<details><summary>Screenshots without a display</summary>

Headless Chromium cannot show WebGPU canvases on NVIDIA cards: they stay blank. An off-screen gamescope can:

```sh
env -u WAYLAND_DISPLAY -u DISPLAY timeout -k 1 14 gamescope --backend headless -W 1440 -H 900 -- sh -c '
  chromium --kiosk --no-first-run --user-data-dir="$(mktemp -d)" --ozone-platform=x11 \
    --enable-unsafe-webgpu --enable-features=Vulkan --use-angle=vulkan --ignore-gpu-blocklist "$0" &
  sleep 7; gamescopectl screenshot "$1"; sleep 1; kill $!' 'http://127.0.0.1:8080/?screen=run' "$PWD/run.png"
```

</details>

## Client compatibility

The [compatibility layer](spec/compatibility.md) accepts scalar logs from existing training scripts.

## Crates

| Crate | What it does |
| --- | --- |
| `trk-core` | Types, the binary batch format, Arrow schemas, metric grouping. Also builds for `wasm32` |
| `trk-store` | Catalogs, WAL, Parquet segments, pyramids, queries, seeder, checks. Nothing above it sees SQL or a file |
| `trk-compat` | Client protocol translation for scalar logging |
| `trk-server` | The `/v1` API, access control, the result cache and static files |
| `trk-cli` | The `trk` binary |
| `trk-shaders` | The compute and render shaders as WGSL, and the same kernels on the CPU |
| `trk-viz-data` | What the UI reads: the API or a data directory, decoded; filter and sort for the table of runs |
| `trk-viz-scene` | What the UI shows, without drawing it: state, links, live updates, scales, the A/B sweep |
| `trk-ui` | The desktop app and the web page |

`--mode cluster` is wired through the same traits and refuses to start: its backends come later. The
compose file already has its S3 server, behind `docker compose --profile cluster up`.

## Test

```sh
cargo test --release                                        # both modes; needs the compose Postgres
TRK_REQUIRE_PG=1 cargo test --release                       # fail instead of skipping without Postgres
TRK_SEEDS=100..140 cargo test --release --test conformance  # other random histories
```

`crates/trk-shaders/generated` is checked in. Building it again needs a local
[rust-gpu](https://github.com/Rust-GPU/rust-gpu): `cd shaders/build-shaders && cargo run --release --bin
trk-build-shaders`, with `TRK_RUSTGPU_SO` naming its `librustc_codegen_spirv.so`.

Each Postgres test uses a schema of its own and drops it afterwards.
