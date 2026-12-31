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
it smaller.

```sh
curl -s localhost:8080/v1/projects/east/runs/marin-535b-hero | jq '.run.state, .attempts'
curl -s localhost:8080/v1/projects/east/runs/marin-535b-hero/query -o loss.arrow \
     -H 'content-type: application/json' -d '{"kind": "bands", "metric": "train/loss"}'
curl -sG localhost:8080/v1/projects/east/runs/columns -o runs.arrow \
     --data-urlencode 'filter=loss < 2.2 state:run' -d sort=loss:asc

trk store check          # rereads every segment, then compares all queries with a naive reference
trk store gc --dry-run   # lists files nothing refers to
```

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

`--mode cluster` is wired through the same traits and refuses to start: its backends come later. The
compose file already has its S3 server, behind `docker compose --profile cluster up`.

## Test

```sh
cargo test --release                                        # both modes; needs the compose Postgres
TRK_REQUIRE_PG=1 cargo test --release                       # fail instead of skipping without Postgres
TRK_SEEDS=100..140 cargo test --release --test conformance  # other random histories
```

Each Postgres test uses a schema of its own and drops it afterwards.
