# API Specification (`/v1` HTTP, Binary Columnar, Arrow IPC and SSE)

> The [server router](../crates/trk-server/src/routes.rs) defines the implemented endpoints across live SSE streaming (`/v1/watch`, `/stream`), blobs, artifacts, general table/trace queries, SQL, and HTTP MCP.

One versioned HTTP + Arrow IPC contract serves **Web WASM**, **Native Desktop**, **`trk-client`**, **`trk-cli`**, and **AI agents (MCP/SQL)** identically across all three storage modes (`file` flat-file/in-memory, `local` Docker Postgres 17 + local Parquet, `cluster` scaled Postgres + S3).

## 1. Conventions, Auth & Headers

- **Base path:** `/v1/projects/{project}/runs/{run}/...` (`[A-Za-z0-9._-]{1,128}`, `.` and `..` forbidden).
- Use `Authorization: Bearer <token>` (or `Basic` password) for static admin tokens (`TRK_TOKEN`), scoped API keys (`trk_k_...`), or session tokens (`trk_s_...`). Interactive browsers authenticate via `HttpOnly; SameSite=Lax` session cookie (`trk_session`) issued after Google OAuth 2.0 / OIDC sign-in (with Origin/CSRF checks on state-changing cookie requests). Non-loopback listeners require `--token`, Google OAuth, or `--auth-required`.
- **RBAC roles (`none < viewer < writer < admin`):**
  - `viewer`: read-only access (runs, queries, traces, rollouts, logs, artifacts, blob downloads, SQL, MCP, watch streams).
  - `writer`: `viewer` + create/patch runs, attempts, writers, schemas, events, batches, heartbeats, stop, logs, seal, traces, rollouts, tables, blobs, artifacts.
  - `admin`: `writer` + delete runs, manage project memberships; global `admin` also manages users and all API keys/sessions.
  - `none`: no default project access unless explicitly granted via per-project memberships (`/v1/projects/{project}/members/{user_id}`).
  - Scoped API keys bound effective permissions by `min(user_role, key.role)` and optional `projects` allowlist.
- **Standard response headers on queries:**
  - `X-Trk-Snapshot`: pinned monotonic run revision (`i64`)
  - `X-Trk-Lineage-Epoch`: increments on any rewind/fork change, including the first step sample of an attempt that declared no `resume_step` (clients invalidate cached buckets when changed)
  - `X-Trk-Truncate-From`: present on a `since_snapshot` query when some attempt took over, or moved back where it takes over, after that snapshot. The answer is then a full one, and clients replace every cached bucket from this step on
  - `X-Trk-Path`: `live_ring | pyramid_band | pyramid_writer | byte_range_exact | mixed | cache`
  - `X-Trk-Width`: chosen power-of-two bucket width (`i64`)
  - `X-Trk-Rows`: returned Arrow row count
  - `X-Trk-Server-Us`: server execution time in microseconds (surfaced in the wireframe HUD)
  - `X-Trk-Instance`: serving pod/process ID
- **WASM-safe Arrow compression:** `Accept-Encoding` / `X-Trk-Arrow-Compression: lz4 | none` (default `lz4` using pure-Rust `lz4_flex`, or `none` on loopback — **never** forcing C `zstd-sys` onto `wasm32-unknown-unknown`).
- **Error envelope:** `{"error":"<Code>","message":"<terse detail>","retry_after_ms":null}` with HTTP `400` (`Invalid`), `401` (`Unauthorized`), `403` (`Forbidden`), `404` (`NotFound`), `409` (`Conflict`), `410` (`SnapshotExpired`), `413` (`TooLarge`), `429` (`Busy`), `503` (`Unavailable`).

## 2. Endpoint Matrix

### Projects, Dictionaries & Run/Attempt/Writer Handshake
| Method & Path | Content-Type (Req / Resp) | Purpose |
| --- | --- | --- |
| `GET /v1/projects` | — / `json` | List projects with run counts and active storage mode |
| `POST /v1/projects/{project}/metrics:intern` | `json` / `json` | Intern `{ metrics: [{ name, kind: "scalar"\|"fixed_counts", clock: "step"\|"wall_time", unit? }] }` → `{ ids: [i32] }` (idempotent; enforces metric type immutability) |
| `POST /v1/projects/{project}/runs` | `json` / `json` | Create or resume a run (config, git SHA/diff, `history_parent: { parent_run, fork_step_inclusive, pinned_snapshot }`, `checkpoint_inputs`, tags, group) |
| `POST /v1/projects/{project}/runs/{run}/attempts` | `json` / `json` | Create/join an attempt (idempotent on `client_attempt_token` so 64 ranks attach to **one** attempt) → `{ attempt_id, attempt_number }` |
| `POST /v1/projects/{project}/runs/{run}/attempts/{attempt}/writers` | `json` / `json` | Register `Writer { label, cluster?, node?, rank?, local_rank?, gpu?, role }` → `{ writer_id, logical_slot }` |
| `POST /v1/projects/{project}/runs/{run}/schemas` | `json` / `json` | Register `HistogramSchema` (bin edges) or MoE `Placement` (physical-to-logical expert permutation `Vec<u32>`) → `{ schema_id?, placement_id? }` |
| `GET /v1/projects/{project}/runs/{run}` | — / `json` | Run metadata, attempts, writers, lineage DAG, checkpoint provenance, visibility `watermarks`, metric dictionary. `?snapshot=N` gives the attempts, metrics and last visible step as of that snapshot; one past the head is `400` |
| `PATCH /v1/projects/{project}/runs/{run}` | `json` / `json` | Optimistic-versioned state/config/summary/tag update (`If-Match: <version>`) |
| `DELETE /v1/projects/{project}/runs/{run}` | — / `json` | Soft-delete run (`409 Conflict` while live child forks depend on it unless `?force=detach`) |
| `GET /v1/projects/{project}/runs/columns` | — / `arrow` | Columnar summary slice for 10k–127k runs table (`?filter=...&sort=...&limit=...&cursor=...&cols=...`). A page has at most 200,000 rows; `x-trk-total`, `x-trk-matched` and `x-trk-next-cursor` tell whether there are more. A cursor is an offset, so runs deleted between two pages shift the rest. To read every run, sort by `run_id:asc`, continue with `filter=run_id>{last}` and compare the number of rows with `x-trk-total` |
| `GET /v1/projects/{project}/runs/{run}/events` | — / `json` | Lifecycle events (restarts, forks, checkpoints, alerts, notes, traces); `POST` appends an event |

### Ingestion (Binary Columnar Primary + JSON Fallback)
| Method & Path | Content-Type (Req / Resp) | Purpose |
| --- | --- | --- |
| `POST /v1/projects/{project}/runs/{run}/batches` | `application/vnd.trk.batch.v1` or `application/vnd.apache.arrow.stream` or `application/json` / `json` | Append scalar or `FixedCounts` batch. Idempotent on `(project, run, attempt, writer, seq)` + BLAKE3 digest. Returns `Receipt { snapshot, duplicate, watermarks }`. |
| `POST /v1/projects/{project}/runs/{run}/heartbeat` | `json` / `json` | Writer heartbeat + explicit `step_finalized` watermark update |
| `POST /v1/projects/{project}/runs/{run}/seal` | — / `json` | Trigger immediate WAL seal into immutable Parquet + pyramids (`{"sealed": N}`) |

### Queries & Live Streaming (Arrow IPC Responses)
| Method & Path | Content-Type (Req / Resp) | Purpose |
| --- | --- | --- |
| `POST /v1/projects/{project}/runs/{run}/query` | `json` / `application/vnd.apache.arrow.file` | Unified metric query: `kind: bands \| chart \| scan \| summary \| heatmap \| find \| routing_sum`, with `view: lineage \| execution \| all_attempts`, optional `snapshot`, `since_snapshot`, `precision: exact \| f32_display`, `metrics`/`groups`, `writers`, `step_range`, `time_range_ms`, `max_buckets`. |
| `POST /v1/watch` | `json` / `text/event-stream` | Multiplexed SSE control-plane stream (HTTP/2 and HTTP/1.1; consumed via `fetch()` streaming in WASM so `Authorization: Bearer` works cleanly). Subscribes to active fleet patches (`fleet: true`), trace/rollout uploads (`tables: true`), and up to 64 runs (`runs: [...]`), emitting `hello`, `run_tick`, `fleet_patch`, `tables_changed`, and `draining` events; clients pull snapshot-pinned Arrow IPC deltas over `/query`. |
| `GET /v1/projects/{project}/runs/{run}/stream` | — / `text/event-stream` | Single-run SSE control-plane stream (consistent-hashed to the owner pod under HAProxy; PG `LISTEN`/`NOTIFY` cross-node fan-out in Mode 3) emitting `hello`, `run_tick`, and `draining` events. |
| `POST /v1/projects/{project}/runs/{run}/traces/{trace}/query` | `json` / `arrow` or `json` | `kind: flame_graph \| diff_gpu \| timeline` (`{trace}` is a step number or `latest`; returns Arrow IPC or JSON when `Accept: application/json`) |
| `GET /v1/projects/{project}/runs/{run}/tables` | — / `json` | List queryable tables (`rollouts` and custom typed tables) with steps, row counts and byte sizes |
| `POST /v1/projects/{project}/runs/{run}/tables/{table}` | `json` or `arrow` / `json` | Upload a named typed table (`{ step, columns, rows }` or Arrow IPC) stored as Parquet |
| `POST /v1/projects/{project}/runs/{run}/tables/{table}/query` | `json` / `arrow` or `json` | Filter, sort, project, paginate or random `take_rows` over typed tables or `rollouts` |
| `GET /v1/projects/{project}/runs/{run}/files/{*name}` | — / raw bytes | Read an uploaded run file or live streamed console log (`output.log`) |

### Artifacts, Blobs, SQL & Operations
| Method & Path | Purpose |
| --- | --- |
| `POST /v1/projects/{project}/blobs/presign` | Org-scoped content-addressed check (`blake3` + `size`): atomically pins `pending_refs` if `{ exists: true }`, or returns a signed `PUT /v1/blobs/upload/{token}` URL |
| `PUT /v1/blobs/upload/{token}` · `GET /v1/projects/{project}/blobs/{blake3}` | Verified content-addressed blob upload (checks token, size and BLAKE3 digest) & immutable download |
| `GET /v1/projects/{project}/artifacts` · `POST /v1/projects/{project}/artifacts` | List project artifacts or register a new immutable artifact version (`v1`, `v2`, …), update mutable aliases (`latest`, `best`), and record producer/consumer run DAG edges |
| `GET /v1/projects/{project}/artifacts/{name}/{version_or_alias}` · `PATCH ...` | Inspect an artifact version (by version or alias) with files and run DAG edges; `PATCH` moves/removes aliases, records `used_by_runs`, updates metadata, or commits a pending version |
| `POST /v1/query/sql` | Sandboxed read-only SQL (DuckDB worker or DataFusion `TableProvider`) with strict CPU/RAM/byte/time caps; returns Arrow IPC or JSON. `anomalies`, `routing` and `metrics` are pinned to `snapshot`; `runs` and `rollouts` have no history, and an answer that read them as they are now says so in `x-trk-live-tables` / `live_tables` |
| `POST /v1/mcp` | Compact JSON-RPC 2.0 MCP tool surface over HTTP (`initialize`, `tools/list`, `tools/call`: `list_runs`, `run_health`, `find_anomalies`, `compare_runs`, `straggler_summary`, `rollout_failures`, `query_sql`, `eval_matrix`, `watch_run`) |
| `GET /livez` · `GET /readyz` · `GET /v1/stats` | Unauthenticated liveness/readiness probes + storage mode & telemetry counters |

### Authentication, Google OAuth & RBAC
| Method & Path | Purpose |
| --- | --- |
| `GET /auth/login` · `GET /v1/auth/providers` | Self-contained sign-in & API key page + public provider discovery (`google`, `auth_required`, `static_token_enabled`) |
| `GET /v1/auth/google/login` · `GET /v1/auth/google/callback` | Google OAuth 2.0 / OIDC Authorization Code + PKCE (S256) flow with stateless AES-256-GCM state/nonce cookie and RS256/ES256 JWKS verification |
| `GET /v1/auth/me` · `POST /v1/auth/logout` | Inspect resolved identity/roles/project scopes; revoke active session & clear cookie |
| `GET/POST /v1/auth/api-keys` · `DELETE /v1/auth/api-keys/{id}` | List, mint (returns `trk_k_...` once; least-privilege scoped by role and projects), and revoke API keys |
| `GET /v1/auth/sessions` · `DELETE /v1/auth/sessions/{id}` | List and revoke interactive sessions |
| `GET/POST /v1/auth/users` · `PATCH /v1/auth/users/{id}` | System-admin user listing, pre-provisioning, global role updates, and account disable/enable |
| `GET /v1/projects/{project}/members` · `PUT/DELETE .../members/{user_id}` | Project-admin management of per-project role overrides (`none`, `viewer`, `writer`, `admin`) |

## 3. Binary Columnar Ingest Frame (`application/vnd.trk.batch.v1`)

Every header and array starts on an **8-byte boundary** for zero-copy slicing on x86_64, ARM, and `wasm32`. Supports two payload layouts: **Wide Step-Frame** (`layout = 1`, ideal for 1,000 metrics at one shared step → `~8.0 KB` uncompressed) and **Series Blocks** (`layout = 0`, ideal for multi-step bulk flushes & `FixedCounts`).

```text
Frame Header (48 bytes, 8-byte aligned):
  magic:     [u8; 4]  = "TRKB"
  version:   u16      = 1
  layout:    u8       (0 = SeriesBlocks, 1 = WideStepFrame)
  flags:     u8       (bit 0: frame_zstd_body)
  attempt:   i32
  writer:    i32
  seq:       i64
  n_items:   u32      (series count for layout=0; metric count for layout=1)
  n_points:  u32      (total scalar/vector points in frame)
  digest:    [u8; 16] (truncated BLAKE3 check; server computes full 32B digest for idempotency)

Layout 1 — WideStepFrame (1 shared step/time across n_items metrics, ~8 B/metric):
  step:        i64    (-1 = NULL / wall-time-only)
  time_ms:     i64    (i64::MIN = NULL)
  source_step: i64    (-1 = NULL)
  val_kind:    u8     (0 = f64, 1 = f32) | pad: [u8; 7]
  metric_ids:  [i32; n_items] (padded to 8B)
  values:      [f64; n_items] | [f32; n_items] (IEEE NaN encoded in-band; server sets value=NULL, is_nan=true)

Layout 0 — SeriesBlocks (repeated n_items times, each block padded to 8-byte boundary):
  Series Header (32 bytes, 8-byte aligned):
    metric_id:    i32
    count:        u32
    start_step:   i64  (-1 = NULL / wall-time-only)
    stride:       i64  (>0 = regular; 0 = explicit step array; -1 = no steps/NULL)
    kind:         u8   (0=ScalarF64, 1=ScalarF32, 2=FixedCountsU32, 3=FixedCountsU64)
    series_flags: u8   (bit 0: has_times_ms, bit 1: has_source_steps)
    reserved:     [u8; 6]
  [optional steps:        i64 * count]
  [optional times_ms:     i64 * count]
  [optional source_steps: i64 * count]
  If kind in {0, 1}: values: (f64 * count) | (f32 * count)
  If kind in {2, 3}: FixedCountsHeader (16 bytes): schema_id: u32, placement_id: u32, width: u32, pad: u32
                     counts: (u32 * width * count) | (u64 * width * count)
```

Max request body: `16 MiB` (`1,048,576` scalar samples per batch). JSON and Arrow are logged as a frame too, and a batch whose frame would be larger than that gets `413`.

## 4. Arrow Response Schemas (`POST /query` & `/runs/columns`)

**NaN / Null rule (strictly separated between raw vs. aggregated responses):**
- **Raw / SQL responses (`scan`, `find`, Parquet):** `value: f64?` is `NULL` when NaN, paired with `is_nan: bool = true`.
- **Aggregated tile responses (`bands`, `chart`, `summary`):** Numeric extrema/medians are **non-nullable `f32` or `f64`** carrying IEEE `NaN` when a bucket is all-NaN (preventing GPU vertex uploads from reading unmasked Arrow `0.0` null placeholder bytes). `precision: "f32_display"` guarantees uniform `f32` across multi-metric batches for 24-bit screen rendering; `"exact"` promotes mixed batches to `f64`.

| Endpoint / `kind` | Arrow Columns | Sort Order |
| --- | --- | --- |
| `bands` | `metric:i32 bucket:i64 min:f32\|f64 max:f32\|f64 median:f32\|f64 count:i64 nan_count:i64 max_step:i64 max_writer:i32` | `metric, bucket` |
| `chart` | `metric:i32 bucket:i64 min:f32\|f64 max:f32\|f64 last:f32\|f64 last_step:i64 count:i64 nan_count:i64 writer:i32` | `writer, metric, bucket` |
| `scan` | `writer:i32 metric:i32 step:i64? value:f64? is_nan:bool time_ms:i64? source_step:i64? attempt:i32 seq:i64 revision:i64` | `writer, metric, step` |
| `summary` | `writer:i32 metric:i32 minimum:f64 maximum:f64 last:f64 samples:i64 nan_count:i64` | `writer, metric` |
| `heatmap` | `layer:i32 bucket:i64 min:f32 max:f32 median:f32 count:i64 nan_count:i64` | `layer, bucket` |
| `routing_sum` | `layer:i32 expert:i32 count:u64 observed_steps:i64` | `layer, expert` |
| `find` | `metric:i32 step:i64 writer:i32 attempt:i32 value:f64? is_nan:bool` | `metric, step, writer` *(identical across DAL & API)* |
| `/runs/columns` | `run_id:i64 name:utf8 state:utf8 step:i64 spike_count:i32 nan_count:i32` + requested typed summary/config columns | Requested `sort` col + `run_id` tie-break |

See [client compatibility](compatibility.md) for the separate adapter.
