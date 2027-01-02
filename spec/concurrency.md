# Concurrency, Consistency, and Failure Recovery

> This design includes planned capabilities. See the [user guide](../docs/guide.md) for the supported operations.

This specification closes the multi-pod, multi-rank, and crash-safety edge cases for `trk`'s **stateful-hot (run-affinity), stateless-cold (object-store authoritative)** architecture.

## 1. Run-Affinity Ownership & Split-Brain Fencing

In `cluster` mode, an L7 load balancer (Envoy/HAProxy) consistently hashes `/v1/projects/{project}/runs/{run}/*` to a primary owner pod. During rolling deploys, HPA scale events, or network partitions, two pods can briefly receive writes for the same run. `trk` prevents split-brain corruption via **PostgreSQL-fenced run leases**:

1. **Epoch lease in PostgreSQL (`trk_run_leases`):**
   `(run_key PRIMARY KEY, owner_id TEXT, epoch BIGINT, lease_until TIMESTAMPTZ)`. All expiry comparisons strictly use PostgreSQL server time `now()` (never pod wall clocks).
2. **Acquiring ownership:** When a pod receives a write for an unowned run (or `lease_until <= now()`), it atomically increments `epoch = epoch + 1`, sets `owner_id = self`, and renews every `5s` (`lease_ttl = 15s`).
3. **True split-brain fencing (no epoch-in-key race):**
   - S3 Express WAL slots use **epoch-free monotonic paths** (`wal/{run}/{revision_hi}`) with `If-None-Match: *` and carry `epoch` inside the payload header.
   - **A write is NEVER committed or acknowledged upon S3 PUT alone.** The owner must complete the single coalesced PostgreSQL commit:
     `UPDATE trk_heads SET head = $new, last_wal = $key WHERE run_key = $1 AND epoch = $2 AND lease_until > now()`.
   - Every manifest/compaction swap in Postgres likewise asserts `WHERE run_key = $1 AND epoch = $2`. If a paused pod loses its lease, its Postgres commit fails with `LeaseLost`; it immediately drops its mutable live ring and forwards to `owner_id` or returns `503 Unavailable` (`Retry-After: 250ms`).
4. **Fast graceful shutdown (`SIGTERM`):** On pod termination, the owner marks owned runs `draining`, flushes **only** the active `8–30 ms` WAL buffer (`< 100 ms`), immediately releases `trk_run_leases`, and exits cleanly (Parquet sealing on shutdown is strictly time-bounded best effort, never blocking termination for 4 GiB flushes).

## 2. Group-Commit WAL & Cross-Pod Read-Your-Writes

Every `POST /batches` returns `Receipt { snapshot, duplicate, watermarks }`. Durability modes are strictly scoped by deployment topology:

| Durability Policy | Allowed Modes | Write Commit & Idempotency Point | Read-Your-Writes Guarantee |
| --- | --- | --- | --- |
| **`cloud_group_commit`** | **Required in `--mode cluster`** | Owner coalesces concurrent rank writes for `8–30 ms` (or 64 batches / 4 MiB) into **one** compressed binary WAL batch written to S3 Express (`wal/{run}/{rev}`, `If-None-Match: *`) or Postgres binary batch table, followed by **one fenced Postgres transaction** checking receipts + advancing `trk_heads`. | Any pod reads `trk_heads` from Postgres primary (`head >= snapshot`), merges unsealed WAL batches + sealed Parquet, and returns exact parity. **Zero data loss on instant pod `SIGKILL`.** |
| **`local_wal`** | **Strictly single-node (`--mode file`, `--mode local`, `--mode sqlite`) — BANNED in multi-pod ephemeral `--mode cluster`** | Owner coalesces for up to `8 ms` into **one `fdatasync`** on local NVMe binary WAL (logging idempotency receipt records directly inside the WAL!) + atomic live ring publish (`1.54 ms p50 / 2.59 ms p95` in a [prototype](../benchmarks/storage/README.md#52-bench-4-results-binary-group-commit-wal--live-ring-buffer--singleflight) without receipts). On seal, segments + receipts + covered revision commit in **one atomic seal transaction**. | Single-process authority owns both live ring and sealed segments; crash recovery replays CRC32C-verified WAL frames + receipts before serving traffic. |

**Idempotency under concurrency:** `(project, run, attempt, writer, seq)` + BLAKE3 digest is checked atomically per batch inside the group-commit step (or WAL-indexed receipt map in `local_wal`). Duplicate retries return the original `snapshot` (`duplicate = true`); conflicting bytes fail only that individual batch with `409 Conflict` without aborting sibling batches in the same group commit.

## 3. Singleflight, Backpressure & Memory Budgets

| Mechanism | Rule |
| --- | --- |
| **Detached singleflight coalescing** | Concurrent identical query keys `(run_key, snapshot, query_hash)` subscribe to a **detached `tokio::spawn` leader task** broadcasting `Arc<Bytes>`. If the initiating HTTP viewer disconnects/zooms mid-query, coalesced waiters still receive the completed result without cancellation cascades. |
| **Bounded live ring + async dual-watermark eviction** | Each process sets `TRK_LIVE_RING_MIB` (default `1024 MiB` local / `4096 MiB` cluster). Crossing **`70%` (`soft_limit`)** wakes background async seal-eviction workers (LRU active run seals to Parquet without blocking writers). Crossing **`95%` (`hard_limit`)** applies immediate backpressure (`429 Busy` + `Retry-After`) — **never** executing synchronous Parquet encoding inline on a writer task. |
| **Tiered read caches** | Separate bounded budgets for Parquet footers (`64 MiB`, pinned), immutable segment byte ranges (`TRK_CACHE_MIB`), NVMe disk cache (`TRK_NVME_CACHE_GIB`), and serialized Arrow query results (`TRK_CACHE_MIB / 4`). |
| **Separate admission pools** | Ingest (`/batches`), interactive UI queries (`/query`), and heavy ad-hoc SQL (`/query/sql`) run on **separate Tokio/semaphore pools** so heavy SQL scans cannot starve live writes or 120 FPS dashboard zooms. |
| **Compaction I/O throttling** | Background sealers and compactors run on a low-priority pool capped at `<= 25%` of host CPU cores and `<= 200 MiB/s` disk/S3 bandwidth. |

## 4. Database Consistency & Mode 1 Lock-Free Reader Design

- **PostgreSQL primary for all manifests (`local` & `cluster`):** All manifest and lease queries (`trk_heads`, `trk_parts`, `trk_run_leases`) MUST hit the writable PostgreSQL primary (never an async read replica). Connection pools are capped (`TRK_POOL`, PgBouncer transaction pooling for large clusters).
- **Mode 1 (`--mode file` — In-Memory + Flat-File):** Uses an **append-only CRC32C catalog journal (`catalog.log`)** + periodic compacted snapshot (`catalog.snap`) switched via atomic **`CURRENT` rename** (`write tmp → fsync → rename → fsync dir`) instead of rewriting a full manifest on every heartbeat. The next snapshot and its empty journal are both durable before `CURRENT` names them, and nothing is committed while it is unclear which generation it names. The server holds `LOCK_EX` on `writer.lock`, for as long as anything can still write through the store; direct read-only inspection (`trk ui ./data`) opens `CURRENT` + immutable Parquet/WAL lock-free without colliding with a running server.
- **SQLite opt-in (`--mode sqlite`):** Single-writer pool (`max_connections = 1`) + read pool in WAL mode (`synchronous = FULL`, `busy_timeout = 5000ms`), single-process only.

## 5. Crash-Recovery Matrix (Tested by Fault Injection)

| Crash Point | Recovery Guarantee |
| --- | --- |
| After WAL append, before `fdatasync` / ack | Unacknowledged batch may be dropped; torn trailing WAL frame truncated via CRC32C; `trk-client` replays from local disk WAL. |
| Bytes changed inside a journal or the newest WAL file | Not a crash. A bad frame with anything written after it stops the start with the file and offset, and changes nothing, so that the records behind it can still be recovered. |
| `CURRENT`, the snapshot or the journal it names is missing | Not a crash either: only the first start finds none of them. An incomplete restore stops the start and changes nothing. |
| After `fdatasync` / group-commit, before HTTP ack | Client retries identical bytes → receipt map returns original `snapshot` (`duplicate = true`); zero double-counting. |
| After Parquet + pyramid upload, before manifest commit | Unreferenced objects ignored by readers and swept by orphan GC after grace window; WAL still holds data and re-seals cleanly. |
| After manifest commit, before WAL retirement | Manifest records covered WAL revision range; startup/sealer skips committed revisions and retires WAL cleanly. |
| Late correction arrives for an already-sealed bucket | Correction lands in WAL/L0 with higher `seq`; query planner bypasses precomputed tiles *only* for the affected `(writer, bucket)` until compaction rebuilds that tile. |
