# Data Management: Compaction, GC, Versioning, Backup & Security

> This design includes planned capabilities. See the [user guide](../docs/guide.md) for the supported operations.

This page defines the full data lifecycle after data is written — snapshot-safe compaction, grace-window garbage collection, format upgrades, disaster recovery, and security/secret hygiene.

## 1. Snapshot-Safe Compaction State Machine (L0 → L1 → L2)

| Level | Trigger | Target Size & Clustering | Precomputed Caches |
| --- | --- | --- | --- |
| **WAL (Active)** | Live ingest | Group-commit binary frames (`<= 64 MiB` or `5–15 min`) | Live in-memory ring buffer |
| **L0 (Sealed micro-segment)** | Seal trigger (`64 MiB` or `5–15 min` or run finish / `POST /seal`) | Single-run metric-clustered Parquet (`BSS+Delta+Zstd1`, 8 cols including `revision: i64`), sorted by `(metric, writer, step)` | `w = 16, 64` per-writer tiles with `(last_step, last_seq)`; Band tiles only for complete non-overlapping buckets |
| **L1 (Compacted run segment)** | `>= 8` overlapping/adjacent L0 segments or `>= 128 MiB` | Merged **64–256 MiB** single-run metric-clustered Parquet (resolving late corrections while honoring snapshot watermarks below) | Full dyadic pyramid (`16, 64, 256, 1024, 4096, 16384`) + precomputed Band tiles + 256-step `u64` MoE routing blocks |
| **L2 (Finished run archive)** | Terminal state (`finished`/`failed`) + 15 min idle | Optimal compacted Parquet (or optional **Vortex Compact**) with `1–4` files for a 393k-step run | Immutable CDN-cacheable Band + writer pyramids |

### Snapshot-Watermark Compaction Invariant (Protects Forks & `snap=` URLs)
Because HTTP readers are stateless (they never explicitly "release" a snapshot) and child forks permanently pin `pinned_snapshot` on a parent run:
1. Compute `pinned_revs = { all fork_pinned_snapshots(run) } ∪ { recent_revs within snapshot_retention_window (default 1h) }`.
2. Compaction may physically drop an overwritten `(metric, writer, step, seq_old, rev_old)` row **only if** no `p ∈ pinned_revs` satisfies `rev_old <= p < rev_new`. The transaction that swaps the segments checks the fork pins again: one that arrived during the merge, through any node, makes the compactor choose its inputs anew.
3. Requests specifying an explicit `snapshot` older than `snapshot_retention_window` that is not in `fork_pinned_snapshots` return **`410 SnapshotExpired`** (prompting the UI to re-pin to `head`). Retention is checked before any cache, so an expired snapshot is refused even where its answer is still cached.
4. **Non-blocking retirement (`retired_at`):** Compaction writes *new* immutable objects, inserts the new `trk_parts` rows, and sets **`retired_at = now()`** on replaced `trk_parts` rows in one `epoch`-fenced manifest transaction (never immediately deleting the `trk_parts` row).

## 2. Deletion, Reference Counting & Garbage Collection

1. **Fork parent reference protection:**
   - Creating a child run with `history_parent = (parent_run, fork_step, pinned_snapshot)` inserts a row in `trk_lineage_refs(parent_run_id, child_run_id, pinned_snapshot)`.
   - `DELETE /runs/{parent}` returns `409 Conflict` while live children exist (or with `?force=detach`, soft-deletes the parent UI entry while keeping segments up to `max(pinned_snapshot)` pinned until all children are deleted). A hidden child still counts while a visible run descends from it, since that run reads the parent through it.
2. **Org-scoped content-addressed blob ref-counting (no poisoning / no expiry race):**
   - `trk_blobs(org_id, blake3, size_bytes, store_alias, ref_count, pending_refs, expires_at, created_at, deleted_at, PRIMARY KEY(org_id, blake3))` scopes deduplication per organization (preventing cross-tenant hash poisoning) and verifies content hashes (`x-amz-checksum-sha256` / staged verification).
   - `POST /blobs/presign` atomically increments `pending_refs` and extends `expires_at = now() + 24h` whenever returning `{ exists: true }`, eliminating any race with GC expiry before `POST /artifacts` commits.
3. **Grace-window GC & orphan sweeper (`retired_at`, never raw `LastModified` on live segments):**
   - **Retired segments:** GC deletes `trk_parts` rows and their S3/disk objects **only when** `retired_at < now() - grace_window (default 24h)` AND no `trk_lineage_refs` pins their revision range. This prevents freshly compacted L0 segments whose S3 `LastModified` is days old from being deleted under active readers.
   - **Uncommitted orphans:** A separate orphan scan lists objects with `LastModified < now() - 24h` that were *never* committed to `trk_parts` or `trk_blobs` (e.g., crashed uploads) and sweeps them in batched deletes.
   - **MVP safety:** MVP exposes `trk store gc --dry-run` (reporting reclaimable bytes) before enabling unattended physical deletion.

## 3. Schema & Format Evolution

- **Catalog migrations:** Forward-only versioned SQL migrations (`trk_schema_migrations`) run automatically on startup under `pg_advisory_xact_lock`.
- **WAL framing:** 4-byte magic (`TRKW`) + `u16` version + CRC32C per frame; readers support current + previous major WAL versions.
- **Segment format manifest:** Each `trk_parts` row records `format: "parquet_v1" | "vortex_v1" | "lance_v2"` and `schema_version: u16`. Adopting Vortex Compact or Lance applies cleanly to new seals without rewriting history.
- **Disposable caches:** Pyramids and columnar summary caches carry a `cache_version` key and rebuild lazily from authoritative Parquet.

## 4. Backup, Restore, Export & Portability

- **Zero lock-in export:** Authoritative history is standard single-run sorted Parquet (`BSS+Delta+Zstd1`) with explicit `is_nan` and `revision` columns — directly readable by DuckDB, Polars, PyArrow, or `trk export --format parquet <dir>`.
- **Consistent backup:** Because segments are immutable and never overwritten in place, PostgreSQL PITR / `pg_dump` paired with S3 bucket versioning (or local directory snapshot) restores to any consistent point in time. A start refuses a directory without its catalog and a bucket without the cluster's marker; `trk store check` finds missing or damaged segments, profiles and rollouts.

## 5. Security, Multi-Tenancy & Secret Hygiene

| Control | Specification |
| --- | --- |
| **AuthN & Scoped Tokens** | Local loopback (host `trk` + containerized Postgres): zero-friction dev mode. Non-loopback / cluster: hashed API keys (Argon2id/SHA-256 prefix) + optional OIDC/SSO with scopes `project:read`, `project:write`, `project:admin`, `share:readonly`. |
| **SQL & MCP Sandboxing** | Read-only SQL injects project/run auth predicates *before* execution, enforces `enable_external_access = false` on DuckDB workers, and caps RAM (`512 MiB`–`2 GiB`), threads, bytes scanned, and runtime (`30s`). |
| **Automatic Secret Redaction** | `trk-client` and `trk-server` scrub secret patterns (`*_KEY`, `*_TOKEN`, `*_SECRET`, `*_PASSWORD`, AWS/HF/GitHub tokens, bearer headers) from captured env dumps, CLI args, configs, and console logs **before** persisting to WAL or catalog. |
| **Public Read-Only Projects** | Finished L2 immutable Band/Parquet responses emit `Cache-Control: public, max-age=31536000, immutable` for CDN caching while write/admin routes stay authenticated. |
