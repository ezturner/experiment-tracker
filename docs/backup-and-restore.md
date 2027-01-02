# Backup & Disaster Recovery Runbook

This runbook defines recovery objectives, storage and catalog topology, mode-specific consistent backup and restore procedures, Kubernetes `CronJob` scheduling, cross-provider object replication, and quarterly restore drill protocols for `experiment-tracker` (`trk`).

---

## 1. RPO / RTO Target Matrix

Recovery Point Objective (**RPO**, maximum data loss window) and Recovery Time Objective (**RTO**, time to restore service) depend on the active storage mode (`--mode`) and backing infrastructure:

| Mode | Catalog Backend | Payload / Segment Backend | Recommended Backup Strategy | Target RPO | Target RTO |
| --- | --- | --- | --- | --- | --- |
| **`file`** | Local CRC32C append-only journal (`catalog/`) | Local filesystem (`segments/`, `tables/`, `files/`, `blobs/`, `logs/`, `wal/`) | Quiesced writer snapshot **or** atomic CSI `VolumeSnapshot` / ZFS / Btrfs filesystem snapshot + BLAKE3/SHA-256 manifest | Backup schedule interval (typically **1h – 24h**) | **5 – 30 min** (proportional to local volume restore throughput) |
| **`sqlite`** | Embedded SQLite WAL (`catalog.db`) | Local filesystem (`segments/`, `tables/`, `files/`, `blobs/`, `logs/`, `wal/`) | Quiesced writer + `sqlite3` `VACUUM INTO` / `.backup` **or** atomic CSI `VolumeSnapshot` cloned PVC staged via `/tmp` + BLAKE3/SHA-256 manifest | Backup schedule interval (typically **15m – 24h**) | **5 – 30 min** (proportional to local volume restore throughput) |
| **`local`** | PostgreSQL 17 (connection `search_path` / `current_schema()` or `--database-schema`) | Local filesystem (`segments/`, `tables/`, `files/`, `blobs/`, `logs/`, `wal/`) | Quiesced writer `pg_dump --format=custom` (`runtime-ops`) + local volume snapshot (paired with continuous PG WAL archiving for catalog PITR) | **≤ 5 min** (PG catalog) / maintenance snapshot interval (local `wal/` & segments) | **15 – 45 min** (`pg_restore` + volume attach/copy + `trk store check`) |
| **`cluster`** | PostgreSQL 17 (`trk_cluster` or custom schema, incl. durable `trk_wal`) | S3 / GCS / Azure / S3-compatible bucket | Managed PostgreSQL PITR (RDS / Cloud SQL / `pgBackRest`) + Object Versioning & Cross-Region Replication (CRR) + daily logical `pg_dump` `CronJob` (`runtime-ops`) | **≤ 1 – 5 min** (PG PITR incl. unsealed `trk_wal`) / **seconds** (S3 Versioning + CRR) | **10 – 30 min** (promote PITR instance, point pods at DR bucket/DB, verify with `trk store check`) |

> [!IMPORTANT]
> In **`cluster`** mode, every acknowledged metric batch is persisted to PostgreSQL (`trk_wal`) before the HTTP `200` response returns, and immutable Parquet segments/sidecars/blobs/console chunks are uploaded to object storage **before** their paths are committed to PostgreSQL. Consequently, **`cluster` mode supports fully online, zero-downtime point-in-time backups** via PostgreSQL PITR + versioned object storage, whereas single-node local-WAL modes (`file`, `sqlite`, `local`) require either **quiescing the writer** or an **atomic block/filesystem snapshot** to avoid catalog-vs-WAL seal races.

---

## 2. On-Disk & Catalog Topology

Understanding which files and tables are mutable vs. immutable is essential for taking crash-consistent backups without torn reads, missing WAL frames, or split-brain restores.

### 2.1 Filesystem Layout (`<TRK_DATA>`)

In `file`, `sqlite`, and `local` modes, `--data` (`TRK_DATA`, default `/var/lib/trk` in containers) holds:

```text
<TRK_DATA>/
├── store.json              # Store identity marker: {"store_id": "<32-hex>", "mode": "...", "backends": ...}
├── writer.lock             # Advisory flock() single-writer lockfile (transient; do not copy lock state)
├── catalog/                # [mode=file only] Atomic generation-switched CRC32C catalog journal
│   ├── CURRENT             # Atomic JSON pointer: {"generation": 3}
│   ├── catalog-000003.snap # Full state snapshot at start of generation 3
│   └── catalog-000003.log  # Append-only TRKC CRC32C commit frames since generation 3 began
├── catalog.db              # [mode=sqlite only] SQLite 3 database (journal_mode=WAL, synchronous=FULL)
├── catalog.db-wal          # [mode=sqlite only] Active SQLite write-ahead log (must NEVER be dropped!)
├── catalog.db-shm          # [mode=sqlite only] Transient mmap shared-memory WAL index
├── wal/                    # Active local unsealed metric batch WAL segments (file, sqlite, local)
├── segments/               # Immutable Parquet scalar/MoE segments (*.parquet) & pyramid sidecars (*.trkp)
├── tables/                 # Immutable Parquet profiler traces, rollout tables & named custom tables
├── files/                  # Immutable / versioned run-attached file uploads
├── blobs/                  # Content-addressed BLAKE3 blobs backing artifact versions & manifests
└── logs/                   # Append-only zstd-compressed, BLAKE3-verified console log chunks
```

In `cluster` mode, `<TRK_DATA>` on each `StatefulSet` pod is an ephemeral `emptyDir` used strictly for local scratch/caching; the authoritative `store.json` marker and all `segments/`, `tables/`, `files/`, `blobs/`, and `logs/` keys live in the shared object bucket.

### 2.2 PostgreSQL 17 Schema Topology (`local` & `cluster`)

`trk` manages forward-only migrations (`schema.sql` through `schema7.sql`) inside:
- **`cluster` mode:** `trk_cluster` by default, or `--database-schema` (`TRK_DATABASE_SCHEMA`).
- **`local` mode:** the PostgreSQL connection's active `search_path` (`SELECT current_schema()`—typically `public`, but honoring custom role or database `search_path` defaults) when `--database-schema` (`TRK_DATABASE_SCHEMA`) is unset, or the explicit `--database-schema` when set.

| Category | Exact PostgreSQL Tables | Backup & Restore Notes |
| --- | --- | --- |
| **Bootstrap & Identity** | `trk_schema_migrations`, `trk_instance` | Single-row `trk_instance` (`id = 1`) stores `epoch` (writer fencing), `store_id`, `catalog_seq`, `next_ids`, and `bound` (bucket binding flag). |
| **Core Hierarchy & Metadata** | `trk_projects`, `trk_runs`, `trk_heads`, `trk_attempts`, `trk_writers`, `trk_metrics`, `trk_schemas`, `trk_events`, `trk_lineage_refs`, `trk_sweeps` | `trk_lineage_refs` records `pinned_snapshot` revisions for forked child runs so parent segments remain protected from GC. |
| **Ingest Deduplication & Cluster Coordination** | `trk_receipts`, `trk_receipt_marks`, `trk_run_leases`, `trk_catalog_log`, `trk_wal`, `trk_live` | In `cluster` mode, `trk_wal` holds acknowledged unsealed batch frames (`BYTEA`, `STORAGE EXTERNAL`) until background seal commits `trk_parts` and deletes covered WAL rows in the same transaction. |
| **Object-Referencing Tables** | `trk_parts`, `trk_tables`, `trk_blobs`, `trk_artifacts`, `trk_artifact_versions`, `trk_artifact_aliases`, `trk_artifact_edges`, `trk_console_chunks` | Every external file/object path (`trk_parts.path`, `trk_parts.sidecar`, `trk_tables.path`, `trk_console_chunks.path`) and content-addressed digest (`trk_blobs.blake3`, `trk_artifact_versions.manifest_blob` / `files`) referenced here **must** exist in local disk (`local`) or object storage (`cluster`). |

### 2.3 The `store_id` Anti-Split-Brain Invariant

`trk` binds every catalog to its payload storage via a 32-character BLAKE3 `store_id`:

- **`local` & `sqlite` modes:** `Store::open` verifies `store.json`'s `store_id` against `trk_instance.store_id` (`check_db_identity`).
- **`cluster` mode:** When `trk_instance.bound = true`, every cluster node verifies that the bucket's `store.json` object matches `trk_instance.store_id`.

If you restore a PostgreSQL dump from Store A alongside a filesystem or S3 bucket from Store B (or an uninitialized empty bucket when `bound = true`), `trk` immediately refuses to start rather than silently serving broken object pointers. **Always back up and restore the catalog and its matching `store.json` + object set as a unit.**

---

## 3. Mode-by-Mode Consistent Backup & Restore Procedures

> [!WARNING]
> **Why Naive Sequential File Copies Race With Background Sealing (`file`, `sqlite`, `local`):**
> In single-node modes, acknowledged unsealed metric batches live in local `wal/` files until background sealing writes a Parquet segment, commits the new `trk_parts` entry to the catalog, and **immediately deletes/retires the sealed WAL file**.
> If you copy the catalog at $t_0$ and copy `wal/` sequentially at $t_1$ while a writer is running, a seal completing between $t_0$ and $t_1$ deletes the WAL file before $t_1$ while its replacement Parquet segment is absent from the $t_0$ catalog snapshot—silently losing acknowledged metrics!
> Always **quiesce/stop the single-node writer** (`SIGTERM` drains requests, seals live tails via `store.close()`, and releases `writer.lock`) **or** capture an **atomic filesystem / CSI `VolumeSnapshot`** before copying `<TRK_DATA>`.

### 3.1 Mode 1: `file` (`--mode file`)

#### How `FileJournal` Guarantees Crash & Snapshot Safety
In `file` mode, `catalog/` writes both `catalog-NNNNNN.snap` and `catalog-NNNNNN.log` to disk and `fsync`s them **before** atomically replacing `catalog/CURRENT` (`tmp` → `fsync` → `rename`), deleting generation `N - 1` only **after** `CURRENT` is updated. Thus an atomic block/filesystem snapshot (`VolumeSnapshot`, ZFS/Btrfs/LVM snapshot) or a quiesced directory is always crash-consistent at whatever generation `catalog/CURRENT` names.

#### Consistent Backup Procedure (Quiesced Writer or Mounted Atomic VolumeSnapshot)
1. **Either** gracefully stop the writer (`systemctl stop trk` / scale `StatefulSet` to `0` so `Running::stop` seals live tails cleanly) **or** mount an atomic point-in-time filesystem / CSI `VolumeSnapshot` read-only at `SRC`.
2. Copy the quiescent/frozen tree and generate a relative-path BLAKE3/SHA-256 checksum manifest:

```bash
#!/usr/bin/env bash
set -euo pipefail

# SRC must be either a stopped/quiesced TRK_DATA directory or a mounted atomic VolumeSnapshot.
SRC="${TRK_DATA_SNAPSHOT:-/var/lib/trk}"
DEST="/backup/trk-file-$(date -u +%Y%m%dT%H%M%SZ)"
STAGE="${DEST}.partial"
mkdir -p "$STAGE"

# 1. Verify store marker and catalog/CURRENT generation integrity before archiving.
test -f "$SRC/store.json"
test -f "$SRC/catalog/CURRENT"
gen="$(sed -n 's/.*"generation"[[:space:]]*:[[:space:]]*\([0-9][0-9]*\).*/\1/p' "$SRC/catalog/CURRENT")"
test -n "$gen"
snap_file="$(printf '%s/catalog/catalog-%06d.snap' "$SRC" "$gen")"
test -f "$snap_file"

# 2. Copy store.json, catalog/, wal/, and immutable payload directories (exclude transient writer.lock).
cp -p "$SRC/store.json" "$STAGE/store.json"
for dir in catalog wal segments tables files blobs logs; do
  if [ -d "$SRC/$dir" ]; then
    cp -a "$SRC/$dir" "$STAGE/$dir"
  fi
done

# 3. Compute relative checksums inside $STAGE before promoting to $DEST so `-c` verification passes.
(
  cd "$STAGE"
  if command -v b3sum >/dev/null 2>&1; then
    find . -type f ! -name 'CHECKSUMS.*' -print0 | sort -z | xargs -0 b3sum > CHECKSUMS.b3
  else
    find . -type f ! -name 'CHECKSUMS.*' -print0 | sort -z | xargs -0 sha256sum > CHECKSUMS.sha256
  fi
)

mv "$STAGE" "$DEST"
echo "Backup complete: $DEST"
```

#### Restore & Post-Restore Verification (`file`)
1. Ensure **no** `trk` process is running against `RESTORE_DIR` and that `RESTORE_DIR` is **empty**.
2. Verify the checksum manifest before copying:
   ```bash
   (cd "$DEST" && if [ -f CHECKSUMS.b3 ]; then b3sum -c CHECKSUMS.b3; else sha256sum -c CHECKSUMS.sha256; fi)
   ```
3. Copy `store.json`, `catalog/`, `wal/`, `segments/`, `tables/`, `files/`, `blobs/`, and `logs/` into a staging directory on the target filesystem and atomically `mv` into `RESTORE_DIR` (ensuring UID/GID `10001:10001` ownership for containers).
4. Run segment, table, and console-chunk integrity verification **before** reopening traffic:
   ```bash
   trk store check --mode file --data "$RESTORE_DIR" --rounds 0
   ```

---

### 3.2 Mode 1b: `sqlite` (`--mode sqlite`)

> [!CAUTION]
> **NEVER copy a live `catalog.db` (or sequential `catalog.db` + `-wal` + `-shm`) with `cp`, `rsync`, or `tar`!**
> `trk` runs SQLite in `WAL` mode (`synchronous = FULL`). Copying `catalog.db` alone drops uncheckpointed transactions in `catalog.db-wal`. Worse, sequentially copying `catalog.db`, `catalog.db-wal`, and `catalog.db-shm` while a live writer is checkpointing captures torn, cross-timestamp pages that **even SQLite's `.backup` API cannot repair** (and `trk`'s `verify_wal_page_size` / SQLite `PRAGMA integrity_check` will reject).

#### Option A: Writable Mount (`VACUUM INTO` / `.backup`)
- **Catalog-only online snapshot:** On a writable host mount, `sqlite3 "$SRC/catalog.db" ".timeout 10000" "VACUUM INTO ..."` uses SQLite's transactional backup lock to produce a self-contained, single-file `catalog.db` safely even while SQLite is open.
- **Full store consistency (`catalog.db` + `wal/` + `segments/`):** To prevent background metric sealing from retiring a metric `wal/` file between `VACUUM INTO` and `cp -a wal/`, **quiesce `trk serve`** (or mount an atomic filesystem snapshot) before copying `wal/` and `segments/`:

```bash
#!/usr/bin/env bash
set -euo pipefail

# Run with `trk serve` stopped/quiesced (or against a writable mount of an atomic filesystem snapshot).
SRC="${TRK_DATA:-/var/lib/trk}"
DEST="/backup/trk-sqlite-$(date -u +%Y%m%dT%H%M%SZ)"
STAGE="${DEST}.partial"
mkdir -p "$STAGE"

test -f "$SRC/store.json"
test -f "$SRC/catalog.db"

# 1. Produce a transactionally checkpointed single-file SQLite snapshot and verify integrity.
sqlite3 "$SRC/catalog.db" ".timeout 10000" "VACUUM INTO '$STAGE/catalog.db';"
sqlite3 "$STAGE/catalog.db" "PRAGMA integrity_check;" | grep -qx "ok"

# 2. Copy store.json, wal/, and immutable payload directories.
cp -p "$SRC/store.json" "$STAGE/store.json"
for dir in wal segments tables files blobs logs; do
  if [ -d "$SRC/$dir" ]; then
    cp -a "$SRC/$dir" "$STAGE/$dir"
  fi
done

(
  cd "$STAGE"
  find . -type f ! -name 'CHECKSUMS.*' -print0 | sort -z | xargs -0 sha256sum > CHECKSUMS.sha256
)

mv "$STAGE" "$DEST"
```

#### Option B: `readOnly: true` Kubernetes PVC Mount (`backup-cronjob.yaml` Staging in `/tmp`)
In Kubernetes, `charts/experiment-tracker/templates/backup-cronjob.yaml` mounts `/var/lib/trk` **`readOnly: true`** and mounts a writable `emptyDir` at `/tmp`. Two rules apply:
1. **Point-in-time freeze required first:** Because `/var/lib/trk` is read-only and cannot acquire writer locks against another pod, you **must** either quiesce the `tracker` writer (`replicas: 0`) during the backup window **or** point `backup.sourcePvcName` at a PVC cloned from an **atomic CSI `VolumeSnapshot`**—never sequentially `cp` `catalog.db` + `-wal` from an actively mutating RWO mount.
2. **Stage into writable `/tmp` before opening SQLite:** Opening a WAL-mode database directly on a `readOnly: true` filesystem fails when SQLite attempts to create `catalog.db-shm`. Copy the frozen `catalog.db` (plus `catalog.db-wal` if present in the snapshot—do **not** copy `catalog.db-shm`, as SQLite rebuilds the WAL index automatically from `-wal`) into `/tmp`, compact into `/backup` via `sqlite3` `VACUUM INTO`, and verify `PRAGMA integrity_check`:

```bash
#!/usr/bin/env bash
set -euo pipefail

# /var/lib/trk MUST be quiesced or backed by an atomic CSI VolumeSnapshot PVC (sourcePvcName).
SRC="/var/lib/trk"
TMP_STAGE="$(mktemp -d /tmp/trk-sqlite-stage.XXXXXX)"
trap 'rm -rf "$TMP_STAGE"' EXIT

DEST="/backup/trk-sqlite-$(date -u +%Y%m%dT%H%M%SZ)"
STAGE="${DEST}.partial"
mkdir -p "$STAGE"

# Copy frozen catalog.db (+ frozen -wal if uncheckpointed at snapshot instant; omit transient -shm).
cp -p "$SRC/catalog.db" "$TMP_STAGE/catalog.db"
[ -f "$SRC/catalog.db-wal" ] && cp -p "$SRC/catalog.db-wal" "$TMP_STAGE/catalog.db-wal"

# Replay frozen WAL into a clean single-file catalog.db in $STAGE and verify page/B-tree integrity.
sqlite3 "$TMP_STAGE/catalog.db" ".timeout 10000" "VACUUM INTO '$STAGE/catalog.db';"
sqlite3 "$STAGE/catalog.db" "PRAGMA integrity_check;" | grep -qx "ok"

cp -p "$SRC/store.json" "$STAGE/store.json"
for dir in wal segments tables files blobs logs; do
  [ -d "$SRC/$dir" ] && cp -a "$SRC/$dir" "$STAGE/$dir"
done

(cd "$STAGE" && find . -type f ! -name 'CHECKSUMS.*' -print0 | sort -z | xargs -0 sha256sum > CHECKSUMS.sha256)
mv "$STAGE" "$DEST"
```

#### Restore & Post-Restore Verification (`sqlite`)
1. Verify target `RESTORE_DIR` is empty and no `trk` process holds `writer.lock`.
2. Verify `(cd "$DEST" && sha256sum -c CHECKSUMS.sha256)` and `sqlite3 "$DEST/catalog.db" "PRAGMA integrity_check;"` output `ok`.
3. Copy `store.json`, `catalog.db`, `wal/`, `segments/`, `tables/`, `files/`, `blobs/`, and `logs/` into `RESTORE_DIR` (SQLite recreates WAL/SHM files cleanly on open).
4. Verify full segment/table/console integrity:
   ```bash
   trk store check --mode sqlite --data "$RESTORE_DIR" --rounds 0
   ```

---

### 3.3 Mode 2: `local` (`--mode local` — PostgreSQL 17 + Local Disk)

> [!CAUTION]
> **Zero-Argv Credential Hygiene:** Never pass `$TRK_DATABASE_URL` or any password-bearing `postgres://user:secret@...` URI as a positional argument or `--dbname=...` flag to `pg_dump`, `pg_restore`, or `psql`—every process on the node can inspect CLI arguments via `/proc/<pid>/cmdline` (`ps aux`). Always pass connection fields via `PGHOST`, `PGPORT`, `PGUSER`, `PGDATABASE`, `PGSSLMODE`, and a `0600` `PGPASSFILE` (or `PGPASSWORD` inside an isolated single-tenant container).

#### Consistent Backup Procedure (`local`)
Because `local` mode splits state between PostgreSQL 17 and local `wal/` + `segments/`, **quiesce/stop the single-node `trk serve` writer** during the backup so `pg_dump` and local `wal/` reflect the exact same commit boundary (stopping `trk serve` gracefully seals live tails first, typically shrinking `wal/` to empty).

Remember that when `TRK_DATABASE_SCHEMA` is unset, `local` mode uses the PostgreSQL connection's active `search_path` (`SELECT current_schema()`, typically `public` unless the role or database defines a custom `search_path`).

```bash
#!/usr/bin/env bash
set -euo pipefail

# Configure password-free libpq env vars + a mode-0600 PGPASSFILE (NEVER pass password URIs on argv).
export PGHOST="${PGHOST:-pg.internal}"
export PGPORT="${PGPORT:-5432}"
export PGDATABASE="${PGDATABASE:-trk}"
export PGUSER="${PGUSER:-trk}"
export PGSSLMODE="${PGSSLMODE:-verify-full}"
export PGPASSFILE="${PGPASSFILE:-$HOME/.pgpass}" # chmod 0600: hostname:port:database:username:password

# SRC must be quiesced (trk serve stopped) so PG catalog and local wal/ cannot drift across a seal.
SRC="${TRK_DATA:-/var/lib/trk}"
DEST="/backup/trk-local-$(date -u +%Y%m%dT%H%M%SZ)"
STAGE="${DEST}.partial"
mkdir -p "$STAGE"

# 1. Resolve the active schema (explicit TRK_DATABASE_SCHEMA, else connection's current_schema()).
SCHEMA="${TRK_DATABASE_SCHEMA:-$(psql -XAt -c 'SELECT current_schema();')}"
if [ -z "$SCHEMA" ]; then
  echo "ERROR: PostgreSQL search_path resolved no current_schema(); set TRK_DATABASE_SCHEMA" >&2
  exit 1
fi

# 2. Verify store.json exists and matches PostgreSQL trk_instance.store_id.
file_store_id="$(sed -n 's/.*"store_id"[[:space:]]*:[[:space:]]*"\([0-9a-fA-F]*\)".*/\1/p' "$SRC/store.json")"
test -n "$file_store_id"
db_meta="$(psql -XAt -F '|' -c \
  "SELECT COALESCE(store_id, ''), catalog_seq, pg_current_wal_lsn()::text FROM \"${SCHEMA}\".trk_instance WHERE id = 1;")"
IFS='|' read -r db_store_id catalog_seq wal_lsn <<<"$db_meta"

if [ -n "$db_store_id" ] && [ "$file_store_id" != "$db_store_id" ]; then
  echo "ERROR: store_id mismatch between store.json ($file_store_id) and PostgreSQL ($db_store_id)" >&2
  exit 1
fi

# 3. Record PITR WAL LSN & catalog sequence bookmark.
cat > "$STAGE/backup-meta.json" <<EOF
{
  "mode": "local",
  "schema": "${SCHEMA}",
  "store_id": "${file_store_id}",
  "catalog_seq": ${catalog_seq:-0},
  "pg_wal_lsn": "${wal_lsn}",
  "created_at_utc": "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
}
EOF

# 4. Dump catalog schema in custom compressed format (zero credentials on argv).
pg_dump \
  --format=custom \
  --compress=zstd \
  --no-owner \
  --no-privileges \
  --schema="$SCHEMA" \
  --file="$STAGE/catalog.pgdump"
test -s "$STAGE/catalog.pgdump"

# 5. Copy store.json, wal/, and immutable local payload directories, then write relative checksums.
cp -p "$SRC/store.json" "$STAGE/store.json"
for dir in wal segments tables files blobs logs; do
  [ -d "$SRC/$dir" ] && cp -a "$SRC/$dir" "$STAGE/$dir"
done

(cd "$STAGE" && find . -type f ! -name 'CHECKSUMS.*' -print0 | sort -z | xargs -0 sha256sum > CHECKSUMS.sha256)
mv "$STAGE" "$DEST"
```

#### Restore & Post-Restore Verification (`local`)
1. Confirm the target data directory (`RESTORE_DIR`) is empty and verify `(cd "$DEST" && sha256sum -c CHECKSUMS.sha256)`.
2. Restore `store.json`, `wal/`, `segments/`, `tables/`, `files/`, `blobs/`, and `logs/` into `RESTORE_DIR`.
3. Restore the PostgreSQL catalog atomically inside a single transaction using `PGHOST`/`PGPORT`/`PGUSER`/`PGDATABASE`/`PGSSLMODE`/`PGPASSFILE`:
   - **Important (`CREATE SCHEMA` behavior):** A `pg_dump --schema=<schema>` archive emits `CREATE SCHEMA <schema>;` itself for non-`public` schemas. Do **not** pre-create `<schema>` manually before running `pg_restore --exit-on-error` into a clean target database, or `pg_restore` will abort with `schema already exists`. (When restoring over an existing schema in a non-production staging database—or into `public`, which already exists in fresh PostgreSQL databases—add `--clean --if-exists`.)
   ```bash
   # Clean target database (non-public custom schema created automatically by pg_restore):
   pg_restore \
     --dbname="$PGDATABASE" \
     --single-transaction \
     --exit-on-error \
     --no-owner \
     --no-privileges \
     "$DEST/catalog.pgdump"

   # Or when restoring into a database where the target schema (such as `public`) already exists:
   # pg_restore --dbname="$PGDATABASE" --clean --if-exists --single-transaction --exit-on-error --no-owner --no-privileges "$DEST/catalog.pgdump"
   ```
4. Confirm `trk_instance.store_id` matches `$RESTORE_DIR/store.json` and run `trk store check`:
   ```bash
   trk store check --mode local --data "$RESTORE_DIR" --database-schema "$SCHEMA" --rounds 0
   ```

---

### 3.4 Mode 3: `cluster` (`--mode cluster` — PostgreSQL 17 + S3 / GCS / Azure)

#### Three-Layer Production DR Architecture
1. **Continuous PostgreSQL PITR:** Enable automated backups and continuous WAL archiving on your managed PostgreSQL 17 service (`backup_retention_period = 14`–`35` days on AWS RDS, `point_in_time_recovery_enabled = true` on GCP Cloud SQL, or `pgBackRest` to an isolated DR bucket for self-hosted Postgres). Because `trk_wal` stores acknowledged unsealed metric frames inside PostgreSQL, PG PITR recovers **both** catalog state and unsealed live metrics up to the exact target second—**completely online with zero writer downtime**.
2. **Object Bucket Versioning & Cross-Region Replication (CRR):** Enable bucket versioning (`aws_s3_bucket_versioning`, GCS Object Versioning) and asynchronous cross-region replication (`enable_crr = true` in `deploy/terraform/modules/aws`) to a secondary region/account. Versioning protects against accidental object overwrite or premature deletion, while CRR maintains a hot standby bucket with seconds-level RPO.
3. **Daily Logical `pg_dump` `CronJob` (`--target runtime-ops`):** Complements cloud-provider snapshots with an immutable, portable `catalog.pgdump` (`--schema=trk_cluster`) + `pg_current_wal_lsn()` bookmark stored in a separate DR vault/PVC.

#### Aligning `gc_pitr_horizon_ms` with Backup & PITR Retention

> [!IMPORTANT]
> **Garbage Collection Retention Invariant (`gc_pitr_horizon_ms`):**
> Background compaction and run/artifact deletions mark superseded segments (`trk_parts.retired_at`) and tables (`trk_tables.retired_at`) before physical garbage collection removes unreferenced objects.
>
> Your physical GC retention window (`gc_pitr_horizon_ms` / `--grace` **and** S3/GCS noncurrent object version expiration) **MUST be greater than or equal to your PostgreSQL PITR / logical backup retention horizon**:
>
> $$\text{GC Physical Retention (`gc\_pitr\_horizon\_ms` or Bucket Noncurrent Expiration)} \;\ge\; \text{PostgreSQL PITR Window}$$
>
> *Example:* If RDS PITR retention is **14 days** (`1,209,600,000 ms`), either keep `gc_pitr_horizon_ms >= 1209600000` **or** enable S3 Bucket Versioning with `noncurrent_version_expiration >= 14 days` so restoring PostgreSQL to `T - 7 days` never encounters a pre-compaction segment that was physically purged at `T - 2 days`.

#### Air-Gapped & Cross-Provider Object Sync Matrix (All 7 S3-Compatible Providers)

When maintaining an air-gapped DR copy or replicating across heterogeneous providers, sync the entire bucket prefix (`store.json`, `segments/`, `tables/`, `files/`, `blobs/`, `logs/`) **after** capturing the `pg_dump` / PITR LSN timestamp:

| Provider | Helm Preset | Recommended Replication / Air-Gapped Sync Procedure | Provider-Specific DR Notes |
| --- | --- | --- | --- |
| **AWS S3** | `deploy/presets/values-aws-irsa.yaml` / `values-aws-s3.yaml` | Native **S3 CRR** (`deploy/terraform/modules/aws` `enable_crr = true`) or `aws s3 sync s3://<src-bucket> s3://<dr-bucket> --sse AES256` | With `sse: aws:kms`, ensure the replication/restore IAM role holds `kms:Decrypt` on source CMK and `kms:GenerateDataKey` on destination CMK. |
| **Cloudflare R2** | `deploy/presets/values-r2.yaml` | `rclone sync r2-prod:<bucket> r2-dr:<dr-bucket> --checksum --fast-list` (or download to air-gapped NAS) | Signing region **must** be `auto`; use bucket-scoped R2 API tokens (`createBucket: false`); zero egress fees simplify daily off-cloud air-gapped syncs. |
| **Google Cloud Storage (GCS)** | `deploy/presets/values-gcs-hmac.yaml` | Native dual-region/turbo replication or `gcloud storage rsync --recursive --checksums-only gs://<src> gs://<dr>` | Keep `uniform_bucket_level_access = true` and Object Versioning enabled; S3-interop restores use `https://storage.googleapis.com` with HMAC keys. |
| **MinIO** | `deploy/presets/values-minio.yaml` | MinIO Active-Passive Bucket Replication or `mc mirror --preserve --overwrite prod/trk dr/trk` | Install internal CA PEM into `~/.mc/certs/CAs/` rather than disabling TLS verification. |
| **RustFS** | `deploy/presets/values-rustfs.yaml` | `rclone sync rustfs-prod:trk /backup/objects --s3-force-path-style --checksum` (or to secondary RustFS/S3 cluster) | Uses path-style addressing (`virtualHostedStyle: false`); verify `store.json` marker is present at bucket root before switching traffic. |
| **Backblaze B2** | `deploy/presets/values-b2.yaml` | Native **B2 Cloud Replication** rule or `rclone sync b2-prod:<bucket> b2-dr:<dr-bucket> --checksum` | Region equals the middle label of `s3.<region>.backblazeb2.com` (e.g. `us-west-004`); keep `Object Lock` / file lifecycle retention ≥ PG PITR window. |
| **Ceph RGW** | `deploy/presets/values-ceph-rgw.yaml` | **Ceph RGW Multisite** zonegroup replication or `rclone sync ceph-prod:trk ceph-dr:trk --ca-cert /etc/trk/certs/ca.crt --s3-force-path-style --checksum` | Confirm multisite replication status (`radosgw-admin sync status` shows caught-up shards) before promoting a secondary zone during failover. |

#### Cluster Disaster Failover & Restore Procedure (`cluster`)
1. **Fence old writers:** Scale the primary cluster `StatefulSet` to `0` (`kubectl -n <ns> scale statefulset/tracker --replicas=0`) or revoke primary DB network ingress so stale nodes cannot commit during failover.
2. **Restore PostgreSQL 17:**
   - *PITR failover:* Restore RDS / Cloud SQL / `pgBackRest` to target timestamp $T$ (producing a fresh endpoint hostname).
   - *Logical dump restore:* Configure `PGHOST`, `PGPORT`, `PGUSER`, `PGDATABASE`, `PGSSLMODE=verify-full`, and `PGPASSFILE` (`chmod 0600`) pointing at a clean target database. Do **not** pre-run `CREATE SCHEMA trk_cluster` (`pg_restore` executes `CREATE SCHEMA trk_cluster` from the archive; pass `--clean --if-exists` only if replacing an existing schema in a staging database):
     ```bash
     pg_restore \
       --dbname="$PGDATABASE" \
       --single-transaction \
       --exit-on-error \
       --no-owner \
       --no-privileges \
       catalog.pgdump
     ```
3. **Prepare object bucket:** Point `s3.endpoint` / `s3.bucket` at the CRR standby bucket (or restore versioned objects as of timestamp $T$ / sync air-gapped objects into a clean bucket). Verify `store.json` at the bucket root matches `psql -XAt -c "SELECT store_id FROM trk_cluster.trk_instance WHERE id = 1;"`.
4. **Verify integrity before opening traffic:**
   ```bash
   TRK_DATABASE_URL="$DR_DATABASE_URL" \
   TRK_S3_ENDPOINT="$DR_S3_ENDPOINT" \
   TRK_S3_BUCKET="$DR_S3_BUCKET" \
   trk store check --mode cluster --database-schema trk_cluster --rounds 0
   ```
   *(Note: `trk` reads `TRK_DATABASE_URL` directly from its own process environment—not `argv`.)*
5. **Resume service:** Update `trk-credentials` (`TRK_DATABASE_URL`) and Helm `s3.*` values, deploy `StatefulSet` + HAProxy `router`, and confirm `GET /readyz` returns `200 ok`.

---

## 4. Kubernetes Scheduled Backup `CronJob` Guide

### 4.1 Building the `--target runtime-ops` Image

The default `experiment-tracker` (`runtime` and `runtime-api`) images intentionally omit package managers and database client binaries to minimize attack surface. Build the opt-in `runtime-ops` target—which layers Debian Trixie's `postgresql-client-17` (`pg_dump`, `pg_restore`, `psql`) and `sqlite3` onto `runtime-api`, registers `trk` (`10001:10001`) in `/etc/passwd`, and runs as numeric non-root `USER 10001:10001` (satisfying Kubernetes `runAsNonRoot: true` verification):

```bash
docker build --target runtime-ops -t ghcr.io/my-org/experiment-tracker:0.1.0-ops .
docker run --rm --entrypoint pg_dump ghcr.io/my-org/experiment-tracker:0.1.0-ops --version
docker run --rm --entrypoint sqlite3 ghcr.io/my-org/experiment-tracker:0.1.0-ops --version
```

### 4.2 Production Cluster Mode Values (`mode: cluster` + IRSA + `runtime-ops`)

`charts/experiment-tracker/templates/backup-cronjob.yaml` injects `TRK_DATABASE_URL` from `existingSecret`, `TRK_DATABASE_SCHEMA`, `TRK_S3_*`, `SSL_CERT_FILE` (when `tls.caBundle` is set), a writable `/tmp` `emptyDir`, and `/backup`.

Notice how the CronJob script converts `TRK_DATABASE_URL` in memory into `PGHOST`/`PGPORT`/`PGDATABASE`/`PGUSER`/`PGSSLMODE` plus a `0600` `/tmp/.pgpass` file (via `perl-base`, present in `runtime-ops`) and computes relative checksums inside `${STAGE}` before renaming—so **passwords never appear in `pg_dump` CLI `argv`** and `(cd "$OUT" && sha256sum -c CHECKSUMS.sha256)` validates cleanly:

```yaml
# values-dr-backup-cluster.yaml (overlay on top of values-aws-irsa.yaml or values-aws-s3.yaml)
mode: cluster
replicaCount: 3
existingSecret: trk-credentials
databaseSchema: trk_cluster

serviceAccount:
  create: true
  name: experiment-tracker
  automountServiceAccountToken: true
  annotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/experiment-tracker-s3

s3:
  authMode: irsa
  endpoint: https://s3.us-east-1.amazonaws.com
  bucket: my-org-trk-objects
  region: us-east-1
  virtualHostedStyle: true
  allowHttp: false
  createBucket: false
  sse: AES256

backup:
  enabled: true
  schedule: "0 2 * * *"
  timeZone: "Etc/UTC"
  concurrencyPolicy: Forbid
  successfulJobsHistoryLimit: 7
  failedJobsHistoryLimit: 3
  activeDeadlineSeconds: 3600
  backoffLimit: 2
  restartPolicy: OnFailure
  image:
    repository: ghcr.io/my-org/experiment-tracker
    tag: "0.1.0-ops"
    pullPolicy: IfNotPresent
  persistence:
    existingClaim: trk-dr-backups-pvc
    mountPath: /backup
  command:
    - /bin/sh
    - -ec
  args:
    - |
      trap 'rm -f /tmp/.pgpass' EXIT
      install -m 0600 /dev/null /tmp/.pgpass
      eval "$(perl -e '
        my $u = $ENV{TRK_DATABASE_URL} // die "TRK_DATABASE_URL unset\n";
        $u =~ m{^postgres(?:ql)?://([^:/?#]+)(?::([^@/?#]*))?\@(\[[^\]]+\]|[^:/?#]+)(?::(\d+))?/([^?#]+)(?:\?(.*))?$}
          or die "invalid TRK_DATABASE_URL\n";
        my ($user, $pass, $host, $port, $db, $q) = ($1, $2 // "", $3, $4 // "5432", $5, $6 // "");
        $host =~ s/^\[|\]$//g;
        s/%([0-9A-Fa-f]{2})/chr(hex($1))/eg for ($user, $pass, $db);
        my ($ssl) = ($q =~ /(?:^|&)sslmode=([^&]+)/);
        $ssl //= ($host =~ /^(?:127\.0\.0\.1|::1|localhost)$/i ? "prefer" : "verify-full");
        open my $fh, ">", "/tmp/.pgpass" or die $!;
        my @e = ($host, $port, $db, $user, $pass);
        s/([:\\])/\\$1/g for @e;
        print $fh join(":", @e), "\n";
        close $fh;
        for ([PGHOST=>$host],[PGPORT=>$port],[PGDATABASE=>$db],[PGUSER=>$user],[PGSSLMODE=>$ssl],[PGPASSFILE=>"/tmp/.pgpass"]) {
          (my $v = $_->[1]) =~ s/\x27/\x27\\\x27\x27/g;
          print "export $_->[0]=\x27$v\x27\n";
        }
      ')"
      unset TRK_DATABASE_URL
      TS="$(date -u +%Y%m%dT%H%M%SZ)"
      OUT="/backup/cluster-${TS}"
      STAGE="${OUT}.partial"
      mkdir -p "${STAGE}"
      SCHEMA="${TRK_DATABASE_SCHEMA:-trk_cluster}"
      psql -XAt -F '|' -c \
        "SELECT COALESCE(store_id, ''), catalog_seq, pg_current_wal_lsn()::text FROM \"${SCHEMA}\".trk_instance WHERE id = 1;" \
        > "${STAGE}/wal_lsn.txt"
      pg_dump \
        --format=custom \
        --compress=zstd \
        --no-owner \
        --no-privileges \
        --schema="${SCHEMA}" \
        --file="${STAGE}/catalog.pgdump"
      test -s "${STAGE}/catalog.pgdump"
      (cd "${STAGE}" && sha256sum catalog.pgdump wal_lsn.txt > CHECKSUMS.sha256)
      mv "${STAGE}" "${OUT}"
      # Prune local logical dumps older than 14 days on the backup PVC.
      find /backup -mindepth 1 -maxdepth 1 -type d -name 'cluster-*' -mtime +14 -exec rm -rf {} +
  resources:
    requests:
      cpu: 250m
      memory: 512Mi
    limits:
      memory: 2Gi
```

### 4.3 Single-Node Modes (`file` / `sqlite` / `local`) with `sourcePvcName`

In single-node modes, `backup-cronjob.yaml` mounts `sourcePvcName` (defaulting to `data-<release-fullname>-0`) **read-only** at `/var/lib/trk`:
- **Consistency requirement:**
  - For **`file`** and **`sqlite`** (disk-only single-node modes), schedule single-node `CronJob` runs either against a PVC cloned from an atomic CSI `VolumeSnapshot` (`sourcePvcName: data-tracker-0-snap-clone`) or during a planned maintenance window with `StatefulSet/tracker` scaled to `0`.
  - For **`local`** (local PVC + external PostgreSQL), **coordinated writer quiescence across both captures is mandatory**: scale `StatefulSet/tracker` to `0` (so `trk` flushes/seals and stops writing to both PostgreSQL and `/var/lib/trk`) *before* running `pg_dump` and copying the PVC. Taking a CSI `VolumeSnapshot` of `/var/lib/trk` at time $T_1$ and running a live `pg_dump` at time $T_2 \ne T_1$ without stopping the writer produces two unsynchronized recovery points.
- **RWO node affinity:** If mounting the primary `ReadWriteOnce` (`RWO`) PVC directly while `tracker-0` is present on the node (e.g. during a quiesced window or single-disk snapshot workflow), add `podAffinity` co-locating the backup pod onto the same `kubernetes.io/hostname`:

```yaml
# values-dr-backup-single-node.yaml (Mode `local`: run ONLY during a coordinated quiesced window with tracker scaled to 0)
mode: local
replicaCount: 1
existingSecret: trk-credentials
persistence:
  storageClass: gp3
  size: 100Gi

backup:
  enabled: true
  schedule: "30 3 * * *"
  concurrencyPolicy: Forbid
  # Mount the primary PVC during a quiesced maintenance window (tracker-0 scaled to 0) so pg_dump and disk files match identically:
  sourcePvcName: data-tracker-0
  image:
    repository: ghcr.io/my-org/experiment-tracker
    tag: "0.1.0-ops"
    pullPolicy: IfNotPresent
  persistence:
    existingClaim: trk-dr-backups-pvc
    mountPath: /backup
  affinity:
    podAffinity:
      preferredDuringSchedulingIgnoredDuringExecution:
        - weight: 100
          podAffinityTerm:
            labelSelector:
              matchLabels:
                app.kubernetes.io/name: experiment-tracker
                app.kubernetes.io/component: server
            topologyKey: kubernetes.io/hostname
  command:
    - /bin/sh
    - -ec
  args:
    - |
      trap 'rm -f /tmp/.pgpass' EXIT
      install -m 0600 /dev/null /tmp/.pgpass
      eval "$(perl -e '
        my $u = $ENV{TRK_DATABASE_URL} // die "TRK_DATABASE_URL unset\n";
        $u =~ m{^postgres(?:ql)?://([^:/?#]+)(?::([^@/?#]*))?\@(\[[^\]]+\]|[^:/?#]+)(?::(\d+))?/([^?#]+)(?:\?(.*))?$}
          or die "invalid TRK_DATABASE_URL\n";
        my ($user, $pass, $host, $port, $db, $q) = ($1, $2 // "", $3, $4 // "5432", $5, $6 // "");
        $host =~ s/^\[|\]$//g;
        s/%([0-9A-Fa-f]{2})/chr(hex($1))/eg for ($user, $pass, $db);
        my ($ssl) = ($q =~ /(?:^|&)sslmode=([^&]+)/);
        $ssl //= ($host =~ /^(?:127\.0\.0\.1|::1|localhost)$/i ? "prefer" : "verify-full");
        open my $fh, ">", "/tmp/.pgpass" or die $!;
        my @e = ($host, $port, $db, $user, $pass);
        s/([:\\])/\\$1/g for @e;
        print $fh join(":", @e), "\n";
        close $fh;
        for ([PGHOST=>$host],[PGPORT=>$port],[PGDATABASE=>$db],[PGUSER=>$user],[PGSSLMODE=>$ssl],[PGPASSFILE=>"/tmp/.pgpass"]) {
          (my $v = $_->[1]) =~ s/\x27/\x27\\\x27\x27/g;
          print "export $_->[0]=\x27$v\x27\n";
        }
      ')"
      unset TRK_DATABASE_URL
      TS="$(date -u +%Y%m%dT%H%M%SZ)"
      OUT="/backup/local-${TS}"
      STAGE="${OUT}.partial"
      mkdir -p "${STAGE}"
      SCHEMA="${TRK_DATABASE_SCHEMA:-$(psql -XAt -c 'SELECT current_schema();')}"
      pg_dump --format=custom --compress=zstd --no-owner --no-privileges \
        --schema="${SCHEMA}" \
        --file="${STAGE}/catalog.pgdump"
      test -s "${STAGE}/catalog.pgdump"
      cp -p /var/lib/trk/store.json "${STAGE}/store.json"
      for d in wal segments tables files blobs logs; do
        [ -d "/var/lib/trk/${d}" ] && cp -a "/var/lib/trk/${d}" "${STAGE}/${d}"
      done
      (cd "${STAGE}" && find . -type f ! -name 'CHECKSUMS.*' -print0 | sort -z | xargs -0 sha256sum > CHECKSUMS.sha256)
      mv "${STAGE}" "${OUT}"
```

---

## 5. Quarterly Restore Drill Checklist & Secret / KMS Rotation

### 5.1 Quarterly Restore Drill Checklist (Non-Destructive Isolated Verification)

Untested backups are not a disaster recovery plan. Execute and log this drill **at least once per quarter** (and after every major PostgreSQL or storage migration) against an **isolated PostgreSQL database and isolated read-only or cloned DR bucket**—never against the live production database:

- [ ] **1. Select random recent backup artifact:** Pick both the latest scheduled `catalog.pgdump` from `/backup` and a PITR recovery timestamp $T_{\text{drill}}$ within the last 7 days.
- [ ] **2. Verify backup archive checksums:** Run `(cd "$BACKUP_DIR" && sha256sum -c CHECKSUMS.sha256)` (or `b3sum -c CHECKSUMS.b3`) and confirm zero modified or truncated files before touching any database.
- [ ] **3. Provision isolated drill database & verify target host:**
  - Spin up an isolated PostgreSQL 17 instance (or RDS PITR clone `trk-dr-drill-YYYYMMDD`) and export `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGSSLMODE=verify-full`, and a `0600` `PGPASSFILE` pointing exclusively at the isolated drill host.
  - Confirm connection target before restoring (zero credentials on `argv`):
    ```bash
    psql -XAt -c "SELECT inet_server_addr(), current_database();"
    ```
- [ ] **4. Execute transactional restore:** Into the clean drill database (without pre-creating `trk_cluster`, so `pg_restore` creates it cleanly), run:
  ```bash
  pg_restore --dbname="$PGDATABASE" --single-transaction --exit-on-error --no-owner --no-privileges catalog.pgdump
  ```
  and record wall-clock duration.
- [ ] **5. Verify `store_id` binding:** Query `psql -XAt -c "SELECT store_id, catalog_seq, bound FROM trk_cluster.trk_instance WHERE id = 1;"` and confirm `store_id` matches `store.json` in the DR/replicated bucket (or restored data directory).
- [ ] **6. Run `trk store check` against the restored catalog & objects:**
  ```bash
  TRK_DATABASE_URL="$DRILL_DATABASE_URL" \
  TRK_S3_ENDPOINT="$DR_S3_ENDPOINT" \
  TRK_S3_BUCKET="$DR_S3_BUCKET" \
  trk store check --mode cluster --database-schema trk_cluster --rounds 0
  ```
  Confirm **0 integrity problems** across all live `segments`, `tables` (traces/rollouts/custom tables), and `console_chunks`.
- [ ] **7. Smoke-test read API & UI queries:** Boot a read-only or staging `trk serve` instance against the drill store, run a representative DataFusion SQL query (`/v1/query/sql`) and metric history fetch, and confirm expected project/run counts.
- [ ] **8. Record RPO/RTO & tear down drill resources:** Record actual measured RTO (target `< 30 min`) and RPO gap, then drop the temporary drill RDS clone / database, remove `/tmp/.pgpass`, and delete scratch volumes.

### 5.2 Secret & KMS Key Rotation During Backup / DR Lifecycles

1. **API Bearer Token (`TRK_TOKEN`):**
   - `TRK_TOKEN` authenticates live HTTP/SSE clients and is **not** embedded inside `store.json`, Parquet segments, or PostgreSQL catalog tables. Rotating `TRK_TOKEN` in `existingSecret` has zero impact on historical backups or restores.
2. **PostgreSQL & S3 Access Credentials (`TRK_DATABASE_URL`, `TRK_S3_ACCESS_KEY`, `TRK_S3_SECRET_KEY`):**
   - Because backups use `--no-owner --no-privileges` and never hardcode credentials inside `manifest` or `store.json`, rotating database passwords, GCS HMAC keys, R2 tokens, or IRSA role ARNs requires updating only the Kubernetes `Secret` (`existingSecret`), followed by a rolling restart of `StatefulSet/tracker` (the next `CronJob` pod automatically picks up the updated `Secret` via `secretKeyRef`).
3. **KMS Customer-Managed Keys (`SSE-KMS` / Cloud KMS CMEK) — Critical DR Retention Rule:**
   - Enabling automatic annual CMK backing-key rotation in AWS KMS or GCP Cloud KMS is completely transparent because KMS retains prior backing key material for decryption automatically.
   - **Never delete or disable a retired KMS key ARN** when switching `s3.sseKmsKeyId` or RDS KMS keys until **every** S3 object version, CRR replica object, RDS automated/manual snapshot, and encrypted backup PVC volume encrypted under the old CMK has aged past your full DR retention horizon (or been re-encrypted in place via S3 Batch Operations / `rclone` server-side copy).
   - Keep `kms:Decrypt` and `kms:DescribeKey` permissions for **both** the active CMK ARN and any historical CMK ARNs attached to the `experiment-tracker` IRSA / DR restore IAM role, and use AWS KMS Multi-Region Keys (`mrk-*`) or explicit destination-region CMK re-encryption on S3 CRR rules so cross-region failover continues working even if the primary region's KMS control plane is unreachable.
