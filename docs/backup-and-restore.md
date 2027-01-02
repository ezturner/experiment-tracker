# Backup & Disaster Recovery Runbook

This runbook defines recovery objectives, storage and catalog topology, mode-specific consistent backup and restore procedures, Kubernetes `CronJob` scheduling, cross-provider object replication, and quarterly restore drill protocols for `experiment-tracker` (`trk`).

---

## 1. RPO / RTO Target Matrix

Recovery Point Objective (**RPO**, maximum data loss window) and Recovery Time Objective (**RTO**, time to restore service) depend on the active storage mode (`--mode`) and backing infrastructure:

| Mode | Catalog Backend | Payload / Segment Backend | Recommended Backup Strategy | Target RPO | Target RTO |
| --- | --- | --- | --- | --- | --- |
| **`file`** | Local CRC32C append-only journal (`catalog/`) | Local filesystem (`segments/`, `tables/`, `files/`, `blobs/`, `logs/`, `wal/`) | Scheduled `CURRENT` generation-safe directory snapshot + BLAKE3 manifest (or volume snapshot during maintenance window) | Backup schedule interval (typically **1h – 24h**) | **5 – 30 min** (proportional to local volume restore throughput) |
| **`sqlite`** | Embedded SQLite WAL (`catalog.db`) | Local filesystem (`segments/`, `tables/`, `files/`, `blobs/`, `logs/`, `wal/`) | Online `sqlite3` `.backup` / `VACUUM INTO` snapshot (via `/tmp` scratch staging when source PVC is read-only) + directory snapshot & BLAKE3 manifest | Backup schedule interval (typically **15m – 24h**) | **5 – 30 min** (proportional to local volume restore throughput) |
| **`local`** | PostgreSQL 17 (`public` or custom schema) | Local filesystem (`segments/`, `tables/`, `files/`, `blobs/`, `logs/`, `wal/`) | Continuous PostgreSQL WAL archiving / PITR + scheduled `pg_dump --format=custom` (`runtime-ops`) + local immutable directory snapshot | **≤ 5 min** (PG catalog) / snapshot interval (unsealed local `wal/` & segments) | **15 – 45 min** (`pg_restore` + volume attach/copy + `trk store check`) |
| **`cluster`** | PostgreSQL 17 (`trk_cluster` or custom schema, incl. durable `trk_wal`) | S3 / GCS / Azure / S3-compatible bucket | Managed PostgreSQL PITR (RDS / Cloud SQL / `pgBackRest`) + Object Versioning & Cross-Region Replication (CRR) + daily logical `pg_dump` `CronJob` (`runtime-ops`) | **≤ 1 – 5 min** (PG PITR incl. unsealed `trk_wal`) / **seconds** (S3 Versioning + CRR) | **10 – 30 min** (promote PITR instance, point pods at DR bucket/DB, verify with `trk store check`) |

> [!IMPORTANT]
> In **`cluster`** mode, every acknowledged metric batch is persisted to PostgreSQL (`trk_wal`) before the HTTP `200` response returns, and immutable Parquet segments/sidecars/blobs/console chunks are uploaded to object storage **before** their paths are committed to PostgreSQL. Consequently, pairing **PostgreSQL PITR** with **versioned object storage** yields near-zero RPO across both metadata and unsealed live metrics without stopping writers.

---

## 2. On-Disk & Catalog Topology

Understanding which files and tables are mutable vs. immutable is essential for taking crash-consistent backups without torn reads or split-brain restores.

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

`trk` manages forward-only migrations (`schema.sql` through `schema7.sql`) inside `public` (default for `local`), `trk_cluster` (default for `cluster`), or `--database-schema` (`TRK_DATABASE_SCHEMA`).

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

### 3.1 Mode 1: `file` (`--mode file`)

#### How `FileJournal` Guarantees Generation Safety
In `file` mode, `catalog/` writes both `catalog-NNNNNN.snap` and `catalog-NNNNNN.log` to disk and `fsync`s them **before** atomically replacing `catalog/CURRENT` (`tmp` → `fsync` → `rename`), and deletes generation `N - 1` only **after** `CURRENT` is updated.

#### Online Consistent Backup (`CURRENT` Generation-Match Snapshot)
If you cannot briefly stop `trk serve` (quiesced backup via `SIGTERM` is always simplest), capture `catalog/` in a generation-checked retry loop so a concurrent background compaction at 64 MiB never produces a mismatched `.snap`/`.log` pair:

```bash
#!/usr/bin/env bash
set -euo pipefail

SRC="${TRK_DATA:-/var/lib/trk}"
DEST="/backup/trk-file-$(date -u +%Y%m%dT%H%M%SZ)"
STAGE="${DEST}.partial"
mkdir -p "$STAGE"

# 1. Verify source store marker exists before snapshotting.
test -f "$SRC/store.json"
cp -p "$SRC/store.json" "$STAGE/store.json"

# 2. Copy catalog/ with a CURRENT generation-match loop (guards against concurrent compaction).
attempt=0
while true; do
  attempt=$((attempt + 1))
  if [ "$attempt" -gt 5 ]; then
    echo "ERROR: catalog/CURRENT changed across 5 consecutive snapshot attempts" >&2
    exit 1
  fi
  rm -rf "$STAGE/catalog"
  mkdir -p "$STAGE/catalog"
  gen_before="$(tr -d '[:space:]' < "$SRC/catalog/CURRENT")"
  cp -p "$SRC/catalog/CURRENT" "$STAGE/catalog/CURRENT"
  cp -p "$SRC"/catalog/catalog-* "$STAGE/catalog/"
  gen_after="$(tr -d '[:space:]' < "$SRC/catalog/CURRENT")"
  if [ "$gen_before" = "$gen_after" ]; then
    break
  fi
done

# 3. Copy WAL and immutable payload directories (never copy writer.lock).
for dir in wal segments tables files blobs logs; do
  if [ -d "$SRC/$dir" ]; then
    cp -a "$SRC/$dir" "$STAGE/$dir"
  fi
done

# 4. Generate a cryptographic digest manifest (BLAKE3 via b3sum if installed, else SHA-256).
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
1. Ensure **no** `trk` process is running against the target path (`RESTORE_DIR`) and that `RESTORE_DIR` is **empty**.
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
> **NEVER copy a live `catalog.db` with plain `cp`, `rsync`, or `tar`!**
> `trk` runs SQLite in `WAL` mode (`synchronous = FULL`). Copying `catalog.db` without checkpointing or without atomically snapshotting via SQLite's online backup API / `VACUUM INTO` either silently drops uncheckpointed transactions in `catalog.db-wal` or captures torn pages mid-checkpoint (which `trk`'s `verify_wal_page_size` and SQLite page checks will immediately reject as corrupt).

#### Option A: Online Backup When Source Directory Is Writable
Use `VACUUM INTO` (or `sqlite3`'s `.backup` API), which acquires a consistent SQLite read snapshot while writers continue:

```bash
#!/usr/bin/env bash
set -euo pipefail

SRC="${TRK_DATA:-/var/lib/trk}"
DEST="/backup/trk-sqlite-$(date -u +%Y%m%dT%H%M%SZ)"
STAGE="${DEST}.partial"
mkdir -p "$STAGE"

test -f "$SRC/store.json"
test -f "$SRC/catalog.db"

# 1. Capture a transactionally consistent, self-contained SQLite snapshot first.
sqlite3 "$SRC/catalog.db" ".timeout 10000" "VACUUM INTO '$STAGE/catalog.db';"
sqlite3 "$STAGE/catalog.db" "PRAGMA quick_check;" | grep -qx "ok"

# 2. Copy store.json, wal/, and immutable object directories.
cp -p "$SRC/store.json" "$STAGE/store.json"
for dir in wal segments tables files blobs logs; do
  if [ -d "$SRC/$dir" ]; then
    cp -a "$SRC/$dir" "$STAGE/$dir"
  fi
done

mv "$STAGE" "$DEST"
```

#### Option B: Read-Only Kubernetes PVC Staging in `/tmp` (`backup-cronjob.yaml`)
In Kubernetes, `charts/experiment-tracker/templates/backup-cronjob.yaml` mounts the `StatefulSet` data PVC **read-only** at `/var/lib/trk` (`readOnly: true`) and mounts a writable `emptyDir` at `/tmp`. Opening a WAL-mode database directly on a read-only mount fails if SQLite needs to create `catalog.db-shm` or acquire lockfiles.

Always stage `catalog.db` **together with `catalog.db-wal` and `catalog.db-shm`** into `/tmp` before running `VACUUM INTO` (and if `trk` is actively writing on the PVC, prefer running the backup during a brief maintenance quiesce or using `python3`'s built-in `sqlite3.Connection.backup()` from a staged copy):

```bash
#!/usr/bin/env bash
set -euo pipefail

SRC="/var/lib/trk"
TMP_STAGE="$(mktemp -d /tmp/trk-sqlite-stage.XXXXXX)"
trap 'rm -rf "$TMP_STAGE"' EXIT

DEST="/backup/trk-sqlite-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$DEST.partial"

# Copy catalog.db + sibling -wal/-shm files into writable /tmp scratch (never writes to /var/lib/trk).
cp -p "$SRC/catalog.db" "$TMP_STAGE/catalog.db"
[ -f "$SRC/catalog.db-wal" ] && cp -p "$SRC/catalog.db-wal" "$TMP_STAGE/catalog.db-wal"
[ -f "$SRC/catalog.db-shm" ] && cp -p "$SRC/catalog.db-shm" "$TMP_STAGE/catalog.db-shm"

# Compact & replay WAL into a clean single-file catalog.db in /backup, then verify integrity.
python3 - "$TMP_STAGE/catalog.db" "$DEST.partial/catalog.db" <<'PY'
import sqlite3, sys
src_path, dst_path = sys.argv[1], sys.argv[2]
with sqlite3.connect(src_path) as src, sqlite3.connect(dst_path) as dst:
    src.backup(dst)
with sqlite3.connect(dst_path) as check:
    res = check.execute("PRAGMA integrity_check;").fetchone()[0]
    if res != "ok":
        raise SystemExit(f"SQLite integrity_check failed: {res}")
PY

cp -p "$SRC/store.json" "$DEST.partial/store.json"
for dir in wal segments tables files blobs logs; do
  [ -d "$SRC/$dir" ] && cp -a "$SRC/$dir" "$DEST.partial/$dir"
done

mv "$DEST.partial" "$DEST"
```

#### Restore & Post-Restore Verification (`sqlite`)
1. Verify target `RESTORE_DIR` is empty and no `trk` process holds `writer.lock`.
2. Verify `sqlite3 "$DEST/catalog.db" "PRAGMA integrity_check;"` outputs `ok` and checksums match.
3. Copy `store.json`, `catalog.db`, `wal/`, `segments/`, `tables/`, `files/`, `blobs/`, and `logs/` into `RESTORE_DIR` (note: a `VACUUM INTO` / `.backup` snapshot has no `-wal` or `-shm` files; SQLite cleanly recreates WAL files on open).
4. Verify full segment/table/console integrity:
   ```bash
   trk store check --mode sqlite --data "$RESTORE_DIR" --rounds 0
   ```

---

### 3.3 Mode 2: `local` (`--mode local` — PostgreSQL 17 + Local Disk)

> [!WARNING]
> **Credential Hygiene:** Never pass PostgreSQL passwords on CLI flags or inline connection URLs in `ps`-visible argv (`pg_dump "postgres://user:secret@..."` exposes credentials in `/proc/<pid>/cmdline`). Always use `PGPASSFILE` (`chmod 0600`) or environment variables (`PGPASSWORD` / `TRK_DATABASE_URL` parsed into libpq env vars inside an isolated container).

#### Consistent Backup Procedure (`local`)
Capture the PostgreSQL catalog dump **before** copying local immutable files. Because `trk` writes immutable segments/tables/blobs/console chunks to disk **before** committing their catalog rows, every file referenced by the `pg_dump` transaction snapshot is already durable on disk.

```bash
#!/usr/bin/env bash
set -euo pipefail

SRC="${TRK_DATA:-/var/lib/trk}"
SCHEMA="${TRK_DATABASE_SCHEMA:-public}"
DEST="/backup/trk-local-$(date -u +%Y%m%dT%H%M%SZ)"
STAGE="${DEST}.partial"
mkdir -p "$STAGE"

# 1. Verify store.json exists and matches PostgreSQL trk_instance.store_id.
file_store_id="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["store_id"])' "$SRC/store.json")"
db_meta="$(psql "$TRK_DATABASE_URL" -At -F '|' -c \
  "SELECT COALESCE(store_id, ''), catalog_seq, pg_current_wal_lsn()::text FROM \"${SCHEMA}\".trk_instance WHERE id = 1;")"
IFS='|' read -r db_store_id catalog_seq wal_lsn <<<"$db_meta"

if [ -n "$db_store_id" ] && [ "$file_store_id" != "$db_store_id" ]; then
  echo "ERROR: store_id mismatch between store.json ($file_store_id) and PostgreSQL ($db_store_id)" >&2
  exit 1
fi

# 2. Record PITR WAL LSN & catalog sequence bookmark.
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

# 3. Dump catalog schema in custom compressed format (using runtime-ops PostgreSQL 17 pg_dump).
#    Export PGDATABASE/PGHOST/PGPORT/PGUSER/PGPASSFILE or rely on TRK_DATABASE_URL in isolated env.
pg_dump \
  --format=custom \
  --compress=zstd \
  --no-owner \
  --no-privileges \
  --schema="$SCHEMA" \
  --file="$STAGE/catalog.pgdump" \
  --dbname="$TRK_DATABASE_URL"
test -s "$STAGE/catalog.pgdump"

# 4. Copy store.json, wal/, and immutable local payload directories.
cp -p "$SRC/store.json" "$STAGE/store.json"
for dir in wal segments tables files blobs logs; do
  [ -d "$SRC/$dir" ] && cp -a "$SRC/$dir" "$STAGE/$dir"
done

mv "$STAGE" "$DEST"
```

*(Note: when connecting via `PGPASSFILE` without embedding a password in `TRK_DATABASE_URL`, format `/tmp/.pgpass` as `hostname:port:database:username:password` with `chmod 0600 /tmp/.pgpass` and `export PGPASSFILE=/tmp/.pgpass`.)*

#### Restore & Post-Restore Verification (`local`)
1. Confirm the target data directory (`RESTORE_DIR`) is empty and the target PostgreSQL schema (`$SCHEMA`) does not contain existing `trk_*` tables.
2. Restore `store.json`, `wal/`, `segments/`, `tables/`, `files/`, `blobs/`, and `logs/` into `RESTORE_DIR`.
3. Restore the PostgreSQL catalog atomically inside a single transaction:
   ```bash
   psql "$TRK_DATABASE_URL" -v ON_ERROR_STOP=1 -c "CREATE SCHEMA IF NOT EXISTS \"${SCHEMA}\";"
   pg_restore \
     --single-transaction \
     --exit-on-error \
     --no-owner \
     --no-privileges \
     --dbname="$TRK_DATABASE_URL" \
     "$DEST/catalog.pgdump"
   ```
4. Confirm `trk_instance.store_id` matches `$RESTORE_DIR/store.json` and run `trk store check`:
   ```bash
   trk store check --mode local --data "$RESTORE_DIR" --database-schema "$SCHEMA" --rounds 0
   ```

---

### 3.4 Mode 3: `cluster` (`--mode cluster` — PostgreSQL 17 + S3 / GCS / Azure)

#### Three-Layer Production DR Architecture
1. **Continuous PostgreSQL PITR:** Enable automated backups and continuous WAL archiving on your managed PostgreSQL 17 service (`backup_retention_period = 14`–`35` days on AWS RDS, `point_in_time_recovery_enabled = true` on GCP Cloud SQL, or `pgBackRest` to an isolated DR bucket for self-hosted Postgres). Because `trk_wal` stores acknowledged unsealed metric frames inside PostgreSQL, PG PITR recovers **both** catalog state and unsealed live metrics up to the exact target second.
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
| **MinIO** | `deploy/presets/values-minio.yaml` | MinIO Active-Passive Bucket Replication or `mc mirror --preserve --overwrite prod/trk dr/trk` | Pass `--ca-bundle /etc/trk/certs/ca.crt` (or `MC_INSECURE` **never** in prod—install internal CA into `~/.mc/certs/CAs/`). |
| **RustFS** | `deploy/presets/values-rustfs.yaml` | `rclone sync rustfs-prod:trk /backup/objects --s3-force-path-style --checksum` (or to secondary RustFS/S3 cluster) | Uses path-style addressing (`virtualHostedStyle: false`); verify `store.json` marker is present at bucket root before switching traffic. |
| **Backblaze B2** | `deploy/presets/values-b2.yaml` | Native **B2 Cloud Replication** rule or `rclone sync b2-prod:<bucket> b2-dr:<dr-bucket> --checksum` | Region equals the middle label of `s3.<region>.backblazeb2.com` (e.g. `us-west-004`); keep `Object Lock` / file lifecycle retention ≥ PG PITR window. |
| **Ceph RGW** | `deploy/presets/values-ceph-rgw.yaml` | **Ceph RGW Multisite** zonegroup replication or `rclone sync ceph-prod:trk ceph-dr:trk --ca-cert /etc/trk/certs/ca.crt --s3-force-path-style --checksum` | Confirm multisite replication status (`radosgw-admin sync status` shows caught-up shards) before promoting a secondary zone during failover. |

#### Cluster Disaster Failover & Restore Procedure (`cluster`)
1. **Fence old writers:** Scale the primary cluster `StatefulSet` to `0` (`kubectl -n <ns> scale statefulset/tracker --replicas=0`) or revoke primary DB network ingress so stale nodes cannot commit during failover.
2. **Restore PostgreSQL 17:**
   - *PITR failover:* Restore RDS / Cloud SQL / `pgBackRest` to target timestamp $T$ (producing a fresh endpoint URL).
   - *Logical dump restore:* Into a clean database, create schema `trk_cluster` (or `$TRK_DATABASE_SCHEMA`) and run `pg_restore --single-transaction --exit-on-error --no-owner --no-privileges --dbname="$DR_DATABASE_URL" catalog.pgdump`.
3. **Prepare object bucket:** Point `s3.endpoint` / `s3.bucket` at the CRR standby bucket (or restore versioned objects as of timestamp $T$ / sync air-gapped objects into a clean bucket). Verify `store.json` at the bucket root matches `SELECT store_id FROM trk_cluster.trk_instance WHERE id = 1`.
4. **Verify integrity before opening traffic:**
   ```bash
   TRK_DATABASE_URL="$DR_DATABASE_URL" \
   TRK_S3_ENDPOINT="$DR_S3_ENDPOINT" \
   TRK_S3_BUCKET="$DR_S3_BUCKET" \
   trk store check --mode cluster --database-schema trk_cluster --rounds 0
   ```
5. **Resume service:** Update `trk-credentials` (`TRK_DATABASE_URL`) and Helm `s3.*` values, deploy `StatefulSet` + HAProxy `router`, and confirm `GET /readyz` returns `200 ok`.

---

## 4. Kubernetes Scheduled Backup `CronJob` Guide

### 4.1 Building the `--target runtime-ops` Image

The default `experiment-tracker` (`runtime` and `runtime-api`) images intentionally omit package managers and database client binaries to minimize attack surface. Build the opt-in `runtime-ops` target—which layers Debian Trixie's `postgresql-client-17` (`pg_dump`, `pg_restore`, `psql`) onto `runtime-api` and runs as non-root `USER trk` (`10001:10001`):

```bash
docker build --target runtime-ops -t ghcr.io/my-org/experiment-tracker:0.1.0-ops .
docker run --rm --entrypoint pg_dump ghcr.io/my-org/experiment-tracker:0.1.0-ops --version
```

### 4.2 Production Cluster Mode Values (`mode: cluster` + IRSA + `runtime-ops`)

The Helm chart (`charts/experiment-tracker/templates/backup-cronjob.yaml`) wires `TRK_MODE`, `TRK_DATABASE_URL` (from `existingSecret`), `TRK_DATABASE_SCHEMA`, `TRK_S3_*` (`configmap-s3` + `s3.authMode`), `SSL_CERT_FILE` (when `tls.caBundle` is set), a writable `/tmp` `emptyDir`, and your backup destination PVC at `/backup`:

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
      TS="$(date -u +%Y%m%dT%H%M%SZ)"
      OUT="/backup/cluster-${TS}"
      mkdir -p "${OUT}.partial"
      SCHEMA="${TRK_DATABASE_SCHEMA:-trk_cluster}"
      pg_dump \
        --format=custom \
        --compress=zstd \
        --no-owner \
        --no-privileges \
        --schema="${SCHEMA}" \
        --file="${OUT}.partial/catalog.pgdump" \
        --dbname="${TRK_DATABASE_URL}"
      test -s "${OUT}.partial/catalog.pgdump"
      sha256sum "${OUT}.partial/catalog.pgdump" > "${OUT}.partial/CHECKSUMS.sha256"
      mv "${OUT}.partial" "${OUT}"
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

In single-node modes, `backup-cronjob.yaml` mounts `sourcePvcName` (defaulting to `data-<release-fullname>-0`) **read-only** at `/var/lib/trk`. Because most block `ReadWriteOnce` (`RWO`) CSI drivers allow multiple pods to mount the same PVC **only when scheduled onto the same Kubernetes node**, add a `podAffinity` rule targeting the `tracker` server pod:

```yaml
# values-dr-backup-single-node.yaml
mode: local
replicaCount: 1
existingSecret: trk-credentials
persistence:
  storageClass: gp3
  size: 100Gi

backup:
  enabled: true
  schedule: "30 */6 * * *"
  concurrencyPolicy: Forbid
  # Optional override when the StatefulSet PVC name differs from `data-<fullname>-0`:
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
      requiredDuringSchedulingIgnoredDuringExecution:
        - labelSelector:
            matchLabels:
              app.kubernetes.io/name: experiment-tracker
              app.kubernetes.io/component: server
          topologyKey: kubernetes.io/hostname
  command:
    - /bin/sh
    - -ec
  args:
    - |
      TS="$(date -u +%Y%m%dT%H%M%SZ)"
      STAGE="/backup/local-${TS}.partial"
      mkdir -p "${STAGE}"
      pg_dump --format=custom --compress=zstd --no-owner --no-privileges \
        --schema="${TRK_DATABASE_SCHEMA:-public}" \
        --file="${STAGE}/catalog.pgdump" --dbname="${TRK_DATABASE_URL}"
      cp -p /var/lib/trk/store.json "${STAGE}/store.json"
      for d in wal segments tables files blobs logs; do
        [ -d "/var/lib/trk/${d}" ] && cp -a "/var/lib/trk/${d}" "${STAGE}/${d}"
      done
      mv "${STAGE}" "/backup/local-${TS}"
```

---

## 5. Quarterly Restore Drill Checklist & Secret / KMS Rotation

### 5.1 Quarterly Restore Drill Checklist (Non-Destructive Isolated Verification)

Untested backups are not a disaster recovery plan. Execute and log this drill **at least once per quarter** (and after every major PostgreSQL or storage migration) against an **isolated PostgreSQL database/schema and isolated read-only or cloned DR bucket**—never against the live `trk_cluster` schema:

- [ ] **1. Select random recent backup artifact:** Pick both the latest scheduled `catalog.pgdump` from `/backup` and a PITR recovery timestamp $T_{\text{drill}}$ within the last 7 days.
- [ ] **2. Verify backup archive checksums:** Confirm `CHECKSUMS.b3` / `CHECKSUMS.sha256` passes with zero modified or truncated files before touching any database.
- [ ] **3. Provision isolated drill database / schema:**
  - *Recommended:* Spin up an isolated PostgreSQL 17 instance (or RDS PITR clone `trk-dr-drill-YYYYMMDD`) so table/schema names inside `catalog.pgdump` restore verbatim without touching production.
  - *Isolated schema alternative:* If restoring SQL/custom dump into a non-production staging instance, verify `TRK_DATABASE_URL` points exclusively at the staging host (`psql "$DRILL_DATABASE_URL" -c "SELECT inet_server_addr(), current_database();"`).
- [ ] **4. Execute transactional restore:** Run `pg_restore --single-transaction --exit-on-error --no-owner --no-privileges --dbname="$DRILL_DATABASE_URL" catalog.pgdump` and record wall-clock duration.
- [ ] **5. Verify `store_id` binding:** Query `SELECT store_id, catalog_seq, bound FROM trk_cluster.trk_instance WHERE id = 1;` and confirm it matches `store.json` in the DR/replicated bucket (or restored data directory).
- [ ] **6. Run `trk store check` against the restored catalog & objects:**
  ```bash
  TRK_DATABASE_URL="$DRILL_DATABASE_URL" \
  TRK_S3_ENDPOINT="$DR_S3_ENDPOINT" \
  TRK_S3_BUCKET="$DR_S3_BUCKET" \
  trk store check --mode cluster --database-schema trk_cluster --rounds 0
  ```
  Confirm **0 integrity problems** across all live `segments`, `tables` (traces/rollouts/custom tables), and `console_chunks`.
- [ ] **7. Smoke-test read API & UI queries:** Boot a read-only or staging `trk serve` instance against the drill store, run a representative DataFusion SQL query (`/v1/query/sql`) and metric history fetch, and confirm expected project/run counts.
- [ ] **8. Record RPO/RTO & tear down drill resources:** Record actual measured RTO (target `< 30 min`) and RPO gap, then drop the temporary drill RDS clone / database and scratch volumes.

### 5.2 Secret & KMS Key Rotation During Backup / DR Lifecycles

1. **API Bearer Token (`TRK_TOKEN`):**
   - `TRK_TOKEN` authenticates live HTTP/SSE clients and is **not** embedded inside `store.json`, Parquet segments, or PostgreSQL catalog tables. Rotating `TRK_TOKEN` in `existingSecret` has zero impact on historical backups or restores.
2. **PostgreSQL & S3 Access Credentials (`TRK_DATABASE_URL`, `TRK_S3_ACCESS_KEY`, `TRK_S3_SECRET_KEY`):**
   - Because backups use `--no-owner --no-privileges` and never hardcode credentials inside `manifest` or `store.json`, rotating database passwords, GCS HMAC keys, R2 tokens, or IRSA role ARNs requires updating only the Kubernetes `Secret` (`existingSecret`), followed by a rolling restart of `StatefulSet/tracker` (the next `CronJob` pod automatically picks up the updated `Secret` via `secretKeyRef`).
3. **KMS Customer-Managed Keys (`SSE-KMS` / Cloud KMS CMEK) — Critical DR Retention Rule:**
   - Enabling automatic annual CMK backing-key rotation in AWS KMS or GCP Cloud KMS is completely transparent because KMS retains prior backing key material for decryption automatically.
   - **Never delete or disable a retired KMS key ARN** when switching `s3.sseKmsKeyId` or RDS KMS keys until **every** S3 object version, CRR replica object, RDS automated/manual snapshot, and encrypted backup PVC volume encrypted under the old CMK has aged past your full DR retention horizon (or been re-encrypted in place via S3 Batch Operations / `rclone` server-side copy).
   - Keep `kms:Decrypt` and `kms:DescribeKey` permissions for **both** the active CMK ARN and any historical CMK ARNs attached to the `experiment-tracker` IRSA / DR restore IAM role, and use AWS KMS Multi-Region Keys (`mrk-*`) or explicit destination-region CMK re-encryption on S3 CRR rules so cross-region failover continues working even if the primary region's KMS control plane is unreachable.
