-- Many nodes over one catalog, and Parquet tables that are not metric history.
-- Leases are judged by the clock of this server. `lease_epoch` is the fencing token.
ALTER TABLE trk_run_leases RENAME COLUMN run_key TO run_id;
ALTER TABLE trk_run_leases RENAME COLUMN epoch TO lease_epoch;
ALTER TABLE trk_run_leases RENAME COLUMN lease_until TO expires_at_ms;
-- Deleting a run looks for the runs that forked from it.
CREATE INDEX IF NOT EXISTS trk_runs_parent ON trk_runs (history_parent_id) WHERE history_parent_id IS NOT NULL;
-- `catalog_seq` numbers the commits of a shared catalog. Its row lock gives nodes their turns.
ALTER TABLE trk_instance ADD COLUMN IF NOT EXISTS catalog_seq BIGINT NOT NULL DEFAULT 0;
ALTER TABLE trk_instance ADD COLUMN IF NOT EXISTS next_ids JSONB;
-- What each commit changed, for the other nodes. `ops` is NULL when reading the tables again is cheaper.
CREATE TABLE IF NOT EXISTS trk_catalog_log (
    seq BIGINT PRIMARY KEY,
    ops BYTEA
);
-- Batches that are acknowledged but not in a segment yet. A revision without a frame is a bump.
CREATE TABLE IF NOT EXISTS trk_wal (
    run_id      BIGINT NOT NULL,
    revision    BIGINT NOT NULL,
    lease_epoch BIGINT NOT NULL,
    received_ms BIGINT NOT NULL,
    frame       BYTEA,
    PRIMARY KEY (run_id, revision)
);
ALTER TABLE trk_wal ALTER COLUMN frame SET STORAGE EXTERNAL;
-- Newest values of runs being written, for the runs table of the nodes that do not write them.
CREATE TABLE IF NOT EXISTS trk_live (
    run_id     BIGINT PRIMARY KEY,
    live       JSONB  NOT NULL,
    updated_ms BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS trk_tables (
    path       TEXT PRIMARY KEY,
    run_id     BIGINT NOT NULL REFERENCES trk_runs,
    kind       TEXT   NOT NULL,
    step       BIGINT NOT NULL,
    row_count  BIGINT NOT NULL,
    bytes      BIGINT NOT NULL,
    facts      JSONB  NOT NULL,
    created_at BIGINT NOT NULL,
    retired_at BIGINT
);
CREATE INDEX IF NOT EXISTS trk_tables_run ON trk_tables (run_id, kind, step) WHERE retired_at IS NULL;
