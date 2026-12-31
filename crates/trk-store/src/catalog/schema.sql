-- Mode 2 catalog. Times are UTC epoch milliseconds; leases use server time.
CREATE TABLE IF NOT EXISTS trk_projects (
    project_id  BIGINT PRIMARY KEY,
    org_id      TEXT   NOT NULL,
    slug        TEXT   NOT NULL UNIQUE,
    created_at  BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS trk_runs (
    run_id               BIGINT PRIMARY KEY,
    project_id           BIGINT NOT NULL REFERENCES trk_projects,
    name                 TEXT   NOT NULL,
    display_name         TEXT,
    group_name           TEXT,
    tags                 JSONB  NOT NULL,
    notes                TEXT,
    state                TEXT   NOT NULL,
    version              BIGINT NOT NULL,
    config               JSONB  NOT NULL,
    git_sha              TEXT,
    git_dirty            BOOLEAN NOT NULL,
    command              TEXT,
    host_meta            JSONB  NOT NULL,
    history_parent_id    BIGINT REFERENCES trk_runs,
    fork_step            BIGINT,
    fork_pinned_snapshot BIGINT,
    checkpoint_inputs    JSONB  NOT NULL,
    summary              JSONB  NOT NULL,
    last_step            BIGINT,
    spike_count          INTEGER NOT NULL,
    nan_count            INTEGER NOT NULL,
    created_at           BIGINT NOT NULL,
    updated_at           BIGINT NOT NULL,
    last_visible_ms      BIGINT,
    finished_at          BIGINT,
    deleted_at           BIGINT
);
CREATE UNIQUE INDEX IF NOT EXISTS trk_runs_name ON trk_runs (project_id, name) WHERE deleted_at IS NULL;
CREATE TABLE IF NOT EXISTS trk_heads (
    run_id         BIGINT PRIMARY KEY REFERENCES trk_runs,
    head           BIGINT NOT NULL,
    covered_rev    BIGINT NOT NULL,
    snapshot_floor BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS trk_attempts (
    attempt_id        INTEGER PRIMARY KEY,
    run_id            BIGINT  NOT NULL REFERENCES trk_runs,
    number            INTEGER NOT NULL,
    client_token      TEXT,
    resume_step       BIGINT,
    created_rev       BIGINT  NOT NULL,
    started_at        BIGINT  NOT NULL,
    ended_at          BIGINT,
    exit_reason       TEXT,
    checkpoint_inputs JSONB   NOT NULL,
    deleted           BOOLEAN NOT NULL,
    UNIQUE (run_id, number)
);
CREATE TABLE IF NOT EXISTS trk_writers (
    writer_id         INTEGER PRIMARY KEY,
    run_id            BIGINT  NOT NULL REFERENCES trk_runs,
    logical_slot      BIGINT  NOT NULL,
    label             TEXT    NOT NULL,
    cluster           TEXT,
    node              TEXT,
    rank              INTEGER,
    local_rank        INTEGER,
    gpu               INTEGER,
    role              TEXT    NOT NULL,
    last_heartbeat_at BIGINT,
    step_finalized    BIGINT,
    UNIQUE (run_id, logical_slot)
);
CREATE TABLE IF NOT EXISTS trk_metrics (
    metric_id  INTEGER PRIMARY KEY,
    project_id BIGINT NOT NULL REFERENCES trk_projects,
    name       TEXT   NOT NULL,
    spec       JSONB  NOT NULL,
    UNIQUE (project_id, name)
);
CREATE TABLE IF NOT EXISTS trk_schemas (
    run_id    BIGINT  NOT NULL REFERENCES trk_runs,
    schema_id INTEGER NOT NULL,
    spec      JSONB   NOT NULL,
    PRIMARY KEY (run_id, schema_id)
);
CREATE TABLE IF NOT EXISTS trk_events (
    event_id   BIGINT PRIMARY KEY,
    run_id     BIGINT NOT NULL REFERENCES trk_runs,
    attempt_id INTEGER,
    time_ms    BIGINT NOT NULL,
    step       BIGINT,
    kind       TEXT   NOT NULL,
    detail     JSONB  NOT NULL
);
CREATE INDEX IF NOT EXISTS trk_events_run ON trk_events (run_id, time_ms);
CREATE TABLE IF NOT EXISTS trk_lineage_refs (
    parent_run_id   BIGINT NOT NULL REFERENCES trk_runs,
    child_run_id    BIGINT NOT NULL REFERENCES trk_runs,
    pinned_snapshot BIGINT NOT NULL,
    PRIMARY KEY (parent_run_id, child_run_id)
);
CREATE TABLE IF NOT EXISTS trk_parts (
    path           TEXT PRIMARY KEY,
    run_id         BIGINT   NOT NULL REFERENCES trk_runs,
    attempt_id     INTEGER  NOT NULL,
    kind           TEXT     NOT NULL,
    level          SMALLINT NOT NULL,
    format         TEXT     NOT NULL,
    schema_version SMALLINT NOT NULL,
    bytes          BIGINT   NOT NULL,
    sidecar        TEXT,
    sidecar_bytes  BIGINT   NOT NULL,
    crc32c         BIGINT   NOT NULL,
    row_count      BIGINT   NOT NULL,
    rev_lo         BIGINT   NOT NULL,
    rev_hi         BIGINT   NOT NULL,
    step_lo        BIGINT,
    step_hi        BIGINT,
    single         BOOLEAN  NOT NULL,
    created_at     BIGINT   NOT NULL,
    retired_at     BIGINT
);
CREATE INDEX IF NOT EXISTS trk_parts_run ON trk_parts (run_id) WHERE retired_at IS NULL;
CREATE TABLE IF NOT EXISTS trk_receipts (
    attempt_id INTEGER NOT NULL,
    writer_id  INTEGER NOT NULL,
    seq        BIGINT  NOT NULL,
    snapshot   BIGINT  NOT NULL,
    digest     BYTEA   NOT NULL,
    PRIMARY KEY (attempt_id, writer_id, seq)
);
CREATE TABLE IF NOT EXISTS trk_receipt_marks (
    attempt_id       INTEGER NOT NULL,
    writer_id        INTEGER NOT NULL,
    run_id           BIGINT  NOT NULL REFERENCES trk_runs,
    min_retained_seq BIGINT  NOT NULL,
    PRIMARY KEY (attempt_id, writer_id)
);
CREATE TABLE IF NOT EXISTS trk_run_leases (
    run_key     BIGINT PRIMARY KEY REFERENCES trk_runs,
    owner_id    TEXT   NOT NULL,
    epoch       BIGINT NOT NULL,
    lease_until BIGINT NOT NULL
);
