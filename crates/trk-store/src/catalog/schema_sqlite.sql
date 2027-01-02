-- SQLite WAL catalog schema (single-node ACID embedded alternative to PostgreSQL).
-- Times are UTC epoch milliseconds; JSON fields are stored as UTF-8 TEXT.
CREATE TABLE IF NOT EXISTS trk_projects (
    project_id  INTEGER PRIMARY KEY,
    org_id      TEXT    NOT NULL,
    slug          TEXT    NOT NULL UNIQUE,
    created_at    INTEGER NOT NULL,
    external_name TEXT
);
CREATE TABLE IF NOT EXISTS trk_runs (
    run_id               INTEGER PRIMARY KEY,
    project_id           INTEGER NOT NULL REFERENCES trk_projects(project_id),
    name                 TEXT    NOT NULL,
    external_name        TEXT,
    display_name         TEXT,
    group_name           TEXT,
    tags                 TEXT    NOT NULL,
    notes                TEXT,
    state                TEXT    NOT NULL,
    version              INTEGER NOT NULL,
    config               TEXT    NOT NULL,
    git_sha              TEXT,
    git_dirty            INTEGER NOT NULL,
    command              TEXT,
    host_meta            TEXT    NOT NULL,
    history_parent_id    INTEGER REFERENCES trk_runs(run_id),
    fork_step            INTEGER,
    fork_pinned_snapshot INTEGER,
    checkpoint_inputs    TEXT    NOT NULL,
    summary              TEXT    NOT NULL,
    last_step            INTEGER,
    spike_count          INTEGER NOT NULL,
    nan_count            INTEGER NOT NULL,
    created_at           INTEGER NOT NULL,
    updated_at           INTEGER NOT NULL,
    last_visible_ms      INTEGER,
    finished_at          INTEGER,
    deleted_at           INTEGER,
    stop_requested       INTEGER NOT NULL DEFAULT 0,
    sample               INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS trk_runs_name ON trk_runs (project_id, name) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS trk_runs_parent ON trk_runs (history_parent_id) WHERE history_parent_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS trk_heads (
    run_id         INTEGER PRIMARY KEY REFERENCES trk_runs(run_id),
    head           INTEGER NOT NULL,
    covered_rev    INTEGER NOT NULL,
    snapshot_floor INTEGER NOT NULL,
    recount        INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS trk_attempts (
    attempt_id        INTEGER PRIMARY KEY,
    run_id            INTEGER NOT NULL REFERENCES trk_runs(run_id),
    number            INTEGER NOT NULL,
    client_token      TEXT,
    resume_step       INTEGER,
    created_rev       INTEGER NOT NULL,
    started_at        INTEGER NOT NULL,
    ended_at          INTEGER,
    exit_reason       TEXT,
    checkpoint_inputs TEXT    NOT NULL,
    deleted           INTEGER NOT NULL,
    UNIQUE (run_id, number)
);
CREATE TABLE IF NOT EXISTS trk_writers (
    writer_id         INTEGER PRIMARY KEY,
    run_id            INTEGER NOT NULL REFERENCES trk_runs(run_id),
    logical_slot      INTEGER NOT NULL,
    label             TEXT    NOT NULL,
    cluster           TEXT,
    node              TEXT,
    rank              INTEGER,
    local_rank        INTEGER,
    gpu               INTEGER,
    role              TEXT    NOT NULL,
    last_heartbeat_at INTEGER,
    step_finalized    INTEGER,
    UNIQUE (run_id, logical_slot)
);
CREATE TABLE IF NOT EXISTS trk_metrics (
    metric_id  INTEGER PRIMARY KEY,
    project_id INTEGER NOT NULL REFERENCES trk_projects(project_id),
    name       TEXT    NOT NULL,
    spec       TEXT    NOT NULL,
    UNIQUE (project_id, name)
);
CREATE TABLE IF NOT EXISTS trk_console_chunks (
    run_id       INTEGER NOT NULL REFERENCES trk_runs(run_id) ON DELETE CASCADE,
    attempt_id   INTEGER NOT NULL,
    writer_id    INTEGER NOT NULL,
    writer_label TEXT    NOT NULL,
    stream       TEXT    NOT NULL,
    chunk_seq    INTEGER NOT NULL,
    ingest_seq   INTEGER NOT NULL DEFAULT 0,
    base_line    INTEGER NOT NULL DEFAULT 0,
    path         TEXT    NOT NULL,
    line_count   INTEGER NOT NULL,
    bytes        INTEGER NOT NULL,
    time_ms      INTEGER NOT NULL,
    blake3       TEXT    NOT NULL,
    created_at   INTEGER NOT NULL,
    PRIMARY KEY (run_id, attempt_id, writer_id, stream, chunk_seq)
);
CREATE INDEX IF NOT EXISTS trk_console_chunks_run_ingest_idx
    ON trk_console_chunks (run_id, attempt_id, ingest_seq);
CREATE TABLE IF NOT EXISTS trk_schemas (
    run_id    INTEGER NOT NULL REFERENCES trk_runs(run_id),
    schema_id INTEGER NOT NULL,
    spec      TEXT    NOT NULL,
    PRIMARY KEY (run_id, schema_id)
);
CREATE TABLE IF NOT EXISTS trk_events (
    event_id   INTEGER PRIMARY KEY,
    run_id     INTEGER NOT NULL REFERENCES trk_runs(run_id),
    attempt_id INTEGER,
    time_ms    INTEGER NOT NULL,
    step       INTEGER,
    kind       TEXT    NOT NULL,
    detail     TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS trk_events_run ON trk_events (run_id, time_ms);
CREATE TABLE IF NOT EXISTS trk_lineage_refs (
    parent_run_id   INTEGER NOT NULL REFERENCES trk_runs(run_id),
    child_run_id    INTEGER NOT NULL REFERENCES trk_runs(run_id),
    pinned_snapshot INTEGER NOT NULL,
    PRIMARY KEY (parent_run_id, child_run_id)
);
CREATE TABLE IF NOT EXISTS trk_parts (
    path           TEXT    PRIMARY KEY,
    run_id         INTEGER NOT NULL REFERENCES trk_runs(run_id),
    attempt_id     INTEGER NOT NULL,
    kind           TEXT    NOT NULL,
    level          INTEGER NOT NULL,
    format         TEXT    NOT NULL,
    schema_version INTEGER NOT NULL,
    bytes          INTEGER NOT NULL,
    sidecar        TEXT,
    sidecar_bytes  INTEGER NOT NULL,
    crc32c         INTEGER NOT NULL,
    row_count      INTEGER NOT NULL,
    rev_lo         INTEGER NOT NULL,
    rev_hi         INTEGER NOT NULL,
    step_lo        INTEGER,
    step_hi        INTEGER,
    single         INTEGER NOT NULL,
    created_at     INTEGER NOT NULL,
    retired_at     INTEGER
);
CREATE INDEX IF NOT EXISTS trk_parts_run ON trk_parts (run_id) WHERE retired_at IS NULL;
CREATE TABLE IF NOT EXISTS trk_receipts (
    attempt_id INTEGER NOT NULL,
    writer_id  INTEGER NOT NULL,
    seq        INTEGER NOT NULL,
    snapshot   INTEGER NOT NULL,
    digest     BLOB    NOT NULL,
    PRIMARY KEY (attempt_id, writer_id, seq)
);
CREATE TABLE IF NOT EXISTS trk_receipt_marks (
    attempt_id       INTEGER NOT NULL,
    writer_id        INTEGER NOT NULL,
    run_id           INTEGER NOT NULL REFERENCES trk_runs(run_id),
    min_retained_seq INTEGER NOT NULL,
    PRIMARY KEY (attempt_id, writer_id)
);
CREATE TABLE IF NOT EXISTS trk_run_leases (
    run_id        INTEGER PRIMARY KEY,
    owner_id      TEXT    NOT NULL,
    lease_epoch   INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS trk_tables (
    path       TEXT    PRIMARY KEY,
    run_id     INTEGER NOT NULL REFERENCES trk_runs(run_id),
    kind       TEXT    NOT NULL,
    name       TEXT,
    step       INTEGER NOT NULL,
    row_count  INTEGER NOT NULL,
    bytes      INTEGER NOT NULL,
    facts      TEXT    NOT NULL,
    created_at INTEGER NOT NULL,
    retired_at INTEGER
);
CREATE INDEX IF NOT EXISTS trk_tables_run ON trk_tables (run_id, kind, step) WHERE retired_at IS NULL;
CREATE TABLE IF NOT EXISTS trk_blobs (
    org_id           TEXT    NOT NULL,
    blake3           TEXT    NOT NULL,
    size             INTEGER NOT NULL,
    content_type     TEXT,
    created_at       INTEGER NOT NULL,
    pending_until_ms INTEGER,
    PRIMARY KEY (org_id, blake3)
);
CREATE TABLE IF NOT EXISTS trk_artifacts (
    artifact_id INTEGER PRIMARY KEY,
    project_id  INTEGER NOT NULL REFERENCES trk_projects(project_id),
    name        TEXT    NOT NULL,
    kind        TEXT    NOT NULL,
    description TEXT,
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    UNIQUE (project_id, name)
);
CREATE TABLE IF NOT EXISTS trk_artifact_versions (
    version_id      INTEGER PRIMARY KEY,
    artifact_id     INTEGER NOT NULL REFERENCES trk_artifacts(artifact_id),
    project_id      INTEGER NOT NULL REFERENCES trk_projects(project_id),
    version_num     INTEGER NOT NULL,
    digest_blake3   TEXT    NOT NULL,
    manifest_blob   TEXT,
    files           TEXT    NOT NULL,
    producer_run_id INTEGER REFERENCES trk_runs(run_id),
    producer_step   INTEGER,
    metadata        TEXT    NOT NULL,
    description     TEXT,
    state           TEXT    NOT NULL DEFAULT 'committed',
    created_at      INTEGER NOT NULL,
    UNIQUE (artifact_id, version_num)
);
CREATE TABLE IF NOT EXISTS trk_artifact_aliases (
    artifact_id INTEGER NOT NULL REFERENCES trk_artifacts(artifact_id),
    alias       TEXT    NOT NULL,
    version_num INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    PRIMARY KEY (artifact_id, alias)
);
CREATE TABLE IF NOT EXISTS trk_artifact_edges (
    run_id     INTEGER NOT NULL REFERENCES trk_runs(run_id),
    version_id INTEGER NOT NULL REFERENCES trk_artifact_versions(version_id),
    direction  TEXT    NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (run_id, version_id, direction)
);
CREATE INDEX IF NOT EXISTS trk_artifact_edges_version ON trk_artifact_edges (version_id);
CREATE TABLE IF NOT EXISTS trk_sweeps (
    sweep_id    INTEGER PRIMARY KEY,
    project_id  INTEGER NOT NULL REFERENCES trk_projects(project_id),
    name        TEXT    NOT NULL,
    state       TEXT    NOT NULL,
    config      TEXT    NOT NULL,
    description TEXT,
    run_count   INTEGER NOT NULL DEFAULT 0,
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    UNIQUE (project_id, name)
);
CREATE TABLE IF NOT EXISTS trk_console_chunks (
    run_id       INTEGER NOT NULL REFERENCES trk_runs(run_id) ON DELETE CASCADE,
    attempt_id   INTEGER NOT NULL,
    writer_id    INTEGER NOT NULL,
    writer_label TEXT    NOT NULL,
    stream       TEXT    NOT NULL,
    chunk_seq    INTEGER NOT NULL,
    ingest_seq   INTEGER NOT NULL DEFAULT 0,
    base_line    INTEGER NOT NULL DEFAULT 0,
    path         TEXT    NOT NULL,
    line_count   INTEGER NOT NULL,
    bytes        INTEGER NOT NULL,
    time_ms      INTEGER NOT NULL,
    blake3       TEXT    NOT NULL,
    created_at   INTEGER NOT NULL,
    PRIMARY KEY (run_id, attempt_id, writer_id, stream, chunk_seq)
);
CREATE INDEX IF NOT EXISTS trk_console_chunks_run_ingest_idx
    ON trk_console_chunks (run_id, attempt_id, ingest_seq);
