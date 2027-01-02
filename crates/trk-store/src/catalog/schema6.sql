-- Named custom tables, content-addressed blobs, versioned artifacts with aliases & DAG edges, and sweeps.
ALTER TABLE trk_tables ADD COLUMN IF NOT EXISTS name TEXT;

CREATE TABLE IF NOT EXISTS trk_blobs (
    org_id           TEXT   NOT NULL,
    blake3           TEXT   NOT NULL,
    size             BIGINT NOT NULL,
    content_type     TEXT,
    created_at       BIGINT NOT NULL,
    pending_until_ms BIGINT,
    PRIMARY KEY (org_id, blake3)
);

CREATE TABLE IF NOT EXISTS trk_artifacts (
    artifact_id BIGINT PRIMARY KEY,
    project_id  BIGINT NOT NULL REFERENCES trk_projects,
    name        TEXT   NOT NULL,
    kind        TEXT   NOT NULL,
    description TEXT,
    created_at  BIGINT NOT NULL,
    updated_at  BIGINT NOT NULL,
    UNIQUE (project_id, name)
);

CREATE TABLE IF NOT EXISTS trk_artifact_versions (
    version_id      BIGINT  PRIMARY KEY,
    artifact_id     BIGINT  NOT NULL REFERENCES trk_artifacts,
    project_id      BIGINT  NOT NULL REFERENCES trk_projects,
    version_num     INTEGER NOT NULL,
    digest_blake3   TEXT    NOT NULL,
    manifest_blob   TEXT,
    files           JSONB   NOT NULL,
    producer_run_id BIGINT  REFERENCES trk_runs,
    producer_step   BIGINT,
    metadata        JSONB   NOT NULL,
    description     TEXT,
    state           TEXT    NOT NULL DEFAULT 'committed',
    created_at      BIGINT  NOT NULL,
    UNIQUE (artifact_id, version_num)
);

CREATE TABLE IF NOT EXISTS trk_artifact_aliases (
    artifact_id BIGINT  NOT NULL REFERENCES trk_artifacts,
    alias       TEXT    NOT NULL,
    version_num INTEGER NOT NULL,
    updated_at  BIGINT  NOT NULL,
    PRIMARY KEY (artifact_id, alias)
);

CREATE TABLE IF NOT EXISTS trk_artifact_edges (
    run_id     BIGINT NOT NULL REFERENCES trk_runs,
    version_id BIGINT NOT NULL REFERENCES trk_artifact_versions,
    direction  TEXT   NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (run_id, version_id, direction)
);
CREATE INDEX IF NOT EXISTS trk_artifact_edges_version ON trk_artifact_edges (version_id);

CREATE TABLE IF NOT EXISTS trk_sweeps (
    sweep_id    BIGINT PRIMARY KEY,
    project_id  BIGINT NOT NULL REFERENCES trk_projects,
    name        TEXT   NOT NULL,
    state       TEXT   NOT NULL,
    config      JSONB  NOT NULL,
    description TEXT,
    run_count   BIGINT NOT NULL DEFAULT 0,
    created_at  BIGINT NOT NULL,
    updated_at  BIGINT NOT NULL,
    UNIQUE (project_id, name)
);
