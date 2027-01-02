-- Cooperative remote cancellation and append-only compressed console log chunks.
ALTER TABLE trk_runs ADD COLUMN IF NOT EXISTS stop_requested BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS trk_console_chunks (
    run_id        BIGINT NOT NULL REFERENCES trk_runs(run_id),
    attempt_id    INTEGER NOT NULL,
    writer_id     INTEGER NOT NULL,
    writer_label  TEXT NOT NULL,
    stream        TEXT NOT NULL,
    chunk_seq     BIGINT NOT NULL,
    path          TEXT NOT NULL,
    line_count    INTEGER NOT NULL,
    bytes         BIGINT NOT NULL,
    time_ms       BIGINT NOT NULL,
    blake3        TEXT NOT NULL,
    created_at    BIGINT NOT NULL,
    PRIMARY KEY (run_id, attempt_id, writer_id, stream, chunk_seq)
);
CREATE INDEX IF NOT EXISTS trk_console_chunks_run_idx ON trk_console_chunks (run_id, created_at, chunk_seq);
