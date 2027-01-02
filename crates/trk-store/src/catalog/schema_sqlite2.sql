-- Authentication & RBAC: users, per-project memberships, scoped API keys, and sessions.
CREATE TABLE IF NOT EXISTS trk_users (
    user_id       INTEGER PRIMARY KEY,
    email         TEXT    NOT NULL UNIQUE,
    name          TEXT,
    picture       TEXT,
    provider      TEXT    NOT NULL,
    provider_sub  TEXT,
    role          TEXT    NOT NULL,
    disabled      INTEGER NOT NULL DEFAULT 0,
    created_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL,
    last_login_at INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS trk_users_provider_sub
    ON trk_users (provider, provider_sub) WHERE provider_sub IS NOT NULL;

CREATE TABLE IF NOT EXISTS trk_project_members (
    project    TEXT    NOT NULL,
    user_id    INTEGER NOT NULL REFERENCES trk_users(user_id) ON DELETE CASCADE,
    role       TEXT    NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (project, user_id)
);
CREATE INDEX IF NOT EXISTS trk_project_members_user ON trk_project_members (user_id);

CREATE TABLE IF NOT EXISTS trk_api_keys (
    api_key_id   INTEGER PRIMARY KEY,
    user_id      INTEGER NOT NULL REFERENCES trk_users(user_id) ON DELETE CASCADE,
    name         TEXT    NOT NULL,
    prefix       TEXT    NOT NULL,
    key_hash     TEXT    NOT NULL UNIQUE,
    role         TEXT    NOT NULL,
    projects     TEXT    NOT NULL,
    created_at   INTEGER NOT NULL,
    expires_at   INTEGER,
    last_used_at INTEGER,
    revoked_at   INTEGER
);
CREATE INDEX IF NOT EXISTS trk_api_keys_user ON trk_api_keys (user_id);

CREATE TABLE IF NOT EXISTS trk_sessions (
    session_id   TEXT    PRIMARY KEY,
    user_id      INTEGER NOT NULL REFERENCES trk_users(user_id) ON DELETE CASCADE,
    token_hash   TEXT    NOT NULL UNIQUE,
    created_at   INTEGER NOT NULL,
    expires_at   INTEGER NOT NULL,
    last_seen_at INTEGER,
    revoked_at   INTEGER
);
CREATE INDEX IF NOT EXISTS trk_sessions_user ON trk_sessions (user_id);
