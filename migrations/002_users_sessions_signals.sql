-- Canonical user. Internal id only — no external references means merges are safe.
CREATE TABLE IF NOT EXISTS users (
    id         BIGSERIAL PRIMARY KEY,
    store_id   TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_users_store ON users (store_id);

-- Session bound to a canonical user. (session_id, store_id) is the natural key.
CREATE TABLE IF NOT EXISTS sessions (
    session_id  TEXT NOT NULL,
    store_id    TEXT NOT NULL,
    user_id     BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    first_seen  TIMESTAMPTZ NOT NULL,
    last_seen   TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (session_id, store_id)
);

CREATE INDEX IF NOT EXISTS idx_sessions_user ON sessions (user_id);

-- Identity signals: every (signal_type, signal_value) edge that links a session to a user.
-- Lookup by (store_id, signal_type, signal_value) is the hot path of the union-find worker.
CREATE TABLE IF NOT EXISTS identity_signals (
    id           BIGSERIAL PRIMARY KEY,
    store_id     TEXT NOT NULL,
    signal_type  TEXT NOT NULL,
    signal_value TEXT NOT NULL,
    session_id   TEXT NOT NULL,
    user_id      BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (store_id, signal_type, signal_value, session_id)
);

CREATE INDEX IF NOT EXISTS idx_signals_lookup
    ON identity_signals (store_id, signal_type, signal_value);

CREATE INDEX IF NOT EXISTS idx_signals_user
    ON identity_signals (user_id);
