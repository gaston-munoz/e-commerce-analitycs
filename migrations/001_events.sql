-- Raw event store. event_uuid is deterministic from event content (see ingestion layer)
-- so retried/duplicated requests collapse via UNIQUE + ON CONFLICT DO NOTHING.
CREATE TABLE IF NOT EXISTS events (
    id              BIGSERIAL PRIMARY KEY,
    event_uuid      UUID NOT NULL UNIQUE,
    store_id        TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    session_id      TEXT NOT NULL,
    occurred_at     TIMESTAMPTZ NOT NULL,
    user_ip         INET NOT NULL,
    event_object_id TEXT NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed       BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX IF NOT EXISTS idx_events_store_occurred
    ON events (store_id, occurred_at);

CREATE INDEX IF NOT EXISTS idx_events_session
    ON events (store_id, session_id);

-- Partial index keeps the identity-worker scan tight as the table grows.
CREATE INDEX IF NOT EXISTS idx_events_unprocessed
    ON events (id) WHERE processed = FALSE;
