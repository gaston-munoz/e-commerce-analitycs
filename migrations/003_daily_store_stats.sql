-- Pre-aggregated daily funnel. Reporting API reads from here only — never from raw events.
CREATE TABLE IF NOT EXISTS daily_store_stats (
    store_id              TEXT NOT NULL,
    day                   DATE NOT NULL,
    unique_users          INTEGER NOT NULL DEFAULT 0,
    sessions              INTEGER NOT NULL DEFAULT 0,
    page_views            INTEGER NOT NULL DEFAULT 0,
    add_to_carts          INTEGER NOT NULL DEFAULT 0,
    checkouts_started     INTEGER NOT NULL DEFAULT 0,
    checkouts_completed   INTEGER NOT NULL DEFAULT 0,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, day)
);
