-- V1 schema. Single events table; no migrations framework — this file is
-- mounted by docker-compose into postgres's /docker-entrypoint-initdb.d/.
CREATE TABLE IF NOT EXISTS events (
    event_id     UUID PRIMARY KEY,
    source       TEXT NOT NULL,
    payload      JSONB NOT NULL,
    enrichment   JSONB NOT NULL,
    received_at  TIMESTAMPTZ NOT NULL,
    persisted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS events_received_at_idx ON events (received_at);
