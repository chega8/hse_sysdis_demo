SELECT pg_advisory_xact_lock(709002);
ALTER TABLE notifications
    ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS next_attempt_at timestamptz,
    ADD COLUMN IF NOT EXISTS last_error text,
    ADD COLUMN IF NOT EXISTS dlq_published_at timestamptz;
CREATE TABLE IF NOT EXISTS sender_retry_budget (
    singleton boolean PRIMARY KEY CHECK (singleton),
    window_start timestamptz NOT NULL,
    used integer NOT NULL
);
