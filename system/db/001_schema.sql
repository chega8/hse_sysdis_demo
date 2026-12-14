BEGIN;

CREATE TABLE orders (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id text NOT NULL,
    payload jsonb NOT NULL,
    status text NOT NULL DEFAULT 'created'
        CHECK (status IN ('created', 'scoring', 'approved', 'rejected', 'failed')),
    model_version text,
    feature_version text,
    score double precision CHECK (score BETWEEN 0 AND 1),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE idempotency_keys (
    key text PRIMARY KEY,
    request_hash text NOT NULL,
    order_id uuid REFERENCES orders,
    response jsonb,
    status text NOT NULL CHECK (status IN ('in_progress', 'done')),
    expires_at timestamptz NOT NULL,
    CHECK (status <> 'done' OR (order_id IS NOT NULL AND response IS NOT NULL))
);

CREATE TABLE outbox (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id uuid NOT NULL REFERENCES orders,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX outbox_pending ON outbox (created_at) WHERE published_at IS NULL;

CREATE TABLE processed_events (
    event_id uuid PRIMARY KEY,
    status text NOT NULL CHECK (status IN ('in_progress', 'done')),
    lease_until timestamptz,
    CHECK (status <> 'in_progress' OR lease_until IS NOT NULL)
);

CREATE TABLE notifications (
    notification_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id uuid NOT NULL UNIQUE REFERENCES orders,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'failed'))
);

CREATE TABLE models (
    version text PRIMARY KEY,
    artifact_uri text NOT NULL,
    status text NOT NULL CHECK (status IN ('candidate', 'shadow', 'canary', 'active', 'retired')),
    metrics jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE prediction_log (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id uuid NOT NULL REFERENCES orders,
    model_version text NOT NULL,
    feature_version text NOT NULL,
    features jsonb NOT NULL,
    score double precision NOT NULL CHECK (score BETWEEN 0 AND 1),
    latency_ms integer NOT NULL CHECK (latency_ms >= 0),
    fallback_used boolean NOT NULL,
    ts timestamptz NOT NULL DEFAULT now()
);

COMMIT;
