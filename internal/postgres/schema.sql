CREATE TABLE IF NOT EXISTS rules (
    id text PRIMARY KEY,
    user_id text NOT NULL,
    definition jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS symbol_checkpoints (
    symbol text PRIMARY KEY,
    state jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS alerts (
    ord bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    alert_id text NOT NULL UNIQUE,
    rule_id text NOT NULL,
    user_id text NOT NULL,
    symbol text NOT NULL,
    event_seq bigint NOT NULL,
    triggered_at text NOT NULL,
    detected_at timestamptz NOT NULL,
    values_at_firing jsonb NOT NULL,
    UNIQUE (rule_id, symbol, event_seq)
);

CREATE INDEX IF NOT EXISTS alerts_user_detected_idx ON alerts (user_id, detected_at, ord);


ALTER TABLE rules ADD COLUMN IF NOT EXISTS created_at timestamptz NOT NULL DEFAULT now();

ALTER TABLE alerts ADD COLUMN IF NOT EXISTS news_item_id text;
ALTER TABLE alerts ALTER COLUMN event_seq DROP NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS alerts_news_identity_idx
    ON alerts (rule_id, symbol, news_item_id)
    WHERE news_item_id IS NOT NULL;

ALTER TABLE rules ADD COLUMN IF NOT EXISTS crossing_start jsonb;

CREATE TABLE IF NOT EXISTS daily_snapshots (
    cache_key bytea PRIMARY KEY,
    body bytea NOT NULL CHECK (octet_length(body) <= 262144),
    fetched_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    status integer NOT NULL
);

CREATE INDEX IF NOT EXISTS daily_snapshots_expiry_idx ON daily_snapshots (expires_at, cache_key);
