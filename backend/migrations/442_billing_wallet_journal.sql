-- A short-lived, WAL-logged inbox for priced personal wallet events.
-- Keep it separate from usage_billing_events: the legacy consumer has different
-- lease and balance semantics. No historical usage is backfilled.
CREATE TABLE billing_wallet_journal (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    request_id TEXT NOT NULL,
    api_key_id BIGINT NOT NULL,
    fingerprint TEXT NOT NULL,
    payload BYTEA NOT NULL,
    created_ms BIGINT NOT NULL,
    due_ms BIGINT NOT NULL,
    state SMALLINT NOT NULL DEFAULT 0 CHECK (state IN (0,1,2)),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    UNIQUE(request_id, api_key_id)
) WITH (autovacuum_vacuum_scale_factor=0.02, autovacuum_vacuum_threshold=500);

CREATE INDEX billing_wallet_journal_due ON billing_wallet_journal(due_ms,id)
    WHERE state IN (0,1);
