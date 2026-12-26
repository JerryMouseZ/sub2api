-- Admission holds FOR SHARE on this projection through slot acquisition.
-- Quota and rate-limit writes must never contend for that row.
CREATE TABLE IF NOT EXISTS account_admission_config (
    account_id BIGINT PRIMARY KEY REFERENCES accounts(id) ON DELETE CASCADE,
    concurrency INT NOT NULL,
    upstream_pool_id BIGINT NOT NULL DEFAULT 0,
    upstream_pool_concurrency BIGINT NOT NULL DEFAULT 0,
    deleted_at TIMESTAMPTZ NULL
);

CREATE OR REPLACE FUNCTION account_admission_parse_bigint(raw TEXT)
RETURNS BIGINT
LANGUAGE plpgsql
IMMUTABLE
AS $$
DECLARE
    trimmed TEXT;
BEGIN
    IF raw IS NULL THEN
        RETURN 0;
    END IF;
    trimmed := BTRIM(raw);
    IF trimmed = '' OR trimmed !~ '^[+-]?[0-9]+$' THEN
        RETURN 0;
    END IF;
    BEGIN
        RETURN trimmed::bigint;
    EXCEPTION WHEN numeric_value_out_of_range OR invalid_text_representation THEN
        RETURN 0;
    END;
END;
$$;

CREATE OR REPLACE FUNCTION sync_account_admission_config()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    -- Check before the upsert: even ON CONFLICT ... WHERE would lock the row.
    IF TG_OP = 'UPDATE' AND
       (NEW.concurrency, COALESCE(NEW.extra->>'upstream_pool_id', '0'),
        COALESCE(NEW.extra->>'upstream_pool_concurrency', '0'), NEW.deleted_at)
       IS NOT DISTINCT FROM
       (OLD.concurrency, COALESCE(OLD.extra->>'upstream_pool_id', '0'),
        COALESCE(OLD.extra->>'upstream_pool_concurrency', '0'), OLD.deleted_at)
    THEN
        RETURN NEW;
    END IF;

    INSERT INTO account_admission_config
        (account_id, concurrency, upstream_pool_id, upstream_pool_concurrency, deleted_at)
    VALUES (NEW.id, NEW.concurrency,
            account_admission_parse_bigint(NEW.extra->>'upstream_pool_id'),
            account_admission_parse_bigint(NEW.extra->>'upstream_pool_concurrency'),
            NEW.deleted_at)
    ON CONFLICT (account_id) DO UPDATE SET
        concurrency = EXCLUDED.concurrency,
        upstream_pool_id = EXCLUDED.upstream_pool_id,
        upstream_pool_concurrency = EXCLUDED.upstream_pool_concurrency,
        deleted_at = EXCLUDED.deleted_at;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS accounts_sync_admission_config ON accounts;
CREATE TRIGGER accounts_sync_admission_config
AFTER INSERT OR UPDATE ON accounts
FOR EACH ROW EXECUTE FUNCTION sync_account_admission_config();

-- Install the trigger first so writers cannot slip between backfill and cutover.
INSERT INTO account_admission_config
    (account_id, concurrency, upstream_pool_id, upstream_pool_concurrency, deleted_at)
SELECT id, concurrency,
       account_admission_parse_bigint(extra->>'upstream_pool_id'),
       account_admission_parse_bigint(extra->>'upstream_pool_concurrency'),
       deleted_at
FROM accounts
ON CONFLICT (account_id) DO UPDATE SET
    concurrency = EXCLUDED.concurrency,
    upstream_pool_id = EXCLUDED.upstream_pool_id,
    upstream_pool_concurrency = EXCLUDED.upstream_pool_concurrency,
    deleted_at = EXCLUDED.deleted_at;
