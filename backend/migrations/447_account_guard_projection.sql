-- Keep quota counters out of index dependencies. Preserve the text semantics
-- of 439 even for legacy pool identifiers that cannot be cast to bigint.
ALTER TABLE accounts
    ADD COLUMN IF NOT EXISTS upstream_cost_guard_scan_due boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS upstream_pool_id_proj text,
    ADD COLUMN IF NOT EXISTS domestic_route_auto_schedule_proj boolean NOT NULL DEFAULT false;

CREATE OR REPLACE FUNCTION project_account_guard_flags() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.upstream_cost_guard_scan_due := COALESCE(
        NEW.extra #>> '{upstream_cost_guard,enabled}' = 'true'
        OR NEW.extra #>> '{upstream_cost_guard_state,held}' = 'true', false);
    NEW.upstream_pool_id_proj := NEW.extra ->> 'upstream_pool_id';
    NEW.domestic_route_auto_schedule_proj := COALESCE(
        NEW.extra @> '{"domestic_route_auto_schedule":true}', false);
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS accounts_project_guard_flags ON accounts;
CREATE TRIGGER accounts_project_guard_flags
    BEFORE INSERT OR UPDATE ON accounts
    FOR EACH ROW EXECUTE FUNCTION project_account_guard_flags();

-- Let the trigger backfill only rows that can differ from the defaults.
UPDATE accounts SET upstream_cost_guard_scan_due = DEFAULT
WHERE extra ?| ARRAY['upstream_cost_guard', 'upstream_cost_guard_state',
                     'upstream_pool_id', 'domestic_route_auto_schedule']
   OR upstream_cost_guard_scan_due OR upstream_pool_id_proj IS NOT NULL
   OR domestic_route_auto_schedule_proj;
