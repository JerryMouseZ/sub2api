CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_accounts_upstream_cost_guard_scan_v2
    ON accounts (id)
    WHERE deleted_at IS NULL AND status='active' AND upstream_cost_guard_scan_due;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_accounts_upstream_pool_v2
    ON accounts (upstream_pool_id_proj)
    WHERE deleted_at IS NULL AND upstream_pool_id_proj IS NOT NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS accounts_domestic_route_probe_due_v2
    ON accounts (domestic_route_probe_at NULLS FIRST, id)
    WHERE deleted_at IS NULL AND domestic_route_auto_schedule_proj;

DROP INDEX CONCURRENTLY IF EXISTS idx_accounts_extra_gin;
DROP INDEX CONCURRENTLY IF EXISTS idx_accounts_upstream_cost_guard_scan;
DROP INDEX CONCURRENTLY IF EXISTS idx_accounts_upstream_pool;
DROP INDEX CONCURRENTLY IF EXISTS accounts_domestic_route_probe_due;
