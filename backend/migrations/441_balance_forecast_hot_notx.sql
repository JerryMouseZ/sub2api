-- The forecast still filters balance > 0 at read time. A predicate referencing
-- balance makes ordinary debits update all B-tree indexes instead of using HOT.
-- Build the replacement first. Existing installations may run this file again
-- after interruption, so keep both operations independently idempotent.
CREATE INDEX CONCURRENTLY IF NOT EXISTS balance_forecast_notify_users ON users(id)
 WHERE deleted_at IS NULL AND status = 'active' AND balance_notify_enabled;

DROP INDEX CONCURRENTLY IF EXISTS balance_forecast_users;
