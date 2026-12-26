//go:build integration

package repository

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAccountQuotaHOTUpdates(t *testing.T) {
	ctx := t.Context()
	tx, err := integrationDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()

	var id int64
	var due, automatic bool
	var pool string
	err = tx.QueryRowContext(ctx, `INSERT INTO accounts(name, platform, type, extra)
		VALUES ('quota HOT', 'openai', 'apikey', '{"upstream_cost_guard_state":{"held":true},
			"upstream_pool_id":42,"domestic_route_auto_schedule":true}')
		RETURNING id, upstream_cost_guard_scan_due, upstream_pool_id_proj, domestic_route_auto_schedule_proj`).
		Scan(&id, &due, &pool, &automatic)
	require.NoError(t, err)
	require.True(t, due)
	require.Equal(t, "42", pool)
	require.True(t, automatic)

	const updates = 500
	stmt, err := tx.PrepareContext(ctx, `UPDATE accounts SET extra = extra ||
		jsonb_build_object('quota_used', $1::int, 'quota_daily_used', $1::int, 'quota_weekly_used', $1::int)
		WHERE id = $2`)
	require.NoError(t, err)
	defer func() { _ = stmt.Close() }()
	for i := 1; i <= updates; i++ {
		_, err = stmt.ExecContext(ctx, i, id)
		require.NoError(t, err)
	}

	// Transaction-local counters exclude other writers and need no stats flush.
	// Occasional page changes are expected since rollback keeps old tuples live.
	var total, hot int
	require.NoError(t, tx.QueryRowContext(ctx, `SELECT n_tup_upd, n_tup_hot_upd
		FROM pg_stat_xact_user_tables WHERE relid = 'accounts'::regclass`).Scan(&total, &hot))
	require.Equal(t, updates, total)
	require.Greater(t, float64(hot)/float64(total), 0.90, "%d HOT updates out of %d", hot, total)

	var cleared bool
	require.NoError(t, tx.QueryRowContext(ctx, `UPDATE accounts SET extra = '{}' WHERE id = $1
		RETURNING NOT upstream_cost_guard_scan_due AND upstream_pool_id_proj IS NULL
			AND NOT domestic_route_auto_schedule_proj`, id).Scan(&cleared))
	require.True(t, cleared)
}
