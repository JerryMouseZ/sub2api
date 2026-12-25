//go:build unit

package repository

import (
	"strings"
	"testing"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/stretchr/testify/require"
)

func TestAccountGuardProjectionIndexes(t *testing.T) {
	raw, err := migrations.FS.ReadFile(accountExtraIndexesMigration)
	require.NoError(t, err)
	sql := strings.Join(strings.Fields(string(raw)), " ")
	create, _, found := strings.Cut(sql, "DROP INDEX")
	require.True(t, found)
	require.NotContains(t, strings.ToLower(create), "extra")
	require.Contains(t, create, "WHERE deleted_at IS NULL AND status='active' AND upstream_cost_guard_scan_due")
	require.Contains(t, create, "ON accounts (upstream_pool_id_proj)")
	require.Contains(t, create, "WHERE deleted_at IS NULL AND domestic_route_auto_schedule_proj")
	for _, old := range []string{"idx_accounts_extra_gin", "idx_accounts_upstream_cost_guard_scan",
		"idx_accounts_upstream_pool", "accounts_domestic_route_probe_due"} {
		require.Contains(t, sql, "DROP INDEX CONCURRENTLY IF EXISTS "+old+";")
	}
}

func TestAccountGuardScanUsesProjection(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	mock.ExpectQuery(`SELECT id,platform,type,extra,updated_at FROM accounts
		WHERE id>$1 AND deleted_at IS NULL AND status='active' AND upstream_cost_guard_scan_due
		ORDER BY id LIMIT $2`).WithArgs(int64(7), 100).
		WillReturnRows(sqlmock.NewRows([]string{"id", "platform", "type", "extra", "updated_at"}))
	repo := &accountRepository{sql: db}
	_, err = repo.ListUpstreamCostGuardAccounts(t.Context(), 7, 101)
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}
