//go:build unit

package repository

import (
	"context"
	"errors"
	"testing"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func routeTestRepo(t *testing.T) (*accountRepository, sqlmock.Sqlmock) {
	t.Helper()
	db, m, err := sqlmock.New()
	require.NoError(t, err)
	db.SetMaxOpenConns(128)
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() { _ = client.Close(); _ = db.Close() })
	return newAccountRepositoryWithSQL(client, db, nil), m
}

func routeTestAccounts(ids ...int64) *sqlmock.Rows {
	rs := sqlmock.NewRows([]string{"id", "platform", "type", "status", "schedulable", "proxy_id", "proxy_fallback_origin_id"})
	for _, id := range ids {
		rs.AddRow(id, service.PlatformGateway, service.AccountTypeGateway, service.StatusActive, true, 5, 6)
	}
	return rs
}
func routeTestState() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"id", "paused", "bindings", "proxy", "origin"})
}
func routeTestGroups() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"id", "name", "platform", "status"}).AddRow(8, "target", service.PlatformOpenAI, service.StatusActive)
}

func TestGatewayRequestOneAccountThreeReadsAndRevocation(t *testing.T) {
	r, m := routeTestRepo(t)
	for _, revoked := range []bool{false, true} {
		m.ExpectBegin()
		m.ExpectQuery(`SELECT .* FROM "accounts"`).WillReturnRows(routeTestAccounts(7))
		var bindings []byte
		if !revoked {
			bindings = []byte(`[{"account_id":7,"group_id":8,"priority":2,"allowed_models":[" gpt-5 ","gpt-5"],"created_at":"2026-01-01T00:00:00+00:00"}]`)
		}
		m.ExpectQuery("SELECT a.id, EXISTS .*ai_ops_controls.*account_groups.*p.deleted_at IS NULL.*a.deleted_at IS NULL").WithArgs("{7}").WillReturnRows(
			routeTestState().AddRow(7, revoked, bindings, []byte(`{"id":5,"host":"example.invalid","port":1234,"name":"proxy"}`), "origin"))
		m.ExpectQuery(`SELECT .* FROM "groups".*deleted_at.*IS NULL`).WillReturnRows(routeTestGroups())
		m.ExpectCommit()
		a, g, err := r.GatewayRequestAccount(t.Context(), 7, 8)
		require.NoError(t, err)
		require.Equal(t, int64(8), g.ID)
		require.Equal(t, revoked, a.PerformancePaused)
		require.Equal(t, "example.invalid", a.Proxy.Host)
		require.Equal(t, "origin", *a.ProxyFallbackOriginName)
		if revoked {
			require.Empty(t, a.GroupIDs)
			require.Empty(t, a.AccountGroups)
		} else {
			require.Equal(t, []int64{8}, a.GroupIDs)
			require.Equal(t, []string{"gpt-5"}, a.AccountGroups[0].AllowedModels)
			require.Same(t, g, a.AccountGroups[0].Group)
		}
		require.Empty(t, r.routeReads)
	}
	require.NoError(t, m.ExpectationsWereMet())
}

func TestGatewayRequestCandidatesBatchPreservesOrder(t *testing.T) {
	r, m := routeTestRepo(t)
	m.ExpectBegin()
	m.ExpectQuery(`SELECT .* FROM "groups"`).WillReturnRows(routeTestGroups())
	m.ExpectQuery(`SELECT .* FROM "accounts".*ORDER BY`).WillReturnRows(routeTestAccounts(7, 9))
	// Return both metadata rows out of order. No per-account or redundant group SELECT.
	m.ExpectQuery("SELECT a.id, EXISTS").WithArgs("{7,9}").WillReturnRows(routeTestState().
		AddRow(9, true, []byte(`[{"account_id":9,"group_id":8}]`), nil, nil).
		AddRow(7, false, []byte(`[{"account_id":7,"group_id":8}]`), nil, nil))
	m.ExpectCommit()
	accounts, g, err := r.ListGatewayRequestCandidates(t.Context(), 8, service.PlatformOpenAI)
	require.NoError(t, err)
	require.Len(t, accounts, 2)
	require.EqualValues(t, 7, accounts[0].ID)
	require.EqualValues(t, 9, accounts[1].ID)
	require.False(t, accounts[0].PerformancePaused)
	require.True(t, accounts[1].PerformancePaused)
	require.Same(t, g, accounts[0].Groups[0])
	require.Nil(t, accounts[0].Proxy)
	require.NoError(t, m.ExpectationsWereMet())
}

func TestGatewayRequestStateFailuresRollBack(t *testing.T) {
	for _, failure := range []string{"missing", "bad-json", "wrong-owner", "wrong-proxy", "read-error", "deleted-group"} {
		t.Run(failure, func(t *testing.T) {
			r, m := routeTestRepo(t)
			m.ExpectBegin()
			m.ExpectQuery(`SELECT .* FROM "accounts"`).WillReturnRows(routeTestAccounts(7))
			q := m.ExpectQuery("SELECT a.id, EXISTS")
			switch failure {
			case "missing":
				q.WillReturnRows(routeTestState())
			case "bad-json":
				q.WillReturnRows(routeTestState().AddRow(7, false, []byte("{"), nil, nil))
			case "wrong-owner":
				q.WillReturnRows(routeTestState().AddRow(7, false, []byte(`[{"account_id":101,"group_id":8}]`), nil, nil))
			case "wrong-proxy":
				q.WillReturnRows(routeTestState().AddRow(7, false, nil, []byte(`{"id":6}`), nil))
			case "read-error":
				q.WillReturnError(errors.New("unavailable"))
			case "deleted-group":
				q.WillReturnRows(routeTestState().AddRow(7, false, nil, nil, nil))
				m.ExpectQuery(`SELECT .* FROM "groups"`).WillReturnRows(sqlmock.NewRows([]string{"id"}))
			}
			m.ExpectRollback()
			a, g, err := r.GatewayRequestAccount(t.Context(), 7, 8)
			require.Error(t, err)
			require.Nil(t, a)
			require.Nil(t, g)
			require.Empty(t, r.routeReads)
			require.NoError(t, m.ExpectationsWereMet())
		})
	}
}

func TestGatewayRouteReadLimitBeforeSQL(t *testing.T) {
	r, m := routeTestRepo(t)
	require.Equal(t, 96, cap(r.routeReads))
	for i := 0; i < cap(r.routeReads); i++ {
		release, err := r.acquireRouteRead(t.Context())
		require.NoError(t, err)
		t.Cleanup(release)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err := r.GatewayRequestAccount(ctx, 7, 8)
	require.ErrorIs(t, err, context.Canceled)
	_, _, err = r.GetOpenAITurnAdmission(ctx, 7)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, m.ExpectationsWereMet())
}

func TestGatewayRouteTurnRequiresFreshLightweightState(t *testing.T) {
	r, m := routeTestRepo(t)
	m.ExpectBegin()
	m.ExpectQuery(`SELECT .* FROM "accounts"`).WillReturnRows(routeTestAccounts(7))
	m.ExpectQuery("SELECT a.id, EXISTS").WithArgs("{7}").WillReturnRows(routeTestState().
		AddRow(7, true, []byte(`[{"account_id":7,"group_id":8,"allowed_models":["model-a"]}]`), nil, nil))
	m.ExpectCommit()
	a, parent, err := r.GetOpenAITurnAdmission(t.Context(), 7)
	require.NoError(t, err)
	require.Nil(t, parent)
	require.True(t, a.PerformancePaused)
	require.Equal(t, []int64{8}, a.GroupIDs)
	require.Nil(t, a.AccountGroups[0].Group)
	require.Empty(t, r.routeReads)
	require.NoError(t, m.ExpectationsWereMet())
}
