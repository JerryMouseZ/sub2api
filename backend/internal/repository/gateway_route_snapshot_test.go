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

const gatewayReadRE = `SELECT .*account_performance_monitors.*ai_ops_controls.*account_groups.*p.deleted_at IS NULL.*json_agg\(g\).*g.deleted_at IS NULL.*FROM "accounts"`

func routeRowsWithPolicy() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"id", "platform", "type", "status", "schedulable", "proxy_id", "proxy_fallback_origin_id", routePause, routeLinks, routeProxy, routeOrigin, routePolicies})
}

func TestGatewayRequestOneAccountSingleReadAndRevocation(t *testing.T) {
	r, m := routeTestRepo(t)
	for _, revoked := range []bool{false, true} {
		var bindings []byte
		if !revoked {
			bindings = []byte(`[{"account_id":7,"group_id":8,"priority":2,"allowed_models":[" gpt-5 ","gpt-5"],"created_at":"2026-01-01T00:00:00+00:00"}]`)
		}
		m.ExpectQuery(gatewayReadRE).WithArgs(int64(8), int64(7)).WillReturnRows(routeRowsWithPolicy().
			AddRow(7, "gateway", "gateway", "active", true, 5, 6, revoked, bindings,
				[]byte(`{"id":5,"host":"example.invalid","port":1234,"name":"proxy"}`), "origin",
				[]byte(`[{"id":8,"name":"target","status":"active","platform":"openai"}]`)))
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
	const query = `^WITH "target_group" AS .*FROM "groups".*"candidates" AS .*FROM "accounts".*"route_unmatched".*"route_target".*"route_policies".*` +
		`account_performance_monitors.*ai_ops_controls.*account_groups.*RIGHT JOIN "target_group".*ORDER BY "accounts"\."priority" ASC, "accounts"\."id" ASC$`
	expectRead := func() *sqlmock.Rows {
		rows := sqlmock.NewRows([]string{"id", "platform", "type", "status", "schedulable", routeUnmatched, routeTarget, routePolicies, routePause, routeLinks, routeProxy, routeOrigin})
		m.ExpectQuery(query).WithArgs(int64(8), service.StatusActive, service.PlatformOpenAI, service.PlatformComposite,
			service.PlatformGateway, service.AccountTypeGateway, service.StatusActive, int64(8)).WillReturnRows(rows)
		return rows
	}
	target := []byte(`{"id":8,"name":"target","status":"active","platform":"openai"}`)
	policies := []byte(`[{"id":12,"name":"other","status":"active","platform":"openai"}]`)
	expectRead().
		AddRow(7, "gateway", "gateway", "active", true, false, target, policies, false, []byte(`[{"account_id":7,"group_id":8},{"account_id":7,"group_id":12}]`), nil, nil).
		AddRow(9, "gateway", "gateway", "active", true, false, nil, nil, true, []byte(`[{"account_id":9,"group_id":8},{"account_id":9,"group_id":12}]`), nil, nil)
	accounts, g, err := r.ListGatewayRequestCandidates(t.Context(), 8, service.PlatformOpenAI)
	require.NoError(t, err)
	require.Len(t, accounts, 2)
	require.NotNil(t, g)
	require.EqualValues(t, 8, g.ID)
	require.EqualValues(t, 7, accounts[0].ID)
	require.EqualValues(t, 9, accounts[1].ID)
	require.False(t, accounts[0].PerformancePaused)
	require.True(t, accounts[1].PerformancePaused)
	for i := range accounts {
		require.Len(t, accounts[i].AccountGroups, 2)
		require.Len(t, accounts[i].Groups, 2)
		require.Same(t, g, accounts[i].AccountGroups[0].Group)
		require.Same(t, g, accounts[i].Groups[0])
		require.Same(t, accounts[i].Groups[1], accounts[i].AccountGroups[1].Group)
	}
	require.EqualValues(t, 12, accounts[0].Groups[1].ID)
	require.Same(t, accounts[0].Groups[1], accounts[1].Groups[1])
	require.Empty(t, r.routeReads)

	// An existing group without candidates produces one NULL account row.
	expectRead().AddRow(nil, nil, nil, nil, nil, true, target, nil, false, nil, nil, nil)
	accounts, g, err = r.ListGatewayRequestCandidates(t.Context(), 8, service.PlatformOpenAI)
	require.NoError(t, err)
	require.Equal(t, []service.Account{}, accounts)
	require.NotNil(t, g)
	require.EqualValues(t, 8, g.ID)
	require.Empty(t, r.routeReads)

	// A malformed id=0 row with route_unmatched=false must not be treated as an empty group.
	expectRead().AddRow(0, "gateway", "gateway", "active", true, false, target, nil, false, nil, nil, nil)
	accounts, g, err = r.ListGatewayRequestCandidates(t.Context(), 8, service.PlatformOpenAI)
	require.ErrorIs(t, err, service.ErrAccountNotFound)
	require.Nil(t, accounts)
	require.Nil(t, g)
	require.Empty(t, r.routeReads)

	// A missing group produces no rows.
	expectRead()
	accounts, g, err = r.ListGatewayRequestCandidates(t.Context(), 8, service.PlatformOpenAI)
	require.ErrorIs(t, err, service.ErrGroupNotFound)
	require.Nil(t, accounts)
	require.Nil(t, g)
	require.Empty(t, r.routeReads)
	require.NoError(t, m.ExpectationsWereMet())
}

func TestGatewayRequestStateFailuresRejectPartialRead(t *testing.T) {
	for _, failure := range []string{"missing", "bad-json", "wrong-owner", "wrong-proxy", "read-error", "deleted-group", "malformed-policy", "missing-pause", "wrong-id"} {
		t.Run(failure, func(t *testing.T) {
			r, m := routeTestRepo(t)
			q := m.ExpectQuery(gatewayReadRE)
			var links, proxy any
			var pause any = false
			var policies any = []byte(`[{"id":8}]`)
			id := int64(7)
			switch failure {
			case "bad-json":
				links = []byte("{")
			case "wrong-owner":
				links = []byte(`[{"account_id":101,"group_id":8}]`)
			case "wrong-proxy":
				proxy = []byte(`{"id":6}`)
			case "deleted-group":
				policies = nil
			case "malformed-policy":
				policies = []byte(`[{"id":8},{"id":8}]`)
			case "missing-pause":
				pause = nil
			case "wrong-id":
				id = 9
			}
			switch failure {
			case "read-error":
				q.WillReturnError(errors.New("unavailable"))
			case "missing":
				q.WillReturnRows(routeRowsWithPolicy())
			default:
				q.WillReturnRows(routeRowsWithPolicy().AddRow(id, "gateway", "gateway", "active", true, 5, 6, pause, links, proxy, nil, policies))
			}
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
	m.ExpectQuery(turnReadRE).WithArgs(int64(7)).WillReturnRows(turnReadRows().
		AddRow(7, "gateway", "gateway", "active", true, nil, true, []byte(`[{"account_id":7,"group_id":8,"allowed_models":["model-a"]}]`), nil, nil))
	a, parent, err := r.GetOpenAITurnAdmission(t.Context(), 7)
	require.NoError(t, err)
	require.Nil(t, parent)
	require.True(t, a.PerformancePaused)
	require.Equal(t, []int64{8}, a.GroupIDs)
	require.Nil(t, a.AccountGroups[0].Group)
	require.Empty(t, r.routeReads)
	require.NoError(t, m.ExpectationsWereMet())
}

func TestOpenAITurnAdmissionSnapshotSingleRead(t *testing.T) {
	repo, m := turnReadFixture(t)
	m.ExpectQuery(turnReadRE).WithArgs(int64(7)).WillReturnRows(turnReadRows().
		AddRow(7, "openai", "oauth", "active", true, 2, true, nil, nil, nil).
		AddRow(2, "openai", "oauth", "active", true, nil, false, nil, nil, nil))
	turn, err := repo.GetOpenAITurnAdmissionSnapshot(t.Context(), 7, 0)
	require.NoError(t, err)
	require.True(t, turn.Account.PerformancePaused)
	require.EqualValues(t, 2, turn.Parent.ID)
	require.Nil(t, turn.LiveGroup)

	m.ExpectQuery(gatewayReadRE).WithArgs(int64(8), int64(7)).WillReturnRows(routeRowsWithPolicy().
		AddRow(7, "gateway", "gateway", "active", true, nil, nil, false, []byte(`[{"account_id":7,"group_id":8}]`), nil, nil,
			[]byte(`[{"id":8,"status":"active","platform":"openai"}]`)))
	turn, err = repo.GetOpenAITurnAdmissionSnapshot(t.Context(), 7, 8)
	require.NoError(t, err)
	require.Same(t, turn.LiveGroup, turn.Account.AccountGroups[0].Group)
	require.EqualValues(t, 8, turn.LiveGroup.ID)
	require.Nil(t, turn.Parent)
	require.Empty(t, repo.routeReads)
}
