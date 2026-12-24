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

const turnReadRE = `SELECT .*account_performance_monitors.*ai_ops_controls.*account_groups.*EXISTS .*FROM groups g WHERE g.id=l.group_id AND g.deleted_at IS NULL.*proxies.*FROM "accounts".*unnest.*parent_account_id.*deleted_at`

func turnReadFixture(t *testing.T) (*accountRepository, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	db.SetMaxOpenConns(16)
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() {
		require.NoError(t, mock.ExpectationsWereMet())
		_ = client.Close()
	})
	return newAccountRepositoryWithSQL(client, db, nil), mock
}

func turnReadRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"id", "platform", "type", "status", "schedulable", "parent_account_id", routePause, routeLinks, routeProxy, routeOrigin})
}

func TestOpenAITurnAdmissionSingleStatement(t *testing.T) {
	for _, failure := range []string{"", "read", "missing", "no-pause", "invalid-links", "revoked-parent", "wrong-parent", "truncated"} {
		t.Run(failure, func(t *testing.T) {
			repo, mock := turnReadFixture(t)
			q := mock.ExpectQuery(turnReadRE).WithArgs(int64(7))
			rows := turnReadRows()
			switch failure {
			case "read":
				q.WillReturnError(errors.New("read failed"))
			case "missing":
				q.WillReturnRows(rows)
			case "no-pause":
				q.WillReturnRows(rows.AddRow(7, "openai", "oauth", "active", true, nil, nil, nil, nil, nil))
			case "invalid-links":
				q.WillReturnRows(rows.AddRow(7, "openai", "oauth", "active", true, nil, false, []byte("{"), nil, nil))
			case "revoked-parent":
				q.WillReturnRows(rows.AddRow(7, "openai", "oauth", "active", true, 2, false, nil, nil, nil))
			case "wrong-parent":
				q.WillReturnRows(rows.AddRow(7, "openai", "oauth", "active", true, 2, false, nil, nil, nil).AddRow(3, "openai", "oauth", "active", true, nil, false, nil, nil, nil))
			case "truncated":
				q.WillReturnRows(rows.AddRow(7, "openai", "oauth", "active", true, 2, false, nil, nil, nil).AddRow(2, "openai", "oauth", "active", true, nil, false, nil, nil, nil).RowError(1, errors.New("partial read")))
			default:
				q.WillReturnRows(rows.AddRow(7, "openai", "oauth", "active", true, nil, false, nil, nil, nil))
			}
			a, parent, err := repo.GetOpenAITurnAdmission(context.Background(), 7)
			if failure == "" {
				require.NoError(t, err)
				require.EqualValues(t, 7, a.ID)
				require.True(t, a.IsSchedulable())
				require.Empty(t, a.GroupIDs)
			} else {
				require.Error(t, err)
				require.Nil(t, a, "no stale or split snapshot fallback")
			}
			require.Nil(t, parent)
			require.Empty(t, repo.routeReads)
		})
	}
}

func TestOpenAITurnAdmissionLoadsOnlyMembershipAndModelRestrictions(t *testing.T) {
	repo, mock := turnReadFixture(t)
	mock.ExpectQuery(turnReadRE).WillReturnRows(turnReadRows().AddRow(7, "openai", "oauth", "active", true, nil, false,
		[]byte(`[{"account_id":7,"group_id":9,"priority":3,"allowed_models":["gpt-6-astra"]}]`), nil, nil))
	account, parent, err := repo.GetOpenAITurnAdmission(t.Context(), 7)
	require.NoError(t, err)
	require.Nil(t, parent)
	require.Equal(t, []int64{9}, account.GroupIDs)
	require.Len(t, account.AccountGroups, 1)
	require.Nil(t, account.AccountGroups[0].Group)
	groupID := int64(9)
	require.True(t, account.IsModelAllowedInGroup(&groupID, "gpt-6-astra"))
	require.False(t, account.IsModelAllowedInGroup(&groupID, "gpt-5.5"))
}

func TestOpenAITurnAdmissionPreservesIndependentPause(t *testing.T) {
	repo, mock := turnReadFixture(t)
	mock.ExpectQuery(turnReadRE).WillReturnRows(turnReadRows().AddRow(7, "openai", "oauth", "active", true, nil, true, nil, nil, nil))
	account, parent, err := repo.GetOpenAITurnAdmission(t.Context(), 7)
	require.NoError(t, err)
	require.Nil(t, parent)
	require.True(t, account.Schedulable, "do not rewrite the administrator's scheduling switch")
	require.True(t, account.PerformancePaused)
	require.False(t, account.IsSchedulable(), "independent pause blocks another upstream turn")
}

func TestOpenAITurnAdmissionParentSameSnapshot(t *testing.T) {
	repo, mock := turnReadFixture(t)
	mock.ExpectQuery(turnReadRE).WithArgs(int64(7)).WillReturnRows(turnReadRows().
		AddRow(3, "openai", "oauth", "active", true, nil, true, nil, nil, nil).
		AddRow(7, "openai", "oauth", "active", true, 3, false, nil, nil, nil))
	a, parent, err := repo.GetOpenAITurnAdmission(t.Context(), 7)
	require.NoError(t, err)
	require.True(t, a.IsShadow())
	require.EqualValues(t, 3, parent.ID)
	require.True(t, parent.PerformancePaused)
	require.False(t, a.PerformancePaused)
}

func TestOpenAITurnAdmissionNoVisibleChild(t *testing.T) {
	repo, mock := turnReadFixture(t)
	mock.ExpectQuery(turnReadRE).WillReturnRows(turnReadRows().AddRow(3, "openai", "oauth", "active", true, nil, false, nil, nil, nil))
	a, parent, err := repo.GetOpenAITurnAdmission(service.WithObserverScope(t.Context(), []int64{8}), 7)
	require.ErrorIs(t, err, service.ErrAccountNotFound)
	require.Nil(t, a)
	require.Nil(t, parent)
}

func TestOpenAITurnAdmissionTransactionIsolation(t *testing.T) {
	repo, mock := turnReadFixture(t)
	mock.ExpectBegin()
	tx, err := repo.client.Tx(t.Context())
	require.NoError(t, err)
	ctx := dbent.NewTxContext(t.Context(), tx)
	for _, tc := range []struct {
		isolation string
		fixed     bool
	}{
		{"read committed", false},
		{"repeatable read", true},
		{"serializable", true},
	} {
		rows := sqlmock.NewRows([]string{"id", "platform", "type", "status", "schedulable", routePause, routeLinks, routeProxy, routeOrigin, routeIsolation})
		mock.ExpectQuery("SELECT .*current_setting.*transaction_isolation").WithArgs(int64(7)).
			WillReturnRows(rows.AddRow(7, "openai", "oauth", "active", true, false, nil, nil, nil, tc.isolation))
		snapshot, err := repo.GetOpenAITurnAdmissionSnapshot(ctx, 7, 0)
		require.NoError(t, err)
		require.Equal(t, tc.fixed, snapshot.RequiresIndependentPauseCheck)
	}
	// Never assume READ COMMITTED when the projection is absent.
	mock.ExpectQuery(turnReadRE).WillReturnRows(turnReadRows().AddRow(7, "openai", "oauth", "active", true, nil, false, nil, nil, nil))
	_, err = repo.GetOpenAITurnAdmissionSnapshot(ctx, 7, 0)
	require.ErrorContains(t, err, routeIsolation)
	mock.ExpectRollback()
	require.NoError(t, tx.Rollback())
}
