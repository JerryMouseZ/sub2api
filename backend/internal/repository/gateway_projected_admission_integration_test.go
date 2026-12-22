//go:build integration

package repository

import (
	"encoding/json/jsontext"
	"testing"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// The outer transaction is the harness's rollback boundary. No fixture data
// is retained; an admission read must be able to see uncommitted changes.
func TestGatewayProjectedAdmissionIntegration(t *testing.T) {
	ctx := t.Context()
	tx := testEntTx(t)
	client := tx.Client()
	r := newAccountRepositoryWithSQL(client, tx, nil)
	group, err := client.Group.Create().SetName("projected-gateway-policy").
		SetPlatform(service.PlatformOpenAI).SetStatus(service.StatusActive).
		SetRateMultiplier(1.25).SetModelPricing(jsontext.Value(`[{"model":"unit-model"}]`)).Save(ctx)
	require.NoError(t, err)
	extra := createEntGroup(t, ctx, client, "projected-gateway-extra")
	m, err := client.Account.Create().SetName("projected-account").SetPlatform(service.PlatformGateway).
		SetType(service.AccountTypeGateway).SetStatus(service.StatusActive).SetSchedulable(true).
		SetCredentials(map[string]any{}).Save(ctx)
	require.NoError(t, err)
	for i, g := range []*dbent.Group{group, extra} {
		_, err = client.AccountGroup.Create().SetAccountID(m.ID).SetGroupID(g.ID).SetPriority(i + 1).
			SetAllowedModels([]string{"unit-model"}).Save(ctx)
		require.NoError(t, err)
	}
	a, live, err := r.GatewayRequestAccount(ctx, m.ID, group.ID)
	require.NoError(t, err)
	require.Equal(t, []int64{group.ID, extra.ID}, a.GroupIDs)
	require.Len(t, a.Groups, 2)
	require.Same(t, live, a.AccountGroups[0].Group)
	require.Equal(t, []string{"unit-model"}, a.AccountGroups[0].AllowedModels)
	require.Equal(t, 1.25, live.RateMultiplier)
	expected, err := client.Group.Get(ctx, group.ID)
	require.NoError(t, err)
	require.Equal(t, groupEntityToService(expected), live)
	require.Len(t, live.ModelPricing, 1)
	direct, err := r.SchedulingAccount(ctx, m.ID)
	require.NoError(t, err)
	require.Equal(t, a, direct, "same policy and membership data without adding an implicit target")
	generic, err := r.GetByID(ctx, m.ID)
	require.NoError(t, err)
	require.Equal(t, generic, direct, "preserve typed hydration for live groups")

	denied := service.WithObserverScope(ctx, []int64{})
	_, _, err = r.GatewayRequestAccount(denied, m.ID, group.ID)
	require.ErrorIs(t, err, service.ErrAccountNotFound)
	_, err = tx.ExecContext(ctx, "DELETE FROM account_groups WHERE account_id=$1 AND group_id=$2", m.ID, group.ID)
	require.NoError(t, err)
	a, live, err = r.GatewayRequestAccount(ctx, m.ID, group.ID)
	require.NoError(t, err)
	require.Equal(t, group.ID, live.ID)
	require.Equal(t, []int64{extra.ID}, a.GroupIDs)
	direct, err = r.SchedulingAccount(ctx, m.ID)
	require.NoError(t, err)
	require.Equal(t, []int64{extra.ID}, direct.GroupIDs)
	_, err = tx.ExecContext(ctx, "UPDATE groups SET deleted_at=now() WHERE id=$1", group.ID)
	require.NoError(t, err)
	_, _, err = r.GatewayRequestAccount(ctx, m.ID, group.ID)
	require.ErrorIs(t, err, service.ErrGroupNotFound)
}

func TestOpenAITurnAdmissionVisibleParentIntegration(t *testing.T) {
	ctx := t.Context()
	tx := testEntTx(t)
	client := tx.Client()
	r := newAccountRepositoryWithSQL(client, tx, nil)
	makeAccount := func(name string) *dbent.AccountCreate {
		return client.Account.Create().SetName(name).SetPlatform(service.PlatformOpenAI).
			SetType(service.AccountTypeOAuth).SetStatus(service.StatusActive).SetSchedulable(true).
			SetCredentials(map[string]any{})
	}
	parent, err := makeAccount("turn-origin").Save(ctx)
	require.NoError(t, err)
	child, err := makeAccount("turn-child").SetParentAccountID(parent.ID).SetQuotaDimension("spark").Save(ctx)
	require.NoError(t, err)
	g := createEntGroup(t, ctx, client, "projected-allowed")
	_, err = client.AccountGroup.Create().SetGroupID(g.ID).SetAccountID(child.ID).Save(ctx)
	require.NoError(t, err)
	a, p, err := r.GetOpenAITurnAdmission(ctx, child.ID)
	require.NoError(t, err)
	require.Equal(t, child.ID, a.ID)
	require.Equal(t, parent.ID, p.ID)
	require.Nil(t, a.AccountGroups[0].Group)
	scoped := service.WithObserverScope(ctx, []int64{g.ID})
	a, p, err = r.GetOpenAITurnAdmission(scoped, child.ID)
	require.ErrorIs(t, err, service.ErrAccountNotFound)
	require.Nil(t, a)
	require.Nil(t, p)
	_, err = client.AccountGroup.Create().SetGroupID(g.ID).SetAccountID(parent.ID).Save(ctx)
	require.NoError(t, err)
	_, p, err = r.GetOpenAITurnAdmission(scoped, child.ID)
	require.NoError(t, err)
	require.Equal(t, parent.ID, p.ID)
	_, err = tx.ExecContext(ctx, "UPDATE accounts SET deleted_at=now() WHERE id=$1", parent.ID)
	require.NoError(t, err)
	_, _, err = r.GetOpenAITurnAdmission(ctx, child.ID)
	require.ErrorIs(t, err, service.ErrAccountNotFound)
}

func TestBalanceForecastHotIndexIntegration(t *testing.T) {
	tx := testTx(t)
	var valid, missingOld, mentionsBalance, checksNotify bool
	err := tx.QueryRowContext(t.Context(), `
    SELECT i.indisvalid AND i.indisready,
      to_regclass('balance_forecast_users') IS NULL,
      pg_get_indexdef(i.indexrelid) ~ '\m(balance|updated_at|frozen_balance)\M',
      pg_get_expr(i.indpred,i.indrelid) LIKE '%balance_notify_enabled%'
    FROM pg_index i WHERE i.indrelid='users'::regclass AND i.indexrelid=$1::regclass`, balanceForecastNotifyIndex).Scan(&valid, &missingOld, &mentionsBalance, &checksNotify)
	require.NoError(t, err)
	require.True(t, valid)
	require.True(t, missingOld)
	require.False(t, mentionsBalance)
	require.True(t, checksNotify)
}
