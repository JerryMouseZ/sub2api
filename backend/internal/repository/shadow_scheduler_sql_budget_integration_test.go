//go:build integration

package repository

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

type shadowStickyCache struct {
	service.GatewayCache
	service.SchedulerCache
	account *service.Account
}

func (c shadowStickyCache) GetSessionAccountID(context.Context, int64, string) (int64, error) {
	return c.account.ID, nil
}

func (c shadowStickyCache) RefreshSessionTTL(context.Context, int64, string, time.Duration) error {
	return nil
}

func (c shadowStickyCache) GetAccount(context.Context, int64) (*service.Account, error) {
	return c.account, nil
}

type shadowSearchUpstream struct{}

func (shadowSearchUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	if req.Header.Get("Authorization") != "Bearer synthetic" || req.Header.Get("ChatGPT-Account-ID") != "shadow-owner" {
		return nil, fmt.Errorf("missing shadow parent headers")
	}
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{}`))}, nil
}

func (u shadowSearchUpstream) DoWithTLS(req *http.Request, proxy string, id int64, n int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return u.Do(req, proxy, id, n)
}

func TestShadowSchedulerSQLBudgetIntegration(t *testing.T) {
	ctx := t.Context()
	// Commit the fixtures so a read that opens its own transaction is observable.
	client := integrationEntClient
	proxy := mustCreateProxy(t, client, &service.Proxy{Name: "shadow-budget-proxy"})
	t.Cleanup(func() { _, _ = integrationDB.Exec("DELETE FROM proxies WHERE id=$1", proxy.ID) })
	childGroup := createEntGroup(t, ctx, client, "shadow-budget-child")
	parentGroup := createEntGroup(t, ctx, client, "shadow-budget-parent")
	t.Cleanup(func() {
		_, _ = integrationDB.Exec("DELETE FROM groups WHERE id IN ($1,$2)", childGroup.ID, parentGroup.ID)
	})
	create := func(name string) *dbent.AccountCreate {
		return client.Account.Create().SetName(name).SetPlatform(service.PlatformOpenAI).
			SetType(service.AccountTypeOAuth).SetStatus(service.StatusActive).SetSchedulable(true)
	}
	parent, err := create("shadow-budget-owner").SetProxyID(proxy.ID).
		SetCredentials(map[string]any{"access_token": "synthetic", "_token_version": 2, "chatgpt_account_id": "shadow-owner"}).
		SetExtra(map[string]any{"privacy_mode": "training_off"}).Save(ctx)
	require.NoError(t, err)
	child, err := create("shadow-budget-selected").SetParentAccountID(parent.ID).
		SetQuotaDimension("spark").SetCredentials(map[string]any{}).Save(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = integrationDB.Exec("DELETE FROM account_groups WHERE account_id IN ($1,$2)", child.ID, parent.ID)
		_, _ = integrationDB.Exec("DELETE FROM accounts WHERE id IN ($1,$2)", child.ID, parent.ID)
	})
	_, err = client.AccountGroup.Create().SetAccountID(child.ID).SetGroupID(childGroup.ID).Save(ctx)
	require.NoError(t, err)
	_, err = client.AccountGroup.Create().SetAccountID(parent.ID).SetGroupID(parentGroup.ID).Save(ctx)
	require.NoError(t, err)

	connector, err := pq.NewConnector(integrationDSN)
	require.NoError(t, err)
	db := sql.OpenDB(newServerTimingConnector(connector))
	t.Cleanup(func() { _ = db.Close() })
	// Server timing counts statements, but BEGIN and COMMIT only contribute
	// duration. Reject any Ent operation other than a direct query as well.
	driver := dialect.Debug(entsql.OpenDB(dialect.Postgres, db), func(args ...any) {
		op, _, _ := strings.Cut(fmt.Sprint(args...), ":")
		assert.Equal(t, "driver.Query", op)
	})
	repo := newAccountRepositoryWithSQL(dbent.NewClient(dbent.Driver(driver)), db, nil)
	budget := func(want int, read func(context.Context)) {
		t.Helper()
		timer := servertiming.New(time.Now())
		read(servertiming.WithCollector(ctx, timer))
		require.Contains(t, timer.HeaderValue(time.Now(), ""), fmt.Sprintf(`desc="queries=%d"`, want))
	}

	var selected, owner *service.Account
	budget(1, func(ctx context.Context) {
		selected, owner, err = repo.SchedulingAccountWithParent(ctx, child.ID)
		require.NoError(t, err)
	})
	require.NotNil(t, selected)
	require.NotNil(t, owner)
	require.Equal(t, child.ID, selected.ID)
	require.Equal(t, parent.ID, owner.ID)
	require.Len(t, selected.Groups, 1)
	require.Equal(t, childGroup.Name, selected.Groups[0].Name)
	require.Len(t, owner.Groups, 1)
	require.Equal(t, parentGroup.Name, owner.Groups[0].Name)
	require.Same(t, owner.Groups[0], owner.AccountGroups[0].Group)
	require.NotNil(t, owner.Proxy)
	require.Equal(t, proxy.ID, owner.Proxy.ID)
	require.True(t, owner.IsPrivacySet())

	budget(1, func(ctx context.Context) {
		old := &service.Account{ID: parent.ID, Credentials: map[string]any{"_token_version": 1}}
		latest, stale := service.CheckTokenVersion(ctx, old, repo)
		require.True(t, stale)
		require.NotNil(t, latest)
		require.EqualValues(t, 2, latest.GetCredentialAsInt64("_token_version"))
	})

	// The sticky hit must perform only the fused recheck. Neither the cached
	// account nor the freshly selected account owns the turn's credentials.
	cfg := &config.Config{}
	cfg.Runtime.Role = config.RuntimeRoleGateway
	cache := shadowStickyCache{account: selected}
	snapshot := service.NewSchedulerSnapshotService(cache, nil, nil, nil, cfg)
	gateway := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, cache, cfg,
		snapshot, nil, nil, nil, nil, shadowSearchUpstream{}, nil, nil, nil, nil, nil, nil, nil, nil)
	budget(1, func(ctx context.Context) {
		selected, err = gateway.SelectAccount(ctx, &childGroup.ID, "shadow-sticky")
		require.NoError(t, err)
	})
	require.NotNil(t, selected)
	require.NotSame(t, cache.account, selected)
	require.Nil(t, cache.account.AdmittedCredentialParent())
	require.Nil(t, selected.AdmittedCredentialParent())
	budget(1, func(ctx context.Context) {
		token, kind, err := gateway.GetAccessToken(ctx, selected)
		require.NoError(t, err)
		require.Equal(t, "oauth", kind)
		require.Equal(t, "synthetic", token)
	})

	// Alpha Search exercises identity staging, token resolution, authentication
	// and ChatGPT headers on the same input, with an entirely offline transport.
	search := func(ctx context.Context, a *service.Account) error {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/alpha/search", nil)
		_, err := gateway.ForwardAlphaSearch(ctx, c, a, []byte(`{"model":"gpt-5.3-codex-spark"}`))
		return err
	}
	selected.PrepareSharedSnapshot()
	before := *selected
	var attempts errgroup.Group
	for range 4 {
		attempts.Go(func() error { return search(ctx, selected) })
	}
	require.NoError(t, attempts.Wait())
	require.Equal(t, before, *selected)
	require.Nil(t, selected.AdmittedCredentialParent())

	// AdmitOpenAITurn must attach the freshly hydrated shadow parent to the
	// turn's private Account snapshot without mutating the scheduler's pointer,
	// so all four forwarding consumers reuse it with 0 extra SQL queries.
	var admitted *service.Account
	budget(1, func(ctx context.Context) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/alpha/search", nil)
		admitted, err = gateway.AdmitOpenAITurn(ctx, c, selected, "gpt-5.3-codex-spark")
		require.NoError(t, err)
	})
	require.NotSame(t, selected, admitted)
	require.Nil(t, selected.AdmittedCredentialParent())
	require.NotNil(t, admitted.AdmittedCredentialParent())
	require.Equal(t, parent.ID, admitted.AdmittedCredentialParent().ID)
	// All four forwarding consumers reuse the admitted shadow parent with 0 extra
	// SQL queries; the single query during search is the mandatory pre-send egress fence.
	budget(1, func(ctx context.Context) {
		require.NoError(t, search(ctx, admitted))
	})

	budget(1, func(ctx context.Context) {
		scoped := service.WithObserverScope(ctx, []int64{childGroup.ID})
		visible, hidden, err := repo.SchedulingAccountWithParent(scoped, child.ID)
		require.NoError(t, err)
		require.NotNil(t, visible)
		require.Equal(t, child.ID, visible.ID)
		require.Nil(t, hidden)
	})

	// A parent revoked during a slot wait must be observed before sending.
	_, err = integrationDB.ExecContext(ctx, "UPDATE accounts SET deleted_at=now() WHERE id=$1", parent.ID)
	require.NoError(t, err)
	budget(1, func(ctx context.Context) {
		require.ErrorIs(t, search(ctx, selected), service.ErrAccountNotFound)
	})
}
