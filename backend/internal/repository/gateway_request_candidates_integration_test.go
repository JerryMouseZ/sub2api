//go:build integration

package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func (s *AccountRepoSuite) TestGatewayRequestCandidatesRequireLiveExplicitAnthropicGroup() {
	group, err := s.client.Group.Create().SetName("gateway-candidates").SetPlatform(service.PlatformAnthropic).Save(s.ctx)
	s.Require().NoError(err)
	a := &service.Account{Name: "gateway-candidate", Platform: service.PlatformGateway, Type: service.AccountTypeGateway,
		Status: service.StatusActive, Concurrency: 2,
		Credentials: map[string]any{"upstream_kind": "new_api", "base_url": "https://gateway.example", "api_key": "synthetic-only"}}
	s.Require().NoError(s.repo.CreateWithAccountGroups(s.ctx, a, []service.AccountGroup{{GroupID: group.ID}}))
	_, err = s.client.Account.UpdateOneID(a.ID).SetSchedulable(true).Save(s.ctx)
	s.Require().NoError(err)
	accounts, live, err := s.repo.ListGatewayRequestCandidates(s.ctx, group.ID, service.PlatformAnthropic)
	s.Require().NoError(err)
	s.Require().Len(accounts, 1)
	s.Equal(a.ID, accounts[0].ID)
	s.Equal(service.PlatformGateway, accounts[0].Platform)
	s.Equal([]int64{group.ID}, accounts[0].GroupIDs)
	s.False(accounts[0].IsSchedulable(), "SELECT returns a neutral account, never a globally eligible view")
	s.Equal(service.PlatformAnthropic, live.Platform)
	legacyBucket, err := s.repo.ListSchedulableByGroupIDAndPlatform(s.ctx, group.ID, service.PlatformAnthropic)
	s.Require().NoError(err)
	s.Empty(legacyBucket, "shared snapshot queries still exclude gateway")
	for _, target := range []string{service.PlatformOpenAI, service.PlatformGemini, service.PlatformAntigravity, service.PlatformGrok, service.PlatformKimi, service.PlatformComposite} {
		accounts, _, err = s.repo.ListGatewayRequestCandidates(s.ctx, group.ID, target)
		s.Require().NoError(err)
		s.Empty(accounts)
	}
	s.Require().NoError(s.repo.BindGroups(s.ctx, a.ID, nil))
	accounts, _, err = s.repo.ListGatewayRequestCandidates(s.ctx, group.ID, service.PlatformAnthropic)
	s.Require().NoError(err)
	s.Empty(accounts, "warm prior reads cannot retain removed membership")
	_, err = s.client.Group.UpdateOneID(group.ID).SetRequireOauthOnly(true).Save(s.ctx)
	s.Require().NoError(err)
	accounts, live, err = s.repo.ListGatewayRequestCandidates(s.ctx, group.ID, service.PlatformAnthropic)
	s.Require().NoError(err)
	s.Empty(accounts)
	s.True(live.RequireOAuthOnly)
}

// Server-Timing counts SQL calls but records transaction control as intervals only.
type candidateConnector struct {
	driver.Connector
	begins, commits atomic.Int32
}

func (c *candidateConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &candidateConn{conn.(*serverTimingConn), c}, nil
}

type candidateConn struct {
	*serverTimingConn
	counts *candidateConnector
}

func (c *candidateConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.counts.begins.Add(1)
	tx, err := c.serverTimingConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &candidateTx{tx, c.counts}, nil
}

type candidateTx struct {
	driver.Tx
	counts *candidateConnector
}

func (tx *candidateTx) Commit() error {
	tx.counts.commits.Add(1)
	return tx.Tx.Commit()
}

func TestGatewayRequestCandidatesQueryBudgetIntegration(t *testing.T) {
	ctx := t.Context()
	connector, err := pq.NewConnector(integrationDSN)
	require.NoError(t, err)
	counts := &candidateConnector{Connector: newServerTimingConnector(connector)}
	db := sql.OpenDB(counts)
	db.SetMaxOpenConns(1)
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() { _ = client.Close() })
	repo := newAccountRepositoryWithSQL(client, db, nil)
	repo.routeReads = make(chan struct{}, 1)

	read := func(t *testing.T, ctx context.Context, r *accountRepository, id int64, target string, queries int, wantErr error) ([]service.Account, *service.Group) {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		timer := servertiming.New(time.Now())
		begins, commits := counts.begins.Load(), counts.commits.Load()
		accounts, group, err := r.ListGatewayRequestCandidates(servertiming.WithCollector(ctx, timer), id, target)
		require.ErrorIs(t, err, wantErr)
		require.Contains(t, timer.HeaderValue(time.Now(), ""), fmt.Sprintf(`desc="queries=%d"`, queries))
		require.Equal(t, begins, counts.begins.Load(), "unexpected BEGIN")
		require.Equal(t, commits, counts.commits.Load(), "unexpected COMMIT")
		return accounts, group
	}

	const target = service.PlatformAnthropic
	createGroup := func(name string) int64 {
		t.Helper()
		g, err := client.Group.Create().SetName(name).SetPlatform(target).SetStatus(service.StatusActive).Save(ctx)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec("DELETE FROM groups WHERE id=$1", g.ID)
			require.NoError(t, err)
		})
		return g.ID
	}
	id := createGroup("gateway-candidate-budget")
	other := createGroup("gateway-candidate-other")
	for _, invalid := range []struct {
		id       int64
		platform string
	}{{0, target}, {id, service.PlatformComposite}} {
		accounts, live := read(t, ctx, repo, invalid.id, invalid.platform, 0, nil)
		require.Nil(t, accounts)
		require.Nil(t, live)
	}
	accounts, live := read(t, ctx, repo, 1<<62, target, 1, service.ErrGroupNotFound)
	require.Nil(t, accounts)
	require.Nil(t, live)
	accounts, live = read(t, ctx, repo, id, target, 1, nil)
	require.Empty(t, accounts)
	require.Equal(t, id, live.ID)

	var ids []int64
	for i, priority := range []int{2, 1, 1} {
		a, err := client.Account.Create().SetName(fmt.Sprintf("gateway-budget-%d", i)).
			SetPlatform(service.PlatformGateway).SetType(service.AccountTypeGateway).
			SetStatus(service.StatusActive).SetSchedulable(true).SetPriority(priority).
			SetCredentials(map[string]any{"upstream_kind": "new_api"}).Save(ctx)
		require.NoError(t, err)
		ids = append(ids, a.ID)
		t.Cleanup(func() {
			_, err := db.Exec("DELETE FROM account_groups WHERE account_id=$1", a.ID)
			require.NoError(t, err)
			_, err = db.Exec("DELETE FROM accounts WHERE id=$1", a.ID)
			require.NoError(t, err)
		})
		_, err = client.AccountGroup.Create().SetAccountID(a.ID).SetGroupID(id).SetPriority(1).Save(ctx)
		require.NoError(t, err)
		if i > 0 {
			_, err = client.AccountGroup.Create().SetAccountID(a.ID).SetGroupID(other).SetPriority(2).Save(ctx)
			require.NoError(t, err)
		}
	}
	_, err = db.ExecContext(ctx, "INSERT INTO ai_ops_controls(account_id,ai_paused) VALUES ($1,true)", ids[2])
	require.NoError(t, err)
	accounts, live = read(t, ctx, repo, id, target, 1, nil)
	require.Len(t, accounts, 3)
	require.False(t, accounts[0].PerformancePaused)
	require.True(t, accounts[1].PerformancePaused)
	require.Equal(t, []int64{ids[1], ids[2], ids[0]}, []int64{accounts[0].ID, accounts[1].ID, accounts[2].ID})
	for i := range accounts {
		require.Equal(t, "new_api", accounts[i].Credentials["upstream_kind"])
		require.NotEmpty(t, accounts[i].AccountGroups)
		require.Len(t, accounts[i].Groups, len(accounts[i].AccountGroups))
		require.Same(t, live, accounts[i].AccountGroups[0].Group)
		require.Same(t, live, accounts[i].Groups[0])
	}
	require.Len(t, accounts[0].Groups, 2)
	require.Len(t, accounts[1].Groups, 2)
	require.Equal(t, other, accounts[0].Groups[1].ID)
	require.Same(t, accounts[0].Groups[1], accounts[1].Groups[1])
	require.Same(t, accounts[0].Groups[1], accounts[1].AccountGroups[1].Group)
	require.Empty(t, repo.routeReads)

	accounts, _ = read(t, service.WithObserverScope(ctx, []int64{other}), repo, id, target, 1, nil)
	require.Len(t, accounts, 2)
	accounts, live = read(t, service.WithObserverScope(ctx, nil), repo, id, target, 1, nil)
	require.Empty(t, accounts)
	require.Equal(t, id, live.ID)

	accounts, live = read(t, ctx, repo, id, service.PlatformOpenAI, 1, nil)
	require.Nil(t, accounts)
	require.Equal(t, target, live.Platform)
	_, err = client.Group.UpdateOneID(id).SetRequireOauthOnly(true).Save(ctx)
	require.NoError(t, err)
	accounts, live = read(t, ctx, repo, id, target, 1, nil)
	require.Nil(t, accounts)
	require.True(t, live.RequireOAuthOnly)
	_, err = client.Group.UpdateOneID(id).SetRequireOauthOnly(false).SetStatus(service.StatusDisabled).Save(ctx)
	require.NoError(t, err)
	accounts, live = read(t, ctx, repo, id, target, 1, nil)
	require.Nil(t, accounts)
	require.False(t, live.IsActive())

	t.Run("outer transaction holds the only connection and permit", func(t *testing.T) {
		tx, err := client.Tx(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		release, err := repo.acquireRouteRead(ctx)
		require.NoError(t, err)
		defer release()
		_, err = tx.Group.UpdateOneID(id).SetStatus(service.StatusActive).SetPlatform(service.PlatformComposite).Save(ctx)
		require.NoError(t, err)
		accounts, live := read(t, dbent.NewTxContext(ctx, tx), repo, id, target, 1, nil)
		require.Len(t, accounts, 3)
		require.Equal(t, service.PlatformComposite, live.Platform)
		scoped := *repo
		scoped.sql = tx
		accounts, live = read(t, ctx, &scoped, id, target, 1, nil)
		require.Len(t, accounts, 3)
		require.Equal(t, service.PlatformComposite, live.Platform)
	})

	_, err = client.Group.UpdateOneID(id).SetStatus(service.StatusActive).SetDeletedAt(time.Now()).Save(ctx)
	require.NoError(t, err)
	accounts, live = read(t, ctx, repo, id, target, 1, nil)
	require.Nil(t, accounts)
	require.Equal(t, id, live.ID)
}
