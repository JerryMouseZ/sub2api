//go:build integration

package repository

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"entgo.io/ent"
	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestOpenAIAuthConnectionSQLBudgetIntegration(t *testing.T) {
	testOpenAIAuthConnectionSQLBudget(t, integrationDSN)
}

func TestOpenAIAuthConnectionFixedSnapshotEgressIntegration(t *testing.T) {
	for _, isolation := range []sql.IsolationLevel{sql.LevelRepeatableRead, sql.LevelSerializable} {
		t.Run(isolation.String(), func(t *testing.T) {
			testOpenAIAuthConnectionSQLBudget(t, integrationDSN, isolation)
		})
	}
}

func TestOpenAIAuthConnectionEgressHonorsExpirationSetting(t *testing.T) {
	ctx := t.Context()
	a, err := integrationEntClient.Account.Create().SetName("synthetic egress expiration").
		SetPlatform(service.PlatformOpenAI).SetType(service.AccountTypeAPIKey).
		SetStatus(service.StatusActive).SetSchedulable(true).SetExpiresAt(time.Now().Add(-time.Hour)).
		SetAutoPauseOnExpired(false).SetCredentials(map[string]any{"api_key": "synthetic"}).Save(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = integrationDB.Exec("DELETE FROM accounts WHERE id=$1", a.ID) })
	auth := &openAIOAuthReauthRepository{db: integrationDB}
	id := uuid.NewString()
	require.NoError(t, auth.CreateAuthConnection(ctx, &service.OpenAIAuthConnection{
		ID: id, AccountID: a.ID, Kind: "api_key", Label: "synthetic", Status: "active",
		Scopes: []string{}, Capabilities: []string{"responses"}, CredentialsCiphertext: "synthetic",
	}))
	for _, managed := range []bool{false, true} {
		if managed {
			_, err = integrationDB.ExecContext(ctx, "INSERT INTO openai_auth_connection_policies(account_id,enabled) VALUES($1,true)", a.ID)
			require.NoError(t, err)
		}
		for _, autoPause := range []bool{false, true} {
			_, err = integrationEntClient.Account.UpdateOneID(a.ID).SetAutoPauseOnExpired(autoPause).Save(ctx)
			require.NoError(t, err)
			connectionID, revision := "", int64(0)
			if managed {
				connectionID, revision = id, 1
			}
			err = checkAuthConnectionEgress(ctx, integrationDB, a.ID, connectionID, revision)
			if autoPause {
				var denied *service.OpenAITurnAdmissionError
				require.ErrorAs(t, err, &denied)
				require.Equal(t, "account_ineligible", denied.Reason)
			} else {
				require.NoError(t, err)
			}
		}
	}
}

func TestGatewayChatAdmissionQueryBudgetIntegration(t *testing.T) {
	t.Run("outer transaction", func(t *testing.T) { testGatewayChatAdmission(t, false, true) })
	t.Run("outer transaction with auth", func(t *testing.T) { testGatewayChatAdmission(t, true, true) })
	t.Run("live authorization policy", func(t *testing.T) { testGatewayChatAdmission(t, true, false) })
}

func testGatewayChatAdmission(t *testing.T, withAuth, outerTx bool) {
	ctx := t.Context()
	connector, err := pq.NewConnector(integrationDSN)
	require.NoError(t, err)
	db := sql.OpenDB(newServerTimingConnector(connector))
	// The outer transaction owns the only connection. A separate pool read
	// for the AI pause would block until its deadline.
	db.SetMaxOpenConns(1)
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() { _ = client.Close() })
	tx, err := client.Tx(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	g, err := tx.Group.Create().SetName("chat-admission-budget").SetPlatform(service.PlatformOpenAI).SetStatus(service.StatusActive).Save(ctx)
	require.NoError(t, err)
	a, err := tx.Account.Create().SetName("synthetic relay").SetPlatform(service.PlatformGateway).
		SetType(service.AccountTypeGateway).SetStatus(service.StatusActive).SetSchedulable(true).
		SetCredentials(map[string]any{"upstream_kind": "sub2api", "base_url": "https://gateway.invalid", "api_key": "synthetic-only"}).Save(ctx)
	require.NoError(t, err)
	_, err = tx.AccountGroup.Create().SetAccountID(a.ID).SetGroupID(g.ID).Save(ctx)
	require.NoError(t, err)
	var options []service.OpenAIGatewayOption
	repo := newAccountRepositoryWithSQL(client, db, nil)
	if !outerTx {
		// Use the application's auth repository on the same pool. Independent
		// credential and egress checks must see committed changes.
		require.NoError(t, tx.Commit())
		t.Cleanup(func() {
			_, _ = db.Exec("DELETE FROM account_groups WHERE account_id=$1", a.ID)
			_, _ = db.Exec("DELETE FROM accounts WHERE id=$1", a.ID)
			_, _ = db.Exec("DELETE FROM groups WHERE id=$1", g.ID)
		})
	} else {
		ctx = dbent.NewTxContext(ctx, tx)
		snapshot, err := repo.GetOpenAITurnAdmissionSnapshot(ctx, a.ID, g.ID)
		require.NoError(t, err)
		require.True(t, snapshot.AuthPolicyProjected)
		require.False(t, snapshot.AuthPolicyAttested)
	}
	if withAuth {
		authRepo := NewOpenAIOAuthReauthRepository(db)
		require.True(t, repo.GatewayAdmissionChecksAuthPolicy(authRepo))
		require.False(t, repo.GatewayAdmissionChecksAuthPolicy(NewOpenAIOAuthReauthRepository(integrationDB)))
		auth := service.NewOpenAIOAuthReauthService(authRepo, nil, nil, nil, nil, false, nil, nil)
		options = append(options, service.WithOpenAIAuthConnections(auth))
	}
	selected, group, err := repo.GatewayRequestAccount(ctx, a.ID, g.ID)
	require.NoError(t, err)
	ctx = context.WithValue(ctx, ctxkey.Group, group)
	ctx = service.WithGatewayOpenAISelection(ctx, "gpt-5.4", "gpt-5.4")
	transport := &gatewayChatOfflineUpstream{}
	cfg := &config.Config{}
	svc := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, cfg, nil, nil, nil, nil, nil, transport, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, options...)
	t.Cleanup(svc.StopOpenAICodexTicketHarvester)
	body := []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}],"stream":true}`)
	run := func(ctx context.Context) (*service.OpenAIForwardResult, error, string) {
		timer := servertiming.New(time.Now())
		requestCtx := servertiming.WithCollector(ctx, timer)
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Set("api_key", &service.APIKey{GroupID: &g.ID})
		c.Request = httptest.NewRequestWithContext(requestCtx, http.MethodPost, "/v1/chat/completions", nil)
		result, err := svc.ForwardAsChatCompletions(requestCtx, c, selected, body, "", "")
		return result, err, timer.HeaderValue(time.Now(), "")
	}
	result, err, timing := run(ctx)
	require.NoError(t, err, timing)
	require.NotNil(t, result)
	require.Equal(t, 1, result.Usage.OutputTokens)
	require.EqualValues(t, 1, transport.calls.Load())
	if withAuth {
		// Both admissions precede proxy selection and the physical send fence.
		require.Contains(t, timing, `desc="queries=3"`)
		if outerTx {
			return
		}
		transport.calls.Store(0)
		late := atAuthEgress(ctx, client, 2, func() {
			_, err := integrationDB.ExecContext(ctx, "INSERT INTO openai_auth_connection_policies(account_id,enabled) VALUES ($1,true)", a.ID)
			require.NoError(t, err)
		})
		_, err, timing = run(late)
		require.Equal(t, "OPENAI_CONNECTION_SELECTION_CHANGED", infraerrors.Reason(err))
		require.Contains(t, timing, `desc="queries=3"`)
		require.Zero(t, transport.calls.Load())
		_, err = db.ExecContext(ctx, "DELETE FROM openai_auth_connection_policies WHERE account_id=$1", a.ID)
		require.NoError(t, err)

		afterFirstAdmission(t, client, func() {
			_, err := db.ExecContext(ctx, "INSERT INTO openai_auth_connection_policies(account_id,enabled) VALUES ($1,true)", a.ID)
			require.NoError(t, err)
		})
		_, err, timing = run(ctx)
		require.True(t, service.IsOpenAITurnAdmissionError(err))
		require.Contains(t, timing, `desc="queries=2"`)
		require.Zero(t, transport.calls.Load())

		_, err, timing = run(ctx)
		require.True(t, service.IsOpenAITurnAdmissionError(err))
		require.Contains(t, timing, `desc="queries=1"`)
		require.Zero(t, transport.calls.Load())
		return
	}
	// Both admission checks read the primary even with a complete scheduler view.
	require.Contains(t, timing, `desc="queries=2"`)

	// Pause after the initial admission has read an active account. The
	// final send check must see this change even on the same request.
	reads := 0
	tx.Client().Account.Intercept(ent.InterceptFunc(func(next ent.Querier) ent.Querier {
		return ent.QuerierFunc(func(queryCtx context.Context, query ent.Query) (ent.Value, error) {
			v, queryErr := next.Query(queryCtx, query)
			reads++
			if reads == 1 && queryErr == nil {
				_, pauseErr := tx.ExecContext(ctx, "INSERT INTO ai_ops_controls(account_id,ai_paused) VALUES ($1,true)", a.ID)
				require.NoError(t, pauseErr)
			}
			return v, queryErr
		})
	}))
	_, err, _ = run(ctx)
	var denied *service.OpenAITurnAdmissionError
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "account_ineligible", denied.Reason)
	require.Equal(t, 2, reads)
	require.EqualValues(t, 1, transport.calls.Load())

	_, err = tx.ExecContext(ctx, "DELETE FROM ai_ops_controls WHERE account_id=$1", a.ID)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "DELETE FROM account_groups WHERE account_id=$1 AND group_id=$2", a.ID, g.ID)
	require.NoError(t, err)
	_, err, _ = run(ctx)
	require.Error(t, err)
	require.EqualValues(t, 1, transport.calls.Load())
}

func TestOpenAIAuthConnectionAdmissionTransactionIntegration(t *testing.T) {
	ctx := t.Context()
	tx, err := integrationEntClient.Tx(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	a, err := tx.Account.Create().SetName("synthetic transaction").
		SetPlatform(service.PlatformOpenAI).SetType(service.AccountTypeOAuth).
		SetStatus(service.StatusActive).SetSchedulable(true).SetCredentials(map[string]any{}).Save(ctx)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "INSERT INTO openai_auth_connection_policies(account_id,enabled) VALUES ($1,true)", a.ID)
	require.NoError(t, err)
	for _, status := range []string{"pending", "disabled", "unlinked", "active"} {
		_, err = tx.ExecContext(ctx, `INSERT INTO openai_auth_connections
			(id,account_id,kind,label,status,preferred,credentials_ciphertext,refresh_candidate_ciphertext)
			VALUES (gen_random_uuid(),$1,'codex','synthetic',$2,$3,'fixture','candidate')`, a.ID, status, status == "disabled")
		require.NoError(t, err)
	}
	check := func(ctx context.Context, repo *accountRepository) {
		t.Helper()
		snapshot, err := repo.GetOpenAITurnAdmissionSnapshot(ctx, a.ID, 0)
		require.NoError(t, err)
		require.True(t, snapshot.AuthPolicyManaged)
		require.True(t, snapshot.AuthPolicyProjected)
		require.False(t, snapshot.AuthPolicyAttested)
		require.Len(t, snapshot.AuthConnections, 4)
		for _, c := range snapshot.AuthConnections {
			require.Equal(t, c.Status == "disabled", c.Preferred)
			if c.Status == "active" {
				require.Equal(t, "fixture", c.CredentialsCiphertext)
				require.Equal(t, "candidate", c.RefreshCandidateCiphertext)
			} else {
				require.Empty(t, c.CredentialsCiphertext)
				require.Empty(t, c.RefreshCandidateCiphertext)
			}
		}
	}
	check(dbent.NewTxContext(ctx, tx), newAccountRepositoryWithSQL(integrationEntClient, integrationDB, nil))
	check(ctx, newAccountRepositoryWithSQL(tx.Client(), tx, nil))
}

// Change pause state on a different connection after the outer transaction
// has already taken its snapshot. Only a committed read can see that edit
// under REPEATABLE READ or SERIALIZABLE.
func TestGatewayChatCommittedPause(t *testing.T) {
	const (
		afterRead     = "after admission"
		atSend        = "before send"
		inTransaction = "local"
	)
	for _, tc := range []struct {
		name                      string
		isolation                 sql.IsolationLevel
		pauseAt                   string
		auth, monitor, singleConn bool
	}{
		{name: "read committed", isolation: sql.LevelReadCommitted, auth: true, pauseAt: afterRead},
		{name: "repeatable read", isolation: sql.LevelRepeatableRead, pauseAt: afterRead},
		{name: "repeatable read with auth", isolation: sql.LevelRepeatableRead, auth: true, pauseAt: afterRead},
		{name: "serializable monitor", isolation: sql.LevelSerializable, auth: true, monitor: true, pauseAt: afterRead},
		{name: "late pause with auth", isolation: sql.LevelRepeatableRead, auth: true, pauseAt: atSend},
		{name: "late pause without auth", isolation: sql.LevelRepeatableRead, monitor: true, pauseAt: atSend},
		{name: "uncommitted local pause", isolation: sql.LevelRepeatableRead, pauseAt: inTransaction},
		{name: "unpaused", isolation: sql.LevelRepeatableRead, auth: true},
		{name: "no independent connection", isolation: sql.LevelRepeatableRead, singleConn: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			connector, err := pq.NewConnector(integrationDSN)
			require.NoError(t, err)
			db := sql.OpenDB(newServerTimingConnector(connector))
			db.SetMaxOpenConns(4)
			if tc.singleConn {
				db.SetMaxOpenConns(1)
			}
			client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
			t.Cleanup(func() { _ = client.Close() })
			repo := newAccountRepositoryWithSQL(client, db, nil)
			g, err := client.Group.Create().SetName("chat-admission-repeatable-read").SetPlatform(service.PlatformOpenAI).SetStatus(service.StatusActive).Save(ctx)
			require.NoError(t, err)
			a, err := client.Account.Create().SetName("synthetic repeatable-read relay").SetPlatform(service.PlatformGateway).
				SetType(service.AccountTypeGateway).SetStatus(service.StatusActive).SetSchedulable(true).
				SetCredentials(map[string]any{"upstream_kind": "sub2api", "base_url": "https://gateway.invalid", "api_key": "synthetic-only"}).Save(ctx)
			require.NoError(t, err)
			_, err = client.AccountGroup.Create().SetAccountID(a.ID).SetGroupID(g.ID).Save(ctx)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, _ = db.Exec("DELETE FROM account_performance_monitors WHERE account_id=$1", a.ID)
				_, _ = db.Exec("DELETE FROM ai_ops_controls WHERE account_id=$1", a.ID)
				_, _ = db.Exec("DELETE FROM account_groups WHERE account_id=$1", a.ID)
				_, _ = db.Exec("DELETE FROM accounts WHERE id=$1", a.ID)
				_, _ = db.Exec("DELETE FROM groups WHERE id=$1", g.ID)
			})
			tx, err := client.BeginTx(ctx, &sql.TxOptions{Isolation: tc.isolation, ReadOnly: tc.pauseAt != inTransaction})
			require.NoError(t, err)
			t.Cleanup(func() { _ = tx.Rollback() })
			txCtx := dbent.NewTxContext(ctx, tx)
			selected, group, err := repo.GatewayRequestAccount(txCtx, a.ID, g.ID)
			require.NoError(t, err)
			txCtx = context.WithValue(txCtx, ctxkey.Group, group)
			txCtx = service.WithGatewayOpenAISelection(txCtx, "gpt-5.4", "gpt-5.4")

			transport := &gatewayChatOfflineUpstream{}
			var auth *service.OpenAIOAuthReauthService
			if tc.auth {
				auth = service.NewOpenAIOAuthReauthService(NewOpenAIOAuthReauthRepository(db), nil, nil, nil, nil, false, nil, nil)
			}
			svc := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, &config.Config{}, nil, nil, nil, nil, nil, transport, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, service.WithOpenAIAuthConnections(auth))
			t.Cleanup(svc.StopOpenAICodexTicketHarvester)
			paused := false
			pause := func() {
				query := "INSERT INTO ai_ops_controls(account_id,ai_paused) VALUES ($1,true)"
				if tc.monitor {
					query = "INSERT INTO account_performance_monitors(account_id,paused) VALUES ($1,true)"
				}
				var pauseErr error
				if tc.pauseAt == inTransaction {
					_, pauseErr = tx.ExecContext(ctx, query, a.ID)
				} else {
					_, pauseErr = db.ExecContext(ctx, query, a.ID)
				}
				require.NoError(t, pauseErr)
				paused = true
			}
			hook := &authEgressContext{Context: txCtx, edit: pause}
			if tc.pauseAt == atSend {
				txCtx = hook
			}
			var admissionReads atomic.Int32
			tx.Client().Account.Intercept(ent.InterceptFunc(func(next ent.Querier) ent.Querier {
				return ent.QuerierFunc(func(ctx context.Context, q ent.Query) (ent.Value, error) {
					v, err := next.Query(ctx, q)
					if err == nil {
						switch admissionReads.Add(1) {
						case 1:
							if tc.pauseAt == afterRead || tc.pauseAt == inTransaction {
								pause()
							}
						case 2:
							hook.armed.Store(true)
						}
					}
					return v, err
				})
			}))

			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Set("api_key", &service.APIKey{GroupID: &g.ID})
			c.Request = httptest.NewRequestWithContext(txCtx, http.MethodPost, "/v1/chat/completions", nil)
			body := []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}],"stream":true}`)
			_, err = svc.ForwardAsChatCompletions(txCtx, c, selected, body, "", "")
			require.Equal(t, tc.pauseAt != "", paused)
			if tc.pauseAt == afterRead && tc.isolation != sql.LevelReadCommitted {
				require.EqualValues(t, 1, admissionReads.Load(), "the independent check must reject before another admission")
			}
			if !paused && !tc.singleConn {
				require.NoError(t, err)
				require.EqualValues(t, 1, transport.calls.Load())
				return
			}
			require.Zero(t, transport.calls.Load())
			var denied *service.OpenAITurnAdmissionError
			require.ErrorAs(t, err, &denied)
			if tc.singleConn {
				require.Equal(t, "latest_state_unavailable", denied.Reason)
				require.Zero(t, db.Stats().WaitCount)
			} else {
				require.Equal(t, "account_ineligible", denied.Reason)
			}
		})
	}
}

func TestGatewayChatFixedSnapshotAuthorizationEgress(t *testing.T) {
	for _, isolation := range []sql.IsolationLevel{sql.LevelRepeatableRead, sql.LevelSerializable} {
		for _, tc := range []struct {
			name                  string
			auth, local, activate bool
		}{
			{name: "relay remains unmanaged"},
			{name: "relay committed activation", activate: true},
			{name: "relay transaction activation", local: true, activate: true},
			{name: "auth relay remains unmanaged", auth: true},
			{name: "auth relay committed activation", auth: true, activate: true},
			{name: "auth relay transaction activation", auth: true, local: true, activate: true},
		} {
			t.Run(isolation.String()+"/"+tc.name, func(t *testing.T) {
				ctx := t.Context()
				connector, err := pq.NewConnector(integrationDSN)
				require.NoError(t, err)
				db := sql.OpenDB(connector)
				db.SetMaxOpenConns(4)
				client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
				t.Cleanup(func() { _ = client.Close() })
				repo := newAccountRepositoryWithSQL(client, db, nil)
				group, err := client.Group.Create().SetName("fixed snapshot relay authorization").
					SetPlatform(service.PlatformOpenAI).SetStatus(service.StatusActive).Save(ctx)
				require.NoError(t, err)
				account, err := client.Account.Create().SetName("synthetic fixed snapshot relay").
					SetPlatform(service.PlatformGateway).SetType(service.AccountTypeGateway).
					SetStatus(service.StatusActive).SetSchedulable(true).
					SetCredentials(map[string]any{"upstream_kind": "sub2api", "base_url": "https://gateway.invalid", "api_key": "synthetic-only"}).Save(ctx)
				require.NoError(t, err)
				_, err = client.AccountGroup.Create().SetAccountID(account.ID).SetGroupID(group.ID).Save(ctx)
				require.NoError(t, err)
				t.Cleanup(func() {
					_, _ = db.Exec("DELETE FROM account_groups WHERE account_id=$1", account.ID)
					_, _ = db.Exec("DELETE FROM accounts WHERE id=$1", account.ID)
					_, _ = db.Exec("DELETE FROM groups WHERE id=$1", group.ID)
				})
				tx, err := client.BeginTx(ctx, &sql.TxOptions{Isolation: isolation, ReadOnly: !tc.local})
				require.NoError(t, err)
				t.Cleanup(func() { _ = tx.Rollback() })
				txCtx := dbent.NewTxContext(ctx, tx)
				selected, policy, err := repo.GatewayRequestAccount(txCtx, account.ID, group.ID)
				require.NoError(t, err)
				txCtx = service.WithGatewayOpenAISelection(context.WithValue(txCtx, ctxkey.Group, policy), "gpt-5.4", "gpt-5.4")
				activated := false
				if tc.activate {
					txCtx = atAuthEgress(txCtx, tx.Client(), 2, func() {
						const query = "INSERT INTO openai_auth_connection_policies(account_id,enabled) VALUES ($1,true)"
						if tc.local {
							_, err = tx.ExecContext(ctx, query, account.ID)
						} else {
							_, err = db.ExecContext(ctx, query, account.ID)
						}
						require.NoError(t, err)
						activated = true
					})
				}
				var auth *service.OpenAIOAuthReauthService
				if tc.auth {
					auth = service.NewOpenAIOAuthReauthService(NewOpenAIOAuthReauthRepository(db), nil, nil, nil, nil, false, nil, nil)
				}
				transport := &gatewayChatOfflineUpstream{}
				svc := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, &config.Config{}, nil, nil, nil, nil, nil, transport, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, service.WithOpenAIAuthConnections(auth))
				t.Cleanup(svc.StopOpenAICodexTicketHarvester)
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Set("api_key", &service.APIKey{GroupID: &group.ID})
				c.Request = httptest.NewRequestWithContext(txCtx, http.MethodPost, "/v1/chat/completions", nil)
				_, err = svc.ForwardAsChatCompletions(txCtx, c, selected, []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}],"stream":true}`), "", "")
				require.Equal(t, tc.activate, activated)
				if tc.activate {
					require.Error(t, err)
					require.Zero(t, transport.calls.Load())
					if !tc.local {
						require.Equal(t, "OPENAI_CONNECTION_SELECTION_CHANGED", infraerrors.Reason(err))
					}
					return
				}
				require.NoError(t, err)
				require.EqualValues(t, 1, transport.calls.Load())
			})
		}
	}
}
