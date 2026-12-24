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
	"sync/atomic"
	"testing"
	"time"

	"entgo.io/ent"
	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

type gatewayChatOfflineUpstream struct{ calls atomic.Int32 }

func (u *gatewayChatOfflineUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	u.calls.Add(1)
	if req.URL.Path != "/v1/responses" {
		return nil, fmt.Errorf("unexpected upstream path %q", req.URL.Path)
	}
	const frames = "data: " + `{"type":"response.output_text.delta","delta":"ok"}` + "\n\n" +
		"data: " + `{"type":"response.completed","response":{"id":"resp_synthetic","status":"completed","output":[],"usage":{"input_tokens":4,"output_tokens":1}}}` + "\n\n"
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(frames))}, nil
}

func (u *gatewayChatOfflineUpstream) DoWithTLS(req *http.Request, proxy string, id int64, concurrency int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return u.Do(req, proxy, id, concurrency)
}

func TestGatewayChatAdmissionQueryBudgetIntegration(t *testing.T) {
	t.Run("outer transaction", func(t *testing.T) { testGatewayChatAdmission(t, false) })
	t.Run("live authorization policy", func(t *testing.T) { testGatewayChatAdmission(t, true) })
	t.Run("repeatable read observes a committed pause", testRepeatableReadGatewayChatAdmission)
}

func testRepeatableReadGatewayChatAdmission(t *testing.T) {
	ctx := t.Context()
	connector, err := pq.NewConnector(integrationDSN)
	require.NoError(t, err)
	db := sql.OpenDB(newServerTimingConnector(connector))
	db.SetMaxOpenConns(4)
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
		_, _ = db.Exec("DELETE FROM ai_ops_controls WHERE account_id=$1", a.ID)
		_, _ = db.Exec("DELETE FROM account_groups WHERE account_id=$1", a.ID)
		_, _ = db.Exec("DELETE FROM accounts WHERE id=$1", a.ID)
		_, _ = db.Exec("DELETE FROM groups WHERE id=$1", g.ID)
	})
	tx, err := client.Tx(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	_, err = tx.ExecContext(ctx, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
	require.NoError(t, err)
	txCtx := dbent.NewTxContext(ctx, tx)
	selected, group, err := repo.GatewayRequestAccount(txCtx, a.ID, g.ID)
	require.NoError(t, err)
	txCtx = context.WithValue(txCtx, ctxkey.Group, group)
	txCtx = service.WithGatewayOpenAISelection(txCtx, "gpt-5.4", "gpt-5.4")

	transport := &gatewayChatOfflineUpstream{}
	svc := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, &config.Config{}, nil, nil, nil, nil, nil, transport, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(svc.StopOpenAICodexTicketHarvester)
	reads := 0
	tx.Client().Account.Intercept(ent.InterceptFunc(func(next ent.Querier) ent.Querier {
		return ent.QuerierFunc(func(queryCtx context.Context, query ent.Query) (ent.Value, error) {
			value, queryErr := next.Query(queryCtx, query)
			reads++
			if reads == 1 && queryErr == nil {
				_, pauseErr := db.ExecContext(ctx, "INSERT INTO ai_ops_controls(account_id,ai_paused) VALUES ($1,true)", a.ID)
				require.NoError(t, pauseErr)
			}
			return value, queryErr
		})
	}))

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Set("api_key", &service.APIKey{GroupID: &g.ID})
	c.Request = httptest.NewRequestWithContext(txCtx, http.MethodPost, "/v1/chat/completions", nil)
	body := []byte("{\"model\":\"gpt-5.4\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}],\"stream\":true}")
	_, err = svc.ForwardAsChatCompletions(txCtx, c, selected, body, "", "")
	var denied *service.OpenAITurnAdmissionError
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "account_ineligible", denied.Reason)
	require.Equal(t, 1, reads, "the independent pause query rejects before a second snapshot read")
	require.Zero(t, transport.calls.Load())
}

func testGatewayChatAdmission(t *testing.T, withAuth bool) {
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
	if withAuth {
		// Use the application's auth repository on the same pool. Independent
		// credential and egress checks must see committed changes.
		require.NoError(t, tx.Commit())
		t.Cleanup(func() {
			_, _ = db.Exec("DELETE FROM account_groups WHERE account_id=$1", a.ID)
			_, _ = db.Exec("DELETE FROM accounts WHERE id=$1", a.ID)
			_, _ = db.Exec("DELETE FROM groups WHERE id=$1", g.ID)
		})
		authRepo := NewOpenAIOAuthReauthRepository(db)
		require.True(t, repo.GatewayAdmissionChecksAuthPolicy(authRepo))
		require.False(t, repo.GatewayAdmissionChecksAuthPolicy(NewOpenAIOAuthReauthRepository(integrationDB)))
		auth := service.NewOpenAIOAuthReauthService(authRepo, nil, nil, nil, nil, false, nil, nil)
		options = append(options, service.WithOpenAIAuthConnections(auth))
	} else {
		ctx = dbent.NewTxContext(ctx, tx)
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
	run := func() (*service.OpenAIForwardResult, error, string) {
		timer := servertiming.New(time.Now())
		requestCtx := servertiming.WithCollector(ctx, timer)
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Set("api_key", &service.APIKey{GroupID: &g.ID})
		c.Request = httptest.NewRequestWithContext(requestCtx, http.MethodPost, "/v1/chat/completions", nil)
		result, err := svc.ForwardAsChatCompletions(requestCtx, c, selected, body, "", "")
		return result, err, timer.HeaderValue(time.Now(), "")
	}
	result, err, timing := run()
	require.NoError(t, err, timing)
	require.NotNil(t, result)
	require.Equal(t, 1, result.Usage.OutputTokens)
	require.EqualValues(t, 1, transport.calls.Load())
	if withAuth {
		// Two admissions, credential retrieval and the final network fence.
		require.Contains(t, timing, `desc="queries=4"`)
		_, err = db.ExecContext(ctx, "INSERT INTO openai_auth_connection_policies(account_id,enabled) VALUES ($1,true)", a.ID)
		require.NoError(t, err)
		_, err, timing = run()
		require.True(t, service.IsOpenAITurnAdmissionError(err))
		require.Contains(t, timing, `desc="queries=1"`)
		require.EqualValues(t, 1, transport.calls.Load())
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
	_, err, _ = run()
	var denied *service.OpenAITurnAdmissionError
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "account_ineligible", denied.Reason)
	require.Equal(t, 2, reads)
	require.EqualValues(t, 1, transport.calls.Load())

	_, err = tx.ExecContext(ctx, "DELETE FROM ai_ops_controls WHERE account_id=$1", a.ID)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "DELETE FROM account_groups WHERE account_id=$1 AND group_id=$2", a.ID, g.ID)
	require.NoError(t, err)
	_, err, _ = run()
	require.Error(t, err)
	require.EqualValues(t, 1, transport.calls.Load())
}
