//go:build integration || unit

package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"entgo.io/ent"
	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

type gatewayChatOfflineUpstream struct {
	calls     atomic.Int32
	wantToken string
	lastPath  string
	lastAuth  string
	lastErr   error
}

func (u *gatewayChatOfflineUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	u.calls.Add(1)
	u.lastPath, u.lastAuth = req.URL.Path, req.Header.Get("Authorization")
	if u.wantToken != "" && req.Header.Get("Authorization") != "Bearer "+u.wantToken {
		u.lastErr = fmt.Errorf("unexpected upstream credential")
		return nil, u.lastErr
	}
	if req.URL.Path != "/v1/responses" && req.URL.Path != "/backend-api/codex/responses" {
		u.lastErr = fmt.Errorf("unexpected upstream path %q", req.URL.Path)
		return nil, u.lastErr
	}
	const frames = "data: " + `{"type":"response.output_text.delta","delta":"ok"}` + "\n\n" +
		"data: " + `{"type":"response.completed","response":{"id":"resp_synthetic","status":"completed","output":[],"usage":{"input_tokens":4,"output_tokens":1}}}` + "\n\n"
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(frames))}, nil
}

func (u *gatewayChatOfflineUpstream) DoWithTLS(req *http.Request, proxy string, id int64, concurrency int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return u.Do(req, proxy, id, concurrency)
}

// requesttiming.StartAttempt reads attemptKey after priority and proxy
// selection, immediately before the auth fence. Arm only after admission so
// request preparation cannot accidentally trigger the edit early.
type authEgressContext struct {
	context.Context
	armed atomic.Bool
	edit  func()
}

func (c *authEgressContext) Value(key any) any {
	if typ := reflect.TypeOf(key); typ != nil && typ.PkgPath() == "github.com/Wei-Shaw/sub2api/internal/pkg/requesttiming" &&
		typ.Name() == "attemptKey" && c.armed.CompareAndSwap(true, false) {
		c.edit()
	}
	return c.Context.Value(key)
}

func atAuthEgress(ctx context.Context, client *dbent.Client, admissions int32, edit func()) context.Context {
	hook := &authEgressContext{Context: ctx, edit: edit}
	var reads atomic.Int32
	client.Account.Intercept(ent.InterceptFunc(func(next ent.Querier) ent.Querier {
		return ent.QuerierFunc(func(ctx context.Context, q ent.Query) (ent.Value, error) {
			v, err := next.Query(ctx, q)
			if err == nil && reads.Add(1) == admissions {
				hook.armed.Store(true)
			}
			return v, err
		})
	}))
	return hook
}

// The statement has finished reading its rows, but the service has not
// prepared credentials yet. Use an unmetered context for the concurrent edit.
func afterFirstAdmission(t *testing.T, client *dbent.Client, edit func()) {
	t.Helper()
	var once sync.Once
	client.Account.Intercept(ent.InterceptFunc(func(next ent.Querier) ent.Querier {
		return ent.QuerierFunc(func(ctx context.Context, q ent.Query) (ent.Value, error) {
			v, err := next.Query(ctx, q)
			if err == nil {
				once.Do(edit)
			}
			return v, err
		})
	}))
}

type authBudgetAccounts struct{ repo *accountRepository }

func (a authBudgetAccounts) GetAccount(ctx context.Context, id int64) (*service.Account, error) {
	return a.repo.GetByID(ctx, id)
}
func (authBudgetAccounts) GetProxy(context.Context, int64) (*service.Proxy, error) { return nil, nil }

func testOpenAIAuthConnectionSQLBudget(t *testing.T, integrationDSN string, fixedIsolation ...sql.IsolationLevel) {
	isolation := sql.LevelDefault
	if len(fixedIsolation) > 0 {
		isolation = fixedIsolation[0]
	}
	for _, tc := range []struct {
		name               string
		managed, responses bool
		edit               string
	}{
		{"F1 chat", false, false, ""},
		{"F1 responses", false, true, ""},
		{"F1 activate during chat", false, false, "activate"},
		{"F1 activate during responses", false, true, "activate"},
		{"F1 pause during chat", false, false, "pause"},
		{"F1 monitor pause during chat", false, false, "monitor"},
		{"F1 disable scheduling during chat", false, false, "unschedule"},
		{"F1 pause during responses", false, true, "pause"},
		{"F3 chat", true, false, ""},
		{"F3 session", true, false, "session"},
		{"F3 responses", true, true, ""},
		{"F3 pause during chat", true, false, "pause"},
		{"F3 monitor pause during chat", true, false, "monitor"},
		{"F3 deactivate during chat", true, false, "deactivate"},
		{"F3 pause during responses", true, true, "pause"},
		{"F3 rotate before responses egress", true, true, "rotate"},
		{"F3 rotate during chat", true, false, "rotate"},
		{"F3 disable policy during chat", true, false, "disable"},
		{"F3 delete during chat", true, false, "delete"},
		{"F3 cooldown during chat", true, false, "cooldown"},
	} {
		if isolation != sql.LevelDefault && (tc.responses || tc.edit == "session") {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			connector, err := pq.NewConnector(integrationDSN)
			require.NoError(t, err)
			db := sql.OpenDB(newServerTimingConnector(connector))
			client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
			t.Cleanup(func() { _ = client.Close() })
			repo := newAccountRepositoryWithSQL(client, db, nil)
			a, err := client.Account.Create().SetName("synthetic auth budget").
				SetPlatform(service.PlatformOpenAI).SetType(service.AccountTypeAPIKey).
				SetStatus(service.StatusActive).SetSchedulable(true).
				SetCredentials(map[string]any{"api_key": "synthetic-parent"}).
				SetExtra(map[string]any{"openai_responses_supported": true}).Save(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = db.Exec("DELETE FROM accounts WHERE id=$1", a.ID) })

			cfg := &config.Config{Totp: config.TotpConfig{EncryptionKey: strings.Repeat("42", 32)}}
			enc, err := NewAESEncryptor(cfg)
			require.NoError(t, err)
			authRepo := NewOpenAIOAuthReauthRepository(db)
			auth := service.NewOpenAIOAuthReauthService(authRepo, authBudgetAccounts{repo}, nil, nil, enc, true, nil, nil)
			transport := &gatewayChatOfflineUpstream{wantToken: "synthetic-parent"}
			encrypted := func(id, key string) string {
				raw, err := json.Marshal(map[string]string{
					"_account_id": strconv.FormatInt(a.ID, 10), "_connection_id": id,
					"_connection_kind": "api_key", "_connection_subject": "", "api_key": key,
				})
				require.NoError(t, err)
				ciphertext, err := enc.Encrypt(string(raw))
				require.NoError(t, err)
				return ciphertext
			}
			selectConnection := func(token string) string {
				t.Helper()
				id := uuid.NewString()
				r := authRepo.(service.OpenAIAuthConnectionRepository)
				require.NoError(t, r.CreateAuthConnection(ctx, &service.OpenAIAuthConnection{
					ID: id, AccountID: a.ID, Kind: "api_key", Label: "historical grant", Status: "active",
					Scopes: []string{"synthetic"}, Capabilities: []string{"responses", "chat_completions"},
					CredentialsCiphertext: encrypted(id, token),
				}))
				ok, err := r.SelectAuthConnection(ctx, a.ID, id, 1)
				require.NoError(t, err)
				require.True(t, ok)
				return id
			}
			var id string
			if tc.managed {
				transport.wantToken = "synthetic-connection"
				id = selectConnection(transport.wantToken)
				// Compare the complete projection, including non-serializable fields.
				_, err = db.ExecContext(ctx, "UPDATE openai_auth_connections SET lease_epoch=7,lease_owner='fixture',refresh_attempt_id='fixture' WHERE id=$1", id)
				require.NoError(t, err)
				direct, err := authRepo.(service.OpenAIAuthConnectionRuntimeReader).GetAuthConnection(ctx, a.ID, id)
				require.NoError(t, err)
				snapshot, err := repo.GetOpenAITurnAdmissionSnapshot(ctx, a.ID, 0)
				require.NoError(t, err)
				require.True(t, snapshot.AuthPolicyAttested && snapshot.AuthPolicyManaged)
				require.Len(t, snapshot.AuthConnections, 1)
				require.Equal(t, direct, snapshot.AuthConnections[0])
			}
			selected, err := repo.GetByID(ctx, a.ID)
			require.NoError(t, err)
			svc := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, cfg, nil, nil, nil, nil, nil, transport, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, service.WithOpenAIAuthConnections(auth))
			t.Cleanup(svc.StopOpenAICodexTicketHarvester)
			if tc.edit == "session" {
				testOpenAIAuthSessionBudget(t, db, svc, selected, transport, id, selectConnection)
				return
			}
			admissionClient := client
			if isolation != sql.LevelDefault {
				db.SetMaxOpenConns(4)
				tx, err := client.BeginTx(ctx, &sql.TxOptions{Isolation: isolation, ReadOnly: true})
				require.NoError(t, err)
				t.Cleanup(func() { _ = tx.Rollback() })
				ctx = dbent.NewTxContext(ctx, tx)
				admissionClient = tx.Client()
			}
			if tc.edit != "" {
				edit := func() {
					var res sql.Result
					var err error
					switch tc.edit {
					case "pause":
						res, err = db.ExecContext(ctx, "INSERT INTO ai_ops_controls(account_id,ai_paused) VALUES ($1,true)", a.ID)
					case "monitor":
						res, err = db.ExecContext(ctx, "INSERT INTO account_performance_monitors(account_id,paused) VALUES ($1,true)", a.ID)
					case "unschedule":
						res, err = db.ExecContext(ctx, "UPDATE accounts SET schedulable=false WHERE id=$1", a.ID)
					case "deactivate":
						res, err = db.ExecContext(ctx, "UPDATE accounts SET status='error' WHERE id=$1", a.ID)
					case "activate":
						res, err = db.ExecContext(ctx, "INSERT INTO openai_auth_connection_policies(account_id,enabled) VALUES ($1,true)", a.ID)
					case "rotate":
						res, err = db.ExecContext(ctx, "UPDATE openai_auth_connections SET revision=revision+1,credentials_ciphertext=$2 WHERE id=$1", id, encrypted(id, "synthetic-rotated"))
					case "disable":
						res, err = db.ExecContext(ctx, "UPDATE openai_auth_connection_policies SET enabled=false WHERE account_id=$1", a.ID)
					case "delete":
						res, err = db.ExecContext(ctx, "DELETE FROM openai_auth_connections WHERE id=$1", id)
					case "cooldown":
						res, err = db.ExecContext(ctx, "UPDATE openai_auth_connections SET cooldown_until=clock_timestamp()+interval '1 hour' WHERE id=$1", id)
					}
					require.NoError(t, err)
					n, err := res.RowsAffected()
					require.NoError(t, err)
					require.EqualValues(t, 1, n)
				}
				if isolation != sql.LevelDefault {
					ctx = atAuthEgress(ctx, admissionClient, 1, edit)
				} else if tc.responses && tc.edit != "pause" {
					ctx = atAuthEgress(ctx, client, 2, edit)
				} else {
					afterFirstAdmission(t, client, edit)
				}
			}
			timer := servertiming.New(time.Now())
			requestCtx := servertiming.WithCollector(ctx, timer)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			var result *service.OpenAIForwardResult
			if tc.responses {
				c.Request = httptest.NewRequestWithContext(requestCtx, http.MethodPost, "/v1/responses", nil)
				result, err = svc.Forward(requestCtx, c, selected, []byte(`{"model":"gpt-5.4","input":"hello","stream":true}`))
			} else {
				c.Request = httptest.NewRequestWithContext(requestCtx, http.MethodPost, "/v1/chat/completions", nil)
				result, err = svc.ForwardAsChatCompletions(requestCtx, c, selected, []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}],"stream":true}`), "", "")
			}
			timing := timer.HeaderValue(time.Now(), "")
			wantQueries := `desc="queries=2"`
			if isolation != sql.LevelDefault {
				wantQueries = `desc="queries=4"`
			} else if tc.responses {
				wantQueries = `desc="queries=3"`
			}
			switch tc.edit {
			case "pause", "monitor", "unschedule", "deactivate":
				var denied *service.OpenAITurnAdmissionError
				require.ErrorAs(t, err, &denied)
				require.Equal(t, "account_ineligible", denied.Reason)
				if isolation == sql.LevelDefault {
					wantQueries = `desc="queries=2"`
				}
				require.Contains(t, timing, wantQueries)
				require.Zero(t, transport.calls.Load())
				return
			}
			require.Contains(t, timing, wantQueries, "forward error: %v", err)
			if tc.edit != "" {
				require.Error(t, err)
				want := "OPENAI_CONNECTION_CHANGED"
				switch tc.edit {
				case "activate", "disable":
					want = "OPENAI_CONNECTION_SELECTION_CHANGED"
				case "delete":
					want = "OPENAI_CONNECTION_NOT_FOUND"
				}
				require.Equal(t, want, infraerrors.Reason(err))
				require.Zero(t, transport.calls.Load())
				return
			}
			require.NoError(t, err)
			require.NotNil(t, result)
			require.EqualValues(t, 1, transport.calls.Load())
			if tc.managed {
				require.Equal(t, id, result.AuthConnectionID)
			}
		})
	}
	if isolation != sql.LevelDefault {
		t.Run("shadow parent egress", func(t *testing.T) {
			testOpenAIShadowParentFixedSnapshotEgress(t, integrationDSN, isolation)
		})
	}
}

func testOpenAIShadowParentFixedSnapshotEgress(t *testing.T, dsn string, isolation sql.IsolationLevel) {
	t.Helper()
	for _, withAuth := range []bool{false, true} {
		for _, tc := range []struct {
			name  string
			allow bool
		}{
			{name: "unchanged", allow: true},
			{name: "disabled"},
			{name: "deleted"},
			{name: "expired"},
			{name: "credential cooldown"},
			{name: "managed policy"},
			{name: "manual scheduling pause", allow: true},
			{name: "global rate limit", allow: true},
			{name: "global overload", allow: true},
			{name: "expired without auto pause", allow: true},
		} {
			t.Run(fmt.Sprintf("auth=%t/%s", withAuth, tc.name), func(t *testing.T) {
				ctx := t.Context()
				connector, err := pq.NewConnector(dsn)
				require.NoError(t, err)
				db := sql.OpenDB(newServerTimingConnector(connector))
				db.SetMaxOpenConns(4)
				client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
				t.Cleanup(func() { _ = client.Close() })
				repo := newAccountRepositoryWithSQL(client, db, nil)
				parent, err := client.Account.Create().SetName("synthetic fixed snapshot parent").
					SetPlatform(service.PlatformOpenAI).SetType(service.AccountTypeOAuth).
					SetStatus(service.StatusActive).SetSchedulable(true).
					SetCredentials(map[string]any{"access_token": "synthetic-parent", "chatgpt_account_id": "synthetic-parent-owner"}).Save(ctx)
				require.NoError(t, err)
				child, err := client.Account.Create().SetName("synthetic fixed snapshot shadow").
					SetPlatform(service.PlatformOpenAI).SetType(service.AccountTypeOAuth).
					SetStatus(service.StatusActive).SetSchedulable(true).
					SetParentAccountID(parent.ID).SetQuotaDimension("spark").
					SetCredentials(map[string]any{}).Save(ctx)
				require.NoError(t, err)
				t.Cleanup(func() {
					_, _ = db.Exec("DELETE FROM accounts WHERE id=$1", child.ID)
					_, _ = db.Exec("DELETE FROM accounts WHERE id=$1", parent.ID)
				})
				authRepo := &openAIOAuthReauthRepository{db: db}
				connectionID := uuid.NewString()
				if tc.name == "managed policy" {
					require.NoError(t, authRepo.CreateAuthConnection(ctx, &service.OpenAIAuthConnection{
						ID: connectionID, AccountID: parent.ID, Kind: "codex", Label: "synthetic", Status: "active",
						Scopes: []string{}, Capabilities: []string{"responses", "chat_completions"}, CredentialsCiphertext: "synthetic-only",
					}))
				}
				selected, err := repo.SchedulingAccount(ctx, child.ID)
				require.NoError(t, err)
				tx, err := client.BeginTx(ctx, &sql.TxOptions{Isolation: isolation, ReadOnly: true})
				require.NoError(t, err)
				t.Cleanup(func() { _ = tx.Rollback() })
				txCtx := dbent.NewTxContext(ctx, tx)
				changed := false
				txCtx = atAuthEgress(txCtx, tx.Client(), 1, func() {
					var query string
					switch tc.name {
					case "disabled":
						query = "UPDATE accounts SET status='disabled' WHERE id=$1"
					case "deleted":
						query = "UPDATE accounts SET deleted_at=clock_timestamp() WHERE id=$1"
					case "expired":
						query = "UPDATE accounts SET expires_at=clock_timestamp()-interval '1 hour',auto_pause_on_expired=true WHERE id=$1"
					case "credential cooldown":
						query = "UPDATE accounts SET temp_unschedulable_until=clock_timestamp()+interval '1 hour' WHERE id=$1"
					case "managed policy":
						selected, err := authRepo.SelectAuthConnection(ctx, parent.ID, connectionID, 1)
						require.NoError(t, err)
						require.True(t, selected)
					case "manual scheduling pause":
						query = "UPDATE accounts SET schedulable=false WHERE id=$1"
					case "global rate limit":
						query = "UPDATE accounts SET rate_limit_reset_at=clock_timestamp()+interval '1 hour' WHERE id=$1"
					case "global overload":
						query = "UPDATE accounts SET overload_until=clock_timestamp()+interval '1 hour' WHERE id=$1"
					case "expired without auto pause":
						query = "UPDATE accounts SET expires_at=clock_timestamp()-interval '1 hour',auto_pause_on_expired=false WHERE id=$1"
					}
					if query != "" {
						result, err := db.ExecContext(ctx, query, parent.ID)
						require.NoError(t, err)
						count, err := result.RowsAffected()
						require.NoError(t, err)
						require.EqualValues(t, 1, count)
					}
					changed = true
				})
				var auth *service.OpenAIOAuthReauthService
				if withAuth {
					auth = service.NewOpenAIOAuthReauthService(authRepo, authBudgetAccounts{repo}, nil, nil, nil, false, nil, nil)
				}
				transport := &gatewayChatOfflineUpstream{wantToken: "synthetic-parent"}
				svc := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, &config.Config{}, nil, nil, nil, nil, nil, transport, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, service.WithOpenAIAuthConnections(auth))
				t.Cleanup(svc.StopOpenAICodexTicketHarvester)
				timer := servertiming.New(time.Now())
				requestCtx := servertiming.WithCollector(txCtx, timer)
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequestWithContext(requestCtx, http.MethodPost, "/v1/chat/completions", nil)
				result, err := svc.ForwardAsChatCompletions(requestCtx, c, selected, []byte(`{"model":"gpt-5.3-codex-spark","messages":[{"role":"user","content":"hello"}],"stream":true}`), "", "")
				timing := timer.HeaderValue(time.Now(), "")
				require.True(t, changed, "the parent edit runs after admission at the physical send boundary")
				require.Contains(t, timing, `desc="queries=4"`, "forward error: %v", err)
				if tc.allow {
					require.NoErrorf(t, err, "path=%s auth=%s inner=%v calls=%d", transport.lastPath, transport.lastAuth, transport.lastErr, transport.calls.Load())
					require.NotNil(t, result)
					require.EqualValues(t, 1, transport.calls.Load())
					return
				}
				require.Zero(t, transport.calls.Load())
				if tc.name == "managed policy" {
					require.Equal(t, "OPENAI_CONNECTION_SELECTION_CHANGED", infraerrors.Reason(err))
				} else {
					var denied *service.OpenAITurnAdmissionError
					require.ErrorAs(t, err, &denied)
					require.Equal(t, "account_ineligible", denied.Reason)
				}
			})
		}
	}
}

func testOpenAIAuthSessionBudget(t *testing.T, db *sql.DB, svc *service.OpenAIGatewayService, selected *service.Account, transport *gatewayChatOfflineUpstream, first string, selectConnection func(string) string) {
	t.Helper()
	const keyID int64 = 31
	var hash string
	run := func(apiKeyID int64, responses bool, wantID string, queries int) {
		t.Helper()
		timer := servertiming.New(time.Now())
		ctx := servertiming.WithCollector(t.Context(), timer)
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		path := "/v1/chat/completions"
		body := []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}],"stream":true}`)
		if responses {
			path = "/v1/responses"
			body = []byte(`{"model":"gpt-5.4","input":"hello","stream":true}`)
		}
		c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, path, nil)
		c.Request.Header.Set("session-id", "synthetic-session")
		c.Set("api_key", &service.APIKey{ID: apiKeyID})
		session := svc.GenerateSessionHash(c, body)
		require.NotEmpty(t, session)
		require.Equal(t, session, c.GetString("openai_auth_connection_session_hash"))
		if hash == "" {
			hash = session
		}
		require.Equal(t, hash, session)
		before := transport.calls.Load()
		var result *service.OpenAIForwardResult
		var err error
		if responses {
			result, err = svc.Forward(ctx, c, selected, body)
		} else {
			result, err = svc.ForwardAsChatCompletions(ctx, c, selected, body, "", "")
		}
		require.NoError(t, err)
		require.Equal(t, before+1, transport.calls.Load())
		require.Equal(t, wantID, result.AuthConnectionID)
		require.Contains(t, timer.HeaderValue(time.Now(), ""), fmt.Sprintf(`desc="queries=%d"`, queries))
	}
	setExpiry := func(ttl string) {
		t.Helper()
		res, err := db.ExecContext(t.Context(), `UPDATE openai_auth_connection_affinity SET expires_at=NOW()+$4::interval
			WHERE account_id=$1 AND api_key_id=$2 AND session_hash=$3`, selected.ID, keyID, hash, ttl)
		require.NoError(t, err)
		n, err := res.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 1, n)
	}
	run(keyID, false, first, 4) // First insert includes this repository's first prune.
	second := selectConnection("synthetic-second")
	run(keyID, false, first, 2)
	run(keyID, true, first, 3)
	setExpiry("40 minutes")
	run(keyID, false, first, 3) // Renew the still-live pin despite a new preference.
	run(keyID, false, first, 2)
	transport.wantToken = "synthetic-second"
	run(keyID+1, false, second, 3) // Same session header, different API key.
	setExpiry("-1 minute")
	run(keyID, false, second, 3) // Upsert rotates the expired row without a prune.
	run(keyID, false, second, 2)
}

func TestOpenAIAuthConnectionAffinityAdmission(t *testing.T) {
	repo, mock := turnReadFixture(t)
	authRepo := NewOpenAIOAuthReauthRepository(repo.sql.(*sql.DB))
	cfg := &config.Config{Totp: config.TotpConfig{EncryptionKey: strings.Repeat("42", 32)}}
	enc, err := NewAESEncryptor(cfg)
	require.NoError(t, err)
	auth := service.NewOpenAIOAuthReauthService(authRepo, authBudgetAccounts{repo}, nil, nil, enc, true, nil, nil)
	transport := &gatewayChatOfflineUpstream{wantToken: "synthetic-connection"}
	svc := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, cfg, nil, nil, nil, nil, nil, transport, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, service.WithOpenAIAuthConnections(auth))
	t.Cleanup(svc.StopOpenAICodexTicketHarvester)
	selected := &service.Account{ID: 7, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true,
		Extra: map[string]any{"openai_connections_managed": true, "openai_responses_supported": true}}
	id := uuid.NewString()
	raw, err := json.Marshal(map[string]string{"_account_id": "7", "_connection_id": id, "_connection_kind": "api_key", "_connection_subject": "", "api_key": transport.wantToken})
	require.NoError(t, err)
	encrypted, err := enc.Encrypt(string(raw))
	require.NoError(t, err)
	tuples, err := json.Marshal([][]any{
		{id, 7, "api_key", "", "active", "", "", "", false, "", "", "", []string{}, []string{"chat_completions", "responses"}, "", encrypted, 1, true, nil, "idle", "", "", "", 0},
	})
	require.NoError(t, err)
	pruned := false
	for _, mode := range []string{"cold", "warm", "warm responses", "renew", "storage failure", "paused"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			path := "/v1/chat/completions"
			body := []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}],"stream":true}`)
			admissions := 1
			if mode == "warm responses" {
				path = "/v1/responses"
				body = []byte(`{"model":"gpt-5.4","input":"hello","stream":true}`)
				admissions = 2
			}
			c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, path, nil)
			c.Request.Header.Set("session-id", "synthetic")
			c.Set("api_key", &service.APIKey{ID: 31})
			hash := svc.GenerateSessionHash(c, body)
			var pin []byte
			if strings.HasPrefix(mode, "warm") || mode == "paused" {
				pin = []byte(id)
			}
			for range admissions {
				mock.ExpectQuery("SELECT .*openai_auth_connection_affinity.*45 minutes.*FROM \"accounts\"").WithArgs(31, hash, 7).WillReturnRows(sqlmock.NewRows([]string{
					"id", "platform", "type", "status", "schedulable", "credentials", "extra", routePause, routeLinks, routeProxy, routeOrigin, routeAuthManaged, routeAuthConnections, routeAuthAffinity,
				}).AddRow(7, selected.Platform, selected.Type, selected.Status, true, []byte("{}"), []byte(`{"openai_connections_managed":true,"openai_responses_supported":true}`), false, nil, nil, nil, true, tuples, pin))
			}
			if pin == nil {
				if !pruned {
					mock.ExpectExec("DELETE FROM openai_auth_connection_affinity").WillReturnResult(sqlmock.NewResult(0, 0))
					pruned = true
				}
				upsert := mock.ExpectQuery("INSERT INTO openai_auth_connection_affinity.*ON CONFLICT.*RETURNING").WithArgs(7, 31, hash, id)
				if mode == "storage failure" {
					upsert.WillReturnError(context.DeadlineExceeded)
				} else {
					upsert.WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(id))
				}
			}
			if mode != "storage failure" {
				rows := sqlmock.NewRows([]string{"managed", "parent", "found", "valid"})
				if mode != "paused" {
					rows.AddRow(true, true, true, true)
				}
				mock.ExpectQuery("SELECT .*openai_auth_connection_policies.*openai_auth_connections.*account_performance_monitors.*ai_ops_controls").WithArgs(7, id, 1).WillReturnRows(rows)
			}
			before := transport.calls.Load()
			var result *service.OpenAIForwardResult
			var err error
			if mode == "warm responses" {
				result, err = svc.Forward(ctx, c, selected, body)
			} else {
				result, err = svc.ForwardAsChatCompletions(ctx, c, selected, body, "", "")
			}
			if mode == "storage failure" || mode == "paused" {
				var denied *service.OpenAITurnAdmissionError
				require.ErrorAs(t, err, &denied)
				if mode == "paused" {
					require.Equal(t, "account_ineligible", denied.Reason)
				} else {
					require.Equal(t, "latest_state_unavailable", denied.Reason)
					require.ErrorIs(t, err, context.DeadlineExceeded)
				}
				require.Equal(t, before, transport.calls.Load())
				return
			}
			require.NoError(t, err)
			require.Equal(t, id, result.AuthConnectionID)
			require.Equal(t, before+1, transport.calls.Load())
		})
	}
}

// Exercise the real token provider and refresh executor with a local OAuth
// client. Neither a refresh POST nor a status write may precede a cold fence.
type legacyAuthBudgetAccount struct {
	service.AccountRepository
	account               *service.Account
	errors, reads, blocks int
}

func (r *legacyAuthBudgetAccount) GetByID(context.Context, int64) (*service.Account, error) {
	r.reads++
	return r.account, nil
}
func (r *legacyAuthBudgetAccount) BlockAccountScheduling(*service.Account, time.Time, string) {
	r.blocks++
}
func (r *legacyAuthBudgetAccount) ClearAccountSchedulingBlock(int64) {}
func (r *legacyAuthBudgetAccount) SetError(context.Context, int64, string) error {
	r.errors++
	r.account.Status = service.StatusError
	return nil
}

type legacyAuthBudgetClient struct {
	service.OpenAIOAuthClient
	posts int
}

func (c *legacyAuthBudgetClient) RefreshTokenWithClientID(context.Context, string, string, string) (*openai.TokenResponse, error) {
	c.posts++
	return nil, errors.New("unexpected legacy refresh")
}

type legacyAuthBudgetCache struct {
	service.OpenAITokenCache
	token string
	reads int
}

func (c *legacyAuthBudgetCache) GetAccessToken(context.Context, string) (string, error) {
	c.reads++
	return c.token, nil
}

func TestOpenAIAuthConnectionLegacyEgressBudget(t *testing.T) {
	for _, tc := range []struct {
		name                string
		responses, fallback bool
	}{
		{"chat", false, false}, {"responses", true, false},
		{"chat without auth service", false, true}, {"responses without auth service", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, mock := turnReadFixture(t)
			var auth *service.OpenAIOAuthReauthService
			if !tc.fallback {
				auth = service.NewOpenAIOAuthReauthService(NewOpenAIOAuthReauthRepository(repo.sql.(*sql.DB)), nil, nil, nil, nil, false, nil, nil)
			}
			transport := &gatewayChatOfflineUpstream{wantToken: "synthetic"}
			svc := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, &config.Config{}, nil, nil, nil, nil, nil, transport, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, service.WithOpenAIAuthConnections(auth))
			t.Cleanup(svc.StopOpenAICodexTicketHarvester)
			a := &service.Account{ID: 7, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true,
				Credentials: map[string]any{"api_key": transport.wantToken}, Extra: map[string]any{"openai_responses_supported": true}}
			expectSnapshot := func() {
				mock.ExpectQuery(turnReadRE).WithArgs(a.ID).WillReturnRows(sqlmock.NewRows([]string{
					"id", "platform", "type", "status", "schedulable", "credentials", "extra", routePause, routeLinks, routeProxy, routeOrigin, routeAuthManaged, routeAuthConnections,
				}).AddRow(a.ID, a.Platform, a.Type, a.Status, true, []byte(`{"api_key":"synthetic"}`), []byte(`{"openai_responses_supported":true}`), false, nil, nil, nil, false, nil))
			}
			expectSnapshot()
			if tc.responses {
				expectSnapshot()
			}
			if tc.fallback {
				expectSnapshot()
			} else {
				mock.ExpectQuery("SELECT EXISTS.*openai_auth_connection_policies.*FROM accounts a.*account_performance_monitors.*ai_ops_controls").
					WithArgs(a.ID).WillReturnRows(sqlmock.NewRows([]string{"managed"}).AddRow(false))
			}
			ctx := t.Context()
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			var err error
			if tc.responses {
				c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/responses", nil)
				_, err = svc.Forward(ctx, c, a, []byte(`{"model":"gpt-5.4","input":"hello","stream":true}`))
			} else {
				c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", nil)
				_, err = svc.ForwardAsChatCompletions(ctx, c, a, []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}],"stream":true}`), "", "")
			}
			require.NoError(t, err)
			require.EqualValues(t, 1, transport.calls.Load())
		})
	}
}

func TestOpenAIAuthConnectionLegacyForwardPolicy(t *testing.T) {
	for _, name := range []string{"expired", "expired without refresh", "expired under lock", "expired without refresh under lock", "cold cache", "warm cache", "egress storage failure", "egress storage timeout", "egress paused"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			repo, mock := turnReadFixture(t)
			auth := service.NewOpenAIOAuthReauthService(NewOpenAIOAuthReauthRepository(repo.sql.(*sql.DB)), nil, nil, nil, nil, false, nil, nil)
			expiry := time.Now().Add(time.Hour)
			if strings.HasPrefix(name, "expired") {
				expiry = time.Now().Add(-time.Hour)
			}
			credentials := map[string]any{"access_token": "synthetic", "expires_at": expiry.Format(time.RFC3339)}
			if !strings.Contains(name, "without refresh") {
				credentials["refresh_token"] = "synthetic"
			}
			a := &service.Account{ID: 7, Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth, Status: service.StatusActive, Schedulable: true, Credentials: credentials}
			raw, err := json.Marshal(credentials)
			require.NoError(t, err)
			// Admission reads an unmanaged account. For the lock races the cold
			// precheck also passes, then the reread sees managed activation.
			mock.ExpectQuery(turnReadRE).WithArgs(a.ID).WillReturnRows(sqlmock.NewRows([]string{
				"id", "platform", "type", "status", "schedulable", "credentials", routePause, routeLinks, routeProxy, routeOrigin, routeAuthManaged, routeAuthConnections,
			}).AddRow(a.ID, a.Platform, a.Type, a.Status, true, raw, false, nil, nil, nil, false, nil))
			underLock := strings.HasSuffix(name, "under lock")
			policySQL := "SELECT EXISTS.*openai_auth_connection_policies"
			if underLock {
				mock.ExpectQuery(policySQL).WithArgs(a.ID).WillReturnRows(sqlmock.NewRows([]string{"managed"}).AddRow(false))
			}
			warm := name == "warm cache" || strings.HasPrefix(name, "egress")
			if warm {
				policySQL += ".*FROM accounts a.*account_performance_monitors.*ai_ops_controls"
			}
			policy := mock.ExpectQuery(policySQL).WithArgs(a.ID)
			var storageErr error
			switch name {
			case "egress storage failure":
				storageErr = errors.New("synthetic storage failure")
				policy.WillReturnError(storageErr)
			case "egress storage timeout":
				storageErr = context.DeadlineExceeded
				policy.WillReturnError(storageErr)
			case "egress paused":
				policy.WillReturnRows(sqlmock.NewRows([]string{"managed"}))
			default:
				policy.WillReturnRows(sqlmock.NewRows([]string{"managed"}).AddRow(true))
			}
			cache := &legacyAuthBudgetCache{}
			if warm {
				cache.token = "synthetic-cached"
			}
			atEgress := false
			ctx = atAuthEgress(ctx, repo.client, 1, func() { atEgress = true })
			accounts := &legacyAuthBudgetAccount{account: a}
			client := &legacyAuthBudgetClient{}
			oauth := service.NewOpenAIOAuthService(nil, client)
			t.Cleanup(oauth.Stop)
			provider := service.NewOpenAITokenProvider(accounts, cache, oauth)
			provider.SetRefreshAPI(service.NewOAuthRefreshAPI(accounts, nil), service.NewOpenAITokenRefresher(oauth, accounts))
			transport := &gatewayChatOfflineUpstream{}
			svc := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, &config.Config{}, nil, nil, nil, nil, nil, transport, &service.DeferredService{}, provider, nil, nil, nil, nil, nil, nil, service.WithOpenAIAuthConnections(auth))
			provider.SetAccountRuntimeBlocker(accounts)
			t.Cleanup(svc.StopOpenAICodexTicketHarvester)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", nil)
			_, err = svc.ForwardAsChatCompletions(ctx, c, a, []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}],"stream":true}`), "", "")
			require.Error(t, err)
			if storageErr != nil {
				var denied *service.OpenAITurnAdmissionError
				require.ErrorAs(t, err, &denied)
				require.Equal(t, "latest_state_unavailable", denied.Reason)
				require.ErrorIs(t, err, storageErr)
			} else if name == "egress paused" {
				var denied *service.OpenAITurnAdmissionError
				require.ErrorAs(t, err, &denied)
				require.Equal(t, "account_ineligible", denied.Reason)
			} else {
				require.Equal(t, "OPENAI_CONNECTION_SELECTION_CHANGED", infraerrors.Reason(err), "%v", err)
			}
			require.Equal(t, warm, atEgress)
			if warm || name == "cold cache" {
				require.Equal(t, 1, cache.reads)
			}
			require.Zero(t, client.posts)
			if underLock {
				require.Equal(t, 1, accounts.reads)
				require.EqualValues(t, 1, provider.SnapshotRuntimeMetrics().RefreshRequests)
			} else {
				require.Zero(t, provider.SnapshotRuntimeMetrics().RefreshRequests)
			}
			require.Zero(t, accounts.errors)
			require.Zero(t, accounts.blocks)
			require.Equal(t, service.StatusActive, a.Status)
			require.Zero(t, transport.calls.Load())
		})
	}
}

func TestOpenAIAuthConnectionGatewayOuterTransaction(t *testing.T) {
	for _, withAuth := range []bool{false, true} {
		t.Run(fmt.Sprintf("auth=%t", withAuth), func(t *testing.T) {
			repo, mock := turnReadFixture(t)
			db, ok := repo.sql.(*sql.DB)
			require.True(t, ok)
			db.SetMaxOpenConns(1)
			mock.ExpectBegin()
			tx, err := repo.client.Tx(t.Context())
			require.NoError(t, err)
			defer func() { require.NoError(t, tx.Rollback()) }()
			ctx := dbent.NewTxContext(t.Context(), tx)
			expectRelay := func() {
				mock.ExpectQuery("SELECT .*account_groups.*FROM groups.*FROM \"accounts\"").WithArgs(8, 7).
					WillReturnRows(sqlmock.NewRows([]string{"id", "platform", "type", "status", "schedulable", "credentials", routePause, routeLinks, routeProxy, routeOrigin, routePolicies, routeIsolation}).
						AddRow(7, "gateway", "gateway", "active", true,
							[]byte(`{"upstream_kind":"sub2api","base_url":"https://gateway.invalid","api_key":"synthetic"}`), false,
							[]byte(`[{"account_id":7,"group_id":8}]`), nil, nil, []byte(`[{"id":8,"status":"active","platform":"openai"}]`), "read committed"))
			}
			expectRelay()
			selected, group, err := repo.GatewayRequestAccount(ctx, 7, 8)
			require.NoError(t, err)
			ctx = service.WithGatewayOpenAISelection(context.WithValue(ctx, ctxkey.Group, group), "gpt-5.4", "gpt-5.4")
			// The two admissions include the policy. Only a configured auth
			// service performs a third read at the physical send boundary.
			expectRelay()
			expectRelay()
			var auth *service.OpenAIOAuthReauthService
			if withAuth {
				auth = service.NewOpenAIOAuthReauthService(NewOpenAIOAuthReauthRepository(db), nil, nil, nil, nil, false, nil, nil)
				mock.ExpectQuery("SELECT EXISTS.*openai_auth_connection_policies.*FROM accounts a.*ai_ops_controls").
					WithArgs(7).WillReturnRows(sqlmock.NewRows([]string{"managed"}).AddRow(false))
			}
			mock.ExpectRollback()
			upstream := &gatewayChatOfflineUpstream{}
			svc := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, &config.Config{}, nil, nil, nil, nil, nil, upstream, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, service.WithOpenAIAuthConnections(auth))
			t.Cleanup(svc.StopOpenAICodexTicketHarvester)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Set("api_key", &service.APIKey{GroupID: &group.ID})
			c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", nil)
			_, err = svc.ForwardAsChatCompletions(ctx, c, selected, []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}],"stream":true}`), "", "")
			require.NoError(t, err)
			require.EqualValues(t, 1, upstream.calls.Load())
			require.Zero(t, db.Stats().WaitCount)
		})
	}
}

func TestOpenAIAuthConnectionTransactionPoolIsolation(t *testing.T) {
	repo, mock := turnReadFixture(t)
	other, foreign := turnReadFixture(t)
	mock.ExpectBegin()
	tx, err := repo.client.Tx(t.Context())
	require.NoError(t, err)
	ctx := repo.WithOpenAIAuthTransaction(dbent.NewTxContext(t.Context(), tx))
	primary := &openAIOAuthReauthRepository{db: repo.sql.(*sql.DB)}
	independent := &openAIOAuthReauthRepository{db: other.sql.(*sql.DB)}
	require.Same(t, tx, primary.authReader(ctx))
	require.Same(t, primary.db, primary.authReader(dbent.NewTxContext(t.Context(), tx)))
	foreign.ExpectQuery("SELECT EXISTS.*openai_auth_connection_policies").WithArgs(7).
		WillReturnRows(sqlmock.NewRows([]string{"managed"}).AddRow(true))
	managed, err := independent.AuthConnectionsManaged(ctx, 7)
	require.NoError(t, err)
	require.True(t, managed)
	mock.ExpectRollback()
	require.NoError(t, tx.Rollback())
}
