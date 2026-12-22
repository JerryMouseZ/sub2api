//go:build unit

package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestGateway429NoSwitchNoBudgetOrStateChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 900*time.Millisecond)
		defer cancel()
		ctx = service.WithGateway429Budget(ctx, service.NewSettingService(&gateway429Repo{count: 1}, nil))
		state := NewFailoverState(0, true)
		fail := &service.UpstreamFailoverError{StatusCode: 429, ResponseHeaders: http.Header{"Retry-After": {"1"}}, RetryableOnSameAccount: true, SameAccountRetryDelay: time.Second}
		start := time.Now()
		require.Equal(t, FailoverExhausted, state.HandleFailoverError(ctx, nil, 1, service.PlatformOpenAI, 1, fail))
		require.Zero(t, time.Since(start))
		require.Empty(t, state.FailedAccountIDs)
		require.Zero(t, state.SwitchCount)
		require.False(t, state.ForceCacheBilling)
		require.Zero(t, state.SameAccountRetryCount[1])
		// Check with a feasible delay: asking about the original 1s delay would
		// conflate a deadline rejection with a consumed retry allowance.
		require.True(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
		require.False(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
	})
}
func TestGateway429AccountDeadlineReplansOnlyWhenAllowed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		scope  service.GatewayFailureScope
		permit bool
	}{
		{"account", service.GatewayFailureScopeAccount, true},
		{"provider", service.GatewayFailureScopeProvider, false},
		{"unknown", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 900*time.Millisecond)
				defer cancel()
				ctx = service.WithGateway429Budget(ctx, service.NewSettingService(&gateway429Repo{count: 1}, nil))
				state := NewFailoverState(1, false)
				fail := &service.UpstreamFailoverError{StatusCode: 429, Scope: tc.scope, ResponseHeaders: http.Header{"Retry-After": {"1"}}, RetryableOnSameAccount: true, SameAccountRetryDelay: time.Second}
				start := time.Now()
				action := state.HandleFailoverError(ctx, nil, 1, service.PlatformOpenAI, 1, fail)
				require.Zero(t, time.Since(start))
				if tc.permit {
					require.Equal(t, FailoverContinue, action)
					require.Equal(t, 1, state.SwitchCount)
					require.False(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
				} else {
					require.Equal(t, FailoverExhausted, action)
					require.Empty(t, state.FailedAccountIDs)
				}
			})
		})
	}
}

func TestGateway429WSTurnDoesNotResetOnReplay(t *testing.T) {
	ctx := service.WithGateway429Budget(t.Context(), service.NewSettingService(&gateway429Repo{count: 1}, nil))
	derived, cancel := context.WithCancel(ctx)
	defer cancel()
	var turns wsRetryTurns
	counts := map[int64]int{9: 1}
	turns.beginAttempt()
	turns.observe(derived, 1)
	require.True(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
	require.False(t, service.AllowGateway429Retry(derived, 429, nil, nil))
	turns.observe(derived, 2)
	require.True(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
	turns.observe(derived, 2)
	require.False(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
	turns.finishAttempt(counts)
	require.Empty(t, counts)
	counts[9] = 1
	turns.beginAttempt()
	turns.observe(derived, 1)
	require.False(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
	turns.finishAttempt(counts)
	require.Equal(t, 1, counts[9])
	turns.observe(derived, 2)
	require.True(t, service.AllowGateway429Retry(ctx, 429, nil, nil))
}

func TestGateway429LiveWritesStatusAndHint(t *testing.T) {
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequestWithContext(service.WithGateway429Budget(t.Context(), nil), http.MethodPost, "/v1/live", nil)
	f := &service.UpstreamFailoverError{StatusCode: 429, ResponseHeaders: http.Header{"Retry-After": {"3"}}, ResponseBody: []byte("PRIVATE_UPSTREAM")}
	(&OpenAIGatewayHandler{}).writeLiveCreateError(c, f)
	require.Equal(t, 429, rec.Code)
	require.Equal(t, "3", rec.Header().Get("Retry-After"))
	require.Contains(t, rec.Body.String(), "rate_limit_error")
	require.NotContains(t, rec.Body.String(), "PRIVATE_UPSTREAM")
}

func TestGateway429TerminalPolicyDoesNotReserveReplay(t *testing.T) {
	h := &OpenAIGatewayHandler{gatewayService: &service.OpenAIGatewayService{}}
	account := &service.Account{ID: 31, Type: service.AccountTypeOAuth, Platform: service.PlatformOpenAI}
	ctx := service.WithGateway429Budget(t.Context(), service.NewSettingService(&gateway429Repo{count: 1}, nil))
	e := &service.UpstreamFailoverError{StatusCode: 429}
	var state service.OpenAIOAuth429FailoverState
	require.False(t, h.admit429Switch(ctx, account, e, 0, 0, &state))
	require.False(t, h.admit429Switch(ctx, account, e, 2, 5, &state))
	e.NextAccountAction = service.NextAccountStop
	require.False(t, h.admit429Switch(ctx, account, e, 0, 5, &state))
	e.NextAccountAction = service.NextAccountRetry
	e.Scope = service.GatewayFailureScopeRequest
	e.RequestScopedTransient = true
	require.False(t, h.admit429Switch(ctx, account, e, 0, 5, &state))
	e.RequestScopedTransient = false
	require.True(t, h.admit429Switch(ctx, account, e, 0, 5, &state))
	require.False(t, h.admit429Switch(ctx, account, e, 1, 5, &state))
}
