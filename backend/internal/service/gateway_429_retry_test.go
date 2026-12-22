//go:build unit

package service

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGateway429RetryLimitAndLiveUpdate(t *testing.T) {
	repo := newMockSettingRepo()
	service := NewSettingService(repo, nil)
	ctx := WithGateway429Budget(t.Context(), service)
	fail := &UpstreamFailoverError{StatusCode: 429, RetryableOnSameAccount: true, SameAccountRetryDeadline: time.Now().Add(time.Minute)}
	require.False(t, fail.AllowGatewayRetry(ctx), "an unset count must not revive deadline-only retries")
	require.NoError(t, service.SetRateLimit429CooldownSettings(t.Context(), &RateLimit429CooldownSettings{RetryCount: 2}))
	ctx = WithGateway429Budget(t.Context(), service)
	require.True(t, (&UpstreamFailoverError{StatusCode: 503}).AllowGatewayRetry(ctx))
	require.True(t, AllowGateway429Retry(ctx, 429, nil, nil))
	require.True(t, fail.AllowGatewayRetry(WithGateway429Budget(ctx, service)))
	require.Equal(t, 2, fail.GatewayRetryLogLimit(ctx, -1))
	require.Equal(t, 1, fail.GatewayRetryLogLimit(ctx, 1))
	require.False(t, fail.AllowGatewayRetry(ctx))
	require.True(t, fail.AllowGatewayRetry(WithGateway429Budget(t.Context(), service)))
	require.NoError(t, service.SetRateLimit429CooldownSettings(t.Context(), &RateLimit429CooldownSettings{RetryCount: 0}))
	require.False(t, fail.AllowGatewayRetry(WithGateway429Budget(t.Context(), service)))
}

func TestGateway429BudgetConcurrentAndDeadline(t *testing.T) {
	svc := NewSettingService(newMockSettingRepo(), nil)
	require.NoError(t, svc.SetRateLimit429CooldownSettings(t.Context(), &RateLimit429CooldownSettings{RetryCount: 3}))
	ctx := WithGateway429Budget(t.Context(), svc)
	var wg sync.WaitGroup
	var count atomic.Int32
	for range 24 {
		wg.Go(func() {
			if AllowGateway429Retry(ctx, 429, nil, nil) {
				count.Add(1)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 3, count.Load())
	ctx, cancel := context.WithTimeout(WithGateway429Budget(t.Context(), svc), time.Second)
	defer cancel()
	require.False(t, AllowGateway429Retry(ctx, 429, http.Header{"Retry-After": {"5"}}, nil))
	require.False(t, AllowGateway429Retry(ctx, 429, nil, nil), "outer loop must honor a rejected upstream hint")
	require.NoError(t, ctx.Err())
	cancel()
	require.False(t, AllowGateway429Retry(ctx, 429, nil, nil))
}

func TestGateway429LegacySettingsAndInvalidCounts(t *testing.T) {
	repo := newMockSettingRepo()
	for _, raw := range []string{`{"enabled":true,"cooldown_seconds":15}`, `{"retry_count":-1}`, `{"retry_count":11}`, `{`} {
		repo.data[SettingKeyRateLimit429CooldownSettings] = raw
		svc := NewSettingService(repo, nil)
		require.False(t, AllowGateway429Retry(WithGateway429Budget(t.Context(), svc), 429, nil, nil), raw)
	}
}

func TestGateway429StatusUnaffectedByCapacityMapping(t *testing.T) {
	ctx := WithGateway429Budget(t.Context(), nil)
	err := &UpstreamFailoverError{StatusCode: 429, ClientStatusCode: 503, RequestScopedTransient: true, RetryableOnSameAccount: true}
	require.True(t, err.IsGateway429(ctx))
	require.False(t, err.AllowGatewayRetry(ctx))
	require.False(t, err.IsGateway429(t.Context()))
	err.StatusCode = 503
	require.False(t, err.IsGateway429(ctx))
	require.True(t, err.AllowGatewayRetry(ctx))
}

func TestGateway429PlanRespectsProviderAndLocalDeadline(t *testing.T) {
	settings := NewSettingService(newMockSettingRepo(), nil)
	require.NoError(t, settings.SetRateLimit429CooldownSettings(t.Context(), &RateLimit429CooldownSettings{RetryCount: 1}))
	fresh := func() context.Context { return WithGateway429Budget(t.Context(), settings) }
	e := &UpstreamFailoverError{StatusCode: 429, ResponseHeaders: http.Header{"Retry-After": {"2"}}, SameAccountRetryDeadline: time.Now().Add(time.Second)}
	_, ok := e.GatewayRetryDelay(fresh(), time.Second, true)
	require.False(t, ok)
	ctx := fresh()
	d, ok := e.GatewayRetryDelay(ctx, 50*time.Millisecond, false)
	require.True(t, ok)
	require.Equal(t, 2*time.Second, d)
	require.False(t, e.AllowGatewayRetry(ctx))
	d, ok = planGateway429Retry(ctx, 503, nil, nil, time.Second, time.Time{})
	require.True(t, ok)
	require.Equal(t, time.Second, d)
}
