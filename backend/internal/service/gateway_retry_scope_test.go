//go:build unit

package service

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func retryTestBudget(t *testing.T, limit int) context.Context {
	t.Helper()
	settings := NewSettingService(newMockSettingRepo(), nil)
	require.NoError(t, settings.SetRateLimit429CooldownSettings(t.Context(), &RateLimit429CooldownSettings{RetryCount: limit}))
	return WithGateway429Budget(t.Context(), settings)
}

func TestGateway429GeminiInPlaceHonorsProviderDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(retryTestBudget(t, 1), 500*time.Millisecond)
		defer cancel()
		start := time.Now()
		require.False(t, waitGateway429Retry(ctx, 429, http.Header{"Retry-After": {"60"}}, nil, 10*time.Millisecond))
		require.False(t, waitGateway429Retry(ctx, 429, nil, []byte(`{"error":{"headers":{"retry-after":"1"}}}`), 10*time.Millisecond))
		require.Zero(t, time.Since(start))
		require.Zero(t, gateway429From(ctx).used.Load())
		require.True(t, waitGateway429Retry(ctx, 429, http.Header{"Retry-After-Ms": {"50"}}, nil, 10*time.Millisecond))
		require.Equal(t, 50*time.Millisecond, time.Since(start))
		require.EqualValues(t, 1, gateway429From(ctx).used.Load())
	})
}

func TestGateway429ScopeAndDeadline(t *testing.T) {
	for _, scope := range []GatewayFailureScope{"", GatewayFailureScopeProvider, GatewayFailureScopeRequest, GatewayFailureScopeAccount} {
		t.Run(string(scope), func(t *testing.T) {
			ctx := retryTestBudget(t, 1)
			e := &UpstreamFailoverError{StatusCode: 429, Scope: scope, ResponseHeaders: http.Header{"Retry-After": {"60"}}}
			_, ok := e.GatewayRetryDelay(ctx, 0, true)
			require.False(t, ok)
			require.Zero(t, gateway429From(ctx).used.Load())
			d, ok := e.GatewayRetryDelay(ctx, 20*time.Millisecond, false)
			if scope == GatewayFailureScopeAccount {
				require.True(t, ok)
				require.Equal(t, 20*time.Millisecond, d)
				require.False(t, e.AllowGatewayRetry(ctx))
			} else {
				require.False(t, ok)
				require.Zero(t, gateway429From(ctx).used.Load())
			}
		})
	}
}

type retryBodyReader struct {
	io.Reader
	closed bool
}

func (r *retryBodyReader) Close() error { r.closed = true; return nil }

func TestGateway429ReadBodyHintsAndPreserveRejection(t *testing.T) {
	s := new(GatewayService)
	ctx := retryTestBudget(t, 1)
	raw := `{"error":{"headers":{"retry-after":"30"}}}` + strings.Repeat(" ", int(gatewayUpstreamErrorBodyReadLimit)) + "tail"
	reader := &retryBodyReader{Reader: strings.NewReader(raw)}
	resp := &http.Response{StatusCode: 429, Body: reader}
	prefix, _, ok := s.planResponseRetry(ctx, resp, 20*time.Millisecond, time.Now().Add(time.Second))
	require.False(t, ok)
	require.Len(t, prefix, int(gatewayUpstreamErrorBodyReadLimit))
	require.False(t, reader.closed)
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, raw, string(data))
	require.NoError(t, resp.Body.Close())
	require.True(t, reader.closed)
	require.Zero(t, gateway429From(ctx).used.Load())
	fresh := &retryBodyReader{Reader: strings.NewReader(`{"response":{"error":{"headers":{"retry-after-ms":120}}}}`)}
	resp.Body = fresh
	_, d, ok := s.planResponseRetry(ctx, resp, 20*time.Millisecond, time.Now().Add(time.Second))
	require.True(t, ok)
	require.Equal(t, 120*time.Millisecond, d)
	require.True(t, fresh.closed)
}

func TestGateway429AntigravityQuotaRetainsStatusAndUnusedBudget(t *testing.T) {
	setupBare429Test(t)
	for _, body := range []string{quotaExhaustedMessageOnly429Body, quotaExhaustedAntigravity429Body} {
		ctx := retryTestBudget(t, 1)
		out := runQuotaExhaustedLoopContext(t, ctx, newBare429TestContext(), bare429Account(13), body, nil)
		sw, ok := IsAntigravityAccountSwitchError(out.err)
		require.True(t, ok)
		require.Equal(t, 1, out.calls)
		require.Zero(t, gateway429From(ctx).used.Load())
		require.Equal(t, http.StatusTooManyRequests, sw.failoverError().StatusCode)
		require.Equal(t, body, string(sw.failoverError().ResponseBody))
	}
}

func TestGateway429AntigravityChargesActualSends(t *testing.T) {
	setupBare429Test(t)
	for _, limit := range []int{0, 1} {
		synctest.Test(t, func(t *testing.T) {
			ctx := retryTestBudget(t, limit)
			out := runQuotaExhaustedLoopContext(t, ctx, newBare429TestContext(), bare429Account(11), bareAntigravity429Body, nil)
			require.Equal(t, limit+1, out.calls)
			require.EqualValues(t, limit, gateway429From(ctx).used.Load())
			sw, ok := IsAntigravityAccountSwitchError(out.err)
			require.True(t, ok)
			require.Equal(t, 429, sw.failoverError().StatusCode)
		})
	}
}

func TestGateway429LiveHonorsSharedBudget(t *testing.T) {
	for _, limit := range []int{0, 1, 6} {
		upstream := &liveLoopUpstreamStub{rateLimited: true}
		s, cache, _ := newLiveLoopFixture(t, upstream, true)
		ctx := retryTestBudget(t, limit)
		created, err := s.CreateLiveCall(ctx, liveLoopRequest(), liveLoopIdentity(), 1)
		require.Nil(t, created)
		var failed *UpstreamFailoverError
		require.ErrorAs(t, err, &failed)
		require.Equal(t, 429, failed.StatusCode)
		require.Equal(t, min(4, 1+limit), upstream.calls)
		require.EqualValues(t, upstream.calls-1, gateway429From(ctx).used.Load())
		require.Equal(t, 1, cache.releaseLeaseCall)
	}
}

func TestGateway429IncompleteBodyIsNotRetried(t *testing.T) {
	s := new(GatewayService)
	ctx := retryTestBudget(t, 1)
	prefix := "partial"
	reader := &retryBodyReader{Reader: io.MultiReader(strings.NewReader(prefix), upstreamRetryReadError{io.ErrUnexpectedEOF})}
	resp := &http.Response{StatusCode: 429, Body: reader}
	_, _, ok := s.planResponseRetry(ctx, resp, 10*time.Millisecond, time.Now().Add(time.Second))
	require.False(t, ok)
	data, err := io.ReadAll(resp.Body)
	require.Equal(t, prefix, string(data))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NoError(t, resp.Body.Close())
	require.True(t, reader.closed)
	require.Zero(t, gateway429From(ctx).used.Load())
}
