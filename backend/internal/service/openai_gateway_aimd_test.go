//go:build unit

package service

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOpenAIGatewayAIMD_MultiplicativeDecreaseFloorAndCooldown(t *testing.T) {
	state := newOpenAIGatewayAIMDState(16)
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	// 1-2 overload errors within 15s do not throttle.
	require.False(t, state.recordOverload(377, 400, now).CapChanged)
	require.False(t, state.recordOverload(377, 400, now.Add(time.Second)).CapChanged)
	require.Equal(t, 400, state.effectiveConcurrency(377, 400, now.Add(time.Second)))

	// 3rd overload error within 15s halves 400 -> 200.
	d1 := state.recordOverload(377, 400, now.Add(2*time.Second))
	require.True(t, d1.CapChanged)
	require.Equal(t, 400, d1.OldCap)
	require.Equal(t, 200, d1.NewCap)
	require.Equal(t, 200, state.effectiveConcurrency(377, 400, now.Add(2*time.Second)))

	// Burst within 10s decrease cooldown does NOT collapse further.
	for i := 0; i < 6; i++ {
		d := state.recordOverload(377, 400, now.Add(5*time.Second))
		require.False(t, d.CapChanged)
	}
	require.Equal(t, 200, state.effectiveConcurrency(377, 400, now.Add(5*time.Second)))

	// Repeated bursts spaced by 10s halve 200 -> 100 -> 50 -> 25 -> 20 (floor = max(10, 400/20) = 20).
	ts := now.Add(2 * time.Second)
	for _, want := range []int{100, 50, 25, 20} {
		ts = ts.Add(openAIGatewayAIMDDecreaseCooldown)
		var d openAIGatewayAIMDDecision
		for i := 0; i < openAIGatewayAIMDMinThrottleCount; i++ {
			d = state.recordOverload(377, 400, ts)
			if d.CapChanged {
				break
			}
		}
		require.True(t, d.CapChanged, "want cap %d", want)
		require.Equal(t, want, d.NewCap)
		require.Equal(t, want, state.effectiveConcurrency(377, 400, ts))
	}

	// Further overload errors at floor stay pinned at 20.
	ts = ts.Add(openAIGatewayAIMDDecreaseCooldown)
	for i := 0; i < openAIGatewayAIMDMinThrottleCount; i++ {
		require.False(t, state.recordOverload(377, 400, ts).CapChanged)
	}
	require.Equal(t, 20, state.effectiveConcurrency(377, 400, ts))
}

func TestOpenAIGatewayAIMD_AdditiveRecoveryAndIdleExpiry(t *testing.T) {
	state := newOpenAIGatewayAIMDState(16)
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	// Configured 200 -> floor=10, step=10. Throttle once: 200 -> 100.
	for i := 0; i < openAIGatewayAIMDMinThrottleCount; i++ {
		state.recordOverload(392, 200, now)
	}
	require.Equal(t, 100, state.effectiveConcurrency(392, 200, now))

	// 19 successes are not enough.
	for i := 0; i < openAIGatewayAIMDSuccessesPerStep-1; i++ {
		require.False(t, state.recordSuccess(392, 200, now.Add(time.Second)).CapChanged)
	}
	// 20th success steps 100 -> 110.
	d1 := state.recordSuccess(392, 200, now.Add(2*time.Second))
	require.True(t, d1.CapChanged)
	require.Equal(t, 100, d1.OldCap)
	require.Equal(t, 110, d1.NewCap)
	require.Equal(t, 110, state.effectiveConcurrency(392, 200, now.Add(2*time.Second)))

	// Another 20 successes within 15s increase interval do NOT increase again yet.
	for i := 0; i < openAIGatewayAIMDSuccessesPerStep; i++ {
		require.False(t, state.recordSuccess(392, 200, now.Add(5*time.Second)).CapChanged)
	}
	require.Equal(t, 110, state.effectiveConcurrency(392, 200, now.Add(5*time.Second)))

	// After 15s interval, next success steps 110 -> 120.
	d2 := state.recordSuccess(392, 200, now.Add(2*time.Second+openAIGatewayAIMDIncreaseInterval))
	require.True(t, d2.CapChanged)
	require.Equal(t, 120, d2.NewCap)

	// Idle TTL expires and restores configured cap.
	expiredAt := now.Add(2*time.Second + openAIGatewayAIMDIncreaseInterval + openAIGatewayAIMDIdleTTL + time.Second)
	require.Equal(t, 200, state.effectiveConcurrency(392, 200, expiredAt))
}

func TestClassifyOpenAIGatewayOverloadError(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantOK     bool
		wantReason string
	}{
		{
			name:       "http 429",
			err:        &UpstreamFailoverError{StatusCode: http.StatusTooManyRequests},
			wantOK:     true,
			wantReason: "http_429",
		},
		{
			name:       "http 502",
			err:        &UpstreamFailoverError{StatusCode: http.StatusBadGateway},
			wantOK:     true,
			wantReason: "http_502",
		},
		{
			name:       "http 503",
			err:        &UpstreamFailoverError{StatusCode: http.StatusServiceUnavailable},
			wantOK:     true,
			wantReason: "http_503",
		},
		{
			name:       "cloudflare 520",
			err:        &UpstreamFailoverError{StatusCode: 520},
			wantOK:     true,
			wantReason: "http_520",
		},
		{
			name:       "cloudflare 524",
			err:        &UpstreamFailoverError{StatusCode: 524},
			wantOK:     true,
			wantReason: "http_524",
		},
		{
			name:       "wrapped http2 stream error",
			err:        newOpenAIUpstreamStreamReadError(errors.New("stream error: stream ID 19; INTERNAL_ERROR; received from peer")),
			wantOK:     true,
			wantReason: OpenAIUpstreamHTTP2StreamErrorCode,
		},
		{
			name:       "raw http2 stream error",
			err:        errors.New("http2: client connection lost stream"),
			wantOK:     true,
			wantReason: OpenAIUpstreamHTTP2StreamErrorCode,
		},
		{
			name:   "http 400 ignored",
			err:    &UpstreamFailoverError{StatusCode: http.StatusBadRequest},
			wantOK: false,
		},
		{
			name:   "http 401 credential failure ignored",
			err:    &UpstreamFailoverError{StatusCode: http.StatusUnauthorized},
			wantOK: false,
		},
		{
			name:   "request scoped 502 ignored",
			err:    &UpstreamFailoverError{StatusCode: http.StatusBadGateway, RequestScopedTransient: true},
			wantOK: false,
		},
		{
			name:   "context canceled ignored",
			err:    context.Canceled,
			wantOK: false,
		},
		{
			name:   "context deadline exceeded ignored",
			err:    context.DeadlineExceeded,
			wantOK: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reason, ok := classifyOpenAIGatewayOverloadError(tc.err)
			require.Equal(t, tc.wantOK, ok)
			if tc.wantOK {
				require.Equal(t, tc.wantReason, reason)
			}
		})
	}
}

func TestOpenAIGatewayService_GatewayAIMDIntegration(t *testing.T) {
	svc := &OpenAIGatewayService{}
	gwAcct := &Account{
		ID:          377,
		Platform:    PlatformOpenAI,
		Type:        AccountTypeGateway,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 400,
	}
	apiKeyAcct := &Account{
		ID:          2,
		Platform:    PlatformOpenAI,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 400,
	}

	// 3x Cloudflare 524 via ReportOpenAIAccountScheduleResult halves gateway 400 -> 200.
	cf524 := &UpstreamFailoverError{StatusCode: 524}
	for i := 0; i < openAIGatewayAIMDMinThrottleCount; i++ {
		svc.ReportOpenAIAccountScheduleResult(gwAcct, "gpt-5.4", false, nil, cf524)
	}
	require.Equal(t, 200, svc.EffectiveOpenAIAccountConcurrency(gwAcct))

	// 3x HTTP/2 stream failed via ObserveOpenAIAccountHealthFailure (post-stream-start path) halves apikey 400 -> 200.
	h2Err := newOpenAIUpstreamStreamReadError(errors.New("stream error: stream ID 7; CANCEL; received from peer"))
	for i := 0; i < openAIGatewayAIMDMinThrottleCount; i++ {
		svc.ObserveOpenAIAccountHealthFailure(context.Background(), apiKeyAcct, h2Err)
	}
	require.Equal(t, 200, svc.EffectiveOpenAIAccountConcurrency(apiKeyAcct))

	// 20 consecutive successes step 200 -> 220 (step = 400/20 = 20).
	for i := 0; i < openAIGatewayAIMDSuccessesPerStep; i++ {
		svc.ReportOpenAIAccountScheduleResult(gwAcct, "gpt-5.4", true, nil)
	}
	require.Equal(t, 220, svc.EffectiveOpenAIAccountConcurrency(gwAcct))

	// ClearAccountSchedulingBlock resets throttled cap immediately.
	svc.ClearAccountSchedulingBlock(gwAcct.ID)
	svc.ClearAccountSchedulingBlock(apiKeyAcct.ID)
	require.Equal(t, 400, svc.EffectiveOpenAIAccountConcurrency(gwAcct))
	require.Equal(t, 400, svc.EffectiveOpenAIAccountConcurrency(apiKeyAcct))
}

func TestOpenAIGatewayAIMD_ConcurrentRaceSafety(t *testing.T) {
	state := newOpenAIGatewayAIMDState(64)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			now := time.Now()
			for i := 0; i < 200; i++ {
				id := int64((worker*17 + i) % 80)
				ts := now.Add(time.Duration(i) * time.Second)
				if i%3 == 0 {
					state.recordOverload(id, 400, ts)
				} else {
					state.recordSuccess(id, 400, ts)
				}
				_ = state.effectiveConcurrency(id, 400, ts)
			}
		}(g)
	}
	wg.Wait()
}
