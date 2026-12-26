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

	// 1-4 overload errors within 15s do not throttle.
	for i := 0; i < openAIGatewayAIMDMinThrottleCount-1; i++ {
		require.False(t, state.recordOverload(377, 400, now.Add(time.Duration(i)*time.Second)).CapChanged)
	}
	require.Equal(t, 400, state.effectiveConcurrency(377, 400, now.Add(3*time.Second)))

	// 5th overload error (100% rate >= 15%) reduces 400 -> 280 (x0.7).
	d1 := state.recordOverload(377, 400, now.Add(4*time.Second))
	require.True(t, d1.CapChanged)
	require.Equal(t, 400, d1.OldCap)
	require.Equal(t, 280, d1.NewCap)
	require.Equal(t, 280, state.effectiveConcurrency(377, 400, now.Add(4*time.Second)))

	// Burst within 10s decrease cooldown does NOT collapse further.
	for i := 0; i < 8; i++ {
		d := state.recordOverload(377, 400, now.Add(6*time.Second))
		require.False(t, d.CapChanged)
	}
	require.Equal(t, 280, state.effectiveConcurrency(377, 400, now.Add(6*time.Second)))

	// Repeated bursts spaced by 10s step 280 -> 196 -> 137 -> 95 -> 80 (floor = 400/5 = 80).
	ts := now.Add(4 * time.Second)
	for _, want := range []int{196, 137, 95, 80} {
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

	// Further overload errors at floor stay pinned at 80.
	ts = ts.Add(openAIGatewayAIMDDecreaseCooldown)
	for i := 0; i < openAIGatewayAIMDMinThrottleCount; i++ {
		require.False(t, state.recordOverload(377, 400, ts).CapChanged)
	}
	require.Equal(t, 80, state.effectiveConcurrency(377, 400, ts))
}

func TestOpenAIGatewayAIMD_LowBackgroundErrorRateDoesNotThrottle(t *testing.T) {
	state := newOpenAIGatewayAIMDState(16)
	start := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	// 5 overload errors interleaved with 200 successes in 15s (~2.4% error rate < 15%)
	// must NOT throttle a healthy high-throughput gateway.
	for i := 0; i < 5; i++ {
		ts := start.Add(time.Duration(i*2) * time.Second)
		require.False(t, state.recordOverload(392, 500, ts).CapChanged)
		for j := 0; j < 40; j++ {
			require.False(t, state.recordSuccess(392, 500, ts.Add(time.Duration(j+1)*10*time.Millisecond)).CapChanged)
		}
	}
	require.Equal(t, 500, state.effectiveConcurrency(392, 500, start.Add(10*time.Second)))

	// High error rate (5 overloads + 20 successes = 20% >= 15%) DOES throttle.
	tBurst := start.Add(20 * time.Second)
	for i := 0; i < 4; i++ {
		require.False(t, state.recordOverload(392, 500, tBurst.Add(time.Duration(i)*time.Second)).CapChanged)
		for j := 0; j < 5; j++ {
			state.recordSuccess(392, 500, tBurst.Add(time.Duration(i)*time.Second+time.Millisecond))
		}
	}
	d := state.recordOverload(392, 500, tBurst.Add(5*time.Second))
	require.True(t, d.CapChanged)
	require.Equal(t, 350, d.NewCap)
}

func TestOpenAIGatewayAIMD_OutOfOrderOverload(t *testing.T) {
	state := newOpenAIGatewayAIMDState(16)
	decreasedAt := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	for i := 0; i < openAIGatewayAIMDMinThrottleCount; i++ {
		state.recordOverload(377, 400, decreasedAt)
	}
	require.Equal(t, 280, state.effectiveConcurrency(377, 400, decreasedAt))

	// Stale overloads predating the active window start are ignored even after cooldown.
	t30 := decreasedAt.Add(30 * time.Second)
	t31 := decreasedAt.Add(31 * time.Second)
	require.False(t, state.recordOverload(377, 400, t30).CapChanged)
	require.False(t, state.recordOverload(377, 400, t31).CapChanged)
	require.False(t, state.recordOverload(377, 400, decreasedAt.Add(11*time.Second)).CapChanged)
	entry := state.entries[377]
	require.Equal(t, 280, entry.cap)
	require.Equal(t, t30, entry.windowStart)
	require.Equal(t, 2, entry.windowCount)
	require.Equal(t, decreasedAt, entry.lastDecreaseAt)
	require.Equal(t, t31, entry.lastTouched)
}

func TestOpenAIGatewayAIMD_FloorBurstRestartsRecoveryCooldown(t *testing.T) {
	state := newOpenAIGatewayAIMDState(16)
	start := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	// Configured 20 (< 40) -> floor = 5, step = 5. Drive down to floor.
	ts := start
	for state.effectiveConcurrency(377, 20, ts) > 5 {
		for i := 0; i < openAIGatewayAIMDMinThrottleCount; i++ {
			state.recordOverload(377, 20, ts)
		}
		ts = ts.Add(openAIGatewayAIMDDecreaseCooldown)
	}
	require.Equal(t, 5, state.effectiveConcurrency(377, 20, ts))

	// Mixed-timestamp burst at the floor keeps lastDecreaseAt at the latest timestamp (T+61s).
	t60 := ts.Add(60 * time.Second)
	t61 := ts.Add(61 * time.Second)
	for i := 0; i < openAIGatewayAIMDMinThrottleCount-2; i++ {
		require.False(t, state.recordOverload(377, 20, t60).CapChanged)
	}
	require.False(t, state.recordOverload(377, 20, t61).CapChanged)
	require.False(t, state.recordOverload(377, 20, t60.Add(500*time.Millisecond)).CapChanged)
	require.Equal(t, t61, state.entries[377].lastDecreaseAt)

	for i := 0; i < openAIGatewayAIMDSuccessesPerStep; i++ {
		require.False(t, state.recordSuccess(377, 20, t61).CapChanged)
	}
	recoverAt := t61.Add(30 * time.Second)
	require.False(t, state.recordSuccess(377, 20, recoverAt.Add(-time.Nanosecond)).CapChanged)
	require.Equal(t, 10, state.recordSuccess(377, 20, recoverAt).NewCap)
}

func TestOpenAIGatewayAIMD_UnthrottledWindowExpiry(t *testing.T) {
	state := newOpenAIGatewayAIMDState(16)
	now := time.Now()
	state.recordOverload(377, 400, now)
	state.recordSuccess(377, 400, now.Add(15*time.Second))
	require.NotContains(t, state.entries, int64(377))
}

func TestOpenAIGatewayAIMD_OutOfOrderSuccess(t *testing.T) {
	state := newOpenAIGatewayAIMDState(16)
	start := time.Now()
	for i := 0; i < openAIGatewayAIMDMinThrottleCount-1; i++ {
		state.recordOverload(377, 400, start.Add(time.Duration(i)*time.Second))
	}
	require.False(t, state.recordSuccess(377, 400, start.Add(-time.Second)).CapChanged)
	entry, ok := state.entries[377]
	require.True(t, ok)
	require.Zero(t, entry.cap)
	require.Equal(t, start, entry.windowStart)
	require.Equal(t, openAIGatewayAIMDMinThrottleCount-1, entry.windowCount)

	decreasedAt := start.Add(5 * time.Second)
	d := state.recordOverload(377, 400, decreasedAt)
	require.True(t, d.CapChanged)
	require.Equal(t, 280, d.NewCap)

	checkDelayedSuccesses := func(changedAt time.Time) {
		t.Helper()
		for i := 0; i < openAIGatewayAIMDSuccessesPerStep; i++ {
			require.False(t, state.recordSuccess(377, 400, changedAt.Add(-time.Second)).CapChanged)
		}
		require.Equal(t, changedAt, state.entries[377].lastTouched)
		require.Equal(t, 0, state.entries[377].successStreak)
	}
	checkDelayedSuccesses(decreasedAt)

	// Stale successes do not count toward recovery; require 50 fresh successes after cooldown.
	// Configured 400 -> step = 40 -> 280 + 40 = 320.
	increasedAt := decreasedAt.Add(time.Minute)
	for i := 0; i < openAIGatewayAIMDSuccessesPerStep-1; i++ {
		require.False(t, state.recordSuccess(377, 400, increasedAt).CapChanged)
	}
	require.Equal(t, 320, state.recordSuccess(377, 400, increasedAt).NewCap)
	checkDelayedSuccesses(increasedAt)
}

func TestOpenAIGatewayAIMD_AdditiveRecoveryAndIdleExpiry(t *testing.T) {
	state := newOpenAIGatewayAIMDState(16)
	now := time.Now()
	// Configured 200 -> x0.7 => 140, step = 20.
	for i := 0; i < openAIGatewayAIMDMinThrottleCount; i++ {
		state.recordOverload(392, 200, now)
	}
	require.Equal(t, 140, state.effectiveConcurrency(392, 200, now))

	// Even a full streak must wait 30s after a decrease or an increase.
	for _, want := range []int{160, 180} {
		now = now.Add(30 * time.Second)
		for i := 0; i < openAIGatewayAIMDSuccessesPerStep; i++ {
			require.False(t, state.recordSuccess(392, 200, now.Add(-time.Nanosecond)).CapChanged)
		}
		d := state.recordSuccess(392, 200, now)
		require.True(t, d.CapChanged)
		require.Equal(t, want, d.NewCap)
	}

	// An overload breaks the streak. Recovery resumes on the 50th consecutive success after window clears.
	now = now.Add(30 * time.Second)
	state.recordSuccess(392, 200, now)
	state.recordOverload(392, 200, now)
	now = now.Add(15 * time.Second)
	for i := 0; i < openAIGatewayAIMDSuccessesPerStep-1; i++ {
		require.False(t, state.recordSuccess(392, 200, now).CapChanged)
	}
	require.Equal(t, 200, state.recordSuccess(392, 200, now).NewCap)

	expiredAt := now.Add(openAIGatewayAIMDIdleTTL + time.Second)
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
			name:       "plain text chat completions stream failure",
			err:        errors.New("upstream response failed: Upstream HTTP/2 stream failed"),
			wantOK:     true,
			wantReason: OpenAIUpstreamHTTP2StreamErrorCode,
		},
		{
			name: "http 400 with stream failure text ignored",
			err:  &UpstreamFailoverError{StatusCode: 400, ResponseBody: []byte("Upstream HTTP/2 stream failed")},
		},
		{
			name: "image http 400 with stream failure text ignored",
			err:  &OpenAIImagesUpstreamError{StatusCode: 400, Message: "Upstream HTTP/2 stream failed"},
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

	// 5x Cloudflare 524 via ReportOpenAIAccountScheduleResult reduces gateway 400 -> 280.
	cf524 := &UpstreamFailoverError{StatusCode: 524}
	for i := 0; i < openAIGatewayAIMDMinThrottleCount; i++ {
		svc.ReportOpenAIAccountScheduleResult(gwAcct, "gpt-5.4", false, nil, cf524)
	}
	require.Equal(t, 280, svc.EffectiveOpenAIAccountConcurrency(gwAcct))

	// 5x HTTP/2 stream failed via ObserveOpenAIAccountHealthFailure reduces apikey 400 -> 280.
	h2Err := newOpenAIUpstreamStreamReadError(errors.New("stream error: stream ID 7; CANCEL; received from peer"))
	for i := 0; i < openAIGatewayAIMDMinThrottleCount; i++ {
		svc.ObserveOpenAIAccountHealthFailure(context.Background(), apiKeyAcct, h2Err)
	}
	require.Equal(t, 280, svc.EffectiveOpenAIAccountConcurrency(apiKeyAcct))

	// Immediate successes cannot bypass the recovery cooldown.
	for i := 0; i < openAIGatewayAIMDSuccessesPerStep; i++ {
		svc.ReportOpenAIAccountScheduleResult(gwAcct, "gpt-5.4", true, nil)
	}
	require.Equal(t, 280, svc.EffectiveOpenAIAccountConcurrency(gwAcct))

	// ClearAccountSchedulingBlock resets throttled cap immediately.
	svc.ClearAccountSchedulingBlock(gwAcct.ID)
	svc.ClearAccountSchedulingBlock(apiKeyAcct.ID)
	require.Equal(t, 400, svc.EffectiveOpenAIAccountConcurrency(gwAcct))
	require.Equal(t, 400, svc.EffectiveOpenAIAccountConcurrency(apiKeyAcct))
}

func TestOpenAIGatewayAIMD_EvictsOldestEntry(t *testing.T) {
	state := newOpenAIGatewayAIMDState(2)
	start := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	state.recordOverload(2, 400, start)
	state.recordOverload(1, 400, start.Add(time.Second))
	state.recordOverload(3, 400, start.Add(2*time.Second))

	require.Len(t, state.entries, 2)
	require.NotContains(t, state.entries, int64(2))
	require.Contains(t, state.entries, int64(1))
	require.Contains(t, state.entries, int64(3))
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
	require.LessOrEqual(t, len(state.entries), state.maxEntries)
}
