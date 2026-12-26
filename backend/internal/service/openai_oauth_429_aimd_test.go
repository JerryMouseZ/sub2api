//go:build unit

package service

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOpenAIOAuth429AIMD_MultiplicativeDecreaseAndDecreaseCooldown(t *testing.T) {
	state := newOpenAIOAuth429AIMDState(16)
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	// 1-2 transient 429s do not throttle.
	require.False(t, state.recordTransient429(21, 30, now).CapChanged)
	require.False(t, state.recordTransient429(21, 30, now.Add(time.Second)).CapChanged)
	require.Equal(t, 30, state.effectiveConcurrency(21, 30, now.Add(time.Second)))

	// 3rd transient 429 within 15s halves 30 -> 15.
	d1 := state.recordTransient429(21, 30, now.Add(2*time.Second))
	require.True(t, d1.CapChanged)
	require.Equal(t, 30, d1.OldCap)
	require.Equal(t, 15, d1.NewCap)
	require.Equal(t, 15, state.effectiveConcurrency(21, 30, now.Add(2*time.Second)))

	// Immediate burst within the 5s decrease cooldown does NOT collapse straight to 1.
	for i := 0; i < 6; i++ {
		d := state.recordTransient429(21, 30, now.Add(3*time.Second))
		require.False(t, d.CapChanged)
	}
	require.Equal(t, 15, state.effectiveConcurrency(21, 30, now.Add(3*time.Second)))

	// After 5s decrease cooldown, another burst halves 15 -> 7 -> 3 -> 1.
	t2 := now.Add(2*time.Second + openAIOAuth429AIMDDecreaseCooldown)
	d2 := state.recordTransient429(21, 30, t2)
	require.True(t, d2.CapChanged)
	require.Equal(t, 7, d2.NewCap)

	t3 := t2.Add(openAIOAuth429AIMDDecreaseCooldown)
	state.recordTransient429(21, 30, t3)
	state.recordTransient429(21, 30, t3)
	d3 := state.recordTransient429(21, 30, t3)
	require.True(t, d3.CapChanged)
	require.Equal(t, 3, d3.NewCap)

	t4 := t3.Add(openAIOAuth429AIMDDecreaseCooldown)
	state.recordTransient429(21, 30, t4)
	state.recordTransient429(21, 30, t4)
	d4 := state.recordTransient429(21, 30, t4)
	require.True(t, d4.CapChanged)
	require.Equal(t, 1, d4.NewCap)
	require.Equal(t, 1, state.effectiveConcurrency(21, 30, t4))
}

func TestOpenAIOAuth429AIMD_ExponentialBackoffAndAdditiveRecovery(t *testing.T) {
	state := newOpenAIOAuth429AIMDState(16)
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	// Account configured at concurrency 2 immediately enters progressive backoff
	// on repeated 429 bursts (10s -> 30s -> 60s -> 180s -> 300s).
	for i, want := range openAIOAuth429AIMDBackoffSteps {
		state.recordTransient429(402, 2, now)
		state.recordTransient429(402, 2, now)
		d := state.recordTransient429(402, 2, now)
		require.True(t, d.Blocked, "step %d", i)
		require.Equal(t, want, d.Cooldown, "step %d", i)
		require.Equal(t, i+1, d.BackoffStep)
		require.True(t, state.isBlocked(402, now.Add(want-time.Millisecond)))
		require.False(t, state.isBlocked(402, now.Add(want)))
		now = now.Add(want + time.Second)
	}

	// 3 consecutive successes reset backoff level back to step 1 (10s).
	for i := 0; i < openAIOAuth429AIMDBackoffResetSuccess; i++ {
		state.recordSuccess(402, 2, now)
	}
	state.recordTransient429(402, 2, now)
	state.recordTransient429(402, 2, now)
	dReset := state.recordTransient429(402, 2, now)
	require.True(t, dReset.Blocked)
	require.Equal(t, openAIOAuth429AIMDBackoffSteps[0], dReset.Cooldown)

	// Additive increase: 4 -> 2, then +1 per 5 consecutive successes spaced by 10s.
	tRec := now.Add(time.Minute)
	for i := 0; i < openAIOAuth429AIMDMinThrottleCount; i++ {
		state.recordTransient429(77, 4, tRec)
	}
	require.Equal(t, 2, state.effectiveConcurrency(77, 4, tRec))

	for i := 0; i < openAIOAuth429AIMDSuccessesPerStep-1; i++ {
		require.False(t, state.recordSuccess(77, 4, tRec.Add(time.Second)).CapChanged)
	}
	dUp1 := state.recordSuccess(77, 4, tRec.Add(2*time.Second))
	require.True(t, dUp1.CapChanged)
	require.Equal(t, 3, dUp1.NewCap)
	require.Equal(t, 3, state.effectiveConcurrency(77, 4, tRec.Add(2*time.Second)))

	// Successes within 10s increase interval do not jump immediately.
	for i := 0; i < openAIOAuth429AIMDSuccessesPerStep; i++ {
		require.False(t, state.recordSuccess(77, 4, tRec.Add(5*time.Second)).CapChanged)
	}
	require.Equal(t, 3, state.effectiveConcurrency(77, 4, tRec.Add(5*time.Second)))

	// Once 10s has elapsed, the next success reaches configured cap 4 and cleans up entry.
	dUp2 := state.recordSuccess(77, 4, tRec.Add(2*time.Second+openAIOAuth429AIMDIncreaseInterval))
	require.True(t, dUp2.CapChanged)
	require.Equal(t, 4, dUp2.NewCap)
	require.Equal(t, 4, state.effectiveConcurrency(77, 4, tRec.Add(20*time.Second)))
}

func TestOpenAIGatewayService_OAuth429AIMDIntegration(t *testing.T) {
	svc := &OpenAIGatewayService{}
	acct := &Account{
		ID:          21,
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 30,
	}
	transientBody := []byte(`{"error":{"type":"rate_limit_error","message":"Rate limit exceeded"}}`)

	// Non-OAuth and shadow accounts are untouched.
	apiKeyAcct := &Account{ID: 99, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Concurrency: 30}
	require.Equal(t, 30, svc.EffectiveOpenAIAccountConcurrency(apiKeyAcct))

	// 3 transient 429s halve concurrency 30 -> 15 without DB writes.
	for i := 0; i < openAIOAuth429AIMDMinThrottleCount; i++ {
		svc.markOpenAIOAuth429RateLimited(context.Background(), acct, http.Header{}, transientBody)
	}
	require.Equal(t, 15, svc.EffectiveOpenAIAccountConcurrency(acct))
	require.False(t, svc.isOpenAIAccountRequestRuntimeBlocked(acct, "gpt-5.4", false))

	// Low-concurrency account hitting 3 transient 429s trips in-memory backoff:
	// runtime-blocked even with empty DB cooldown fields, and stops same-account retry.
	lowAcct := &Account{
		ID:          402,
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 2,
	}
	for i := 0; i < openAIOAuth429AIMDMinThrottleCount; i++ {
		svc.markOpenAIOAuth429RateLimited(context.Background(), lowAcct, http.Header{}, transientBody)
	}
	require.True(t, svc.isOpenAIAccountRequestRuntimeBlocked(lowAcct, "gpt-5.4", false))
	require.False(t, svc.shouldRetryOpenAIOAuth429OnSameAccountWithResponse(lowAcct, http.StatusTooManyRequests, false, http.Header{}, transientBody))

	// ClearAccountSchedulingBlock resets both cap and backoff.
	svc.ClearAccountSchedulingBlock(acct.ID)
	svc.ClearAccountSchedulingBlock(lowAcct.ID)
	require.Equal(t, 30, svc.EffectiveOpenAIAccountConcurrency(acct))
	require.False(t, svc.isOpenAIAccountRequestRuntimeBlocked(lowAcct, "gpt-5.4", false))
}

func TestOpenAIOAuth429AIMD_ConcurrentRaceSafety(t *testing.T) {
	state := newOpenAIOAuth429AIMDState(64)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			now := time.Now()
			for i := 0; i < 200; i++ {
				id := int64((worker*13 + i) % 80)
				if i%3 == 0 {
					state.recordTransient429(id, 30, now.Add(time.Duration(i)*time.Second))
				} else {
					state.recordSuccess(id, 30, now.Add(time.Duration(i)*time.Second))
				}
				_ = state.effectiveConcurrency(id, 30, now.Add(time.Duration(i)*time.Second))
				_ = state.isBlocked(id, now.Add(time.Duration(i)*time.Second))
			}
		}(g)
	}
	wg.Wait()
}
