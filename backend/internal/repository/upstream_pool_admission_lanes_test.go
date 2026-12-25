package repository

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestUpstreamAdmissionCohortsKeepFreshLockAndIndependentResults(t *testing.T) {
	var l upstreamPoolAdmissionLanes
	var generations atomic.Int32
	entered, resume := make(chan struct{}), make(chan struct{})
	var running atomic.Bool
	var wantCommitFailure = errors.New("commit failed")
	lock := func(ctx context.Context, id int64, f func(*service.Account) error) error {
		n := generations.Add(1)
		if n == 1 {
			close(entered)
			select {
			case <-resume:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		running.Store(true)
		err := f(&service.Account{ID: id, Concurrency: int(n), Extra: map[string]any{"upstream_pool_id": int(n)}})
		running.Store(false)
		if n == 3 {
			return wantCommitFailure
		}
		return err
	}
	first := make(chan error, 1)
	go func() {
		first <- l.apply(t.Context(), 7, lock, func(a *service.Account) error {
			if a.Concurrency != 1 || !running.Load() {
				return errors.New("first cohort")
			}
			return nil
		})
	}()
	<-entered
	var wg sync.WaitGroup
	const n = 16
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = l.apply(t.Context(), 7, lock, func(a *service.Account) error {
				if a.Concurrency != 2 || a.Extra["upstream_pool_id"] != 2 || !running.Load() {
					return errors.New("stale or shared account")
				}
				a.Extra["upstream_pool_id"] = 999
				if i == 0 {
					return errors.New("individual rejection")
				}
				return nil
			})
		}(i)
	}
	require.Eventually(t, func() bool { l.mu.Lock(); defer l.mu.Unlock(); return len(l.active[7]) == n }, time.Second, time.Millisecond)
	cancelCtx, cancel := context.WithCancel(t.Context())
	canceled := make(chan error, 1)
	var called atomic.Bool
	go func() {
		canceled <- l.apply(cancelCtx, 7, lock, func(*service.Account) error { called.Store(true); return nil })
	}()
	require.Eventually(t, func() bool { l.mu.Lock(); defer l.mu.Unlock(); return len(l.active[7]) == n+1 }, time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-canceled, context.Canceled)
	require.False(t, called.Load())
	close(resume)
	require.NoError(t, <-first)
	wg.Wait()
	require.Equal(t, int32(2), generations.Load())
	require.ErrorContains(t, errs[0], "individual rejection")
	for _, err := range errs[1:] {
		require.NoError(t, err)
	}
	require.ErrorIs(t, l.apply(t.Context(), 7, lock, func(a *service.Account) error {
		require.Equal(t, 3, a.Concurrency)
		return nil
	}), wantCommitFailure)
}

func TestUpstreamAdmissionCancellationWaitsForOwnedCallback(t *testing.T) {
	var l upstreamPoolAdmissionLanes
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started, finish := make(chan struct{}), make(chan struct{})
	res := make(chan error, 1)
	lock := func(_ context.Context, id int64, f func(*service.Account) error) error {
		return f(&service.Account{ID: id})
	}
	go func() {
		res <- l.apply(ctx, 9, lock, func(*service.Account) error { close(started); <-finish; return nil })
	}()
	<-started
	cancel()
	select {
	case <-res:
		t.Fatal("returned while callback owned admission")
	case <-time.After(15 * time.Millisecond):
	}
	close(finish)
	require.ErrorIs(t, <-res, context.Canceled)
}
