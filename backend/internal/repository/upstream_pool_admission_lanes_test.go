package repository

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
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

func TestUpstreamPoolAdmissionConfigLock(t *testing.T) {
	repo, mock := turnReadFixture(t)
	const query = `^SELECT concurrency, upstream_pool_id, upstream_pool_concurrency FROM account_admission_config WHERE account_id=\$1 AND deleted_at IS NULL FOR SHARE$`
	columns := []string{"concurrency", "upstream_pool_id", "upstream_pool_concurrency"}
	mock.ExpectBegin()
	mock.ExpectQuery(query).WithArgs(7).WillReturnRows(sqlmock.NewRows(columns).AddRow(3, 8, 5)).RowsWillBeClosed()
	mock.ExpectCommit()
	var got *service.Account
	require.NoError(t, repo.WithUpstreamPoolAdmission(t.Context(), 7, func(a *service.Account) error {
		got = a
		return nil
	}))
	require.NotNil(t, got)
	require.Equal(t, int64(7), got.ID)
	require.Equal(t, 3, got.Concurrency)
	require.Equal(t, map[string]any{"upstream_pool_id": 8, "upstream_pool_concurrency": 5}, got.Extra)

	mock.ExpectBegin()
	mock.ExpectQuery(query).WithArgs(7).WillReturnRows(sqlmock.NewRows(columns)).RowsWillBeClosed()
	mock.ExpectRollback()
	err := repo.WithUpstreamPoolAdmission(t.Context(), 7, func(*service.Account) error {
		return errors.New("admitted without a live configuration")
	})
	require.ErrorIs(t, err, service.ErrAccountNotFound)
}

func TestUpstreamPoolAdmissionBlockedCallback(t *testing.T) {
	for _, n := range []int{1, 32, 4096} {
		t.Run(fmt.Sprintf("pending=%d", n), func(t *testing.T) {
			var lanes upstreamPoolAdmissionLanes
			var locks atomic.Int32
			lock := func(_ context.Context, id int64, f func(*service.Account) error) error {
				return f(&service.Account{ID: id, Concurrency: int(locks.Add(1))})
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			entered, release := make(chan struct{}), make(chan struct{})
			results := make(chan error, n+1)
			go func() {
				results <- lanes.apply(ctx, 1, lock, func(*service.Account) error {
					close(entered)
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			checkFresh := func(a *service.Account) error {
				if a.Concurrency <= 1 {
					return errors.New("joined a sealed cohort")
				}
				return nil
			}
			for range n {
				go func() { results <- lanes.apply(ctx, 1, lock, checkFresh) }()
			}
			require.Eventually(t, func() bool {
				lanes.mu.Lock()
				defer lanes.mu.Unlock()
				return len(lanes.active[1]) == n
			}, 5*time.Second, time.Millisecond)
			require.Equal(t, int32(1), locks.Load())
			if n == upstreamAdmissionPendingLimit {
				require.ErrorIs(t, lanes.apply(ctx, 1, lock, checkFresh), errUpstreamAdmissionQueueFull)
			}
			close(release)
			for range n + 1 {
				select {
				case err := <-results:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			require.EqualValues(t, 1+(n+upstreamAdmissionBatchLimit-1)/upstreamAdmissionBatchLimit, locks.Load())
			require.Eventually(t, func() bool {
				lanes.mu.Lock()
				defer lanes.mu.Unlock()
				return lanes.total == 0 && len(lanes.active) == 0 && len(lanes.permits) == 0
			}, time.Second, time.Millisecond)
		})
	}
}

func TestUpstreamPoolAdmissionCanceledNoAllocations(t *testing.T) {
	var lanes upstreamPoolAdmissionLanes
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var err error
	allocs := testing.AllocsPerRun(1000, func() {
		err = lanes.apply(ctx, 1, nil, nil)
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, allocs)
	require.Nil(t, lanes.active)
}

func BenchmarkUpstreamPoolAdmission(b *testing.B) {
	var lanes upstreamPoolAdmissionLanes
	ctx, cancel := context.WithCancel(b.Context())
	cancel()
	b.Run("canceled", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := lanes.apply(ctx, 1, nil, nil); err != context.Canceled {
				b.Fatal(err)
			}
		}
	})
	account := &service.Account{ID: 1, Concurrency: 3, Extra: map[string]any{"upstream_pool_id": 7, "upstream_pool_concurrency": 5}}
	lock := func(_ context.Context, _ int64, f func(*service.Account) error) error { return f(account) }
	callback := func(*service.Account) error { return nil }
	for _, n := range []int{1, 32, 4096} {
		b.Run(fmt.Sprintf("callers=%d", n), func(b *testing.B) {
			var lanes upstreamPoolAdmissionLanes
			var wg sync.WaitGroup
			ctx := b.Context()
			b.ReportAllocs()
			for i := range min(n, b.N) {
				wg.Go(func() {
					for j := i; j < b.N; j += n {
						if err := lanes.apply(ctx, 1, lock, callback); err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
		})
	}
}
