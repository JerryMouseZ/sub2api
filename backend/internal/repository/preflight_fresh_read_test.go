package repository

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestPreflightFreshSnapshots(t *testing.T) {
	var g freshPreflightReads[int64]
	var n, balance atomic.Int64
	balance.Store(100)
	started := make(chan int64, 4)
	proceed := make(chan struct{})
	defer close(proceed)
	fetch := func(ctx context.Context, id int64) (int64, error) {
		if id != 10 {
			return id, nil
		}
		v := balance.Load()
		started <- n.Add(1)
		select {
		case <-proceed:
			return v, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	query := func() <-chan int64 {
		result := make(chan int64, 1)
		go func() {
			v, err := g.read(t.Context(), 10, fetch)
			if err != nil {
				v = -999
			}
			result <- v
		}()
		return result
	}
	wait := func(size int) {
		require.Eventually(t, func() bool {
			g.mu.Lock()
			defer g.mu.Unlock()
			b := g.next[10]
			return b != nil && b.size == size
		}, time.Second, time.Millisecond)
	}
	first := query()
	require.EqualValues(t, 1, <-started)
	// The debit occurred AFTER snapshot 1. Every new caller must wait for a
	// future SQL snapshot. An unrelated wallet cannot inherit this value.
	balance.Store(2)
	const N = 32
	followers := make([]<-chan int64, N)
	for i := range followers {
		followers[i] = query()
	}
	wait(N)
	other, err := g.read(t.Context(), 11, fetch)
	require.NoError(t, err)
	require.EqualValues(t, 11, other)
	proceed <- struct{}{}
	require.EqualValues(t, 100, <-first)
	require.EqualValues(t, 2, <-started)
	// The new balance crosses zero AFTER the second group's snapshot. The
	// reservation read cannot reuse the preceding eligibility snapshot.
	balance.Store(-1)
	late := query()
	wait(1)
	proceed <- struct{}{}
	for _, c := range followers {
		require.EqualValues(t, 2, <-c)
	}
	require.EqualValues(t, 3, <-started)
	proceed <- struct{}{}
	require.EqualValues(t, -1, <-late)
}

func TestPreflightFreshReadCancellation(t *testing.T) {
	var g freshPreflightReads[int64]
	var calls atomic.Int64
	var blocked atomic.Bool
	firstStarted := make(chan struct{})
	finishFirst := make(chan struct{})
	defer close(finishFirst)
	groupStarted := make(chan struct{})
	groupAborted := make(chan struct{})
	fetch := func(ctx context.Context, _ int64) (int64, error) {
		switch calls.Add(1) {
		case 1:
			close(firstStarted)
			<-finishFirst
			return 1, nil
		case 2:
			close(groupStarted)
			<-ctx.Done()
			blocked.Store(true)
			close(groupAborted)
			return 0, ctx.Err()
		default:
			return 3, nil
		}
	}
	first := make(chan error, 1)
	go func() { _, e := g.read(t.Context(), 9, fetch); first <- e }()
	<-firstStarted
	waiters := make([]chan error, 3)
	cancels := make([]context.CancelFunc, 3)
	for i := range waiters {
		ctx, cancel := context.WithCancel(t.Context())
		cancels[i] = cancel
		ch := make(chan error, 1)
		waiters[i] = ch
		go func() { _, e := g.read(ctx, 9, fetch); ch <- e }()
	}
	require.Eventually(t, func() bool { g.mu.Lock(); defer g.mu.Unlock(); b := g.next[9]; return b != nil && b.size == 3 }, time.Second, time.Millisecond)
	cancels[0]()
	require.ErrorIs(t, <-waiters[0], context.Canceled)
	finishFirst <- struct{}{}
	require.NoError(t, <-first)
	<-groupStarted
	cancels[1]()
	require.ErrorIs(t, <-waiters[1], context.Canceled)
	require.False(t, blocked.Load(), "one active waiter still owns the SQL read")
	cancels[2]()
	require.ErrorIs(t, <-waiters[2], context.Canceled)
	select {
	case <-groupAborted:
	case <-time.After(time.Second):
		t.Fatal("abandoned SQL read did not cancel")
	}
	v, e := g.read(t.Context(), 9, fetch)
	require.NoError(t, e)
	require.EqualValues(t, 3, v)
}

func TestPreflightFreshReadOverflowUsesOrdinarySQL(t *testing.T) {
	var g freshPreflightReads[float64]
	g.next = map[int64]*preflightReadGroup[float64]{1: {size: preflightReadPerGroup}}
	var n int
	query := func(context.Context, int64) (float64, error) { n++; return -1.23, nil }
	v, e := g.read(t.Context(), 1, query)
	require.NoError(t, e)
	require.Equal(t, -1.23, v)
	require.Equal(t, 1, n)
}

func TestPreflightEffectiveBalanceAndVersionReadCurrentValues(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	usage := &usageBillingRepository{db: db}
	for _, value := range []float64{100, 0.1, -0.01} {
		mock.ExpectQuery("SELECT u.balance-p.amount,p.events FROM users u .*billing_balance_pending WHERE user_id=").WithArgs(int64(8)).WillReturnRows(sqlmock.NewRows([]string{"available", "events"}).AddRow(value, 1))
		got, err := usage.EffectiveBillingBalance(t.Context(), 8)
		require.NoError(t, err)
		require.Equal(t, value, got)
	}
	user := &contentModerationRepository{db: db}
	for _, version := range []int64{0, 3, 4} {
		mock.ExpectQuery("SELECT COALESCE\\(s.version,0\\) FROM users u LEFT JOIN content_moderation_user_state s ON s.user_id=u.id WHERE u.id=\\$1 AND u.deleted_at IS NULL").WithArgs(int64(8)).WillReturnRows(sqlmock.NewRows([]string{"version"}).AddRow(version))
		got, err := user.GetModerationUserVersion(t.Context(), 8)
		require.NoError(t, err)
		require.Equal(t, version, got)
	}
	mock.ExpectQuery("SELECT COALESCE").WithArgs(int64(8)).WillReturnRows(sqlmock.NewRows([]string{"version"}))
	_, err = user.GetModerationUserVersion(t.Context(), 8)
	require.ErrorIs(t, err, service.ErrUserNotFound)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreflightScopedOrTracedUsesCallerContext(t *testing.T) {
	var g freshPreflightReads[int64]
	// A running query for this ID would make an ordinary read queue.
	g.next = map[int64]*preflightReadGroup[int64]{8: nil}
	for _, own := range []context.Context{
		servertiming.WithCollector(t.Context(), servertiming.New(time.Now())),
		dbent.NewTxContext(t.Context(), &dbent.Tx{}),
		service.WithObserverScope(t.Context(), []int64{}),
		service.WithObserverScope(t.Context(), []int64{1}),
	} {
		ctx, cancel := context.WithTimeout(own, time.Second)
		got, e := g.read(ctx, 8, func(read context.Context, id int64) (int64, error) {
			require.Same(t, ctx, read)
			return id, nil
		})
		cancel()
		require.NoError(t, e)
		require.EqualValues(t, 8, got)
	}
	require.Zero(t, g.queued)
}
