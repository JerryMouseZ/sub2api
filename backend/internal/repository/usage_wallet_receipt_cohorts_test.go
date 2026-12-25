package repository

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func walletCohortTestCall(ctx context.Context, owner int64) *walletSettlementCall {
	return &walletSettlementCall{ctx: ctx, cmd: &service.UsageBillingCommand{UserID: owner}}
}

func TestWalletReceiptCohortsPreferBacklogAndIsolateWallets(t *testing.T) {
	var b walletSettlementBatches
	firstStart, firstRelease := make(chan struct{}), make(chan struct{})
	var aBatches atomic.Int32
	var aCount atomic.Int32
	settle := func(calls []*walletSettlementCall) {
		if len(calls) == 0 {
			return
		}
		if calls[0].cmd.UserID == 1 {
			n := aBatches.Add(1)
			if n == 1 {
				close(firstStart)
				<-firstRelease
			}
			aCount.Add(int32(len(calls)))
		}
		for _, c := range calls {
			c.receipt = &service.UsageBillingRecovery{Settled: true}
		}
	}
	first := walletCohortTestCall(t.Context(), 1)
	firstDone := make(chan struct{})
	go func() { b.submitWith(2, settle, first); close(firstDone) }()
	<-firstStart
	const n = 16
	var wg sync.WaitGroup
	calls := make([]*walletSettlementCall, n)
	for i := range n {
		calls[i] = walletCohortTestCall(t.Context(), 1)
		wg.Add(1)
		go func(i int) { defer wg.Done(); b.submitWith(2, settle, calls[i]) }(i)
	}
	queueLen := func(want int) bool { b.mu.Lock(); defer b.mu.Unlock(); return len(b.owners[1].queue) == want }
	require.Eventually(t, func() bool { return queueLen(n) }, time.Second, time.Millisecond)
	cctx, cancel := context.WithCancel(t.Context())
	canceled := walletCohortTestCall(cctx, 1)
	cancelDone := make(chan struct{})
	go func() { b.submitWith(2, settle, canceled); close(cancelDone) }()
	require.Eventually(t, func() bool { return queueLen(n + 1) }, time.Second, time.Millisecond)
	cancel()
	<-cancelDone
	require.ErrorIs(t, canceled.err, context.Canceled)
	require.Nil(t, canceled.receipt)

	// A wallet blocked in its financial transaction must not take both
	// dispatch workers while its own next cohort is still small.
	other := walletCohortTestCall(t.Context(), 2)
	otherDone := make(chan struct{})
	go func() { b.submitWith(2, settle, other); close(otherDone) }()
	select {
	case <-otherDone:
	case <-time.After(time.Second):
		t.Fatal("other wallet starved")
	}
	require.NotNil(t, other.receipt)
	require.Equal(t, int32(1), aBatches.Load())
	close(firstRelease)
	<-firstDone
	wg.Wait()
	require.Equal(t, int32(2), aBatches.Load())
	require.Equal(t, int32(n+1), aCount.Load())
	for _, c := range calls {
		require.NoError(t, c.err)
		require.NotNil(t, c.receipt)
	}
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.total == 0 && b.workers == 0 && len(b.owners) == 0 && len(b.ready) == 0
	}, time.Second, time.Millisecond)
}

func TestWalletReceiptCohortsLimitParallelAndJoinClaimedCancellation(t *testing.T) {
	var b walletSettlementBatches
	started := make(chan int, 3)
	release := make(chan struct{})
	var active, maxActive atomic.Int32
	settle := func(calls []*walletSettlementCall) {
		if len(calls) == 0 {
			return
		}
		n := active.Add(1)
		for prev := maxActive.Load(); n > prev && !maxActive.CompareAndSwap(prev, n); prev = maxActive.Load() {
		}
		defer active.Add(-1)
		started <- len(calls)
		<-release
		for _, c := range calls {
			c.receipt = &service.UsageBillingRecovery{Settled: true}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := walletCohortTestCall(ctx, 1)
	firstDone := make(chan struct{})
	go func() { b.submitWith(4, settle, first); close(firstDone) }()
	require.Equal(t, 1, <-started)
	var wg sync.WaitGroup
	for range walletReceiptBatchLimit * 2 {
		wg.Add(1)
		go func() { defer wg.Done(); b.submitWith(4, settle, walletCohortTestCall(t.Context(), 1)) }()
	}
	select {
	case n := <-started:
		require.Equal(t, walletReceiptBatchLimit, n)
	case <-time.After(time.Second):
		t.Fatal("full backlog did not start second worker")
	}
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		o := b.owners[1]
		return o.active == walletReceiptOwnerParallelism && len(o.queue) == walletReceiptBatchLimit
	}, time.Second, time.Millisecond)
	cancel()
	select {
	case <-firstDone:
		t.Fatal("returned while settlement still owned command")
	case <-time.After(10 * time.Millisecond):
	}
	close(release)
	<-firstDone
	wg.Wait()
	require.Equal(t, int32(walletReceiptOwnerParallelism), maxActive.Load())
	// Cancellation after commit does not turn an already-settled receipt
	// into a failed attempt or a new debit.
	require.NoError(t, first.err)
	require.NotNil(t, first.receipt)
}

func TestWalletReceiptCohortBoundsAndPanic(t *testing.T) {
	var b walletSettlementBatches
	b.total = walletReceiptTotalLimit
	call := walletCohortTestCall(t.Context(), 1)
	b.submitWith(1, func([]*walletSettlementCall) { t.Error("overload submitted") }, call)
	require.ErrorIs(t, call.err, errStagedBillingQueueFull)
	b.total = 0
	call = walletCohortTestCall(t.Context(), 1)
	b.submitWith(1, func([]*walletSettlementCall) { panic("lost outcome") }, call)
	require.ErrorIs(t, call.err, service.ErrUsageBillingOutcomeUnknown)
	require.Nil(t, call.receipt)
}
