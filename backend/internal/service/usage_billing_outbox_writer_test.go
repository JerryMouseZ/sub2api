//go:build unit

package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestUsageOutboxBatchConcurrentStageAndAck(t *testing.T) {
	o := testUsageOutbox(t, t.TempDir())
	const n = 2*outboxBatchLimit + 13
	ids := make([]int64, n)
	together := func(work func(int)) {
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range n {
			wg.Go(func() { <-start; work(i) })
		}
		close(start)
		wg.Wait()
	}
	together(func(i int) {
		c, u := outboxInput()
		c.RequestID = fmt.Sprintf("ticket-%d", i)
		u.RequestID = c.RequestID
		var err error
		ids[i], err = o.stage(t.Context(), &c, &u)
		if err != nil {
			t.Errorf("stage %d: %v", i, err)
		}
	})
	var count int
	require.NoError(t, o.db.QueryRow("SELECT count(DISTINCT id) FROM usage_outbox").Scan(&count))
	require.Equal(t, n, count)
	before := o.stats()
	require.Less(t, before.WriteTransactions, uint64(n))
	require.Equal(t, uint64(n), before.Staged)
	together(func(i int) {
		if !o.update(ids[i], outboxDone, 0) {
			t.Errorf("missing ack %d", i)
		}
	})
	after := o.stats()
	require.NoError(t, o.db.QueryRow("SELECT count(*) FROM usage_outbox").Scan(&count))
	require.Zero(t, count)
	require.Zero(t, after.Pending)
	require.Greater(t, after.MaxBatchSize, uint64(1))
	require.LessOrEqual(t, after.MaxBatchSize, uint64(outboxBatchLimit))
	require.Less(t, after.WriteTransactions-before.WriteTransactions, uint64(n))
	require.EqualValues(t, 2*n, after.WriteOperations)
	t.Logf("%d durable writes in %d transactions; largest batch %d", 2*n, after.WriteTransactions, after.MaxBatchSize)
}

func TestUsageOutboxMixedBatchRollbackAndLateAck(t *testing.T) {
	o := testUsageOutbox(t, t.TempDir())
	c, u := outboxInput()
	old, err := o.stage(t.Context(), &c, &u)
	require.NoError(t, err)
	row := dueNow(t, o)[0]
	_, err = o.db.Exec(`CREATE TRIGGER fail_stage BEFORE INSERT ON usage_outbox WHEN NEW.request_id='fail' BEGIN SELECT RAISE(ABORT,'synthetic failure'); END`)
	require.NoError(t, err)
	bad := row
	bad.request = "fail"
	before := o.stats()
	require.Error(t, o.commitWrites([]*outboxWrite{outboxTransition(old, outboxDone, 0), {insert: &bad}}))
	require.Equal(t, before, o.stats())
	require.Equal(t, old, dueNow(t, o)[0].id)
	stale := outboxTransition(old, outboxDone, 0)
	insert := &outboxWrite{insert: &row}
	dup := &outboxWrite{insert: &row}
	conflicting := row
	conflicting.fingerprint = "other"
	conflict := &outboxWrite{insert: &conflicting}
	first := outboxTransition(old, outboxDone, 0)
	twice := outboxTransition(old, outboxDone, 0)
	require.NoError(t, o.commitWrites([]*outboxWrite{first, twice, insert, stale, dup, conflict}))
	require.True(t, first.changed)
	require.False(t, twice.changed)
	require.False(t, stale.changed)
	require.ErrorIs(t, dup.err, ErrUsageBillingOutcomeUnknown)
	require.ErrorIs(t, conflict.err, ErrUsageBillingRequestConflict)
	require.Greater(t, insert.id, old)
	require.Equal(t, insert.id, dueNow(t, o)[0].id)
	require.EqualValues(t, 1, o.stats().Pending)
}

func TestUsageOutboxBatchShutdownCompletesAcceptedWork(t *testing.T) {
	dir := t.TempDir()
	o := testUsageOutbox(t, dir)
	c, u := outboxInput()
	id, err := o.stage(t.Context(), &c, &u)
	require.NoError(t, err)
	x := outboxTransition(id, outboxDone, 0)
	x.done = make(chan struct{})
	o.writer.in <- x // accepted immediately before shutdown
	require.NoError(t, o.close())
	select {
	case <-x.done:
		require.NoError(t, x.err)
		require.True(t, x.changed)
	default:
		t.Fatal("writer closed before confirming its accepted batch")
	}
	_, err = o.stage(context.Background(), &c, &u)
	require.True(t, errors.Is(err, sql.ErrConnDone))
	fresh := testUsageOutbox(t, dir)
	require.Empty(t, dueNow(t, fresh))
}

func TestUsageOutboxRecoveryCommitsAcksTogether(t *testing.T) {
	o := testUsageOutbox(t, t.TempDir())
	for i := range 8 {
		c, u := outboxInput()
		c.RequestID = fmt.Sprint(i)
		u.RequestID = c.RequestID
		_, err := o.stage(t.Context(), &c, &u)
		require.NoError(t, err)
	}
	require.Len(t, dueNow(t, o), 8)
	before := o.stats()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	o.recoverBatch(ctx, outboxApply(func(_ context.Context, c *UsageBillingCommand, _ *UsageLog) (*UsageBillingRecovery, error) {
		if c.RequestID == "1" {
			return nil, ErrUsageBillingRequestConflict
		}
		if c.RequestID == "2" {
			return nil, sql.ErrConnDone
		}
		return &UsageBillingRecovery{Settled: true}, nil
	}), nil, nil)
	after := o.stats()
	require.EqualValues(t, 1, after.WriteTransactions-before.WriteTransactions)
	require.EqualValues(t, 6, after.Recovered)
	require.EqualValues(t, 1, after.Blocked)
	require.EqualValues(t, 1, after.Pending)
	require.EqualValues(t, 1, after.RetryErrors)
	rows := dueNow(t, o)
	require.Len(t, rows, 1)
	require.Equal(t, "2", rows[0].request)
}
