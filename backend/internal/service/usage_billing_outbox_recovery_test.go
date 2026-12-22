//go:build unit

package service

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestUsageOutboxAdmissionDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A writer that cannot accept an operation must not block close forever.
		o := &usageOutbox{}
		o.writer.in = make(chan *outboxWrite, 1)
		o.writer.in <- &outboxWrite{}
		c, u := outboxInput()
		start := time.Now()
		_, err := o.stage(t.Context(), &c, &u)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, outboxWriteTimeout, time.Since(start))
		require.Len(t, o.writer.in, 1)
		require.Zero(t, o.stats().Staged)
	})
}

func TestUsageOutboxHandoffOwnsImmutableSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := &usageOutbox{}
		o.writer.in = make(chan *outboxWrite)
		c, u := outboxInput()
		original := c.RequestID
		done := make(chan error, 1)
		go func() { _, err := o.stage(t.Context(), &c, &u); done <- err }()
		received := <-o.writer.in
		c.RequestID = "other"
		u.RequestID = "other"
		time.Sleep(outboxWriteTimeout + time.Second)
		select {
		case <-done:
			t.Fatal("returned before the writer acknowledged the accepted request")
		default:
		}
		var e outboxEnvelope
		require.NoError(t, json.Unmarshal(received.insert.payload, &e))
		require.Equal(t, original, received.insert.request)
		require.Equal(t, original, e.Usage.RequestID)
		require.Equal(t, original, e.Command.RequestID)
		received.err = context.DeadlineExceeded
		close(received.done)
		require.ErrorIs(t, <-done, context.DeadlineExceeded)
	})
}

func TestUsageOutboxRecoveryBoundedCatchUp(t *testing.T) {
	o := testUsageOutbox(t, t.TempDir())
	const n = outboxBatchLimit + 3
	for i := range n {
		c, u := outboxInput()
		c.RequestID = fmt.Sprintf("backlog-%d", i)
		u.RequestID = c.RequestID
		_, err := o.stage(t.Context(), &c, &u)
		require.NoError(t, err)
	}
	dueNow(t, o)
	var total atomic.Int64
	repo := outboxApply(func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
		total.Add(1)
		return &UsageBillingRecovery{Settled: true}, nil
	})
	before := o.stats().WriteTransactions
	o.recoverBatch(t.Context(), repo, nil, nil)
	require.EqualValues(t, outboxBatchLimit, total.Load())
	require.EqualValues(t, 4, o.stats().WriteTransactions-before)
	require.EqualValues(t, 3, o.stats().Pending)
	o.recoverBatch(t.Context(), repo, nil, nil)
	require.EqualValues(t, n, total.Load())
	require.EqualValues(t, n, o.stats().Recovered)
	require.Zero(t, o.stats().Pending)
}
