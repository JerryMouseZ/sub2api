//go:build unit

package service

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type spyInflightReleaseCache struct {
	released atomic.Int64
}

func (s *spyInflightReleaseCache) ReserveInflightBalance(context.Context, int64, string, float64, float64, time.Duration) (bool, float64, error) {
	return true, 0, nil
}
func (s *spyInflightReleaseCache) ReleaseInflightBalance(context.Context, int64, string) error {
	s.released.Add(1)
	return nil
}
func (s *spyInflightReleaseCache) GetInflightBalance(context.Context, int64) (float64, error) {
	return 0, nil
}

type gatedAsyncWalletJournal struct {
	nextID       atomic.Int64
	applyStarted chan struct{}
	applyGate    chan struct{}
	applyErr     error
	applyCalls   atomic.Int64
	ackedCount   atomic.Int64
}

func (g *gatedAsyncWalletJournal) PersistWalletBatch(_ context.Context, ops []WalletMutation) ([]WalletMutationResult, error) {
	res := make([]WalletMutationResult, len(ops))
	for i, op := range ops {
		if op.Insert != nil {
			res[i] = WalletMutationResult{ID: g.nextID.Add(1), Changed: true}
		} else {
			if op.State == outboxDone {
				g.ackedCount.Add(1)
			}
			res[i] = WalletMutationResult{ID: op.ID, Changed: true}
		}
	}
	return res, nil
}

func (g *gatedAsyncWalletJournal) ClaimWalletBatch(context.Context, int) ([]WalletTicket, error) {
	return nil, nil
}

func (g *gatedAsyncWalletJournal) WalletBacklog(context.Context) (int64, int64, error) {
	return 0, 0, nil
}

func (g *gatedAsyncWalletJournal) Close() error { return nil }

func (g *gatedAsyncWalletJournal) ApplyUsage(ctx context.Context, cmd *UsageBillingCommand, u *UsageLog) (*UsageBillingRecovery, error) {
	if g.applyCalls.Add(1) == 1 && g.applyStarted != nil {
		close(g.applyStarted)
	}
	if g.applyGate != nil {
		select {
		case <-g.applyGate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if g.applyErr != nil {
		return nil, g.applyErr
	}
	return &UsageBillingRecovery{
		Event:   UsageBillingEvent{Version: 1, Command: *cmd, Usage: *u},
		Result:  UsageBillingApplyResult{Applied: true},
		Settled: true,
	}, nil
}

func TestUpstreamUsageBillingLanes_ApplyUsageAsyncStagesBeforeReturnAndDrainsOnClose(t *testing.T) {
	store := &gatedAsyncWalletJournal{
		applyStarted: make(chan struct{}),
		applyGate:    make(chan struct{}),
	}
	pgOutbox, err := openWalletJournal(store)
	require.NoError(t, err)

	lanes := &upstreamUsageBillingLanes{
		UsageSettlementRepository: store,
		primary:                   pgOutbox,
	}

	quoted := 0.12
	cmd := &UsageBillingCommand{
		RequestID:          "req-async-1",
		APIKeyID:           10,
		UserID:             2,
		AccountID:          3,
		RequestFingerprint: "fp-async-1",
		BillingType:        BillingTypeBalance,
		BalanceCost:        QuantizeUsageBillingAmount(quoted),
		QuotedActualCost:   &quoted,
	}
	usage := &UsageLog{
		RequestID:  "req-async-1",
		APIKeyID:   10,
		UserID:     2,
		AccountID:  3,
		ActualCost: quoted,
		CreatedAt:  time.Now().UTC(),
	}

	spy := &spyInflightReleaseCache{}
	res := &InflightReservation{cache: spy, userID: 2, requestID: "req-async-1", amount: 0.12}
	res.refs.Store(1)

	var settled atomic.Bool
	settledCh := make(chan struct{})
	ctx := WithAsyncDurableWalletSettlement(WithInflightReservation(context.Background(), res))

	rec, queued, err := lanes.ApplyUsageAsync(ctx, cmd, usage, func(_ context.Context, r *UsageBillingRecovery, settleErr error) {
		if settleErr == nil && r != nil && r.Settled {
			settled.Store(true)
		}
		close(settledCh)
	})
	require.NoError(t, err)
	require.True(t, queued, "expected async handoff after durable PG stage")
	require.Nil(t, rec)

	// Handler finishes immediately; reservation must remain held until async settlement completes.
	res.HandlerDone()
	require.Equal(t, int64(0), spy.released.Load(), "inflight reservation must not release before async settlement finishes")

	// Durable stage must already be persisted while settlement is still blocked on applyGate.
	require.Equal(t, uint64(1), pgOutbox.staged.Load())
	select {
	case <-store.applyStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("async settlement worker did not start ApplyUsage")
	}
	require.False(t, settled.Load(), "settlement must not have completed while applyGate is closed")

	// Unblock settlement and ensure close() cleanly drains both settlement and ACK.
	close(store.applyGate)
	select {
	case <-settledCh:
	case <-time.After(2 * time.Second):
		t.Fatal("onSettled callback did not fire")
	}
	require.True(t, settled.Load())
	require.NoError(t, pgOutbox.close())
	require.Equal(t, int64(1), store.ackedCount.Load())
	require.Equal(t, int64(1), spy.released.Load(), "inflight reservation must release once after async settlement")
}

func TestUpstreamUsageBillingLanes_ApplyUsageAsyncHoldsInflightOnSettlementError(t *testing.T) {
	store := &gatedAsyncWalletJournal{
		applyErr: errors.New("transient pg error"),
	}
	pgOutbox, err := openWalletJournal(store)
	require.NoError(t, err)

	lanes := &upstreamUsageBillingLanes{
		UsageSettlementRepository: store,
		primary:                   pgOutbox,
	}

	quoted := 0.12
	cmd := &UsageBillingCommand{
		RequestID:          "req-async-err-1",
		APIKeyID:           10,
		UserID:             2,
		AccountID:          3,
		RequestFingerprint: "fp-async-err-1",
		BillingType:        BillingTypeBalance,
		BalanceCost:        QuantizeUsageBillingAmount(quoted),
		QuotedActualCost:   &quoted,
	}
	usage := &UsageLog{
		RequestID:  "req-async-err-1",
		APIKeyID:   10,
		UserID:     2,
		AccountID:  3,
		ActualCost: quoted,
		CreatedAt:  time.Now().UTC(),
	}

	spy := &spyInflightReleaseCache{}
	res := &InflightReservation{cache: spy, userID: 2, requestID: "req-async-err-1", amount: 0.12}
	res.refs.Store(1)

	doneCh := make(chan struct{})
	ctx := WithAsyncDurableWalletSettlement(WithInflightReservation(context.Background(), res))
	_, queued, err := lanes.ApplyUsageAsync(ctx, cmd, usage, func(_ context.Context, _ *UsageBillingRecovery, _ error) {
		close(doneCh)
	})
	require.NoError(t, err)
	require.True(t, queued)
	res.HandlerDone()

	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("onSettled did not fire on error")
	}
	require.NoError(t, pgOutbox.close())
	require.Equal(t, int64(0), spy.released.Load(), "failed async settlement must hold inflight reservation until expiry")
}
