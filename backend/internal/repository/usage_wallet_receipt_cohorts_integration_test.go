//go:build integration

package repository

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestWalletReceiptCohortsRealMergeAccounting(t *testing.T) {
	r, base, usage, client := durableBillingFixture(t)
	ctx := t.Context()
	r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
	other := mustCreateUser(t, client, &service.User{Email: uuid.NewString() + "@example.com", PasswordHash: "hash", Balance: 100})
	otherKey := mustCreateApiKey(t, client, &service.APIKey{UserID: other.ID, Key: "sk-mock-" + uuid.NewString(), Name: "cohort-other", Quota: 100})
	j, err := r.OpenWalletJournal(walletFixtureConfig(t, r))
	require.NoError(t, err)
	defer j.Close()
	pg := j.(*postgresWalletJournal)
	quote := 0.000078125
	makeCall := func(id string, owner bool) *walletSettlementCall {
		c, u := base, usage
		c.RequestID, c.RequestFingerprint, u.RequestID = id, "", id
		c.QuotedActualCost, c.BalanceCost, c.APIKeyQuotaCost = &quote, quote, quote
		if owner {
			c.UserID, c.APIKeyID, u.UserID, u.APIKeyID = other.ID, otherKey.ID, other.ID, otherKey.ID
		}
		c.Normalize()
		u.ActualCost, u.TotalCost = c.BalanceCost, c.BalanceCost
		return &walletSettlementCall{ctx: ctx, cmd: &c, usage: &u}
	}
	_, err = r.db.ExecContext(ctx, `ALTER TABLE usage_logs ADD CONSTRAINT cohort_bad CHECK (request_id<>'cohort-bad')`)
	require.NoError(t, err)
	held, err := r.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer held.Rollback()
	_, err = held.ExecContext(ctx, "SELECT id FROM api_keys WHERE id=$1 FOR UPDATE", base.APIKeyID)
	require.NoError(t, err)
	first := makeCall("cohort-first", false)
	var wg sync.WaitGroup
	submit := func(c *walletSettlementCall) {
		wg.Add(1)
		go func() { defer wg.Done(); c.receipt, c.err = pg.ApplyUsage(c.ctx, c.cmd, c.usage) }()
	}
	submit(first)
	queueState := func(active, n int) bool {
		pg.batches.mu.Lock()
		defer pg.batches.mu.Unlock()
		o := pg.batches.owners[base.UserID]
		return o != nil && o.active == active && len(o.queue) == n
	}
	require.Eventually(t, func() bool { return queueState(1, 0) }, 2*time.Second, time.Millisecond)
	// Other wallet has a different key row and must complete while the
	// first wallet's actual PostgreSQL quota update waits.
	b := makeCall("cohort-other", true)
	otherCtx, stop := context.WithTimeout(ctx, 3*time.Second)
	b.receipt, b.err = pg.ApplyUsage(otherCtx, b.cmd, b.usage)
	stop()
	require.NoError(t, b.err)
	require.True(t, b.receipt.Settled && b.receipt.Result.BalanceQueued)
	const n = 20
	calls := make([]*walletSettlementCall, n)
	for i := range calls {
		id := fmt.Sprintf("cohort-%d", i)
		if i == 0 {
			id = "cohort-bad"
		}
		calls[i] = makeCall(id, false)
		submit(calls[i])
	}
	require.Eventually(t, func() bool { return queueState(1, n) }, 2*time.Second, time.Millisecond)
	canceled := makeCall("cohort-canceled", false)
	cctx, cancel := context.WithCancel(ctx)
	canceled.ctx = cctx
	submit(canceled)
	require.Eventually(t, func() bool { return queueState(1, n+1) }, 2*time.Second, time.Millisecond)
	cancel()
	require.Eventually(t, func() bool { return queueState(1, n) }, 2*time.Second, time.Millisecond)
	require.NoError(t, held.Rollback())
	wg.Wait()
	require.NoError(t, first.err)
	require.True(t, first.receipt.Result.BalanceQueued)
	require.Error(t, calls[0].err)
	require.Nil(t, calls[0].receipt)
	require.ErrorIs(t, canceled.err, context.Canceled)
	require.Nil(t, canceled.receipt)
	for _, c := range calls[1:] {
		require.NoError(t, c.err)
		require.True(t, c.receipt.Settled && c.receipt.Result.BalanceQueued && c.receipt.Result.Applied)
	}
	// Replay a valid receipt; same fingerprint returns canonical usage
	// without an additional balance settlement or quota update.
	replay, err := pg.ApplyUsage(ctx, calls[1].cmd, calls[1].usage)
	require.NoError(t, err)
	require.True(t, replay.Settled)
	require.False(t, replay.Result.Applied)
	conflict := *calls[1].cmd
	conflict.RequestFingerprint = "conflict"
	_, err = pg.ApplyUsage(ctx, &conflict, calls[1].usage)
	require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
	var ok bool
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT
	 (SELECT count(*) FROM usage_logs)=$1+1 AND
	 (SELECT count(*) FROM usage_billing_dedup)=$1+1 AND
	 (SELECT count(*) FROM usage_billing_quotes WHERE canonical_actual_cost=0.00007813 AND quoted_actual_cost=0.000078125 AND wallet_debit IS NULL)=$1+1 AND
	 (SELECT sum(event_count) FROM billing_balance_pending WHERE user_id=$2)=$1 AND
	 (SELECT sum(amount_usd) FROM billing_balance_pending WHERE user_id=$2)=$1::numeric*0.00007813 AND
	 (SELECT sum(event_count) FROM billing_balance_pending WHERE user_id=$3)=1 AND
	 (SELECT quota_used FROM api_keys WHERE id=$4)=$1::numeric*0.00007813 AND
	 (SELECT quota_used FROM api_keys WHERE id=$5)=0.00007813`, n, base.UserID, other.ID, base.APIKeyID, otherKey.ID).Scan(&ok))
	require.True(t, ok, "every successful receipt changes independent quota and pending exactly once; corrupt row rolled back")
	_, err = r.FlushBalanceSettlements(ctx)
	require.NoError(t, err)
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT
	 (SELECT balance FROM users WHERE id=$1)=100-$2::numeric*0.00007813 AND
	 (SELECT balance FROM users WHERE id=$3)=100-0.00007813 AND
	 NOT EXISTS(SELECT 1 FROM billing_balance_settlements) AND
	 NOT EXISTS(SELECT 1 FROM billing_balance_pending WHERE event_count>0) AND
	 (SELECT count(*) FROM usage_billing_quotes WHERE wallet_debit=0.00007813)=$2+1`, base.UserID, n, other.ID).Scan(&ok))
	require.True(t, ok, "native deferred flush reconciles both wallets exactly")
}
