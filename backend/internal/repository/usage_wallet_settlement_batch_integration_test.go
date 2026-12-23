//go:build integration

package repository

import (
	"context"
	"fmt"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func walletBatchFixture(t *testing.T) (*usageBillingRepository, func(string) *walletSettlementCall) {
	t.Helper()
	r, cmd, u, _ := durableBillingFixture(t)
	r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
	return r, func(id string) *walletSettlementCall {
		c, log := cmd, u
		quote := 0.000078125
		c.RequestID, log.RequestID = id, id
		c.BalanceCost, c.APIKeyQuotaCost, c.QuotedActualCost = quote, quote, &quote
		c.Normalize()
		log.ActualCost, log.TotalCost = c.BalanceCost, c.BalanceCost
		log.SLAExcluded = true
		log.UserAgent = &id
		return &walletSettlementCall{ctx: t.Context(), cmd: &c, usage: &log}
	}
}

func TestWalletJournalBatchReceiptsOneStatementPerTable(t *testing.T) {
	r, makeCall := walletBatchFixture(t)
	ctx := t.Context()
	j, err := r.OpenWalletJournal(walletFixtureConfig(t, r))
	require.NoError(t, err)
	defer j.Close()
	pg := j.(*postgresWalletJournal)
	require.Equal(t, 32, pg.db.Stats().MaxOpenConnections)
	require.Equal(t, 8, billingSQLLimit(pg.db.Stats().MaxOpenConnections))
	_, err = r.db.ExecContext(ctx, `CREATE TABLE batch_statements(tab text);
		CREATE FUNCTION note_statement() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN INSERT INTO batch_statements VALUES(TG_TABLE_NAME); RETURN NULL; END $$;`)
	require.NoError(t, err)
	for _, table := range []string{"usage_billing_dedup", "usage_billing_quotes", "usage_logs", "billing_balance_settlements", "billing_balance_pending"} {
		_, err = r.db.ExecContext(ctx, "CREATE TRIGGER note_write AFTER INSERT ON "+table+" FOR EACH STATEMENT EXECUTE FUNCTION note_statement()")
		require.NoError(t, err)
	}
	calls := make([]*walletSettlementCall, walletReceiptBatchLimit)
	for i := range calls {
		calls[i] = makeCall(fmt.Sprintf("receipt-%03d", len(calls)-i))
	}
	// Exercise the exact queue used by ApplyUsage, without scheduling-dependent timing.
	pg.settlement.settleWalletCalls(calls)
	seen := map[int64]bool{}
	for _, c := range calls {
		require.NoError(t, c.err)
		require.NotNil(t, c.receipt)
		require.True(t, c.receipt.Settled && c.receipt.Result.BalanceQueued && c.receipt.Result.Applied)
		log := c.receipt.Event.Usage
		require.Equal(t, c.cmd.RequestID, log.RequestID)
		require.Equal(t, c.cmd.RequestID, *log.UserAgent)
		require.True(t, log.SLAExcluded)
		require.Positive(t, log.ID)
		require.False(t, seen[log.ID])
		seen[log.ID] = true
	}
	var ok bool
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT count(*)=5 AND count(DISTINCT tab)=5 FROM batch_statements`).Scan(&ok))
	require.True(t, ok, "a silent fallback to row-at-a-time writes is a failure")
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT count(*)=$1 AND bool_and(
		q.quoted_actual_cost=0.000078125 AND q.canonical_actual_cost=0.00007813 AND q.wallet_debit IS NULL
		AND u.actual_cost=q.canonical_actual_cost AND d.request_fingerprint=q.request_fingerprint
		AND u.user_agent=u.request_id AND u.sla_excluded)
		FROM usage_billing_quotes q JOIN usage_logs u USING(request_id,api_key_id)
		JOIN usage_billing_dedup d USING(request_id,api_key_id)`, len(calls)).Scan(&ok))
	require.True(t, ok)
	batch, err := r.FlushBalanceSettlements(ctx)
	require.NoError(t, err)
	require.Equal(t, len(calls), batch.Selected)
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=100-$1::numeric*0.00007813 AND
		(SELECT quota_used FROM api_keys WHERE id=$2)=$1::numeric*0.00007813 AND
		(SELECT count(*) FROM usage_billing_quotes WHERE wallet_debit=0.00007813)=$1 AND
		(SELECT sum(event_count) FROM billing_balance_pending)=0 FROM users WHERE id=$3`, len(calls), calls[0].cmd.APIKeyID, calls[0].cmd.UserID).Scan(&ok))
	require.True(t, ok)
}

func TestWalletJournalBatchRejectsPartialAndArchivedReceipts(t *testing.T) {
	r, call := walletBatchFixture(t)
	ctx := t.Context()
	_, err := r.db.ExecContext(ctx, `ALTER TABLE usage_logs ADD CONSTRAINT reject_bad CHECK(request_id <> 'bad')`)
	require.NoError(t, err)
	a, b, c := call("a"), call("bad"), call("c")
	r.settleWalletCalls([]*walletSettlementCall{a, b, c})
	require.NoError(t, a.err)
	require.Error(t, b.err)
	require.Nil(t, b.receipt)
	require.NoError(t, c.err)
	require.True(t, a.receipt.Result.Applied && c.receipt.Result.Applied)
	for _, table := range []string{"usage_logs", "usage_billing_quotes", "usage_billing_dedup", "billing_balance_settlements"} {
		var ok bool
		require.NoError(t, r.db.QueryRowContext(ctx, "SELECT count(*)=2 AND bool_and(request_id<>'bad') FROM "+table).Scan(&ok))
		require.True(t, ok, table)
	}
	old, dup, conflict, fresh := call("archived"), call("a"), call("c"), call("new")
	_, err = r.db.ExecContext(ctx, `INSERT INTO usage_billing_dedup_archive(request_id,api_key_id,request_fingerprint,created_at)
		VALUES($1,$2,$3,now())`, old.cmd.RequestID, old.cmd.APIKeyID, old.cmd.RequestFingerprint)
	require.NoError(t, err)
	conflict.cmd.RequestFingerprint = "incompatible"
	r.settleWalletCalls([]*walletSettlementCall{old, dup, conflict, fresh})
	require.NoError(t, old.err)
	require.False(t, old.receipt.Settled)
	require.NoError(t, dup.err)
	require.False(t, dup.receipt.Result.Applied)
	require.Equal(t, a.receipt.Event.Usage.ID, dup.receipt.Event.Usage.ID)
	require.ErrorIs(t, conflict.err, service.ErrUsageBillingRequestConflict)
	require.NoError(t, fresh.err)
	require.True(t, fresh.receipt.Result.Applied)
	first, second := call("same"), call("same")
	r.settleWalletCalls([]*walletSettlementCall{first, second})
	require.NoError(t, first.err)
	require.NoError(t, second.err)
	require.True(t, first.receipt.Result.Applied)
	require.False(t, second.receipt.Result.Applied)
	batch, err := r.FlushBalanceSettlements(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, batch.Selected)
	var ok bool
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=100-4*0.00007813 AND
		(SELECT quota_used FROM api_keys WHERE id=$1)=4*0.00007813 FROM users WHERE id=$2`, a.cmd.APIKeyID, a.cmd.UserID).Scan(&ok))
	require.True(t, ok)

	j, err := r.OpenWalletJournal(walletFixtureConfig(t, r))
	require.NoError(t, err)
	defer j.Close()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	x := call("canceled")
	_, err = j.ApplyUsage(canceled, x.cmd, x.usage)
	require.ErrorIs(t, err, context.Canceled)
	x.usage.AccountID++
	_, err = j.ApplyUsage(ctx, x.cmd, x.usage)
	require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
}
