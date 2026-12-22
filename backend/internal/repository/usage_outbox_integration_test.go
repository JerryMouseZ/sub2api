//go:build integration

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// Force a crash-equivalent boundary between the PostgreSQL journal and the monetary
// transaction. A new worker sees only the committed event and the migrated DB.
func TestUsageOutboxPostgresRestartAndDuplicate(t *testing.T) {
	for _, merge := range []bool{false, true} {
		label := "direct"
		if merge {
			label = "merged"
		}
		t.Run(label, func(t *testing.T) {
			ctx := t.Context()
			initial, cmd, usage, _ := durableBillingFixture(t)
			db := initial.db
			original := cmd.BalanceCost
			cmd.QuotedActualCost = &original
			cfg := &config.Config{}
			cfg.Billing.BalanceMergeSettlementEnabled = merge
			cfg.Billing.UsageOutboxEnabled = true
			cfg.Billing.UsageOutboxDirectory = t.TempDir()
			start := func(repo *usageBillingRepository) (service.UsageSettlementRepository, func()) {
				lanes := service.NewUsageBillingLaneCombiner(repo)
				billing, err := service.ProvideConfiguredUsageBillingRepository(lanes, cfg)
				require.NoError(t, err)
				worker := service.ProvideUsageRecordWorkerPool(cfg, billing, &service.BillingCacheService{}, &failingCheckedBillingAuth{}, nil)
				stop := func() { worker.Stop(); lanes.Stop() }
				t.Cleanup(stop)
				return billing.(service.UsageSettlementRepository), stop
			}
			repo, stop := start(initial)
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			_, err := repo.ApplyUsage(canceled, &cmd, &usage)
			require.ErrorIs(t, err, context.Canceled)
			require.EqualValues(t, 1, service.UsageBillingFailureStats().PostgresJournal.Pending)
			require.Zero(t, service.UsageBillingFailureStats().Outbox.Staged)
			stop()
			var before string
			require.NoError(t, db.QueryRowContext(ctx, "SELECT balance::text FROM users WHERE id=$1", cmd.UserID).Scan(&before))
			require.Equal(t, "100.00000000", before)

			repo, _ = start(&usageBillingRepository{db: db})
			require.Eventually(t, func() bool {
				var ok bool
				return db.QueryRowContext(ctx, "SELECT balance=99 AND NOT EXISTS(SELECT FROM billing_balance_settlements WHERE user_id=$1) FROM users WHERE id=$1", cmd.UserID).Scan(&ok) == nil && ok && service.UsageBillingFailureStats().PostgresJournal.Pending == 0
			}, 15*time.Second, 75*time.Millisecond)
			require.EqualValues(t, 1, service.UsageBillingFailureStats().PostgresJournal.Recovered)
			replay, err := repo.ApplyUsage(ctx, &cmd, &usage)
			require.NoError(t, err)
			require.True(t, replay.Settled)
			require.False(t, replay.Result.Applied)
			var matched int
			err = db.QueryRowContext(ctx, `SELECT count(*) FROM usage_logs u
    JOIN usage_billing_dedup d USING(request_id,api_key_id)
    JOIN usage_billing_quotes q USING(request_id,api_key_id)
    JOIN users x ON x.id=u.user_id
    JOIN api_keys k ON k.id=u.api_key_id
    WHERE u.request_id=$1 AND u.api_key_id=$2 AND x.balance=99 AND k.quota_used=1
      AND u.actual_cost=1 AND q.wallet_debit=1 AND q.canonical_actual_cost=1
      AND q.request_fingerprint=d.request_fingerprint`, cmd.RequestID, cmd.APIKeyID).Scan(&matched)
			require.NoError(t, err)
			require.Equal(t, 1, matched)
		})
	}
}

// Fail after the direct path has attempted monetary changes and the quote.
// A second delivery must find either the full atomic receipt or a rollback.
func TestUsageOutboxTransactionRollbackAndRecovery(t *testing.T) {
	ctx := t.Context()
	repo, c, u, _ := durableBillingFixture(t)
	original := c.BalanceCost
	c.QuotedActualCost = &original
	cfg := &config.Config{}
	cfg.Billing.UsageOutboxEnabled = true
	cfg.Billing.UsageOutboxDirectory = t.TempDir()
	lanes := service.NewUsageBillingLaneCombiner(repo)
	defer lanes.Stop()
	billing, err := service.ProvideConfiguredUsageBillingRepository(lanes, cfg)
	require.NoError(t, err)
	worker := service.ProvideUsageRecordWorkerPool(cfg, billing, nil, &failingCheckedBillingAuth{}, nil)
	defer worker.Stop()
	db := repo.db
	_, err = db.ExecContext(ctx, `CREATE FUNCTION outbox_fail_insert() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'synthetic insert failure'; END; $$;
 CREATE TRIGGER fail_outbox BEFORE INSERT ON usage_logs FOR EACH ROW EXECUTE FUNCTION outbox_fail_insert()`)
	require.NoError(t, err)
	_, err = billing.(service.UsageSettlementRepository).ApplyUsage(ctx, &c, &u)
	require.Error(t, err)
	var clean bool
	require.NoError(t, db.QueryRowContext(ctx, `SELECT balance=100
   AND NOT EXISTS (SELECT FROM usage_billing_quotes WHERE request_id=$1)
   AND NOT EXISTS (SELECT FROM usage_billing_dedup WHERE request_id=$1)
   AND NOT EXISTS (SELECT FROM usage_logs WHERE request_id=$1)
   AND (SELECT quota_used=0 FROM api_keys WHERE id=$3) FROM users WHERE id=$2`, c.RequestID, c.UserID, c.APIKeyID).Scan(&clean))
	require.True(t, clean)
	require.EqualValues(t, 1, service.UsageBillingFailureStats().PostgresJournal.Pending)
	require.Zero(t, service.UsageBillingFailureStats().Outbox.Staged)
	_, err = db.ExecContext(ctx, "DROP TRIGGER fail_outbox ON usage_logs")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var settled bool
		err := db.QueryRowContext(ctx, `SELECT balance=99
   AND (SELECT count(*) FROM usage_logs WHERE request_id=$1)=1
   AND (SELECT count(*) FROM usage_billing_quotes WHERE request_id=$1 AND wallet_debit=1)=1
   AND (SELECT quota_used=1 FROM api_keys WHERE id=$3) FROM users WHERE id=$2`, c.RequestID, c.UserID, c.APIKeyID).Scan(&settled)
		return err == nil && settled && service.UsageBillingFailureStats().PostgresJournal.Pending == 0
	}, 15*time.Second, 75*time.Millisecond)
}
