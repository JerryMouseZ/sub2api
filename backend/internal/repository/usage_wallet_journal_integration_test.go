//go:build integration

package repository

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func walletFixtureConfig(t *testing.T, r *usageBillingRepository) *config.Config {
	t.Helper()
	dsn, err := url.Parse(integrationPostgresDSN)
	require.NoError(t, err)
	cfg := &config.Config{Timezone: "UTC"}
	db := &cfg.Database
	db.Host = dsn.Hostname()
	db.Port = 5432
	if dsn.Port() != "" {
		db.Port, err = strconv.Atoi(dsn.Port())
		require.NoError(t, err)
	}
	db.User = dsn.User.Username()
	db.Password, _ = dsn.User.Password()
	db.SSLMode = dsn.Query().Get("sslmode")
	if db.SSLMode == "" {
		db.SSLMode = "require"
	}
	require.NoError(t, r.db.QueryRowContext(t.Context(), "SELECT current_database()").Scan(&db.DBName))
	cfg.Billing.UsageJournalConnections = 16
	cfg.Billing.BalanceMergeSettlementEnabled = true
	cfg.Billing.UsageOutboxEnabled = true
	cfg.Billing.UsageOutboxDirectory = t.TempDir()
	return cfg
}

func startWalletFixture(t *testing.T, r *usageBillingRepository, cfg *config.Config) (service.UsageSettlementRepository, func()) {
	t.Helper()
	lanes := service.NewUsageBillingLaneCombiner(r)
	repo, err := service.ProvideConfiguredUsageBillingRepository(lanes, cfg)
	require.NoError(t, err)
	worker := service.ProvideUsageRecordWorkerPool(cfg, repo, &service.BillingCacheService{}, &failingCheckedBillingAuth{}, nil)
	stop := func() { worker.Stop(); lanes.Stop() }
	t.Cleanup(stop)
	return repo.(service.UsageSettlementRepository), stop
}

func TestWalletJournalIndependentPoolAndMergedSettlement(t *testing.T) {
	ctx := t.Context()
	r, cmd, usage, _ := durableBillingFixture(t)
	cfg := walletFixtureConfig(t, r)
	repo, _ := startWalletFixture(t, r, cfg)
	original := cmd.BalanceCost
	cmd.QuotedActualCost = &original

	// Hold every connection from the application's ordinary pool. Journal and
	// financial receipt must still complete using the dedicated PostgreSQL pool.
	r.db.SetMaxOpenConns(1)
	conn, err := r.db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rec, err := repo.ApplyUsage(bounded, &cmd, &usage)
	require.NoError(t, err)
	require.True(t, rec.Settled && rec.Result.Applied && rec.Result.BalanceQueued)
	require.NoError(t, conn.Close())
	r.db.SetMaxOpenConns(32)

	const count = 32
	gate := make(chan struct{})
	failures := make(chan error, count)
	var wg sync.WaitGroup
	for i := range count {
		wg.Go(func() {
			c, u := cmd, usage
			c.RequestID = fmt.Sprintf("wallet-batch-%d", i)
			u.RequestID = c.RequestID
			c.RequestFingerprint = ""
			cost := original
			c.QuotedActualCost = &cost
			<-gate
			rec, err := repo.ApplyUsage(ctx, &c, &u)
			if err != nil {
				failures <- err
				return
			}
			if rec == nil || !rec.Settled || !rec.Result.Applied || !rec.Result.BalanceQueued {
				failures <- fmt.Errorf("invalid receipt %d", i)
			}
		})
	}
	close(gate)
	wg.Wait()
	close(failures)
	for err := range failures {
		require.NoError(t, err)
	}

	stats := service.UsageBillingFailureStats()
	require.True(t, stats.PostgresJournal.Enabled)
	require.True(t, stats.Outbox.Enabled)
	require.Zero(t, stats.Outbox.WriteOperations)
	require.Zero(t, stats.Outbox.Staged)
	require.Zero(t, stats.PostgresJournal.Fallbacks)
	require.EqualValues(t, count+1, stats.PostgresJournal.Staged)
	require.Greater(t, stats.PostgresJournal.MaxBatchSize, uint64(1))
	require.Zero(t, stats.PostgresJournal.Pending)
	t.Logf("PG committed %d entries, %d operations in %d transactions", stats.PostgresJournal.Staged, stats.PostgresJournal.WriteOperations, stats.PostgresJournal.WriteTransactions)
	require.Eventually(t, func() bool {
		var ok bool
		return r.db.QueryRowContext(ctx, `SELECT balance=67 AND
           (SELECT quota_used FROM api_keys WHERE id=$2)=33 AND
           (SELECT count(*) FROM usage_logs WHERE user_id=$1)=33 AND
           NOT EXISTS (SELECT FROM billing_wallet_journal) AND
           NOT EXISTS (SELECT FROM billing_balance_settlements WHERE user_id=$1)
           FROM users WHERE id=$1`, cmd.UserID, cmd.APIKeyID).Scan(&ok) == nil && ok
	}, 8*time.Second, 50*time.Millisecond)
}

func TestWalletJournalFailedIntakeFallsBackAndDrainsAfterRestart(t *testing.T) {
	ctx := t.Context()
	r, c, u, _ := durableBillingFixture(t)
	cost := c.BalanceCost
	c.QuotedActualCost = &cost
	cfg := walletFixtureConfig(t, r)
	repo, stop := startWalletFixture(t, r, cfg)
	_, err := r.db.ExecContext(ctx, `CREATE FUNCTION reject_synthetic_journal() RETURNS trigger LANGUAGE plpgsql AS $$
       BEGIN RAISE EXCEPTION 'synthetic journal outage'; END; $$;
       CREATE TRIGGER reject_intake BEFORE INSERT ON billing_wallet_journal FOR EACH ROW EXECUTE FUNCTION reject_synthetic_journal()`)
	require.NoError(t, err)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = repo.ApplyUsage(canceled, &c, &u)
	require.ErrorIs(t, err, context.Canceled)
	stats := service.UsageBillingFailureStats()
	require.EqualValues(t, 1, stats.PostgresJournal.Fallbacks)
	require.EqualValues(t, 1, stats.PostgresJournal.StorageErrors)
	require.Zero(t, stats.PostgresJournal.Staged)
	require.EqualValues(t, 1, stats.Outbox.Pending)
	stop()
	_, err = r.db.ExecContext(ctx, "DROP TRIGGER reject_intake ON billing_wallet_journal")
	require.NoError(t, err)
	repo, _ = startWalletFixture(t, &usageBillingRepository{db: r.db}, cfg)
	require.Eventually(t, func() bool {
		return service.UsageBillingFailureStats().Outbox.Recovered == 1
	}, 12*time.Second, 50*time.Millisecond)
	rec, err := repo.ApplyUsage(ctx, &c, &u)
	require.NoError(t, err)
	require.True(t, rec.Settled)
	require.False(t, rec.Result.Applied)
	require.Eventually(t, func() bool {
		var ok bool
		return r.db.QueryRowContext(ctx, `SELECT balance=99 AND
          (SELECT quota_used FROM api_keys WHERE id=$2)=1 AND
          (SELECT count(*) FROM usage_logs WHERE user_id=$1)=1 AND
          NOT EXISTS (SELECT FROM billing_wallet_journal)
          FROM users WHERE id=$1`, c.UserID, c.APIKeyID).Scan(&ok) == nil && ok
	}, 6*time.Second, 50*time.Millisecond)
}

func TestWalletJournalDuplicatesAndClaims(t *testing.T) {
	ctx := t.Context()
	r, _, _, _ := durableBillingFixture(t)
	cfg := walletFixtureConfig(t, r)
	first, err := r.OpenWalletJournal(cfg)
	require.NoError(t, err)
	defer first.Close()
	second, err := r.OpenWalletJournal(cfg)
	require.NoError(t, err)
	defer second.Close()
	a := service.WalletMutation{Insert: &service.WalletTicket{RequestID: "same", APIKeyID: 1, Fingerprint: "A", Payload: []byte{0, 1, 2}, CreatedMS: time.Now().UnixMilli()}}
	b := service.WalletMutation{Insert: &service.WalletTicket{RequestID: "same", APIKeyID: 1, Fingerprint: "B", Payload: []byte("other")}}
	written, err := first.PersistWalletBatch(ctx, []service.WalletMutation{a, a, b})
	require.NoError(t, err)
	id := written[0].ID
	require.Positive(t, id)
	require.ErrorIs(t, written[1].Err, service.ErrUsageBillingOutcomeUnknown)
	require.ErrorIs(t, written[2].Err, service.ErrUsageBillingRequestConflict)
	existing, err := second.PersistWalletBatch(ctx, []service.WalletMutation{b})
	require.NoError(t, err)
	require.ErrorIs(t, existing[0].Err, service.ErrUsageBillingRequestConflict)
	leases, err := first.ClaimWalletBatch(ctx, 128)
	require.NoError(t, err)
	require.Len(t, leases, 1)
	require.Equal(t, a.Insert.Payload, leases[0].Payload)
	other, err := second.ClaimWalletBatch(ctx, 128)
	require.NoError(t, err)
	require.Empty(t, other)
	ack := service.WalletMutation{ID: id, State: -1}
	// A rolled-back batch cannot lose the first ticket.
	_, err = first.PersistWalletBatch(ctx, []service.WalletMutation{ack, {ID: id, State: 22}})
	require.Error(t, err)
	n, _, err := second.WalletBacklog(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	written, err = first.PersistWalletBatch(ctx, []service.WalletMutation{ack, a, ack})
	require.NoError(t, err)
	require.True(t, written[0].Changed)
	require.Greater(t, written[1].ID, id)
	require.False(t, written[2].Changed)
	id = written[1].ID
	_, err = first.PersistWalletBatch(ctx, []service.WalletMutation{{ID: id, State: 1}, {ID: id, State: 0}})
	require.NoError(t, err)
	leases, err = second.ClaimWalletBatch(ctx, 1)
	require.NoError(t, err)
	require.Len(t, leases, 1)
	require.Equal(t, 1, leases[0].State, "cache-only must not regress")
	require.Equal(t, 2, leases[0].Attempts)
}

// Simulate an intake transaction whose COMMIT succeeded, but whose reply was
// lost before the caller could learn the ID. Both stores may now have a copy.
type lostIntakeReply struct {
	*usageBillingRepository
}

func (r lostIntakeReply) OpenWalletJournal(cfg *config.Config) (service.WalletJournal, error) {
	j, err := r.usageBillingRepository.OpenWalletJournal(cfg)
	if err != nil {
		return nil, err
	}
	return &lostReplyJournal{WalletJournal: j}, nil
}

type lostReplyJournal struct {
	service.WalletJournal
	lost atomic.Bool
}

func (j *lostReplyJournal) PersistWalletBatch(ctx context.Context, ops []service.WalletMutation) ([]service.WalletMutationResult, error) {
	out, err := j.WalletJournal.PersistWalletBatch(ctx, ops)
	if err == nil && len(ops) > 0 && ops[0].Insert != nil && j.lost.CompareAndSwap(false, true) {
		return nil, sql.ErrConnDone
	}
	return out, err
}

func TestWalletJournalLostIntakeCommitReplyBothStoresReplayOnce(t *testing.T) {
	ctx := t.Context()
	r, c, u, _ := durableBillingFixture(t)
	cfg := walletFixtureConfig(t, r)
	cost := c.BalanceCost
	c.QuotedActualCost = &cost
	lanes := service.NewUsageBillingLaneCombiner(lostIntakeReply{r})
	billing, err := service.ProvideConfiguredUsageBillingRepository(lanes, cfg)
	require.NoError(t, err)
	worker := service.ProvideUsageRecordWorkerPool(cfg, billing, &service.BillingCacheService{}, &failingCheckedBillingAuth{}, nil)
	t.Cleanup(func() { worker.Stop(); lanes.Stop() })
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = billing.(service.UsageSettlementRepository).ApplyUsage(canceled, &c, &u)
	require.ErrorIs(t, err, context.Canceled)
	stats := service.UsageBillingFailureStats()
	require.EqualValues(t, 1, stats.PostgresJournal.Fallbacks)
	require.EqualValues(t, 1, stats.Outbox.Pending)
	// The failed response must not be mistaken for evidence of rollback.
	var size int
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT count(*) FROM billing_wallet_journal
        WHERE request_id=$1 AND api_key_id=$2 AND position('must-not-be-persisted'::bytea in payload)=0`, c.RequestID, c.APIKeyID).Scan(&size))
	require.Equal(t, 1, size)
	worker.Stop()
	lanes.Stop()
	_, err = r.db.ExecContext(ctx, "UPDATE billing_wallet_journal SET due_ms=0 WHERE request_id=$1", c.RequestID)
	require.NoError(t, err)
	repo, stop := startWalletFixture(t, &usageBillingRepository{db: r.db}, cfg)
	defer stop()
	require.Eventually(t, func() bool {
		stats := service.UsageBillingFailureStats()
		return stats.PostgresJournal.Recovered == 1 && stats.Outbox.Recovered == 1
	}, 12*time.Second, 50*time.Millisecond)
	rec, err := repo.ApplyUsage(ctx, &c, &u)
	require.NoError(t, err)
	require.True(t, rec.Settled)
	require.False(t, rec.Result.Applied)
	require.Eventually(t, func() bool {
		var ok bool
		return r.db.QueryRowContext(ctx, `SELECT balance=99 AND
          (SELECT quota_used FROM api_keys WHERE id=$2)=1 AND
          (SELECT count(*) FROM usage_logs WHERE user_id=$1)=1 AND
          (SELECT count(*) FROM usage_billing_dedup WHERE request_id=$3 AND api_key_id=$2)=1 AND
          (SELECT count(*) FROM usage_billing_quotes WHERE request_id=$3 AND api_key_id=$2 AND wallet_debit=1)=1 AND
          NOT EXISTS (SELECT FROM billing_wallet_journal) AND
          NOT EXISTS (SELECT FROM billing_balance_settlements WHERE user_id=$1)
          FROM users WHERE id=$1`, c.UserID, c.APIKeyID, c.RequestID).Scan(&ok) == nil && ok
	}, 6*time.Second, 50*time.Millisecond)
}
