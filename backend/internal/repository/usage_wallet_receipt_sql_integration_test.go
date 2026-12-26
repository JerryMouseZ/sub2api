//go:build integration

package repository

import (
	"fmt"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

// Compare *all* stored columns against the previous INSERT, including SQL NULL,
// literal "NULL", Unicode, JSON escaping, timestamp offsets, and numeric scale.
func TestWalletReceiptArrayWireEqualsCanonicalInsert(t *testing.T) {
	r, call := walletBatchFixture(t)
	ctx := t.Context()
	tx, err := r.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	var ref, arr []usageLogInsertPrepared
	for i := 0; i < 4; i++ {
		u := *call("wire").usage
		ua := "NULL"
		if i == 2 {
			ua = "绿,\\{}\"\nNULL"
		}
		u.UserAgent = nil
		u.ImageSizeBreakdown = nil
		u.UpstreamRequestID = nil
		if i != 0 {
			u.UserAgent = &ua
			u.ImageSizeBreakdown = map[string]int{ua: 2, "NULL": 10}
			u.UpstreamRequestID = &ua
			u.CustomerCostDetails = &service.CustomerCostDetails{}
			u.ProcurementCostSnapshot = &service.ProcurementCostSnapshot{}
			u.QueueTiming = &service.QueueTiming{}
		}
		u.InputTokens = i * 337
		u.AccountRateMultiplier = nil
		if i > 0 {
			v := .25000001
			u.AccountRateMultiplier = &v
		}
		u.CreatedAt = time.Date(2026, 1, i+1, 12, 30, 22, 789012000, time.FixedZone("test", 8*60*60))
		u.RequestID = fmt.Sprintf("ref-%d", i)
		ref = append(ref, prepareUsageLogInsert(&u))
		u.RequestID = fmt.Sprintf("arr-%d", i)
		arr = append(arr, prepareUsageLogInsert(&u))
	}
	old, args := buildUsageLogBestEffortInsertQuery(ref)
	_, err = tx.ExecContext(ctx, old, args...)
	require.NoError(t, err)
	args, err = walletUsageArrayArgs(arr)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, walletUsageArrayInsertSQL, args...)
	require.NoError(t, err)
	var n int
	err = tx.QueryRowContext(ctx, `SELECT count(*) FROM usage_logs a JOIN usage_logs b
		ON a.request_id='arr-'||right(b.request_id,1) AND b.request_id LIKE 'ref-%'
		WHERE (to_jsonb(a)-'id'-'request_id')=(to_jsonb(b)-'id'-'request_id')`).Scan(&n)
	require.NoError(t, err)
	require.Equal(t, len(arr), n)
}

// An admin replaces an existing quota row while the batch is waiting. Its
// replacement ID must receive the limited charge; the absent platform stays
// unlimited. A later duplicate does not change balances or platform usage.
func TestWalletReceiptQuotaReplacementAndLowBalance(t *testing.T) {
	r, call := walletBatchFixture(t)
	ctx := t.Context()
	a, b, c := call("a"), call("b"), call("c")
	calls := []*walletSettlementCall{a, b, c}
	user := a.cmd.UserID
	for i, v := range calls {
		v.cmd.PlatformQuotaCost = .25
		v.cmd.PlatformQuotaPlatform = "openai"
		v.cmd.PlatformUsageAt = time.Now().UTC().Add(time.Duration(i) * time.Millisecond)
		v.cmd.RequestFingerprint = ""
		v.cmd.Normalize()
	}
	c.cmd.PlatformQuotaPlatform = "anthropic"
	c.cmd.RequestFingerprint = ""
	c.cmd.Normalize()
	_, err := r.db.ExecContext(ctx, "UPDATE users SET balance=0.00010000 WHERE id=$1", user)
	require.NoError(t, err)
	var oldID, newID int64
	require.NoError(t, r.db.QueryRowContext(ctx, "INSERT INTO user_platform_quotas(user_id,platform,daily_limit_usd) VALUES($1,'openai',20) RETURNING id", user).Scan(&oldID))
	hold, err := r.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer hold.Rollback()
	var pid int
	require.NoError(t, hold.QueryRowContext(ctx, "SELECT pg_backend_pid() FROM user_platform_quotas WHERE id=$1 FOR UPDATE", oldID).Scan(&pid))
	done := make(chan error, 1)
	go func() { done <- r.commitWalletBatch(calls) }()
	require.Eventually(t, func() bool {
		var blocked bool
		return r.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))", pid).Scan(&blocked) == nil && blocked
	}, 2*time.Second, time.Millisecond)
	_, err = hold.ExecContext(ctx, "UPDATE user_platform_quotas SET deleted_at=now() WHERE id=$1", oldID)
	require.NoError(t, err)
	require.NoError(t, hold.QueryRowContext(ctx, "INSERT INTO user_platform_quotas(user_id,platform,daily_limit_usd) VALUES($1,'openai',3) RETURNING id", user).Scan(&newID))
	require.NoError(t, hold.Commit())
	require.NoError(t, <-done)
	for _, v := range calls {
		require.NoError(t, v.err)
		require.True(t, v.receipt.Result.BalanceQueued && v.receipt.Result.PlatformQuotaApplied)
	}
	got, err := r.ApplyUsage(ctx, a.cmd, a.usage)
	require.NoError(t, err)
	require.False(t, got.Result.Applied)
	available, err := r.EffectiveBillingBalance(ctx, user)
	require.NoError(t, err)
	require.InDelta(t, .00010000-3*.00007813, available, 1e-9, "pending debits count before wallet flush")
	var ok bool
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT count(*)=1 AND bool_and(quota_id=$1 AND daily_usage_usd=.50 AND weekly_usage_usd=.50 AND monthly_usage_usd=.50) FROM usage_platform_quota_totals`, newID).Scan(&ok))
	require.True(t, ok)
	_, err = r.FlushBalanceSettlements(ctx)
	require.NoError(t, err)
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=.00010000-3*.00007813 AND
	(SELECT count(*) FROM usage_billing_quotes WHERE wallet_debit=.00007813)=3
	FROM users WHERE id=$1`, user).Scan(&ok))
	require.True(t, ok)
}

// A previously absent platform is not protected by the pre-existing quota
// row locks. Keep the original per-command READ COMMITTED semantics: setup of
// default limits between two requests in the same cohort must be visible to
// the later read, and must not retroactively charge the earlier one.
func TestWalletReceiptFirstPlatformInsertUsesFreshReads(t *testing.T) {
	r, base, usage, client := durableBillingFixture(t)
	r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
	ctx := t.Context()
	const cost = 0.25
	now := time.Now().UTC()
	var calls []*walletSettlementCall
	for i, platform := range []string{"openai", "anthropic", "openai"} {
		cmd, u := base, usage
		cmd.RequestID = fmt.Sprintf("quota-insert-%d", i)
		u.RequestID = cmd.RequestID
		cmd.RequestFingerprint = ""
		cmd.PlatformQuotaCost, cmd.PlatformQuotaPlatform, cmd.PlatformUsageAt = cost, platform, now
		cmd.QuotedActualCost = &cmd.BalanceCost
		cmd.Normalize()
		calls = append(calls, &walletSettlementCall{ctx: ctx, cmd: &cmd, usage: &u})
	}
	quota := NewUserPlatformQuotaRepository(client)
	limit := 20.0
	require.NoError(t, quota.BulkInsertInitial(ctx, []UserPlatformQuotaRecord{
		{UserID: base.UserID, Platform: "anthropic", DailyLimitUSD: &limit},
	}))
	// A locked advisory fixture forces the existing-platform write to pause
	// *after* the first absent-platform lookup and *before* the last lookup.
	const gate = 9418371
	hold, err := r.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer hold.Rollback()
	var pid int
	require.NoError(t, hold.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid))
	_, err = hold.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", gate)
	require.NoError(t, err)
	_, err = r.db.ExecContext(ctx, `CREATE FUNCTION block_platform_total_for_test() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(9418371); RETURN NEW; END $$;
		CREATE TRIGGER block_platform_total BEFORE INSERT ON usage_platform_quota_totals
		FOR EACH ROW EXECUTE FUNCTION block_platform_total_for_test()`)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- r.commitWalletBatch(calls) }()
	require.Eventually(t, func() bool {
		var blocked bool
		return r.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))", pid).Scan(&blocked) == nil && blocked
	}, 2*time.Second, time.Millisecond)
	// Use the real setup path, which creates missing rows without conflicting
	// with existing baseline rows. The cohort's FOR KEY SHARE on users is
	// compatible with the new FK reference.
	require.NoError(t, quota.BulkInsertInitial(ctx, []UserPlatformQuotaRecord{
		{UserID: base.UserID, Platform: "openai", DailyLimitUSD: &limit},
	}))
	require.NoError(t, hold.Commit())
	require.NoError(t, <-done)
	for _, c := range calls {
		require.NoError(t, c.err)
		require.True(t, c.receipt.Result.PlatformQuotaApplied && c.receipt.Result.BalanceQueued)
	}
	var count int
	var amount float64
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(p.daily_usage_usd),0)
		FROM usage_platform_quota_totals p JOIN user_platform_quotas q ON q.id=p.quota_id
		WHERE q.user_id=$1 AND q.platform='openai'`, base.UserID).Scan(&count, &amount))
	require.Equal(t, 1, count)
	require.Equal(t, cost, amount)
}
