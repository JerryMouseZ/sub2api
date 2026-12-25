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
