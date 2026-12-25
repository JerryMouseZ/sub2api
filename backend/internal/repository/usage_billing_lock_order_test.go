//go:build unit

package repository

import (
	"database/sql"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"

	"github.com/Wei-Shaw/sub2api/internal/pkg/timezone"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

const batchPlatformLockSQL = "SELECT platform,id FROM user_platform_quotas WHERE user_id=\\$1 AND deleted_at IS NULL .*daily_limit_usd IS NOT NULL OR weekly_limit_usd IS NOT NULL OR monthly_limit_usd IS NOT NULL.* ORDER BY id FOR UPDATE"

func expectFreshBillingClaim(mock sqlmock.Sqlmock) {
	mock.ExpectBegin()
	mock.ExpectQuery("INSERT INTO usage_billing_dedup").WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(1))
	mock.ExpectQuery("FROM usage_billing_dedup_archive").WillReturnRows(sqlmock.NewRows([]string{"request_fingerprint"}))
}

func TestUsageBillingSingleLockOrder(t *testing.T) {
	for _, mode := range []string{"queued", "direct"} {
		t.Run(mode, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			repo := &usageBillingRepository{db: db}
			call := walletQuotaCalls(t.Context())[0]
			queued := mode == "queued"
			expectFreshBillingClaim(mock)
			var payer, debit any = int64(42), 0.25
			if queued {
				repo.EnableBalanceMerge(service.BalanceMergeScope{All: true})
				mock.ExpectQuery("INSERT INTO billing_balance_settlements.*FOR KEY SHARE").
					WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(129))
				payer, debit = nil, nil
			}
			mock.ExpectExec("INSERT INTO usage_billing_quotes.*debited_user_id,wallet_debit").
				WithArgs(call.cmd.RequestID, 2, sqlmock.AnyArg(), "0.25", 0.25, payer, debit).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectQuery("INSERT INTO usage_logs").WillReturnRows(sqlmock.NewRows([]string{"id", "created_at"}).AddRow(17, time.Now()))
			if !queued {
				mock.ExpectQuery(conditionalBalanceDeductSQL).WillReturnRows(sqlmock.NewRows([]string{"balance"}).AddRow(90))
			}
			mock.ExpectQuery(apiKeyQuotaIncrementSQL).WillReturnRows(sqlmock.NewRows([]string{"exhausted"}).AddRow(true))
			mock.ExpectExec(apiKeyRateLimitIncrementSQL).WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectQuery("SELECT id FROM user_platform_quotas.*FOR UPDATE").WithArgs(42, "openai").
				WillReturnRows(sqlmock.NewRows([]string{"id"}))
			mock.ExpectQuery(accountQuotaIncrementSQL).
				WillReturnRows(sqlmock.NewRows(accountQuotaStateColumns).AddRow(2, 100, 0, 0, 0, 0))
			if queued {
				mock.ExpectExec("INSERT INTO billing_balance_pending").WithArgs(129).WillReturnResult(sqlmock.NewResult(0, 1))
			} else {
				expectNoAutoCreditConfig(mock)
			}
			mock.ExpectCommit()

			receipt, err := repo.ApplyUsage(t.Context(), call.cmd, call.usage)
			require.NoError(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
			require.Equal(t, queued, receipt.Result.BalanceQueued)
			require.Equal(t, int64(17), receipt.Event.Usage.ID)
			require.True(t, receipt.Result.APIKeyQuotaExhausted && receipt.Result.PlatformQuotaApplied)
			require.NotNil(t, receipt.Result.QuotaState)
			require.Equal(t, 2.0, receipt.Result.QuotaState.TotalUsed)
		})
	}
}

func TestUsageBillingUsageConflictRollsBackBeforeEffects(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	call := walletQuotaCalls(t.Context())[0]
	expectFreshBillingClaim(mock)
	mock.ExpectExec("INSERT INTO usage_billing_quotes").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("INSERT INTO usage_logs").WillReturnError(sql.ErrNoRows)
	mock.ExpectQuery("SELECT id, created_at FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"id", "created_at"}).AddRow(1, time.Now()))
	mock.ExpectRollback()
	_, err = (&usageBillingRepository{db: db}).ApplyUsage(t.Context(), call.cmd, call.usage)
	require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
	require.NoError(t, mock.ExpectationsWereMet())
}

func platformQuotaBatch(n int) ([]*service.UsageBillingCommand, []bool, []service.UsageBillingBatchOutcome) {
	cmds := make([]*service.UsageBillingCommand, n)
	applied := make([]bool, n)
	out := make([]service.UsageBillingBatchOutcome, n)
	for i := range cmds {
		cmds[i] = &service.UsageBillingCommand{UserID: 42, PlatformQuotaPlatform: "openai",
			PlatformQuotaCost: 0.25, PlatformUsageAt: time.Date(2026, 1, 8, 12, 0, 0, 0, time.UTC)}
		applied[i] = true
		out[i].Result = &service.UsageBillingApplyResult{Applied: true}
	}
	return cmds, applied, out
}

func TestUsageBillingBatchPlatformWindows(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	cmds, applied, out := platformQuotaBatch(4)
	cutoff := cmds[0].PlatformUsageAt.Add(time.Minute)
	cmds[1].PlatformQuotaPlatform = "anthropic" // unlimited
	cmds[2].PlatformUsageAt = cutoff.Add(30 * 24 * time.Hour)
	applied[3], out[3].Result = false, nil

	mock.ExpectBegin()
	mock.ExpectQuery(batchPlatformLockSQL).WithArgs(42).
		WillReturnRows(sqlmock.NewRows([]string{"platform", "id"}).AddRow("openai", 7).AddRow("gemini", 9))
	for _, i := range []int{0, 2} {
		mock.ExpectQuery("FROM usage_platform_quota_effective WHERE id=").WithArgs(7).
			WillReturnRows(sqlmock.NewRows([]string{"day", "week", "month"}).AddRow(cutoff, cutoff, cutoff))
		// Late events retain the exact reset time. At 30 days the rolling
		// window advances to the event, alongside natural day/week starts.
		at := cmds[i].PlatformUsageAt
		day, week, month := cutoff, cutoff, cutoff
		if i == 2 {
			day, week, month = timezone.StartOfDay(at), timezone.StartOfWeek(at), at
		}
		mock.ExpectExec("INSERT INTO usage_platform_quota_totals.*ON CONFLICT").
			WithArgs(7, 0.25, day, week, month, at).WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectCommit()
	tx, err := db.Begin()
	require.NoError(t, err)
	require.NoError(t, applyBillingBatchQuotas(t.Context(), tx, 42, cmds, applied, out))
	require.NoError(t, tx.Commit())
	require.NoError(t, mock.ExpectationsWereMet())
	for _, outcome := range out[:3] {
		require.True(t, outcome.Result.PlatformQuotaApplied)
	}
}

func TestUsageBillingBatchUnlimitedStillValidates(t *testing.T) {
	for _, field := range []string{"platform", "time"} {
		t.Run(field, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			cmds, applied, out := platformQuotaBatch(2)
			if field == "platform" {
				cmds[1].PlatformQuotaPlatform = "composite"
			} else {
				cmds[1].PlatformUsageAt = time.Time{}
			}
			mock.ExpectBegin()
			mock.ExpectQuery(batchPlatformLockSQL).WillReturnRows(sqlmock.NewRows([]string{"platform", "id"}))
			mock.ExpectRollback()
			tx, err := db.Begin()
			require.NoError(t, err)
			err = applyBillingBatchQuotas(t.Context(), tx, 42, cmds, applied, out)
			require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBalanceSettlementStripeLockOrder(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT pg_try_advisory_xact_lock").WillReturnRows(sqlmock.NewRows([]string{"leader"}).AddRow(true))
	mock.ExpectExec("SET LOCAL lock_timeout").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("FOR UPDATE SKIP LOCKED").WillReturnRows(sqlmock.NewRows([]string{"ids", "age"}).AddRow("{127,128,255}", 1))
	mock.ExpectExec("SAVEPOINT wallet_batch").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("UPDATE users u SET balance").WillReturnRows(
		sqlmock.NewRows([]string{"id", "balance", "notify", "amount", "n", "api_key_id", "request_id"}).AddRow(42, 90, false, 10, 3, 2, "last"))
	mock.ExpectQuery("UPDATE usage_billing_quotes").WillReturnRows(sqlmock.NewRows([]string{"n", "configured"}).AddRow(3, "{}"))
	mock.ExpectQuery("DELETE FROM billing_balance_settlements.*id%128 AS stripe.*GROUP BY user_id,stripe.*locked AS .*" +
		"FROM billing_balance_pending p JOIN totals t ON p.user_id=t.user_id AND p.stripe=t.stripe " +
		"ORDER BY p.user_id,p.stripe FOR NO KEY UPDATE OF p.*UPDATE billing_balance_pending p .*" +
		"FROM locked t WHERE p.user_id=t.user_id AND p.stripe=t.stripe").
		WithArgs("{127,128,255}").WillReturnRows(sqlmock.NewRows([]string{"n"}).AddRow(3))
	mock.ExpectExec("RELEASE SAVEPOINT wallet_batch").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()
	batch, err := (&usageBillingRepository{db: db}).FlushBalanceSettlements(t.Context())
	require.NoError(t, err)
	require.Equal(t, 3, batch.Selected)
	require.Len(t, batch.Results, 1)
	require.NoError(t, mock.ExpectationsWereMet())
}

// Time the 64-receipt quota pass including sqlmock matching, excluding fixture setup.
func BenchmarkUsageBillingBatchPlatformQuotas(b *testing.B) {
	for _, mode := range []string{"unlimited", "active"} {
		b.Run(mode, func(b *testing.B) {
			cmds, applied, out := platformQuotaBatch(walletReceiptBatchLimit)
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				db, mock, err := sqlmock.New()
				require.NoError(b, err)
				mock.ExpectBegin()
				quotas := sqlmock.NewRows([]string{"platform", "id"})
				mock.ExpectQuery(batchPlatformLockSQL).WillReturnRows(quotas)
				if mode == "active" {
					quotas.AddRow("openai", 7)
					for range cmds {
						mock.ExpectQuery("FROM usage_platform_quota_effective").WithArgs(7).
							WillReturnRows(sqlmock.NewRows([]string{"day", "week", "month"}).AddRow(nil, nil, nil))
						mock.ExpectExec("INSERT INTO usage_platform_quota_totals").WillReturnResult(sqlmock.NewResult(0, 1))
					}
				}
				mock.ExpectCommit()
				tx, err := db.Begin()
				require.NoError(b, err)
				b.StartTimer()
				err = applyBillingBatchQuotas(b.Context(), tx, 42, cmds, applied, out)
				b.StopTimer()
				require.NoError(b, err)
				require.NoError(b, tx.Commit())
				require.NoError(b, mock.ExpectationsWereMet())
				_ = db.Close()
				b.StartTimer()
			}
		})
	}
}
