//go:build unit

package repository

import (
	"fmt"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
	"time"
)

func TestWalletReceiptSQLFixedWidthAndBoundedUnlimitedQuotaReads(t *testing.T) {
	db, m, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	m.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)
	const n = 64
	cmds := make([]*service.UsageBillingCommand, n)
	applied := make([]bool, n)
	out := make([]service.UsageBillingBatchOutcome, n)
	for i := range cmds {
		cmds[i] = &service.UsageBillingCommand{RequestID: fmt.Sprint(i), UserID: 1, PlatformQuotaCost: 0.25, PlatformQuotaPlatform: "openai", PlatformUsageAt: time.Now()}
		applied[i] = true
		out[i].Result = &service.UsageBillingApplyResult{}
	}
	m.ExpectExec("SELECT id FROM user_platform_quotas").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectQuery("SELECT id,platform FROM user_platform_quotas").WithArgs(1).WillReturnRows(sqlmock.NewRows([]string{"id", "platform"}))
	require.NoError(t, applyWalletReceiptQuotas(t.Context(), tx, 1, cmds, applied, out))
	for _, o := range out {
		require.True(t, o.Result.PlatformQuotaApplied)
	}
	m.ExpectRollback()
	require.NoError(t, tx.Rollback())
	require.NoError(t, m.ExpectationsWereMet())
	for _, size := range []int{2, 32, 64} {
		prepared := make([]usageLogInsertPrepared, size)
		for i := range prepared {
			prepared[i] = prepareUsageLogInsert(&service.UsageLog{RequestID: fmt.Sprint(i), Model: "example"})
		}
		args, e := walletUsageArrayArgs(prepared)
		require.NoError(t, e)
		require.Len(t, args, len(usageLogInsertArgTypes))
		require.Equal(t, len(args), strings.Count(walletUsageArrayInsertSQL, "::"))
	}
}

func BenchmarkWalletUsageSQLConstruction(b *testing.B) {
	prepared := make([]usageLogInsertPrepared, walletReceiptBatchLimit)
	for i := range prepared {
		prepared[i] = prepareUsageLogInsert(&service.UsageLog{RequestID: fmt.Sprint(i), Model: "example", InputTokens: 8192, OutputTokens: 120, ActualCost: .00130080})
	}
	b.Run("expanded-values", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = buildUsageLogBestEffortInsertQuery(prepared)
		}
	})
	b.Run("constant-arrays-including-wire-encoding", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, err := walletUsageArrayArgs(prepared)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
