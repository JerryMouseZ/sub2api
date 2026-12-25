//go:build unit

package repository

import (
	"fmt"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
)

func TestWalletReceiptSQLFixedWidth(t *testing.T) {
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
