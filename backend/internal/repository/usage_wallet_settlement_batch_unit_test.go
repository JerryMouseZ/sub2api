//go:build unit

package repository

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestWalletJournalBatchCommitUnknownNeverSplits(t *testing.T) {
	db, m, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	r := &usageBillingRepository{db: db}
	r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
	var calls []*walletSettlementCall
	for _, id := range []string{"b", "a"} {
		price := 0.25
		cmd := &service.UsageBillingCommand{UserID: 1, APIKeyID: 2, AccountID: 3, RequestID: id, BalanceCost: price, QuotedActualCost: &price}
		u := &service.UsageLog{UserID: 1, APIKeyID: 2, AccountID: 3, RequestID: id, ActualCost: price}
		calls = append(calls, &walletSettlementCall{ctx: t.Context(), cmd: cmd, usage: u})
	}
	m.ExpectBegin()
	m.ExpectQuery("INSERT INTO usage_billing_dedup").WillReturnRows(sqlmock.NewRows([]string{"id", "request_id", "api_key_id"}).AddRow(1, "a", 2).AddRow(2, "b", 2))
	m.ExpectQuery("FROM usage_billing_dedup_archive").WillReturnRows(sqlmock.NewRows([]string{"request_id", "api_key_id", "request_fingerprint"}))
	m.ExpectQuery("WITH input AS MATERIALIZED.*INSERT INTO billing_balance_settlements.*INSERT INTO usage_billing_quotes").
		WillReturnRows(sqlmock.NewRows([]string{"queued", "quoted", "stripes", "amounts", "counts"}).AddRow(2, 2, "{1,2}", "{0.25,0.25}", "{1,1}"))
	m.ExpectQuery("INSERT INTO usage_logs").WillReturnRows(sqlmock.NewRows([]string{"request_id", "api_key_id", "id", "created_at"}).AddRow("a", 2, 10, time.Now()).AddRow("b", 2, 11, time.Now()))
	m.ExpectExec("INSERT INTO billing_balance_pending.*ORDER BY s ON CONFLICT").
		WithArgs(int64(1), pq.Int64Array{1, 2}, pq.StringArray{"0.25", "0.25"}, pq.Int64Array{1, 1}).
		WillReturnResult(sqlmock.NewResult(0, 2))
	m.ExpectCommit().WillReturnError(errors.New("connection lost"))
	for _, exists := range []bool{true, false} {
		m.ExpectQuery("SELECT EXISTS.*FROM usage_billing_dedup").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(exists))
	}
	r.settleWalletCalls(calls)
	require.Nil(t, calls[0].receipt)
	require.Nil(t, calls[1].receipt)
	require.True(t, service.BillingReceiptConfirmed(calls[0].err), "%v", calls[0].err)
	require.ErrorIs(t, calls[1].err, service.ErrUsageBillingOutcomeUnknown)
	require.NoError(t, m.ExpectationsWereMet())
}

func TestWalletJournalSQLBudget(t *testing.T) {
	require.Equal(t, 4, billingSQLLimit(16))
	require.Equal(t, 8, billingSQLLimit(32))
	require.Equal(t, 32, billingSQLLimit(384))
	require.Equal(t, 1, billingSQLLimit(1))
	require.Equal(t, 32, billingSQLLimit(0))
}

// One iteration is one request per concurrent caller.
func BenchmarkWalletReceiptCohorts(b *testing.B) {
	for _, callers := range []int{1, 16, 64, 256, 2000} {
		for _, wallets := range []int{1, 8} {
			b.Run(fmt.Sprintf("callers%d/wallets%d", callers, wallets), func(b *testing.B) {
				var active, peak, batches atomic.Int64
				var scheduler walletSettlementBatches
				settle := func([]*walletSettlementCall) {
					n := active.Add(1)
					for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
					}
					batches.Add(1)
					time.Sleep(2 * time.Millisecond)
					active.Add(-1)
				}
				samples := make([]time.Duration, b.N*callers)
				start := make(chan struct{})
				var wg, ready sync.WaitGroup
				ready.Add(callers)
				for i := range callers {
					wg.Go(func() {
						user := int64(i%wallets + 1)
						cmd := &service.UsageBillingCommand{UserID: user}
						ready.Done()
						<-start
						for j := range b.N {
							t := time.Now()
							call := &walletSettlementCall{ctx: b.Context(), cmd: cmd}
							scheduler.submitWith(8, settle, call)
							if call.err != nil {
								b.Error(call.err)
							}
							samples[j*callers+i] = time.Since(t)
						}
					})
				}
				ready.Wait()
				b.ResetTimer()
				close(start)
				wg.Wait()
				b.StopTimer()
				slices.Sort(samples)
				b.ReportMetric(float64(samples[(len(samples)*99-1)/100].Microseconds()), "us/p99")
				b.ReportMetric(float64(len(samples))/b.Elapsed().Seconds(), "requests/s")
				b.ReportMetric(float64(len(samples))/float64(batches.Load()), "ops/batch")
				b.ReportMetric(float64(peak.Load()), "max-active")
			})
		}
	}
}

func TestWalletReceiptCohortBacklogBound(t *testing.T) {
	for _, tc := range []struct {
		active, queued int
		ready          bool
	}{
		{0, 1, true},
		{1, walletReceiptBatchLimit - 1, false},
		{1, walletReceiptBatchLimit, true},
		{2, walletReceiptBatchLimit, false},
		{2, 2 * walletReceiptBatchLimit, false},
		{3, 2 * walletReceiptBatchLimit, false},
	} {
		var b walletSettlementBatches
		owner := &walletSettlementOwner{active: tc.active, queue: make([]*walletSettlementCall, tc.queued)}
		b.scheduleLocked(owner)
		require.Equal(t, tc.ready, owner.ready, "%+v", tc)
	}
}

func TestWalletReceiptCohortFiltersCanceledWithoutLosingReplies(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	var calls []*walletSettlementCall
	for _, ctx := range []context.Context{t.Context(), canceled, t.Context(), canceled} {
		call := walletCohortTestCall(ctx, 1)
		call.done = make(chan struct{})
		calls = append(calls, call)
	}
	want := []*walletSettlementCall{calls[0], calls[2]}
	finishWalletSettlementCohort(func(ready []*walletSettlementCall) {
		require.True(t, slices.Equal(want, ready))
	}, calls)
	for _, call := range calls {
		require.ErrorIs(t, call.err, call.ctx.Err())
		select {
		case <-call.done:
		default:
			t.Fatal("missing receipt reply")
		}
	}
}

func walletQuotaCalls(ctx context.Context) []*walletSettlementCall {
	calls := make([]*walletSettlementCall, walletReceiptBatchLimit)
	at := time.Date(2026, 1, 8, 12, 0, 0, 0, time.UTC)
	for i := range calls {
		price := 0.25
		cmd := &service.UsageBillingCommand{
			RequestID: fmt.Sprintf("receipt-%02d", i), UserID: 42, APIKeyID: 2,
			AccountID: int64(4 - i%2), AccountType: service.AccountTypeServiceAccount,
			BalanceCost: price, QuotedActualCost: &price, AccountQuotaCost: price,
			APIKeyQuotaCost: price, APIKeyRateLimitCost: price,
			PlatformQuotaPlatform: "openai", PlatformQuotaCost: price, PlatformUsageAt: at,
		}
		usage := &service.UsageLog{RequestID: cmd.RequestID, UserID: cmd.UserID,
			APIKeyID: cmd.APIKeyID, AccountID: cmd.AccountID, ActualCost: price}
		calls[i] = &walletSettlementCall{ctx: ctx, cmd: cmd, usage: usage}
	}
	return calls
}

func TestWalletBatchQuotaLockOrder(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	calls := walletQuotaCalls(t.Context())
	claims := sqlmock.NewRows([]string{"id", "request_id", "api_key_id"})
	logs := sqlmock.NewRows([]string{"request_id", "api_key_id", "id", "created_at"})
	for i, c := range calls {
		claims.AddRow(i+1, c.cmd.RequestID, c.cmd.APIKeyID)
	}
	for i := len(calls) - 1; i >= 0; i-- {
		logs.AddRow(calls[i].cmd.RequestID, 2, i+1, time.Now())
	}
	stripes := pq.Int64Array{0, 127}
	amounts := pq.StringArray{"31.75", "0.25"}
	counts := pq.Int64Array{int64(len(calls) - 1), 1}
	mock.ExpectBegin()
	mock.ExpectQuery("INSERT INTO usage_billing_dedup").WillReturnRows(claims)
	mock.ExpectQuery("FROM usage_billing_dedup_archive").WillReturnRows(sqlmock.NewRows([]string{"request_id", "api_key_id", "request_fingerprint"}))
	mock.ExpectQuery("WITH input AS MATERIALIZED.*FOR KEY SHARE.*INSERT INTO billing_balance_settlements.*INSERT INTO usage_billing_quotes").
		WillReturnRows(sqlmock.NewRows([]string{"queued", "quoted", "stripes", "amounts", "counts"}).AddRow(len(calls), len(calls), stripes, amounts, counts))
	mock.ExpectQuery("INSERT INTO usage_logs").WillReturnRows(logs)
	mock.ExpectQuery(apiKeyQuotaIncrementSQL).WillReturnRows(sqlmock.NewRows([]string{"quota", "quota_used"}).AddRow(8, 32))
	mock.ExpectExec(apiKeyRateLimitIncrementSQL).WithArgs(32.0, 2).WillReturnResult(sqlmock.NewResult(0, 1))
	// All 128 receipts are unlimited. No per-receipt SQL may follow this lookup.
	mock.ExpectQuery(batchPlatformLockSQL).WithArgs(42).WillReturnRows(sqlmock.NewRows([]string{"platform", "id"}))
	for _, id := range []int64{3, 4} {
		mock.ExpectQuery(accountQuotaIncrementSQL).WithArgs("16", id).
			WillReturnRows(sqlmock.NewRows(accountQuotaStateColumns).AddRow(16, 100, 0, 0, 0, 0))
	}
	mock.ExpectExec("INSERT INTO billing_balance_pending.*ORDER BY s ON CONFLICT").
		WithArgs(int64(42), stripes, amounts, counts).
		WillReturnResult(sqlmock.NewResult(0, int64(len(stripes))))
	mock.ExpectCommit()

	require.NoError(t, (&usageBillingRepository{db: db}).commitWalletBatch(calls))
	require.NoError(t, mock.ExpectationsWereMet())
	for i, c := range calls {
		require.NotNil(t, c.receipt)
		require.Equal(t, int64(i+1), c.receipt.Event.Usage.ID)
		result := c.receipt.Result
		require.True(t, c.receipt.Settled && result.Applied && result.BalanceQueued && result.PlatformQuotaApplied)
		require.Equal(t, i == 31, result.APIKeyQuotaExhausted)
		require.NotNil(t, result.QuotaState)
		require.Equal(t, float64(i/2+1)*0.25, result.QuotaState.TotalUsed)
	}
}

func BenchmarkWalletBatchPrepareRows(b *testing.B) {
	calls := walletQuotaCalls(b.Context())
	b.ReportAllocs()
	for b.Loop() {
		if _, err := prepareWalletRows(calls); err != nil {
			b.Fatal(err)
		}
	}
}
