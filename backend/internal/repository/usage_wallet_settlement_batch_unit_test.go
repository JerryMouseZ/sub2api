//go:build unit

package repository

import (
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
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
	m.ExpectQuery("INSERT INTO billing_balance_settlements").WillReturnRows(sqlmock.NewRows([]string{"ids"}).AddRow("{1,2}"))
	m.ExpectExec("INSERT INTO usage_billing_quotes").WillReturnResult(sqlmock.NewResult(0, 2))
	m.ExpectQuery("INSERT INTO usage_logs").WillReturnRows(sqlmock.NewRows([]string{"request_id", "api_key_id", "id", "created_at"}).AddRow("a", 2, 10, time.Now()).AddRow("b", 2, 11, time.Now()))
	m.ExpectExec("INSERT INTO billing_balance_pending").WillReturnResult(sqlmock.NewResult(0, 2))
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
