//go:build unit

package repository

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestVerifyUsageReceiptReadOnly(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	r := &usageBillingRepository{db: db}
	cost := 1.25
	cmd := &service.UsageBillingCommand{RequestID: "req", APIKeyID: 2, UserID: 3, AccountID: 4, QuotedActualCost: &cost, RequestFingerprint: "original"}
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // A lost acknowledgement may already have canceled the caller.
	for _, state := range []string{"match", "missing", "read_error"} {
		q := mock.ExpectQuery("SELECT EXISTS .*FROM usage_billing_dedup.*JOIN usage_logs.*JOIN usage_billing_quotes.*request_fingerprint.*account_id.*canonical_actual_cost").WithArgs("req", 2, "original", 3, 4, true)
		if state == "read_error" {
			q.WillReturnError(errors.New("database unavailable"))
		} else {
			q.WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(state == "match"))
		}
		require.Equal(t, state == "match", r.hasUsageReceipt(ctx, cmd))
	}
	cmd.RequestFingerprint = ""
	require.False(t, r.hasUsageReceipt(ctx, cmd))
	require.NoError(t, mock.ExpectationsWereMet())
}
