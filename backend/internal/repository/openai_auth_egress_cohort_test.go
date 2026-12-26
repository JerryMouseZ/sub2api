package repository

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestLegacyEgressCohortSealsBeforeReadAndDoesNotCache(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	ctx, stop := context.WithTimeout(t.Context(), 4*time.Second)
	defer stop()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	r := &openAIOAuthReauthRepository{db: db}
	const account = int64(12)
	const query = "SELECT EXISTS\\(SELECT 1 FROM openai_auth_connection_policies"
	queryResult := func(managed bool) {
		mock.ExpectQuery(query).WithArgs(account).WillReturnRows(sqlmock.NewRows([]string{"managed"}).AddRow(managed))
	}
	queryResult(false)
	queryResult(true)

	request := func(ctx context.Context) <-chan error {
		ch := make(chan error, 1)
		go func() { ch <- r.CheckLegacyAuthConnectionEgress(ctx, account) }()
		return ch
	}
	first := request(ctx)
	// The first cohort has started its SQL call, but our only connection
	// is occupied. Arrivals now MUST NOT receive its earlier grant.
	require.Eventually(t, func() bool { return db.Stats().WaitCount == 1 }, time.Second, time.Millisecond)
	const n = 12
	waiters := make([]<-chan error, n)
	for i := range waiters {
		waiters[i] = request(ctx)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	cancelled := request(cancelCtx)
	require.Eventually(t, func() bool {
		r.legacyEgress.mu.Lock()
		defer r.legacyEgress.mu.Unlock()
		q := r.legacyEgress.pending[account]
		return len(q) == 1 && q[0].waiters == n+1
	}, time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-cancelled, context.Canceled)
	require.NoError(t, conn.Close())
	require.NoError(t, <-first)
	var firstRejection error
	for _, answer := range waiters {
		err := <-answer
		var app *infraerrors.ApplicationError
		require.ErrorAs(t, err, &app)
		require.Equal(t, "OPENAI_CONNECTION_SELECTION_CHANGED", app.Reason)
		require.False(t, err == firstRejection, "application errors are owned by each waiter")
		firstRejection = err
	}
	// Removal/pause then reactivation; no completed deny or grant is cached.
	mock.ExpectQuery(query).WithArgs(account).WillReturnRows(sqlmock.NewRows([]string{"managed"}))
	var unavailable *service.OpenAITurnAdmissionError
	require.ErrorAs(t, r.CheckLegacyAuthConnectionEgress(ctx, account), &unavailable)
	require.Equal(t, "account_ineligible", unavailable.Reason)
	queryResult(false)
	require.NoError(t, r.CheckLegacyAuthConnectionEgress(ctx, account))
	failure := errors.New("primary unavailable")
	mock.ExpectQuery(query).WithArgs(account).WillReturnError(failure)
	require.ErrorIs(t, r.CheckLegacyAuthConnectionEgress(ctx, account), failure)
	require.NoError(t, mock.ExpectationsWereMet())
}
