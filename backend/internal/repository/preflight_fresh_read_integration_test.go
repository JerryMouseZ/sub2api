//go:build integration

package repository

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestPreflightFreshCommittedDebitAndModerationFence(t *testing.T) {
	r, cmd, _, _ := durableBillingFixture(t)
	id := cmd.UserID
	ctx := t.Context()
	m := &contentModerationRepository{db: r.db}
	version, err := m.GetModerationUserVersion(ctx, id)
	require.NoError(t, err)
	require.Zero(t, version)

	// Delay delivery of the first real MVCC result: merely overlapping this
	// active reader must not let a reserve read share its pre-debit balance.
	firstRead := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	var reads atomic.Int64
	query := func(ctx context.Context, id int64) (float64, error) {
		balance, err := r.readEffectiveBillingBalance(ctx, id)
		if reads.Add(1) == 1 {
			close(firstRead)
			<-release
		}
		return balance, err
	}
	type result struct {
		value float64
		err   error
	}
	first := make(chan result, 1)
	go func() { v, e := r.balances.read(ctx, id, query); first <- result{v, e} }()
	<-firstRead
	tx, err := r.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, "INSERT INTO billing_balance_pending(user_id,stripe,amount_usd,event_count) VALUES($1,1,100.1,1)", id)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "INSERT INTO content_moderation_user_state(user_id,version) VALUES($1,9)", id)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	version, err = m.GetModerationUserVersion(ctx, id)
	require.NoError(t, err)
	require.EqualValues(t, 9, version)
	const N = 20
	out := make(chan result, N)
	for range N {
		go func() { v, e := r.EffectiveBillingBalance(ctx, id); out <- result{v, e} }()
	}
	require.Eventually(t, func() bool {
		r.balances.mu.Lock()
		defer r.balances.mu.Unlock()
		p := r.balances.next[id]
		return p != nil && p.size == N
	}, 2*time.Second, time.Millisecond)
	release <- struct{}{}
	original := <-first
	require.NoError(t, original.err)
	require.Equal(t, 100., original.value)
	for range N {
		now := <-out
		require.NoError(t, now.err)
		require.InDelta(t, -.1, now.value, 1e-10)
	}
	require.EqualValues(t, 2, reads.Load(), "only one post-debit SQL snapshot for these simultaneous reserves")

	_, err = r.db.ExecContext(ctx, "UPDATE users SET deleted_at=now() WHERE id=$1", id)
	require.NoError(t, err)
	_, err = m.GetModerationUserVersion(ctx, id)
	require.ErrorIs(t, err, service.ErrUserNotFound)
	_, err = r.EffectiveBillingBalance(ctx, id)
	require.ErrorIs(t, err, service.ErrUserNotFound)
}
