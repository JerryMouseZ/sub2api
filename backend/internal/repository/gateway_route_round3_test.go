package repository

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func round3TurnRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"id", "platform", "type", "status", "schedulable", "parent_account_id", "credentials", routePause, routeLinks, routeProxy, routeOrigin, routeAuthManaged, routeAuthConnections, routeAuthAffinity})
}

func TestFreshNativeTurnCoalescesOnlyWaitingRequests(t *testing.T) {
	r, m := turnReadFixture(t)
	r.routeReads = make(chan struct{}, 1)
	r.routeReads <- struct{}{}
	seed := func(paused bool) *sqlmock.Rows {
		return round3TurnRows().AddRow(7, "openai", "apikey", "active", true, nil, []byte(`{"nested":{"v":"one"}}`), paused, nil, nil, nil, false, nil, nil)
	}
	// Neither statement references the API key / per-request session pin.
	m.ExpectQuery(turnReadRE).WithArgs(int64(7)).WillReturnRows(seed(false))
	m.ExpectQuery(turnReadRE).WithArgs(int64(7)).WillReturnRows(seed(true))
	type res struct {
		snap *service.OpenAITurnAdmissionSnapshot
		err  error
	}
	get := func(i int) res {
		s, err := r.GetOpenAITurnAdmissionSnapshotWithAffinity(t.Context(), 7, 0, int64(i), fmt.Sprintf("session-%d", i))
		return res{s, err}
	}
	key := freshRouteSnapshotKey{kind: "openai-turn", id: 7}
	l := r.routeSnapshots
	first := make(chan res, 1)
	go func() { first <- get(1) }()
	require.Eventually(t, func() bool { l.mu.Lock(); defer l.mu.Unlock(); q, ok := l.pending[key]; return ok && len(q) == 0 }, time.Second, time.Millisecond)
	const n = 10
	out := make(chan res, n)
	for i := range n {
		go func(i int) { out <- get(i + 2) }(i)
	}
	require.Eventually(t, func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		q := l.pending[key]
		return len(q) == 1 && q[0].waiters == n
	}, time.Second, time.Millisecond)
	<-r.routeReads
	initial := <-first
	require.NoError(t, initial.err)
	require.False(t, initial.snap.Account.PerformancePaused)
	for range n {
		v := <-out
		require.NoError(t, v.err)
		require.True(t, v.snap.Account.PerformancePaused)
		require.True(t, v.snap.AuthPolicyAttested)
		require.False(t, v.snap.AffinityAttested)
		nested := v.snap.Account.Credentials["nested"].(map[string]any)
		require.Equal(t, "one", nested["v"])
		nested["v"] = "local"
	}
	m.ExpectQuery(turnReadRE).WithArgs(int64(7)).WillReturnRows(round3TurnRows())
	_, err := r.GetOpenAITurnAdmissionSnapshotWithAffinity(t.Context(), 7, 0, 2, "session-2")
	require.ErrorIs(t, err, service.ErrAccountNotFound)
}

func TestFreshTurnManagedAffinityAlwaysUsesOwnFullSnapshot(t *testing.T) {
	r, m := turnReadFixture(t)
	for key := int64(1); key <= 2; key++ {
		session := fmt.Sprintf("session-%d", key)
		pin := fmt.Sprintf("pin-%d", key)
		m.ExpectQuery(turnReadRE).WithArgs(int64(7)).WillReturnRows(round3TurnRows().AddRow(7, "openai", "apikey", "active", true, nil, nil, false, nil, nil, nil, true, nil, nil))
		m.ExpectQuery("openai_auth_connection_affinity").WithArgs(key, session, int64(7)).WillReturnRows(round3TurnRows().AddRow(7, "openai", "apikey", "active", true, nil, nil, true, nil, nil, nil, true, nil, pin))
		s, err := r.GetOpenAITurnAdmissionSnapshotWithAffinity(t.Context(), 7, 0, key, session)
		require.NoError(t, err)
		require.True(t, s.AuthPolicyAttested)
		require.True(t, s.Account.PerformancePaused, "return the FULL later read (including a later veto), not a mixed pin and account")
		require.Equal(t, pin, s.PinnedAuthConnectionID)
		require.True(t, s.AffinityAttested)
	}
}

func TestFreshPauseVetoAndCancelledWaiter(t *testing.T) {
	r, m := turnReadFixture(t)
	const pauseRE = "SELECT account_id FROM account_performance_monitors WHERE paused"
	m.ExpectQuery(pauseRE).WillReturnRows(sqlmock.NewRows([]string{"account_id"}).AddRow(7))
	first := make(chan error, 1)
	entered, release := make(chan struct{}), make(chan struct{})
	l := &r.routeSnapshots.pauses
	go func() {
		_, err := l.read(t.Context(), 7, func(ctx context.Context) (bool, error) {
			close(entered)
			select {
			case <-release:
				return false, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		})
		first <- err
	}()
	<-entered
	var wg sync.WaitGroup
	var mctx [2]context.Context
	mctx[0] = t.Context()
	var cancel context.CancelFunc
	mctx[1], cancel = context.WithCancel(t.Context())
	var paused [2]map[int64]bool
	var errs [2]error
	for i := range 2 {
		wg.Add(1)
		go func(i int) { defer wg.Done(); paused[i], errs[i] = r.PerformancePaused(mctx[i], []int64{7}) }(i)
	}
	require.Eventually(t, func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		q := l.pending[7]
		return len(q) == 1 && q[0].waiters == 2
	}, time.Second, time.Millisecond)
	cancel()
	close(release)
	require.NoError(t, <-first)
	wg.Wait()
	require.NoError(t, errs[0])
	require.True(t, paused[0][7])
	require.ErrorIs(t, errs[1], context.Canceled)
	require.Nil(t, paused[1])
}

func TestFreshAuthorityNeverSharesObserverOrAlternatePrimary(t *testing.T) {
	r, _ := turnReadFixture(t)
	require.True(t, r.canShareFreshAuthority(t.Context()))
	require.False(t, r.canShareFreshAuthority(servertiming.WithCollector(t.Context(), servertiming.New(time.Now()))))
	require.False(t, r.canShareFreshAuthority(service.WithObserverScope(t.Context(), []int64{})))
	require.False(t, r.canShareFreshAuthority(service.WithObserverScope(t.Context(), []int64{1})))
	scoped := *r
	scoped.sql = r.client
	require.False(t, scoped.canShareFreshAuthority(t.Context()))
}
