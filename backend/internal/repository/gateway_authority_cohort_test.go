package repository

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestGatewayAuthorityCohort(t *testing.T) {
	for _, kind := range []string{"oauth", "apikey"} {
		t.Run(kind, func(t *testing.T) {
			r, m := turnReadFixture(t)
			r.routeReads = make(chan struct{}, 1)
			r.routeReads <- struct{}{}
			rows := func(paused bool) *sqlmock.Rows {
				return sqlmock.NewRows([]string{"id", "platform", "type", "credentials", routePause, routeLinks, routeProxy, routeOrigin, routePolicies}).AddRow(7, "openai", kind, []byte(`{"nested":[1]}`), paused, []byte(`[{"account_id":7,"group_id":9}]`), nil, nil, []byte(`[{"id":9,"model_routing":{"m":[7]}}]`))
			}
			for _, paused := range []bool{false, true} {
				m.ExpectQuery("SELECT .*json_agg.*FROM groups g.*FROM \"accounts\"").WithArgs(int64(9), int64(7)).WillReturnRows(rows(paused))
			}
			type result struct {
				a   *service.Account
				g   *service.Group
				err error
			}
			get := func(out chan result) {
				a, g, err := r.GatewayRequestAccount(t.Context(), 7, 9)
				out <- result{a, g, err}
			}
			first := make(chan result, 1)
			go get(first)
			l := r.routeSnapshots
			key := freshRouteSnapshotKey{kind: "schedule", id: 7, groupID: 9}
			require.Eventually(t, func() bool {
				l.mu.Lock()
				defer l.mu.Unlock()
				q, ok := l.pending[key]
				return ok && len(q) == 0
			}, time.Second, time.Millisecond)
			const n = 32
			out := make(chan result, n)
			for range n {
				go get(out)
			}
			require.Eventually(t, func() bool {
				l.mu.Lock()
				defer l.mu.Unlock()
				q := l.pending[key]
				return len(q) == 1 && q[0].waiters == n
			}, time.Second, time.Millisecond)
			<-r.routeReads
			v := <-first
			require.NoError(t, v.err)
			require.False(t, v.a.PerformancePaused)
			for range n {
				v = <-out
				require.NoError(t, v.err)
				require.True(t, v.a.PerformancePaused)
				require.Equal(t, []int64{7}, v.g.ModelRouting["m"])
				v.g.ModelRouting["m"][0] = 99
				require.Equal(t, []any{float64(1)}, v.a.Credentials["nested"])
				v.a.Credentials["nested"].([]any)[0] = nil
			}
		})
	}
}

func TestGatewayAuthorityScopes(t *testing.T) {
	r, m := turnReadFixture(t)
	ctx := t.Context()
	require.False(t, r.canShareFreshAuthority(service.WithObserverScope(ctx, []int64{9})))
	require.False(t, r.canShareFreshAuthority(dbent.NewTxContext(ctx, &dbent.Tx{})))
	// Block the primary. Different scopes must each seal their own read before
	// any SQL is allowed to complete, including the stricter gateway predicate.
	r.routeReads = make(chan struct{}, 1)
	r.routeReads <- struct{}{}
	m.MatchExpectationsInOrder(false)
	m.ExpectQuery("NOT EXISTS .*openai_auth_connection_policies").WithArgs(int64(9), int64(7)).WillReturnRows(turnReadRows())
	pairs := [][2]int64{{7, 9}, {8, 9}, {7, 10}}
	for _, pair := range pairs {
		m.ExpectQuery("FROM \"accounts\"").WithArgs(pair[1], pair[0]).WillReturnRows(turnReadRows())
	}
	errs := make(chan error, 4)
	for _, pair := range pairs {
		go func() { _, _, err := r.GatewayRequestAccount(ctx, pair[0], pair[1]); errs <- err }()
	}
	go func() { _, err := r.GetOpenAITurnAdmissionSnapshot(ctx, 7, 9); errs <- err }()
	l := r.routeSnapshots
	require.Eventually(t, func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return len(l.pending) == 4
	}, time.Second, time.Millisecond)
	<-r.routeReads
	for range 4 {
		require.ErrorIs(t, <-errs, service.ErrAccountNotFound)
	}
}

// Count actual sealed loader invocations. Yield to simulate primary I/O
// without a socket or a fixed sleep dominating the allocation benchmark.
func BenchmarkGatewayAuthority(b *testing.B) {
	for _, workers := range []int{1, 32, 256} {
		b.Run(fmt.Sprintf("callers=%d", workers), func(b *testing.B) {
			var lanes freshRouteSnapshotLanes
			key := freshRouteSnapshotKey{kind: "schedule", id: 7, groupID: 9}
			var reads atomic.Int64
			rows := []*dbent.Account{{ID: 7, Extra: map[string]any{"nested": []any{"v"}}}}
			load := func(context.Context) ([]*dbent.Account, error) {
				reads.Add(1)
				runtime.Gosched()
				return rows, nil
			}
			var wg sync.WaitGroup
			ctx := b.Context()
			b.ReportAllocs()
			b.ResetTimer()
			for i := range workers {
				wg.Go(func() {
					for j := i; j < b.N; j += workers {
						if _, err := lanes.read(ctx, key, load); err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
			b.ReportMetric(float64(reads.Load())/float64(b.N), "primary-reads/op")
		})
	}
}
