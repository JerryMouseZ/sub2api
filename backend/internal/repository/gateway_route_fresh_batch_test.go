package repository

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/stretchr/testify/require"
)

func TestFreshRouteCohortNeverSharesAStartedRead(t *testing.T) {
	var l freshRouteSnapshotLanes
	var reads atomic.Int32
	key := freshRouteSnapshotKey{kind: "schedule-parent", id: 7}
	started, release := make(chan struct{}), make(chan struct{})
	load := func(ctx context.Context) ([]*dbent.Account, error) {
		n := reads.Add(1)
		if n == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		id := int64(n)
		return []*dbent.Account{{ID: id, ParentAccountID: &id, Credentials: map[string]any{"nested": []any{map[string]any{"name": "fresh"}}}}}, nil
	}
	first := make(chan []*dbent.Account, 1)
	go func() { v, _ := l.read(t.Context(), key, load); first <- v }()
	<-started
	const n = 12
	var wg sync.WaitGroup
	rows := make([][]*dbent.Account, n)
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func(i int) { defer wg.Done(); rows[i], errs[i] = l.read(t.Context(), key, load) }(i)
	}
	require.Eventually(t, func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		q := l.pending[key]
		return len(q) == 1 && q[0].waiters == n
	}, time.Second, time.Millisecond)
	close(release)
	require.Equal(t, int64(1), (<-first)[0].ID)
	wg.Wait()
	require.Equal(t, int32(2), reads.Load())
	for i := range n {
		require.NoError(t, errs[i])
		require.Equal(t, int64(2), rows[i][0].ID)
	}
	*rows[0][0].ParentAccountID = 99
	rows[0][0].Credentials["nested"].([]any)[0].(map[string]any)["name"] = "changed"
	require.Equal(t, int64(2), *rows[1][0].ParentAccountID)
	require.Equal(t, "fresh", rows[1][0].Credentials["nested"].([]any)[0].(map[string]any)["name"])
	current, err := l.read(t.Context(), key, load)
	require.NoError(t, err)
	require.Equal(t, int64(3), current[0].ID)
}
