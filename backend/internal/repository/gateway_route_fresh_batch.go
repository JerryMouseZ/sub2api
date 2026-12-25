package repository

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/ent/predicate"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// Share exactly one authoritative statement among callers already waiting
// for the SAME request-independent projection. No TTL, no reuse of started or
// completed reads. Scoped/transactional readers keep their original semantics.
type freshRouteSnapshotKey struct {
	kind    string
	id      int64
	groupID int64
	target  string
}

// freshReadLanes groups identical, committed, read-only projections. It does
// not cache grants: the worker seals each cohort before it starts the read.
// V must be immutable until all consumers return, or cloned by its caller.
type freshReadBatch[V any] struct {
	waiters int
	live    int
	load    func(context.Context) (V, error)
	done    chan struct{}
	value   V
	err     error
}

type freshReadLanes[K comparable, V any] struct {
	mu      sync.Mutex
	pending map[K][]*freshReadBatch[V]
	total   int
}

type freshRouteSnapshotLanes struct {
	freshReadLanes[freshRouteSnapshotKey, []*dbent.Account]
	pauses  freshReadLanes[int64, bool]
	runtime freshReadLanes[int64, optionalAIOpsRuntime]
}

type optionalAIOpsRuntime struct {
	state service.AIOpsRuntime
	found bool
}

// Never cross a transaction, scoped observer, non-primary Ent reader, or pool.
func (r *accountRepository) canShareFreshAuthority(ctx context.Context) bool {
	_, observer := service.ObserverGroupIDs(ctx)
	db, primary := r.sql.(*sql.DB)
	return r.routeSnapshots != nil && primary && db != nil && dbent.TxFromContext(ctx) == nil && !observer && !servertiming.Active(ctx)
}

func (r *accountRepository) readFreshRouteSnapshot(ctx context.Context, key freshRouteSnapshotKey, filter predicate.Account, policyID *int64) ([]*dbent.Account, error) {
	if !r.canShareFreshAuthority(ctx) {
		return r.readRouteEntities(ctx, filter, policyID)
	}
	return r.routeSnapshots.read(ctx, key, func(read context.Context) ([]*dbent.Account, error) {
		return r.readRouteEntities(read, filter, policyID)
	})
}

func (l *freshRouteSnapshotLanes) read(ctx context.Context, key freshRouteSnapshotKey, load func(context.Context) ([]*dbent.Account, error)) ([]*dbent.Account, error) {
	rows, err := l.freshReadLanes.read(ctx, key, load)
	if err != nil {
		return nil, err
	}
	return copyFreshRouteRows(rows), nil
}

func (l *freshReadLanes[K, V]) read(ctx context.Context, key K, load func(context.Context) (V, error)) (V, error) {
	var zero V
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	l.mu.Lock()
	if l.pending == nil {
		l.pending = make(map[K][]*freshReadBatch[V])
	}
	if l.total >= upstreamAdmissionTotalLimit {
		l.mu.Unlock()
		return zero, errUpstreamAdmissionQueueFull
	}
	queue, running := l.pending[key]
	var b *freshReadBatch[V]
	if len(queue) > 0 && queue[len(queue)-1].waiters < 64 {
		b = queue[len(queue)-1]
	} else {
		if len(queue) >= 64 {
			l.mu.Unlock()
			return zero, errUpstreamAdmissionQueueFull
		}
		b = &freshReadBatch[V]{done: make(chan struct{}), load: load}
		l.pending[key] = append(queue, b)
	}
	b.waiters++
	b.live++
	l.total++
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		b.live--
		l.mu.Unlock()
	}()
	if !running {
		go l.drain(key)
	}
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-b.done:
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if b.err != nil {
			return zero, b.err
		}
		return b.value, nil
	}
}

// While the previous read is in progress, arrivals form the next cohort.
// Serializing only this exact projection avoids flooding the pool during
// overload and keeps every read's start after all its callers have joined.
func (l *freshReadLanes[K, V]) drain(key K) {
	for {
		l.mu.Lock()
		queue := l.pending[key]
		if len(queue) == 0 {
			delete(l.pending, key)
			l.mu.Unlock()
			return
		}
		b := queue[0]
		queue[0] = nil
		l.pending[key] = queue[1:]
		live := b.live
		l.mu.Unlock()
		if live == 0 {
			close(b.done)
		} else {
			runFreshReadBatch(b)
		}
		l.mu.Lock()
		l.total -= b.waiters
		l.mu.Unlock()
	}
}

func runFreshReadBatch[V any](b *freshReadBatch[V]) {
	defer close(b.done)
	defer func() {
		if v := recover(); v != nil {
			b.err = fmt.Errorf("route snapshot read panicked (%T)", v)
		}
	}()
	read, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	b.value, b.err = b.load(read)
	b.load = nil
}

// Ent projections have no loaded edges. The immutable selectValues are read
// only by routeJSON/Value. Every caller owns its account's fields and nested
// JSON; in particular an adaptor cannot change a neighbor's credentials.
func copyFreshRouteRows(rows []*dbent.Account) []*dbent.Account {
	out := make([]*dbent.Account, len(rows))
	for i, row := range rows {
		if row == nil {
			continue
		}
		a := *row
		a.DeletedAt = copyRoutePointer(row.DeletedAt)
		a.Notes = copyRoutePointer(row.Notes)
		a.ProxyID = copyRoutePointer(row.ProxyID)
		a.ProxyFallbackOriginID = copyRoutePointer(row.ProxyFallbackOriginID)
		a.LoadFactor = copyRoutePointer(row.LoadFactor)
		a.ErrorMessage = copyRoutePointer(row.ErrorMessage)
		a.LastUsedAt = copyRoutePointer(row.LastUsedAt)
		a.ExpiresAt = copyRoutePointer(row.ExpiresAt)
		a.RateLimitedAt = copyRoutePointer(row.RateLimitedAt)
		a.RateLimitResetAt = copyRoutePointer(row.RateLimitResetAt)
		a.OverloadUntil = copyRoutePointer(row.OverloadUntil)
		a.TempUnschedulableUntil = copyRoutePointer(row.TempUnschedulableUntil)
		a.TempUnschedulableReason = copyRoutePointer(row.TempUnschedulableReason)
		a.SessionWindowStart = copyRoutePointer(row.SessionWindowStart)
		a.SessionWindowEnd = copyRoutePointer(row.SessionWindowEnd)
		a.SessionWindowStatus = copyRoutePointer(row.SessionWindowStatus)
		a.ParentAccountID = copyRoutePointer(row.ParentAccountID)
		a.Credentials = copyRouteJSONMap(row.Credentials)
		a.Extra = copyRouteJSONMap(row.Extra)
		out[i] = &a
	}
	return out
}

func copyRoutePointer[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func copyRouteJSONMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = copyRouteJSON(v)
	}
	return out
}

func copyRouteJSON(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return copyRouteJSONMap(x)
	case []any:
		if x == nil {
			return x
		}
		out := make([]any, len(x))
		for i, v := range x {
			out[i] = copyRouteJSON(v)
		}
		return out
	default:
		// PostgreSQL JSON into map[string]any produces only these containers
		// and immutable scalars (string, number, bool, nil).
		return v
	}
}
