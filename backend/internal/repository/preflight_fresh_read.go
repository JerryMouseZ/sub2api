package repository

import (
	"context"
	"fmt"
	"sync"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// freshPreflightReads shares an immutable scalar query result *only* among
// calls that arrived before the query began. Unlike singleflight, a new caller
// never joins an in-flight SQL snapshot, even for the same subject. Once the
// query ends, its result is never cached. Use only for request-independent,
// read-only SQL on this repository's primary DB, keyed by all SQL arguments.
type freshPreflightReads[V int64 | float64] struct {
	mu     sync.Mutex
	next   map[int64]*preflightReadGroup[V] // present nil => one query running
	queued int                              // includes dispatched groups until the query returns
}

type preflightReadGroup[V int64 | float64] struct {
	base       context.Context
	done       chan struct{}
	cancel     context.CancelFunc // non-nil only once detached for dispatch
	size, live int
	val        V
	err        error
}

const (
	preflightReadKeys     = 256
	preflightReadPerGroup = 1024
	preflightReadTotal    = 8192
)

func (g *freshPreflightReads[V]) read(ctx context.Context, id int64, query func(context.Context, int64) (V, error)) (V, error) {
	var zero V
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	// A request that owns a SQL timing collector or an explicit transaction
	// or observer scope must keep its original query context and accounting.
	_, scoped := service.ObserverGroupIDs(ctx)
	if scoped || dbent.TxFromContext(ctx) != nil || servertiming.Active(ctx) {
		return query(ctx, id)
	}
	g.mu.Lock()
	group, running := g.next[id]
	if !running {
		// The uncontended call does no scheduling and retains its own context.
		// Overflow falls back to the original SQL path, not to a guessed result
		// or an artificial error (a reservation caller may fail open on error).
		if len(g.next) >= preflightReadKeys {
			g.mu.Unlock()
			return query(ctx, id)
		}
		if g.next == nil {
			g.next = make(map[int64]*preflightReadGroup[V])
		}
		g.next[id] = nil
		g.mu.Unlock()
		defer g.advance(id, query)
		return query(ctx, id)
	}
	if g.queued >= preflightReadTotal || (group != nil && group.size >= preflightReadPerGroup) {
		g.mu.Unlock()
		return query(ctx, id)
	}
	if group == nil {
		group = &preflightReadGroup[V]{base: context.WithoutCancel(ctx), done: make(chan struct{})}
		g.next[id] = group
	}
	group.size++
	group.live++
	g.queued++
	g.mu.Unlock()

	select {
	case <-ctx.Done():
		g.mu.Lock()
		group.live--
		if group.live == 0 && group.cancel != nil {
			group.cancel()
		}
		g.mu.Unlock()
		return zero, ctx.Err()
	case <-group.done:
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		return group.val, group.err
	}
}

func (g *freshPreflightReads[V]) advance(id int64, query func(context.Context, int64) (V, error)) {
	g.mu.Lock()
	group := g.next[id]
	if group == nil || group.live == 0 {
		if group != nil {
			g.queued -= group.size
		}
		delete(g.next, id)
		g.mu.Unlock()
		return
	}
	// Freeze membership *before* the authoritative query, not at completion.
	// Arrivals now form the next group. Do not sleep to fill a group.
	g.next[id] = nil
	read, cancel := context.WithCancel(group.base)
	group.cancel = cancel
	g.mu.Unlock()
	go func() {
		defer func() {
			if p := recover(); p != nil {
				group.err = fmt.Errorf("preflight read panicked (%T)", p)
			}
			cancel()
			g.mu.Lock()
			g.queued -= group.size
			close(group.done)
			g.mu.Unlock()
			g.advance(id, query)
		}()
		group.val, group.err = query(read, id)
	}()
}
