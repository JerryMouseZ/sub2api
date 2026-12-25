package repository

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// Share only a lock taken AFTER every included caller joined the batch. Never
// let a later request consume an in-flight snapshot. Each callback obtains its
// own Redis slot under that same primary account-row fence; the transaction
// must finish before any callback's result is returned to its caller.
const (
	upstreamAdmissionBatchLimit      = 32
	upstreamAdmissionPendingLimit    = 4096
	upstreamAdmissionTotalLimit      = 8192
	upstreamAdmissionParallelBatches = 32
	upstreamAdmissionLockTimeout     = 5 * time.Second
)

var errUpstreamAdmissionQueueFull = errors.New("upstream admission queue is full")

type upstreamAdmissionLocker func(context.Context, int64, func(*service.Account) error) error

type upstreamAdmissionCall struct {
	ctx   context.Context
	apply func(*service.Account) error
	done  chan struct{}
	err   error
}

type upstreamPoolAdmissionLanes struct {
	mu      sync.Mutex
	active  map[int64][]*upstreamAdmissionCall
	total   int
	permits chan struct{}
}

func (l *upstreamPoolAdmissionLanes) apply(ctx context.Context, id int64, lock upstreamAdmissionLocker, fn func(*service.Account) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c := &upstreamAdmissionCall{ctx: ctx, apply: fn, done: make(chan struct{})}
	l.mu.Lock()
	if l.active == nil {
		l.active = make(map[int64][]*upstreamAdmissionCall)
		l.permits = make(chan struct{}, upstreamAdmissionParallelBatches)
	}
	queue, running := l.active[id]
	if len(queue) >= upstreamAdmissionPendingLimit || l.total >= upstreamAdmissionTotalLimit {
		l.mu.Unlock()
		return errUpstreamAdmissionQueueFull
	}
	l.active[id] = append(queue, c)
	l.total++
	l.mu.Unlock()
	if !running {
		go l.drain(id, lock)
	}
	select {
	case <-c.done:
	case <-ctx.Done():
		l.mu.Lock()
		if queue := l.active[id]; len(queue) > 0 {
			if idx := slices.Index(queue, c); idx >= 0 {
				l.active[id] = slices.Delete(queue, idx, idx+1)
				l.total--
				l.mu.Unlock()
				return ctx.Err()
			}
		}
		l.mu.Unlock()
		// The worker owns this callback. Let it finish and publish the
		// outcome so acquireAfterRuntimeChecks can release a granted slot.
		<-c.done
	}
	if c.err != nil {
		return c.err
	}
	return ctx.Err()
}

func (l *upstreamPoolAdmissionLanes) drain(id int64, lock upstreamAdmissionLocker) {
	for {
		l.mu.Lock()
		queue := l.active[id]
		if len(queue) == 0 {
			delete(l.active, id)
			l.mu.Unlock()
			return
		}
		n := min(len(queue), upstreamAdmissionBatchLimit)
		batch := queue[:n:n]
		l.active[id] = queue[n:]
		l.mu.Unlock()
		// Reserve a bounded global transaction budget before taking a
		// connection. A very wide burst cannot starve other write paths.
		timer := time.NewTimer(upstreamAdmissionLockTimeout)
		select {
		case l.permits <- struct{}{}:
			timer.Stop()
			runUpstreamAdmissionBatch(id, lock, batch)
			<-l.permits
		case <-timer.C:
			for _, c := range batch {
				c.err = context.DeadlineExceeded
				close(c.done)
			}
		}
		l.mu.Lock()
		l.total -= len(batch)
		l.mu.Unlock()
		clear(batch)
	}
}

func runUpstreamAdmissionBatch(id int64, lock upstreamAdmissionLocker, batch []*upstreamAdmissionCall) {
	defer func() {
		if v := recover(); v != nil {
			for _, c := range batch {
				if c.err == nil {
					c.err = fmt.Errorf("upstream admission transaction panicked (%T)", v)
				}
			}
		}
		for _, c := range batch {
			close(c.done)
		}
	}()
	// Avoid mutating the slice backing the group: canceled callers still
	// need their completion signals, even if the entire cohort is canceled.
	ready := make([]*upstreamAdmissionCall, 0, len(batch))
	for _, c := range batch {
		if c.err = c.ctx.Err(); c.err == nil {
			ready = append(ready, c)
		}
	}
	if len(ready) == 0 {
		return
	}
	// One participant cannot cancel another participant's row fence. The
	// Redis callback still uses its original per-request context.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	timer := time.AfterFunc(upstreamAdmissionLockTimeout, cancel)
	defer timer.Stop()
	err := lock(ctx, id, func(a *service.Account) error {
		// Bound waiting for the row and finishing the transaction, but do
		// not expire the shared fence halfway through a Redis acquisition.
		// Each callback has its original request context and Redis timeout.
		if !timer.Stop() || ctx.Err() != nil {
			return context.DeadlineExceeded
		}
		var wg sync.WaitGroup
		for _, c := range ready {
			c := c
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() {
					if v := recover(); v != nil {
						c.err = fmt.Errorf("upstream admission callback panicked (%T)", v)
					}
				}()
				if c.err = c.ctx.Err(); c.err != nil {
					return
				}
				// The locked projection has scalar fields and a scalar-only
				// Extra map. Never hand one mutable DTO to multiple callbacks.
				account := *a
				account.Extra = copyJSONMap(a.Extra)
				c.err = c.apply(&account)
			}()
		}
		wg.Wait()
		timer.Reset(upstreamAdmissionLockTimeout)
		// A rejected/failed Redis acquisition is local to that request.
		// This read-only row fence commits for its successful neighbors.
		return nil
	})
	if err != nil {
		for _, c := range ready {
			if c.err == nil {
				c.err = err
			}
		}
	}
}
