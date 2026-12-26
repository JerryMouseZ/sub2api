package service

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	outboxBatchLimit = 128
	outboxBatchWait  = 5 * time.Millisecond

	pgWritersPerLane = 2
	pgCoalesceLimit  = outboxBatchLimit
	pgBatchWait      = 2 * time.Millisecond

	pgAsyncSettleWorkers     = 128
	pgAsyncSettleQueueSize   = 8192
	sqliteAsyncSettleWorkers = 8
	sqliteAsyncSettleQueue   = 512
)

// Senders transfer immutable data, never pointers into the caller's usage log.
// The reply channel is also the memory barrier for the per-ticket results.
type outboxWrite struct {
	insert  *outboxTicket
	id      int64
	state   int
	due     int64
	changed bool
	err     error
	done    chan struct{}
}

type outboxWriter struct {
	mu                                sync.RWMutex
	closed                            bool
	in                                chan *outboxWrite // SQLite writes or PostgreSQL intake
	transitions                       chan *outboxWrite
	pgWorkers                         sync.WaitGroup
	inCollectSem                      chan struct{}
	transCollectSem                   chan struct{}
	stopped                           chan struct{}
	settleMu                          sync.RWMutex
	settleClosed                      bool
	settleCh                          chan func()
	settleWg                          sync.WaitGroup
	closeOnce                         sync.Once
	closeErr                          error
	transactions, operations, largest atomic.Uint64
}

func (o *usageOutbox) startWriter() {
	w := &o.writer
	if o.pg != nil {
		w.in = make(chan *outboxWrite, pgWritersPerLane*outboxBatchLimit)
		w.transitions = make(chan *outboxWrite, pgWritersPerLane*outboxBatchLimit)
		w.inCollectSem = make(chan struct{}, 1)
		w.inCollectSem <- struct{}{}
		w.transCollectSem = make(chan struct{}, 1)
		w.transCollectSem <- struct{}{}
		for range pgWritersPerLane {
			w.pgWorkers.Go(func() { o.writePostgresLoop(w.in, w.inCollectSem) })
			w.pgWorkers.Go(func() { o.writePostgresLoop(w.transitions, w.transCollectSem) })
		}
		w.startSettleWorkers(pgAsyncSettleWorkers, pgAsyncSettleQueueSize)
		return
	}
	w.in = make(chan *outboxWrite)
	w.stopped = make(chan struct{})
	go o.writeLoop()
	w.startSettleWorkers(sqliteAsyncSettleWorkers, sqliteAsyncSettleQueue)
}

func (w *outboxWriter) startSettleWorkers(workers, queueSize int) {
	if workers <= 0 || queueSize <= 0 {
		return
	}
	w.settleCh = make(chan func(), queueSize)
	for range workers {
		w.settleWg.Go(func() {
			for fn := range w.settleCh {
				fn()
			}
		})
	}
}

func (o *usageOutbox) enqueueSettlement(fn func()) bool {
	if o == nil || fn == nil {
		return false
	}
	w := &o.writer
	w.settleMu.RLock()
	if w.settleClosed || w.settleCh == nil {
		w.settleMu.RUnlock()
		return false
	}
	select {
	case w.settleCh <- fn:
		w.settleMu.RUnlock()
		return true
	default:
		w.settleMu.RUnlock()
		return false
	}
}

// No unbounded in-memory queue. Before handoff the caller can time out; after
// handoff it waits for the transaction outcome even if the HTTP client left.
func (o *usageOutbox) write(x *outboxWrite) error {
	w := &o.writer
	w.mu.RLock()
	if w.closed {
		w.mu.RUnlock()
		return sql.ErrConnDone
	}
	in := w.in
	if x.insert == nil && w.transitions != nil {
		in = w.transitions
	}
	x.done = make(chan struct{})
	timer := time.NewTimer(outboxWriteTimeout)
	select {
	case in <- x:
		w.mu.RUnlock()
		timer.Stop()
	case <-timer.C:
		w.mu.RUnlock()
		return context.DeadlineExceeded
	}
	<-x.done
	return x.err
}

// Leader-coalesced per-lane collection: only one worker per lane collects at a
// time (serialized via a 1-token channel semaphore so synctest virtual time
// treats waiting workers as durably blocked) so concurrent bursts pack into full
// batches while the other worker commits.
func (o *usageOutbox) writePostgresLoop(in <-chan *outboxWrite, collectSem chan struct{}) {
	var buf [outboxBatchLimit]*outboxWrite
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		<-collectSem
		first, ok := <-in
		if !ok {
			collectSem <- struct{}{}
			return
		}
		batch := append(buf[:0], first)
		closed := false
	drainInitial:
		for len(batch) < outboxBatchLimit {
			select {
			case x, ok := <-in:
				if !ok {
					closed = true
					break drainInitial
				}
				batch = append(batch, x)
			default:
				break drainInitial
			}
		}
		if !closed && len(batch) < pgCoalesceLimit {
			if timer == nil {
				timer = time.NewTimer(pgBatchWait)
			} else {
				timer.Reset(pgBatchWait)
			}
		collect:
			for len(batch) < outboxBatchLimit {
				select {
				case x, ok := <-in:
					if !ok {
						break collect
					}
					batch = append(batch, x)
				case <-timer.C:
					break collect
				}
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		collectSem <- struct{}{}

		err := o.commitWrites(batch)
		for _, x := range batch {
			if err != nil {
				x.id, x.changed, x.err = 0, false, err
			}
			close(x.done)
		}
		clear(batch)
	}
}

func (o *usageOutbox) writeLoop() {
	w := &o.writer
	defer close(w.stopped)
	for first := range w.in {
		batch := make([]*outboxWrite, 1, outboxBatchLimit)
		batch[0] = first
		timer := time.NewTimer(outboxBatchWait)
	collect:
		for len(batch) < outboxBatchLimit {
			select {
			case x, ok := <-w.in:
				if !ok {
					break collect
				}
				batch = append(batch, x)
			case <-timer.C:
				break collect
			}
		}
		timer.Stop()
		err := o.commitWrites(batch)
		for _, x := range batch {
			if err != nil {
				x.id, x.changed, x.err = 0, false, err
			}
			close(x.done)
		}
	}
}

func (o *usageOutbox) close() error {
	currentUsageOutbox.CompareAndSwap(o, nil)
	currentWalletJournal.CompareAndSwap(o, nil)
	w := &o.writer
	w.closeOnce.Do(func() {
		w.settleMu.Lock()
		if !w.settleClosed && w.settleCh != nil {
			w.settleClosed = true
			close(w.settleCh)
		}
		w.settleMu.Unlock()
		w.settleWg.Wait()

		w.mu.Lock()
		w.closed = true
		close(w.in)
		if w.transitions != nil {
			close(w.transitions)
		}
		w.mu.Unlock()
		if w.stopped != nil {
			<-w.stopped
		} else {
			w.pgWorkers.Wait()
		}
		if o.pg != nil {
			w.closeErr = o.pg.Close()
		} else {
			w.closeErr = o.db.Close()
		}
	})
	return w.closeErr
}

// SQL failures abort the entire transaction. A duplicate key is a logical
// result for one caller, not a reason to lose the other requests' tickets.
func (o *usageOutbox) commitWrites(batch []*outboxWrite) error {
	if len(batch) == 0 {
		return nil
	}
	if len(batch) > outboxBatchLimit {
		return errors.New("invalid outbox batch size")
	}
	ctx, cancel := context.WithTimeout(context.Background(), outboxWriteTimeout)
	defer cancel()
	var err error
	if o.pg != nil {
		err = o.commitPostgres(ctx, batch)
	} else {
		err = o.commitSQLite(ctx, batch)
	}
	if err != nil {
		return err
	}
	o.writer.transactions.Add(1)
	o.writer.operations.Add(uint64(len(batch)))
	for cur := o.writer.largest.Load(); uint64(len(batch)) > cur; cur = o.writer.largest.Load() {
		if o.writer.largest.CompareAndSwap(cur, uint64(len(batch))) {
			break
		}
	}
	return nil
}

func (o *usageOutbox) commitSQLite(ctx context.Context, batch []*outboxWrite) error {
	tx, err := o.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var insert *sql.Stmt
	var added, removed, blocked int64
	for i := 0; i < len(batch); {
		x := batch[i]
		switch {
		case x.insert != nil:
			if insert == nil {
				insert, err = tx.PrepareContext(ctx, `INSERT INTO usage_outbox
                (request_id,api_key_id,fingerprint,payload,created_ms,due_ms,state)
                VALUES(?,?,?,?,?,?,?) ON CONFLICT(request_id,api_key_id) DO NOTHING RETURNING id`)
				if err != nil {
					return err
				}
			}
			t := x.insert
			err = insert.QueryRowContext(ctx, t.request, t.apiKey, t.fingerprint, t.payload, t.created, x.due, t.state).Scan(&x.id)
			if errors.Is(err, sql.ErrNoRows) {
				var fp string
				if err = tx.QueryRowContext(ctx, "SELECT fingerprint FROM usage_outbox WHERE request_id=? AND api_key_id=?", t.request, t.apiKey).Scan(&fp); err != nil {
					return err
				}
				x.err = ErrUsageBillingOutcomeUnknown
				if fp != t.fingerprint {
					x.err = ErrUsageBillingRequestConflict
				}
			} else if err != nil {
				return err
			} else {
				added++
				x.changed = true
			}
			i++
		case x.state == outboxDone:
			// Preserve command order across a late ACK and a re-insertion.
			end := i + 1
			for end < len(batch) && batch[end].insert == nil && batch[end].state == outboxDone {
				end++
			}
			n, err := deleteOutboxTickets(ctx, tx, batch[i:end])
			if err != nil {
				return err
			}
			removed += n
			i = end
		default:
			res, err := tx.ExecContext(ctx, `UPDATE usage_outbox SET state=max(state,?),attempts=attempts+1,due_ms=? WHERE id=? AND state IN (0,1)`, x.state, x.due, x.id)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			x.changed = n == 1
			if x.changed && x.state == outboxBlocked {
				blocked++
			}
			i++
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	o.staged.Add(uint64(added))
	o.pending.Add(added - removed - blocked)
	o.blocked.Add(blocked)
	return nil
}

// DELETE ... RETURNING identifies exactly which tickets were removed. A late
// or duplicate ACK cannot acknowledge a replacement row with the same key.
func deleteOutboxTickets(ctx context.Context, tx *sql.Tx, batch []*outboxWrite) (int64, error) {
	args := make([]any, len(batch))
	first := make(map[int64]*outboxWrite, len(batch))
	for i, x := range batch {
		args[i] = x.id
		if first[x.id] == nil {
			first[x.id] = x
		}
	}
	rows, err := tx.QueryContext(ctx, "DELETE FROM usage_outbox WHERE state IN (0,1) AND id IN (?"+strings.Repeat(",?", len(args)-1)+") RETURNING id", args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var n int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return 0, err
		}
		x := first[id]
		if x == nil {
			return 0, errors.New("unknown usage outbox ticket")
		}
		x.changed = true
		n++
	}
	return n, rows.Err()
}
