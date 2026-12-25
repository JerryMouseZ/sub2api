package repository

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

// A receipt arrives here only AFTER durable journal intake. Settle the
// first request immediately; arrivals during the current transaction form
// the next cohort. Bound parallel cohorts to reduce hot-wallet stripe and
// index contention without delaying traffic on other wallets.
const (
	walletReceiptBatchLimit       = 64
	walletReceiptPendingLimit     = 4096
	walletReceiptTotalLimit       = 8192
	walletReceiptOwnerParallelism = 2
)

type walletSettlementBatches struct {
	mu             sync.Mutex
	owners         map[int64]*walletSettlementOwner
	ready          []*walletSettlementOwner
	workers, total int
	fallbackMu     sync.Mutex
	fallbackLocks  map[int64]*walletFallbackLock
}

type walletFallbackLock struct {
	mu   sync.Mutex
	refs int
}

// lockDirectFallback serializes per-wallet direct ApplyUsage fallback calls so
// disabling merge mid-flight with multiple active cohorts never executes >1
// concurrent direct-settlement transaction for the same wallet.
func (b *walletSettlementBatches) lockDirectFallback(userID int64) func() {
	b.fallbackMu.Lock()
	if b.fallbackLocks == nil {
		b.fallbackLocks = make(map[int64]*walletFallbackLock)
	}
	entry := b.fallbackLocks[userID]
	if entry == nil {
		entry = &walletFallbackLock{}
		b.fallbackLocks[userID] = entry
	}
	entry.refs++
	b.fallbackMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		b.fallbackMu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(b.fallbackLocks, userID)
		}
		b.fallbackMu.Unlock()
	}
}

type walletSettlementOwner struct {
	id     int64
	queue  []*walletSettlementCall
	active int
	ready  bool
}

type walletSettlementCall struct {
	ctx     context.Context
	cmd     *service.UsageBillingCommand
	usage   *service.UsageLog
	done    chan struct{}
	receipt *service.UsageBillingRecovery
	err     error
}

func (b *walletSettlementBatches) submit(r *usageBillingRepository, call *walletSettlementCall) {
	b.submitWith(billingSQLLimit(r.db.Stats().MaxOpenConnections), func(calls []*walletSettlementCall) {
		r.settleWalletCallsWithBatches(b, calls)
	}, call)
}

func (b *walletSettlementBatches) submitWith(limit int, settle func([]*walletSettlementCall), call *walletSettlementCall) {
	if call.err = call.ctx.Err(); call.err != nil {
		return
	}
	call.done = make(chan struct{})
	b.mu.Lock()
	if b.owners == nil {
		b.owners = make(map[int64]*walletSettlementOwner)
	}
	user := call.cmd.UserID
	owner := b.owners[user]
	if b.total >= walletReceiptTotalLimit || (owner != nil && len(owner.queue) >= walletReceiptPendingLimit) {
		b.mu.Unlock()
		// The journal ticket remains available for durable recovery.
		call.err = service.AtBillingStage(service.BillingStageAdmission, errStagedBillingQueueFull)
		return
	}
	if owner == nil {
		owner = &walletSettlementOwner{id: user}
		b.owners[user] = owner
	}
	owner.queue = append(owner.queue, call)
	b.total++
	b.scheduleLocked(owner)
	b.startLocked(limit, settle)
	b.mu.Unlock()

	select {
	case <-call.done:
		return
	case <-call.ctx.Done():
		b.mu.Lock()
		if i := slices.Index(owner.queue, call); i >= 0 {
			owner.queue = slices.Delete(owner.queue, i, i+1)
			b.total--
			if len(owner.queue) == 0 && owner.ready {
				// Do not retain empty ready entries under canceled fan-out.
				idx := slices.Index(b.ready, owner)
				b.ready = slices.Delete(b.ready, idx, idx+1)
				owner.ready = false
			}
			b.removeEmptyLocked(owner)
			b.mu.Unlock()
			call.err = call.ctx.Err()
			return
		}
		b.mu.Unlock()
	}
	// A claimed cohort owns the original command and usage pointers. Join
	// the transaction, even after cancellation, to avoid an ambiguous retry.
	<-call.done
}

func (b *walletSettlementBatches) scheduleLocked(owner *walletSettlementOwner) {
	// Only merge-eligible wallets reach this scheduler. Leave room for
	// other owners and widen only with two full cohorts waiting.
	parallel := walletReceiptOwnerParallelism
	if len(owner.queue) >= 2*walletReceiptBatchLimit {
		parallel *= 2
	}
	if owner.ready || len(owner.queue) == 0 || owner.active >= parallel {
		return
	}
	if owner.active > 0 && len(owner.queue) < walletReceiptBatchLimit {
		return
	}
	owner.ready = true
	b.ready = append(b.ready, owner)
}

func (b *walletSettlementBatches) removeEmptyLocked(owner *walletSettlementOwner) {
	if !owner.ready && owner.active == 0 && len(owner.queue) == 0 {
		delete(b.owners, owner.id)
	}
}

func (b *walletSettlementBatches) startLocked(limit int, settle func([]*walletSettlementCall)) {
	// One shared worker budget (the same limit as the SQL admission
	// budget). Idle workers exit; sustained work is round-robin by owner.
	for n := 0; n < len(b.ready) && b.workers < max(1, limit); n++ {
		b.workers++
		go b.drain(limit, settle)
	}
}

func (b *walletSettlementBatches) drain(limit int, settle func([]*walletSettlementCall)) {
	for {
		b.mu.Lock()
		if len(b.ready) == 0 {
			b.workers--
			b.mu.Unlock()
			return
		}
		owner := b.ready[0]
		b.ready[0] = nil
		if len(b.ready) == 1 {
			b.ready = b.ready[:0]
		} else {
			b.ready = b.ready[1:]
		}
		owner.ready = false
		n := min(len(owner.queue), walletReceiptBatchLimit)
		batch := owner.queue[:n:n]
		owner.queue = owner.queue[n:]
		owner.active++
		b.scheduleLocked(owner)
		b.startLocked(limit, settle)
		b.mu.Unlock()

		finishWalletSettlementCohort(settle, batch)

		b.mu.Lock()
		b.total -= len(batch)
		owner.active--
		b.scheduleLocked(owner)
		b.removeEmptyLocked(owner)
		b.mu.Unlock()
		clear(batch)
	}
}

func finishWalletSettlementCohort(settle func([]*walletSettlementCall), batch []*walletSettlementCall) {
	defer func() {
		if recover() != nil {
			for _, c := range batch {
				if c.err == nil && c.receipt == nil {
					c.err = service.ErrUsageBillingOutcomeUnknown
				}
			}
		}
		for _, c := range batch {
			close(c.done)
		}
	}()
	ready := batch
	for i, c := range batch {
		if c.err = c.ctx.Err(); c.err != nil {
			if len(ready) == len(batch) {
				ready = make([]*walletSettlementCall, i, len(batch))
				copy(ready, batch[:i])
			}
		} else if len(ready) < len(batch) {
			ready = append(ready, c)
		}
	}
	settle(ready)
}

// Only split on a known pre-commit rejection. A database outage must not
// result in a fan-out of attempts, and a lost COMMIT must never be retried here.
var errWalletSingles = errors.New("wallet batch needs individual settlement")

func (r *usageBillingRepository) settleWalletCalls(calls []*walletSettlementCall) {
	r.settleWalletCallsWithBatches(nil, calls)
}

func (r *usageBillingRepository) settleWalletCallsWithBatches(b *walletSettlementBatches, calls []*walletSettlementCall) {
	if len(calls) == 0 {
		return
	}
	if len(calls) > 1 && r.balanceMergeEnabled(calls[0].cmd.UserID) {
		err := r.commitWalletBatch(calls)
		if err == nil {
			return
		}
		var pg *pq.Error
		rowError := errors.As(err, &pg) && (pg.Code.Class() == "22" || pg.Code.Class() == "23" || pg.Code == "P0001")
		if !rowError && !errors.Is(err, errWalletSingles) {
			for _, c := range calls {
				c.err = err
			}
			return
		}
	}
	// Both rollback and SQL permit release have completed. Serialize direct
	// fallback per wallet so merge-disable transitions never execute >1 active
	// direct-settlement transaction for the same user.
	if b != nil {
		unlock := b.lockDirectFallback(calls[0].cmd.UserID)
		defer unlock()
	}
	for _, c := range calls {
		c.receipt, c.err = r.ApplyUsage(c.ctx, c.cmd, c.usage)
	}
}

func (r *usageBillingRepository) commitWalletBatch(calls []*walletSettlementCall) error {
	cmds := make([]*service.UsageBillingCommand, len(calls))
	for i, c := range calls {
		cmds[i] = c.cmd
	}
	user, err := validateUsageBillingBatch(cmds)
	if err != nil {
		return errWalletSingles
	}
	input, err := prepareWalletRows(calls)
	if err != nil {
		return errWalletSingles
	}
	// No one caller's cancellation may cancel a neighbor's durable ticket.
	// Bound the entire operation including SQL admission.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := time.Now()
	release, err := r.admission.acquireSQL(ctx, r.db.Stats().MaxOpenConnections)
	if err != nil {
		service.ObserveBillingTransaction(started, err)
		return service.AtBillingStage(service.BillingStageAdmission, err)
	}
	defer release()
	tx, err := r.db.BeginTx(ctx, nil)
	done := service.ObserveBillingTransaction(started, err)
	defer done()
	if err != nil {
		return service.AtBillingStage(service.BillingStageBegin, err)
	}
	defer tx.Rollback()
	out := make([]service.UsageBillingBatchOutcome, len(cmds))
	applied, err := claimUsageBillingBatch(ctx, tx, cmds, out)
	if err != nil {
		return service.AtBillingStage(service.BillingStageDedup, err)
	}
	for i, fresh := range applied {
		if !fresh {
			// Includes archived fingerprints. Resolve existing canonical
			// receipts individually after rolling back all new claims.
			return errWalletSingles
		}
		out[i].Result = &service.UsageBillingApplyResult{Applied: true, BalanceQueued: true}
	}
	ids, err := input.enqueue(ctx, tx, user)
	if err != nil {
		return service.AtBillingStage(service.BillingStageQueue, err)
	}
	if err := input.insertQuotes(ctx, tx); err != nil {
		return service.AtBillingStage(service.BillingStageQuote, err)
	}
	if err := input.insertUsage(ctx, tx); err != nil {
		return service.AtBillingStage(service.BillingStageUsage, err)
	}
	// Keep mutable quota locks out of both bulk inserts.
	if err := applyBillingBatchQuotas(ctx, tx, user, cmds, applied, out); err != nil {
		return service.AtBillingStage(service.BillingStageEffects, err)
	}
	// Acquire pending stripes last, in a stable order. Non-contiguous IDs
	// can collide on one stripe even in a small batch.
	if _, err := tx.ExecContext(ctx, `INSERT INTO billing_balance_pending AS p(user_id,stripe,amount_usd,event_count)
		SELECT user_id,id%128,sum(amount_usd),count(*) FROM billing_balance_settlements
		WHERE id=ANY($1::bigint[]) GROUP BY user_id,id%128 ORDER BY user_id,id%128
		ON CONFLICT(user_id,stripe) DO UPDATE SET amount_usd=p.amount_usd+EXCLUDED.amount_usd,
		event_count=p.event_count+EXCLUDED.event_count`, ids); err != nil {
		return service.AtBillingStage(service.BillingStageQueue, err)
	}
	if err := tx.Commit(); err != nil {
		// Share one bounded, read-only probe budget. Unknown tickets remain
		// replayable. Confirmed ones need cache invalidation only.
		probe, stop := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer stop()
		for _, c := range calls {
			c.err = service.BillingCommitFailure(err, r.lookupUsageReceipt(probe, c.cmd))
		}
		return nil // per-ticket outcomes, never the pre-commit split path
	}
	for i, c := range calls {
		c.receipt = &service.UsageBillingRecovery{Settled: true, Result: *out[i].Result,
			Event: service.UsageBillingEvent{Command: *c.cmd, Usage: input.logs[i]}}
	}
	return nil
}

// Prepare large usage values before opening a transaction. Keep the original
// live metadata separate from the redacted crash-recovery envelope.
type walletRows struct {
	requests, fingerprints, quotes pq.StringArray
	keys                           pq.Int64Array
	debits, canonical              pq.Float64Array
	logs                           []service.UsageLog
	positions                      map[usageBillingRequestKey]int
	args                           []any
}

func prepareWalletRows(calls []*walletSettlementCall) (*walletRows, error) {
	n := len(calls)
	rows := &walletRows{
		requests: make(pq.StringArray, n), fingerprints: make(pq.StringArray, n), quotes: make(pq.StringArray, n),
		keys: make(pq.Int64Array, n), debits: make(pq.Float64Array, n), canonical: make(pq.Float64Array, n),
		logs: make([]service.UsageLog, n), positions: make(map[usageBillingRequestKey]int, n),
	}
	prepared := make([]usageLogInsertPrepared, n)
	for i, c := range calls {
		cmd := c.cmd
		if !validUsageBillingPair(cmd, c.usage) || !canQueueBalance(cmd, c.usage) {
			return nil, errWalletSingles
		}
		quote, canonical, err := usageBillingQuoteAmounts(cmd)
		if err != nil {
			return nil, err
		}
		rows.requests[i], rows.fingerprints[i], rows.keys[i] = cmd.RequestID, cmd.RequestFingerprint, cmd.APIKeyID
		rows.quotes[i], rows.canonical[i], rows.debits[i] = quote, canonical, cmd.BalanceCost
		rows.logs[i] = *c.usage
		prepared[i] = prepareUsageLogInsert(&rows.logs[i])
		rows.logs[i].RateMultiplier = prepared[i].rateMultiplier
		rows.positions[usageBillingRequestKey{requestID: cmd.RequestID, apiKeyID: cmd.APIKeyID}] = i
	}
	// Encode before taking the SQL permit. The financial write is still
	// performed and checked against every expected key inside this transaction.
	var err error
	rows.args, err = walletUsageArrayArgs(prepared)
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func (w *walletRows) enqueue(ctx context.Context, tx *sql.Tx, user int64) (pq.Int64Array, error) {
	var ids pq.Int64Array
	err := tx.QueryRowContext(ctx, `WITH queued AS (
		INSERT INTO billing_balance_settlements(request_id,api_key_id,request_fingerprint,user_id,amount_usd)
		SELECT t.req,t.key_id,t.fp,u.id,t.amount
		FROM (SELECT id FROM users WHERE id=$1 AND deleted_at IS NULL AND subsite_id IS NULL FOR KEY SHARE) u
		CROSS JOIN unnest($2::text[],$3::bigint[],$4::text[],$5::numeric[]) AS t(req,key_id,fp,amount)
		RETURNING id)
		SELECT array_agg(id) FROM queued`, user, w.requests, w.keys, w.fingerprints, w.debits).Scan(&ids)
	if err == nil && len(ids) != len(w.keys) {
		return nil, errWalletSingles
	}
	return ids, err
}

func (w *walletRows) insertQuotes(ctx context.Context, tx *sql.Tx) error {
	// Debit evidence stays NULL until FlushBalanceSettlements debits the wallet.
	res, err := tx.ExecContext(ctx, `INSERT INTO usage_billing_quotes
		(request_id,api_key_id,request_fingerprint,quoted_actual_cost,canonical_actual_cost,quote_encoding_version)
		SELECT req,key_id,fp,quoted,canonical,1 FROM unnest($1::text[],$2::bigint[],$3::text[],$4::numeric[],$5::numeric[])
		AS t(req,key_id,fp,quoted,canonical)`, w.requests, w.keys, w.fingerprints, w.quotes, w.canonical)
	if err != nil {
		return err
	}
	count, err := res.RowsAffected()
	if err == nil && count != int64(len(w.keys)) {
		return errWalletSingles
	}
	return err
}

func (w *walletRows) insertUsage(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, walletUsageArrayInsertSQL, w.args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var k usageBillingRequestKey
		var id int64
		var created time.Time
		if err := rows.Scan(&k.requestID, &k.apiKeyID, &id, &created); err != nil {
			return err
		}
		i, ok := w.positions[k]
		if !ok {
			return errWalletSingles
		}
		delete(w.positions, k)
		w.logs[i].ID, w.logs[i].CreatedAt = id, created
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(w.positions) != 0 {
		return errWalletSingles
	}
	return nil
}
