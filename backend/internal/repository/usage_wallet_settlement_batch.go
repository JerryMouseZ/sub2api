package repository

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

// This window starts AFTER durable intake. No additional worker or unbounded
// mailbox: the first caller leads, all callers wait for their own receipt.
const walletReceiptBatchLimit = 64
const walletReceiptWait = time.Millisecond

type walletSettlementBatches struct {
	mu   sync.Mutex
	open map[int64]*walletSettlementBatch
}

type walletSettlementBatch struct {
	calls      []*walletSettlementCall
	full, done chan struct{}
}

type walletSettlementCall struct {
	ctx     context.Context
	cmd     *service.UsageBillingCommand
	usage   *service.UsageLog
	receipt *service.UsageBillingRecovery
	err     error
}

func (b *walletSettlementBatches) submit(r *usageBillingRepository, call *walletSettlementCall) {
	user := call.cmd.UserID
	b.mu.Lock()
	if b.open == nil {
		b.open = make(map[int64]*walletSettlementBatch)
	}
	group := b.open[user]
	leader := group == nil
	if leader {
		group = &walletSettlementBatch{full: make(chan struct{}), done: make(chan struct{})}
		b.open[user] = group
	}
	group.calls = append(group.calls, call)
	if len(group.calls) == walletReceiptBatchLimit {
		delete(b.open, user)
		close(group.full)
	}
	b.mu.Unlock()
	if !leader {
		// Never release the caller's input while the leader still owns it.
		<-group.done
		return
	}
	defer close(group.done)
	select {
	case <-time.After(walletReceiptWait):
	case <-group.full:
	}
	b.mu.Lock()
	if b.open[user] == group {
		delete(b.open, user)
	}
	b.mu.Unlock()

	ready := group.calls[:0]
	for _, c := range group.calls {
		if c.err = c.ctx.Err(); c.err == nil {
			ready = append(ready, c)
		}
	}
	r.settleWalletCalls(ready)
}

// Only split on a known pre-commit rejection. A database outage must not
// result in a fan-out of attempts, and a lost COMMIT must never be retried here.
var errWalletSingles = errors.New("wallet batch needs individual settlement")

func (r *usageBillingRepository) settleWalletCalls(calls []*walletSettlementCall) {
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
	// Both rollback and SQL permit release have completed. Use the original
	// per-request semantics for duplicates, subsite wallets or malformed rows.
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
	if err := applyBillingBatchQuotas(ctx, tx, user, cmds, applied, out); err != nil {
		return service.AtBillingStage(service.BillingStageEffects, err)
	}
	if err := input.insertQuotes(ctx, tx); err != nil {
		return service.AtBillingStage(service.BillingStageQuote, err)
	}
	if err := input.insertUsage(ctx, tx); err != nil {
		return service.AtBillingStage(service.BillingStageUsage, err)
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
	query                          string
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
	// Reuse only the column/cast builder, never the best-effort writer.
	// Every expected key must be returned by this same settlement transaction.
	rows.query, rows.args = buildUsageLogBestEffortInsertQuery(prepared)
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
	rows, err := tx.QueryContext(ctx, w.query+" RETURNING request_id,api_key_id,id,created_at", w.args...)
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
