package repository

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

var _ service.WalletJournalProvider = (*usageBillingRepository)(nil)

type postgresWalletJournal struct {
	db         *sql.DB
	settlement *usageBillingRepository
	ownsPool   bool
	batches    walletSettlementBatches
}

// A separate, bounded pool keeps intake and direct wallet settlement from
// queuing behind unrelated route lookups. Zero opts into the existing pool.
// Always take the merge policy from the main settlement consumer.
func (r *usageBillingRepository) OpenWalletJournal(cfg *config.Config) (service.WalletJournal, error) {
	if r == nil || r.db == nil || cfg == nil {
		return nil, errors.New("wallet journal database is unavailable")
	}
	j := &postgresWalletJournal{db: r.db, settlement: r}
	if n := cfg.Billing.UsageJournalConnections; n > 0 {
		connector, err := pq.NewConnector(cfg.Database.DSNWithTimezone(cfg.Timezone))
		if err != nil {
			return nil, errors.New("invalid wallet journal database configuration")
		}
		db := sql.OpenDB(connector)
		life := clampDBPoolSettings(cfg)
		db.SetMaxOpenConns(n)
		db.SetMaxIdleConns(min(n, 8))
		db.SetConnMaxLifetime(life.ConnMaxLifetime)
		db.SetConnMaxIdleTime(life.ConnMaxIdleTime)
		j.db, j.ownsPool = db, true
		j.settlement = &usageBillingRepository{db: db, mergeOwner: r}
	}
	maxOpen := j.db.Stats().MaxOpenConnections
	slog.Info("wallet settlement limits", "pool", maxOpen, "sql_parallelism", billingSQLLimit(maxOpen),
		"receipt_batch", walletReceiptBatchLimit, "balance_batch", service.BalanceSettlementBatchSize)
	return j, nil
}

func (j *postgresWalletJournal) Close() error {
	if j.ownsPool {
		return j.db.Close()
	}
	return nil
}
func (j *postgresWalletJournal) ApplyUsage(ctx context.Context, c *service.UsageBillingCommand, u *service.UsageLog) (*service.UsageBillingRecovery, error) {
	if c == nil || !canQueueBalance(c, u) || !j.settlement.balanceMergeEnabled(c.UserID) {
		if c != nil && c.UserID > 0 {
			unlock := j.batches.lockDirectFallback(c.UserID)
			defer unlock()
		}
		return j.settlement.ApplyUsage(ctx, c, u)
	}
	c.Normalize()
	if !validUsageBillingPair(c, u) {
		return nil, service.ErrUsageBillingRequestConflict
	}
	call := &walletSettlementCall{ctx: ctx, cmd: c, usage: u}
	j.batches.submit(j.settlement, call)
	return call.receipt, call.err
}
func (j *postgresWalletJournal) WalletBacklog(ctx context.Context) (pending, blocked int64, err error) {
	err = j.db.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE state IN (0,1)),count(*) FILTER (WHERE state=2)
        FROM billing_wallet_journal`).Scan(&pending, &blocked)
	return
}

// Process contiguous groups in order so a late ACK cannot delete a newer
// generation of the same request. SQL is constant sized regardless of batch
// size. Only a successful synchronous COMMIT publishes the ticket IDs.
func (j *postgresWalletJournal) PersistWalletBatch(ctx context.Context, ops []service.WalletMutation) ([]service.WalletMutationResult, error) {
	if len(ops) == 0 || len(ops) > 128 {
		return nil, errors.New("invalid wallet journal batch")
	}
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET LOCAL synchronous_commit = on"); err != nil {
		return nil, err
	}
	results := make([]service.WalletMutationResult, len(ops))
	for start := 0; start < len(ops); {
		insert := ops[start].Insert != nil
		end := start + 1
		for end < len(ops) && (ops[end].Insert != nil) == insert {
			end++
		}
		if insert {
			err = insertWalletTickets(ctx, tx, ops[start:end], results[start:end])
		} else {
			err = finishWalletTickets(ctx, tx, ops[start:end], results[start:end])
		}
		if err != nil {
			return nil, err
		}
		start = end
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return results, nil
}

type walletKey = service.UsageBillingEventKey

func insertWalletTickets(ctx context.Context, tx *sql.Tx, ops []service.WalletMutation, out []service.WalletMutationResult) error {
	requests, prints := make([]string, 0, len(ops)), make([]string, 0, len(ops))
	keys, created, due := make([]int64, 0, len(ops)), make([]int64, 0, len(ops)), make([]int64, 0, len(ops))
	data := make(pq.ByteaArray, 0, len(ops))
	byKey := make(map[walletKey]int, len(ops))
	for i, op := range ops {
		t := op.Insert
		key := walletKey{RequestID: t.RequestID, APIKeyID: t.APIKeyID}
		if n, exists := byKey[key]; exists {
			out[i].Err = service.ErrUsageBillingOutcomeUnknown
			if ops[n].Insert.Fingerprint != t.Fingerprint {
				out[i].Err = service.ErrUsageBillingRequestConflict
			}
			continue
		}
		byKey[key] = i
		requests = append(requests, t.RequestID)
		keys = append(keys, t.APIKeyID)
		prints = append(prints, t.Fingerprint)
		data = append(data, t.Payload)
		created = append(created, t.CreatedMS)
		due = append(due, op.DueMS)
	}
	rows, err := tx.QueryContext(ctx, `INSERT INTO billing_wallet_journal
        (request_id,api_key_id,fingerprint,payload,created_ms,due_ms)
        SELECT * FROM unnest($1::text[],$2::bigint[],$3::text[],$4::bytea[],$5::bigint[],$6::bigint[])
          AS v(request_id,api_key_id,fingerprint,payload,created_ms,due_ms)
        ORDER BY request_id,api_key_id
        ON CONFLICT(request_id,api_key_id) DO NOTHING
        RETURNING id,request_id,api_key_id`, pq.Array(requests), pq.Array(keys), pq.Array(prints), data, pq.Array(created), pq.Array(due))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var key walletKey
		if err = rows.Scan(&id, &key.RequestID, &key.APIKeyID); err != nil {
			return err
		}
		i, ok := byKey[key]
		if !ok || id <= 0 {
			return errors.New("unexpected wallet journal insert result")
		}
		out[i] = service.WalletMutationResult{ID: id, Changed: true}
		delete(byKey, key)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(byKey) == 0 {
		return nil
	}

	// Re-read conflicts in a fresh READ COMMITTED snapshot. A concurrent
	// owner might already have settled and removed its row. Never overwrite
	// that owner's payload or redirect a logical duplicate to the fallback.
	requests, keys = requests[:0], keys[:0]
	for k, i := range byKey {
		requests = append(requests, k.RequestID)
		keys = append(keys, k.APIKeyID)
		out[i].Err = service.ErrUsageBillingOutcomeUnknown
	}
	existing, err := tx.QueryContext(ctx, `SELECT j.request_id,j.api_key_id,j.fingerprint FROM billing_wallet_journal j
        JOIN unnest($1::text[],$2::bigint[]) k(request_id,api_key_id) USING(request_id,api_key_id)`, pq.Array(requests), pq.Array(keys))
	if err != nil {
		return err
	}
	defer existing.Close()
	for existing.Next() {
		var key walletKey
		var fp string
		if err = existing.Scan(&key.RequestID, &key.APIKeyID, &fp); err != nil {
			return err
		}
		if i, ok := byKey[key]; ok && ops[i].Insert.Fingerprint != fp {
			out[i].Err = service.ErrUsageBillingRequestConflict
		}
	}
	return existing.Err()
}

// Recovery and normal ACKs use immutable insertion IDs. Only pending rows
// may advance, and a cache-only retry can never become a debit retry.
func finishWalletTickets(ctx context.Context, tx *sql.Tx, ops []service.WalletMutation, out []service.WalletMutationResult) error {
	type retryOp struct {
		id    int64
		state int64
		dueMS int64
	}
	var doneIDs []int64
	var retries []retryOp
	byID := make(map[int64]int, len(ops))
	for i, op := range ops {
		if op.ID <= 0 || op.State < -1 || op.State > 2 {
			return errors.New("invalid wallet journal transition")
		}
		if _, ok := byID[op.ID]; ok {
			// Preserve order if overlapping handover workers completed one ID.
			if err := finishWalletTickets(ctx, tx, ops[:i], out[:i]); err != nil {
				return err
			}
			return finishWalletTickets(ctx, tx, ops[i:], out[i:])
		}
		byID[op.ID] = i
		if op.State == -1 {
			if doneIDs == nil {
				doneIDs = make([]int64, 0, len(ops))
			}
			doneIDs = append(doneIDs, op.ID)
		} else {
			retries = append(retries, retryOp{id: op.ID, state: int64(op.State), dueMS: op.DueMS})
		}
	}
	markChanged := func(rows *sql.Rows) error {
		defer rows.Close()
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				return err
			}
			i, ok := byID[id]
			if !ok {
				return errors.New("unexpected wallet journal transition result")
			}
			out[i] = service.WalletMutationResult{ID: id, Changed: true}
		}
		return rows.Err()
	}
	if len(doneIDs) > 0 {
		slices.Sort(doneIDs)
		rows, err := tx.QueryContext(ctx, `DELETE FROM billing_wallet_journal
        WHERE id = ANY($1::bigint[]) AND state IN (0,1) RETURNING id`, pq.Array(doneIDs))
		if err != nil {
			return err
		}
		if err = markChanged(rows); err != nil {
			return err
		}
	}
	if len(retries) > 0 {
		slices.SortFunc(retries, func(a, b retryOp) int { return cmp.Compare(a.id, b.id) })
		ids := make([]int64, len(retries))
		states := make([]int64, len(retries))
		times := make([]int64, len(retries))
		for i, r := range retries {
			ids[i], states[i], times[i] = r.id, r.state, r.dueMS
		}
		rows, err := tx.QueryContext(ctx, `UPDATE billing_wallet_journal j
        SET state=greatest(j.state,v.state),attempts=j.attempts+1,due_ms=v.due_ms
        FROM unnest($1::bigint[],$2::smallint[],$3::bigint[]) AS v(id,state,due_ms)
        WHERE j.id=v.id AND j.state IN (0,1) RETURNING j.id`, pq.Array(ids), pq.Array(states), pq.Array(times))
		if err != nil {
			return err
		}
		if err = markChanged(rows); err != nil {
			return err
		}
	}
	return nil
}

func (j *postgresWalletJournal) ClaimWalletBatch(ctx context.Context, limit int) ([]service.WalletTicket, error) {
	if limit < 1 || limit > 128 {
		return nil, errors.New("invalid wallet recovery limit")
	}
	now := time.Now()
	rows, err := j.db.QueryContext(ctx, `WITH due AS (
        SELECT id FROM billing_wallet_journal WHERE state IN (0,1) AND due_ms<=$1
        ORDER BY due_ms,id LIMIT $2 FOR UPDATE SKIP LOCKED
    ) UPDATE billing_wallet_journal j SET due_ms=$3 FROM due WHERE j.id=due.id
    RETURNING j.id,j.request_id,j.api_key_id,j.fingerprint,j.payload,j.created_ms,j.state,j.attempts`,
		now.UnixMilli(), limit, now.Add(30*time.Second).UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tickets []service.WalletTicket
	for rows.Next() {
		var t service.WalletTicket
		if err = rows.Scan(&t.ID, &t.RequestID, &t.APIKeyID, &t.Fingerprint, &t.Payload, &t.CreatedMS, &t.State, &t.Attempts); err != nil {
			return nil, err
		}
		tickets = append(tickets, t)
	}
	return tickets, rows.Err()
}
