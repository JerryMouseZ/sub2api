package service

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	_ "modernc.org/sqlite"
)

// PostgreSQL remains the monetary authority. This outbox covers the interval
// between observing a priced personal request and committing its atomic
// receipt. It is deliberately independent of the (possibly exhausted) PG pool.
// Entries never contain the request body, authorization material or relations.
type usageOutbox struct {
	db                                            *sql.DB
	staged, recovered, storageErrors, retryErrors atomic.Uint64
	pending, blocked                              atomic.Int64
}

const (
	outboxPending = iota
	outboxCacheOnly
	outboxBlocked
)

const outboxDone = -1

const (
	outboxWriteTimeout = 2 * time.Second
	outboxMaxAge       = 24 * time.Hour
	outboxMaxAttempts  = 24
)

var currentUsageOutbox atomic.Pointer[usageOutbox]

type UsageOutboxStats struct {
	Enabled       bool   `json:"enabled"`
	Pending       int64  `json:"pending"`
	Blocked       int64  `json:"blocked"`
	Staged        uint64 `json:"staged"`
	Recovered     uint64 `json:"recovered"`
	StorageErrors uint64 `json:"storage_errors"`
	RetryErrors   uint64 `json:"retry_errors"`
}

func (o *usageOutbox) stats() UsageOutboxStats {
	if o == nil {
		return UsageOutboxStats{}
	}
	return UsageOutboxStats{Enabled: true, Pending: o.pending.Load(), Blocked: o.blocked.Load(), Staged: o.staged.Load(), Recovered: o.recovered.Load(), StorageErrors: o.storageErrors.Load(), RetryErrors: o.retryErrors.Load()}
}

// Use a persistent local volume per deployment. Two processes may share it
// during graceful replacement. Different database targets use distinct files.
func openUsageOutbox(dir string, target config.DatabaseConfig) (*usageOutbox, error) {
	if dir == "" {
		dir = strings.TrimSpace(os.Getenv("DATA_DIR"))
		if dir == "" {
			dir = "./data"
			if info, err := os.Stat("/app/data"); err == nil && info.IsDir() {
				dir = "/app/data"
			}
		}
		dir = filepath.Join(dir, "billing-outbox")
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	scope := sha256.Sum256([]byte(fmt.Sprintf("%s\n%d\n%s", target.Host, target.Port, target.DBName)))
	path := filepath.Join(dir, fmt.Sprintf("usage-%x.sqlite", scope[:12]))
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err = file.Close(); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", filepath.ToSlash(path)+"?_pragma=busy_timeout(1000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	o := &usageOutbox{db: db}
	if err = o.init(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return o, nil
}

func (o *usageOutbox) init() error {
	_, err := o.db.Exec(`
CREATE TABLE IF NOT EXISTS usage_outbox (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 request_id TEXT NOT NULL, api_key_id INTEGER NOT NULL,
 fingerprint TEXT NOT NULL, payload BLOB NOT NULL,
 created_ms INTEGER NOT NULL, due_ms INTEGER NOT NULL,
 state INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
 UNIQUE(request_id,api_key_id)
);
CREATE INDEX IF NOT EXISTS usage_outbox_due ON usage_outbox(due_ms,id) WHERE state IN (0,1);`)
	if err != nil {
		return err
	}
	return o.refresh(context.Background())
}

func (o *usageOutbox) refresh(ctx context.Context) error {
	var pending, blocked int64
	if err := o.db.QueryRowContext(ctx, "SELECT count(*) FILTER (WHERE state IN (0,1)), count(*) FILTER (WHERE state=2) FROM usage_outbox").Scan(&pending, &blocked); err != nil {
		return err
	}
	o.pending.Store(pending)
	o.blocked.Store(blocked)
	return nil
}

func (o *usageOutbox) close() error {
	currentUsageOutbox.CompareAndSwap(o, nil)
	return o.db.Close()
}

// Keep lease-backed payments, subscriptions, media and agents on their
// dedicated settlement paths. Never invent a charge for missing usage.
func ordinaryWalletUsage(c *UsageBillingCommand, u *UsageLog) bool {
	return c != nil && u != nil && c.TeamID == nil && c.FundingLeaseID == "" && c.SubscriptionID == nil && c.SubscriptionCost == 0 &&
		c.AgentPricing == nil && u.AgentPricing == nil && c.BillingType == BillingTypeBalance && c.BalanceCost > 0 &&
		c.QuotedActualCost != nil && c.ImageCount == 0 && c.MediaType == "" && u.ImageCount == 0 && u.VideoCount == 0 && u.MediaType == nil &&
		(u.BillingMode == nil || *u.BillingMode == string(BillingModeToken))
}

type outboxEnvelope struct {
	UsageBillingEvent
	SLAExcluded bool
}

func newWalletEnvelope(cmd *UsageBillingCommand, usage *UsageLog) outboxEnvelope {
	e := outboxEnvelope{UsageBillingEvent: UsageBillingEvent{Version: 1, Command: *cmd, Usage: *usage}, SLAExcluded: usage.SLAExcluded}
	u := &e.Usage
	u.User, u.APIKey, u.Account, u.Group, u.Subscription = nil, nil, nil, nil, nil
	u.UserAgent, u.IPAddress, u.SessionID = nil, nil, nil
	if u.CreatedAt.IsZero() {
		u.CreatedAt = time.Now().UTC()
	}
	return e
}

func (e *outboxEnvelope) matches(id string, keyID int64, fp string) bool {
	c, u := &e.Command, &e.Usage
	return e.Version == 1 && id != "" && keyID > 0 && fp != "" &&
		c.RequestID == id && c.APIKeyID == keyID && c.RequestFingerprint == fp &&
		u.RequestID == id && u.APIKeyID == keyID && u.UserID > 0 && u.UserID == c.UserID && u.AccountID > 0 && u.AccountID == c.AccountID &&
		u.User == nil && u.APIKey == nil && u.Account == nil && u.Group == nil && u.Subscription == nil &&
		!u.CreatedAt.IsZero() && ordinaryWalletUsage(c, u) && QuantizeUsageBillingAmount(u.ActualCost) == c.BalanceCost
}

// A ticket is scoped to one insertion, not just the request ID. A late ACK
// cannot remove a newer delivery of the same idempotency key.
type outboxTicket struct {
	id          int64
	state       int
	attempts    int
	created     int64
	request     string
	apiKey      int64
	fingerprint string
	payload     []byte
}

func (o *usageOutbox) stage(parent context.Context, c *UsageBillingCommand, u *UsageLog) (int64, error) {
	c.Normalize()
	e := newWalletEnvelope(c, u)
	if !e.matches(c.RequestID, c.APIKeyID, c.RequestFingerprint) {
		return 0, ErrUsageBillingRequestConflict
	}
	raw, err := json.Marshal(e)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), outboxWriteTimeout)
	defer cancel()
	now := time.Now()
	// A short initial grace lets the live path finish. A crash leaves the row
	// due without relying on an in-memory queue or shutdown callback.
	var id int64
	err = o.db.QueryRowContext(ctx, `INSERT INTO usage_outbox(request_id,api_key_id,fingerprint,payload,created_ms,due_ms)
 VALUES(?,?,?,?,?,?) ON CONFLICT(request_id,api_key_id) DO NOTHING RETURNING id`,
		c.RequestID, c.APIKeyID, c.RequestFingerprint, raw, now.UnixMilli(), now.Add(time.Minute).UnixMilli()).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		var fp string
		err = o.db.QueryRowContext(ctx, "SELECT fingerprint FROM usage_outbox WHERE request_id=? AND api_key_id=?", c.RequestID, c.APIKeyID).Scan(&fp)
		if err == nil && fp != c.RequestFingerprint {
			return 0, ErrUsageBillingRequestConflict
		}
		if err == nil {
			return 0, ErrUsageBillingOutcomeUnknown
		}
		// A matching concurrent delivery may just have finished. The financial
		// repository will still check its authoritative deduplication receipt.
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
	}
	if err != nil {
		return 0, err
	}
	o.staged.Add(1)
	o.pending.Add(1)
	return id, nil
}

func (o *usageOutbox) storageError(err error) {
	if n := o.storageErrors.Add(1); n == 1 || n%100 == 0 {
		logger.LegacyPrintf("usage_billing.outbox", "durable storage unavailable (errors=%d, type=%T)", n, err)
	}
}

func (o *usageOutbox) update(id int64, state int, delay time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), outboxWriteTimeout)
	defer cancel()
	var res sql.Result
	var err error
	if state == outboxDone {
		res, err = o.db.ExecContext(ctx, "DELETE FROM usage_outbox WHERE id=? AND state IN (0,1)", id)
	} else {
		res, err = o.db.ExecContext(ctx, `UPDATE usage_outbox SET state=max(state,?),attempts=attempts+1,due_ms=? WHERE id=? AND state IN (0,1)`, state, time.Now().Add(delay).UnixMilli(), id)
	}
	if err != nil {
		o.storageError(err)
		return false
	}
	n, err := res.RowsAffected()
	if err != nil {
		o.storageError(err)
		return false
	}
	if n != 1 {
		return false
	}
	if state == outboxDone || state == outboxBlocked {
		o.pending.Add(-1)
		if state == outboxBlocked {
			o.blocked.Add(1)
		}
	}
	return true
}

// Old and new workers may briefly overlap during a graceful reload. Claim
// only due work; if the owner stops mid-batch a new process can resume it.
// The PostgreSQL request key remains the final at-most-once authority.
func (o *usageOutbox) claim(ctx context.Context, t outboxTicket) bool {
	now := time.Now()
	res, err := o.db.ExecContext(ctx, "UPDATE usage_outbox SET due_ms=? WHERE id=? AND state=? AND attempts=? AND due_ms<=?",
		now.Add(30*time.Second).UnixMilli(), t.id, t.state, t.attempts, now.UnixMilli())
	if err != nil {
		if ctx.Err() == nil {
			o.storageError(err)
		}
		return false
	}
	n, err := res.RowsAffected()
	if err != nil {
		o.storageError(err)
		return false
	}
	return n == 1
}

// ApplyUsage runs on the normal direct-settlement path. A failed receipt
// lookup leaves the exact priced event pending. Errors remain visible even
// when the outbox accepted them; no second upstream call is made.
func (r *upstreamUsageBillingLanes) ApplyUsage(ctx context.Context, cmd *UsageBillingCommand, u *UsageLog) (*UsageBillingRecovery, error) {
	o := r.outbox
	if o == nil || !ordinaryWalletUsage(cmd, u) {
		return r.UsageSettlementRepository.ApplyUsage(ctx, cmd, u)
	}
	id, err := o.stage(ctx, cmd, u)
	if err != nil {
		if errors.Is(err, ErrUsageBillingRequestConflict) || errors.Is(err, ErrUsageBillingOutcomeUnknown) {
			return nil, AtBillingStage(BillingStageOutbox, err)
		}
		// Never discard a priced request solely because local storage is full.
		// The live PostgreSQL transaction is still safe and idempotent.
		o.storageError(err)
		recovered, applyErr := r.UsageSettlementRepository.ApplyUsage(ctx, cmd, u)
		if applyErr != nil {
			return nil, errors.Join(applyErr, AtBillingStage(BillingStageOutbox, err))
		}
		return recovered, nil
	}
	rec, err := r.UsageSettlementRepository.ApplyUsage(ctx, cmd, u)
	if id > 0 {
		switch {
		case err == nil && rec != nil && rec.Settled:
			o.update(id, outboxDone, 0)
		case BillingReceiptConfirmed(err):
			o.update(id, outboxCacheOnly, 0)
		case errors.Is(err, ErrUsageBillingRequestConflict) || err == nil:
			// An archived claim alone does not authorize a new debit.
			o.update(id, outboxBlocked, 0)
		default:
			o.update(id, outboxPending, 2*time.Second)
		}
	}
	return rec, err
}

func (o *usageOutbox) due(ctx context.Context) ([]outboxTicket, error) {
	rows, err := o.db.QueryContext(ctx, "SELECT id,state,attempts,created_ms,request_id,api_key_id,fingerprint,payload FROM usage_outbox WHERE state IN (0,1) AND due_ms<=? ORDER BY due_ms,id LIMIT 32", time.Now().UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []outboxTicket
	for rows.Next() {
		var t outboxTicket
		if err = rows.Scan(&t.id, &t.state, &t.attempts, &t.created, &t.request, &t.apiKey, &t.fingerprint, &t.payload); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// Restore the exact original command through ApplyUsage: the primary
// transaction checks both hot and archived claims and owns the wallet merge,
// token quote, quota changes, and usage insert. No re-pricing on recovery.
func (o *usageOutbox) recoverOne(ctx context.Context, t outboxTicket, repo UsageSettlementRepository, cache *BillingCacheService, auth APIKeyAuthCacheInvalidator) {
	var e outboxEnvelope
	if json.Unmarshal(t.payload, &e) != nil || !e.matches(t.request, t.apiKey, t.fingerprint) ||
		t.attempts >= outboxMaxAttempts || time.Since(time.UnixMilli(t.created)) >= outboxMaxAge {
		o.update(t.id, outboxBlocked, 0)
		return
	}
	e.Usage.SLAExcluded = e.SLAExcluded
	state := t.state
	var failure error
	if state == outboxPending {
		// Bypass the local writer, never nest tickets. Ownership and fingerprint
		// conflicts require reconciliation rather than endless replay.
		rec, err := repo.ApplyUsage(ctx, &e.Command, &e.Usage)
		switch {
		case BillingReceiptConfirmed(err), err == nil && rec != nil && rec.Settled:
			state = outboxCacheOnly
		case errors.Is(err, ErrUsageBillingRequestConflict), err == nil:
			o.update(t.id, outboxBlocked, 0)
			return
		default:
			failure = err
		}
	}
	if state == outboxCacheOnly {
		// A previous process may already have updated the cache. Only invalidate,
		// even if the durable settlement succeeds for the first time here.
		result := UsageBillingApplyResult{APIKeyQuotaExhausted: e.Command.APIKeyQuotaCost > 0}
		failure = invalidateDurableUsageBilling(ctx, &UsageBillingRecovery{Event: e.UsageBillingEvent, Result: result, Settled: true, NeedsCache: true}, cache, auth)
	}
	if failure != nil {
		o.retryErrors.Add(1)
		delay := time.Second << min(t.attempts, 8)
		o.update(t.id, state, delay)
		return
	}
	if o.update(t.id, outboxDone, 0) {
		o.recovered.Add(1)
	}
}

func (o *usageOutbox) recoverBatch(ctx context.Context, repo UsageSettlementRepository, cache *BillingCacheService, auth APIKeyAuthCacheInvalidator) {
	list, err := o.due(ctx)
	if err != nil {
		if ctx.Err() == nil {
			o.storageError(err)
		}
		return
	}
	for _, t := range list {
		if ctx.Err() != nil {
			return
		}
		if o.claim(ctx, t) {
			o.recoverOne(ctx, t, repo, cache, auth)
		}
	}
}

func (p *UsageRecordWorkerPool) startUsageOutbox(ctx context.Context, r *upstreamUsageBillingLanes, cache *BillingCacheService, auth APIKeyAuthCacheInvalidator) {
	o := r.outbox
	if o == nil {
		return
	}
	p.outbox = o
	p.lifecycleWg.Add(1)
	go func() {
		defer p.lifecycleWg.Done()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		cycles := 0
		for {
			cycle, stop := context.WithTimeout(ctx, 5*time.Second)
			o.recoverBatch(cycle, r.UsageSettlementRepository, cache, auth)
			// Reconcile local counters after a handover between processes.
			cycles++
			if cycles%60 == 0 && cycle.Err() == nil {
				if err := o.refresh(cycle); err != nil && cycle.Err() == nil {
					o.storageError(err)
				}
			}
			stop()
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
}

// Keep the repository constructor usable by tools without a data directory.
// In production, a configured journal must open before serving traffic.
func ProvideConfiguredUsageBillingRepository(lanes *UsageBillingLaneCombiner, cfg *config.Config) (UsageBillingRepository, error) {
	repo := ProvideUsageBillingRepository(lanes)
	r, ok := repo.(*upstreamUsageBillingLanes)
	if !ok || cfg == nil || !cfg.Billing.UsageOutboxEnabled {
		return repo, nil
	}
	o, err := openUsageOutbox(cfg.Billing.UsageOutboxDirectory, cfg.Database)
	if err != nil {
		return nil, fmt.Errorf("open billing usage outbox: %w", err)
	}
	r.outbox = o
	currentUsageOutbox.Store(o)
	return repo, nil
}
