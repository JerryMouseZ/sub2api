//go:build unit

package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type outboxApply func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error)

func (f outboxApply) ApplyUsage(ctx context.Context, c *UsageBillingCommand, u *UsageLog) (*UsageBillingRecovery, error) {
	return f(ctx, c, u)
}

type outboxAuth struct {
	APIKeyAuthCacheInvalidator
	fail  bool
	calls int
}

func (a *outboxAuth) InvalidateAuthCacheByUserIDChecked(ctx context.Context, id int64) error {
	a.calls++
	if a.fail {
		return errors.New("cache offline")
	}
	return nil
}
func outboxInput() (UsageBillingCommand, UsageLog) {
	price := 1.234567895
	c := UsageBillingCommand{RequestID: "rid", APIKeyID: 7, AccountID: 8, UserID: 9, Model: "priced-model", InputTokens: 29, OutputTokens: 4, CacheReadTokens: 12, QuotedActualCost: &price, BalanceCost: price}
	u := UsageLog{RequestID: c.RequestID, APIKeyID: 7, AccountID: 8, UserID: 9, Model: c.Model, InputTokens: 29, OutputTokens: 4, CacheReadTokens: 12, ActualCost: QuantizeUsageBillingAmount(price), TotalCost: 3, RateMultiplier: 0.7, SLAExcluded: true, CreatedAt: time.Now().UTC()}
	return c, u
}
func testUsageOutbox(t *testing.T, dir string) *usageOutbox {
	t.Helper()
	o, err := openUsageOutbox(dir, config.DatabaseConfig{DBName: "test", Host: "local", Port: 5432})
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.close() })
	return o
}
func dueNow(t *testing.T, o *usageOutbox) []outboxTicket {
	t.Helper()
	_, err := o.db.Exec("UPDATE usage_outbox SET due_ms=0")
	require.NoError(t, err)
	rows, err := o.due(t.Context())
	require.NoError(t, err)
	return rows
}
func TestUsageOutboxSurvivesCanceledRequestAndRestart(t *testing.T) {
	dir := t.TempDir()
	o := testUsageOutbox(t, dir)
	var mode string
	var synchronous int
	require.NoError(t, o.db.QueryRow("PRAGMA journal_mode").Scan(&mode))
	require.Equal(t, "wal", mode)
	require.NoError(t, o.db.QueryRow("PRAGMA synchronous").Scan(&synchronous))
	require.Equal(t, 2, synchronous)
	cmd, usage := outboxInput()
	sentinel := "must-not-persist"
	usage.UserAgent, usage.IPAddress, usage.SessionID = &sentinel, &sentinel, &sentinel
	usage.User = &User{Email: sentinel}
	usage.APIKey = &APIKey{Key: sentinel}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r := &upstreamUsageBillingLanes{outbox: o, UsageSettlementRepository: outboxApply(func(ctx context.Context, _ *UsageBillingCommand, _ *UsageLog) (*UsageBillingRecovery, error) {
		var raw []byte
		require.NoError(t, o.db.QueryRow("SELECT payload FROM usage_outbox").Scan(&raw))
		require.NotContains(t, string(raw), sentinel)
		return nil, AtBillingStage(BillingStageAdmission, ctx.Err())
	})}
	_, err := r.ApplyUsage(ctx, &cmd, &usage)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int64(1), o.stats().Pending)
	originalTime := usage.CreatedAt
	require.NotNil(t, usage.APIKey)
	usage.InputTokens = 1000
	*cmd.QuotedActualCost = 18
	require.NoError(t, o.close())
	fresh := testUsageOutbox(t, dir)
	rows := dueNow(t, fresh)
	require.Len(t, rows, 1)
	var settled int
	apply := outboxApply(func(ctx context.Context, c *UsageBillingCommand, u *UsageLog) (*UsageBillingRecovery, error) {
		require.NoError(t, ctx.Err())
		require.Equal(t, cmd.RequestFingerprint, c.RequestFingerprint)
		require.Equal(t, 1.234567895, *c.QuotedActualCost)
		require.Equal(t, 1.23456790, c.BalanceCost)
		require.Equal(t, 29, u.InputTokens)
		require.Equal(t, 12, u.CacheReadTokens)
		require.True(t, u.SLAExcluded)
		require.True(t, u.CreatedAt.Equal(originalTime))
		require.Nil(t, u.User)
		require.Nil(t, u.APIKey)
		settled++
		return &UsageBillingRecovery{Settled: true, Result: UsageBillingApplyResult{Applied: true}}, nil
	})
	fresh.recoverBatch(t.Context(), apply, nil, nil)
	fresh.recoverBatch(t.Context(), apply, nil, nil)
	require.Equal(t, 1, settled)
	require.Empty(t, dueNow(t, fresh))
	require.Equal(t, int64(0), fresh.stats().Pending)
	require.Equal(t, uint64(1), fresh.stats().Recovered)
}

func TestUsageOutboxConfirmedCommitNeverReapplies(t *testing.T) {
	o := testUsageOutbox(t, t.TempDir())
	c, u := outboxInput()
	c.APIKeyQuotaCost = c.BalanceCost
	var calls int
	direct := outboxApply(func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
		calls++
		return nil, BillingCommitFailure(errors.New("ack lost"), true)
	})
	r := &upstreamUsageBillingLanes{outbox: o, UsageSettlementRepository: direct}
	_, err := r.ApplyUsage(t.Context(), &c, &u)
	require.True(t, BillingReceiptConfirmed(err))
	auth := &outboxAuth{fail: true}
	for i := 0; i < 2; i++ {
		rows := dueNow(t, o)
		require.Len(t, rows, 1)
		require.Equal(t, outboxCacheOnly, rows[0].state)
		o.recoverBatch(t.Context(), direct, nil, auth)
		auth.fail = false
	}
	require.Equal(t, 1, calls)
	require.Equal(t, 2, auth.calls)
	require.Empty(t, dueNow(t, o))
}
func TestUsageOutboxPendingConflictAndCorruptOrStale(t *testing.T) {
	for _, kind := range []string{"conflict", "malformed", "old", "legacy", "exhausted", "bad_amount"} {
		t.Run(kind, func(t *testing.T) {
			o := testUsageOutbox(t, t.TempDir())
			c, u := outboxInput()
			id, err := o.stage(t.Context(), &c, &u)
			require.NoError(t, err)
			_, err = o.stage(t.Context(), &c, &u)
			require.ErrorIs(t, err, ErrUsageBillingOutcomeUnknown)
			other := c
			other.RequestFingerprint = "conflicting"
			_, err = o.stage(t.Context(), &other, &u)
			require.ErrorIs(t, err, ErrUsageBillingRequestConflict)
			rows := dueNow(t, o)
			require.Len(t, rows, 1)
			row := rows[0]
			require.Equal(t, id, row.id)
			switch kind {
			case "malformed":
				row.payload = []byte("{")
			case "old":
				row.created = time.Now().Add(-25 * time.Hour).UnixMilli()
			case "exhausted":
				row.attempts = outboxMaxAttempts
			case "bad_amount":
				row.fingerprint = "changed"
			}
			o.recoverOne(t.Context(), row, outboxApply(func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
				switch kind {
				case "conflict":
					return nil, ErrUsageBillingRequestConflict
				case "legacy":
					return &UsageBillingRecovery{Settled: false}, nil
				default:
					t.Fatal("bad ticket reached monetary layer")
					return nil, nil
				}
			}), nil, nil)
			require.Empty(t, dueNow(t, o))
			require.Equal(t, int64(1), o.stats().Blocked)
		})
	}
}

func TestUsageOutboxConcurrentDuplicateAndLateAck(t *testing.T) {
	o := testUsageOutbox(t, t.TempDir())
	var writers atomic.Int64
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			c, u := outboxInput()
			if _, err := o.stage(t.Context(), &c, &u); err == nil {
				writers.Add(1)
			} else if !errors.Is(err, ErrUsageBillingOutcomeUnknown) {
				t.Errorf("unexpected result: %v", err)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, writers.Load())
	first := dueNow(t, o)[0]
	o.update(first.id, outboxDone, 0)
	c, u := outboxInput()
	id, err := o.stage(t.Context(), &c, &u)
	require.NoError(t, err)
	require.NotEqual(t, first.id, id)
	o.update(first.id, outboxDone, 0)
	require.Len(t, dueNow(t, o), 1)
}

func TestUsageOutboxConcurrentGroupCommitStageAndDone(t *testing.T) {
	o := testUsageOutbox(t, t.TempDir())
	const n = 48
	ids := make([]int64, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			c, u := outboxInput()
			c.RequestID = fmt.Sprintf("group-%d", i)
			u.RequestID = c.RequestID
			id, err := o.stage(t.Context(), &c, &u)
			if err != nil {
				t.Errorf("stage: %v", err)
				return
			}
			ids[i] = id
		})
	}
	wg.Wait()
	unique := make(map[int64]struct{}, n)
	for _, id := range ids {
		unique[id] = struct{}{}
	}
	require.Len(t, unique, n)
	for i := range n {
		require.Positive(t, ids[i])
		require.True(t, o.update(ids[i], outboxDone, 0))
	}
	require.Empty(t, dueNow(t, o))
	c, u := outboxInput()
	id, err := o.stage(t.Context(), &c, &u)
	require.NoError(t, err)
	dup, err := o.stage(t.Context(), &c, &u)
	require.Zero(t, dup)
	require.ErrorIs(t, err, ErrUsageBillingOutcomeUnknown)
	conflict, cu := outboxInput()
	conflict.RequestFingerprint = "different"
	_, err = o.stage(t.Context(), &conflict, &cu)
	require.ErrorIs(t, err, ErrUsageBillingRequestConflict)
	require.True(t, o.update(id, outboxDone, 0))
}

func TestUsageOutboxRecoverBatchDrainsMultipleBatches(t *testing.T) {
	o := testUsageOutbox(t, t.TempDir())
	const n = 40
	for i := range n {
		c, u := outboxInput()
		c.RequestID = fmt.Sprintf("backlog-%d", i)
		u.RequestID = c.RequestID
		_, err := o.stage(t.Context(), &c, &u)
		require.NoError(t, err)
	}
	_, err := o.db.Exec("UPDATE usage_outbox SET due_ms=0")
	require.NoError(t, err)
	var settled atomic.Int64
	repo := outboxApply(func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
		settled.Add(1)
		return &UsageBillingRecovery{Settled: true}, nil
	})
	o.recoverBatch(t.Context(), repo, nil, nil)
	require.EqualValues(t, n, settled.Load())
	require.Empty(t, dueNow(t, o))
}

func TestUsageOutboxDiskFailureStillTriesPrimaryAndReports(t *testing.T) {
	o := testUsageOutbox(t, t.TempDir())
	require.NoError(t, o.close())
	c, u := outboxInput()
	calls := 0
	direct := outboxApply(func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
		calls++
		return nil, sql.ErrConnDone
	})
	r := &upstreamUsageBillingLanes{outbox: o, UsageSettlementRepository: direct}
	_, err := r.ApplyUsage(t.Context(), &c, &u)
	require.ErrorIs(t, err, sql.ErrConnDone)
	require.Equal(t, uint64(1), o.stats().StorageErrors)
	require.Equal(t, 1, calls)
}

func TestUsageOutboxScopeAndHappyPath(t *testing.T) {
	o := testUsageOutbox(t, t.TempDir())
	direct := outboxApply(func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
		return &UsageBillingRecovery{Settled: true, Result: UsageBillingApplyResult{Applied: true}}, nil
	})
	r := &upstreamUsageBillingLanes{outbox: o, UsageSettlementRepository: direct}
	c, u := outboxInput()
	_, err := r.ApplyUsage(t.Context(), &c, &u)
	require.NoError(t, err)
	require.Empty(t, dueNow(t, o))
	for _, change := range []func(*UsageBillingCommand, *UsageLog){
		func(c *UsageBillingCommand, u *UsageLog) { c.FundingLeaseID = "lease" },
		func(c *UsageBillingCommand, u *UsageLog) { c.TeamID = &c.UserID },
		func(c *UsageBillingCommand, u *UsageLog) { u.ImageCount = 1 },
		func(c *UsageBillingCommand, u *UsageLog) { c.AgentPricing = &AgentBillingSnapshot{} },
		func(c *UsageBillingCommand, u *UsageLog) { c.BalanceCost = 0 },
		func(c *UsageBillingCommand, u *UsageLog) { c.SubscriptionCost = 1 },
	} {
		c, u = outboxInput()
		change(&c, &u)
		_, err := r.ApplyUsage(t.Context(), &c, &u)
		require.NoError(t, err)
	}
	require.Equal(t, uint64(1), o.stats().Staged)
}

func TestUsageOutboxTwoWorkersClaimOneReplay(t *testing.T) {
	dir := t.TempDir()
	first := testUsageOutbox(t, dir)
	c, u := outboxInput()
	_, err := first.stage(t.Context(), &c, &u)
	require.NoError(t, err)
	second := testUsageOutbox(t, dir)
	row := dueNow(t, first)[0]
	require.True(t, first.claim(t.Context(), row))
	require.False(t, second.claim(t.Context(), row))
	// Simulate an interrupted claim and the expiration of its recovery lease.
	require.True(t, second.claim(t.Context(), dueNow(t, second)[0]))
	require.True(t, second.update(row.id, outboxDone, 0))
	require.False(t, first.update(row.id, outboxDone, 0))
	require.NoError(t, first.refresh(t.Context()))
	require.Zero(t, first.stats().Pending)
}

func BenchmarkUsageOutboxStageAndAck(b *testing.B) {
	o, err := openUsageOutbox(b.TempDir(), config.DatabaseConfig{DBName: "bench"})
	if err != nil {
		b.Fatal(err)
	}
	defer o.close()
	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c, u := outboxInput()
			c.RequestID = fmt.Sprintf("synthetic-%d", seq.Add(1))
			u.RequestID = c.RequestID
			id, err := o.stage(b.Context(), &c, &u)
			if err != nil || !o.update(id, outboxDone, 0) {
				b.Errorf("failed to stage and ACK: %v", err)
				return
			}
		}
	})
}
