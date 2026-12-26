//go:build unit

package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

type walletJournalStub struct {
	outboxApply
	persist func([]WalletMutation) ([]WalletMutationResult, error)
	due     []WalletTicket
	closed  atomic.Bool
}

func (s *walletJournalStub) PersistWalletBatch(_ context.Context, b []WalletMutation) ([]WalletMutationResult, error) {
	return s.persist(b)
}
func (s *walletJournalStub) ClaimWalletBatch(context.Context, int) ([]WalletTicket, error) {
	return s.due, nil
}
func (s *walletJournalStub) WalletBacklog(context.Context) (int64, int64, error) {
	return int64(len(s.due)), 0, nil
}
func (s *walletJournalStub) Close() error { s.closed.Store(true); return nil }

func TestPostgresWalletDurableOwnerAndFallback(t *testing.T) {
	for _, scenario := range []string{"ok", "db-stage-down", "pg-conflict", "pg-duplicate", "apply-down", "receipt-confirmed", "ack-down", "two-stores-down", "invalid-ticket", "non-wallet"} {
		t.Run(scenario, func(t *testing.T) {
			c, u := outboxInput()
			secret := "do-not-journal"
			u.IPAddress = &secret
			u.SessionID = &secret
			u.UserAgent = &secret
			u.User = &User{Email: secret}
			local := testUsageOutbox(t, t.TempDir())
			var direct, queued atomic.Int32
			var durable atomic.Bool
			var state atomic.Int32
			state.Store(-9)
			ok := &UsageBillingRecovery{Settled: true, Result: UsageBillingApplyResult{Applied: true}}
			primary := &walletJournalStub{}
			primary.persist = func(b []WalletMutation) ([]WalletMutationResult, error) {
				if len(b) != 1 {
					return nil, errors.New("unexpected batch")
				}
				if b[0].Insert != nil {
					switch scenario {
					case "db-stage-down", "two-stores-down":
						return nil, sql.ErrConnDone
					case "pg-conflict":
						return []WalletMutationResult{{Err: ErrUsageBillingRequestConflict}}, nil
					case "pg-duplicate":
						return []WalletMutationResult{{Err: ErrUsageBillingOutcomeUnknown}}, nil
					}
					var decoded outboxEnvelope
					if err := json.Unmarshal(b[0].Insert.Payload, &decoded); err != nil {
						return nil, err
					}
					if !decoded.matches(c.RequestID, c.APIKeyID, c.RequestFingerprint) ||
						decoded.Usage.IPAddress != nil || decoded.Usage.UserAgent != nil || decoded.Usage.SessionID != nil {
						return nil, errors.New("invalid snapshot")
					}
					durable.Store(true)
				} else {
					if b[0].ID != 7 {
						return nil, errors.New("wrong ACK")
					}
					if scenario == "ack-down" {
						return nil, sql.ErrConnDone
					}
					state.Store(int32(b[0].State))
				}
				return []WalletMutationResult{{ID: 7, Changed: true}}, nil
			}
			primary.outboxApply = func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
				queued.Add(1)
				if !durable.Load() {
					return nil, errors.New("not durable")
				}
				switch scenario {
				case "apply-down":
					return nil, context.DeadlineExceeded
				case "receipt-confirmed":
					return nil, BillingCommitFailure(errors.New("lost ack"), true)
				}
				return ok, nil
			}
			pg, err := openWalletJournal(primary)
			require.NoError(t, err)
			defer pg.close()
			r := &upstreamUsageBillingLanes{primary: pg, outbox: local, UsageSettlementRepository: outboxApply(
				func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
					direct.Add(1)
					if scenario == "two-stores-down" {
						return nil, sql.ErrConnDone
					}
					if scenario == "db-stage-down" && local.stats().Pending != 1 {
						return nil, errors.New("failure protection missing")
					}
					return ok, nil
				})}
			if scenario == "two-stores-down" {
				require.NoError(t, local.close())
			}
			if scenario == "invalid-ticket" {
				u.UserID++
			}
			if scenario == "non-wallet" {
				c.SubscriptionID = &c.UserID
			}
			rec, err := r.ApplyUsage(t.Context(), &c, &u)
			if scenario != "db-stage-down" {
				require.Zero(t, local.stats().WriteOperations)
			}
			switch scenario {
			case "pg-conflict", "pg-duplicate", "invalid-ticket":
				require.Error(t, err)
				require.True(t, isTicketConflict(err))
				require.Zero(t, queued.Load()+direct.Load())
				require.Zero(t, pg.stats().Fallbacks)
			case "db-stage-down":
				require.NoError(t, err)
				require.Same(t, ok, rec)
				require.EqualValues(t, 1, pg.stats().Fallbacks)
				require.EqualValues(t, 1, local.stats().Staged)
				require.EqualValues(t, 1, direct.Load())
				require.Zero(t, queued.Load())
				require.Zero(t, local.stats().Pending)
			case "non-wallet":
				require.NoError(t, err)
				require.Zero(t, pg.stats().WriteOperations)
				require.EqualValues(t, 1, direct.Load())
			case "two-stores-down":
				require.ErrorIs(t, err, sql.ErrConnDone)
				require.Nil(t, rec)
				require.EqualValues(t, 1, pg.stats().StorageErrors)
				require.EqualValues(t, 1, local.stats().StorageErrors)
			case "receipt-confirmed":
				require.True(t, BillingReceiptConfirmed(err))
				require.EqualValues(t, outboxCacheOnly, state.Load())
				require.Zero(t, direct.Load())
			case "apply-down":
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.EqualValues(t, 1, pg.stats().Pending)
				require.EqualValues(t, outboxPending, state.Load())
				require.Zero(t, direct.Load())
			case "ack-down":
				require.NoError(t, err)
				require.Same(t, ok, rec)
				require.EqualValues(t, 1, pg.stats().Pending)
				require.EqualValues(t, 1, pg.stats().StorageErrors)
				require.Zero(t, direct.Load())
			default:
				require.NoError(t, err)
				require.Same(t, ok, rec)
				require.Zero(t, direct.Load())
				require.EqualValues(t, 1, queued.Load())
				require.Zero(t, pg.stats().Pending)
				require.EqualValues(t, outboxDone, state.Load())
			}
		})
	}
}

func TestPostgresWalletRecoveryOnlyReplaysPending(t *testing.T) {
	c, u := outboxInput()
	c.Normalize()
	data, err := json.Marshal(newWalletEnvelope(&c, &u))
	require.NoError(t, err)
	row := WalletTicket{ID: 3, RequestID: c.RequestID, APIKeyID: c.APIKeyID, Fingerprint: c.RequestFingerprint,
		Payload: data, CreatedMS: time.Now().UnixMilli()}
	applied := row
	applied.ID, applied.State = 4, outboxCacheOnly
	corrupt := row
	corrupt.ID, corrupt.Fingerprint = 5, "bad"
	var calls atomic.Int32
	s := &walletJournalStub{due: []WalletTicket{row, applied, corrupt}}
	s.outboxApply = func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
		calls.Add(1)
		return &UsageBillingRecovery{Settled: true}, nil
	}
	s.persist = func(ops []WalletMutation) ([]WalletMutationResult, error) {
		require.Len(t, ops, 3)
		out := make([]WalletMutationResult, len(ops))
		for i, op := range ops {
			want := outboxDone
			if op.ID == 5 {
				want = outboxBlocked
			}
			require.Equal(t, want, op.State)
			out[i] = WalletMutationResult{ID: op.ID, Changed: true}
		}
		return out, nil
	}
	pg, err := openWalletJournal(s)
	require.NoError(t, err)
	defer pg.close()
	pg.recoverPostgres(t.Context(), nil, nil)
	require.EqualValues(t, 1, calls.Load())
	require.EqualValues(t, 2, pg.stats().Recovered)
	require.EqualValues(t, 1, pg.stats().Blocked)
	require.Zero(t, pg.stats().Pending)
}

// One iteration is one request per concurrent caller.
func BenchmarkWalletJournalPipeline(b *testing.B) {
	for _, callers := range []int{1, 16, 64, 256, 2000} {
		for _, wallets := range []int{1, 8} {
			b.Run(fmt.Sprintf("callers%d/wallets%d", callers, wallets), func(b *testing.B) {
				var active, peak, batches atomic.Int64
				var sequence atomic.Int64
				o, err := openWalletJournal(&walletJournalStub{persist: func(ops []WalletMutation) ([]WalletMutationResult, error) {
					n := active.Add(1)
					for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
					}
					batches.Add(1)
					time.Sleep(2 * time.Millisecond)
					active.Add(-1)
					results := make([]WalletMutationResult, len(ops))
					for i, op := range ops {
						results[i].ID = op.ID
						if op.Insert != nil {
							results[i].ID = sequence.Add(1)
						}
					}
					return results, nil
				}})
				require.NoError(b, err)
				defer o.close()
				samples := make([]time.Duration, b.N*callers)
				start := make(chan struct{})
				var wg, ready sync.WaitGroup
				ready.Add(callers)
				for i := range callers {
					wg.Go(func() {
						user := int64(i%wallets + 1)
						var id int64

						ready.Done()
						<-start
						for j := range b.N {
							t := time.Now()
							x := &outboxWrite{id: id, state: outboxDone}
							if j%2 == 0 {
								x.id = 0
								x.insert = &outboxTicket{apiKey: user, request: fmt.Sprint(j*callers + i)}
							}
							if err := o.write(x); err != nil {
								b.Error(err)
							}
							id = x.id
							samples[j*callers+i] = time.Since(t)
						}
					})
				}
				ready.Wait()
				b.ResetTimer()
				close(start)
				wg.Wait()
				b.StopTimer()
				slices.Sort(samples)
				b.ReportMetric(float64(samples[(len(samples)*99-1)/100].Microseconds()), "us/p99")
				b.ReportMetric(float64(len(samples))/b.Elapsed().Seconds(), "requests/s")
				b.ReportMetric(float64(len(samples))/float64(batches.Load()), "ops/batch")
				b.ReportMetric(float64(peak.Load()), "max-active")
			})
		}
	}
}

// Run the same stage + ACK workload against the original serial writer and
// the PostgreSQL lanes. The stub charges only for commits, even for mixed SQL.
func runWalletJournalPairs(tb testing.TB, split bool, callers, rounds int) time.Duration {
	tb.Helper()
	var sequence, mixed atomic.Int64
	store := &walletJournalStub{persist: func(ops []WalletMutation) ([]WalletMutationResult, error) {
		time.Sleep(2 * time.Millisecond)
		results := make([]WalletMutationResult, len(ops))
		isMixed := false
		for i, op := range ops {
			if (op.Insert != nil) != (ops[0].Insert != nil) {
				isMixed = true
			}
			id := op.ID
			if op.Insert != nil {
				id = sequence.Add(1)
			}
			results[i] = WalletMutationResult{ID: id, Changed: true}
		}
		if isMixed {
			mixed.Add(1)
		}
		return results, nil
	}}
	o := &usageOutbox{pg: store}
	if split {
		o.startWriter()
	} else {
		o.writer.in = make(chan *outboxWrite)
		o.writer.stopped = make(chan struct{})
		go o.writeLoop()
	}
	defer o.close()

	var ready, wg sync.WaitGroup
	ready.Add(callers)
	start := make(chan struct{})
	for i := range callers {
		wg.Go(func() {
			ready.Done()
			<-start
			for j := range rounds {
				c, u := outboxInput()
				c.RequestID = fmt.Sprint(j*callers + i)
				u.RequestID = c.RequestID
				id, err := o.stage(tb.Context(), &c, &u)
				if err != nil || id <= 0 || !o.update(id, outboxDone, 0) {
					tb.Errorf("stage + ACK failed for ticket %d: %v", id, err)
					return
				}
			}
		})
	}
	ready.Wait()
	b, benchmarking := tb.(*testing.B)
	if benchmarking {
		b.ResetTimer()
	}
	begin := time.Now()
	close(start)
	wg.Wait()
	elapsed := time.Since(begin)
	if benchmarking {
		b.StopTimer()
		b.ReportMetric(float64(callers*rounds)/b.Elapsed().Seconds(), "pairs/s")
		b.ReportMetric(float64(mixed.Load()), "mixed-batches")
	}
	stats := o.stats()
	require.EqualValues(tb, callers*rounds, stats.Staged)
	require.EqualValues(tb, 2*callers*rounds, stats.WriteOperations)
	require.Zero(tb, stats.Pending)
	require.LessOrEqual(tb, stats.MaxBatchSize, uint64(outboxBatchLimit))
	if split {
		require.Zero(tb, mixed.Load())
	}
	return elapsed
}

func TestWalletJournalSplitLanes(t *testing.T) {
	// Virtual time measures the commit schedule without host CPU or timer jitter.
	for _, callers := range []int{1, 32, 256, 1024} {
		t.Run(fmt.Sprintf("callers%d", callers), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				serial := runWalletJournalPairs(t, false, callers, 8)
				split := runWalletJournalPairs(t, true, callers, 8)
				require.GreaterOrEqual(t, float64(serial)/float64(split), 1.4)
			})
		})
	}
}

// One iteration completes one durable stage + ACK pair per caller.
func BenchmarkWalletJournalSplitLanes(b *testing.B) {
	for _, callers := range []int{1, 32, 256, 1024} {
		for _, mode := range []string{"serial", "split"} {
			b.Run(fmt.Sprintf("callers%d/%s", callers, mode), func(b *testing.B) {
				runWalletJournalPairs(b, mode == "split", callers, b.N)
			})
		}
	}
}

func TestWalletJournalCloseDrainsBothLanes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var intake, transitions atomic.Int64
		store := &walletJournalStub{}
		store.persist = func(ops []WalletMutation) ([]WalletMutationResult, error) {
			if ops[0].Insert != nil {
				intake.Add(1)
			} else {
				transitions.Add(1)
			}
			<-release
			if store.closed.Load() {
				return nil, sql.ErrConnDone
			}
			results := make([]WalletMutationResult, len(ops))
			for i, op := range ops {
				results[i] = WalletMutationResult{ID: op.ID, Changed: true}
			}
			return results, nil
		}
		o, err := openWalletJournal(store)
		require.NoError(t, err)
		var wg sync.WaitGroup
		// Occupy every worker, then leave one accepted write in each queue.
		for i := range pgWritersPerLane + 1 {
			wg.Go(func() {
				c, u := outboxInput()
				c.RequestID = fmt.Sprint(i)
				u.RequestID = c.RequestID
				if _, err := o.stage(t.Context(), &c, &u); err != nil {
					t.Error(err)
				}
			})
			wg.Go(func() {
				if !o.update(int64(i+1), outboxDone, 0) {
					t.Error("accepted ACK failed")
				}
			})
			time.Sleep(pgBatchWait)
			synctest.Wait()
		}
		require.EqualValues(t, pgWritersPerLane, intake.Load())
		require.EqualValues(t, pgWritersPerLane, transitions.Load())
		closeWriter := func() {
			if err := o.close(); err != nil {
				t.Error(err)
			}
		}
		wg.Go(closeWriter)
		synctest.Wait()
		require.False(t, store.closed.Load())
		require.ErrorIs(t, o.write(&outboxWrite{insert: &outboxTicket{}}), sql.ErrConnDone)
		require.ErrorIs(t, o.write(outboxTransition(1, outboxDone, 0)), sql.ErrConnDone)
		wg.Go(closeWriter)
		close(release)
		wg.Wait()
		require.True(t, store.closed.Load())
		require.EqualValues(t, 2*(pgWritersPerLane+1), o.stats().WriteOperations)
		require.Zero(t, o.stats().Pending)
	})
}

func TestWalletJournalCanceledRequestWaitsForStageAndAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ticket, sequence atomic.Int64
		store := &walletJournalStub{}
		store.persist = func(ops []WalletMutation) ([]WalletMutationResult, error) {
			time.Sleep(2 * time.Millisecond)
			op := ops[0]
			if op.Insert != nil {
				id := sequence.Add(1)
				if !ticket.CompareAndSwap(0, id) {
					return []WalletMutationResult{{Err: ErrUsageBillingOutcomeUnknown}}, nil
				}
				return []WalletMutationResult{{ID: id, Changed: true}}, nil
			}
			removed := op.State == outboxDone && ticket.CompareAndSwap(op.ID, 0)
			return []WalletMutationResult{{ID: op.ID, Changed: removed}}, nil
		}
		store.outboxApply = func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
			if ticket.Load() == 0 {
				return nil, errors.New("apply before durable intake")
			}
			return &UsageBillingRecovery{Settled: true}, nil
		}
		o, err := openWalletJournal(store)
		require.NoError(t, err)
		defer o.close()
		r := &upstreamUsageBillingLanes{primary: o}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		for range 2 {
			c, u := outboxInput()
			_, err = r.ApplyUsage(ctx, &c, &u)
			require.NoError(t, err)
			require.Zero(t, ticket.Load(), "ACK must commit before a sequential replay")
		}
		require.EqualValues(t, 2, o.stats().Staged)
		require.Zero(t, o.stats().Pending)
	})
}
