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
				var sequence int64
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
							sequence++
							results[i].ID = sequence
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
