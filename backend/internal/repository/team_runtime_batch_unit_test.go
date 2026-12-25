//go:build unit

package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// The counting path alone is used for allocation comparisons and benchmarks.
type leaseTestDriver struct {
	count atomic.Int64
	exec  func(context.Context, string, []driver.NamedValue) (driver.Result, error)
}

func (d *leaseTestDriver) Driver() driver.Driver                        { return d }
func (d *leaseTestDriver) Open(string) (driver.Conn, error)             { return &leaseTestConn{d}, nil }
func (d *leaseTestDriver) Connect(context.Context) (driver.Conn, error) { return d.Open("") }

type leaseTestConn struct{ *leaseTestDriver }

func (*leaseTestConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (*leaseTestConn) Close() error                        { return nil }
func (c *leaseTestConn) Begin() (driver.Tx, error)         { return c, nil }
func (*leaseTestConn) Commit() error                       { return nil }
func (*leaseTestConn) Rollback() error                     { return nil }
func (c *leaseTestConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.count.Add(1)
	if c.exec != nil {
		return c.exec(ctx, query, args)
	}
	return driver.RowsAffected(0), nil
}

// Tests change the setting and release gates only at synctest quiescence.
// Snapshot eligibility on entry, even when the statement completes much later.
type leaseTestStore struct {
	enabled, member bool
	fail            error
	gates           []chan struct{}
	leases          map[string]service.PersonalLeaseOrigin
	sizes           []int
	deleted         []string
}

func (s *leaseTestStore) repository() *teamRepository {
	s.leases = make(map[string]service.PersonalLeaseOrigin)
	return &teamRepository{db: sql.OpenDB(&leaseTestDriver{exec: s.exec})}
}

func (s *leaseTestStore) exec(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if query == personalLeaseDelete {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id := fmt.Sprint(args[0].Value)
		delete(s.leases, id)
		s.deleted = append(s.deleted, id)
		return driver.RowsAffected(1), nil
	}
	if strings.Count(query, "key='teams_enabled' AND value='true'") != 1 ||
		strings.Count(query, "m.user_id=u.id AND m.status='active' AND m.deleted_at IS NULL") != 1 ||
		strings.Count(query, "FOR NO KEY UPDATE OF u") != 1 || args[1].Value != int64(42) {
		return nil, errors.New("missing lease eligibility or lock")
	}
	var ids, traces pq.StringArray
	var keys, turns pq.Int64Array
	switch query {
	case personalLeaseSingle:
		ids = append(ids, fmt.Sprint(args[0].Value))
		key, _ := args[2].Value.(int64)
		trace, _ := args[3].Value.(string)
		turn, _ := args[4].Value.(int64)
		keys, traces, turns = append(keys, key), append(traces, trace), append(turns, turn)
	case personalLeaseBatch:
		for i, dest := range map[int]sql.Scanner{0: &ids, 2: &keys, 3: &traces, 4: &turns} {
			if err := dest.Scan(args[i].Value); err != nil {
				return nil, err
			}
		}
		if len(ids) < 2 || len(ids) > personalLeaseBatchLimit || len(ids) != len(keys) || len(ids) != len(traces) || len(ids) != len(turns) {
			return nil, errors.New("invalid lease batch")
		}
	default:
		return nil, errors.New("unexpected statement")
	}

	eligible, fail := s.enabled && s.member, s.fail
	index := len(s.sizes)
	s.sizes = append(s.sizes, len(ids))
	if index < len(s.gates) {
		<-s.gates[index]
	}
	if fail != nil || !eligible {
		return driver.RowsAffected(0), fail
	}
	for i, id := range ids {
		origin := service.PersonalLeaseOrigin{APIKeyID: keys[i], Turn: int(turns[i])}
		if traces[i] != "" {
			trace, err := uuid.Parse(traces[i])
			if err != nil {
				return nil, err
			}
			origin.ClientRequestID = &trace
		}
		s.leases[id] = origin
	}
	return driver.RowsAffected(len(ids)), nil
}

type leaseTestResult struct {
	acquired bool
	err      error
}

func startTestLease(ctx context.Context, r *teamRepository, id string, origin service.PersonalLeaseOrigin) <-chan leaseTestResult {
	ch := make(chan leaseTestResult, 1)
	go func() {
		ok, err := r.BeginPersonalTransferLease(ctx, 42, id, origin)
		ch <- leaseTestResult{ok, err}
	}()
	return ch
}

func TestTeamRuntimePersonalLeaseCohorts(t *testing.T) {
	dbErr := errors.New("eligibility failed")
	for _, tc := range []struct {
		name            string
		enabled, member bool
		fail            error
	}{
		{"disabled", false, true, nil},
		{"nonmember", true, false, nil},
		{"eligible", true, true, nil},
		{"error", true, true, dbErr},
	} {
		for _, n := range []int{1, 32, 256, 2000} {
			t.Run(fmt.Sprintf("%s/%d", tc.name, n), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					gate := make(chan struct{})
					store := leaseTestStore{enabled: tc.enabled, member: tc.member, fail: tc.fail, gates: []chan struct{}{gate}}
					r := store.repository()
					defer r.db.Close()
					acquired := tc.enabled && tc.member && tc.fail == nil
					want := make(map[string]service.PersonalLeaseOrigin)
					results := make([]<-chan leaseTestResult, n)
					for i := range n {
						id := strconv.Itoa(i)
						origin := service.PersonalLeaseOrigin{APIKeyID: int64(i), Turn: i}
						if i%2 != 0 {
							trace := uuid.UUID{byte(i), byte(i >> 8)}
							origin.ClientRequestID = &trace
						}
						results[i] = startTestLease(t.Context(), r, id, origin)
						if acquired {
							want[id] = origin
						}
					}
					synctest.Wait()
					require.Equal(t, []int{1}, store.sizes)
					close(gate)
					synctest.Wait()
					for _, result := range results {
						got := <-result
						require.ErrorIs(t, got.err, tc.fail)
						require.Equal(t, acquired, got.acquired)
					}
					require.Len(t, store.sizes, 1+(n-1+personalLeaseBatchLimit-1)/personalLeaseBatchLimit)
					require.Equal(t, want, store.leases)
					require.Empty(t, r.leaseQueue)
				})
			})
		}
	}
}

func TestPersonalLeaseFreshTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := make(chan struct{}), make(chan struct{})
		store := leaseTestStore{member: true, gates: []chan struct{}{first, second}}
		r := store.repository()
		defer r.db.Close()
		begin := func(turn int) <-chan leaseTestResult {
			return startTestLease(t.Context(), r, strconv.Itoa(turn), service.PersonalLeaseOrigin{Turn: turn})
		}
		handshake := begin(1)
		synctest.Wait()
		store.enabled = true
		a, b := begin(2), begin(3)
		synctest.Wait()
		close(first)
		synctest.Wait()
		store.member = false
		c, d := begin(4), begin(5)
		synctest.Wait()
		close(second)
		synctest.Wait()
		require.Equal(t, leaseTestResult{}, <-handshake)
		require.Equal(t, leaseTestResult{acquired: true}, <-a)
		require.Equal(t, leaseTestResult{acquired: true}, <-b)
		require.Equal(t, leaseTestResult{}, <-c)
		require.Equal(t, leaseTestResult{}, <-d)
		store.member = true
		require.Equal(t, leaseTestResult{acquired: true}, <-begin(6))
		require.Equal(t, []int{1, 2, 2, 1}, store.sizes)
	})
}

func TestPersonalLeaseCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := make(chan struct{}), make(chan struct{})
		store := leaseTestStore{enabled: true, member: true, gates: []chan struct{}{first, second}}
		r := store.repository()
		defer r.db.Close()
		origin := service.PersonalLeaseOrigin{}
		leaderCtx, cancelLeader := context.WithCancel(t.Context())
		leader := startTestLease(leaderCtx, r, "leader", origin)
		synctest.Wait()
		before, cancelBefore := context.WithCancel(t.Context())
		after, cancelAfter := context.WithCancel(t.Context())
		queued := startTestLease(before, r, "queued", origin)
		dispatched := startTestLease(after, r, "dispatched", origin)
		live := startTestLease(t.Context(), r, "live", origin)
		synctest.Wait()
		cancelBefore()
		cancelLeader()
		synctest.Wait()
		require.Equal(t, leaseTestResult{err: context.Canceled}, <-queued)
		close(first)
		synctest.Wait()
		require.Equal(t, []int{1, 2}, store.sizes)
		cancelAfter()
		close(second)
		synctest.Wait()
		require.Equal(t, leaseTestResult{err: context.Canceled}, <-leader)
		require.Equal(t, leaseTestResult{err: context.Canceled}, <-dispatched)
		require.Equal(t, leaseTestResult{acquired: true}, <-live)
		require.Equal(t, map[string]service.PersonalLeaseOrigin{"live": origin}, store.leases)
		require.ElementsMatch(t, []string{"leader", "dispatched"}, store.deleted)
		require.Empty(t, r.leaseQueue)
	})
}

func TestPersonalLeaseTransactionBypass(t *testing.T) {
	outer := &leaseTestDriver{}
	db := sql.OpenDB(outer)
	defer db.Close()
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	tx, err := client.Tx(t.Context())
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	other := &leaseTestDriver{}
	r := &teamRepository{db: sql.OpenDB(other)}
	defer r.db.Close()
	ok, err := r.BeginPersonalTransferLease(dbent.NewTxContext(t.Context(), tx), 42, "tx", service.PersonalLeaseOrigin{})
	require.NoError(t, err)
	require.False(t, ok)
	require.EqualValues(t, 1, outer.count.Load())
	require.Zero(t, other.count.Load())
	require.Nil(t, r.leaseQueue)
}

func TestPersonalLeaseIndependentUsers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		d := &leaseTestDriver{exec: func(_ context.Context, _ string, args []driver.NamedValue) (driver.Result, error) {
			if args[1].Value == int64(42) {
				<-gate
				return driver.RowsAffected(0), nil
			}
			return driver.RowsAffected(1), nil
		}}
		r := &teamRepository{db: sql.OpenDB(d)}
		defer r.db.Close()
		first := startTestLease(t.Context(), r, "first", service.PersonalLeaseOrigin{})
		synctest.Wait()
		ok, err := r.BeginPersonalTransferLease(t.Context(), 43, "other", service.PersonalLeaseOrigin{})
		require.NoError(t, err)
		require.True(t, ok)
		close(gate)
		require.Equal(t, leaseTestResult{}, <-first)
		require.EqualValues(t, 2, d.count.Load())
	})
}

func TestPersonalLeaseCanceledReleaseRetry(t *testing.T) {
	releaseErr := errors.New("release failed")
	for _, failures := range []int{1, 3} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			attempts := 0
			d := &leaseTestDriver{exec: func(ctx context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
				if query == personalLeaseSingle {
					cancel()
					return driver.RowsAffected(1), nil
				}
				require.Equal(t, personalLeaseDelete, query)
				require.NoError(t, ctx.Err())
				attempts++
				if attempts <= failures {
					return nil, releaseErr
				}
				return driver.RowsAffected(1), nil
			}}
			r := &teamRepository{db: sql.OpenDB(d)}
			ok, err := r.BeginPersonalTransferLease(ctx, 42, "cancel", service.PersonalLeaseOrigin{})
			cancel()
			require.NoError(t, r.db.Close())
			require.False(t, ok)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, min(failures+1, 3), attempts)
			require.Equal(t, failures == 3, errors.Is(err, releaseErr))
		})
	}
}

func TestPersonalLeaseIsolatedAllocations(t *testing.T) {
	d := &leaseTestDriver{}
	r := &teamRepository{db: sql.OpenDB(d)}
	defer r.db.Close()
	ctx, origin := context.Background(), service.PersonalLeaseOrigin{APIKeyID: 1234, Turn: 1}
	direct := testing.AllocsPerRun(100, func() {
		if ok, err := r.insertPersonalLease(ctx, 42, "single", origin); ok || err != nil {
			t.Fatal(ok, err)
		}
	})
	d.count.Store(0)
	isolated := testing.AllocsPerRun(100, func() {
		if ok, err := r.BeginPersonalTransferLease(ctx, 42, "single", origin); ok || err != nil {
			t.Fatal(ok, err)
		}
	})
	require.Equal(t, direct, isolated)
	require.EqualValues(t, 101, d.count.Load()) // includes warmup
}

func BenchmarkPersonalLease(b *testing.B) {
	for _, n := range []int{1, 32, 256, 2000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			d := &leaseTestDriver{}
			r := &teamRepository{db: sql.OpenDB(d)}
			defer r.db.Close()
			ctx := context.Background()
			origin := service.PersonalLeaseOrigin{APIKeyID: 1234, Turn: 1}
			ids := make([]string, n)
			for i := range ids {
				ids[i] = strconv.Itoa(i)
			}
			// Hold the first statement until the burst has arrived. No sleeps
			// or artificial network latency are included in these measurements.
			var first atomic.Bool
			if n > 1 {
				d.exec = func(context.Context, string, []driver.NamedValue) (driver.Result, error) {
					if first.Swap(false) {
						for {
							r.leaseMu.Lock()
							pending := len(r.leaseQueue[42])
							r.leaseMu.Unlock()
							if pending == n-1 {
								break
							}
							runtime.Gosched()
						}
					}
					return driver.RowsAffected(0), nil
				}
			}
			begin := func(id string) {
				if ok, err := r.BeginPersonalTransferLease(ctx, 42, id, origin); ok || err != nil {
					b.Error(ok, err)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				if n == 1 {
					begin(ids[0])
					continue
				}
				var wg sync.WaitGroup
				first.Store(true)
				for _, id := range ids {
					wg.Go(func() { begin(id) })
				}
				wg.Wait()
			}
			b.ReportMetric(float64(d.count.Load())/float64(b.N), "queries/op")
		})
	}
}
