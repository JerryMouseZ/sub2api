package repository

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// Opt-in, loopback disposable empty database only. This test exercises the
// actual repository's shared PostgreSQL row lock rather than a fake locker.
func TestUpstreamAdmissionCohortPostgres(t *testing.T) {
	dsn := os.Getenv("SUB2API_POOL_COHORT_TEST_DSN")
	if dsn == "" {
		t.Skip("requires isolated disposable PostgreSQL")
	}
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1", u.Hostname())
	require.Equal(t, "/gwab_pool_cohort", u.Path)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer db.Close()
	var tables int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM pg_tables WHERE schemaname='public'").Scan(&tables))
	require.Zero(t, tables)
	_, err = db.ExecContext(ctx, `CREATE TABLE accounts(id bigint PRIMARY KEY,concurrency int,extra jsonb,deleted_at timestamptz);
	INSERT INTO accounts VALUES(1,3,'{}',NULL)`)
	require.NoError(t, err)
	ent := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	r := newAccountRepositoryWithSQL(ent, db, nil)
	firstEntered, firstRelease := make(chan struct{}), make(chan struct{})
	firstResult := make(chan error, 1)
	go func() {
		firstResult <- r.WithUpstreamPoolAdmission(ctx, 1, func(a *service.Account) error {
			close(firstEntered)
			select {
			case <-firstRelease:
			case <-ctx.Done():
				return ctx.Err()
			}
			if a.Concurrency != 3 || a.Extra["upstream_pool_id"] != 0 {
				return fmt.Errorf("wrong original configuration")
			}
			return nil
		})
	}()
	select {
	case <-firstEntered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	const n = 12
	var callbacks sync.WaitGroup
	batchEntered := make(chan struct{}, n)
	batchRelease := make(chan struct{})
	batchResults := make([]error, n)
	for i := range n {
		callbacks.Add(1)
		go func(i int) {
			defer callbacks.Done()
			batchResults[i] = r.WithUpstreamPoolAdmission(ctx, 1, func(a *service.Account) error {
				batchEntered <- struct{}{}
				select {
				case <-batchRelease:
				case <-ctx.Done():
					return ctx.Err()
				}
				if a.Concurrency != 3 || a.Extra["upstream_pool_id"] != 0 {
					return fmt.Errorf("batch saw incorrect configuration")
				}
				return nil
			})
		}(i)
	}
	require.Eventually(t, func() bool {
		r.poolAdmission.mu.Lock()
		defer r.poolAdmission.mu.Unlock()
		return len(r.poolAdmission.active[1]) == n
	}, time.Second, time.Millisecond)
	close(firstRelease)
	require.NoError(t, <-firstResult)
	for range n {
		select {
		case <-batchEntered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	// A different connection cannot bind a formerly independent account to a
	// new shared pool while ANY of the selected cohort acquires its slot.
	writer, stop := context.WithTimeout(ctx, 150*time.Millisecond)
	_, err = db.ExecContext(writer, `UPDATE accounts SET concurrency=2,extra='{"upstream_pool_id":7,"upstream_pool_concurrency":4}' WHERE id=1`)
	stop()
	require.Error(t, err)
	close(batchRelease)
	callbacks.Wait()
	for _, err := range batchResults {
		require.NoError(t, err)
	}
	_, err = db.ExecContext(ctx, `UPDATE accounts SET concurrency=2,extra='{"upstream_pool_id":7,"upstream_pool_concurrency":4}' WHERE id=1`)
	require.NoError(t, err)
	require.NoError(t, r.WithUpstreamPoolAdmission(ctx, 1, func(a *service.Account) error {
		if a.Concurrency != 2 || a.Extra["upstream_pool_id"] != 7 || a.Extra["upstream_pool_concurrency"] != 4 {
			return fmt.Errorf("new admission reused old row")
		}
		return nil
	}))
}
