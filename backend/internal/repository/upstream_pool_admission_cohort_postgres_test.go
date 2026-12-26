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
	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/lib/pq"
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
	_, err = db.ExecContext(ctx, `CREATE TABLE accounts(id bigint PRIMARY KEY, concurrency int, extra jsonb,
		deleted_at timestamptz, rate_limited_at timestamptz, updated_at timestamptz);
	INSERT INTO accounts(id, concurrency, extra) VALUES(1,3,'{"quota_limit":100}')`)
	require.NoError(t, err)
	migration, err := migrations.FS.ReadFile("446_account_admission_config.sql")
	require.NoError(t, err)
	for range 2 {
		_, err = db.ExecContext(ctx, string(migration))
		require.NoError(t, err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO accounts(id, concurrency, extra)
		VALUES(2,5,'{"upstream_pool_id":"","upstream_pool_concurrency":null}')`)
	require.NoError(t, err)
	var limit, poolID, poolLimit int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT concurrency, upstream_pool_id, upstream_pool_concurrency
		FROM account_admission_config WHERE account_id=2`).Scan(&limit, &poolID, &poolLimit))
	require.Equal(t, 5, limit)
	require.Zero(t, poolID)
	require.Zero(t, poolLimit)
	_, err = db.ExecContext(ctx, "DELETE FROM accounts WHERE id=2")
	require.NoError(t, err)
	require.ErrorIs(t, db.QueryRowContext(ctx, "SELECT account_id FROM account_admission_config WHERE account_id=2").Scan(&limit), sql.ErrNoRows)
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
	case err := <-firstResult:
		t.Fatalf("admission failed before callback: %v", err)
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
	// Use a server-side lock timeout to distinguish a fenced write from
	// a broken query or a failure to get a connection.
	write := func(query string) error {
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		_, err = tx.ExecContext(ctx, "SET LOCAL lock_timeout = '150ms'")
		require.NoError(t, err)
		res, err := tx.ExecContext(ctx, query)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 1, n)
		return tx.Commit()
	}
	require.NoError(t, write(`UPDATE accounts SET updated_at=now(),
		extra=extra || '{"quota_used":3,"quota_daily_used":2,"quota_weekly_used":1}' WHERE id=1`))
	require.NoError(t, write("UPDATE accounts SET rate_limited_at=now(), updated_at=now() WHERE id=1"))
	for _, query := range []string{
		"UPDATE accounts SET concurrency=2 WHERE id=1",
		`UPDATE accounts SET extra=extra || '{"upstream_pool_id":7}' WHERE id=1`,
		`UPDATE accounts SET extra=extra || '{"upstream_pool_concurrency":4}' WHERE id=1`,
		"UPDATE accounts SET deleted_at=now() WHERE id=1",
	} {
		var pgErr *pq.Error
		require.ErrorAs(t, write(query), &pgErr, query)
		require.Equal(t, pq.ErrorCode("55P03"), pgErr.Code, query)
	}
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
	require.NoError(t, write("UPDATE accounts SET deleted_at=now() WHERE id=1"))
	require.ErrorIs(t, r.WithUpstreamPoolAdmission(ctx, 1, func(*service.Account) error {
		return fmt.Errorf("admitted a soft-deleted account")
	}), service.ErrAccountNotFound)
}
