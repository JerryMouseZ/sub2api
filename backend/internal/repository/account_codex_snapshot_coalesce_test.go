//go:build unit

package repository

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

type codexSnapshotCache struct {
	service.SchedulerCache
	publish func(string) error
}

func (c *codexSnapshotCache) SetAccount(_ context.Context, a *service.Account) error {
	return c.publish(a.Name)
}

func (c *codexSnapshotCache) DeleteAccount(_ context.Context, _ int64) error {
	return c.publish("deleted")
}

func codexSnapshotRepo(t *testing.T, cache *codexSnapshotCache) (*accountRepository, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	return newAccountRepositoryWithSQL(client, db, cache), mock
}

func expectCodexPublication(mock sqlmock.Sqlmock, name string) {
	mock.ExpectBegin()
	mock.ExpectExec(`SELECT pg_advisory_xact_lock\(\$1\)`).WithArgs(int64(0x5780000000000000) ^ 17).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT .* FROM .*accounts").WillReturnRows(sqlmock.NewRows([]string{"id", "name"}).AddRow(17, name))
	mock.ExpectQuery("SELECT .* FROM .*account_groups").WillReturnRows(sqlmock.NewRows([]string{"account_id"}))
	mock.ExpectCommit()
}

func TestCodexSnapshotCoalescesAfterLockedRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		unblock := make(chan struct{})
		var writes []string
		cache := &codexSnapshotCache{publish: func(name string) error {
			if name == "old" {
				<-unblock
			}
			writes = append(writes, name)
			return nil
		}}
		repo, mock := codexSnapshotRepo(t, cache)
		other := newAccountRepositoryWithSQL(repo.client, repo.sql, cache)
		expectCodexPublication(mock, "old")
		expectCodexPublication(mock, "latest")

		const callers = 32
		results := make(chan error, callers+1)
		go func() { results <- repo.publishSchedulerAccountSnapshot(t.Context(), 17) }()
		synctest.Wait()
		require.Empty(t, results)
		for range callers {
			go func() { results <- other.publishSchedulerAccountSnapshot(t.Context(), 17) }()
		}
		synctest.Wait()
		require.Empty(t, results)
		close(unblock)
		for range callers + 1 {
			require.NoError(t, <-results)
		}
		require.Equal(t, []string{"old", "latest"}, writes)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestCodexSnapshotPublishesMixedVersionUnapplied(t *testing.T) {
	var writes []string
	repo, mock := codexSnapshotRepo(t, &codexSnapshotCache{publish: func(name string) error {
		writes = append(writes, name)
		return nil
	}})
	updates := map[string]any{"codex_5h_used_percent": 20, "codex_usage_updated_at": "2026-01-01T00:00:00Z"}
	for _, label := range []string{"partial", "credits"} {
		mock.ExpectBegin()
		mock.ExpectQuery("UPDATE accounts AS a").WillReturnRows(sqlmock.NewRows([]string{"applied"}).AddRow(false))
		mock.ExpectCommit()
		if label == "credits" {
			updates["codex_credits_snapshot"] = 123
		}
		expectCodexPublication(mock, label)
		applied, err := repo.UpdateCodexUsageSnapshot(t.Context(), 17, updates)
		require.NoError(t, err)
		require.False(t, applied)
	}
	require.Equal(t, []string{"partial", "credits"}, writes)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCodexSnapshotPublicationIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := &codexSnapshotCache{publish: func(string) error { return nil }}
		repo, mock := codexSnapshotRepo(t, cache)
		other, _ := codexSnapshotRepo(t, cache)
		key := schedulerPublicationKey{cache, repo.sql, 17}
		release := make(chan struct{})
		defer close(release)
		go func() {
			if err := key.publish(t.Context(), func() error { <-release; return nil }); err != nil {
				t.Error(err)
			}
		}()
		synctest.Wait()
		for _, independent := range []schedulerPublicationKey{
			{cache, repo.sql, 18}, {cache, other.sql, 17}, {&codexSnapshotCache{}, repo.sql, 17},
		} {
			require.NoError(t, independent.publish(t.Context(), func() error { return nil }))
		}

		// A transaction-scoped client must use its own advisory lock and
		// leave commit to the transaction owner, even with the same key.
		mock.ExpectBegin()
		tx, err := repo.client.Tx(t.Context())
		require.NoError(t, err)
		repo.client = tx.Client()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT .* FROM .*accounts").WillReturnRows(sqlmock.NewRows([]string{"id"}))
		mock.ExpectRollback()
		require.NoError(t, repo.publishSchedulerAccountSnapshot(t.Context(), 17))
		require.NoError(t, tx.Rollback())
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestCodexSnapshotTrailingErrorAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key := schedulerPublicationKey{id: 17}
		release := make(chan struct{})
		first := make(chan error, 1)
		go func() {
			first <- key.publish(t.Context(), func() error { <-release; return nil })
		}()
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		canceled := make(chan error, 1)
		failed := errors.New("publication failed")
		var calls atomic.Int32
		publish := func() error { calls.Add(1); return failed }
		go func() { canceled <- key.publish(ctx, publish) }()
		synctest.Wait()
		results := make(chan error, 2)
		for range 2 {
			go func() { results <- key.publish(t.Context(), publish) }()
		}
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-canceled, context.Canceled)
		close(release)
		require.NoError(t, <-first)
		for range 2 {
			require.ErrorIs(t, <-results, failed)
		}
		require.Equal(t, int32(1), calls.Load())
		require.NoError(t, key.publish(t.Context(), func() error { return nil }))
	})
}

func BenchmarkCodexSnapshotPublication(b *testing.B) {
	var calls atomic.Int64
	key := schedulerPublicationKey{id: 17}
	publish := func() error {
		calls.Add(1)
		runtime.Gosched() // stand in for a blocking database round trip
		return nil
	}
	b.ReportAllocs()
	b.SetParallelism(16)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := key.publish(b.Context(), publish); err != nil {
				b.Error(err)
			}
		}
	})
	b.ReportMetric(float64(calls.Load())/float64(b.N), "publishes/op")
}
