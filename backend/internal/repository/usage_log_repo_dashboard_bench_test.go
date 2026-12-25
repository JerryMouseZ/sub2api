//go:build unit

package repository

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/timezone"
	"github.com/Wei-Shaw/sub2api/internal/pkg/usagestats"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

type dashboardSQL struct {
	*sql.DB
	queries []string
}

func (db *dashboardSQL) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	db.queries = append(db.queries, query)
	return db.DB.QueryContext(ctx, query, args...)
}

func dashboardFixture(t testing.TB) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`
		CREATE TABLE api_keys (user_id INTEGER, status TEXT, deleted_at TEXT);
		INSERT INTO api_keys VALUES (1,'active',NULL),(1,'inactive',NULL),(1,'active','deleted'),(2,'active',NULL);
		CREATE TABLE groups (id INTEGER PRIMARY KEY, platform TEXT);
		INSERT INTO groups VALUES (1,'group'),(2,'composite'),(3,'');
		CREATE TABLE accounts (id INTEGER PRIMARY KEY, platform TEXT);
		INSERT INTO accounts VALUES (1,'fallback'),(2,'actual'),(3,'');
		CREATE TABLE usage_logs (user_id INTEGER, group_id INTEGER, account_id INTEGER, created_at TEXT,
			input_tokens INTEGER, output_tokens INTEGER, cache_creation_tokens INTEGER, cache_read_tokens INTEGER,
			total_cost REAL, actual_cost REAL, duration_ms INTEGER);`)
	require.NoError(t, err)
	now := time.Now()
	_, err = db.Exec(`INSERT INTO usage_logs VALUES
		(1,1,1,$1,2,4,3,5,2,1,10), (1,1,1,$1,2,4,3,5,2,1,20),
		(1,1,1,$1,2,4,3,5,0,0,NULL), (1,2,2,$1,2,4,3,5,10,5,100),
		(1,3,3,$1,2,4,3,5,6,3,NULL), (1,NULL,1,$1,2,4,3,5,4,2,NULL),
		(1,1,1,$2,2,4,3,5,2,1,11), (1,1,1,$3,2,4,3,5,2,1,13),
		(2,1,1,$1,100,100,0,0,99,99,999)`, now, now.Add(-24*time.Hour), now.Add(-10*time.Minute))
	require.NoError(t, err)
	return db
}

func TestGetUserDashboardStatsSinglePass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Use local noon so the ten-minute-old sample belongs to today.
		time.Sleep(time.Until(timezone.Today().Add(36 * time.Hour)))
		db := &dashboardSQL{DB: dashboardFixture(t)}
		repo := &usageLogRepository{sql: db}
		stats, err := repo.GetUserDashboardStats(t.Context(), 1)
		require.NoError(t, err)
		require.Len(t, db.queries, 2)
		require.Contains(t, db.queries[0], "COUNT(*) FILTER (WHERE status = $2)")
		query := db.queries[1]
		require.Equal(t, 1, strings.Count(query, "FROM usage_logs"))
		require.Contains(t, query, "GROUP BY ul.group_id, ul.account_id, success_flag")
		require.Less(t, strings.Index(query, "GROUP BY"), strings.Index(query, "LEFT JOIN groups"))
		require.Less(t, strings.Index(query, "GROUP BY"), strings.Index(query, "LEFT JOIN accounts"))
		require.Equal(t, &UserDashboardStats{
			TotalAPIKeys: 2, ActiveAPIKeys: 1,
			TotalRequests: 8, TotalInputTokens: 16, TotalOutputTokens: 32, TotalCacheCreationTokens: 24, TotalCacheReadTokens: 40,
			TotalTokens: 112, TotalCost: 28, TotalActualCost: 14, AverageDurationMs: 30.8,
			TodayRequests: 7, TodayInputTokens: 14, TodayOutputTokens: 28, TodayCacheCreationTokens: 21, TodayCacheReadTokens: 35,
			TodayTokens: 98, TodayCost: 26, TodayActualCost: 13, Rpm: 1, Tpm: 7,
			ByPlatform: []PlatformDashboardStats{
				{Platform: "actual", TotalRequests: 1, TotalTokens: 14, TotalActualCost: 5, TodayRequests: 1, TodayTokens: 14, TodayActualCost: 5},
				{Platform: "group", TotalRequests: 4, TotalTokens: 56, TotalActualCost: 4, TodayRequests: 3, TodayTokens: 42, TodayActualCost: 3},
				{Platform: "fallback", TotalRequests: 1, TotalTokens: 14, TotalActualCost: 2, TodayRequests: 1, TodayTokens: 14, TodayActualCost: 2},
			},
		}, stats)
		empty, err := repo.GetUserDashboardStats(t.Context(), 3)
		require.NoError(t, err)
		require.Equal(t, &UserDashboardStats{}, empty)
	})
}

type dashboardReader struct {
	service.UsageLogRepository
	calls atomic.Int64
	wait  chan struct{}
	err   error
}

func (r *dashboardReader) GetUserDashboardStats(ctx context.Context, id int64) (*UserDashboardStats, error) {
	r.calls.Add(1)
	if r.wait != nil {
		select {
		case <-r.wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if r.err != nil {
		return nil, r.err
	}
	return &UserDashboardStats{
		TotalRequests:      id,
		ByPlatform:         []PlatformDashboardStats{{Platform: "test"}},
		YesterdaySiteRank:  &usagestats.PersonalSiteRank{Rank: 1},
		UsageDiscountRanks: []usagestats.PrivateUsageRank{{Rank: 2, Chart: &usagestats.PrivateRankChart{Bars: []int{3}, Points: []int{4}}}},
	}, nil
}

func TestUserDashboardStatsSharedReadAndClones(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := &dashboardReader{wait: make(chan struct{})}
		svc := service.NewUsageService(reader, nil, nil, nil)
		ctx, cancel := context.WithCancel(t.Context())
		canceled := make(chan error, 1)
		go func() { _, err := svc.GetUserDashboardStats(ctx, 1); canceled <- err }()
		synctest.Wait()
		const n = 32
		results := make(chan *UserDashboardStats, n)
		for range n {
			go func() {
				stats, err := svc.GetUserDashboardStats(t.Context(), 1)
				if err != nil {
					t.Error(err)
				}
				results <- stats
			}()
		}
		synctest.Wait()
		require.Equal(t, int64(1), reader.calls.Load())
		cancel()
		require.ErrorIs(t, <-canceled, context.Canceled)
		close(reader.wait)
		want, err := (&dashboardReader{}).GetUserDashboardStats(t.Context(), 1)
		require.NoError(t, err)
		for range n {
			got := <-results
			require.Equal(t, want, got)
			got.TotalRequests++
			got.ByPlatform[0].Platform = "changed"
			got.YesterdaySiteRank.Rank++
			got.UsageDiscountRanks[0].Rank++
			got.UsageDiscountRanks[0].Chart.Bars[0]++
			got.UsageDiscountRanks[0].Chart.Points[0]++
		}
		time.Sleep(5*time.Second - time.Nanosecond)
		hit, err := svc.GetUserDashboardStats(t.Context(), 1)
		require.NoError(t, err)
		require.Equal(t, want, hit)
		require.Equal(t, int64(1), reader.calls.Load())
		time.Sleep(time.Nanosecond)
		_, err = svc.GetUserDashboardStats(t.Context(), 1)
		require.NoError(t, err)
		require.Equal(t, int64(2), reader.calls.Load())
	})
}

func TestUserDashboardStatsBoundAndErrorRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := &dashboardReader{err: errors.New("read failed")}
		svc := service.NewUsageService(reader, nil, nil, nil)
		_, err := svc.GetUserDashboardStats(t.Context(), 1)
		require.ErrorIs(t, err, reader.err)
		reader.err = nil
		for id := int64(1); id <= 1025; id++ {
			got, err := svc.GetUserDashboardStats(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, id, got.TotalRequests)
		}
		for _, id := range []int64{2, 1025, 1} {
			_, err := svc.GetUserDashboardStats(t.Context(), id)
			require.NoError(t, err)
		}
		require.Equal(t, int64(1027), reader.calls.Load())
	})
}

func BenchmarkGetUserDashboardStats(b *testing.B) {
	b.Run("SQLite", func(b *testing.B) {
		repo := &usageLogRepository{sql: dashboardFixture(b)}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := repo.GetUserDashboardStats(b.Context(), 1); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("CacheHit", func(b *testing.B) {
		svc := service.NewUsageService(&dashboardReader{}, nil, nil, nil)
		_, err := svc.GetUserDashboardStats(b.Context(), 1)
		require.NoError(b, err)
		b.ReportAllocs()
		for b.Loop() {
			if _, err := svc.GetUserDashboardStats(b.Context(), 1); err != nil {
				b.Fatal(err)
			}
		}
	})
}
