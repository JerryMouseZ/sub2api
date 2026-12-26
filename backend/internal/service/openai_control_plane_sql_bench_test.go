//go:build unit

package service_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

type controlPlaneSettings struct {
	service.SettingRepository
	reads atomic.Int64
	load  func(context.Context, int64) (string, error)
}

func (r *controlPlaneSettings) GetValue(ctx context.Context, key string) (string, error) {
	if key != service.SettingKeyOpenAI409OmitEncryptedHistoryEnabled {
		return "", fmt.Errorf("unexpected switch %q", key)
	}
	return r.load(ctx, r.reads.Add(1))
}

func TestOpenAIControlPlaneSequentialSettings(t *testing.T) {
	repo := &controlPlaneSettings{load: func(_ context.Context, n int64) (string, error) {
		switch n {
		case 1, 2, 5:
			return " true ", nil
		case 3:
			return "false", nil
		default:
			return "true", errors.New("read failed")
		}
	}}
	s := service.NewSettingService(repo, nil)
	for i, want := range []bool{true, true, false, false, true} {
		require.Equal(t, want, s.IsOpenAI409OmitEncryptedHistoryEnabled(t.Context()))
		require.Equal(t, int64(i+1), repo.reads.Load())
	}
}

func TestOpenAIControlPlaneConcurrentSettings(t *testing.T) {
	for _, callers := range []int{32, 256} {
		t.Run(fmt.Sprint(callers), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				repo := &controlPlaneSettings{load: func(_ context.Context, n int64) (string, error) {
					if n == 1 {
						<-release
						return "false", nil
					}
					return "true", nil
				}}
				s := service.NewSettingService(repo, nil)
				read := s.IsOpenAI409OmitEncryptedHistoryEnabled
				results := make([]bool, callers)
				go func() { results[0] = read(t.Context()) }()
				synctest.Wait()
				for i := 1; i < callers; i++ {
					go func() { results[i] = read(t.Context()) }()
				}
				synctest.Wait()
				require.Equal(t, int64(1), repo.reads.Load())
				close(release)
				synctest.Wait()
				require.False(t, results[0])
				for _, enabled := range results[1:] {
					require.True(t, enabled, "late caller received the already-started read")
				}
				require.Equal(t, int64(2), repo.reads.Load())
			})
		})
	}
}

func TestOpenAIControlPlaneTimingAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		repo := &controlPlaneSettings{load: func(ctx context.Context, _ int64) (string, error) {
			if !servertiming.Active(ctx) {
				<-release
			}
			return "true", nil
		}}
		s := service.NewSettingService(repo, nil)
		read := s.IsOpenAI409OmitEncryptedHistoryEnabled
		var first, canceled bool
		go func() { first = read(t.Context()) }()
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		go func() { canceled = read(ctx) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		require.True(t, read(servertiming.WithCollector(t.Context(), servertiming.New(time.Now()))))
		close(release)
		synctest.Wait()
		require.True(t, first)
		require.False(t, canceled)
		require.Equal(t, int64(2), repo.reads.Load())
	})
}

// Exercise the public scheduler with a first-turn session and one account
// without confirmed upstream privacy. No network or shared cache is needed.
type controlPlaneSnapshot struct {
	service.GatewayCache
	service.LocalSchedulerDetailReader
	reads          int
	requirePrivacy bool
}

func (*controlPlaneSnapshot) GetSessionAccountID(context.Context, int64, string) (int64, error) {
	return 0, nil
}

func (*controlPlaneSnapshot) GetLocalSnapshot(context.Context, service.SchedulerBucket) ([]*service.Account, bool, error) {
	return []*service.Account{{ID: 1, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true, Concurrency: 1}}, true, nil
}

func (r *controlPlaneSnapshot) GetLocalGroup(_ context.Context, id int64) (*service.Group, error) {
	r.reads++
	return &service.Group{ID: id, RequirePrivacySet: r.requirePrivacy}, nil
}

func controlPlaneGateway(snapshot *controlPlaneSnapshot) *service.OpenAIGatewayService {
	cfg := &config.Config{}
	cfg.Runtime.Role = config.RuntimeRoleGateway
	cfg.Gateway.OpenAIScheduler.StrictSessionAffinityGroupIDs = []int64{42}
	scheduler := service.NewSchedulerSnapshotService(nil, nil, nil, nil, cfg)
	scheduler.SetLocalSnapshotReader(snapshot)
	return service.NewOpenAIGatewayService(nil, nil, nil, nil, nil, nil, nil, snapshot, cfg, scheduler,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
}

func controlPlaneSelection(ctx context.Context, gateway *service.OpenAIGatewayService, group *service.Group) error {
	id := int64(42)
	ctx = context.WithValue(service.WithOpenAIProfitControlSuppressed(ctx), ctxkey.Group, group)
	// When privacy is optional, the HTTP-only account reaches the transport filter.
	_, _, err := gateway.SelectAccountWithScheduler(ctx, &id, "", "session", "gpt-5", nil, service.OpenAIUpstreamTransportResponsesWebsocketV2, false)
	return err
}

func TestOpenAIControlPlaneGroupContext(t *testing.T) {
	snapshot := &controlPlaneSnapshot{requirePrivacy: true}
	gateway := controlPlaneGateway(snapshot)
	// Stale or unpopulated ctxkey.Group.RequirePrivacySet=false must NEVER
	// bypass an authoritative RequirePrivacySet=true from GetGroupByIDLite.
	group := &service.Group{ID: 42, Platform: service.PlatformOpenAI, Status: service.StatusActive, Hydrated: true, RequirePrivacySet: false}
	require.ErrorContains(t, controlPlaneSelection(t.Context(), gateway, group), "privacy_not_set")
	require.Equal(t, 1, snapshot.reads)
	// Authoritative false allows selection to proceed past privacy check.
	snapshot.requirePrivacy = false
	require.ErrorContains(t, controlPlaneSelection(t.Context(), gateway, group), "transport_incompatible")
	require.Equal(t, 2, snapshot.reads)
}

func controlPlaneGroupRepo(t testing.TB) (service.GroupRepository, *dbent.Client, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	return repository.NewGroupRepository(client, db), client, mock
}

func TestOpenAIControlPlaneGroupRepoClones(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo, _, mock := controlPlaneGroupRepo(t)
		for _, limit := range []float64{1, 2, 3} {
			mock.ExpectQuery(`FROM "groups"`).WillDelayFor(time.Millisecond).WillReturnRows(
				sqlmock.NewRows([]string{"id", "daily_limit_usd", "model_routing"}).
					AddRow(42, limit, []byte(`{"model":[7]}`)))
		}
		// Virtual time stays frozen until all late callers have joined.
		var groups [3]*service.Group
		var errs [3]error
		var wg sync.WaitGroup
		for i := range groups {
			wg.Go(func() { groups[i], errs[i] = repo.GetByIDLite(t.Context(), 42) })
			synctest.Wait()
		}
		wg.Wait()
		for _, err := range errs {
			require.NoError(t, err)
		}
		require.Equal(t, 1.0, *groups[0].DailyLimitUSD)
		require.Equal(t, 2.0, *groups[1].DailyLimitUSD)
		groups[1].AccountCount++
		*groups[1].DailyLimitUSD = 5
		groups[1].ModelRouting["model"][0] = 8
		require.Zero(t, groups[2].AccountCount)
		require.Equal(t, 2.0, *groups[2].DailyLimitUSD)
		require.Equal(t, []int64{7}, groups[2].ModelRouting["model"])
		next, err := repo.GetByIDLite(t.Context(), 42)
		require.NoError(t, err)
		require.Equal(t, 3.0, *next.DailyLimitUSD)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestOpenAIControlPlaneGroupRepoBypass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo, _, mock := controlPlaneGroupRepo(t)
		mock.ExpectQuery(`FROM "groups"`).WillDelayFor(time.Second).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(42))
		var firstErr error
		var wg sync.WaitGroup
		wg.Go(func() { _, firstErr = repo.GetByIDLite(t.Context(), 42) })
		synctest.Wait()
		start := time.Now()
		for _, ctx := range []context.Context{
			service.WithObserverScope(t.Context(), nil),
			dbent.NewTxContext(t.Context(), &dbent.Tx{}),
			servertiming.WithCollector(t.Context(), servertiming.New(start)),
		} {
			mock.ExpectQuery(`FROM "groups"`).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(42))
			_, err := repo.GetByIDLite(ctx, 42)
			require.NoError(t, err)
			require.Zero(t, time.Since(start), "scoped reader waited for a shared query")
		}
		wg.Wait()
		require.NoError(t, firstErr)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

type keyedControlPlaneSettings struct {
	service.SettingRepository
	wantKey string
	reads   atomic.Int64
	load    func(context.Context, int64) (string, error)
}

func (r *keyedControlPlaneSettings) GetValue(ctx context.Context, key string) (string, error) {
	if key != r.wantKey {
		return "", fmt.Errorf("unexpected switch %q (want %q)", key, r.wantKey)
	}
	return r.load(ctx, r.reads.Add(1))
}

func TestOpenAIControlPlaneFastPolicySettings(t *testing.T) {
	const (
		policyA = `{"rules":[{"service_tier":"priority","action":"pass","scope":"all","user_ids":[1],"model_whitelist":["gpt-5"]}]}`
		policyB = `{"rules":[{"service_tier":"priority","action":"block","scope":"all","user_ids":[2],"model_whitelist":["gpt-5.4"]}]}`
	)

	t.Run("sequential_flip_not_found_and_db_error", func(t *testing.T) {
		dbErr := errors.New("db unavailable")
		repo := &keyedControlPlaneSettings{
			wantKey: service.SettingKeyOpenAIFastPolicySettings,
			load: func(_ context.Context, n int64) (string, error) {
				switch n {
				case 1:
					return policyA, nil
				case 2:
					return policyB, nil
				case 3:
					return "", service.ErrSettingNotFound
				default:
					return "", dbErr
				}
			},
		}
		s := service.NewSettingService(repo, nil)

		got1, err := s.GetOpenAIFastPolicySettings(t.Context())
		require.NoError(t, err)
		require.Len(t, got1.Rules, 1)
		require.Equal(t, service.BetaPolicyActionPass, got1.Rules[0].Action)
		require.Equal(t, int64(1), repo.reads.Load())

		got2, err := s.GetOpenAIFastPolicySettings(t.Context())
		require.NoError(t, err)
		require.Len(t, got2.Rules, 1)
		require.Equal(t, service.BetaPolicyActionBlock, got2.Rules[0].Action)
		require.Equal(t, int64(2), repo.reads.Load())

		got3, err := s.GetOpenAIFastPolicySettings(t.Context())
		require.NoError(t, err)
		require.Equal(t, service.DefaultOpenAIFastPolicySettings(), got3)
		require.Equal(t, int64(3), repo.reads.Load())

		got4, err := s.GetOpenAIFastPolicySettings(t.Context())
		require.Nil(t, got4)
		require.ErrorIs(t, err, dbErr)
		require.Equal(t, int64(4), repo.reads.Load())
	})

	t.Run("concurrent_64_coalesce_non_aliasing_and_servertiming_bypass", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			repo := &keyedControlPlaneSettings{
				wantKey: service.SettingKeyOpenAIFastPolicySettings,
				load: func(ctx context.Context, n int64) (string, error) {
					if servertiming.Active(ctx) {
						return policyA, nil
					}
					if n == 1 {
						<-release
						return policyA, nil
					}
					return policyB, nil
				},
			}
			s := service.NewSettingService(repo, nil)

			var first *service.OpenAIFastPolicySettings
			var firstErr error
			go func() { first, firstErr = s.GetOpenAIFastPolicySettings(t.Context()) }()
			synctest.Wait()

			const waiters = 64
			results := make([]*service.OpenAIFastPolicySettings, waiters)
			errs := make([]error, waiters)
			for i := range waiters {
				go func() {
					results[i], errs[i] = s.GetOpenAIFastPolicySettings(t.Context())
				}()
			}
			synctest.Wait()
			require.Equal(t, int64(1), repo.reads.Load())

			// servertiming.Active(ctx) bypasses the in-flight cohort immediately.
			bypass, err := s.GetOpenAIFastPolicySettings(servertiming.WithCollector(t.Context(), servertiming.New(time.Now())))
			require.NoError(t, err)
			require.Len(t, bypass.Rules, 1)
			require.Equal(t, service.BetaPolicyActionPass, bypass.Rules[0].Action)
			require.Equal(t, int64(2), repo.reads.Load())

			close(release)
			synctest.Wait()

			require.NoError(t, firstErr)
			require.Len(t, first.Rules, 1)
			require.Equal(t, service.BetaPolicyActionPass, first.Rules[0].Action)
			// 1 initial read + 1 servertiming bypass + 1 coalesced batch for all 64 waiters.
			require.Equal(t, int64(3), repo.reads.Load())

			for i := range waiters {
				require.NoError(t, errs[i])
				require.Len(t, results[i].Rules, 1)
				require.Equal(t, service.BetaPolicyActionBlock, results[i].Rules[0].Action)
			}

			// Mutating one waiter's result must not alias any other waiter's slices or structs.
			results[0].Rules[0].Action = "mutated"
			results[0].Rules[0].UserIDs[0] = 999
			results[0].Rules[0].ModelWhitelist[0] = "mutated-model"
			results[0].Rules = append(results[0].Rules, service.OpenAIFastPolicyRule{Action: "extra"})
			require.Len(t, results[1].Rules, 1)
			require.Equal(t, service.BetaPolicyActionBlock, results[1].Rules[0].Action)
			require.Equal(t, []int64{2}, results[1].Rules[0].UserIDs)
			require.Equal(t, []string{"gpt-5.4"}, results[1].Rules[0].ModelWhitelist)
		})
	})
}

func TestOpenAIControlPlaneAPIKeyMultiGroupSettings(t *testing.T) {
	t.Run("sequential_flip_not_found_and_db_error", func(t *testing.T) {
		repo := &keyedControlPlaneSettings{
			wantKey: service.SettingKeyAPIKeyMultiGroupEnabled,
			load: func(_ context.Context, n int64) (string, error) {
				switch n {
				case 1:
					return "true", nil
				case 2:
					return "false", nil
				case 3:
					return "", service.ErrSettingNotFound
				default:
					return "", errors.New("db unavailable")
				}
			},
		}
		s := service.NewSettingService(repo, nil)

		got1, err := s.APIKeyMultiGroupEnabled(t.Context())
		require.NoError(t, err)
		require.True(t, got1)
		require.Equal(t, int64(1), repo.reads.Load())

		got2, err := s.APIKeyMultiGroupEnabled(t.Context())
		require.NoError(t, err)
		require.False(t, got2)
		require.Equal(t, int64(2), repo.reads.Load())

		got3, err := s.APIKeyMultiGroupEnabled(t.Context())
		require.NoError(t, err)
		require.True(t, got3)
		require.Equal(t, int64(3), repo.reads.Load())

		got4, err := s.APIKeyMultiGroupEnabled(t.Context())
		require.False(t, got4)
		require.ErrorIs(t, err, service.ErrAPIKeyGroupPolicyUnavailable)
		require.Equal(t, int64(4), repo.reads.Load())
	})

	t.Run("concurrent_64_coalesce_and_servertiming_bypass", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			repo := &keyedControlPlaneSettings{
				wantKey: service.SettingKeyAPIKeyMultiGroupEnabled,
				load: func(ctx context.Context, n int64) (string, error) {
					if servertiming.Active(ctx) {
						return "false", nil
					}
					if n == 1 {
						<-release
						return "false", nil
					}
					return "true", nil
				},
			}
			s := service.NewSettingService(repo, nil)

			var first bool
			var firstErr error
			go func() { first, firstErr = s.APIKeyMultiGroupEnabled(t.Context()) }()
			synctest.Wait()

			const waiters = 64
			results := make([]bool, waiters)
			errs := make([]error, waiters)
			for i := range waiters {
				go func() {
					results[i], errs[i] = s.APIKeyMultiGroupEnabled(t.Context())
				}()
			}
			synctest.Wait()
			require.Equal(t, int64(1), repo.reads.Load())

			bypass, err := s.APIKeyMultiGroupEnabled(servertiming.WithCollector(t.Context(), servertiming.New(time.Now())))
			require.NoError(t, err)
			require.False(t, bypass)
			require.Equal(t, int64(2), repo.reads.Load())

			close(release)
			synctest.Wait()

			require.NoError(t, firstErr)
			require.False(t, first)
			require.Equal(t, int64(3), repo.reads.Load())
			for i := range waiters {
				require.NoError(t, errs[i])
				require.True(t, results[i])
			}
		})
	})
}

func BenchmarkOpenAIControlPlaneSettings(b *testing.B) {
	for _, callers := range []int{1, 32, 256} {
		b.Run(fmt.Sprint(callers), func(b *testing.B) {
			repo := &controlPlaneSettings{load: func(context.Context, int64) (string, error) {
				runtime.Gosched() // Yield like a blocking query, without socket or timer costs.
				return "true", nil
			}}
			s := service.NewSettingService(repo, nil)
			b.ReportAllocs()
			b.ResetTimer()
			var wg sync.WaitGroup
			for i := range callers {
				wg.Go(func() {
					for n := i; n < b.N; n += callers {
						if !s.IsOpenAI409OmitEncryptedHistoryEnabled(b.Context()) {
							b.Error("unexpected disabled switch")
							return
						}
					}
				})
			}
			wg.Wait()
			b.ReportMetric(float64(repo.reads.Load())/float64(b.N), "reads/op")
		})
	}
}

func BenchmarkOpenAIControlPlaneGroupContext(b *testing.B) {
	snapshot := &controlPlaneSnapshot{}
	gateway := controlPlaneGateway(snapshot)
	group := &service.Group{ID: 42, Platform: service.PlatformOpenAI, Status: service.StatusActive, Hydrated: true, RequirePrivacySet: true}
	b.ReportAllocs()
	for b.Loop() {
		if controlPlaneSelection(b.Context(), gateway, group) == nil {
			b.Fatal("unexpected selection")
		}
	}
	b.ReportMetric(float64(snapshot.reads)/float64(b.N), "reads/op")
}

func BenchmarkOpenAIControlPlaneGroupRepoClones(b *testing.B) {
	repo, client, _ := controlPlaneGroupRepo(b)
	limit := 1.0
	row := &dbent.Group{ID: 42, DailyLimitUsd: &limit, ModelRouting: map[string][]int64{"model": {7}}}
	client.Group.Intercept(dbent.InterceptFunc(func(dbent.Querier) dbent.Querier {
		return dbent.QuerierFunc(func(context.Context, dbent.Query) (dbent.Value, error) {
			return []*dbent.Group{row}, nil
		})
	}))
	b.ReportAllocs()
	for b.Loop() {
		g, err := repo.GetByIDLite(b.Context(), 42)
		if err != nil || g.DailyLimitUSD == row.DailyLimitUsd {
			b.Fatal("expected an independent group", err)
		}
	}
}
