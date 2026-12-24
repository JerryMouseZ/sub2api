//go:build integration

package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

type blockingIngressRepo struct {
	service.UserGroupRateRepository
	service.SettingRepository
	reads    atomic.Int32
	release  chan struct{}
	ordinary bool
}

func (r *blockingIngressRepo) read(ctx context.Context) error {
	r.reads.Add(1)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.release:
		return nil
	}
}

func (r *blockingIngressRepo) GetValue(ctx context.Context, _ string) (string, error) {
	return "true", r.read(ctx)
}

func (*blockingIngressRepo) Set(context.Context, string, string) error { return nil }

func (r *blockingIngressRepo) GetAgentSellingMultipliers(context.Context, int64) (map[int64]float64, error) {
	panic("unexpected selling multiplier lookup")
}

func (r *blockingIngressRepo) GetAgentBillingTerms(ctx context.Context, _, groupID int64) (*service.AgentBillingSnapshot, error) {
	if err := r.read(ctx); err != nil {
		return nil, err
	}
	if r.ordinary {
		return nil, nil
	}
	return &service.AgentBillingSnapshot{GroupID: groupID, SellMultiplier: 1.25}, nil
}

func TestAgentBillingAndTeamsCallerCancellation(t *testing.T) {
	for _, name := range []string{"CaptureAgentBillingTerms", "OrdinaryBillingTerms", "IsTeamsEnabled"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				repo := &blockingIngressRepo{release: make(chan struct{}), ordinary: name == "OrdinaryBillingTerms"}
				keys := service.NewAPIKeyService(nil, nil, nil, nil, repo, nil, nil)
				lookup := func(ctx context.Context) (bool, error) {
					terms, err := keys.CaptureAgentBillingTerms(ctx, 7, 11)
					if repo.ordinary {
						return terms == nil, err
					}
					return terms != nil && terms.GroupID == 11 && terms.SellMultiplier == 1.25, err
				}
				if name == "IsTeamsEnabled" {
					lookup = service.NewSettingService(repo, nil).IsTeamsEnabled
				}

				ctx := context.Background()
				first, cancel := context.WithCancel(ctx)
				defer cancel()
				var firstErr, secondErr error
				var success bool
				go func() { _, firstErr = lookup(first) }()
				synctest.Wait()
				require.EqualValues(t, 1, repo.reads.Load())
				go func() { success, secondErr = lookup(ctx) }()
				synctest.Wait()
				cancel()
				synctest.Wait()
				// The first caller must return while the second is still blocked.
				require.ErrorIs(t, firstErr, context.Canceled)
				if name == "IsTeamsEnabled" {
					require.ErrorIs(t, firstErr, service.ErrServiceUnavailable)
				}
				close(repo.release)
				synctest.Wait()
				require.NoError(t, secondErr)
				require.True(t, success)

				_, err := lookup(first)
				require.ErrorIs(t, err, context.Canceled)
				ok, err := lookup(ctx)
				require.NoError(t, err)
				require.True(t, ok)
				if name == "IsTeamsEnabled" {
					require.EqualValues(t, 3, repo.reads.Load(), "each live caller reads the setting")
				} else {
					require.EqualValues(t, 2, repo.reads.Load(), "overlapping billing reads share one flight and later completed reads are fresh")
				}
			})
		})
	}
}

type ingressHostRepo struct {
	service.SubsiteRepository
	reader *blockingIngressRepo
}

func (r *ingressHostRepo) Resolve(ctx context.Context, _ string) (*service.Subsite, bool, error) {
	return nil, false, r.reader.read(ctx)
}

func TestIngressCacheFreshness(t *testing.T) {
	for _, name := range []string{"AgentBilling", "Subsite"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				repo := &blockingIngressRepo{release: make(chan struct{})}
				settings := service.NewSettingService(repo, nil)
				sites := service.NewSubsiteService(&ingressHostRepo{reader: repo}, settings)
				var lookup func() error
				switch name {
				case "AgentBilling":
					repo.ordinary = true
					keys := service.NewAPIKeyService(nil, nil, nil, nil, repo, nil, nil)
					keys.SetCollaboration(nil, sites)
					lookup = func() error { _, err := keys.CaptureAgentBillingTerms(ctx, 7, 11); return err }
				case "Subsite":
					lookup = func() error { _, _, err := sites.Resolve(ctx, "main.example.test"); return err }
				}
				var err error
				go func() { err = lookup() }()
				synctest.Wait()
				time.Sleep(1500 * time.Millisecond)
				close(repo.release)
				synctest.Wait()
				require.NoError(t, err)
				require.EqualValues(t, 1, repo.reads.Load(), "the flight still returns its slow result")
				require.NoError(t, lookup())
				require.EqualValues(t, 2, repo.reads.Load(), "a slow read cannot start a new TTL on completion")
				require.NoError(t, lookup())
				if name == "AgentBilling" {
					require.EqualValues(t, 3, repo.reads.Load(), "ordinary billing is rechecked after each completed flight")
				} else {
					require.EqualValues(t, 2, repo.reads.Load(), "the fast replacement is cached")
				}
				time.Sleep(time.Second)
				reads := repo.reads.Load()
				repo.release = make(chan struct{})
				go func() { err = lookup() }()
				synctest.Wait()
				require.EqualValues(t, reads+1, repo.reads.Load())
				require.NoError(t, settings.Set(ctx, service.SettingKeyAgentResellerEnabled, "true"))
				first := repo.release
				repo.release = make(chan struct{})
				close(first)
				synctest.Wait()
				require.EqualValues(t, reads+2, repo.reads.Load(), "the old waiter must retry after invalidation")
				time.Sleep(1100 * time.Millisecond)
				close(repo.release)
				synctest.Wait()
				require.NoError(t, err, "the slow retry still serves its caller")
				require.NoError(t, lookup())
				require.EqualValues(t, reads+3, repo.reads.Load(), "the slow retry must not be cached")
			})
		})
	}
}

type ingressTurnRepo struct {
	service.TeamRuntimeRepository
	service.SettingRepository
	enabled bool
	member  bool
	turns   []int
}

func (r *ingressTurnRepo) GetValue(context.Context, string) (string, error) {
	return fmt.Sprint(r.enabled), nil
}

func (r *ingressTurnRepo) BeginPersonalTransferLease(_ context.Context, _ int64, _ string, origin service.PersonalLeaseOrigin) (bool, error) {
	r.turns = append(r.turns, origin.Turn)
	return r.member, nil
}

func (r *ingressTurnRepo) EndPersonalTransferLease(context.Context, string) error { return nil }

func TestIngressTeamRechecksUnleasedHandshake(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint("enabled=", enabled), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				repo := &ingressTurnRepo{enabled: enabled}
				settings := service.NewSettingService(repo, nil)
				keys := &service.APIKeyService{}
				keys.SetCollaboration(service.NewTeamService(repo, nil, nil, settings), nil)
				ctx, done, err := keys.BeginTeamRequest(t.Context(), &service.APIKey{UserID: 7})
				defer done()
				require.NoError(t, err)
				require.Nil(t, service.TeamRequestFromContext(ctx))
				turns := service.NewPersonalBillingTurns(ctx)
				require.NotNil(t, turns)
				defer turns.Close()
				require.NoError(t, turns.Begin(ctx, 1))
				_, finish := turns.Take(ctx, 1)
				finish()
				repo.enabled, repo.member = true, true
				require.NoError(t, turns.Begin(ctx, 2))
				charge, release := turns.Take(ctx, 2)
				defer release()
				require.True(t, service.TeamRequestFromContext(charge).Personal())
				if enabled {
					require.Equal(t, []int{1, 2}, repo.turns)
				} else {
					require.Equal(t, []int{2}, repo.turns)
				}
			})
		})
	}
}

// Server timing counts statements but only records durations for transaction
// boundaries. Reject explicit transactions only during measured calls.
type ingressBudgetConnector struct{ driver.Connector }
type ingressBudgetConn struct{ *serverTimingConn }

func (c ingressBudgetConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	timed, ok := conn.(*serverTimingConn)
	if !ok {
		_ = conn.Close()
		return nil, errors.New("expected server timing connection")
	}
	return ingressBudgetConn{timed}, nil
}

func (c ingressBudgetConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if servertiming.Active(ctx) {
		return nil, errors.New("unexpected explicit transaction on ingress")
	}
	return c.serverTimingConn.BeginTx(ctx, opts)
}

func checkIngressSQL(t *testing.T, count int, run func(context.Context)) {
	t.Helper()
	timer := servertiming.New(time.Now())
	run(servertiming.WithCollector(t.Context(), timer))
	require.Contains(t, timer.HeaderValue(time.Now(), ""), fmt.Sprintf(`desc="queries=%d"`, count))
}

func TestIngressTransactionGuard(t *testing.T) {
	base := timingFakeConnector{conn: newTimingFakeConn()}
	db := sql.OpenDB(ingressBudgetConnector{newServerTimingConnector(base)})
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	checkIngressSQL(t, 0, func(ctx context.Context) {
		_, err := db.BeginTx(ctx, nil)
		require.ErrorContains(t, err, "unexpected explicit transaction")
	})
}

func TestIngressMiddlewareSQLBudget(t *testing.T) {
	ctx := t.Context()
	fixture, client := newBillingAuditDatabase(t)
	dsn, err := url.Parse(integrationPostgresDSN)
	require.NoError(t, err)
	var name string
	require.NoError(t, fixture.QueryRowContext(ctx, "SELECT current_database()").Scan(&name))
	dsn.Path = "/" + name
	connector, err := pq.NewConnector(dsn.String())
	require.NoError(t, err)
	db := sql.OpenDB(ingressBudgetConnector{newServerTimingConnector(connector)})
	measured := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() { require.NoError(t, measured.Close()) })

	settings := service.NewSettingService(NewSettingRepository(measured), &config.Config{})
	sites := service.NewSubsiteService(NewSubsiteRepository(db), settings)
	teams := &teamRepository{db: db}
	cfg := &config.Config{APIKeyAuth: config.APIKeyAuthCacheConfig{L2TTLSeconds: 60}}
	keys := service.NewAPIKeyService(NewAPIKeyRepository(measured, db), nil, nil, nil,
		NewUserGroupRateRepository(db), NewAPIKeyCache(testRedis(t)), cfg)
	keys.SetGroupPolicy(settings)
	keys.SetCollaboration(service.NewTeamService(teams, nil, nil, settings), sites)
	user := mustCreateUser(t, client, &service.User{})
	group := mustCreateGroup(t, client, &service.Group{Name: "ingress", RateMultiplier: 1.25})
	key := mustCreateApiKey(t, client, &service.APIKey{UserID: user.ID, GroupID: &group.ID})

	t.Run("APIKey primary and live policy", func(t *testing.T) {
		require.NoError(t, NewSettingRepository(client).Set(ctx, service.SettingKeyAPIKeyMultiGroupEnabled, "false"))
		_, err := keys.GetByKey(ctx, key.Key)
		require.NoError(t, err)
		checkIngressSQL(t, 0, func(ctx context.Context) {
			got, err := keys.GetByKey(ctx, key.Key)
			require.NoError(t, err)
			require.Equal(t, []int64{group.ID}, got.ConfiguredGroupIDs())
		})
		other := group.ID + 1
		for _, tc := range []struct {
			ids     []int64
			group   *service.Group
			queries int
		}{
			{nil, group, 0},
			{[]int64{group.ID}, group, 0},
			{[]int64{group.ID, other}, group, 1},
			{nil, &service.Group{ID: group.ID, FallbackGroupID: &other}, 1},
			{nil, &service.Group{ID: group.ID, FallbackGroupIDOnInvalidRequest: &other}, 1},
		} {
			k := &service.APIKey{GroupID: &group.ID, GroupIDs: tc.ids, Group: tc.group}
			checkIngressSQL(t, tc.queries, func(ctx context.Context) {
				got, err := keys.SelectRequestGroup(ctx, k, nil, "", nil, nil, false)
				require.NoError(t, err)
				require.Equal(t, []int64{group.ID}, got.ConfiguredGroupIDs())
				require.Nil(t, got.Group.FallbackGroupID)
				require.Nil(t, got.Group.FallbackGroupIDOnInvalidRequest)
				if tc.queries == 0 {
					require.Same(t, k, got)
				}
			})
		}
		for _, k := range []*service.APIKey{{}, {GroupID: &group.ID}, {GroupID: &group.ID, Group: &service.Group{ID: other}}} {
			checkIngressSQL(t, 1, func(ctx context.Context) {
				_, err := keys.SelectRequestGroup(ctx, k, nil, "", nil, nil, false)
				require.ErrorIs(t, err, service.ErrAPIKeyPrimaryGroupRequired)
			})
		}
	})

	t.Run("AgentBilling and Subsite terms", func(t *testing.T) {
		agent := mustCreateUser(t, client, &service.User{})
		customer := mustCreateUser(t, client, &service.User{})
		tenant := mustCreateUser(t, client, &service.User{})
		exec := func(query string, args ...any) {
			t.Helper()
			_, err := fixture.ExecContext(ctx, query, args...)
			require.NoError(t, err)
		}
		affiliates := service.NewAffiliateService(NewAffiliateRepository(client, fixture), settings, keys, nil)
		require.NoError(t, settings.Set(ctx, service.SettingKeyAgentResellerEnabled, "true"))
		require.NoError(t, affiliates.AdminSetAgentEnabled(ctx, agent.ID, true))
		require.NoError(t, affiliates.AdminUpdateUserAffCode(ctx, agent.ID, "AGENT"))
		require.NoError(t, affiliates.AdminSetAgentPurchaseMultiplier(ctx, agent.ID, group.ID, .6))
		require.NoError(t, affiliates.SetMyAgentSellMultiplier(ctx, agent.ID, group.ID, .9))
		require.NoError(t, affiliates.BindInviterByCode(ctx, tenant.ID, "AGENT"))
		exec("INSERT INTO user_group_rate_multipliers(user_id,group_id,rate_multiplier) VALUES($1,$2,0.8)", customer.ID, group.ID)
		var siteID int64
		require.NoError(t, fixture.QueryRowContext(ctx, "INSERT INTO subsites(owner_user_id,site_name,status) VALUES($1,'site','active') RETURNING id", user.ID).Scan(&siteID))
		exec("UPDATE users SET subsite_id=$1 WHERE id=$2", siteID, tenant.ID)
		exec("INSERT INTO subsite_groups(subsite_id,group_id,purchase_multiplier,sell_multiplier) VALUES($1,$2,0.7,1.1)", siteID, group.ID)

		// An active inviter must never be used as a fallback for a forbidden site.
		for range 2 {
			checkIngressSQL(t, 1, func(ctx context.Context) {
				_, err := keys.CaptureAgentBillingTerms(ctx, tenant.ID, group.ID)
				require.ErrorIs(t, err, service.ErrSubsiteForbidden)
			})
		}
		require.NoError(t, sites.SaveCollaborationSettings(ctx, service.CollaborationSettings{SubsitesEnabled: true}))
		checkCustomer := func(sale float64) {
			t.Helper()
			checkIngressSQL(t, 1, func(ctx context.Context) {
				got, err := keys.CaptureAgentBillingTerms(ctx, customer.ID, group.ID)
				require.NoError(t, err)
				if sale == 0 {
					require.Nil(t, got)
					return
				}
				require.Equal(t, &service.AgentBillingSnapshot{AgentUserID: agent.ID, GroupID: group.ID, PurchaseMultiplier: .6, SellMultiplier: sale, CustomerRateMultiplier: .8}, got)
			})
		}
		checkCustomer(0)
		require.NoError(t, affiliates.BindInviterByCode(ctx, customer.ID, "AGENT"))
		checkCustomer(.9)
		require.NoError(t, affiliates.AdminSetAgentGroupEnabled(ctx, agent.ID, group.ID, false))
		checkCustomer(0)
		require.NoError(t, affiliates.AdminSetAgentGroupEnabled(ctx, agent.ID, group.ID, true))
		checkCustomer(.9)

		// Server startup installs this callback after collaboration is wired.
		var updates int
		settings.SetOnUpdateCallback(func() { updates++ })
		defer settings.SetOnUpdateCallback(nil)
		require.NoError(t, settings.Set(ctx, service.SettingKeyAgentResellerEnabled, "false"))
		checkCustomer(0)
		require.NoError(t, settings.UpdateSettings(ctx, &service.SystemSettings{AgentResellerEnabled: true}))
		require.Equal(t, 2, updates)
		checkCustomer(.9)

		// A second service instance has its own cache and therefore does not
		// receive local invalidation. A prior ordinary-rate result must not
		// mask an agent relationship or active sell multiplier written there.
		remoteKeys := service.NewAPIKeyService(nil, nil, nil, nil, NewUserGroupRateRepository(db), nil, nil)
		remoteAffiliates := service.NewAffiliateService(NewAffiliateRepository(client, fixture), settings, remoteKeys, nil)
		remoteAgent := mustCreateUser(t, client, &service.User{})
		lowCustomer := mustCreateUser(t, client, &service.User{})
		highCustomer := mustCreateUser(t, client, &service.User{})
		highGroup := mustCreateGroup(t, client, &service.Group{Name: fmt.Sprintf("agent-high-%d", time.Now().UnixNano()), RateMultiplier: 1.25})
		require.NoError(t, remoteAffiliates.AdminUpdateUserAffCode(ctx, remoteAgent.ID, "REMOTE"))
		scenarios := []struct {
			customer int64
			groupID  int64
			purchase float64
			sell     float64
			rate     float64
		}{
			{lowCustomer.ID, group.ID, .5, .8, group.RateMultiplier},
			{highCustomer.ID, highGroup.ID, .6, 1.2, highGroup.RateMultiplier},
		}
		for _, scenario := range scenarios {
			checkIngressSQL(t, 1, func(ctx context.Context) {
				terms, err := keys.CaptureAgentBillingTerms(ctx, scenario.customer, scenario.groupID)
				require.NoError(t, err)
				require.Nil(t, terms)
			})
		}
		require.NoError(t, remoteAffiliates.AdminSetAgentEnabled(ctx, remoteAgent.ID, true))
		require.NoError(t, remoteAffiliates.AdminSetAgentPurchaseMultiplier(ctx, remoteAgent.ID, group.ID, .5))
		require.NoError(t, remoteAffiliates.SetMyAgentSellMultiplier(ctx, remoteAgent.ID, group.ID, .8))
		require.NoError(t, remoteAffiliates.AdminSetAgentPurchaseMultiplier(ctx, remoteAgent.ID, highGroup.ID, .6))
		require.NoError(t, remoteAffiliates.SetMyAgentSellMultiplier(ctx, remoteAgent.ID, highGroup.ID, 1.2))
		for _, scenario := range scenarios {
			require.NoError(t, remoteAffiliates.BindInviterByCode(ctx, scenario.customer, "REMOTE"))
			checkIngressSQL(t, 1, func(ctx context.Context) {
				terms, err := keys.CaptureAgentBillingTerms(ctx, scenario.customer, scenario.groupID)
				require.NoError(t, err)
				require.Equal(t, &service.AgentBillingSnapshot{
					AgentUserID: remoteAgent.ID, GroupID: scenario.groupID,
					PurchaseMultiplier: scenario.purchase, SellMultiplier: scenario.sell,
					CustomerRateMultiplier: scenario.rate,
				}, terms)
			})
		}

		// The same APIKeyService first observes an inactive agent, then an
		// administrator reactivates that user inside the original cache window.
		// The request must capture the active sale multiplier immediately.
		inactiveAgent := mustCreateUser(t, client, &service.User{})
		inactiveCustomer := mustCreateUser(t, client, &service.User{})
		localAffiliates := service.NewAffiliateService(NewAffiliateRepository(client, fixture), settings, keys, nil)
		require.NoError(t, localAffiliates.AdminSetAgentEnabled(ctx, inactiveAgent.ID, true))
		require.NoError(t, localAffiliates.AdminUpdateUserAffCode(ctx, inactiveAgent.ID, "LOCALAGENT"))
		require.NoError(t, localAffiliates.AdminSetAgentPurchaseMultiplier(ctx, inactiveAgent.ID, group.ID, .4))
		require.NoError(t, localAffiliates.SetMyAgentSellMultiplier(ctx, inactiveAgent.ID, group.ID, 1.3))
		require.NoError(t, localAffiliates.BindInviterByCode(ctx, inactiveCustomer.ID, "LOCALAGENT"))
		admin := service.NewAdminService(&config.Config{}, NewUserRepository(client, db), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, client, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		_, err = admin.UpdateUser(ctx, inactiveAgent.ID, &service.UpdateUserInput{Status: service.StatusDisabled})
		require.NoError(t, err)
		checkIngressSQL(t, 1, func(ctx context.Context) {
			terms, err := keys.CaptureAgentBillingTerms(ctx, inactiveCustomer.ID, group.ID)
			require.NoError(t, err)
			require.Nil(t, terms)
		})
		_, err = admin.UpdateUser(ctx, inactiveAgent.ID, &service.UpdateUserInput{Status: service.StatusActive})
		require.NoError(t, err)
		checkIngressSQL(t, 1, func(ctx context.Context) {
			terms, err := keys.CaptureAgentBillingTerms(ctx, inactiveCustomer.ID, group.ID)
			require.NoError(t, err)
			require.Equal(t, &service.AgentBillingSnapshot{
				AgentUserID: inactiveAgent.ID, GroupID: group.ID, PurchaseMultiplier: .4,
				SellMultiplier: 1.3, CustomerRateMultiplier: group.RateMultiplier,
			}, terms)
		})

		for _, tc := range []struct {
			id   int64
			want *service.AgentBillingSnapshot
		}{
			{user.ID, nil},
			{customer.ID, &service.AgentBillingSnapshot{AgentUserID: agent.ID, GroupID: group.ID, PurchaseMultiplier: .6, SellMultiplier: .9, CustomerRateMultiplier: .8}},
			{tenant.ID, &service.AgentBillingSnapshot{AgentUserID: user.ID, GroupID: group.ID, SubsiteID: &siteID, PurchaseMultiplier: .7, SellMultiplier: 1.1, CustomerRateMultiplier: 1.25}},
		} {
			for range 2 {
				checkIngressSQL(t, 1, func(ctx context.Context) {
					got, err := keys.CaptureAgentBillingTerms(ctx, tc.id, group.ID)
					require.NoError(t, err)
					require.Equal(t, tc.want, got)
					if got != nil {
						got.SellMultiplier = 99
						if got.SubsiteID != nil {
							*got.SubsiteID = -1
						}
					}
				})
			}
		}
		checkIngressSQL(t, 1, func(ctx context.Context) {
			_, err := keys.CaptureAgentBillingTerms(ctx, tenant.ID, -1)
			require.ErrorIs(t, err, service.ErrSubsiteForbidden)
		})
		deleted := mustCreateUser(t, client, &service.User{})
		exec("UPDATE users SET deleted_at=now() WHERE id=$1", deleted.ID)
		for _, id := range []int64{-1, deleted.ID} {
			checkIngressSQL(t, 1, func(ctx context.Context) {
				_, err := keys.CaptureAgentBillingTerms(ctx, id, group.ID)
				require.ErrorIs(t, err, service.ErrUserNotFound)
				require.ErrorIs(t, err, sql.ErrNoRows)
			})
		}

		tenantKey := mustCreateApiKey(t, client, &service.APIKey{UserID: tenant.ID, GroupID: &group.ID})
		_, err := keys.GetByKey(ctx, tenantKey.Key)
		require.NoError(t, err)
		exec("UPDATE subsite_groups SET enabled=false WHERE subsite_id=$1", siteID)
		_, err = keys.GetByKeyUncached(ctx, tenantKey.Key)
		require.ErrorIs(t, err, service.ErrSubsiteForbidden)
		checkIngressSQL(t, 1, func(ctx context.Context) {
			_, err := keys.CaptureAgentBillingTerms(ctx, tenant.ID, group.ID)
			require.ErrorIs(t, err, service.ErrSubsiteForbidden)
		})

		// Simulate another replica changing an active rate and disabling the agent.
		exec("UPDATE agent_group_rates SET sell_multiplier=1.2 WHERE agent_user_id=$1", agent.ID)
		checkCustomer(1.2)
		exec("UPDATE user_affiliates SET is_agent=false WHERE user_id=$1", agent.ID)
		checkCustomer(0)
		require.NoError(t, affiliates.AdminSetAgentEnabled(ctx, agent.ID, true))
		checkCustomer(1.2)
	})

	t.Run("Subsite host invalidation", func(t *testing.T) {
		require.NoError(t, sites.SaveCollaborationSettings(ctx, service.CollaborationSettings{SubsitesEnabled: true}))
		owner := mustCreateUser(t, client, &service.User{})
		repo := sites.Repository()
		require.Implements(t, (*service.SubsiteLedgerReader)(nil), repo)
		site, err := repo.Create(ctx, owner.ID, "Tenant")
		require.NoError(t, err)
		require.NoError(t, repo.SetStatus(ctx, site.ID, "active"))
		const host = "tenant.example.test"
		_, known, err := sites.Resolve(ctx, host)
		require.NoError(t, err)
		require.False(t, known)
		domain, err := repo.AddDomain(ctx, site.ID, owner.ID, host, "fixture")
		require.NoError(t, err)
		other := service.NewSubsiteService(NewSubsiteRepository(fixture), service.NewSettingService(NewSettingRepository(client), nil))
		checkHost := func(count int, available bool) {
			t.Helper()
			checkIngressSQL(t, count, func(ctx context.Context) {
				got, known, err := sites.Resolve(ctx, host)
				require.True(t, known)
				if !available {
					require.ErrorIs(t, err, service.ErrSubsiteUnavailable)
					require.Nil(t, got)
					return
				}
				require.NoError(t, err)
				require.Equal(t, site.ID, got.ID)
			})
		}
		checkHost(2, false)
		checkHost(2, false)
		require.NoError(t, other.Repository().VerifyDomain(ctx, site.ID, owner.ID, domain.ID, domain.VerificationToken))
		checkHost(3, true)
		checkHost(3, true)
		require.NoError(t, other.Repository().SetStatus(ctx, site.ID, "suspended"))
		checkHost(3, false)
		require.NoError(t, other.Repository().SetStatus(ctx, site.ID, "active"))
		checkHost(3, true)
		require.NoError(t, other.SaveCollaborationSettings(ctx, service.CollaborationSettings{}))
		checkHost(3, false)
		require.NoError(t, other.SaveCollaborationSettings(ctx, service.CollaborationSettings{SubsitesEnabled: true}))
		checkHost(3, true)
		require.NoError(t, other.Repository().RevokeDomain(ctx, site.ID, owner.ID, domain.ID))
		checkHost(2, false)
	})

	t.Run("warm main-site ingress", func(t *testing.T) {
		_, err := keys.GetByKey(ctx, key.Key)
		require.NoError(t, err)
		run := func(ctx context.Context) {
			site, known, err := sites.Resolve(ctx, "MAIN.example.test:443")
			require.NoError(t, err)
			require.Nil(t, site)
			require.False(t, known)
			got, err := keys.GetByKey(ctx, key.Key)
			require.NoError(t, err)
			terms, err := keys.CaptureAgentBillingTerms(ctx, got.UserID, *got.GroupID)
			require.NoError(t, err)
			require.Nil(t, terms)
		}
		for _, enabled := range []bool{false, true} {
			require.NoError(t, sites.SaveCollaborationSettings(ctx, service.CollaborationSettings{TeamsEnabled: enabled}))
			checkIngressSQL(t, 2, run) // unknown host and ordinary terms
			checkIngressSQL(t, 1, run) // ordinary billing terms are not cached across requests
			checkIngressSQL(t, 2, func(ctx context.Context) {
				run(ctx)
				req, done, err := keys.BeginTeamRequest(ctx, key)
				defer done()
				require.NoError(t, err)
				require.Nil(t, service.TeamRequestFromContext(req))
			})
		}
	})

	t.Run("Team leases and disabled personal requests", func(t *testing.T) {
		member := mustCreateUser(t, client, &service.User{})
		enableDepositTeam(t, fixture, member.ID)
		trace := uuid.New()
		origin := service.PersonalLeaseOrigin{APIKeyID: key.ID, ClientRequestID: &trace, Turn: 2}
		for _, id := range []int64{user.ID, member.ID} {
			checkIngressSQL(t, 1, func(ctx context.Context) {
				leased, err := teams.BeginPersonalTransferLease(ctx, id, "ingress", origin)
				require.NoError(t, err)
				require.Equal(t, id == member.ID, leased)
			})
		}
		var matched bool
		require.NoError(t, fixture.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM personal_transfer_leases
			WHERE id='ingress' AND user_id=$1 AND funding_state='active' AND origin_api_key_id=$2
			AND origin_client_request_id=$3 AND origin_turn=2)`, member.ID, key.ID, trace).Scan(&matched))
		require.True(t, matched)
		require.NoError(t, teams.EndPersonalTransferLease(ctx, "ingress"))
		enabled, err := settings.IsTeamsEnabled(ctx)
		require.NoError(t, err)
		require.True(t, enabled)
		require.NoError(t, sites.SaveCollaborationSettings(ctx, service.CollaborationSettings{}))
		for range 2 {
			checkIngressSQL(t, 1, func(ctx context.Context) {
				req, done, err := keys.BeginTeamRequest(ctx, &service.APIKey{UserID: member.ID})
				defer done()
				require.NoError(t, err)
				require.Nil(t, service.TeamRequestFromContext(req))
			})
		}
	})

	t.Run("Team enabled on another instance after WS handshake", func(t *testing.T) {
		member := mustCreateUser(t, client, &service.User{Balance: 10})
		teamID := enableDepositTeam(t, fixture, member.ID)
		require.NoError(t, sites.SaveCollaborationSettings(ctx, service.CollaborationSettings{}))
		enabled, err := settings.IsTeamsEnabled(ctx)
		require.NoError(t, err)
		require.False(t, enabled)
		req, done, err := keys.BeginTeamRequest(ctx, &service.APIKey{UserID: member.ID})
		defer done()
		require.NoError(t, err)
		require.Nil(t, service.TeamRequestFromContext(req))
		turns := service.NewPersonalBillingTurns(req)
		require.NotNil(t, turns)
		defer turns.Close()
		_, finish := turns.Take(req, 1)
		finish()

		_, err = fixture.ExecContext(ctx, "UPDATE settings SET value='true' WHERE key='teams_enabled'")
		require.NoError(t, err)
		checkIngressSQL(t, 1, func(ctx context.Context) {
			require.NoError(t, turns.Begin(ctx, 2))
		})
		charge, release := turns.Take(req, 2)
		defer release()
		checkLease := func(req context.Context, turn int) {
			t.Helper()
			lease := service.TeamRequestFromContext(req)
			require.True(t, lease.Personal())
			var active bool
			require.NoError(t, fixture.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM personal_transfer_leases
				WHERE id=$1 AND user_id=$2 AND funding_state='active' AND origin_turn=$3)`, lease.LeaseID(), member.ID, turn).Scan(&active))
			require.True(t, active)
		}
		checkLease(charge, 2)
		checkIngressSQL(t, 1, func(ctx context.Context) {
			httpReq, end, err := keys.BeginTeamRequest(ctx, &service.APIKey{UserID: member.ID})
			defer end()
			require.NoError(t, err)
			checkLease(httpReq, 1)
		})
		deposit := func() error {
			_, err := teams.DepositToTeamAtomic(ctx, teamID, member.ID, decimal.NewFromInt(10), uuid.NewString(), "")
			return err
		}
		require.ErrorIs(t, deposit(), service.ErrTeamUserInsufficientFunds)
		release()
		require.NoError(t, deposit())
	})
}
