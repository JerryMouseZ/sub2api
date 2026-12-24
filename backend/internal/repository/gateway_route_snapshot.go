package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	dbaccount "github.com/Wei-Shaw/sub2api/ent/account"
	dbgroup "github.com/Wei-Shaw/sub2api/ent/group"
	"github.com/Wei-Shaw/sub2api/ent/predicate"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// Keep the typed, observer-scoped Ent query for accounts. Add only the small
// related projections, never serialize the account (especially credentials)
// into a second JSON document. A single PostgreSQL statement sees one snapshot.
const (
	routePause     = "route_paused"
	routeLinks     = "route_links"
	routeProxy     = "route_proxy"
	routeOrigin    = "route_origin"
	routePolicies  = "route_policies"
	routeIsolation = "route_isolation"
)

// A nil policy ID is used for turn admission (bindings only) and batch reads
// (distinct policies are fetched once for the entire batch).
func routeProjection(policyID *int64) predicate.Account {
	return func(s *entsql.Selector) {
		id := s.C(dbaccount.FieldID)
		s.AppendSelectExprAs(entsql.ExprFunc(func(b *entsql.Builder) {
			b.WriteString("EXISTS (SELECT 1 FROM account_performance_monitors m WHERE m.account_id=").WriteString(id).
				WriteString(" AND m.paused) OR EXISTS (SELECT 1 FROM ai_ops_controls c WHERE c.account_id=").WriteString(id).WriteString(" AND c.ai_paused)")
		}), routePause)
		s.AppendSelectExprAs(entsql.ExprFunc(func(b *entsql.Builder) {
			b.WriteString("SELECT json_agg(l ORDER BY l.priority,l.group_id) FROM account_groups l WHERE l.account_id=").WriteString(id)
		}), routeLinks)
		s.AppendSelectExprAs(entsql.ExprFunc(func(b *entsql.Builder) {
			b.WriteString("SELECT row_to_json(p) FROM proxies p WHERE p.deleted_at IS NULL AND p.id=").WriteString(s.C(dbaccount.FieldProxyID))
		}), routeProxy)
		s.AppendSelectExprAs(entsql.ExprFunc(func(b *entsql.Builder) {
			b.WriteString("SELECT origin.name FROM proxies origin WHERE origin.deleted_at IS NULL AND origin.id=").WriteString(s.C(dbaccount.FieldProxyFallbackOriginID))
		}), routeOrigin)
		if policyID != nil {
			// Include the requested policy even when the binding has just been
			// revoked. Callers must see the missing link, not a stale binding.
			s.AppendSelectExprAs(entsql.ExprFunc(func(b *entsql.Builder) {
				b.WriteString("SELECT json_agg(g) FROM groups g WHERE g.deleted_at IS NULL AND g.id IN (SELECT l.group_id FROM account_groups l WHERE l.account_id=").
					WriteString(id)
				if *policyID > 0 {
					b.WriteString(" UNION ALL SELECT ").Arg(*policyID).WriteString("::bigint")
				}
				b.WriteString(")")
			}), routePolicies)
		}
	}
}

// The permit covers the read, not JSON hydration after Rows.Close. A caller
// already holding a transaction reuses its connection without a second permit.
func (r *accountRepository) readRouteEntities(ctx context.Context, filter predicate.Account, policyID *int64) ([]*dbent.Account, error) {
	reader := r.accountTransactionScope(ctx)
	inTx := r.routeReadUsesTransaction(ctx)
	if dbent.TxFromContext(ctx) == nil && !inTx {
		started := time.Now()
		release, err := r.acquireRouteRead(ctx)
		done := service.ObserveRouteRead(started, err)
		if err != nil {
			return nil, err
		}
		defer release()
		defer done()
	}
	read, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	query := observerAccountQuery(read, reader.client.Account.Query()).
		Where(filter, dbaccount.DeletedAtIsNil(), routeProjection(policyID))
	if inTx {
		query = query.Where(func(s *entsql.Selector) {
			s.AppendSelectExprAs(entsql.ExprFunc(func(b *entsql.Builder) {
				b.WriteString("current_setting('transaction_isolation')")
			}), routeIsolation)
		})
	}
	return query.All(read)
}

func (r *accountRepository) routeReadUsesTransaction(ctx context.Context) bool {
	_, inTx := r.accountTransactionScope(ctx).sql.(*dbent.Tx)
	return inTx || dbent.TxFromContext(ctx) != nil
}

func routeNeedsIndependentPauseCheck(entity *dbent.Account, inTx bool) (bool, error) {
	if !inTx {
		return false, nil
	}
	isolation, err := entity.Value(routeIsolation)
	if err != nil {
		return false, err
	}
	value, ok := isolation.(string)
	if !ok {
		return false, fmt.Errorf("invalid transaction isolation value type %T", isolation)
	}
	value = strings.ToLower(strings.TrimSpace(value))
	switch value {
	case "repeatable read", "serializable":
		return true, nil
	case "read committed", "read uncommitted":
		return false, nil
	default:
		return false, fmt.Errorf("unknown transaction isolation")
	}
}

func routeJSON(m *dbent.Account, column string, dest any) error {
	raw, err := m.Value(column)
	if err != nil {
		return err
	}
	if raw == nil {
		return nil
	}
	var data []byte
	switch v := raw.(type) {
	case []byte:
		data = v
	case string:
		data = []byte(v)
	default:
		return fmt.Errorf("invalid %s value type %T", column, raw)
	}
	if data == nil {
		return nil
	}
	if err := json.Unmarshal(data, dest); err != nil {
		return fmt.Errorf("decode %s: %w", column, err)
	}
	return nil
}

func hydrateRouteAccount(m *dbent.Account) (*service.Account, error) {
	if m == nil || m.ID <= 0 || m.DeletedAt != nil {
		return nil, service.ErrAccountNotFound
	}
	a := accountEntityToService(m)
	pause, err := m.Value(routePause)
	if err != nil {
		return nil, err
	}
	paused, ok := pause.(bool)
	if !ok {
		return nil, fmt.Errorf("invalid route pause state")
	}
	a.PerformancePaused = paused
	var proxy *dbent.Proxy
	if err := routeJSON(m, routeProxy, &proxy); err != nil {
		return nil, err
	}
	if proxy != nil {
		if proxy.DeletedAt != nil || a.ProxyID == nil || *a.ProxyID != proxy.ID {
			return nil, service.ErrAccountNotFound
		}
		a.Proxy = proxyEntityToService(proxy)
	}
	a.GuardInitialProxy()
	origin, err := m.Value(routeOrigin)
	if err != nil {
		return nil, err
	}
	if origin != nil {
		name, ok := origin.(string)
		if !ok || a.ProxyFallbackOriginID == nil {
			return nil, service.ErrAccountNotFound
		}
		a.ProxyFallbackOriginName = &name
	}
	var links []dbent.AccountGroup
	if err := routeJSON(m, routeLinks, &links); err != nil {
		return nil, err
	}
	if len(links) > 0 {
		a.GroupIDs = make([]int64, 0, len(links))
		a.AccountGroups = make([]service.AccountGroup, 0, len(links))
	}
	for _, link := range links {
		if link.AccountID != a.ID || link.GroupID <= 0 {
			return nil, service.ErrGatewayAccountGroup
		}
		a.GroupIDs = append(a.GroupIDs, link.GroupID)
		a.AccountGroups = append(a.AccountGroups, service.AccountGroup{
			AccountID: a.ID, GroupID: link.GroupID, Priority: link.Priority, CreatedAt: link.CreatedAt,
			AllowedModels: service.NormalizeGroupAllowedModels(link.AllowedModels),
		})
	}
	return a, nil
}

func attachRouteGroups(a *service.Account, groups map[int64]*service.Group) {
	for j := range a.AccountGroups {
		link := &a.AccountGroups[j]
		link.Group = groups[link.GroupID]
		if link.Group != nil {
			a.Groups = append(a.Groups, link.Group)
		}
	}
}

// Batch candidates share a single group lookup for other memberships. Avoid
// fetching, encoding and decoding the same policy per account.
func (r *accountRepository) loadGatewayAccounts(ctx context.Context, entities []*dbent.Account, known *service.Group) ([]service.Account, *service.Group, error) {
	accounts := make([]service.Account, len(entities))
	var needed []int64
	for i, m := range entities {
		a, err := hydrateRouteAccount(m)
		if err != nil {
			return nil, nil, err
		}
		accounts[i] = *a
		for _, id := range a.GroupIDs {
			if known.ID != id {
				needed = append(needed, id)
			}
		}
	}
	groups, err := r.loadGroups(ctx, needed, dbgroup.DeletedAtIsNil())
	if err != nil {
		return nil, nil, err
	}
	groups[known.ID] = known
	for i := range accounts {
		attachRouteGroups(&accounts[i], groups)
	}
	return accounts, known, nil
}
