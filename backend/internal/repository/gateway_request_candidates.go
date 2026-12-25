package repository

import (
	"context"

	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	dbaccount "github.com/Wei-Shaw/sub2api/ent/account"
	dbaccountgroup "github.com/Wei-Shaw/sub2api/ent/accountgroup"
	dbgroup "github.com/Wei-Shaw/sub2api/ent/group"
	"github.com/Wei-Shaw/sub2api/ent/predicate"
	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

var _ service.GatewayRequestCandidateReader = (*accountRepository)(nil)

const (
	routeTarget    = "route_target"
	routeUnmatched = "route_unmatched"
)

// Keep the observer predicate and typed account columns in the candidate CTE.
// The outer join preserves the requested group even when no account qualifies.
func gatewayCandidateProjection(groupID int64, target string) predicate.Account {
	return func(s *entsql.Selector) {
		group := s.New().From(entsql.Table(dbgroup.Table)).Where(entsql.EQ(dbgroup.FieldID, groupID))
		g := entsql.Table("target_group").As("g")
		candidates := s.Clone().Join(g).OnP(entsql.And(
			entsql.IsNull(g.C(dbgroup.FieldDeletedAt)),
			entsql.EQ(g.C(dbgroup.FieldStatus), service.StatusActive),
			entsql.In(g.C(dbgroup.FieldPlatform), target, service.PlatformComposite),
			entsql.IsFalse(g.C(dbgroup.FieldRequireOauthOnly)),
		))
		dbaccount.And(
			dbaccount.PlatformEQ(service.PlatformGateway), dbaccount.TypeEQ(service.AccountTypeGateway),
			dbaccount.StatusEQ(service.StatusActive), dbaccount.SchedulableEQ(true),
			dbaccount.HasAccountGroupsWith(dbaccountgroup.GroupIDEQ(groupID)),
			dbaccount.DeletedAtIsNil(),
		)(candidates)

		s.Prefix(entsql.With("target_group").As(group).With("candidates").As(candidates)).
			From(entsql.Table("candidates").As(dbaccount.Table)).SetP(nil).
			RightJoin(entsql.Table("target_group").As("t")).OnP(entsql.ExprP("TRUE"))
		s.OrderBy(entsql.Asc(s.C(dbaccount.FieldPriority)), entsql.Asc(s.C(dbaccount.FieldID)))

		// Send the target and each distinct secondary policy only once per batch.
		const first = "CASE WHEN row_number() OVER (ORDER BY accounts.priority, accounts.id) = 1 THEN "
		s.AppendSelectExprAs(entsql.Raw("accounts.id IS NULL"), routeUnmatched)
		s.AppendSelectExprAs(entsql.Raw(first+"row_to_json(t) END"), routeTarget)
		s.AppendSelectExprAs(entsql.Raw(first+`(
			SELECT json_agg(g) FROM groups g
			WHERE g.deleted_at IS NULL AND g.id <> t.id AND g.id IN (
				SELECT l.group_id FROM account_groups l JOIN candidates c ON c.id = l.account_id
			)
		) END`), routePolicies)
	}
}

func (r *accountRepository) ListGatewayRequestCandidates(ctx context.Context, groupID int64, target string) ([]service.Account, *service.Group, error) {
	if groupID <= 0 || !domain.IsConcretePlatform(target) {
		return nil, nil, nil
	}
	if tx, ok := r.sql.(*dbent.Tx); ok && dbent.TxFromContext(ctx) == nil {
		ctx = dbent.NewTxContext(ctx, tx)
	}
	entities, err := r.readFreshRouteSnapshot(ctx, freshRouteSnapshotKey{kind: "gateway-candidates", id: groupID, target: target}, gatewayCandidateProjection(groupID, target), nil)
	if err != nil {
		return nil, nil, err
	}
	if len(entities) == 0 {
		return nil, nil, service.ErrGroupNotFound
	}
	var g dbent.Group
	if err := routeJSON(entities[0], routeTarget, &g); err != nil {
		return nil, nil, err
	}
	if g.ID != groupID {
		return nil, nil, service.ErrGroupNotFound
	}
	group := groupEntityToService(&g)
	if g.DeletedAt != nil || !group.IsActive() || (group.Platform != target && group.Platform != service.PlatformComposite) || group.RequireOAuthOnly {
		return nil, group, nil
	}
	// Distinguish an unmatched RIGHT JOIN NULL row from a malformed id=0 account.
	if len(entities) == 1 && entities[0].ID == 0 {
		if raw, err := entities[0].Value(routeUnmatched); err == nil {
			if unmatched, ok := raw.(bool); ok && unmatched {
				return []service.Account{}, group, nil
			}
		}
	}
	var policies []dbent.Group
	if err := routeJSON(entities[0], routePolicies, &policies); err != nil {
		return nil, nil, err
	}
	groups := make(map[int64]*service.Group, len(policies)+1)
	groups[groupID] = group
	for i := range policies {
		g := &policies[i]
		if g.ID <= 0 || g.DeletedAt != nil || groups[g.ID] != nil {
			return nil, nil, service.ErrGroupNotFound
		}
		groups[g.ID] = groupEntityToService(g)
	}
	accounts := make([]service.Account, len(entities))
	for i, m := range entities {
		a, err := hydrateRouteAccount(m)
		if err != nil {
			return nil, nil, err
		}
		attachRouteGroups(a, groups)
		accounts[i] = *a
	}
	return accounts, group, nil
}
