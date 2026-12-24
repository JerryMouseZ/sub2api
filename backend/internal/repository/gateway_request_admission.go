package repository

import (
	"context"
	"database/sql"
	"time"

	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	dbaccount "github.com/Wei-Shaw/sub2api/ent/account"
	"github.com/Wei-Shaw/sub2api/ent/predicate"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

var _ service.GatewayRequestAccountReader = (*accountRepository)(nil)
var _ service.SchedulingAccountWithParentReader = (*accountRepository)(nil)

func (r *accountRepository) GatewayRequestAccount(ctx context.Context, accountID, groupID int64) (*service.Account, *service.Group, error) {
	if groupID <= 0 {
		return nil, nil, service.ErrGroupNotFound
	}
	return r.readSchedulingAccount(ctx, accountID, groupID)
}

// SchedulingAccount replaces the generic multi-query hydration only on the
// request path. No implicit target group is granted to this kind of read.
func (r *accountRepository) SchedulingAccount(ctx context.Context, accountID int64) (*service.Account, error) {
	a, _, err := r.readSchedulingAccount(ctx, accountID, 0)
	return a, err
}

// SchedulingAccountWithParent applies the outer visibility predicates to both
// rows. A non-nil zero policy ID includes all bound groups for each account.
func (r *accountRepository) SchedulingAccountWithParent(ctx context.Context, accountID int64) (*service.Account, *service.Account, error) {
	var zeroGroupID int64
	entities, err := r.readRouteEntities(ctx, func(s *entsql.Selector) {
		dialect := entsql.Dialect(s.Dialect())
		target := dialect.Table(dbaccount.Table).As("target")
		ids := dialect.SelectExpr(entsql.Raw("unnest(ARRAY[target.id, target.parent_account_id])")).
			From(target).Where(entsql.And(entsql.EQ(target.C(dbaccount.FieldID), accountID), entsql.IsNull(target.C(dbaccount.FieldDeletedAt))))
		s.Where(entsql.In(s.C(dbaccount.FieldID), ids))
	}, &zeroGroupID)
	if err != nil {
		return nil, nil, err
	}
	var selected, parent *dbent.Account
	for _, m := range entities {
		if m.ID == accountID {
			selected = m
		} else {
			parent = m
		}
	}
	a, _, err := hydrateSchedulingAccount(selected, zeroGroupID)
	if err != nil {
		return nil, nil, err
	}
	if !a.IsShadow() || parent == nil || parent.ID != *a.ParentAccountID {
		return a, nil, nil
	}
	owner, _, err := hydrateSchedulingAccount(parent, zeroGroupID)
	if err != nil {
		return nil, nil, err
	}
	return a, owner, nil
}

func (r *accountRepository) readSchedulingAccount(ctx context.Context, accountID, groupID int64) (*service.Account, *service.Group, error) {
	a, group, _, err := r.readSchedulingAccountWhere(ctx, accountID, groupID, dbaccount.IDEQ(accountID))
	return a, group, err
}

func (r *accountRepository) readSchedulingAccountWhere(ctx context.Context, accountID, groupID int64, filter predicate.Account) (*service.Account, *service.Group, bool, error) {
	entities, err := r.readRouteEntities(ctx, filter, &groupID)
	if err != nil {
		return nil, nil, false, err
	}
	if len(entities) != 1 || entities[0].ID != accountID {
		return nil, nil, false, service.ErrAccountNotFound
	}
	m := entities[0]
	needsPauseCheck, err := routeNeedsIndependentPauseCheck(m, r.routeReadUsesTransaction(ctx))
	if err != nil {
		return nil, nil, false, err
	}
	a, live, err := hydrateSchedulingAccount(m, groupID)
	return a, live, needsPauseCheck, err
}

func hydrateSchedulingAccount(m *dbent.Account, groupID int64) (*service.Account, *service.Group, error) {
	a, err := hydrateRouteAccount(m)
	if err != nil {
		return nil, nil, err
	}
	var policies []dbent.Group
	if err := routeJSON(m, routePolicies, &policies); err != nil {
		return nil, nil, err
	}
	groups := make(map[int64]*service.Group, len(policies))
	for i := range policies {
		g := &policies[i]
		if g.ID <= 0 || g.DeletedAt != nil || groups[g.ID] != nil {
			return nil, nil, service.ErrGroupNotFound
		}
		groups[g.ID] = groupEntityToService(g)
	}
	live := groups[groupID]
	if groupID > 0 && live == nil {
		return nil, nil, service.ErrGroupNotFound
	}
	attachRouteGroups(a, groups)
	return a, live, nil
}

// Reuse the caller's transaction when present. Otherwise keep the account,
// bindings and group policy in one repeatable-read snapshot.
func withGatewayReadSnapshot[T any](ctx context.Context, r *accountRepository, read func(context.Context, *accountRepository) (T, *service.Group, error)) (T, *service.Group, error) {
	tx := dbent.TxFromContext(ctx)
	if tx == nil {
		tx, _ = r.sql.(*dbent.Tx)
	}
	if tx != nil {
		ctx = dbent.NewTxContext(ctx, tx)
		return read(ctx, r.accountTransactionScope(ctx))
	}
	var zero T
	started := time.Now()
	release, err := r.acquireRouteRead(ctx)
	if err != nil {
		service.ObserveRouteTransaction(started, err)
		return zero, nil, err
	}
	defer release()
	tx, err = r.client.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	done := service.ObserveRouteTransaction(started, err)
	defer done()
	if err != nil {
		return zero, nil, err
	}
	defer func() { _ = tx.Rollback() }()
	ctx = dbent.NewTxContext(ctx, tx)
	value, group, err := read(ctx, r.accountTransactionScope(ctx))
	if err != nil {
		return zero, nil, err
	}
	if err := tx.Commit(); err != nil {
		return zero, nil, err
	}
	return value, group, nil
}

// Callers already inside a transaction must never queue for a second permit.
func (r *accountRepository) acquireRouteRead(ctx context.Context) (func(), error) {
	if r.routeReads == nil {
		return func() {}, nil
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case r.routeReads <- struct{}{}:
		return func() { <-r.routeReads }, nil
	}
}
