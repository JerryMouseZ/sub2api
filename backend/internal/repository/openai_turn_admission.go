package repository

import (
	"context"

	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	dbaccount "github.com/Wei-Shaw/sub2api/ent/account"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

var _ service.OpenAITurnAdmissionReader = (*accountRepository)(nil)

// Read the selected account and its optional parent in the same statement.
// The outer Ent query applies the observer and live-account predicates to BOTH.
// Turn admission needs membership/model restrictions, not group pricing.
func (r *accountRepository) GetOpenAITurnAdmission(ctx context.Context, id int64) (*service.Account, *service.Account, error) {
	entities, err := r.readRouteEntities(ctx, func(s *entsql.Selector) {
		dialect := entsql.Dialect(s.Dialect())
		target := dialect.Table(dbaccount.Table).As("target")
		ids := dialect.SelectExpr(entsql.Raw("unnest(ARRAY[target.id, target.parent_account_id])")).
			From(target).Where(entsql.And(entsql.EQ(target.C(dbaccount.FieldID), id), entsql.IsNull(target.C(dbaccount.FieldDeletedAt))))
		s.Where(entsql.In(s.C(dbaccount.FieldID), ids))
	}, nil)
	if err != nil {
		return nil, nil, err
	}
	var selected, parent *dbent.Account
	for _, m := range entities {
		if m.ID == id {
			if selected != nil {
				return nil, nil, service.ErrAccountNotFound
			}
			selected = m
		} else {
			if parent != nil {
				return nil, nil, service.ErrAccountNotFound
			}
			parent = m
		}
	}
	if selected == nil {
		return nil, nil, service.ErrAccountNotFound
	}
	a, err := hydrateRouteAccount(selected)
	if err != nil {
		return nil, nil, err
	}
	if !a.IsShadow() {
		if parent != nil {
			return nil, nil, service.ErrAccountNotFound
		}
		return a, nil, nil
	}
	if parent == nil || parent.ID != *a.ParentAccountID {
		return nil, nil, service.ErrAccountNotFound
	}
	owner, err := hydrateRouteAccount(parent)
	if err != nil {
		return nil, nil, err
	}
	return a, owner, nil
}
