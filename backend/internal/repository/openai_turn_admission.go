package repository

import (
	"context"
	"database/sql"
	"errors"
	"time"

	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	dbaccount "github.com/Wei-Shaw/sub2api/ent/account"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

var _ service.OpenAITurnAdmissionReader = (*accountRepository)(nil)

var _ service.OpenAITurnAdmissionSnapshotReader = (*accountRepository)(nil)

// Only the same primary can attest to the policy used by the auth service.
// A separate policy store must still be queried independently.
func (r *accountRepository) GatewayAdmissionChecksAuthPolicy(repo service.OpenAIOAuthReauthRepository) bool {
	auth, ok := repo.(*openAIOAuthReauthRepository)
	return ok && auth != nil && auth.db != nil && r.sql == auth.db
}

// CommittedAccountPaused is an additional veto for a fixed snapshot. Read
// only the two pause sources from the primary, never credentials or grants.
// The outer transaction owns a connection, so a single-slot pool cannot
// provide independent state. Reject immediately instead of waiting on itself.
func (r *accountRepository) CommittedAccountPaused(ctx context.Context, id int64) (bool, error) {
	db, ok := r.sql.(*sql.DB)
	if !ok || db == nil || db.Stats().MaxOpenConnections == 1 {
		return false, errors.New("independent pause read unavailable")
	}
	read, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	started := time.Now()
	release, err := r.acquireRouteRead(read)
	done := service.ObserveRouteRead(started, err)
	if err != nil {
		return false, err
	}
	defer release()
	defer done()
	var paused bool
	err = db.QueryRowContext(read, `SELECT
		EXISTS (SELECT 1 FROM account_performance_monitors WHERE account_id=$1 AND paused)
		OR EXISTS (SELECT 1 FROM ai_ops_controls WHERE account_id=$1 AND ai_paused)
		FROM accounts WHERE id=$1 AND deleted_at IS NULL`, id).Scan(&paused)
	return paused, err
}

// Both projections use readRouteEntities: one statement captures bindings,
// proxy and both pause sources under the caller's transaction or route permit.
// Gateway identities cannot have parents and require a live policy instead.
func (r *accountRepository) GetOpenAITurnAdmissionSnapshot(ctx context.Context, accountID, gatewayGroupID int64) (*service.OpenAITurnAdmissionSnapshot, error) {
	var snapshot service.OpenAITurnAdmissionSnapshot
	var err error
	if gatewayGroupID != 0 {
		if gatewayGroupID < 0 {
			return nil, service.ErrGroupNotFound
		}
		// Only native OpenAI parents can own managed connections. A gateway
		// with a conflicting policy must never fall back to its relay key.
		snapshot.Account, snapshot.LiveGroup, snapshot.RequiresIndependentPauseCheck, err = r.readSchedulingAccountWhere(ctx, accountID, gatewayGroupID, func(s *entsql.Selector) {
			dbaccount.IDEQ(accountID)(s)
			policy := entsql.Dialect(s.Dialect()).Table("openai_auth_connection_policies").As("policy")
			enabled := entsql.Dialect(s.Dialect()).Select(policy.C("account_id")).From(policy).
				Where(entsql.And(entsql.ColumnsEQ(policy.C("account_id"), s.C(dbaccount.FieldID)), entsql.IsTrue(policy.C("enabled"))))
			s.Where(entsql.NotExists(enabled))
		})
	} else {
		snapshot.Account, snapshot.Parent, snapshot.RequiresIndependentPauseCheck, err = r.readOpenAITurnAdmissionSnapshot(ctx, accountID)
	}
	if err != nil {
		return nil, err
	}
	return &snapshot, nil
}

// Read the selected account and its optional parent in the same statement.
// The outer Ent query applies the observer and live-account predicates to BOTH.
// Turn admission needs membership/model restrictions, not group pricing.
func (r *accountRepository) GetOpenAITurnAdmission(ctx context.Context, id int64) (*service.Account, *service.Account, error) {
	selected, parent, _, err := r.readOpenAITurnAdmissionSnapshot(ctx, id)
	return selected, parent, err
}

func (r *accountRepository) readOpenAITurnAdmissionSnapshot(ctx context.Context, id int64) (*service.Account, *service.Account, bool, error) {
	entities, err := r.readRouteEntities(ctx, func(s *entsql.Selector) {
		dialect := entsql.Dialect(s.Dialect())
		target := dialect.Table(dbaccount.Table).As("target")
		ids := dialect.SelectExpr(entsql.Raw("unnest(ARRAY[target.id, target.parent_account_id])")).
			From(target).Where(entsql.And(entsql.EQ(target.C(dbaccount.FieldID), id), entsql.IsNull(target.C(dbaccount.FieldDeletedAt))))
		s.Where(entsql.In(s.C(dbaccount.FieldID), ids))
	}, nil)
	if err != nil {
		return nil, nil, false, err
	}
	if len(entities) == 0 {
		return nil, nil, false, service.ErrAccountNotFound
	}
	needsPauseCheck, err := routeNeedsIndependentPauseCheck(entities[0], r.routeReadUsesTransaction(ctx))
	if err != nil {
		return nil, nil, false, err
	}
	var selected, parent *dbent.Account
	for _, m := range entities {
		if m.ID == id {
			if selected != nil {
				return nil, nil, false, service.ErrAccountNotFound
			}
			selected = m
		} else {
			if parent != nil {
				return nil, nil, false, service.ErrAccountNotFound
			}
			parent = m
		}
	}
	if selected == nil {
		return nil, nil, false, service.ErrAccountNotFound
	}
	a, err := hydrateRouteAccount(selected)
	if err != nil {
		return nil, nil, false, err
	}
	if !a.IsShadow() {
		if parent != nil {
			return nil, nil, false, service.ErrAccountNotFound
		}
		return a, nil, needsPauseCheck, nil
	}
	if parent == nil || parent.ID != *a.ParentAccountID {
		return nil, nil, false, service.ErrAccountNotFound
	}
	owner, err := hydrateRouteAccount(parent)
	if err != nil {
		return nil, nil, false, err
	}
	return a, owner, needsPauseCheck, nil
}
