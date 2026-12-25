package repository

import (
	"context"
	"database/sql"
	"errors"
	"time"

	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	dbaccount "github.com/Wei-Shaw/sub2api/ent/account"
	"github.com/Wei-Shaw/sub2api/ent/predicate"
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

// Only the account repository can associate the caller's Ent transaction
// with its primary pool. Never lend it to a separate authorization store.
type openAIAuthPoolKey struct{ pool *sql.DB }

func (r *accountRepository) WithOpenAIAuthTransaction(ctx context.Context) context.Context {
	if tx := dbent.TxFromContext(ctx); tx != nil {
		if pool, ok := r.sql.(*sql.DB); ok && pool != nil {
			return context.WithValue(ctx, openAIAuthPoolKey{pool}, tx)
		}
	}
	return ctx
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

// Preserve transaction-local denials while checking the committed grant on a
// separate connection. This veto shares the bounded route-read budget.
func (r *accountRepository) CheckCommittedAuthConnectionEgress(ctx context.Context, accountID int64, id string, revision int64) error {
	db, ok := r.sql.(*sql.DB)
	if !ok || db == nil || db.Stats().MaxOpenConnections == 1 {
		return errors.New("independent authorization read unavailable")
	}
	read, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	started := time.Now()
	release, err := r.acquireRouteRead(read)
	done := service.ObserveRouteRead(started, err)
	if err != nil {
		return err
	}
	defer release()
	defer done()
	return checkAuthConnectionEgress(read, db, accountID, id, revision)
}

// Both projections use readRouteEntities: one statement captures bindings,
// proxy and both pause sources under the caller's transaction or route permit.
// Gateway identities cannot have parents and require a live policy instead.
func (r *accountRepository) GetOpenAITurnAdmissionSnapshot(ctx context.Context, accountID, gatewayGroupID int64) (*service.OpenAITurnAdmissionSnapshot, error) {
	return r.GetOpenAITurnAdmissionSnapshotWithAffinity(ctx, accountID, gatewayGroupID, 0, "")
}

func (r *accountRepository) GetOpenAITurnAdmissionSnapshotWithAffinity(ctx context.Context, accountID, gatewayGroupID, apiKeyID int64, sessionHash string) (*service.OpenAITurnAdmissionSnapshot, error) {
	_, inTx := r.sql.(*dbent.Tx)
	committed := !inTx && dbent.TxFromContext(ctx) == nil
	if !committed {
		sessionHash = ""
	}
	var snapshot service.OpenAITurnAdmissionSnapshot
	var err error
	if gatewayGroupID != 0 {
		if gatewayGroupID < 0 {
			return nil, service.ErrGroupNotFound
		}
		// Only native OpenAI parents can own managed connections. A gateway
		// with a conflicting policy must never fall back to its relay key.
		key := freshRouteSnapshotKey{kind: "gateway-exclude-managed", id: accountID, groupID: gatewayGroupID}
		snapshot.Account, snapshot.LiveGroup, snapshot.RequiresIndependentPauseCheck, err = r.readSchedulingAccountWhere(ctx, key, func(s *entsql.Selector) {
			dbaccount.IDEQ(accountID)(s)
			policy := entsql.Dialect(s.Dialect()).Table("openai_auth_connection_policies").As("policy")
			enabled := entsql.Dialect(s.Dialect()).Select(policy.C("account_id")).From(policy).
				Where(entsql.And(entsql.ColumnsEQ(policy.C("account_id"), s.C(dbaccount.FieldID)), entsql.IsTrue(policy.C("enabled"))))
			s.Where(entsql.NotExists(enabled))
		})
		snapshot.AuthPolicyProjected = err == nil
	} else {
		snapshot.Account, snapshot.Parent, err = r.readOpenAITurnAdmission(ctx, accountID, &snapshot, apiKeyID, sessionHash)
	}
	if err != nil {
		return nil, err
	}
	// Transaction-local state cannot attest to committed policy.
	snapshot.AuthPolicyAttested = snapshot.AuthPolicyProjected && committed
	return &snapshot, nil
}

// Read the selected account and its optional parent in the same statement.
// The outer Ent query applies the observer and live-account predicates to BOTH.
// Turn admission needs membership/model restrictions, not group pricing.
func (r *accountRepository) GetOpenAITurnAdmission(ctx context.Context, id int64) (*service.Account, *service.Account, error) {
	return r.readOpenAITurnAdmission(ctx, id, nil, 0, "")
}

func (r *accountRepository) readOpenAITurnAdmission(ctx context.Context, id int64, snapshot *service.OpenAITurnAdmissionSnapshot, apiKeyID int64, sessionHash string) (*service.Account, *service.Account, error) {
	// No cached authorization: the selected account, its parent, pause flags,
	// links, policy and registration revisions still come from a fresh primary
	// statement. Session affinity is only meaningful for a managed OpenAI
	// parent. Do not split that decision across snapshots: refresh the entire
	// original projection, including the caller's own pin, if policy is managed.
	projection := func(keyID int64, session string) predicate.Account {
		return func(s *entsql.Selector) {
			if snapshot != nil {
				projectTurnAuth(s, id, keyID, session)
			}
			dialect := entsql.Dialect(s.Dialect())
			target := dialect.Table(dbaccount.Table).As("target")
			ids := dialect.SelectExpr(entsql.Raw("unnest(ARRAY[target.id, target.parent_account_id])")).
				From(target).Where(entsql.And(entsql.EQ(target.C(dbaccount.FieldID), id), entsql.IsNull(target.C(dbaccount.FieldDeletedAt))))
			s.Where(entsql.In(s.C(dbaccount.FieldID), ids))
		}
	}
	var entities []*dbent.Account
	var err error
	if snapshot == nil {
		entities, err = r.readFreshRouteSnapshot(ctx, freshRouteSnapshotKey{kind: "openai-turn-membership", id: id}, projection(0, ""), nil)
	} else if !r.canShareFreshAuthority(ctx) {
		entities, err = r.readRouteEntities(ctx, projection(apiKeyID, sessionHash), nil)
	} else {
		entities, err = r.readFreshRouteSnapshot(ctx, freshRouteSnapshotKey{kind: "openai-turn", id: id}, projection(0, ""), nil)
		if err == nil && sessionHash != "" {
			for _, m := range entities {
				if m.ID != id {
					continue
				}
				v, _ := m.Value(routeAuthManaged)
				// An unprojected or unknown policy is not evidence for sharing a
				// caller-specific authorization decision. Use the original read.
				if managed, valid := v.(bool); !valid || managed {
					entities, err = r.readRouteEntities(ctx, projection(apiKeyID, sessionHash), nil)
				}
				break
			}
		}
	}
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
	if snapshot != nil {
		snapshot.RequiresIndependentPauseCheck, err = routeNeedsIndependentPauseCheck(selected, r.routeReadUsesTransaction(ctx))
		if err != nil {
			return nil, nil, err
		}
		// Missing projections cannot attest policy. Older readers must still
		// perform the independent lookup, including for credential shadows.
		value, _ := selected.Value(routeAuthManaged)
		snapshot.AuthPolicyManaged, snapshot.AuthPolicyProjected = value.(bool)
		if snapshot.AuthPolicyManaged && a.IsOpenAI() && !a.IsShadow() {
			if sessionHash != "" {
				pin, err := selected.Value(routeAuthAffinity)
				if err != nil {
					return nil, nil, err
				}
				switch id := pin.(type) {
				case string:
					snapshot.PinnedAuthConnectionID = id
				case []byte:
					snapshot.PinnedAuthConnectionID = string(id)
				}
				snapshot.AffinityAttested = snapshot.PinnedAuthConnectionID != ""
			}
			var tuples []authConnectionTuple
			if err := routeJSON(selected, routeAuthConnections, &tuples); err != nil {
				return nil, nil, err
			}
			snapshot.AuthConnections = make([]*service.OpenAIAuthConnection, 0, len(tuples))
			for _, tuple := range tuples {
				c, err := scanAuthConnection(tuple)
				if err != nil {
					return nil, nil, err
				}
				if c.AccountID != a.ID {
					return nil, nil, service.ErrAccountNotFound
				}
				snapshot.AuthConnections = append(snapshot.AuthConnections, c)
			}
		}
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
