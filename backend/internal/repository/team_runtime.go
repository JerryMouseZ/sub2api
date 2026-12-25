package repository

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

func (r *apiKeyRepository) createTeamAPIKey(ctx context.Context, key *service.APIKey) error {
	tx, err := r.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	tc := tx.Client()
	rows, err := tc.QueryContext(ctx, `SELECT t.max_api_keys,t.allow_member_key_creation,m.role,m.allowed_group_ids,m.id FROM teams t JOIN team_members m ON m.team_id=t.id AND m.user_id=$2 AND m.status='active' AND m.deleted_at IS NULL JOIN users u ON u.id=m.user_id AND u.deleted_at IS NULL AND u.status='active' WHERE t.id=$1 AND t.status='active' AND t.deleted_at IS NULL AND t.subsite_id IS NOT DISTINCT FROM u.subsite_id FOR UPDATE OF t,m`, *key.TeamID, key.UserID)
	if err != nil {
		return err
	}
	var limit int
	var allow bool
	var role string
	var allowedGroups []int64
	var memberID int64
	if !rows.Next() {
		_ = rows.Close()
		return service.ErrTeamForbidden
	}
	err = rows.Scan(&limit, &allow, &role, pq.Array(&allowedGroups), &memberID)
	_ = rows.Close()
	if err != nil {
		return err
	}
	if !service.TeamGroupsAllowed(allowedGroups, key.ConfiguredGroupIDs()) {
		return service.ErrTeamForbidden
	}
	claimID := service.TeamClaimID(ctx)
	if role == service.TeamRoleMember && !allow && claimID == 0 {
		return service.ErrTeamForbidden
	}
	var count int
	cr, err := tc.QueryContext(ctx, "SELECT count(*) FROM api_keys WHERE team_id=$1 AND deleted_at IS NULL", *key.TeamID)
	if err != nil {
		return err
	}
	if !cr.Next() {
		_ = cr.Close()
		return service.ErrServiceUnavailable
	}
	err = cr.Scan(&count)
	_ = cr.Close()
	if err != nil {
		return err
	}
	if count >= limit {
		return service.ErrTeamLimitReached
	}
	saved, err := tc.APIKey.Create().SetUserID(key.UserID).SetTeamID(*key.TeamID).SetKey(key.Key).SetName(key.Name).SetStatus(key.Status).SetNillableGroupID(key.GroupID).SetQuota(key.Quota).SetConcurrencyLimit(key.ConcurrencyLimit).SetRateLimit5h(key.RateLimit5h).SetRateLimit1d(key.RateLimit1d).SetRateLimit7d(key.RateLimit7d).SetIPWhitelist(key.IPWhitelist).SetIPBlacklist(key.IPBlacklist).SetNillableExpiresAt(key.ExpiresAt).Save(ctx)
	if err != nil {
		return err
	}
	key.ID = saved.ID
	key.CreatedAt = saved.CreatedAt
	key.UpdatedAt = saved.UpdatedAt
	key.AllowLongContext = saved.AllowLongContext
	if len(key.GroupIDs) > 1 {
		if err = r.replaceExtraGroups(dbent.NewTxContext(ctx, tx), key); err != nil {
			return err
		}
	}
	if claimID != 0 {
		if len(key.ConfiguredGroupIDs()) != 1 || key.GroupID == nil {
			return service.ErrTeamForbidden
		}
		// This compare-and-set shares the Ent transaction with the secret hash.
		// Any claim conflict rolls back the newly inserted key as well.
		result, err := tc.ExecContext(ctx, `UPDATE team_access_requests SET status='claimed',key_id=$1,closed_at=now()
			WHERE id=$2 AND team_id=$3 AND member_id=$4 AND group_id=$5 AND kind='key'
			AND status='approved' AND expires_at>now() AND reviewer_id<>$6`, saved.ID, claimID, *key.TeamID, memberID, *key.GroupID, key.UserID)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count != 1 {
			return service.ErrTeamAccessUnavailable
		}
	}
	action := "key_created"
	if claimID != 0 {
		action = "key_claimed"
	}
	if err := writeTeamActivity(ctx, tc, *key.TeamID, key.UserID, action, key.UserID, key.ID, service.TeamEventDetails{GroupIDs: &key.GroupIDs}); err != nil {
		return err
	}
	return tx.Commit()
}
func (r *teamRepository) TeamBalance(ctx context.Context, id int64) (float64, error) {
	return r.GetTeamEffectiveBalance(ctx, id)
}
func (r *teamRepository) BeginRequest(ctx context.Context, id, user, key int64, lease string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var balance, used, limit, daily, dailyLimit, monthly, monthlyLimit float64
	err = tx.QueryRowContext(ctx, `SELECT t.balance,team_quota_used(m.quota_period,m.quota_month_start,m.quota_used),m.quota_limit,
 CASE WHEN t.daily_window_start>=date_trunc('day',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' THEN t.daily_usage_usd ELSE 0 END,COALESCE(t.daily_limit_usd,0),
 CASE WHEN t.monthly_window_start>=date_trunc('month',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' THEN t.monthly_usage_usd ELSE 0 END,COALESCE(t.monthly_limit_usd,0)
 FROM teams t JOIN team_members m ON m.team_id=t.id AND m.user_id=$2 AND m.status='active' AND m.deleted_at IS NULL JOIN api_keys k ON k.team_id=t.id AND k.user_id=m.user_id AND k.id=$3 AND k.status='active' AND k.deleted_at IS NULL
 WHERE t.id=$1 AND t.status='active' AND t.deleted_at IS NULL `+teamAllowedKeySQL+` FOR UPDATE OF t,m`, id, user, key).Scan(&balance, &used, &limit, &daily, &dailyLimit, &monthly, &monthlyLimit)
	if errors.Is(err, sql.ErrNoRows) {
		return service.ErrTeamForbidden
	}
	if err != nil {
		return err
	}
	if balance <= 0 {
		return service.ErrTeamInsufficientBalance
	}
	if limit > 0 && used >= limit || dailyLimit > 0 && daily >= dailyLimit || monthlyLimit > 0 && monthly >= monthlyLimit {
		return service.ErrAPIKeyQuotaExhausted
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO team_request_leases(id,team_id,user_id,api_key_id) VALUES($1,$2,$3,$4)", lease, id, user, key)
	if err != nil {
		return err
	}
	return tx.Commit()
}
func (r *teamRepository) EndRequest(ctx context.Context, id string) error {
	_, err := r.db.ExecContext(ctx, "DELETE FROM team_request_leases WHERE id=$1", id)
	return err
}

func applyTeamBilling(ctx context.Context, tx *sql.Tx, c *service.UsageBillingCommand, result *service.UsageBillingApplyResult) error {
	if c.TeamID == nil {
		return nil
	}
	var team int64
	// Scope is persisted and immutable; stale member status cannot redirect a completed debit.
	if err := tx.QueryRowContext(ctx, "SELECT team_id FROM api_keys WHERE id=$1 AND user_id=$2", c.APIKeyID, c.UserID).Scan(&team); err != nil {
		return err
	}
	if team != *c.TeamID || c.SubscriptionCost != 0 {
		return service.ErrUsageBillingRequestConflict
	}
	amount := c.BalanceCost
	var balance float64
	err := tx.QueryRowContext(ctx, `UPDATE teams SET balance=balance-$2,
 daily_usage_usd=(CASE WHEN daily_window_start>=date_trunc('day',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' THEN daily_usage_usd ELSE 0 END)+$2,
 monthly_usage_usd=(CASE WHEN monthly_window_start>=date_trunc('month',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' THEN monthly_usage_usd ELSE 0 END)+$2,
 daily_window_start=date_trunc('day',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC', monthly_window_start=date_trunc('month',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC',updated_at=now()
 WHERE id=$1 RETURNING balance`, team, amount).Scan(&balance)
	if err != nil {
		return err
	}
	result.NewBalance = &balance
	result.BalanceOverdrafted = balance < 0
	_, err = tx.ExecContext(ctx, "UPDATE team_members SET quota_used=team_quota_used(quota_period,quota_month_start,quota_used)+$3,quota_month_start=team_current_month(),updated_at=now() WHERE team_id=$1 AND user_id=$2 AND deleted_at IS NULL", team, c.UserID, amount)
	if err != nil {
		return err
	}
	at := c.PlatformUsageAt
	if at.IsZero() {
		at = time.Now().UTC()
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO team_usage_daily(team_id,user_id,bucket_date,requests,input_tokens,output_tokens,cache_tokens,total_cost,actual_cost) VALUES($1,$2,$3,1,$4,$5,$6,$7,$7)
 ON CONFLICT(team_id,user_id,bucket_date) DO UPDATE SET requests=team_usage_daily.requests+1,input_tokens=team_usage_daily.input_tokens+excluded.input_tokens,output_tokens=team_usage_daily.output_tokens+excluded.output_tokens,cache_tokens=team_usage_daily.cache_tokens+excluded.cache_tokens,total_cost=team_usage_daily.total_cost+excluded.total_cost,actual_cost=team_usage_daily.actual_cost+excluded.actual_cost,updated_at=now()`, team, c.UserID, at.UTC().Format("2006-01-02"), c.InputTokens, c.OutputTokens, c.CacheCreationTokens+c.CacheReadTokens, amount)
	return err
}

func hasTeamBilling(cmds []*service.UsageBillingCommand) bool {
	for _, c := range cmds {
		if c != nil && c.TeamID != nil {
			return true
		}
	}
	return false
}

func (r *apiKeyRepository) RotateTeamCredential(ctx context.Context, teamID, actor, keyID int64, stored string) error {
	return r.withTeamKeyMutation(ctx, teamID, actor, keyID, "key_rotated", nil, func(ctx context.Context, tc *dbent.Client) error {
		result, err := tc.ExecContext(ctx, `UPDATE api_keys SET key=$2,updated_at=now() WHERE id=$1 AND deleted_at IS NULL`, keyID, stored)
		return subsiteAffected(result, err)
	})
}

// Check the current membership and self-service switch under the same locks as
// the key change. A failed edit, deletion or rotation must not leave an event.
func (r *apiKeyRepository) withTeamKeyMutation(ctx context.Context, team, actor, key int64, action string, bindings []int64, mutate func(context.Context, *dbent.Client) error) error {
	tx, err := r.client.Tx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	tc := tx.Client()
	rows, err := tc.QueryContext(ctx, `SELECT k.user_id,holder.allowed_group_ids,holder.status
		FROM teams t JOIN team_members m ON m.team_id=t.id AND m.user_id=$2
		JOIN api_keys k ON k.team_id=t.id AND k.id=$3 AND k.deleted_at IS NULL
		LEFT JOIN team_members holder ON holder.team_id=t.id AND holder.user_id=k.user_id AND holder.deleted_at IS NULL
		WHERE t.id=$1 AND t.deleted_at IS NULL AND t.status='active' AND m.deleted_at IS NULL AND m.status='active'
		AND (m.role IN ('owner','admin') OR (k.user_id=$2 AND t.allow_member_key_creation)) FOR UPDATE OF t,m,k`, team, actor, key)
	if err != nil {
		return err
	}
	if !rows.Next() {
		_ = rows.Close()
		if err = rows.Err(); err != nil {
			return err
		}
		return service.ErrTeamForbidden
	}
	var user int64
	var groups []int64
	var status sql.NullString
	err = rows.Scan(&user, pq.Array(&groups), &status)
	_ = rows.Close()
	if err != nil {
		return err
	}
	if action != "key_deleted" && (status.String != service.TeamMemberStatusActive || bindings != nil && !service.TeamGroupsAllowed(groups, bindings)) {
		return service.ErrTeamForbidden
	}
	if err = mutate(dbent.NewTxContext(ctx, tx), tc); err != nil {
		return err
	}
	details := service.TeamEventDetails{}
	if bindings != nil {
		details.GroupIDs = &bindings
	}
	if err = writeTeamActivity(ctx, tc, team, actor, action, user, key, details); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *teamRepository) ReserveRequest(ctx context.Context, lease string, amount float64) error {
	if amount < 0 || math.IsNaN(amount) || math.IsInf(amount, 0) {
		return service.ErrTeamInvalidAmount
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var team, user, key int64
	// Lock the wallet first. The following statement sees the latest policy,
	// holds and reservations even when we waited for another writer to commit.
	err = tx.QueryRowContext(ctx, `SELECT l.team_id,l.user_id,l.api_key_id
		FROM team_request_leases l JOIN teams t ON t.id=l.team_id
		WHERE l.id=$1 FOR UPDATE OF t`, lease).Scan(&team, &user, &key)
	if err != nil {
		return err
	}
	if err = checkTeamReservation(ctx, tx, team, user, key, lease, amount); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE team_request_leases SET reserved_amount=$2
		WHERE id=$1 AND team_id=$3 AND user_id=$4 AND api_key_id=$5`, lease, amount, team, user, key)
	if err = subsiteAffected(result, err); err != nil {
		return err
	}
	return tx.Commit()
}

func (*teamRepository) PersonalLeaseChecksTeamsSetting() bool { return true }

// Hold the same user lock that serializes deposits until the insert commits.
const personalLeaseInsert = `WITH eligible_user AS (
		SELECT u.id FROM users u
		WHERE u.id=$2 AND u.deleted_at IS NULL AND u.status='active'
		  AND EXISTS (SELECT 1 FROM settings WHERE key='teams_enabled' AND value='true')
		  AND EXISTS (SELECT 1 FROM team_members m WHERE m.user_id=u.id AND m.status='active' AND m.deleted_at IS NULL)
		FOR NO KEY UPDATE OF u
	)
	INSERT INTO personal_transfer_leases
		(id,user_id,funding_state,origin_api_key_id,origin_client_request_id,origin_turn)
	`

const personalLeaseSingle = personalLeaseInsert + `SELECT $1,id,'active',NULLIF($3::bigint,0),$4,NULLIF($5::integer,0) FROM eligible_user`

const personalLeaseBatch = personalLeaseInsert + `SELECT l.lease_id,u.id,'active',NULLIF(l.key_id,0),NULLIF(l.trace,'')::uuid,NULLIF(l.turn,0)
	FROM eligible_user u
	CROSS JOIN unnest($1::text[],$3::bigint[],$4::text[],$5::integer[]) AS l(lease_id,key_id,trace,turn)`

const personalLeaseBatchLimit = 256

type personalLeaseCall struct {
	ctx      context.Context
	id       string
	origin   service.PersonalLeaseOrigin
	done     chan struct{}
	acquired bool
	err      error
}

func (r *teamRepository) BeginPersonalTransferLease(ctx context.Context, user int64, id string, origin service.PersonalLeaseOrigin) (bool, error) {
	if tx := dbent.TxFromContext(ctx); tx != nil {
		result, err := tx.ExecContext(ctx, personalLeaseSingle, id, user, origin.APIKeyID, origin.ClientRequestID, origin.Turn)
		ok, err := personalLeaseInserted(result, err, 1)
		return finishPersonalLease(ctx, tx, id, ok, err)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	// Only the repository's *sql.DB participates. The first caller allocates
	// no waiter and runs the original statement immediately.
	r.leaseMu.Lock()
	queue, running := r.leaseQueue[user]
	if running {
		call := &personalLeaseCall{ctx: ctx, id: id, origin: origin, done: make(chan struct{})}
		r.leaseQueue[user] = append(queue, call)
		r.leaseMu.Unlock()
		return r.waitPersonalLease(user, call)
	}
	if r.leaseQueue == nil {
		r.leaseQueue = make(map[int64][]*personalLeaseCall)
	}
	r.leaseQueue[user] = nil
	r.leaseMu.Unlock()

	ok, err := r.insertPersonalLease(ctx, user, id, origin)
	if batch := r.takePersonalLeases(user); len(batch) > 0 {
		go r.drainPersonalLeases(user, batch)
	}
	return finishPersonalLease(ctx, r.db, id, ok, err)
}

func (r *teamRepository) insertPersonalLease(ctx context.Context, user int64, id string, origin service.PersonalLeaseOrigin) (bool, error) {
	result, err := r.db.ExecContext(ctx, personalLeaseSingle, id, user, origin.APIKeyID, origin.ClientRequestID, origin.Turn)
	return personalLeaseInserted(result, err, 1)
}

func personalLeaseInserted(result sql.Result, err error, count int) (bool, error) {
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err != nil || n == 0 {
		return false, err
	}
	if n != int64(count) {
		return false, errors.New("unexpected personal transfer lease insert count")
	}
	return true, nil
}

func (r *teamRepository) waitPersonalLease(user int64, call *personalLeaseCall) (bool, error) {
	select {
	case <-call.done:
	case <-call.ctx.Done():
		r.leaseMu.Lock()
		queue := r.leaseQueue[user]
		if i := slices.Index(queue, call); i >= 0 {
			r.leaseQueue[user] = slices.Delete(queue, i, i+1)
			r.leaseMu.Unlock()
			return false, call.ctx.Err()
		}
		r.leaseMu.Unlock()
		// Already sealed. Wait for a definitive result before deleting a lease.
		<-call.done
	}
	return finishPersonalLease(call.ctx, r.db, call.id, call.acquired, call.err)
}

// Detach before starting SQL. Later arrivals can only join a future statement.
func (r *teamRepository) takePersonalLeases(user int64) []*personalLeaseCall {
	r.leaseMu.Lock()
	defer r.leaseMu.Unlock()
	queue := r.leaseQueue[user]
	if len(queue) == 0 {
		delete(r.leaseQueue, user)
		return nil
	}
	n := min(len(queue), personalLeaseBatchLimit)
	r.leaseQueue[user] = queue[n:]
	return queue[:n:n]
}

func (r *teamRepository) drainPersonalLeases(user int64, batch []*personalLeaseCall) {
	for len(batch) > 0 {
		batch = slices.DeleteFunc(batch, func(c *personalLeaseCall) bool {
			if c.ctx.Err() == nil {
				return false
			}
			close(c.done)
			return true
		})
		if len(batch) == 0 {
			batch = r.takePersonalLeases(user)
			continue
		}
		// No individual request may cancel another caller's insert.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		ok, err := r.insertPersonalLeaseBatch(ctx, user, batch)
		cancel()
		if err != nil {
			// Ambiguous insert outcome (e.g. lost response after PG commit):
			// reconcile by deleting the exact generated lease IDs for this cohort
			// under a bounded independent context so no orphaned leases remain.
			ids := make([]string, len(batch))
			for i, c := range batch {
				ids[i] = c.id
			}
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, _ = r.db.ExecContext(cleanCtx, `DELETE FROM personal_transfer_leases WHERE user_id=$1 AND id=ANY($2::text[])`, user, pq.Array(ids))
			cleanCancel()
		}
		next := r.takePersonalLeases(user)
		for _, c := range batch {
			c.acquired, c.err = ok, err
			close(c.done)
		}
		clear(batch)
		batch = next
	}
}

func (r *teamRepository) insertPersonalLeaseBatch(ctx context.Context, user int64, batch []*personalLeaseCall) (bool, error) {
	if len(batch) == 1 {
		return r.insertPersonalLease(ctx, user, batch[0].id, batch[0].origin)
	}
	ids, traces := make([]string, len(batch)), make([]string, len(batch))
	keys, turns := make([]int64, len(batch)), make([]int64, len(batch))
	for i, c := range batch {
		ids[i], keys[i], turns[i] = c.id, c.origin.APIKeyID, int64(c.origin.Turn)
		if trace := c.origin.ClientRequestID; trace != nil {
			traces[i] = trace.String()
		}
	}
	result, err := r.db.ExecContext(ctx, personalLeaseBatch, pq.Array(ids), user, pq.Array(keys), pq.Array(traces), pq.Array(turns))
	return personalLeaseInserted(result, err, len(batch))
}

const personalLeaseDelete = "DELETE FROM personal_transfer_leases WHERE id=$1"

func finishPersonalLease(ctx context.Context, exec teamActivityExecutor, id string, acquired bool, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	canceled := ctx.Err()
	if canceled == nil {
		return acquired, nil
	}
	if !acquired {
		return false, canceled
	}
	// No TeamRequest will be handed to the service. Use its bounded,
	// idempotent release policy here for a confirmed insert.
	for _, delay := range []time.Duration{0, 50 * time.Millisecond, 200 * time.Millisecond} {
		time.Sleep(delay)
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 1500*time.Millisecond)
		_, err = exec.ExecContext(cleanup, personalLeaseDelete, id)
		cancel()
		if err == nil {
			return false, canceled
		}
	}
	return false, errors.Join(canceled, err)
}

func (r *teamRepository) EndPersonalTransferLease(ctx context.Context, id string) error {
	_, err := r.db.ExecContext(ctx, personalLeaseDelete, id)
	return err
}
