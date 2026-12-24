package repository

import (
	"context"
	"database/sql"
	"errors"

	"github.com/shopspring/decimal"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// GetAgentBillingTerms captures prices at API-key admission. The request carries
// this immutable snapshot through forwarding and settlement, so later edits do
// not change an in-flight request.
func (r *userGroupRateRepository) GetAgentBillingTerms(ctx context.Context, userID, groupID int64) (*service.AgentBillingSnapshot, error) {
	// A missing price means ordinary billing only for a main-site user.
	// Keep the branches exclusive even if a subsite customer has an inviter.
	var terms service.AgentBillingSnapshot
	var agentID sql.NullInt64
	err := r.db.QueryRowContext(ctx, `
		SELECT u.subsite_id, price.agent_id, COALESCE(price.purchase,0),
		       COALESCE(price.sale,0), COALESCE(price.customer_rate,0)
		FROM users u
		LEFT JOIN LATERAL (
			SELECT s.owner_user_id, sg.purchase_multiplier, sg.sell_multiplier, g.rate_multiplier
			FROM subsites s
			JOIN subsite_groups sg ON sg.subsite_id=s.id AND sg.group_id=$2 AND sg.enabled
			JOIN groups g ON g.id=sg.group_id AND g.deleted_at IS NULL AND g.status='active'
			JOIN users owner ON owner.id=s.owner_user_id AND owner.status='active' AND owner.deleted_at IS NULL
			WHERE s.id=u.subsite_id AND s.status='active'
			  AND EXISTS (SELECT 1 FROM settings WHERE key='subsites_enabled' AND value='true')

			UNION ALL

			SELECT a.user_id, agr.purchase_multiplier::double precision, agr.sell_multiplier::double precision,
			       COALESCE(personal.rate_multiplier,g.rate_multiplier)::double precision
			FROM user_affiliates invitee
			JOIN user_affiliates a ON a.user_id=invitee.inviter_id AND a.is_agent
			JOIN users agent ON agent.id=a.user_id AND agent.deleted_at IS NULL AND agent.status='active'
			JOIN agent_group_rates agr ON agr.agent_user_id=a.user_id AND agr.group_id=$2 AND agr.enabled
			JOIN groups g ON g.id=agr.group_id AND g.deleted_at IS NULL AND g.subscription_type='standard'
			LEFT JOIN user_group_rate_multipliers personal ON personal.user_id=u.id AND personal.group_id=g.id AND personal.rate_multiplier IS NOT NULL
			WHERE u.subsite_id IS NULL AND invitee.user_id=u.id AND invitee.user_id<>a.user_id
			  AND EXISTS (SELECT 1 FROM settings WHERE key='agent_reseller_enabled' AND value='true')
		) AS price(agent_id,purchase,sale,customer_rate) ON true
		WHERE u.id=$1 AND u.deleted_at IS NULL
	`, userID, groupID).Scan(&terms.SubsiteID, &agentID, &terms.PurchaseMultiplier, &terms.SellMultiplier, &terms.CustomerRateMultiplier)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, service.ErrUserNotFound.WithCause(err)
	}
	if err != nil {
		return nil, err
	}
	if !agentID.Valid {
		if terms.SubsiteID != nil {
			return nil, service.ErrSubsiteForbidden
		}
		return nil, nil
	}
	terms.AgentUserID = agentID.Int64
	terms.GroupID = groupID
	return &terms, nil
}

func (r *userGroupRateRepository) GetAgentSellingMultipliers(ctx context.Context, userID int64) (map[int64]float64, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT agr.group_id,agr.sell_multiplier::double precision FROM user_affiliates ua
 JOIN user_affiliates a ON a.user_id=ua.inviter_id AND a.is_agent
 JOIN users agent ON agent.id=a.user_id AND agent.deleted_at IS NULL AND agent.status='active'
 JOIN agent_group_rates agr ON agr.agent_user_id=a.user_id AND agr.enabled
 JOIN groups g ON g.id=agr.group_id AND g.deleted_at IS NULL AND g.subscription_type='standard'
 WHERE ua.user_id=$1 AND ua.user_id<>a.user_id
 AND EXISTS(SELECT 1 FROM settings WHERE key='agent_reseller_enabled' AND value='true')`, userID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[int64]float64{}
	for rows.Next() {
		var id int64
		var rate float64
		if err := rows.Scan(&id, &rate); err != nil {
			return nil, err
		}
		out[id] = rate
	}
	return out, rows.Err()
}

// This is called only after the deduplicated debit was applied in this tx.
// There is deliberately no trigger on usage_logs: a usage log is not proof of payment.
func insertAgentSettlement(ctx context.Context, tx *sql.Tx, cmd *service.UsageBillingCommand) error {
	s := cmd.AgentPricing
	if s == nil {
		return nil
	}
	if cmd.BalanceCost != s.CustomerCost || cmd.SubscriptionCost != 0 || s.AgentUserID <= 0 || s.GroupID <= 0 ||
		!decimal.NewFromFloat(s.PurchaseAmount).Add(decimal.NewFromFloat(s.CommissionAmount)).Equal(decimal.NewFromFloat(s.CustomerCost)) {
		return service.ErrUsageBillingRequestConflict
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO agent_usage_settlements(request_id,api_key_id,user_id,agent_user_id,group_id,
 actual_cost,purchase_multiplier,sell_multiplier,base_cost,purchase_amount,commission_amount,subsite_id)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`, cmd.RequestID, cmd.APIKeyID, cmd.UserID, s.AgentUserID, s.GroupID,
		s.CustomerCost, s.PurchaseMultiplier, s.SellMultiplier, s.BaseCost, s.PurchaseAmount, s.CommissionAmount, s.SubsiteID)
	return err
}
