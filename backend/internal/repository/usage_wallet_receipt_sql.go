package repository

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

// The canonical projection after the generated ID has exactly the same order
// as prepareUsageLogInsert and its type table. A 64-row cohort therefore
// sends 70 bound arrays rather than 4,480 separately parsed SQL parameters.
var walletUsageArrayInsertSQL = func() string {
	casts := make([]string, len(usageLogInsertArgTypes))
	for i, typ := range usageLogInsertArgTypes {
		casts[i] = "$" + strconv.Itoa(i+1) + "::" + typ + "[]"
	}
	return "INSERT INTO usage_logs (" + strings.TrimPrefix(usageLogSelectColumns, "id, ") +
		") SELECT * FROM unnest(" + strings.Join(casts, ",") + ") " +
		"ON CONFLICT (request_id,api_key_id) DO NOTHING RETURNING request_id,api_key_id,id,created_at"
}()

func walletUsageArrayArgs(prepared []usageLogInsertPrepared) ([]any, error) {
	for _, r := range prepared {
		if len(r.args) != len(usageLogInsertArgTypes) {
			return nil, fmt.Errorf("incorrect wallet usage row width %d", len(r.args))
		}
	}
	col := make([]any, len(prepared))
	args := make([]any, len(usageLogInsertArgTypes))
	for i := range args {
		for j := range prepared {
			col[j] = prepared[j].args[i]
		}
		// Valuer converts nullable numbers, times, JSON and text using the
		// same lib/pq scalar formatting/quoting as the driver. Materialize the
		// value now: col is reused and must not escape into a lazy Array().
		v, err := pq.Array(col).Value()
		if err != nil {
			return nil, err
		}
		args[i] = v
	}
	return args, nil
}

// Preserve the per-request API key and account effects. Every receipt in this
// atomic, single-wallet transaction can consult the same *fresh* platform
// quota snapshot; a missing platform is unlimited only for this transaction.
// No admission result or lock survives commit.
func applyWalletReceiptQuotas(ctx context.Context, tx *sql.Tx, user int64, cmds []*service.UsageBillingCommand, applied []bool, outcomes []service.UsageBillingBatchOutcome) error {
	if err := applyUsageBillingBatchAPIKeys(ctx, tx, cmds, applied, outcomes); err != nil {
		return err
	}
	if err := applyUsageBillingBatchAccountQuotas(ctx, tx, cmds, applied, outcomes); err != nil {
		return err
	}
	needed := false
	for i, c := range cmds {
		if !applied[i] || !(c.PlatformQuotaCost > 0) || c.PlatformQuotaPlatform == "" {
			continue
		}
		if c.UserID != user || !domain.IsConcretePlatform(c.PlatformQuotaPlatform) || c.PlatformUsageAt.IsZero() {
			return errWalletSingles // keep a malformed row isolated from valid neighbors
		}
		needed = true
	}
	if !needed {
		return nil
	}
	// Keep the admin writer lock order. After a wait under READ COMMITTED,
	// take a new statement snapshot to include rows replaced by that writer.
	if _, err := tx.ExecContext(ctx, lockActivePlatformQuotasSQL, user); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT id,platform FROM user_platform_quotas
		WHERE user_id=$1 AND deleted_at IS NULL
		AND (daily_limit_usd IS NOT NULL OR weekly_limit_usd IS NOT NULL OR monthly_limit_usd IS NOT NULL)
		ORDER BY id FOR UPDATE`, user)
	if err != nil {
		return err
	}
	limited := map[string]int64{}
	for rows.Next() {
		var id int64
		var platform string
		if err := rows.Scan(&id, &platform); err != nil {
			_ = rows.Close()
			return err
		}
		limited[platform] = id
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for i, c := range cmds {
		if !applied[i] || !(c.PlatformQuotaCost > 0) || c.PlatformQuotaPlatform == "" {
			continue
		}
		if id, ok := limited[c.PlatformQuotaPlatform]; ok {
			// Effective windows and exact NUMERIC increments stay per command:
			// out-of-order usage, manual resets and monthly anchors are retained.
			if err := incrementLockedUsageBillingPlatformQuota(ctx, tx, id, c); err != nil {
				return err
			}
		}
		outcomes[i].Result.PlatformQuotaApplied = true
	}
	return nil
}
