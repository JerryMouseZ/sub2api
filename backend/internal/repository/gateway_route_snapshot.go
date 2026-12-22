package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	dbgroup "github.com/Wei-Shaw/sub2api/ent/group"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

// Only pass IDs from the observer-scoped account query in the same transaction.
// One row per account, even with many memberships. The proxy selection must
// observe soft deletion, and a missing monitor never clears an independent AI
// pause. No credentials or scheduling decision are cached across requests.
const gatewayRouteStateSQL = `
SELECT a.id,
       EXISTS (SELECT 1 FROM account_performance_monitors m WHERE m.account_id=a.id AND m.paused)
       OR EXISTS (SELECT 1 FROM ai_ops_controls c WHERE c.account_id=a.id AND c.ai_paused),
       (SELECT json_agg(b ORDER BY b.priority,b.group_id)
          FROM account_groups b WHERE b.account_id=a.id),
       row_to_json(p), origin.name
  FROM accounts a
  LEFT JOIN proxies p ON p.id=a.proxy_id AND p.deleted_at IS NULL
  LEFT JOIN proxies origin ON origin.id=a.proxy_fallback_origin_id AND origin.deleted_at IS NULL
 WHERE a.id=ANY($1) AND a.deleted_at IS NULL`

// readGatewayRouteState enriches only objects owned by this query. Callers
// discard the entire result on any read/decode error. Ordering stays identical
// to the original selection even when Postgres returns rows in a different order.
func readGatewayRouteState(ctx context.Context, db sqlExecutor, accounts []service.Account) error {
	if len(accounts) == 0 {
		return nil
	}
	byID := make(map[int64]*service.Account, len(accounts))
	ids := make([]int64, 0, len(accounts))
	for i := range accounts {
		a := &accounts[i]
		ids = append(ids, a.ID)
		byID[a.ID] = a
	}
	read, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	rows, err := db.QueryContext(read, gatewayRouteStateSQL, pq.Array(ids))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var paused bool
		var groups, proxy []byte
		var origin sql.NullString
		if err := rows.Scan(&id, &paused, &groups, &proxy, &origin); err != nil {
			return err
		}
		a := byID[id]
		if a == nil {
			return service.ErrAccountNotFound
		}
		delete(byID, id)
		a.PerformancePaused = paused
		if len(proxy) > 0 {
			var m dbent.Proxy
			if err := json.Unmarshal(proxy, &m); err != nil {
				return fmt.Errorf("decode gateway proxy: %w", err)
			}
			if a.ProxyID == nil || *a.ProxyID != m.ID {
				return service.ErrAccountNotFound
			}
			a.Proxy = proxyEntityToService(&m)
		}
		a.GuardInitialProxy()
		if origin.Valid {
			a.ProxyFallbackOriginName = &origin.String
		}
		if len(groups) == 0 {
			continue
		}
		var links []dbent.AccountGroup
		if err := json.Unmarshal(groups, &links); err != nil {
			return fmt.Errorf("decode gateway memberships: %w", err)
		}
		a.GroupIDs = make([]int64, 0, len(links))
		a.AccountGroups = make([]service.AccountGroup, 0, len(links))
		for _, link := range links {
			if link.AccountID != a.ID || link.GroupID <= 0 {
				return service.ErrGatewayAccountGroup
			}
			a.GroupIDs = append(a.GroupIDs, link.GroupID)
			a.AccountGroups = append(a.AccountGroups, service.AccountGroup{
				AccountID: a.ID, GroupID: link.GroupID, Priority: link.Priority,
				CreatedAt: link.CreatedAt, AllowedModels: service.NormalizeGroupAllowedModels(link.AllowedModels),
			})
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(byID) != 0 {
		return service.ErrAccountNotFound
	}
	return nil
}

// The candidate path already loaded the requested group in this snapshot.
// The single-account path must read it even if membership was just removed,
// so the final admission logic can reject the removed binding normally.
func (r *accountRepository) loadGatewayAccounts(ctx context.Context, entities []*dbent.Account, groupID int64, known *service.Group) ([]service.Account, *service.Group, error) {
	accounts := make([]service.Account, len(entities))
	for i, m := range entities {
		if m == nil || m.DeletedAt != nil {
			return nil, nil, service.ErrAccountNotFound
		}
		accounts[i] = *accountEntityToService(m)
	}
	if err := readGatewayRouteState(ctx, r.client, accounts); err != nil {
		return nil, nil, err
	}
	var needed []int64
	if known == nil {
		needed = append(needed, groupID)
	}
	for i := range accounts {
		for _, id := range accounts[i].GroupIDs {
			if known == nil || known.ID != id {
				needed = append(needed, id)
			}
		}
	}
	groups, err := r.loadGroups(ctx, needed, dbgroup.DeletedAtIsNil())
	if err != nil {
		return nil, nil, err
	}
	if known != nil {
		groups[known.ID] = known
	}
	live := groups[groupID]
	if live == nil {
		return nil, nil, service.ErrGroupNotFound
	}
	for i := range accounts {
		a := &accounts[i]
		for j := range a.AccountGroups {
			binding := &a.AccountGroups[j]
			binding.Group = groups[binding.GroupID]
			if binding.Group != nil {
				a.Groups = append(a.Groups, binding.Group)
			}
		}
	}
	return accounts, live, nil
}
