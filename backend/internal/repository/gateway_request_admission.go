package repository

import (
	"context"
	"database/sql"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	dbaccount "github.com/Wei-Shaw/sub2api/ent/account"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

var _ service.GatewayRequestAccountReader = (*accountRepository)(nil)

func (r *accountRepository) GatewayRequestAccount(ctx context.Context, accountID, groupID int64) (*service.Account, *service.Group, error) {
	return withGatewayReadSnapshot(ctx, r, func(ctx context.Context, reader *accountRepository) (*service.Account, *service.Group, error) {
		return reader.gatewayRequestAccount(ctx, accountID, groupID)
	})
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

func (r *accountRepository) gatewayRequestAccount(ctx context.Context, accountID, groupID int64) (*service.Account, *service.Group, error) {
	m, err := observerAccountQuery(ctx, r.client.Account.Query()).Where(dbaccount.IDEQ(accountID)).Only(ctx)
	if err != nil {
		return nil, nil, translatePersistenceError(err, service.ErrAccountNotFound, nil)
	}
	accounts, group, err := r.loadGatewayAccounts(ctx, []*dbent.Account{m}, groupID, nil)
	if err != nil {
		return nil, nil, err
	}
	return &accounts[0], group, nil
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
