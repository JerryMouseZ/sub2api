package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

// WalletJournal is a transient PostgreSQL inbox, separate from the legacy
// usage_billing_events consumer. The latter has different lease, cache and
// balance semantics. All money still goes through UsageSettlementRepository.
type WalletJournal interface {
	UsageSettlementRepository
	PersistWalletBatch(context.Context, []WalletMutation) ([]WalletMutationResult, error)
	ClaimWalletBatch(context.Context, int) ([]WalletTicket, error)
	WalletBacklog(context.Context) (pending, blocked int64, err error)
	Close() error
}

type WalletJournalProvider interface {
	OpenWalletJournal(*config.Config) (WalletJournal, error)
}

// A nil Insert denotes a state change for exactly one immutable ticket ID.
// State uses 0=pending, 1=cache only, 2=manual review, -1=remove.
type WalletMutation struct {
	Insert *WalletTicket
	ID     int64
	State  int
	DueMS  int64
}

type WalletMutationResult struct {
	ID      int64
	Changed bool
	Err     error
}

type WalletTicket struct {
	ID              int64
	State, Attempts int
	CreatedMS       int64
	RequestID       string
	APIKeyID        int64
	Fingerprint     string
	Payload         []byte
}

var currentWalletJournal atomic.Pointer[usageOutbox]

func openWalletJournal(store WalletJournal) (*usageOutbox, error) {
	o := &usageOutbox{pg: store}
	ctx, cancel := context.WithTimeout(context.Background(), outboxWriteTimeout)
	defer cancel()
	if err := o.refresh(ctx); err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("check PostgreSQL wallet journal: %w", err)
	}
	o.startWriter()
	return o, nil
}

func (o *usageOutbox) commitPostgres(ctx context.Context, batch []*outboxWrite) error {
	ops := make([]WalletMutation, len(batch))
	for i, x := range batch {
		ops[i] = WalletMutation{ID: x.id, State: x.state, DueMS: x.due}
		if t := x.insert; t != nil {
			ops[i].Insert = &WalletTicket{RequestID: t.request, APIKeyID: t.apiKey, Fingerprint: t.fingerprint, Payload: t.payload, CreatedMS: t.created}
		}
	}
	results, err := o.pg.PersistWalletBatch(ctx, ops)
	if err != nil {
		return err
	}
	if len(results) != len(batch) {
		return errors.New("wallet journal result count mismatch")
	}
	for i, result := range results {
		x := batch[i]
		x.id, x.changed, x.err = result.ID, result.Changed, result.Err
		if !x.changed {
			continue
		}
		if x.insert != nil {
			o.staged.Add(1)
			o.pending.Add(1)
		} else if x.state == outboxDone || x.state == outboxBlocked {
			o.pending.Add(-1)
			if x.state == outboxBlocked {
				o.blocked.Add(1)
			}
		}
	}
	return nil
}

// Recovery claims are durable and leased. Do not hold a SQL connection across
// settlement or cache work. A stopped process leaves its claims for the next
// instance. Replaying only invalidates caches, never repeats a balance delta.
func (o *usageOutbox) recoverPostgres(ctx context.Context, cache *BillingCacheService, auth APIKeyAuthCacheInvalidator) {
	tickets, err := o.pg.ClaimWalletBatch(ctx, outboxBatchLimit)
	if err != nil {
		if ctx.Err() == nil {
			o.storageError(err)
		}
		return
	}
	if len(tickets) == 0 {
		return
	}
	changes := make([]*outboxWrite, len(tickets))
	var next atomic.Int64
	var workers sync.WaitGroup
	for range min(4, len(tickets)) {
		workers.Go(func() {
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= len(tickets) {
					return
				}
				t := tickets[i]
				changes[i] = o.replay(ctx, outboxTicket{id: t.ID, state: t.State, attempts: t.Attempts, created: t.CreatedMS,
					request: t.RequestID, apiKey: t.APIKeyID, fingerprint: t.Fingerprint, payload: t.Payload}, o.pg, cache, auth)
			}
		})
	}
	workers.Wait()
	ready := changes[:0]
	for _, x := range changes {
		if x != nil {
			ready = append(ready, x)
		}
	}
	o.finishReplays(ready)
}
