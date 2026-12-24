package service

import (
	"context"
	"sync"

	"github.com/google/uuid"
)

// Repositories with an atomic setting check need no separate preflight read.
type personalLeaseSettingGate interface {
	PersonalLeaseChecksTeamsSetting() bool
}

type personalTurnScope struct {
	repo     TeamRuntimeRepository
	settings *SettingService
	userID   int64
	origin   PersonalLeaseOrigin
}

func (p *personalTurnScope) begin(ctx context.Context, turn int) (*TeamRequest, error) {
	gate, ok := p.repo.(personalLeaseSettingGate)
	if p.settings != nil && (!ok || !gate.PersonalLeaseChecksTeamsSetting()) {
		enabled, err := p.settings.IsTeamsEnabled(ctx)
		if err != nil || !enabled {
			return nil, err
		}
	}
	id := uuid.NewString()
	origin := p.origin
	origin.Turn = turn
	ok, err := p.repo.BeginPersonalTransferLease(ctx, p.userID, id, origin)
	if err != nil || !ok {
		return nil, err
	}
	lease := &TeamRequest{repo: p.repo, id: id, personal: true, userID: p.userID, origin: origin}
	lease.refs.Store(1)
	return lease, nil
}

// PersonalBillingTurns follows the independent settlement lifetime of each
// Responses WebSocket turn. A handler can start a turn before the previous
// AfterTurn finishes. Never wait for the database while holding the mutex.
type PersonalBillingTurns struct {
	mu sync.Mutex
	*personalTurnScope
	pending map[int]*TeamRequest
}

func NewPersonalBillingTurns(ctx context.Context) *PersonalBillingTurns {
	if ctx == nil {
		return nil
	}
	first := TeamRequestFromContext(ctx)
	scope, _ := ctx.Value(personalTurnScopeKey{}).(*personalTurnScope)
	if first != nil && !first.Personal() {
		return nil
	}
	if scope == nil {
		if first == nil {
			return nil
		}
		scope = &personalTurnScope{repo: first.repo, userID: first.userID, origin: first.origin}
	}
	// A nil entry records an already checked, unleased handshake.
	return &PersonalBillingTurns{personalTurnScope: scope, pending: map[int]*TeamRequest{1: first}}
}

func (p *PersonalBillingTurns) Begin(ctx context.Context, turn int) error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	_, exists := p.pending[turn]
	p.mu.Unlock()
	if exists {
		return nil
	}

	lease, err := p.begin(ctx, turn)
	if err != nil {
		return err
	}
	p.mu.Lock()
	_, exists = p.pending[turn]
	if !exists {
		p.pending[turn] = lease
	}
	p.mu.Unlock()
	if exists {
		lease.releaseOwner()
	}
	return nil
}

// Take transfers the turn to its usage callback. The worker acquires its own
// reference before the callback releases the owner. An inactive membership
// must not inherit the already settled handshake ID.
func (p *PersonalBillingTurns) Take(ctx context.Context, turn int) (context.Context, func()) {
	if p == nil {
		return ctx, func() {}
	}
	p.mu.Lock()
	lease := p.pending[turn]
	delete(p.pending, turn)
	p.mu.Unlock()
	return context.WithValue(ctx, teamRequestContextKey{}, lease), lease.releaseOwner
}

// Close releases unconsumed admissions on cancellation or account failover.
// A new ingress attempt can then reuse turn numbers with fresh leases.
func (p *PersonalBillingTurns) Close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	pending := p.pending
	p.pending = make(map[int]*TeamRequest)
	p.mu.Unlock()
	for _, lease := range pending {
		lease.releaseOwner()
	}
}
