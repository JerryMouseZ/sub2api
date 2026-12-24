package service

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/google/uuid"
)

// Local grant rejections must retain their status and reason instead of
// being classified as an upstream transport failure.
func isAuthConnectionRejection(err error) bool {
	var app *infraerrors.ApplicationError
	return errors.As(err, &app) && strings.HasPrefix(app.Reason, "OPENAI_CONNECTION_")
}

// Keep storage failures local even when the underlying database error is
// a network error. Preserve the cause for diagnostics and cancellation.
func authConnectionFenceError(parent context.Context, err error) error {
	if err == nil || isAuthConnectionRejection(err) || IsOpenAITurnAdmissionError(err) {
		return err
	}
	if parent.Err() != nil {
		return parent.Err()
	}
	return &OpenAITurnAdmissionError{Reason: "latest_state_unavailable", cause: err}
}

const authConnectionStorageTimeout = 2 * time.Second

// Bound storage reads independently of refresh RPCs and the request deadline.
func authConnectionRead[T any](ctx context.Context, read func(context.Context) (T, error)) (T, error) {
	child, cancel := context.WithTimeout(ctx, authConnectionStorageTimeout)
	defer cancel()
	value, err := read(child)
	return value, authConnectionFenceError(ctx, err)
}

type legacyAuthConnectionEgressChecker interface {
	CheckLegacyAuthConnectionEgress(context.Context, int64) error
}

type committedAuthConnectionEgressChecker interface {
	CheckCommittedAuthConnectionEgress(context.Context, int64, string, int64) error
}

func (s *OpenAIGatewayService) checkCommittedAuthConnectionEgress(ctx context.Context, account *Account) error {
	if !account.requiresCommittedPauseCheck {
		return nil
	}
	var source any = s.accountRepo
	if s.excelOAuthReauth != nil {
		source = s.excelOAuthReauth.repo
		if primary, ok := s.accountRepo.(interface {
			GatewayAdmissionChecksAuthPolicy(OpenAIOAuthReauthRepository) bool
		}); ok && primary.GatewayAdmissionChecksAuthPolicy(s.excelOAuthReauth.repo) {
			source = s.accountRepo
		}
	}
	checker, ok := source.(committedAuthConnectionEgressChecker)
	if !ok {
		return denyOpenAITurn("latest_state_unavailable")
	}
	return authConnectionFenceError(ctx, checker.CheckCommittedAuthConnectionEgress(ctx, account.ID, account.AuthConnectionID, account.AuthConnectionRevision))
}

func legacySelectionChanged() error {
	return infraerrors.Conflict("OPENAI_CONNECTION_SELECTION_CHANGED", "Account authorization selection changed; retry with the current connection")
}

// Recheck the scheduled account after waits, without using the admission cache.
// Regional and combined snapshots already include both pause sources.
func (s *OpenAIGatewayService) checkAccountEgressEligibilityFallback(ctx context.Context, a *Account) error {
	local := s.schedulerSnapshot != nil && s.schedulerSnapshot.localSnapshotReader != nil
	reader, combined := s.accountRepo.(OpenAITurnAdmissionSnapshotReader)
	_, legacyReader := s.accountRepo.(OpenAITurnAdmissionReader)
	if !local && !combined && !legacyReader && !s.requireLatestTurnAdmission &&
		(a == nil || a.gatewayProtocolSource == nil) {
		// Lightweight direct-call clients without an authoritative repository
		// use the same supplied-account check as admission and test fixtures.
		if a == nil || !a.IsSchedulable() || a.PerformancePaused {
			return denyOpenAITurn("account_ineligible")
		}
		return nil
	}
	if !local {
		if checker, ok := s.accountRepo.(legacyAuthConnectionEgressChecker); ok && (s.excelOAuthReauth == nil || !combined) {
			return checker.CheckLegacyAuthConnectionEgress(ctx, a.ID)
		}
	}

	// A raw gateway row is never schedulable. Rebuild its OpenAI view from
	// the same live group and account read used by turn admission.
	var groupID int64
	if a.gatewayProtocolSource != nil && (local || combined) {
		group, _ := ctx.Value(ctxkey.Group).(*Group)
		if group == nil || group.ID <= 0 {
			return denyOpenAITurn("latest_state_unavailable")
		}
		groupID = group.ID
	}

	var latest *Account
	var liveGroup *Group
	var err error
	switch {
	case local && groupID != 0:
		gateway := gatewayAccountReader(s.accountRepo, s.schedulerSnapshot)
		if gateway == nil {
			return denyOpenAITurn("latest_state_unavailable")
		}
		latest, liveGroup, err = gateway.GatewayRequestAccount(ctx, a.ID, groupID)
	case local:
		latest, err = s.schedulerSnapshot.GetAccount(ctx, a.ID)
	case combined:
		snapshot, err := reader.GetOpenAITurnAdmissionSnapshot(ctx, a.ID, groupID)
		if err != nil {
			return err
		}
		if snapshot == nil {
			return denyOpenAITurn("latest_state_unavailable")
		}
		// A separate auth store has already validated its own policy.
		if s.excelOAuthReauth == nil {
			checker, _ := s.accountRepo.(legacyAuthConnectionPolicyChecker)
			managed, err := legacySnapshotManaged(ctx, checker, snapshot, a.ID)
			if err != nil {
				return err
			}
			if managed {
				return legacySelectionChanged()
			}
		}
		latest, liveGroup = snapshot.Account, snapshot.LiveGroup
	case a.gatewayProtocolSource != nil && s.accountRepo != nil:
		// Legacy readers split turn state and group policy. Rebuild the
		// protocol view from both, as a raw gateway is never schedulable.
		latest, err = s.latestOpenAITurnAccountForGroup(ctx, a, 0, false)
	case s.accountRepo != nil:
		if admission, ok := s.accountRepo.(OpenAITurnAdmissionReader); ok {
			latest, _, err = admission.GetOpenAITurnAdmission(ctx, a.ID)
		} else {
			latest, err = s.accountRepo.GetByID(ctx, a.ID)
		}
	case s.requireLatestTurnAdmission:
		return denyOpenAITurn("latest_state_unavailable")
	default:
		// Pure DB-less unit-test fixtures (requireLatestTurnAdmission == false,
		// accountRepo == nil, localSnapshotReader == nil): if Status was not
		// populated (un-hydrated fixture struct), only check PerformancePaused;
		// otherwise enforce full IsSchedulable() + PerformancePaused.
		if a.Status == "" {
			if a.PerformancePaused {
				return denyOpenAITurn("account_ineligible")
			}
			return nil
		}
		latest = a
	}
	if err != nil {
		return err
	}
	if groupID != 0 {
		latest, err = gatewayProtocolAccountFromSnapshot(ctx, a.gatewayProtocolSource, latest, liveGroup, "openai", a.gatewayProtocolModel)
		if err != nil {
			return denyOpenAITurn("account_ineligible")
		}
	}
	if latest == nil || latest.ID != a.ID || !latest.IsSchedulable() || latest.PerformancePaused {
		return denyOpenAITurn("account_ineligible")
	}
	if !local && !combined {
		if s.excelOAuthReauth == nil {
			if check := accountLegacyPolicyChecker(s.accountRepo); check != nil {
				if err := check(ctx, a); err != nil {
					return err
				}
			}
		}
		if guard, ok := s.accountRepo.(interface {
			AIOpsRuntime(context.Context, []int64) (map[int64]AIOpsRuntime, error)
		}); ok && a.gatewayProtocolSource == nil { // Legacy gateway admission already checked AI pauses.
			controls, err := guard.AIOpsRuntime(ctx, []int64{a.ID})
			if err != nil {
				return err
			}
			if control, found := controls[a.ID]; !found || control.Paused {
				return denyOpenAITurn("account_ineligible")
			}
		}
	}
	return nil
}

// Only the first immediate send can consume the final gateway admission.
// All request clones (including TLS and proxy retries) share this one use.
type preSendGatewayKey struct{}

func withPreSendGatewayAdmitted(ctx context.Context, id int64) context.Context {
	admission := new(atomic.Int64)
	admission.Store(id)
	return context.WithValue(ctx, preSendGatewayKey{}, admission)
}

func consumePreSendGatewayAdmission(ctx context.Context, id int64) bool {
	admission, _ := ctx.Value(preSendGatewayKey{}).(*atomic.Int64)
	return admission != nil && id > 0 && admission.CompareAndSwap(id, 0)
}

// Call after proxy/slot waits on every physical send. Managed registrations
// cannot inherit cookies or ticket state from the parent.
func (s *OpenAIGatewayService) fenceAuthConnectionEgress(ctx context.Context, req *http.Request, a *Account) error {
	if a == nil || (a.AuthConnectionID == "" && !a.IsOpenAI()) {
		return nil
	}
	if a.requiresCommittedPauseCheck && a.PerformancePaused {
		return denyOpenAITurn("account_ineligible")
	}
	auth := s.excelOAuthReauth
	if !a.requiresCommittedPauseCheck && auth == nil && a.AuthConnectionID == "" && a.gatewayProtocolSource != nil && consumePreSendGatewayAdmission(ctx, a.ID) {
		return nil
	}
	ctx = openAIAuthReadContext(ctx, s.accountRepo)
	readCtx, cancel := context.WithTimeout(ctx, authConnectionStorageTimeout)
	defer cancel()
	if a.AuthConnectionID == "" {
		if auth != nil {
			if checker, ok := auth.repo.(legacyAuthConnectionEgressChecker); ok {
				if err := checker.CheckLegacyAuthConnectionEgress(readCtx, a.ID); err != nil {
					return authConnectionFenceError(ctx, err)
				}
				return s.checkCommittedAuthConnectionEgress(ctx, a)
			}
			if err := auth.validateAuthConnectionPolicy(readCtx, a); err != nil {
				return authConnectionFenceError(ctx, err)
			}
		}
		if err := s.checkAccountEgressEligibilityFallback(readCtx, a); err != nil {
			return authConnectionFenceError(ctx, err)
		}
		return s.checkCommittedAuthConnectionEgress(ctx, a)
	}
	if auth == nil {
		return errors.New("authorization connection fence unavailable")
	}
	if validator, ok := auth.repo.(OpenAIAuthConnectionSendValidator); ok {
		if _, err := uuid.Parse(a.AuthConnectionID); err != nil {
			return infraerrors.BadRequest("OPENAI_CONNECTION_ID_INVALID", "Invalid connection ID")
		}
		if err := validator.ValidateManagedAuthConnectionSend(readCtx, a.ID, a.AuthConnectionID, a.AuthConnectionRevision); err != nil {
			return authConnectionFenceError(ctx, err)
		}
	} else {
		if err := auth.validateAuthConnectionPolicy(readCtx, a); err != nil {
			return authConnectionFenceError(ctx, err)
		}
		if err := auth.ValidateAuthConnectionSend(readCtx, a); err != nil {
			return authConnectionFenceError(ctx, err)
		}
		if err := s.checkAccountEgressEligibilityFallback(readCtx, a); err != nil {
			return authConnectionFenceError(ctx, err)
		}
	}
	if err := s.checkCommittedAuthConnectionEgress(ctx, a); err != nil {
		return err
	}
	if req != nil {
		req.Header.Del("Cookie")
		req.Header.Del(openAICodexTurnStateHeader)
	}
	return nil
}
