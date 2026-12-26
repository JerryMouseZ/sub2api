package service

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const (
	openAIGatewayAIMDWindow            = 15 * time.Second
	openAIGatewayAIMDMinThrottleCount  = 3
	openAIGatewayAIMDDecreaseCooldown  = 10 * time.Second
	openAIGatewayAIMDIncreaseInterval  = 15 * time.Second
	openAIGatewayAIMDSuccessesPerStep  = 20
	openAIGatewayAIMDMinHighCapFloor   = 10
	openAIGatewayAIMDHighCapThreshold  = 20
	openAIGatewayAIMDFloorDivisor      = 20
	openAIGatewayAIMDMinConcurrency    = 1
	openAIGatewayAIMDIdleTTL           = 30 * time.Minute
	openAIGatewayAIMDDefaultMaxEntries = 4096
)

type openAIGatewayAIMDEntry struct {
	cap            int // 0 means not throttled (use configured concurrency)
	windowStart    time.Time
	windowCount    int
	lastDecreaseAt time.Time
	lastIncreaseAt time.Time
	successStreak  int
	lastTouched    time.Time
}

type openAIGatewayAIMDDecision struct {
	CapChanged bool
	OldCap     int
	NewCap     int
}

// openAIGatewayAIMDState manages per-account in-memory AIMD adaptive
// concurrency for high-concurrency gateway / apikey / upstream accounts under
// upstream overload (429/502/503/520/524) or HTTP/2 stream reset storms.
// Unlike OAuth AIMD, it never puts an account into full backoff cooldown; it
// keeps a small floor of probe traffic so recovery starts automatically once
// the upstream stabilizes, with zero DB writes.
type openAIGatewayAIMDState struct {
	mu         sync.Mutex
	entries    map[int64]openAIGatewayAIMDEntry
	maxEntries int
}

func newOpenAIGatewayAIMDState(maxEntries int) *openAIGatewayAIMDState {
	if maxEntries <= 0 {
		maxEntries = openAIGatewayAIMDDefaultMaxEntries
	}
	return &openAIGatewayAIMDState{
		entries:    make(map[int64]openAIGatewayAIMDEntry),
		maxEntries: maxEntries,
	}
}

func isOpenAIGatewayAdaptiveConcurrencyAccount(account *Account) bool {
	if account == nil || account.IsShadow() {
		return false
	}
	switch account.Type {
	case AccountTypeGateway, AccountTypeAPIKey, AccountTypeUpstream:
		return true
	default:
		return false
	}
}

func isOpenAIGatewayOverloadStatus(statusCode int) bool {
	switch statusCode {
	case http.StatusTooManyRequests,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		520,
		524:
		return true
	default:
		return false
	}
}

// classifyOpenAIGatewayOverloadError reports whether err represents an
// upstream overload or HTTP/2 stream reset that should trigger gateway AIMD
// concurrency reduction.
func classifyOpenAIGatewayOverloadError(err error) (string, bool) {
	if err == nil ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ErrUpstreamResponseBodyTooLarge) ||
		errors.Is(err, errInvalidGatewayRequest) ||
		errors.Is(err, errGatewayContextRejection) ||
		errors.Is(err, ErrOpenAIWSModelUnavailable) ||
		errors.Is(err, errExcelBPSProxyUnavailable) ||
		isGrokRequestScopedFailure(err) ||
		IsUpstreamModerationDenied(err) {
		return "", false
	}

	if code, _, ok := OpenAIUpstreamStreamReadErrorDetails(err); ok {
		if code == OpenAIUpstreamHTTP2StreamErrorCode {
			return code, true
		}
		return "", false
	}

	var failoverErr *UpstreamFailoverError
	if errors.As(err, &failoverErr) && failoverErr != nil {
		if failoverErr.IsCredentialFailure() ||
			failoverErr.RequestScopedTransient ||
			failoverErr.Scope == GatewayFailureScopeRequest ||
			failoverErr.Reason == OpenAIWSModelUnavailableReason ||
			failoverErr.Reason == OpenAIMediaUnsupportedReason {
			return "", false
		}
		if isOpenAIGatewayOverloadStatus(failoverErr.StatusCode) {
			return "http_" + strconv.Itoa(failoverErr.StatusCode), true
		}
		return "", false
	}

	var imageErr *OpenAIImagesUpstreamError
	if errors.As(err, &imageErr) && imageErr != nil {
		if isOpenAIGatewayOverloadStatus(imageErr.StatusCode) {
			return "http_" + strconv.Itoa(imageErr.StatusCode), true
		}
		return "", false
	}

	if code, _ := classifyOpenAIUpstreamStreamReadError(err); code == OpenAIUpstreamHTTP2StreamErrorCode {
		return code, true
	}
	return "", false
}

func openAIGatewayAIMDFloorAndStep(configured int) (floor, step int) {
	if configured <= openAIGatewayAIMDMinConcurrency {
		return configured, openAIGatewayAIMDMinConcurrency
	}
	if configured >= openAIGatewayAIMDHighCapThreshold {
		floor = configured / openAIGatewayAIMDFloorDivisor
		if floor < openAIGatewayAIMDMinHighCapFloor {
			floor = openAIGatewayAIMDMinHighCapFloor
		}
		if floor > configured {
			floor = configured
		}
		return floor, floor
	}
	floor = configured / 4
	if floor < openAIGatewayAIMDMinConcurrency {
		floor = openAIGatewayAIMDMinConcurrency
	}
	step = floor
	return floor, step
}

func (s *openAIGatewayAIMDState) effectiveConcurrency(accountID int64, configured int, now time.Time) int {
	if s == nil || accountID <= 0 || configured <= openAIGatewayAIMDMinConcurrency {
		return configured
	}
	if now.IsZero() {
		now = time.Now()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[accountID]
	if !ok {
		return configured
	}
	if s.isExpiredLocked(entry, now) {
		delete(s.entries, accountID)
		return configured
	}
	if entry.cap <= 0 || entry.cap >= configured {
		return configured
	}
	return entry.cap
}

func (s *openAIGatewayAIMDState) recordOverload(accountID int64, configured int, now time.Time) openAIGatewayAIMDDecision {
	if s == nil || accountID <= 0 || configured <= openAIGatewayAIMDMinConcurrency {
		return openAIGatewayAIMDDecision{}
	}
	if now.IsZero() {
		now = time.Now()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[int64]openAIGatewayAIMDEntry)
	}
	if s.maxEntries <= 0 {
		s.maxEntries = openAIGatewayAIMDDefaultMaxEntries
	}

	entry, exists := s.entries[accountID]
	if exists && s.isExpiredLocked(entry, now) {
		entry = openAIGatewayAIMDEntry{}
		exists = false
	}
	if !exists {
		s.evictOldestLocked()
	}

	if entry.windowStart.IsZero() || now.Before(entry.windowStart) || now.Sub(entry.windowStart) >= openAIGatewayAIMDWindow {
		entry.windowStart = now
		entry.windowCount = 0
	}
	entry.windowCount++
	entry.successStreak = 0
	entry.lastTouched = now

	var decision openAIGatewayAIMDDecision
	if entry.windowCount >= openAIGatewayAIMDMinThrottleCount {
		currentCap := configured
		if entry.cap > 0 && entry.cap < configured {
			currentCap = entry.cap
		}
		floor, _ := openAIGatewayAIMDFloorAndStep(configured)
		if currentCap > floor {
			if entry.lastDecreaseAt.IsZero() || now.Before(entry.lastDecreaseAt) || now.Sub(entry.lastDecreaseAt) >= openAIGatewayAIMDDecreaseCooldown {
				newCap := currentCap / 2
				if newCap < floor {
					newCap = floor
				}
				entry.cap = newCap
				entry.lastDecreaseAt = now
				entry.windowStart = now
				entry.windowCount = 0
				if newCap < currentCap {
					decision.CapChanged = true
					decision.OldCap = currentCap
					decision.NewCap = newCap
				}
			}
		} else {
			// Already at floor; reset window so future bursts stay bounded.
			entry.cap = floor
			entry.windowStart = now
			entry.windowCount = 0
		}
	}

	s.entries[accountID] = entry
	return decision
}

func (s *openAIGatewayAIMDState) recordSuccess(accountID int64, configured int, now time.Time) openAIGatewayAIMDDecision {
	if s == nil || accountID <= 0 {
		return openAIGatewayAIMDDecision{}
	}
	if now.IsZero() {
		now = time.Now()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[accountID]
	if !ok {
		return openAIGatewayAIMDDecision{}
	}
	if s.isExpiredLocked(entry, now) {
		delete(s.entries, accountID)
		return openAIGatewayAIMDDecision{}
	}

	entry.windowCount = 0
	entry.windowStart = time.Time{}
	entry.successStreak++
	entry.lastTouched = now

	var decision openAIGatewayAIMDDecision
	if entry.cap <= 0 || (configured > 0 && entry.cap >= configured) {
		delete(s.entries, accountID)
		return decision
	}

	if entry.successStreak >= openAIGatewayAIMDSuccessesPerStep &&
		(entry.lastIncreaseAt.IsZero() || now.Before(entry.lastIncreaseAt) || now.Sub(entry.lastIncreaseAt) >= openAIGatewayAIMDIncreaseInterval) {
		_, step := openAIGatewayAIMDFloorAndStep(configured)
		oldCap := entry.cap
		newCap := entry.cap + step
		if configured > 0 && newCap > configured {
			newCap = configured
		}
		entry.cap = newCap
		entry.successStreak = 0
		entry.lastIncreaseAt = now
		if newCap > oldCap {
			decision.CapChanged = true
			decision.OldCap = oldCap
			decision.NewCap = newCap
		}
		if configured > 0 && entry.cap >= configured {
			delete(s.entries, accountID)
			return decision
		}
	}

	s.entries[accountID] = entry
	return decision
}

func (s *openAIGatewayAIMDState) clear(accountID int64) {
	if s == nil || accountID <= 0 {
		return
	}
	s.mu.Lock()
	delete(s.entries, accountID)
	s.mu.Unlock()
}

func (s *openAIGatewayAIMDState) isExpiredLocked(entry openAIGatewayAIMDEntry, now time.Time) bool {
	return !entry.lastTouched.IsZero() && !now.Before(entry.lastTouched) && now.Sub(entry.lastTouched) > openAIGatewayAIMDIdleTTL
}

func (s *openAIGatewayAIMDState) evictOldestLocked() {
	if len(s.entries) < s.maxEntries {
		return
	}
	var oldestID int64
	var oldestAt time.Time
	first := true
	for id, entry := range s.entries {
		if first || entry.lastTouched.Before(oldestAt) {
			oldestID = id
			oldestAt = entry.lastTouched
			first = false
		}
	}
	if !first {
		delete(s.entries, oldestID)
	}
}
