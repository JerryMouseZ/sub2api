package service

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	openAIGatewayAIMDWindow            = 15 * time.Second
	openAIGatewayAIMDMinThrottleCount  = 5
	openAIGatewayAIMDMinErrorRatePct   = 15
	openAIGatewayAIMDRecoveryMaxErrPct = 5
	openAIGatewayAIMDDecreaseNum       = 7
	openAIGatewayAIMDDecreaseDen       = 10
	openAIGatewayAIMDDecreaseCooldown  = 10 * time.Second
	openAIGatewayAIMDRecoveryCooldown  = 30 * time.Second
	openAIGatewayAIMDIncreaseInterval  = 30 * time.Second
	openAIGatewayAIMDSuccessesPerStep  = 50
	openAIGatewayAIMDMinHighCapFloor   = 20
	openAIGatewayAIMDHighCapThreshold  = 40
	openAIGatewayAIMDFloorDivisor      = 5
	openAIGatewayAIMDStepDivisor       = 10
	openAIGatewayAIMDMinHighCapStep    = 10
	openAIGatewayAIMDMinConcurrency    = 1
	openAIGatewayAIMDIdleTTL           = 30 * time.Minute
	openAIGatewayAIMDDefaultMaxEntries = 4096
)

type openAIGatewayAIMDEntry struct {
	cap            int // 0 means not throttled (use configured concurrency)
	windowStart    time.Time
	windowCount    int
	windowSuccess  int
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

	// Chat completions can flatten the stream error into plain text.
	if strings.Contains(strings.ToLower(err.Error()), "upstream http/2 stream failed") {
		return OpenAIUpstreamHTTP2StreamErrorCode, true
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
		step = configured / openAIGatewayAIMDStepDivisor
		if step < openAIGatewayAIMDMinHighCapStep {
			step = openAIGatewayAIMDMinHighCapStep
		}
		if step > configured {
			step = configured
		}
		return floor, step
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

	if (!entry.windowStart.IsZero() && now.Before(entry.windowStart)) ||
		(!entry.lastDecreaseAt.IsZero() && now.Before(entry.lastDecreaseAt)) {
		return openAIGatewayAIMDDecision{}
	}
	if entry.windowStart.IsZero() || now.Sub(entry.windowStart) >= openAIGatewayAIMDWindow {
		entry.windowStart = now
		entry.windowCount = 0
		entry.windowSuccess = 0
	}
	entry.windowCount++
	entry.successStreak = 0
	if now.After(entry.lastTouched) {
		entry.lastTouched = now
	}

	var decision openAIGatewayAIMDDecision
	windowTotal := entry.windowCount + entry.windowSuccess
	overloadRateExceeded := entry.windowCount >= openAIGatewayAIMDMinThrottleCount &&
		entry.windowCount*100 >= windowTotal*openAIGatewayAIMDMinErrorRatePct
	if overloadRateExceeded {
		eventTime := now
		if !entry.lastTouched.IsZero() && eventTime.Before(entry.lastTouched) {
			eventTime = entry.lastTouched
		}
		currentCap := configured
		if entry.cap > 0 && entry.cap < configured {
			currentCap = entry.cap
		}
		floor, _ := openAIGatewayAIMDFloorAndStep(configured)
		if currentCap > floor {
			if entry.lastDecreaseAt.IsZero() || eventTime.Sub(entry.lastDecreaseAt) >= openAIGatewayAIMDDecreaseCooldown {
				newCap := (currentCap * openAIGatewayAIMDDecreaseNum) / openAIGatewayAIMDDecreaseDen
				if newCap >= currentCap {
					newCap = currentCap - 1
				}
				if newCap < floor {
					newCap = floor
				}
				entry.cap = newCap
				entry.lastDecreaseAt = eventTime
				entry.windowStart = eventTime
				entry.windowCount = 0
				entry.windowSuccess = 0
				if newCap < currentCap {
					decision.CapChanged = true
					decision.OldCap = currentCap
					decision.NewCap = newCap
				}
			}
		} else {
			// A burst at the floor still restarts the recovery cooldown.
			entry.cap = floor
			if entry.lastDecreaseAt.IsZero() || !eventTime.Before(entry.lastDecreaseAt) {
				entry.lastDecreaseAt = eventTime
			}
			entry.windowStart = eventTime
			entry.windowCount = 0
			entry.windowSuccess = 0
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

	// A success timestamped before locking can arrive after a newer overload or
	// cap transition; ignore stale successes predating the latest cap change.
	if (!entry.lastDecreaseAt.IsZero() && now.Before(entry.lastDecreaseAt)) ||
		(!entry.lastIncreaseAt.IsZero() && now.Before(entry.lastIncreaseAt)) {
		return openAIGatewayAIMDDecision{}
	}
	if !entry.windowStart.IsZero() && now.Sub(entry.windowStart) >= openAIGatewayAIMDWindow {
		entry.windowCount = 0
		entry.windowSuccess = 0
		entry.windowStart = time.Time{}
	} else if !entry.windowStart.IsZero() && !now.Before(entry.windowStart) {
		entry.windowSuccess++
	}
	entry.successStreak++
	if now.After(entry.lastTouched) {
		entry.lastTouched = now
	}

	var decision openAIGatewayAIMDDecision
	windowTotal := entry.windowCount + entry.windowSuccess
	activeWindowElevated := entry.windowCount > 0 && entry.windowCount*100 >= windowTotal*openAIGatewayAIMDRecoveryMaxErrPct
	if activeWindowElevated {
		s.entries[accountID] = entry
		return decision
	}
	if entry.cap <= 0 || (configured > 0 && entry.cap >= configured) {
		if entry.windowCount > 0 {
			s.entries[accountID] = entry
		} else {
			delete(s.entries, accountID)
		}
		return decision
	}

	if entry.successStreak >= openAIGatewayAIMDSuccessesPerStep &&
		(entry.lastDecreaseAt.IsZero() || now.Sub(entry.lastDecreaseAt) >= openAIGatewayAIMDRecoveryCooldown) &&
		(entry.lastIncreaseAt.IsZero() || now.Sub(entry.lastIncreaseAt) >= openAIGatewayAIMDIncreaseInterval) {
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
