package service

import (
	"sync"
	"time"
)

const (
	openAIOAuth429AIMDWindow               = 15 * time.Second
	openAIOAuth429AIMDMinThrottleCount     = 3
	openAIOAuth429AIMDDecreaseCooldown     = 5 * time.Second
	openAIOAuth429AIMDIncreaseInterval     = 10 * time.Second
	openAIOAuth429AIMDSuccessesPerStep     = 5
	openAIOAuth429AIMDBackoffResetSuccess  = 3
	openAIOAuth429AIMDLowConcurrencyCutoff = 2
	openAIOAuth429AIMDMinConcurrency       = 1
	openAIOAuth429AIMDIdleTTL              = 30 * time.Minute
	openAIOAuth429AIMDDefaultMaxEntries    = 4096
)

var openAIOAuth429AIMDBackoffSteps = [...]time.Duration{
	10 * time.Second,
	30 * time.Second,
	60 * time.Second,
	180 * time.Second,
	300 * time.Second,
}

type openAIOAuth429AIMDEntry struct {
	cap            int // 0 means not throttled (use configured concurrency)
	windowStart    time.Time
	windowCount    int
	lastDecreaseAt time.Time
	lastIncreaseAt time.Time
	successStreak  int
	backoffLevel   int
	blockUntil     time.Time
	lastTouched    time.Time
}

type openAIOAuth429AIMDDecision struct {
	CapChanged  bool
	OldCap      int
	NewCap      int
	Blocked     bool
	Cooldown    time.Duration
	BlockUntil  time.Time
	BackoffStep int
}

// openAIOAuth429AIMDState manages per-account in-memory AIMD concurrency
// throttling and progressive exponential backoff for transient OpenAI OAuth
// 429 responses (those without an explicit quota reset). It avoids writing
// high-frequency updates to the accounts table under hot-account 429 storms.
type openAIOAuth429AIMDState struct {
	mu         sync.Mutex
	entries    map[int64]openAIOAuth429AIMDEntry
	maxEntries int
}

func newOpenAIOAuth429AIMDState(maxEntries int) *openAIOAuth429AIMDState {
	if maxEntries <= 0 {
		maxEntries = openAIOAuth429AIMDDefaultMaxEntries
	}
	return &openAIOAuth429AIMDState{
		entries:    make(map[int64]openAIOAuth429AIMDEntry),
		maxEntries: maxEntries,
	}
}

func (s *openAIOAuth429AIMDState) effectiveConcurrency(accountID int64, configured int, now time.Time) int {
	if s == nil || accountID <= 0 || configured <= openAIOAuth429AIMDMinConcurrency {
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

func (s *openAIOAuth429AIMDState) isBlocked(accountID int64, now time.Time) bool {
	if s == nil || accountID <= 0 {
		return false
	}
	if now.IsZero() {
		now = time.Now()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[accountID]
	if !ok {
		return false
	}
	if s.isExpiredLocked(entry, now) {
		delete(s.entries, accountID)
		return false
	}
	return !entry.blockUntil.IsZero() && now.Before(entry.blockUntil)
}

func (s *openAIOAuth429AIMDState) recordTransient429(accountID int64, configured int, now time.Time) openAIOAuth429AIMDDecision {
	if s == nil || accountID <= 0 {
		return openAIOAuth429AIMDDecision{}
	}
	if now.IsZero() {
		now = time.Now()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[int64]openAIOAuth429AIMDEntry)
	}
	if s.maxEntries <= 0 {
		s.maxEntries = openAIOAuth429AIMDDefaultMaxEntries
	}

	entry, exists := s.entries[accountID]
	if exists && s.isExpiredLocked(entry, now) {
		entry = openAIOAuth429AIMDEntry{}
		exists = false
	}
	if !exists {
		s.evictOldestLocked()
	}

	// Reset observation window if expired or clock jumped backwards.
	if entry.windowStart.IsZero() || now.Before(entry.windowStart) || now.Sub(entry.windowStart) >= openAIOAuth429AIMDWindow {
		entry.windowStart = now
		entry.windowCount = 0
	}
	entry.windowCount++
	entry.successStreak = 0
	entry.lastTouched = now

	var decision openAIOAuth429AIMDDecision
	if entry.windowCount >= openAIOAuth429AIMDMinThrottleCount {
		currentCap := configured
		if entry.cap > 0 && (configured <= 0 || entry.cap < configured) {
			currentCap = entry.cap
		}

		if currentCap > openAIOAuth429AIMDLowConcurrencyCutoff {
			// Multiplicative decrease, rate-limited so one concurrent burst halves
			// once rather than collapsing straight to 1 in a single millisecond.
			if entry.lastDecreaseAt.IsZero() || now.Before(entry.lastDecreaseAt) || now.Sub(entry.lastDecreaseAt) >= openAIOAuth429AIMDDecreaseCooldown {
				newCap := currentCap / 2
				if newCap < openAIOAuth429AIMDMinConcurrency {
					newCap = openAIOAuth429AIMDMinConcurrency
				}
				entry.cap = newCap
				entry.lastDecreaseAt = now
				entry.windowStart = now
				entry.windowCount = 0
				decision.CapChanged = true
				decision.OldCap = currentCap
				decision.NewCap = newCap
			}
		} else {
			// Already at low concurrency (<= 2) and still hitting 429 bursts:
			// trigger progressive in-memory exponential backoff cooldown.
			if entry.blockUntil.IsZero() || !now.Before(entry.blockUntil) {
				stepIdx := entry.backoffLevel
				if stepIdx >= len(openAIOAuth429AIMDBackoffSteps) {
					stepIdx = len(openAIOAuth429AIMDBackoffSteps) - 1
				}
				cooldown := openAIOAuth429AIMDBackoffSteps[stepIdx]
				entry.blockUntil = now.Add(cooldown)
				if entry.backoffLevel < len(openAIOAuth429AIMDBackoffSteps)-1 {
					entry.backoffLevel++
				}
				entry.windowStart = now
				entry.windowCount = 0
				decision.Blocked = true
				decision.Cooldown = cooldown
				decision.BlockUntil = entry.blockUntil
				decision.BackoffStep = stepIdx + 1
			}
		}
	}

	s.entries[accountID] = entry
	return decision
}

func (s *openAIOAuth429AIMDState) recordSuccess(accountID int64, configured int, now time.Time) openAIOAuth429AIMDDecision {
	if s == nil || accountID <= 0 {
		return openAIOAuth429AIMDDecision{}
	}
	if now.IsZero() {
		now = time.Now()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[accountID]
	if !ok {
		return openAIOAuth429AIMDDecision{}
	}
	if s.isExpiredLocked(entry, now) {
		delete(s.entries, accountID)
		return openAIOAuth429AIMDDecision{}
	}

	entry.windowCount = 0
	entry.windowStart = time.Time{}
	entry.successStreak++
	entry.lastTouched = now

	if entry.successStreak >= openAIOAuth429AIMDBackoffResetSuccess {
		entry.backoffLevel = 0
	}

	var decision openAIOAuth429AIMDDecision
	if entry.cap > 0 {
		if configured > 0 && entry.cap >= configured {
			delete(s.entries, accountID)
			return decision
		}
		if entry.successStreak >= openAIOAuth429AIMDSuccessesPerStep &&
			(entry.lastIncreaseAt.IsZero() || now.Before(entry.lastIncreaseAt) || now.Sub(entry.lastIncreaseAt) >= openAIOAuth429AIMDIncreaseInterval) {
			oldCap := entry.cap
			entry.cap++
			entry.successStreak = 0
			entry.lastIncreaseAt = now
			decision.CapChanged = true
			decision.OldCap = oldCap
			decision.NewCap = entry.cap
			if configured > 0 && entry.cap >= configured {
				delete(s.entries, accountID)
				return decision
			}
		}
	} else if entry.backoffLevel == 0 && (entry.blockUntil.IsZero() || !now.Before(entry.blockUntil)) {
		delete(s.entries, accountID)
		return decision
	}

	s.entries[accountID] = entry
	return decision
}

func (s *openAIOAuth429AIMDState) clear(accountID int64) {
	if s == nil || accountID <= 0 {
		return
	}
	s.mu.Lock()
	delete(s.entries, accountID)
	s.mu.Unlock()
}

func (s *openAIOAuth429AIMDState) isExpiredLocked(entry openAIOAuth429AIMDEntry, now time.Time) bool {
	if !entry.blockUntil.IsZero() && now.Before(entry.blockUntil) {
		return false
	}
	return !entry.lastTouched.IsZero() && !now.Before(entry.lastTouched) && now.Sub(entry.lastTouched) > openAIOAuth429AIMDIdleTTL
}

func (s *openAIOAuth429AIMDState) evictOldestLocked() {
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
