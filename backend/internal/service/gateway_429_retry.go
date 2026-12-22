package service

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// MaxGateway429Retries bounds additional sends per inbound request, not per account.
const MaxGateway429Retries = 10

type retry429Cache struct {
	mu      sync.Mutex
	count   int
	expires time.Time
}

func (c *retry429Cache) store(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.count, c.expires = n, time.Now().Add(5*time.Second)
}

// Only called after a 429. Coalesce misses on this instance, and fail closed
// for a missing or unreadable setting. A successful admin write refreshes it
// immediately. Other gateway replicas observe it within the TTL.
func (s *SettingService) gateway429RetryCount(ctx context.Context) int {
	if s == nil || s.settingRepo == nil {
		return 0
	}
	cache := &s.retry429
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if time.Now().Before(cache.expires) {
		return cache.count
	}
	read, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	cfg, err := s.GetRateLimit429CooldownSettings(read)
	if err != nil || cfg == nil {
		cache.count, cache.expires = 0, time.Now().Add(time.Second)
		return 0
	}
	cache.count, cache.expires = cfg.RetryCount, time.Now().Add(5*time.Second)
	return cache.count
}

type gateway429Key struct{}

// All contexts derived from a WebSocket connection refer to this slot. Replace
// the whole budget at a client turn boundary, never on a transport retry.
type gateway429Window struct {
	current atomic.Pointer[gateway429Budget]
}
type gateway429Budget struct {
	settings *SettingService
	used     atomic.Int32
	limit    atomic.Int32
	stopped  atomic.Bool
}

// WithGateway429Budget installs one shared limit across transport attempts,
// same-account backoff, and account switches. Side jobs have no such context.
func WithGateway429Budget(ctx context.Context, settings *SettingService) context.Context {
	if ctx.Value(gateway429Key{}) != nil {
		return ctx
	}
	w := &gateway429Window{}
	w.current.Store(&gateway429Budget{settings: settings})
	return context.WithValue(ctx, gateway429Key{}, w)
}

func gateway429From(ctx context.Context) *gateway429Budget {
	if ctx == nil {
		return nil
	}
	w, _ := ctx.Value(gateway429Key{}).(*gateway429Window)
	if w == nil {
		return nil
	}
	return w.current.Load()
}

// BeginGateway429Turn is only for a newly received WebSocket client request.
// HTTP middleware, retries of the same frame and background jobs never call it.
func BeginGateway429Turn(ctx context.Context) {
	if b := gateway429From(ctx); b != nil {
		w := ctx.Value(gateway429Key{}).(*gateway429Window)
		w.current.Store(&gateway429Budget{settings: b.settings})
	}
}

// Preview a possible retry without charging a slot or changing its scope.
// The caller owns the single wait. Never add a local backoff on top of an
// upstream delay, or shorten a provider's hint to fit a deadline.
func previewGateway429Retry(ctx context.Context, status int, headers http.Header, body []byte, local time.Duration, deadline time.Time) (time.Duration, bool) {
	if status != http.StatusTooManyRequests {
		return local, true
	}
	b := gateway429From(ctx)
	if b == nil {
		return local, true
	}
	if ctx.Err() != nil || b.stopped.Load() {
		return 0, false
	}
	limit := int32(b.settings.gateway429RetryCount(ctx))
	b.limit.Store(limit)
	if ctx.Err() != nil || b.stopped.Load() || b.used.Load() >= limit {
		return 0, false
	}
	hint, _ := parseUpstreamRetryAfterDelay(headers, body)
	delay := local
	if hint > delay {
		delay = hint
	}
	until, hasDeadline := ctx.Deadline()
	if hint > openAIOAuth429MaxRetryDelay || (hasDeadline && time.Until(until) <= delay) || (!deadline.IsZero() && time.Until(deadline) <= delay) {
		return 0, false
	}
	return delay, true
}

// The transport may discover a policy rejection or a terminal result while
// planning a retry. Re-check the limit only when it commits to the next send.
func takeGateway429Retry(ctx context.Context, status int) bool {
	if status != http.StatusTooManyRequests {
		return true
	}
	b := gateway429From(ctx)
	if b == nil {
		return true
	}
	if ctx.Err() != nil || b.stopped.Load() {
		return false
	}
	limit := int32(b.settings.gateway429RetryCount(ctx))
	b.limit.Store(limit)
	for {
		used := b.used.Load()
		if used >= limit || b.stopped.Load() || ctx.Err() != nil {
			return false
		}
		if b.used.CompareAndSwap(used, used+1) {
			return true
		}
	}
}

func planGateway429Retry(ctx context.Context, status int, headers http.Header, body []byte, local time.Duration, deadline time.Time) (time.Duration, bool) {
	delay, ok := previewGateway429Retry(ctx, status, headers, body, local, deadline)
	if !ok || !takeGateway429Retry(ctx, status) {
		return 0, false
	}
	return delay, true
}

// AllowGateway429Retry handles a switch with no separate local timer.
func AllowGateway429Retry(ctx context.Context, status int, headers http.Header, body []byte) bool {
	allowed := waitGateway429Retry(ctx, status, headers, body, 0)
	if !allowed && status == http.StatusTooManyRequests {
		// A rejected unscoped provider wait must not disappear in another layer.
		if b := gateway429From(ctx); b != nil {
			b.stopped.Store(true)
		}
	}
	return allowed
}

func waitGateway429Retry(ctx context.Context, status int, headers http.Header, body []byte, local time.Duration) bool {
	delay, ok := planGateway429Retry(ctx, status, headers, body, local, time.Time{})
	if !ok || delay <= 0 {
		return ok
	}
	return sleepWithContext(ctx, delay) == nil
}

// GatewayRetryDelay combines the provider and local timers for one actual
// replay. Only same-account retries are constrained by the account deadline.
func (e *UpstreamFailoverError) GatewayRetryDelay(ctx context.Context, local time.Duration, sameAccount bool) (time.Duration, bool) {
	if e == nil {
		return 0, false
	}
	var deadline time.Time
	if sameAccount {
		deadline = e.SameAccountRetryDeadline
	}
	headers, body := e.ResponseHeaders, e.ResponseBody
	if !sameAccount && e.Scope == GatewayFailureScopeAccount {
		// Only an explicitly account-scoped hint is local to the failed route.
		// Provider, request and unknown scopes retain the original floor.
		headers, body = nil, nil
	}
	return planGateway429Retry(ctx, e.StatusCode, headers, body, local, deadline)
}

// GatewayRetryLogLimit reports the tighter of the provider and request limits
// after admission. Deadline-only OAuth retries used to appear as -1.
func (e *UpstreamFailoverError) GatewayRetryLogLimit(ctx context.Context, local int) int {
	if e == nil || e.StatusCode != http.StatusTooManyRequests {
		return local
	}
	b := gateway429From(ctx)
	if b == nil {
		return local
	}
	n := int(b.limit.Load())
	if local < 0 || local > n {
		return n
	}
	return local
}

func (e *UpstreamFailoverError) AllowGatewayRetry(ctx context.Context) bool {
	if e == nil {
		return false
	}
	if e.Scope == GatewayFailureScopeAccount {
		return AllowGateway429Retry(ctx, e.StatusCode, nil, nil)
	}
	return AllowGateway429Retry(ctx, e.StatusCode, e.ResponseHeaders, e.ResponseBody)
}

// IsGateway429 distinguishes a provider 429 from unrelated transport failures.
// Preserve it even when an exhaustion mapper would normally emit 502 or 503.
func (e *UpstreamFailoverError) IsGateway429(ctx context.Context) bool {
	return e != nil && e.StatusCode == http.StatusTooManyRequests && gateway429From(ctx) != nil
}
