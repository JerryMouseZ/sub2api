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
	return context.WithValue(ctx, gateway429Key{}, &gateway429Budget{settings: settings})
}

func gateway429From(ctx context.Context) *gateway429Budget {
	if ctx == nil {
		return nil
	}
	b, _ := ctx.Value(gateway429Key{}).(*gateway429Budget)
	return b
}

// planGateway429Retry is called only after deciding that a replay is possible.
// The caller owns the single wait. Never add a local backoff on top of an
// upstream delay, or shorten a provider's hint to fit a deadline.
func planGateway429Retry(ctx context.Context, status int, headers http.Header, body []byte, local time.Duration, deadline time.Time, sameAccount bool) (time.Duration, bool) {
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
	delay := local
	var hint time.Duration
	if sameAccount {
		hint, _ = parseUpstreamRetryAfterDelay(headers, body)
		if hint > delay {
			delay = hint
		}
	}
	until, hasDeadline := ctx.Deadline()
	if (sameAccount && hint > openAIOAuth429MaxRetryDelay) || (hasDeadline && time.Until(until) <= delay) || (sameAccount && !deadline.IsZero() && time.Until(deadline) <= delay) {
		// Only stop future switches when a switch itself cannot fit the request deadline.
		if !sameAccount && hasDeadline && time.Until(until) <= delay {
			b.stopped.Store(true)
		}
		return 0, false
	}
	for {
		used := b.used.Load()
		if used >= limit || b.stopped.Load() || ctx.Err() != nil {
			return 0, false
		}
		if b.used.CompareAndSwap(used, used+1) {
			return delay, true
		}
	}
}

// AllowGateway429Retry handles a switch with no separate local timer.
func AllowGateway429Retry(ctx context.Context, status int, headers http.Header, body []byte) bool {
	return waitGateway429Retry(ctx, status, headers, body, 0)
}

func waitGateway429Retry(ctx context.Context, status int, headers http.Header, body []byte, local time.Duration) bool {
	delay, ok := planGateway429Retry(ctx, status, headers, body, local, time.Time{}, false)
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
	return planGateway429Retry(ctx, e.StatusCode, e.ResponseHeaders, e.ResponseBody, local, deadline, sameAccount)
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
	return e != nil && AllowGateway429Retry(ctx, e.StatusCode, e.ResponseHeaders, e.ResponseBody)
}

// IsGateway429 distinguishes a provider 429 from unrelated transport failures.
// Preserve it even when an exhaustion mapper would normally emit 502 or 503.
func (e *UpstreamFailoverError) IsGateway429(ctx context.Context) bool {
	return e != nil && e.StatusCode == http.StatusTooManyRequests && gateway429From(ctx) != nil
}
