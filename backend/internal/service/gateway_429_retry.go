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

// AllowGateway429Retry must be checked once at each decision to replay a 429.
// A lower-level loop that declines a retry leaves the exhausted budget in place
// for the outer failover loop. Existing account limits can only narrow it.
func AllowGateway429Retry(ctx context.Context, status int, headers http.Header, body []byte) bool {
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
	limit := b.settings.gateway429RetryCount(ctx)
	b.limit.Store(int32(limit))
	if int(b.used.Add(1)) > limit {
		// Never revoke a permit already issued to a concurrent attempt.
		return false
	}
	// Never shorten a provider cooldown to fit a local retry window.
	if delay, ok := parseUpstreamRetryAfterDelay(headers, body); ok && delay > 0 {
		if until, ok := ctx.Deadline(); delay > openAIOAuth429MaxRetryDelay || (ok && time.Until(until) <= delay) {
			// Some transports cannot preserve the original headers on failover.
			// A rejected cooldown must remain terminal at the next layer.
			b.stopped.Store(true)
			return false
		}
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
		}
	}
	return ctx.Err() == nil && !b.stopped.Load()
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
