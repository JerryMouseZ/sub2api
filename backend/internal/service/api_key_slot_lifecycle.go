package service

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
)

// APIKeySlotRefreshCache is optional so stats-only cache implementations remain
// compatible. The cache owns TTL units and chooses a cadence below its expiry.
type APIKeySlotRefreshCache interface {
	APIKeySlotRefreshInterval() time.Duration
	RefreshAPIKeySlot(context.Context, int64, string) (bool, error)
}

// apiKeySlotRenewal mirrors inflightHoldRenewal: short requests finish before
// the first refresh interval and cancel the timer in-place without spawning a
// goroutine, allocating channels, or attaching to parent ctx.
type apiKeySlotRenewal struct {
	mu         sync.Mutex
	timer      *time.Timer
	stopped    bool
	stop, done chan struct{}
	deleted    atomic.Bool
	cache      APIKeyConcurrencyCache
	apiKeyID   int64
	requestID  string
}

func (h *apiKeySlotRenewal) deleteOnce() {
	if h.deleted.CompareAndSwap(false, true) {
		releaseAPIKeySlot(h.cache, h.apiKeyID, h.requestID)
	}
}

func (h *apiKeySlotRenewal) stopRenewal() {
	if h == nil {
		return
	}
	h.mu.Lock()
	if !h.stopped {
		h.stopped = true
		if h.timer != nil {
			h.timer.Stop()
		}
		if h.stop != nil {
			close(h.stop)
		}
	}
	done := h.done
	h.mu.Unlock()
	if done != nil {
		<-done
	}
}

func (h *apiKeySlotRenewal) release() {
	h.stopRenewal()
	h.deleteOnce()
}

// keepAPIKeySlotState returns the full stop+delete release and a stop-only
// pause used by the Live transfer: the stats-only member becomes the Live
// member atomically, so the worker must be joined without deleting the
// successor. An externally removed member is still recorded as a cleanup
// exactly once.
func keepAPIKeySlotState(ctx context.Context, cache APIKeyConcurrencyCache, apiKeyID int64, requestID string) (release func(), pause func()) {
	if ctx == nil {
		ctx = context.Background()
	}
	h := &apiKeySlotRenewal{
		cache:     cache,
		apiKeyID:  apiKeyID,
		requestID: requestID,
	}

	refresh, ok := cache.(APIKeySlotRefreshCache)
	if !ok {
		return h.deleteOnce, noopRelease
	}
	interval := refresh.APIKeySlotRefreshInterval()
	if interval <= 0 || ctx.Err() != nil {
		return h.deleteOnce, noopRelease
	}

	h.mu.Lock()
	h.timer = time.AfterFunc(interval, func() {
		h.mu.Lock()
		if h.stopped || ctx.Err() != nil {
			h.mu.Unlock()
			return
		}
		stop, done := make(chan struct{}), make(chan struct{})
		h.stop, h.done = stop, done
		h.mu.Unlock()
		defer close(done)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			default:
			}
			opCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			exists, err := refresh.RefreshAPIKeySlot(opCtx, apiKeyID, requestID)
			cancel()
			if err != nil {
				logger.LegacyPrintf("service.concurrency", "Warning: failed to refresh api key slot for %d (req=%s): %v", apiKeyID, requestID, err)
			} else if !exists {
				// A manually removed or expired member must never be recreated.
				h.deleteOnce()
				return
			}
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	})
	h.mu.Unlock()

	return h.release, h.stopRenewal
}

func releaseAPIKeySlot(cache APIKeyConcurrencyCache, apiKeyID int64, requestID string) {
	// An ambiguous write or delete is safe to compensate with the same exact ID.
	// Bound the entire cleanup, including backoff, independently of the request.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		opCtx, stop := context.WithTimeout(ctx, time.Second)
		err = cache.ReleaseAPIKeySlot(opCtx, apiKeyID, requestID)
		stop()
		if err == nil {
			return
		}
		if attempt < 2 {
			timer := time.NewTimer(time.Duration(attempt+1) * 100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
		if ctx.Err() != nil {
			break
		}
	}
	logger.LegacyPrintf("service.concurrency", "Warning: failed to release api key slot for %d (req=%s) after bounded retries: %v", apiKeyID, requestID, err)
}
