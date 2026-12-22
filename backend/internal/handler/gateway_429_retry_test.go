//go:build unit

package handler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// Both accounts in this fixture are eligible. A 429 must never leak into
// "no eligible account" handling after the request budget has been consumed.
func TestGateway429RetryActualSends(t *testing.T) {
	for _, chat := range []bool{true, false} {
		for _, stream := range []bool{false, true} {
			for _, limit := range []int{0, 1} {
				t.Run(fmt.Sprintf("chat=%t/stream=%t/limit=%d", chat, stream, limit), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
					defer cancel()
					settings := service.NewSettingService(&gateway429Repo{count: limit}, nil)
					ctx = service.WithGateway429Budget(ctx, settings)
					upstream := &excelBPSFailoverUpstream{answer: func(int) *http.Response {
						hint := ""
						if limit == 0 {
							hint = "4"
						}
						return excelBPS429(hint)
					}}
					repo := &initialAdmissionRepo{}
					h := newInitialAdmissionHandler(t, repo, upstream)
					c, w := newExcelBPSFailoverTestContext(ctx, stream)
					if chat {
						request := fmt.Sprintf(`{"model":"gpt-6-astra","stream":%t,"messages":[{"role":"user","content":"hello"}]}`, stream)
						c.Request.URL.Path = "/v1/chat/completions"
						c.Request.Body = io.NopCloser(strings.NewReader(request))
						c.Request.ContentLength = int64(len(request))
						h.ChatCompletions(c)
					} else {
						h.Responses(c)
					}
					require.NoError(t, ctx.Err())
					require.Len(t, upstream.calls(), limit+1)
					require.Equal(t, 429, w.Code, w.Body.String())
					require.Contains(t, w.Body.String(), "rate_limit_error")
					require.NotContains(t, w.Body.String(), "PRIVATE_UPSTREAM")
					if limit == 0 {
						require.Equal(t, "4", w.Header().Get("Retry-After"))
					}
					repo.slots.mu.Lock()
					defer repo.slots.mu.Unlock()
					require.Equal(t, repo.slots.accountAcquireCalls, repo.slots.accountReleaseCalls)
				})
			}
		}
	}
}

type gateway429Repo struct {
	service.SettingRepository
	count int
}

func (r *gateway429Repo) GetValue(_ context.Context, key string) (string, error) {
	if key != service.SettingKeyRateLimit429CooldownSettings {
		return "", service.ErrSettingNotFound
	}
	return fmt.Sprintf(`{"retry_count":%d,"enabled":false,"cooldown_seconds":5}`, r.count), nil
}

func TestGateway429BudgetStopsCommonFailover(t *testing.T) {
	ctx := service.WithGateway429Budget(t.Context(), nil)
	state := NewFailoverState(5, false)
	err := &service.UpstreamFailoverError{StatusCode: 429, RetryableOnSameAccount: true, SameAccountRetryDeadline: time.Now().Add(time.Minute)}
	require.Equal(t, FailoverExhausted, state.HandleFailoverError(ctx, nil, 1, service.PlatformOpenAI, 3, err))
	require.Empty(t, state.SameAccountRetryCount)
	require.Zero(t, state.SwitchCount)
	require.Same(t, err, state.LastFailoverErr)
}
