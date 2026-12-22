//go:build unit

package handler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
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

func TestGateway429ExhaustionBeatsCapacityMapping(t *testing.T) {
	for _, route := range []string{"openai", "messages", "chat", "responses", "generic", "gemini"} {
		t.Run(route, func(t *testing.T) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequestWithContext(service.WithGateway429Budget(t.Context(), nil), http.MethodPost, "/v1/chat/completions", nil)
			f := &service.UpstreamFailoverError{StatusCode: 429, ClientStatusCode: 503, ClientMessage: "PRIVATE_UPSTREAM", RequestScopedTransient: true, ResponseHeaders: http.Header{"Retry-After": {"3"}}}
			oa := new(OpenAIGatewayHandler)
			g := new(GatewayHandler)
			switch route {
			case "openai":
				oa.handleFailoverExhausted(c, f, false)
			case "messages":
				oa.handleAnthropicFailoverExhausted(c, f, false)
			case "chat":
				g.handleCCFailoverExhausted(c, f, false)
			case "responses":
				g.handleResponsesFailoverExhausted(c, f, false)
			case "generic":
				g.handleFailoverExhausted(c, f, service.PlatformAnthropic, false)
			case "gemini":
				g.handleGeminiFailoverExhausted(c, f)
			}
			require.Equal(t, http.StatusTooManyRequests, rec.Code, rec.Body.String())
			require.NotContains(t, rec.Body.String(), "PRIVATE_UPSTREAM")
			require.Equal(t, "3", rec.Header().Get("Retry-After"))
		})
	}
}

// Keep both clocks virtual. A one-second Retry-After and a one-second
// same-account backoff represent the same interval.
func TestGateway429SingleWait(t *testing.T) {
	for _, tc := range []struct {
		name             string
		same             bool
		local, remaining time.Duration
		switches, limit  int
		want             time.Duration
		action           FailoverAction
	}{
		{"same", true, time.Second, 4 * time.Second, 1, 1, time.Second, FailoverContinue},
		{"fits_only_once", true, time.Second, 1500 * time.Millisecond, 1, 1, time.Second, FailoverContinue},
		{"longer_local", true, 2 * time.Second, 3 * time.Second, 1, 1, 2 * time.Second, FailoverContinue},
		{"switch", false, 0, 2 * time.Second, 1, 1, 0, FailoverContinue},
		{"exhausted_switches", false, 0, 2 * time.Second, 0, 1, 0, FailoverExhausted},
		{"no_retries", true, time.Second, 4 * time.Second, 1, 0, 0, FailoverExhausted},
		{"insufficient_time_switches", true, time.Second, 900 * time.Millisecond, 1, 1, 0, FailoverContinue},
		{"insufficient_time_no_switch", true, time.Second, 900 * time.Millisecond, 0, 1, 0, FailoverExhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), tc.remaining)
				defer cancel()
				ctx = service.WithGateway429Budget(ctx, service.NewSettingService(&gateway429Repo{count: tc.limit}, nil))
				state := NewFailoverState(tc.switches, false)
				fail := &service.UpstreamFailoverError{StatusCode: 429, ResponseHeaders: http.Header{"Retry-After": {"1"}}, RetryableOnSameAccount: tc.same, SameAccountRetryDelay: tc.local}
				start := time.Now()
				require.Equal(t, tc.action, state.HandleFailoverError(ctx, nil, 1, service.PlatformOpenAI, 1, fail))
				require.Equal(t, tc.want, time.Since(start))
				require.NoError(t, ctx.Err())
				if tc.action == FailoverContinue {
					require.False(t, fail.AllowGatewayRetry(ctx))
				}
			})
		})
	}
}
