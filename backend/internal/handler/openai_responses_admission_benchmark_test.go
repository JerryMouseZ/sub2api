package handler

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestConcurrencyErrorRejectionSource(t *testing.T) {
	h := new(OpenAIGatewayHandler)
	for _, tc := range []struct {
		source string
		err    error
	}{
		{"key_queue", &service.APIKeyQueueError{Kind: service.APIKeyQueueErrorTimeout}},
		{"user_queue", &WaitQueueFullError{SlotType: "user"}},
		{"account_queue", &WaitQueueFullError{SlotType: "account"}},
		{"key_concurrency", &ConcurrencyError{SlotType: "API key"}},
		{"user_concurrency", &ConcurrencyError{SlotType: "user"}},
		{"account_concurrency", &ConcurrencyError{SlotType: "account"}},
		{"concurrency", &ConcurrencyError{SlotType: "unknown-123"}},
		{"policy", nil}, {"upstream", nil},
	} {
		t.Run(tc.source, func(t *testing.T) {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
			switch tc.source {
			case "policy":
				h.handleStreamingAwareError(c, 429, "rate_limit_error", "denied", false)
			case "upstream":
				h.handleFailoverExhausted(c, &service.UpstreamFailoverError{StatusCode: 429}, false)
			default:
				h.handleConcurrencyError(c, fmt.Errorf("wrapped: %w", tc.err), "user", false)
			}
			require.Equal(t, 429, w.Code)
			require.Equal(t, tc.source, w.Result().Header.Get(openAIRejectionSource))
		})
	}
}

// Exercise the HTTP error path separately from the repository's primary reads.
func BenchmarkOpenAIResponsesAdmissionRejection(b *testing.B) {
	for _, workers := range []int{1, 32, 256} {
		b.Run(fmt.Sprintf("callers=%d", workers), func(b *testing.B) {
			h := new(OpenAIGatewayHandler)
			err := &WaitQueueFullError{SlotType: "user"}
			var wg sync.WaitGroup
			b.ReportAllocs()
			for i := range workers {
				wg.Go(func() {
					req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
					for j := i; j < b.N; j += workers {
						w := httptest.NewRecorder()
						c, _ := gin.CreateTestContext(w)
						c.Request = req
						h.handleConcurrencyError(c, err, "user", false)
						if w.Code != 429 || w.Header().Get(openAIRejectionSource) != "user_queue" {
							b.Error("missing queue rejection")
							return
						}
					}
				})
			}
			wg.Wait()
		})
	}
}
