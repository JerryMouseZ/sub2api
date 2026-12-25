package service

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestChatCompletionsBridge_UsageAndDoneShareTerminalFlush(t *testing.T) {
	for _, tc := range []struct {
		name     string
		interval int
	}{
		{"synchronous_reader", 0},
		{"timed_reader", 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-4o-mini\",\"status\":\"in_progress\"}}\n\n" +
				"data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n" +
				"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-4o-mini\",\"status\":\"completed\",\"usage\":{\"input_tokens\":9,\"output_tokens\":4,\"total_tokens\":13}}}\n\n"
			resp := &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(upstream)),
			}
			writer := newOpenAIResponseFlushRecorder()
			c, _ := gin.CreateTestContext(writer)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			svc := &OpenAIGatewayService{cfg: &config.Config{Gateway: config.GatewayConfig{StreamDataIntervalTimeout: tc.interval}}}

			result, err := svc.handleChatStreamingResponse(resp, c, &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey},
				"gpt-4o-mini", "gpt-4o-mini", "gpt-4o-mini", time.Now(), 0)
			require.NoError(t, err)
			require.Equal(t, 9, result.Usage.InputTokens)
			require.Equal(t, 4, result.Usage.OutputTokens)
			body, flushes := writer.snapshot()
			require.Len(t, flushes, 2, "only the content and terminal flushes are needed")
			require.Contains(t, flushes[0], `"content":"hello"`)
			require.NotContains(t, flushes[0], "data: [DONE]")
			require.Equal(t, body, flushes[1])
			require.Contains(t, body, `"finish_reason":"stop"`)
			require.Contains(t, body, `"prompt_tokens":9`)
			require.Contains(t, body, `"completion_tokens":4`)
			require.True(t, strings.HasSuffix(body, "data: [DONE]\n\n"))
			require.Equal(t, 1, strings.Count(body, "data: [DONE]"))
		})
	}
}
