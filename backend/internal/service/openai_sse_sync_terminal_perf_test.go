package service

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestSSESyncTerminalParity(t *testing.T) {
	readErr := errors.New("interrupted read")
	pending := strings.TrimSpace(bufferedSSEPoolEvent)
	for _, tc := range []struct {
		name, input string
		tail, want  error
		terminal    bool
	}{
		{"too long", strings.Repeat("x", 128<<10) + "\n" + bufferedSSEPoolEvent, readErr, bufio.ErrTooLong, false},
		{"truncated EOF", `data: {"type":`, io.EOF, nil, false},
		{"pending before error", pending, readErr, readErr, false},
		{"complete before error", bufferedSSEPoolEvent, readErr, nil, true},
		{"done discards pending", pending + "\ndata: [DONE]\n" + bufferedSSEPoolEvent, readErr, nil, false},
		{"EOF without newline", pending, io.EOF, nil, true},
		{"canceled", "", context.Canceled, context.Canceled, false},
		{"deadline", pending + "\n", context.DeadlineExceeded, context.DeadlineExceeded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var syncResult []any
			for _, interval := range []int{0, 60} {
				svc := &OpenAIGatewayService{cfg: &config.Config{}}
				svc.cfg.Gateway.MaxLineSize = 96 << 10
				svc.cfg.Gateway.StreamDataIntervalTimeout = interval
				body := io.NopCloser(io.MultiReader(strings.NewReader(tc.input), iotest.ErrReader(tc.tail)))
				response, usage, acc, prior, kind, raw, err := svc.readOpenAICompatBufferedTerminal(&http.Response{Body: body}, nil, nil, "parity", "")
				require.ErrorIs(t, err, tc.want)
				if tc.want != nil {
					var wrapped *openAICompatBufferedReadError
					require.ErrorAs(t, err, &wrapped)
				}
				if tc.terminal {
					require.NotNil(t, response)
					require.Equal(t, "resp_pool", response.ID)
					require.Equal(t, 7, usage.OutputTokens)
					require.Equal(t, "response.completed", kind)
					require.Equal(t, bufferedSSEPoolPayload, string(raw))
				} else {
					require.Nil(t, response)
					require.Empty(t, kind)
					require.Nil(t, raw)
				}
				result := []any{response, usage, acc, prior, kind, raw, err}
				if interval == 0 {
					syncResult = result
				} else {
					require.Equal(t, syncResult, result)
				}
			}
		})
	}
}

func sseSyncBridgeBody(fields string) []byte {
	const prefix = `{"input":"`
	suffix := `"` + fields + `}`
	return []byte(prefix + strings.Repeat("x", 1370000-len(prefix)-len(suffix)) + suffix)
}

func TestSSESyncTerminalBridgePrefilter(t *testing.T) {
	for _, tc := range []struct {
		name, fields string
		want         bool
	}{
		{"missing", "", false},
		{"literal", `,"prompt_cache_key":" anthropic-metadata-123 "`, true},
		{"escaped", `,"prompt_c\u0061che_key":"anthropic-cache-123"`, true},
		{"escaped value", `,"prompt_cache_key":"\u0061nthropic-digest-123"`, true},
		{"other key", `,"prompt_cache_key":"synthetic"`, false},
		{"nested", `,"other":{"prompt_cache_key":"anthropic-cache-123"}`, false},
		{"marker", `,"note":"` + openAICompatClaudeCodeTodoGuardMarker + `"`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := sseSyncBridgeBody(tc.fields)
			original := bytes.Contains(body, []byte(openAICompatClaudeCodeTodoGuardMarker)) || isOpenAICompatMessagesBridgePromptCacheKey(gjson.GetBytes(body, "prompt_cache_key").String())
			require.Equal(t, tc.want, original)
			require.Equal(t, original, isOpenAICompatMessagesBridgeBody(body))
		})
	}
}

func BenchmarkSSESyncTerminal(b *testing.B) {
	for _, tc := range []struct {
		name     string
		interval int
	}{{"sync", 0}, {"async", 60}} {
		b.Run(tc.name, func(b *testing.B) {
			svc := &OpenAIGatewayService{cfg: &config.Config{}}
			svc.cfg.Gateway.StreamDataIntervalTimeout = tc.interval
			b.ReportAllocs()
			for b.Loop() {
				body := io.NopCloser(strings.NewReader(bufferedSSEPoolEvent))
				response, usage, _, _, _, _, err := svc.readOpenAICompatBufferedTerminal(&http.Response{Body: body}, nil, nil, "bench", "")
				if err != nil || response == nil || usage.OutputTokens != 7 {
					b.Fatalf("unexpected terminal: %v, %v", response, err)
				}
			}
		})
	}
}

func BenchmarkMessagesBridgePrefilter1370KB(b *testing.B) {
	body := sseSyncBridgeBody("")
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		if isOpenAICompatMessagesBridgeBody(body) {
			b.Fatal("unexpected bridge")
		}
	}
}
