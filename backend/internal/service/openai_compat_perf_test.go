//go:build unit

package service

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/stretchr/testify/require"
)

func TestCompatSeedMatchesPreviousVersion(t *testing.T) {
	for _, raw := range []string{
		`"hello"`, `null`, `"a<b>&"`, `"汉字🚀"`, `"\u0061\n"`, `[{"type":"text","text":"你好","n":1.00e+2}]`, `{"b":1,"a":2,"b":3}`, `{"bad":1,} trailing `, `["bad"`, `[null,true,42,"abc"]`, ``,
		strings.Repeat("[", 1024) + "1" + strings.Repeat("]", 1024),
	} {
		req := &apicompat.ChatCompletionsRequest{Model: "gpt-6-astra", ReasoningEffort: " high ",
			ToolChoice: json.RawMessage("\"auto\""),
			Messages: []apicompat.ChatMessage{
				{Role: "system", Content: json.RawMessage("\"sys\"")},
				{Role: "user", Content: json.RawMessage(raw)},
				{Role: "assistant", Content: json.RawMessage("\"ignored\"")},
				{Role: "user", Content: json.RawMessage("\"ignored\"")},
				{Role: "system", Content: json.RawMessage(raw)},
			}}
		for _, model := range []string{"", "gpt-6-astra", "gpt-5.4"} {
			require.Equal(t, referenceCompatPromptSeed(req, model), deriveCompatPromptCacheKey(req, model), "sample %q", raw)
		}
	}
}

func TestSamplingFastPathHonorsEscapes(t *testing.T) {
	for _, raw := range []string{`{"t\u0065mperature":0.8}`, `{"top\u005fp":0.6}`, `{"include":["message.output_text.log\u0070robs"]}`} {
		_, changed, err := normalizeGPT6ResponsesSampling([]byte(raw), "gpt-6.3-astra")
		require.NoError(t, err)
		require.True(t, changed, raw)
	}
}

func referenceCompatPromptSeed(req *apicompat.ChatCompletionsRequest, mappedModel string) string {
	if req == nil {
		return ""
	}

	normalizedModel := normalizeCodexModel(strings.TrimSpace(mappedModel))
	if normalizedModel == "" {
		normalizedModel = normalizeCodexModel(strings.TrimSpace(req.Model))
	}
	if normalizedModel == "" {
		normalizedModel = strings.TrimSpace(req.Model)
	}

	seedParts := []string{"model=" + normalizedModel}
	if req.ReasoningEffort != "" {
		seedParts = append(seedParts, "reasoning_effort="+strings.TrimSpace(req.ReasoningEffort))
	}
	if len(req.ToolChoice) > 0 {
		seedParts = append(seedParts, "tool_choice="+normalizeCompatSeedJSON(req.ToolChoice))
	}
	if len(req.Tools) > 0 {
		if raw, err := json.Marshal(req.Tools); err == nil {
			seedParts = append(seedParts, "tools="+normalizeCompatSeedJSON(raw))
		}
	}
	if len(req.Functions) > 0 {
		if raw, err := json.Marshal(req.Functions); err == nil {
			seedParts = append(seedParts, "functions="+normalizeCompatSeedJSON(raw))
		}
	}

	firstUserCaptured := false
	for _, msg := range req.Messages {
		switch strings.TrimSpace(msg.Role) {
		case "system":
			seedParts = append(seedParts, "system="+normalizeCompatSeedJSON(msg.Content))
		case "user":
			if !firstUserCaptured {
				seedParts = append(seedParts, "first_user="+normalizeCompatSeedJSON(msg.Content))
				firstUserCaptured = true
			}
		}
	}

	return compatPromptCacheKeyPrefix + hashSensitiveValueForLog(strings.Join(seedParts, "|"))
}

func BenchmarkChatHotPath(b *testing.B) {
	for _, kib := range []int{512, 1331, 3072, 8192} {
		text := strings.Repeat("0123456789abcdef", kib*64)
		body := []byte(`{"model":"gpt-6.3-astra","messages":[{"role":"system","content":"short"},{"role":"user","content":"` + text + `"}]}`)
		var chat apicompat.ChatCompletionsRequest
		if err := parseChatRequestForBridge(body, PlatformOpenAI, &chat); err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("seed/%dKiB", kib), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if deriveCompatPromptCacheKey(&chat, chat.Model) == "" {
					b.Fatal("empty seed")
				}
			}
		})
		b.Run(fmt.Sprintf("parse_convert_sample/%dKiB", kib), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var req apicompat.ChatCompletionsRequest
				if err := parseChatRequestForBridge(body, PlatformOpenAI, &req); err != nil {
					b.Fatal(err)
				}
				if deriveCompatPromptCacheKey(&req, req.Model) == "" {
					b.Fatal("empty seed")
				}
				r, err := chatCompletionsToResponses(nil, &req)
				if err != nil {
					b.Fatal(err)
				}
				buf, err := json.Marshal(r)
				if err != nil {
					b.Fatal(err)
				}
				if _, _, err = normalizeGPT6ResponsesSampling(buf, req.Model); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Exercise history-heavy inputs separately from a single plain user string.
func BenchmarkChatHistoryShapes(b *testing.B) {
	for _, tc := range []struct {
		typ   string
		n     int
		text  string
		array bool
	}{
		{"multi", 40, "plain sample data 0123456789", false},
		{"escaped", 40, "中文代码示例\nif (foo < bar && baz > 1) { return \"ok\"; }\n", false},
		{"parts", 40, "test example 嵌套文本 0123456789", true},
	} {
		msgs := []map[string]any{}
		unit, _ := json.Marshal(tc.text)
		size := 1457 * 1024 / tc.n
		for i := 0; i < tc.n; i++ {
			raw := strings.Repeat(tc.text, size/(len(unit)-2))
			var value any = raw
			if tc.array {
				value = []map[string]string{{"type": "text", "text": raw}}
			}
			role := "user"
			if i == 0 {
				role = "system"
			} else if i%2 == 0 {
				role = "assistant"
			}
			msgs = append(msgs, map[string]any{"role": role, "content": value})
		}
		body, err := json.Marshal(map[string]any{"model": "gpt-6.3-astra", "stream": true, "messages": msgs})
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.typ, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(body)))
			for b.Loop() {
				var req apicompat.ChatCompletionsRequest
				if err := parseChatRequestForBridge(body, PlatformOpenAI, &req); err != nil {
					b.Fatal(err)
				}
				if deriveCompatPromptCacheKey(&req, req.Model) == "" {
					b.Fatal("empty")
				}
				r, err := chatCompletionsToResponses(nil, &req)
				if err != nil {
					b.Fatal(err)
				}
				buf, err := json.Marshal(r)
				if err != nil {
					b.Fatal(err)
				}
				if _, _, err = normalizeGPT6ResponsesSampling(buf, req.Model); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(body)), "bytes/req")
		})
	}
}
