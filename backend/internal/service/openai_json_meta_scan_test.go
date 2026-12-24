//go:build unit

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestJSONMetaScanEffort(t *testing.T) {
	body := []byte(`{"reasoning_effort":"low","inpu\u0074":[null,"text",{"t\u0079pe":"configuration_update","reasoning":{"effort":" high "}},{"type":"message"},{"type":"configuration_update","reasoning":{"effort":"future"}}]}`)
	for _, tc := range []struct {
		accept func(string) bool
		index  int
		value  string
	}{
		{nil, 4, "future"}, {recognizedResponsesEffort("gpt-5"), 2, "high"},
	} {
		idx, value := latestResponsesInputEffort(body, tc.accept)
		require.Equal(t, tc.index, idx)
		require.Equal(t, tc.value, value)
		idx, value = latestInputArrayEffort(gjson.GetBytes(body, "input"), tc.accept)
		require.Equal(t, tc.index, idx)
		require.Equal(t, tc.value, value)
	}
	require.Equal(t, "future", explicitRequestedReasoningEffortFromBody(body))
	require.Equal(t, "high", explicitRequestedReasoningEffortFromBody([]byte(`{"reasoning":{},"reasoning":{"effort":"high"},"reasoning_effort":"medium"}`)))
	require.Equal(t, "medium", explicitRequestedReasoningEffortFromBody([]byte(`{"reasoning":{"effort":null},"reasoning":{"effort":"high"},"reasoning_effort":"medium"}`)))
}

func TestJSONMetaScanDeepSeek(t *testing.T) {
	for _, raw := range []string{
		`[]`, `{"response":{},"input":[`, `{"response":{}} true`,
		`{"resp\u006fnse":{}}`, `{"TITLE":{}}`, `{"safety_check":false}`,
		`{"tools":[{"Type":"deepseek_web_search"}]}`,
		`{"tools":[{"children":[{"type":"deepseek_read_url"}],"type":"namespace"}]}`,
		`{"messages":[{"role":"syst\u0065m","tools":[{"type":"deepseek_read_url"}]}]}`,
		`{"input":[{"tools":[{"type":"deepseek_web_search"}],"type":"tool_search_output"}]}`,
		`{"input":[{"type":"additional_tools","tools":[{"t\u0079pe":"deepseek_web_search"}]}]}`,
	} {
		skip, response := scanDeepSeekObjectFast([]byte(raw), false, false)
		require.False(t, skip, raw)
		require.False(t, response, raw)
	}
	for _, raw := range []string{
		`{"messages":[{"role":"user","tools":[{"type":"deepseek_read_url"}]}]}`,
		`{"input":[{"type":"message","content":"deepseek_web_search"}]}`,
		`{"tools":[{"type":"function","name":"deepseek_web_search"}]}`,
	} {
		body := []byte(raw)
		skip, _ := scanDeepSeekObjectFast(body, false, false)
		require.True(t, skip)
		require.Same(t, &body[0], &filterDeepSeekRequest(body, nil)[0])
	}
}

func TestJSONMetaScanFileHistory(t *testing.T) {
	for _, key := range []string{"messages", "MESSAGES", "meſſageſ", `me\u017f\u0073ages`} {
		body := []byte(`{"messages":[{"role":"user","content":"` + strings.Repeat("x", 2048) + `"}],"` + key + `":[{"content":[{"type":"file","fi\u006ce_Id":"owned"}]}]}`)
		env, ok := ParseOpenAIRequestEnvelope(body)
		require.True(t, ok)
		require.False(t, plainMessagesWithoutFiles(WithOpenAIRequestEnvelope(t.Context(), env), body))
		require.Equal(t, []string{"owned"}, deepseekFileIDs(body, APIProtocolChatCompletions))
		require.Equal(t, issue1160DeepseekFileIDsBaseline(body, APIProtocolChatCompletions), deepseekFileIDs(body, APIProtocolChatCompletions))
		truncated := body[:len(body)-1]
		require.False(t, walkJSONMeta(truncated, nil))
		require.Equal(t, issue1160DeepseekFileIDsBaseline(truncated, APIProtocolChatCompletions), deepseekFileIDs(truncated, APIProtocolChatCompletions))
	}
}

func TestJSONMetaScanPayloadParity(t *testing.T) {
	for _, raw := range []string{
		`{"messages":[{"content":"a\"b\\"}],"service\u005ftier":"fast","service_tier":"flex","prompt_cache_key":" outer ","response":{"prompt_cache_key":"inner"}}`,
		`{"type":" Response.Create ","response":{"metadata":{"user_id":"metadata"},"prompt_cache_key":"inner"},"prompt_cache_key":"outer"}`,
		`{"type":"response.update","response":{"prompt_cache_key":" ","metadata":{"user_id":"{\"session_id\":\"nested\"}"}}}`,
		`{"metadata":{},"metadata":{"user_id":"late"},"type":"http","response":{"prompt_cache_key":"ignored"}}`,
		`{"service_tier":"priority","metadata":{"user_id":"id"},"messages":[`,
	} {
		body := []byte(raw)
		view := openAIRequestPayloadView(body)
		want := strings.TrimSpace(view.Get("prompt_cache_key").String())
		if want == "" {
			want = openCodeSessionIDFromMetadataUserID(view.Get("metadata.user_id").String())
		}
		require.Equal(t, want, openCodeSessionIDFromPayload(body), raw)
		require.Equal(t, gjson.GetBytes(body, "service_tier").String(), rawOpenAIServiceTierFromBody(body), raw)
	}
}

func TestJSONMetaScanQuoteJump(t *testing.T) {
	body := []byte(`{"messages":[{"role":"user","content":"\": [ \u0061` + strings.Repeat("x", 1436549) + `\\"}],"input":[{"type":"message","content":"file_id"}]}`)
	require.True(t, json.Valid(body))
	require.True(t, walkJSONMeta(body, nil))
	prompt := []byte(`{"input":"\u0061` + strings.Repeat("x", 1436549) + `"}`)
	for name, fn := range map[string]func(){
		"string input": func() { explicitRequestedReasoningEffortFromBody(prompt); latestResponsesInputEffort(prompt, nil) },
		"effort":       func() { explicitRequestedReasoningEffortFromBody(body) },
		"tier":         func() { extractOpenAIServiceTierFromBody(body) },
		"filter":       func() { filterDeepSeekRequest(body, nil) },
		"session":      func() { openCodeSessionIDFromPayload(body) },
		"files":        func() { deepseekFileIDs(body, APIProtocolResponses) },
	} {
		t.Run(name, func(t *testing.T) { require.Zero(t, testing.AllocsPerRun(10, fn)) })
	}
}

func TestOpenAIJSONMetaBridgeInheritsLowercaseTools(t *testing.T) {
	raw := []byte(`{"type":"response.create","model":"gpt-5","input":"two","Tools":[]}`)
	frame, wire := runDeepseekWSBridgeTurns(t, structuredInputRetryTestAccount(), raw)
	require.False(t, gjson.GetBytes(frame, "tools").Exists())
	require.Equal(t, "[]", gjson.GetBytes(frame, "Tools").Raw)
	require.Equal(t, "previous", gjson.GetBytes(wire, "tools.0.name").Str)
}

func TestJSONMetaScanDeepNamespaces(t *testing.T) {
	nested := func(depth int, tool string) []byte {
		return []byte(`{"tools":[` + strings.Repeat(`{"type":"namespace","tools":[`, depth) + tool + strings.Repeat(`]}`, depth) + `]}`)
	}
	plain := nested(2000, `{"type":"function"}`)
	require.Equal(t, plain, filterDeepSeekRequest(plain, nil))
	for _, depth := range []int{2, 2000} {
		body := nested(depth, `{"type":"d\u0065epseek_read_url"}`)
		require.Equal(t, "{}", string(filterDeepSeekRequest(body, nil)))
	}
	const ordinary = `{"type":"function","name":"keep","description":"\u003c"}`
	for _, depth := range []int{33, 2000} {
		want := nested(depth, ordinary)
		require.Equal(t, want, filterDeepSeekRequest(want, nil))
		require.False(t, hasDeepSeekCatalog(want))
		body := nested(depth, ordinary+`,{"type":"d\u0065epseek_read_url"}`)
		require.True(t, hasDeepSeekCatalog(body))
		require.JSONEq(t, string(want), string(filterDeepSeekRequest(body, nil)))
	}
}

func TestJSONMetaScanTierOwnership(t *testing.T) {
	body := []byte(`{"service_tier":"priority","input":"` + strings.Repeat("x", 1<<20) + `"}`)
	tier := extractOpenAIServiceTierFromBody(body)
	require.NotNil(t, tier)
	body[bytes.Index(body, []byte("priority"))] = 'X'
	require.Equal(t, "priority", *tier)
}

func TestJSONMetaScanChatObservation(t *testing.T) {
	body := []byte(`{"model":"gpt-5","reasoning":{},"reasoning":{"effort":"high"},"reasoning_effort":"medium"}`)
	ctx, _ := observedChatRequestContext(t.Context(), nil, body)
	require.NotNil(t, OpenAIRequestEnvelopeFor(ctx, body))
	effort, ok := observationEffort(ctx)
	require.True(t, ok)
	require.Equal(t, "high", effort)
}

func BenchmarkGatewayChatRequestModelSelection1370KB(b *testing.B) {
	body := distillBenchmarkBody(b)
	env, ok := ParseOpenAIRequestEnvelope(body)
	if !ok || !env.ModelValid {
		b.Fatal("expected a valid benchmark request")
	}
	ctx := WithOpenAIRequestEnvelope(context.Background(), env)
	b.Run("json_unmarshal", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(body)))
		for b.Loop() {
			if gatewayProtocolBodyModel(body) != "gpt-5.4" {
				b.Fatal("model changed")
			}
		}
	})
	b.Run("cached_envelope", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(body)))
		for b.Loop() {
			_, model := chatRequestContext(ctx, nil, body)
			if model != "gpt-5.4" {
				b.Fatal("model changed")
			}
		}
	})
}
