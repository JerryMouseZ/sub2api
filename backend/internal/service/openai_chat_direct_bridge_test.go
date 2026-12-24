package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestDirectChatValidatedEnvelopeMatchesIndependentParser(t *testing.T) {
	for _, content := range []string{
		"\"plain ASCII\"",
		"\"中文\\n引号\\\"和反斜杠\\\\\"",
		"\"escaped \\u0041 and \\ud83d\\ude00\"",
		"\"literal \\\\u0041\"",
		"[{\"type\":\"text\",\"text\":\"content array\"}]",
	} {
		body := []byte("{\"model\":\"gpt-5.4\",\"messages\":[{\"role\":\"user\",\"content\":" + content + "}]}")
		env, valid := ParseOpenAIRequestEnvelope(body)
		require.True(t, valid, content)
		want, err := directChatRequest(nil, body, "standard")
		require.NoError(t, err, content)
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		SetOpenAIRequestEnvelope(c, env)
		got, err := directChatRequest(c, body, "standard")
		require.NoError(t, err, content)
		require.Equal(t, want.request, got.request, content)
		header, err := apicompat.ChatCompletionsToResponsesWithoutInput(&got.request, 0)
		require.NoError(t, err)
		encoded, err := json.Marshal(directChatHeader{ResponsesRequest: header})
		require.NoError(t, err)
		actualWire, err := marshalDirectChatMessages(encoded, got.request.Messages, false, got.plainStringsValidated)
		require.NoError(t, err)
		expectedWire, err := marshalDirectChatMessages(encoded, want.request.Messages, false, want.plainStringsValidated)
		require.NoError(t, err)
		require.JSONEq(t, string(expectedWire), string(actualWire), content)
	}
}

func TestDirectChatCacheIsolation(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	body := []byte(`{"model":"public","messages":[{"role":"system","content":"rules"},{"role":"user","content":"hello"},{"role":"assistant","tool_calls":[{"id":"call_1","function":{"name":"python"}}]},{"role":"tool","tool_call_id":"call_1","content":"ok"}]} `)
	get := func(b []byte, mode string) *directChatEntry {
		e, err := directChatRequest(c, b, mode)
		require.NoError(t, err)
		return e
	}
	e := get(body, "standard")
	require.NotSame(t, e, get(body[:len(body)-1], "standard"))
	require.NotSame(t, e, get(append([]byte(nil), body...), "standard"))
	require.NotSame(t, e, get(body, "kimi"))
	require.Same(t, e, get(body, "standard"))
	_, loaded := e.keys.Load("gpt-5.4")
	require.False(t, loaded)
	require.Equal(t, deriveCompatPromptCacheKey(&e.request, "gpt-5.4"), e.compatKey("gpt-5.4"))
	first := e.request
	first.Model = "gpt-5.4"
	_, err := prepareDirectChat(&first, true)
	require.NoError(t, err)
	require.Equal(t, "rules", first.Instructions)
	require.Same(t, &e.request.Messages[1].Content[0], &first.Messages[0].Content[0])
	require.Equal(t, "fc_1", first.Messages[2].ToolCallID)
	require.Equal(t, codexPythonToolAlias, first.Messages[1].ToolCalls[0].Function.Name)
	second := get(body, "standard").request
	second.Model = "gpt-6.3-astra"
	_, err = prepareDirectChat(&second, true)
	require.NoError(t, err)
	require.Empty(t, second.Instructions)
	require.Equal(t, "developer", second.Messages[0].Role)
	require.Equal(t, "system", e.request.Messages[0].Role)
	require.Equal(t, "python", e.request.Messages[2].ToolCalls[0].Function.Name)
	require.Equal(t, "call_1", e.request.Messages[2].ToolCalls[0].ID)
	require.Equal(t, "call_1", e.request.Messages[3].ToolCallID)
}

func TestDirectChatWireParity(t *testing.T) {
	for _, body := range []string{
		`{"model":"gpt-5.4","messages":[{"role":"system","content":"rules"}]}`,
		`{"model":"gpt-5.4","messages":[{"role":"assistant","tool_calls":[{"id":"call_legacy_1","function":{"name":"first"}}]},{"role":"assistant","function_call":{"name":"python"}},{"role":"function","name":"python","content":"ok"}]}`,
		`{"model":"gpt-5.4","messages":[{"role":"user","content":[{"type":"text","text":"hi","prompt_cache_breakpoint":{}}]}],"tool_choice":{"type":"allowed_tools","tools":[{"type":"function","name":"python"}]}}`,
		`{"model":"gpt-5.4","messages":[{"role":"system","content":"rules"},{"role":"user","content":"hello"}],"instructions":"more","max_tokens":128,"reasoning_effort":"high"}`,
		`{"model":"gpt-6.2","messages":[{"role":"system","content":"prefix"},{"role":"user","content":"hello"}]}`,
		`{"model":"gpt-5.4","messages":[{"role":"system","content":[{"type":"text","text":"rules"},{"type":"image_url","image_url":{"url":"https://example.org/image"}}]}]}`,
		`{"model":"gpt-5.4","messages":[{"role":"system","content":"rules"}],"response_format":{"type":"json_object"}}`,
		`{"model":"gpt-5.4","tools":[{"type":"function","function":{"name":"python"}}],"tool_choice":{"type":"function","function":{"name":"python"}},"messages":[{"role":"assistant","tool_calls":[{"id":"call_1","function":{"name":"python"}}]},{"role":"tool","tool_call_id":"call_1","content":"ok"}]}`,
		`{"model":"gpt-5.4","messages":[{"role":"assistant","function_call":{"name":"python","arguments":"{}"}},{"role":"function","name":"python","content":"ok"}]}`,
		`{"model":"gpt-5.4","messages":[{"role":"assistant","tool_calls":[{"id":"call_` + strings.Repeat("x", 80) + `","function":{"name":""}}]}],"tool_choice":{"type":"function","name":"missing"}}`,
		`{"model":"gpt-6.1-sol","messages":[{"role":"system","content":"rules"},{"role":"user","content":"hello"}]}`,
	} {
		t.Run(gjson.Get(body, "model").String(), func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("POST", "/", nil)
			s := &OpenAIGatewayService{}
			a := &Account{Platform: PlatformOpenAI, Type: AccountTypeOAuth}
			var chat apicompat.ChatCompletionsRequest
			require.NoError(t, json.Unmarshal([]byte(body), &chat))
			oauth := chat.Model != "gpt-6.1-sol"
			if !oauth {
				a.Type = AccountTypeAPIKey
			}
			old, err := chatCompletionsToResponses(nil, &chat)
			require.NoError(t, err)
			raw, err := json.Marshal(old)
			require.NoError(t, err)
			var expected map[string]any
			require.NoError(t, json.Unmarshal(raw, &expected))
			omit := gjson.Get(body, "response_format.type").String() != "json_object"
			var reverse map[string]string
			if oauth {
				result := applyCodexOAuthTransformWithOptions(expected, codexOAuthTransformOptions{SkipDefaultInstructions: true, OmitPromotedSystemMessagesFromInput: omit})
				require.NoError(t, result.Error)
				reverse = result.ToolNameReverse
			} else {
				extractSystemMessagesFromInput(expected, omit)
			}
			ensureCodexOAuthInstructionsField(expected)
			want, err := json.Marshal(expected)
			require.NoError(t, err)
			transform, err := prepareDirectChat(&chat, oauth)
			require.NoError(t, err)
			r, err := chatCompletionsToResponses(nil, &chat)
			require.NoError(t, err)
			wire, err := s.directChatWire(context.Background(), c, a, r, "", transform)
			require.NoError(t, err)
			got, err := marshalDirectChatWire(wire, r.Input, true)
			require.NoError(t, err)
			require.JSONEq(t, string(want), string(got))
			if reverse != nil {
				v, _ := c.Get(codexToolNameReverseKey)
				require.Equal(t, reverse, v)
			}
		})
	}
}

func TestDirectChatPolicy(t *testing.T) {
	s := &OpenAIGatewayService{}
	a := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	r := &apicompat.ResponsesRequest{Model: "gpt-6.3-astra", ServiceTier: "fast", Temperature: new(float64), Reasoning: &apicompat.ResponsesReasoning{Effort: "disabled"}}
	ctx := WithOpenAIReasoningEffortPolicy(context.Background(), "high", nil, ReasoningEffortOverLimitDeny)
	require.True(t, IsReasoningEffortPolicyDenied(s.applyDirectChatPolicy(ctx, a, r)))
	ctx = WithOpenAIReasoningEffortPolicy(context.Background(), "high", nil, "")
	require.NoError(t, s.applyDirectChatPolicy(ctx, a, r))
	require.Equal(t, "high", r.Reasoning.Effort)
	require.Nil(t, r.Temperature)
	require.Equal(t, "priority", r.ServiceTier)
}

func TestDirectChatCompatSeed(t *testing.T) {
	for _, v := range []string{`"text"`, `"a\nb"`, `"a\/b"`, `"\u0061"`, `"<&>"`, "\"\u2028\"", `{"z":2,"a":1}`} {
		var decoded any
		require.NoError(t, json.Unmarshal([]byte(v), &decoded))
		expected, err := json.Marshal(decoded)
		require.NoError(t, err)
		require.Equal(t, string(expected), normalizeCompatSeedJSON([]byte(v)))
	}
}

// Reproduce R0 independently, including sorted object keys, float64 numbers,
// the first user only, and hashSensitiveValueForLog's 8-byte truncation.
func TestDirectChatStreamingKeyR0(t *testing.T) {
	canonical := func(raw []byte) string {
		var value any
		if json.Unmarshal(raw, &value) != nil {
			return string(raw)
		}
		out, err := json.Marshal(value)
		require.NoError(t, err)
		return string(out)
	}
	for _, body := range []string{
		`{"messages":[{"role":"user","content":"plain text"}]}`,
		`{"messages":[{"role":"user","content":"line\nquote\" slash\/ \u0061"}]}`,
		`{"messages":[{"role":"system","content":"<>&"},{"role":"user","content":"用户"},{"role":"system","content":"late"},{"role":"user","content":"ignored"}]}`,
		`{"messages":[{"role":"user","content":[{"type":"text","text":"hi","n":1.00},{"type":"image_url","image_url":{"url":"data:abc"}}]}]}`,
		`{"messages":[{"role":"system","content":[{"type":"text","text":"sys"}]}],"reasoning_effort":" high ","tool_choice":{"type":"function","function":{"name":"python"}},"tools":[{"type":"function","function":{"name":"python","parameters":{"type":"object","properties":{"a":{"type":"string"}}}}}],"functions":[{"name":"legacy"}]}`,
		`{"messages":[{"role":"user","content":[{"text":"a","text":"b"}]}]}`,
	} {
		var req apicompat.ChatCompletionsRequest
		require.NoError(t, json.Unmarshal([]byte(body), &req))
		parts := []string{"model=" + normalizeCodexModel("gpt-5.4")}
		if req.ReasoningEffort != "" {
			parts = append(parts, "reasoning_effort="+strings.TrimSpace(req.ReasoningEffort))
		}
		if len(req.ToolChoice) > 0 {
			parts = append(parts, "tool_choice="+canonical(req.ToolChoice))
		}
		if len(req.Tools) > 0 {
			raw, err := json.Marshal(req.Tools)
			require.NoError(t, err)
			parts = append(parts, "tools="+canonical(raw))
		}
		if len(req.Functions) > 0 {
			raw, err := json.Marshal(req.Functions)
			require.NoError(t, err)
			parts = append(parts, "functions="+canonical(raw))
		}
		first := true
		for _, m := range req.Messages {
			if m.Role == "system" {
				parts = append(parts, "system="+canonical(m.Content))
			}
			if m.Role == "user" && first {
				parts = append(parts, "first_user="+canonical(m.Content))
				first = false
			}
		}
		sum := sha256.Sum256([]byte(strings.Join(parts, "|")))
		require.Equal(t, fmt.Sprintf("compat_cc_%x", sum[:8]), deriveCompatPromptCacheKey(&req, "gpt-5.4"), body)
	}
}

func TestDirectChatZeroCopy(t *testing.T) {
	body := []byte(` {"messages" : [ {"content" : "a\\b\n\u1234" , "role":"system"}, {"role":"user","content":[{"text":"abc","type":"text","prompt_cache_breakpoint":{}}]}, {"role":"assistant","tool_calls":[{"id":"call_1","function":{"name":"python"}}]} ], "model":"gpt-5.4","temperature":0.75,"stream":true} `)
	original := string(body)
	var want apicompat.ChatCompletionsRequest
	require.NoError(t, json.Unmarshal(body, &want))
	e, err := directChatRequest(nil, body, "standard")
	require.NoError(t, err)
	require.Equal(t, want, e.request)
	for _, m := range e.request.Messages[:2] {
		require.Equal(t, len(m.Content), cap(m.Content))
		require.Same(t, &body[bytes.Index(body, m.Content)], &m.Content[0])
	}
	kimi, err := directChatRequest(nil, body, "kimi")
	require.NoError(t, err)
	require.NotSame(t, &e.request.Messages[0].Content[0], &kimi.request.Messages[0].Content[0])
	for _, model := range []string{"gpt-5.4", "gpt-6.3-astra"} {
		view := e.request
		view.Model = model
		_, err := prepareDirectChat(&view, true)
		require.NoError(t, err)
		_, err = chatCompletionsToResponses(nil, &view)
		require.NoError(t, err)
		require.Equal(t, original, string(body))
		require.Equal(t, want, e.request)
	}
}

func TestDirectChatZeroCopyFallback(t *testing.T) {
	for _, raw := range []string{
		`null`, `{}`, `{"messages":null}`, `{"messages":[null]}`, `{"Messages":[]}`, `{"messages":[],"messages":[]}`,
		`{"messages":[],"Messages":[]}`, `{"mess\u0061ges":[]}`, `{"model":"a","model":"b","messages":[]}`,
		`{"messages":[{"Content":"x"}]}`, `{"messages":[{"content":"a","content":"b"}]}`, `{"messages":[{"role":"user","content":null}]}`,
		`{"messages":[{"content":"\q"}]}`, `{"messages":[{"content":"\u123"}]}`, `{"messages":[{"content":[{"a":1,"a":2}]}]}`,
		`{"messages":[{"content":[1,]}]}`, `{"messages":[{"content":"x"}]}` + "junk", `{"messages":[{`, `{"messages":[{"role":1}]}`,
	} {
		b := []byte(raw)
		var got, want apicompat.ChatCompletionsRequest
		require.False(t, tryParseStandardChatRequestZeroCopy(b, &got), raw)
		require.Equal(t, apicompat.ChatCompletionsRequest{}, got)
		err := json.Unmarshal(b, &want)
		e, actual := directChatRequest(nil, b, "standard")
		if err != nil {
			require.EqualError(t, actual, err.Error())
			continue
		}
		require.NoError(t, actual)
		require.Equal(t, want, e.request)
	}
}

func TestDirectChatInputLast(t *testing.T) {
	type header struct {
		Model string `json:"model,omitempty"`
	}
	for _, h := range []header{{}, {"gpt-5.4"}} {
		for _, input := range []json.RawMessage{nil, {}, []byte("null"), []byte(`""`), []byte("[]"), []byte(` [ {"a": "<>&", "b":[null, true, 1.00]} ] `), []byte(`"text with spaces"`), []byte(`{"foo":"bar"}`)} {
			want, err := json.Marshal(struct {
				header
				Input json.RawMessage `json:"input"`
			}{h, input})
			got, actual := marshalDirectChatWire(h, input, false)
			if err != nil {
				require.Error(t, actual)
				continue
			}
			require.NoError(t, actual)
			require.Equal(t, string(want), string(got))
			compact, err := json.Marshal(input)
			require.NoError(t, err)
			got, actual = marshalDirectChatWire(h, compact, true)
			require.NoError(t, actual)
			require.Equal(t, string(want), string(got))
			require.Equal(t, len(got), cap(got))
		}
	}
}

func TestDirectChatFusedInput(t *testing.T) {
	for _, tc := range []struct {
		content string
		trusted bool
	}{
		{`"0123456789abcdef世界\n\"\\"`, true},
		{`"01234567\u0055TC"`, false},
		{"\"01234567\xff\"", false},
	} {
		body := []byte(`{"messages":[{"role":"user","content":` + tc.content + `}]}`)
		e, err := directChatRequest(nil, body, "standard")
		require.NoError(t, err)
		require.Equal(t, tc.trusted, e.plainStringsValidated)
		full, err := apicompat.ChatCompletionsToResponsesWithMinOutputTokens(&e.request, 0)
		require.NoError(t, err)
		want, err := marshalDirectChatWire(directChatHeader{ResponsesRequest: full}, full.Input, true)
		require.NoError(t, err)
		header, err := apicompat.ChatCompletionsToResponsesWithoutInput(&e.request, 0)
		require.NoError(t, err)
		require.Nil(t, header.Input)
		encoded, err := json.Marshal(directChatHeader{ResponsesRequest: header})
		require.NoError(t, err)
		got, err := marshalDirectChatMessages(encoded, e.request.Messages, false, e.plainStringsValidated)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	for promoted, want := range map[bool]string{false: `{"input":null}`, true: `{"input":[]}`} {
		got, err := marshalDirectChatMessages([]byte("{}"), nil, promoted, true)
		require.NoError(t, err)
		require.Equal(t, want, string(got))
	}
}

func TestDirectBridgePromptCacheErrorOffsets(t *testing.T) {
	prefix := `{"input":"` + strings.Repeat("x", 1370000) + `","prompt_cache_key":"existing",`
	for _, tail := range []string{`"bad":"\q"}`, `"bad":[1,]}`, `"bad":1e999}`, `"bad":`} {
		body := []byte(prefix + tail)
		var obj map[string]any
		want := json.Unmarshal(body, &obj)
		require.Error(t, want)
		got, err := injectPromptCacheKey(body, "replacement")
		require.Nil(t, got)
		require.Equal(t, want, err, tail)
	}
}

func TestChatDirectRemappedRetrySpans(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	original := []byte(`{"model":"a","messages":[{"role":"user","content":"first"}]}`)
	mapped := []byte(`{"model":"b","messages":[{"role":"user","content":"other"}]}`)
	ctx, model := chatRequestContext(context.Background(), c, original)
	require.Equal(t, "a", model)
	initial := OpenAIRequestEnvelopeFor(ctx, original)
	require.NotNil(t, initial)
	retry, _ := chatRequestContext(context.Background(), c, original)
	require.Same(t, initial, OpenAIRequestEnvelopeFor(retry, original))
	for _, body := range [][]byte{original, mapped, original} {
		ctx, model = chatRequestContext(ctx, c, body)
		env := OpenAIRequestEnvelopeFromGin(c, body)
		require.NotNil(t, env)
		require.Same(t, env, OpenAIRequestEnvelopeFor(ctx, body))
		require.Equal(t, gjson.GetBytes(body, "model").String(), model)
		span := env.MessagesSpan
		require.Equal(t, gjson.GetBytes(body, "messages").Raw, string(body[span[0]:span[1]]))
		entry, err := directChatRequest(c, body, "standard")
		require.NoError(t, err)
		raw := entry.request.Messages[0].Content
		pos := gjson.GetBytes(body, "messages.0.content").Index
		require.Same(t, &body[pos], &raw[0])
		require.Equal(t, len(raw), cap(raw))
		require.Equal(t, model, entry.request.Model)
	}
}
