package service

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// Keep the original direct-append implementation independent of the path
// selector so the comparison covers both the wire and the backing capacity.
func referenceChatWireNoZero(encoded []byte, msgs []apicompat.ChatMessage, promotedAll, trustedStrings bool) ([]byte, error) {
	body := make([]byte, 0, len(encoded)+apicompat.ChatMessagesResponsesInputCapHint(msgs)+12)
	body = appendDirectChatHeader(body, encoded)
	if promotedAll {
		body = append(body, "[]"...)
	} else {
		var err error
		body, err = apicompat.AppendChatMessagesResponsesInputJSON(body, msgs, false, trustedStrings)
		if err != nil {
			return nil, err
		}
	}
	return append(body, '}'), nil
}

type chatWireNoZeroCase struct {
	name                string
	msgs                []apicompat.ChatMessage
	promoted, untrusted bool
	fallback            bool
	singleAlloc         bool
}

func (tc chatWireNoZeroCase) checkWire(t *testing.T, header []byte) []byte {
	t.Helper()
	require.Equal(t, tc.fallback, directChatNeedsFallback(tc.msgs, !tc.untrusted), "fallback selection")
	want, err := referenceChatWireNoZero(header, tc.msgs, tc.promoted, !tc.untrusted)
	require.NoError(t, err)
	got, err := marshalDirectChatMessages(header, tc.msgs, tc.promoted, !tc.untrusted)
	require.NoError(t, err)
	require.True(t, bytes.Equal(want, got), "wire mismatch for header %s, want %d bytes, got %d", header, len(want), len(got))
	if tc.fallback {
		require.Equal(t, cap(want), cap(got), "direct-append capacity")
	} else {
		require.Equal(t, len(got), cap(got), "joined wire capacity")
	}
	return got
}

func TestChatWireNoZeroParity(t *testing.T) {
	msg := func(role, raw string) apicompat.ChatMessage {
		return apicompat.ChatMessage{Role: role, Content: json.RawMessage(raw)}
	}
	user := msg("user", `"hello <&> \/"`)
	assistant := msg("assistant", `"quote \" slash \\ line \n\t\r\f\b 世界"`)
	call := apicompat.ChatFunctionCall{Name: "lookup", Arguments: "{}"}
	long := make([]apicompat.ChatMessage, 0, 24)
	for range 12 {
		long = append(long, user, assistant)
	}

	for _, tc := range []chatWireNoZeroCase{
		{name: "four turns", msgs: []apicompat.ChatMessage{
			msg("system", `"instructions"`), user, assistant, msg("user", `"`+strings.Repeat("x", 1_370_000)+`"`),
		}},
		{name: "missing content", msgs: []apicompat.ChatMessage{{Role: "system"}, {Role: "developer"}, {Role: "user"}}},
		{name: "developer", msgs: []apicompat.ChatMessage{msg("developer", `"say <hi>"`), user}},
		{name: "empty assistant only", msgs: []apicompat.ChatMessage{msg("assistant", `""`)}},
		{name: "all omitted", msgs: []apicompat.ChatMessage{{Role: "assistant"}, msg("assistant", `""`)}},
		{name: "leading omitted", msgs: []apicompat.ChatMessage{msg("assistant", `""`), msg("assistant", `"<tag>"`), user}},
		{name: "omitted assistant", msgs: []apicompat.ChatMessage{user, {Role: "assistant"}, msg("assistant", `""`), user}},
		{name: "html", msgs: []apicompat.ChatMessage{user, msg("assistant", `"<a>&"`)}},
		{name: "line separator", msgs: []apicompat.ChatMessage{msg("assistant", "\"a\u2028b\"")}},
		{name: "paragraph separator", msgs: []apicompat.ChatMessage{msg("assistant", "\"a\u2029b\"")}},
		{name: "escaped solidus", msgs: []apicompat.ChatMessage{msg("assistant", `"a\/b"`)}},
		{name: "tool", msgs: []apicompat.ChatMessage{
			user, {Role: "assistant", Content: json.RawMessage(`"checking"`), ToolCalls: []apicompat.ChatToolCall{{ID: "call_1", Type: "function", Function: call}}},
			{Role: "tool", ToolCallID: "call_1", Content: json.RawMessage(`"done"`)},
		}},
		{name: "reasoning", msgs: []apicompat.ChatMessage{{Role: "assistant", ReasoningContent: "think", Content: json.RawMessage(`"ok"`)}}},
		{name: "legacy", fallback: true, msgs: []apicompat.ChatMessage{
			user, {Role: "assistant", FunctionCall: &call, Content: json.RawMessage(`"checking"`)},
			{Role: "function", Name: call.Name, Content: json.RawMessage(`"done"`)},
		}},
		{name: "legacy reserved ID", fallback: true, msgs: []apicompat.ChatMessage{
			{Role: "assistant", FunctionCall: &call},
			{Role: "function", Name: call.Name, Content: json.RawMessage(`"done"`)},
			{Role: "assistant", ToolCalls: []apicompat.ChatToolCall{{ID: "call_legacy_1", Type: "function", Function: call}}},
		}},
		{name: "parts", msgs: []apicompat.ChatMessage{user, msg("assistant", `[{"type":"text","text":"a"},{"type":"text","text":"b"}]`)}},
		{name: "unicode escape", untrusted: true, msgs: []apicompat.ChatMessage{msg("user", `"\u0041"`), msg("assistant", `"\u0042"`)}},
		{name: "mixed untrusted", untrusted: true, msgs: []apicompat.ChatMessage{
			msg("user", `"plain"`), msg("assistant", `"\u0042"`), user, assistant, msg("user", `"\u003c"`),
		}},
		{name: "whitespace", untrusted: true, msgs: []apicompat.ChatMessage{msg("user", ` "a"  `), msg("assistant", `"b"  `)}},
		{name: "invalid UTF8", untrusted: true, msgs: []apicompat.ChatMessage{msg("assistant", "\"a\xffb\"")}},
		{name: "promoted", promoted: true},
		{name: "no messages"},
		{name: "spill", msgs: long},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.checkWire(t, []byte(`{}`))
			tc.checkWire(t, []byte(`{"model":"test","stream":true}`))
		})
	}
}

func TestChatWireNoZeroExactCapacity(t *testing.T) {
	header := json.RawMessage(`{"model":"test"}`)
	plain := apicompat.ChatMessage{Role: "user", Content: json.RawMessage(`"` + strings.Repeat("x", 1_370_000) + `"`)}
	mixed := apicompat.ChatMessage{
		Role: "assistant", ToolCalls: []apicompat.ChatToolCall{{ID: "id", Function: apicompat.ChatFunctionCall{Name: "f", Arguments: "{}"}}},
		FunctionCall: &apicompat.ChatFunctionCall{Arguments: strings.Repeat("x", 1_370_000)},
	}
	for _, msgs := range [][]apicompat.ChatMessage{
		{plain, {Role: "assistant", Content: plain.Content}, plain},
		{plain, mixed, {Role: "assistant", Content: json.RawMessage(`"<tag>"`)}},
		{plain, {Role: "assistant", Content: json.RawMessage(`""`)}},
	} {
		raw, err := apicompat.AppendChatMessagesResponsesInputJSON(nil, msgs, false, true)
		require.NoError(t, err)
		want, err := marshalDirectChatWire(header, raw, true)
		require.NoError(t, err)
		require.Equal(t, len(want), cap(want))
		got := (chatWireNoZeroCase{msgs: msgs}).checkWire(t, header)
		require.True(t, bytes.Equal(want, got))
	}
}

func TestChatWireNoZeroFallbackBudget(t *testing.T) {
	msgs := []apicompat.ChatMessage{
		{Role: "assistant", ReasoningContent: strings.Repeat("x", 2048)},
		{Role: "assistant", ToolCalls: []apicompat.ChatToolCall{{Function: apicompat.ChatFunctionCall{Arguments: strings.Repeat("x", 2048-96)}}}},
	}
	header := []byte(`{}`)
	chatWireNoZeroCase{msgs: msgs}.checkWire(t, header)
	msgs[1].ToolCalls[0].ID = "x"
	chatWireNoZeroCase{msgs: msgs, fallback: true}.checkWire(t, header)
	for _, role := range []string{"tool", "function"} {
		require.True(t, directChatNeedsFallback([]apicompat.ChatMessage{{Role: role, ToolCallID: strings.Repeat("x", 4001)}}, true))
	}
}

func chatWireNoZeroTurns(n int) []apicompat.ChatMessage {
	msgs := make([]apicompat.ChatMessage, n)
	turn := apicompat.ChatMessage{Role: "user", Content: json.RawMessage(`"x"`)}
	for i := range msgs {
		msgs[i] = turn
	}
	return msgs
}

func chatWireNoZeroParts(parts string, count int) apicompat.ChatMessage {
	raw := "[" + strings.Repeat(parts+",", count-1) + parts + "]"
	return apicompat.ChatMessage{Role: "assistant", Content: json.RawMessage(raw)}
}

const chatWireNoZeroTextPart = `{"type":"text","text":"x"}`

func chatWireNoZeroComparisonCases() []chatWireNoZeroCase {
	turns := chatWireNoZeroTurns(4096)
	return []chatWireNoZeroCase{
		{name: "Plain_1370KB", singleAlloc: true, msgs: []apicompat.ChatMessage{
			{Role: "user", Content: json.RawMessage(`"` + strings.Repeat("x", 1_370_000) + `"`)},
		}},
		{name: "Turns_16", msgs: turns[:16]},
		{name: "Turns_1024", msgs: turns[:1024]},
		{name: "Turns_4096_Fallback", fallback: true, singleAlloc: true, msgs: turns},
		{name: "AssistantTextArray_4096", fallback: true, singleAlloc: true, msgs: []apicompat.ChatMessage{chatWireNoZeroParts(chatWireNoZeroTextPart, 4096)}},
		{name: "InvalidUTF8_8192", fallback: true, untrusted: true, msgs: []apicompat.ChatMessage{
			{Role: "user", Content: json.RawMessage(`"` + strings.Repeat("\xff", 8192) + `"`)},
		}},
	}
}

func TestChatWireNoZeroStructuredFallback(t *testing.T) {
	const thinking = `{"type":"thinking","text":"x"}`
	mixed := chatWireNoZeroTurns(1024)
	mixed[0] = apicompat.ChatMessage{Role: "assistant", Content: json.RawMessage(`"<tag>"`)}
	cases := []chatWireNoZeroCase{
		{name: "MixedTurns_1024", msgs: mixed},
		{name: "Turns_1025", fallback: true, msgs: chatWireNoZeroTurns(1025)},
		{name: "Turns_2048", fallback: true, msgs: chatWireNoZeroTurns(2048)},
		{name: "StructuredAssistantThinkingArray", fallback: true, msgs: []apicompat.ChatMessage{chatWireNoZeroParts(thinking, 40000)}},
		{name: "MixedThinkingAndText", fallback: true, msgs: []apicompat.ChatMessage{chatWireNoZeroParts(thinking+","+chatWireNoZeroTextPart, 2048)}},
		{name: "InvalidUTF8Array_8192", fallback: true, untrusted: true, msgs: []apicompat.ChatMessage{
			{Role: "user", Content: json.RawMessage(`[{"type":"text","text":"` + strings.Repeat("\xff", 8192) + `"}]`)},
		}},
		{name: "ManyEmptyToolCalls", fallback: true, msgs: []apicompat.ChatMessage{
			{Role: "assistant", ToolCalls: make([]apicompat.ChatToolCall, 512)},
		}},
	}
	for _, tc := range append(cases, chatWireNoZeroComparisonCases()...) {
		t.Run(tc.name, func(t *testing.T) {
			tc.checkWire(t, []byte(`{"model":"test"}`))
		})
	}
}

func TestChatWireNoZeroSharedInput(t *testing.T) {
	for _, tc := range []chatWireNoZeroCase{
		{name: "Joined", msgs: []apicompat.ChatMessage{{Role: "user", Content: json.RawMessage(`"hello"`)}}},
		{name: "Appended", fallback: true, msgs: []apicompat.ChatMessage{{Role: "user", Content: json.RawMessage(`[{"type":"text","text":"` + strings.Repeat("x", 8192) + `"}]`)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := json.RawMessage(`{"model":"test"}`)
			out := tc.checkWire(t, header)
			want := bytes.Clone(out)
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 8 {
						got, err := marshalDirectChatMessages(header, tc.msgs, false, true)
						if err != nil || !bytes.Equal(got, want) {
							t.Errorf("shared-input wire mismatch, error %v", err)
							return
						}
						clear(got)
					}
				})
			}
			wg.Wait()
			clear(header)
			clear(tc.msgs[0].Content)
			require.True(t, bytes.Equal(want, out), "returned wire aliases the input or another result")
		})
	}
}

func TestChatWireNoZeroFallbackCapacity(t *testing.T) {
	html := strings.Repeat("<>&\u2028\u2029", 512)
	raw := json.RawMessage(`"\u0041` + html + `"`)
	call := apicompat.ChatFunctionCall{Name: "lookup", Arguments: html}
	for _, m := range []apicompat.ChatMessage{
		{Role: "system", Content: raw},
		{Role: "developer", Content: raw},
		{Role: "user", Content: json.RawMessage(`[{"type":"text","text":"` + html + `"}]`)},
		{Role: "assistant", Content: raw, ReasoningContent: html, ToolCalls: []apicompat.ChatToolCall{{ID: "tool", Function: call}}},
		{Role: "assistant", FunctionCall: &call},
	} {
		tc := chatWireNoZeroCase{msgs: []apicompat.ChatMessage{m}, untrusted: true, fallback: true}
		tc.checkWire(t, []byte(`{}`))
	}
}

func TestChatWireNoZeroErrorPrecedence(t *testing.T) {
	badUser := apicompat.ChatMessage{Role: "user", Content: json.RawMessage(`[1,]`)}
	badSystem := apicompat.ChatMessage{Role: "system", Content: json.RawMessage(`{`)}
	for _, pair := range [][]apicompat.ChatMessage{{badUser, badSystem}, {badSystem, badUser}} {
		msgs := append([]apicompat.ChatMessage{{Role: "user", Content: json.RawMessage(`"valid"`)}}, pair...)
		_, first := apicompat.AppendChatMessagesResponsesInputJSON(nil, pair[:1], false, true)
		require.Error(t, first)
		_, want := apicompat.AppendChatMessagesResponsesInputJSON(nil, msgs, false, true)
		require.EqualError(t, want, first.Error())
		got, err := marshalDirectChatMessages([]byte(`{}`), msgs, false, true)
		require.Nil(t, got)
		require.EqualError(t, err, want.Error())
	}
}

func TestChatWireNoZeroCacheUpgradeBoundedFIFO(t *testing.T) {
	c := new(gin.Context)
	get := func(body []byte) *directChatEntry {
		t.Helper()
		entry, err := directChatRequest(c, body, "standard")
		require.NoError(t, err)
		return entry
	}
	var bodies [5][]byte
	var entries [5]*directChatEntry
	for i := range bodies {
		if i == 4 {
			// A hit just before the fifth insertion must not refresh the oldest entry.
			require.Same(t, entries[0], get(bodies[0]))
		}
		bodies[i] = []byte(`{"messages":[{"role":"user","content":"` + strings.Repeat("x", i+1) + `"}]}`)
		entries[i] = get(bodies[i])
		cached, ok := c.Get(directChatCacheKey)
		require.True(t, ok)
		if i == 0 {
			require.Same(t, entries[i], cached)
		} else {
			require.IsType(t, &[4]*directChatEntry{}, cached)
		}
		for j := max(0, i-3); j <= i; j++ {
			require.Same(t, entries[j], get(bodies[j]))
		}
	}
	require.NotSame(t, entries[0], get(bodies[0]))
}

func chatWireNoZeroFallbackCases() []chatWireNoZeroCase {
	const rawHTML = "<p>Tom &amp; Jerry</p>\u2028\u2029"
	payload := strings.Repeat("x", 1_370_000)
	user := apicompat.ChatMessage{Role: "user", Content: json.RawMessage(`"` + payload + `"`)}
	call := apicompat.ChatFunctionCall{Name: "lookup", Arguments: "{}"}
	assistant := apicompat.ChatMessage{
		Role: "assistant", Content: json.RawMessage(`"checking"`),
		ToolCalls: []apicompat.ChatToolCall{{ID: "call_1", Type: "function", Function: call}},
	}
	legacy := apicompat.ChatMessage{Role: "assistant", Content: json.RawMessage(`"checking"`), FunctionCall: &call}
	result := apicompat.ChatMessage{Role: "function", Name: call.Name, Content: json.RawMessage(`"done"`)}
	// A Unicode escape forces conversion through the typed decoder. Include
	// enough raw HTML to exhaust the text-only header allowance.
	untrusted := apicompat.ChatMessage{Role: "user", Content: json.RawMessage(`"\u0041` + strings.Repeat("<", 128) + payload + `"`)}
	mixed := assistant
	mixed.FunctionCall = &apicompat.ChatFunctionCall{Name: "ignored", Arguments: payload}
	return []chatWireNoZeroCase{
		{name: "HTML", msgs: []apicompat.ChatMessage{user, {Role: "assistant", Content: json.RawMessage(`"<tag>"`)}}},
		{name: "ToolCall", msgs: []apicompat.ChatMessage{user, assistant}},
		{name: "ToolResult", msgs: []apicompat.ChatMessage{user, assistant, {Role: "tool", ToolCallID: "call_1", Content: json.RawMessage(`"done"`)}}},
		{name: "TenLessThan", msgs: []apicompat.ChatMessage{user, {Role: "assistant", Content: json.RawMessage(`"<<<<<<<<<<"`)}}},
		{name: "EmptyAssistant", msgs: []apicompat.ChatMessage{user, {Role: "assistant", Content: json.RawMessage(`""`)}}},
		{name: "Legacy", fallback: true, msgs: []apicompat.ChatMessage{user, legacy, result}},
		{name: "LargeUserTextArray", fallback: true, singleAlloc: true, msgs: []apicompat.ChatMessage{{Role: "user", Content: json.RawMessage(`[{"type":"text","text":"` + payload + `"}]`)}}},
		{name: "LargeUserTextArrayBraces", fallback: true, singleAlloc: true, msgs: []apicompat.ChatMessage{
			{Role: "user", Content: json.RawMessage(`[{"type":"text","text":"` + strings.Repeat("{", len(payload)) + `"}]`)},
		}},
		{name: "LargeUntrustedRawHTMLPreserved", fallback: true, untrusted: true, singleAlloc: true, msgs: []apicompat.ChatMessage{
			{Role: "user", Content: json.RawMessage(`"` + strings.Repeat(rawHTML, len(payload)/len(rawHTML)+1) + `"`)},
		}},
		{name: "LargeAssistantHTML", fallback: true, singleAlloc: true, msgs: []apicompat.ChatMessage{{Role: "assistant", Content: json.RawMessage(`"<tag>` + payload + `"`)}}},
		{name: "LargeUntrustedUserHTML", fallback: true, untrusted: true, msgs: []apicompat.ChatMessage{untrusted}},
		{name: "UntrustedLegacyHTML", fallback: true, untrusted: true, msgs: []apicompat.ChatMessage{untrusted, legacy, result}},
		{name: "IgnoredFunctionCall", fallback: true, msgs: []apicompat.ChatMessage{user, mixed, legacy, result}},
	}
}

func TestChatWireNoZeroFallbackAllocations(t *testing.T) {
	for _, tc := range chatWireNoZeroFallbackCases() {
		t.Run(tc.name, func(t *testing.T) {
			tc.checkWire(t, []byte(`{"model":"test"}`))
		})
	}
}

func BenchmarkChatWireNoZeroFallback1370KB(b *testing.B) {
	for _, tc := range chatWireNoZeroFallbackCases() {
		b.Run(tc.name, func(b *testing.B) {
			tc.benchmark(b, marshalDirectChatMessages)
		})
	}
}

func BenchmarkChatWireNoZeroComparison(b *testing.B) {
	for _, tc := range chatWireNoZeroComparisonCases() {
		b.Run(tc.name, func(b *testing.B) {
			b.Run("Candidate", func(b *testing.B) { tc.benchmark(b, marshalDirectChatMessages) })
			b.Run("Reference", func(b *testing.B) { tc.benchmark(b, referenceChatWireNoZero) })
		})
	}
}

func (tc chatWireNoZeroCase) benchmark(b *testing.B, marshal func([]byte, []apicompat.ChatMessage, bool, bool) ([]byte, error)) {
	header := []byte(`{"model":"test"}`)
	want, err := referenceChatWireNoZero(header, tc.msgs, false, !tc.untrusted)
	require.NoError(b, err)
	var out []byte
	if tc.singleAlloc {
		allocs := testing.AllocsPerRun(3, func() {
			out, err = marshal(header, tc.msgs, false, !tc.untrusted)
		})
		require.NoError(b, err)
		require.Equal(b, 1.0, allocs)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(want)))
	for b.Loop() {
		out, err = marshal(header, tc.msgs, false, !tc.untrusted)
		if err != nil || len(out) != len(want) {
			b.Fatalf("wire length %d, want %d, error %v", len(out), len(want), err)
		}
	}
	require.True(b, bytes.Equal(want, out), "wire mismatch")
}

func BenchmarkChatWireNoZero1370KB(b *testing.B) {
	body := distillBenchmarkBody(b)
	entry, err := directChatRequest(nil, body, "standard")
	require.NoError(b, err)
	require.True(b, entry.plainStringsValidated)
	require.Len(b, entry.request.Messages, 4)
	header, err := apicompat.ChatCompletionsToResponsesWithoutInput(&entry.request, 0)
	require.NoError(b, err)
	encoded, err := json.Marshal(directChatHeader{ResponsesRequest: header})
	require.NoError(b, err)
	raw, err := apicompat.AppendChatMessagesResponsesInputJSON(nil, entry.request.Messages, false, entry.plainStringsValidated)
	require.NoError(b, err)
	want, err := marshalDirectChatWire(json.RawMessage(encoded), raw, true)
	require.NoError(b, err)
	var out []byte
	for b.Loop() {
		out, err = marshalDirectChatMessages(encoded, entry.request.Messages, false, entry.plainStringsValidated)
		if err != nil || len(out) != len(want) {
			b.Fatalf("wire length %d, want %d, error %v", len(out), len(want), err)
		}
	}
	require.True(b, bytes.Equal(want, out), "wire mismatch")
}
