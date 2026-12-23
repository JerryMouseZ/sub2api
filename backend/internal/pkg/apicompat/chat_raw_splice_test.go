package apicompat

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestExtractRawJSONStringLiteral(t *testing.T) {
	for _, token := range []string{
		`""`, `"<environment_context>🚀�</environment_context>"`,
		`"01234567\"\\\/\b\f\n\r\t\\u005f"`, "\"\x7f\"",
	} {
		raw := json.RawMessage(" \r" + token + "\t\n")
		got, ok := extractRawJSONStringLiteral(raw)
		if !ok || string(got) != token || &got[0] != &raw[2] {
			t.Errorf("expected original token %q, got %q, ok=%v", token, got, ok)
		}
	}
	reject := func(raw string) {
		t.Helper()
		if got, ok := extractRawJSONStringLiteral(json.RawMessage(raw)); ok || got != nil {
			t.Errorf("accepted %q as %q", raw, got)
		}
	}
	for _, raw := range []string{
		"", `"`, `"hello","injected":true`, `"a","b"`, `"a" "b"`,
		`"\u0000\uD7Ff\uE000"`, `"<environment\u005fcontext>"`,
		`"\x41"`, `"\u123"`, `"\u123G"`, `"\"`, `"\ud800"`, `"\uDFFF"`,
		`"\ud83d\ude80"`, `null`, `[{"type":"text","text":"hi"}]`,
		"\v\"x\"", "\"x\"\u00a0", "\"\xc0\xaf\"", "\"\xed\xa0\x80\"", "\"\xe2\x82\"",
	} {
		reject(raw)
	}
	// Exercise every byte lane of a full word, including escape boundaries.
	for i := 0; i < 8; i++ {
		prefix := `"abcdefgh` + strings.Repeat("x", i)
		for c := byte(0); c < 0x20; c++ {
			reject(prefix + string([]byte{c}) + `abcdefgh"`)
		}
		for _, bad := range []string{`"`, `\q`, "\xff"} {
			reject(prefix + bad + `abcdefgh"`)
		}
	}
}

func TestChatRawSpliceFallback(t *testing.T) {
	for _, raw := range []string{
		`"<environment\u005fcontext>"`,
		`"\ud800"`, `"\ud83d\ude80"`, "\"\xff\"", `null`,
		`[{"type":"text","text":"hi"}]`, `"a" "b"`, `"hello","injected":true`,
	} {
		msgs := []ChatMessage{{Role: "user", Content: json.RawMessage(raw)}}
		items, wantErr := convertChatMessagesToResponsesInput(msgs, false)
		got, err := buildChatMessagesResponsesInputJSON(msgs, false)
		if wantErr != nil {
			if err == nil || err.Error() != wantErr.Error() || got != nil {
				t.Errorf("%q: got %s, %v, want %v", raw, got, err, wantErr)
			}
			continue
		}
		want, marshalErr := json.Marshal(items)
		if err != nil || marshalErr != nil || !bytes.Equal(got, want) {
			t.Errorf("%q: got %s (%v), want %s (%v)", raw, got, err, want, marshalErr)
		}
	}
}

func TestChatRawSpliceEmptyInput(t *testing.T) {
	for _, msgs := range [][]ChatMessage{
		{},
		{{Role: "assistant", Content: json.RawMessage(`""`)}},
	} {
		for _, anthropic := range []bool{false, true} {
			got, err := buildChatMessagesResponsesInputJSON(msgs, anthropic)
			if err != nil || string(got) != "null" {
				t.Errorf("messages=%v anthropic=%v: got %s (%v), want null", msgs, anthropic, got, err)
			}
		}
	}
}

func TestChatRawSpliceRoles(t *testing.T) {
	for _, role := range []string{"user", "system", "developer"} {
		const token = `"<environment_context>\n</environment_context>"`
		msgs := []ChatMessage{{Role: role, Content: json.RawMessage(token)}}
		got, err := buildChatMessagesResponsesInputJSON(msgs, false)
		want := `[{"type":"message","role":"` + role + `","content":` + token + `}]`
		if err != nil || string(got) != want {
			t.Errorf("got %s (%v), want %s", got, err, want)
		}
	}
}

func TestChatChunkToSSEByteParity(t *testing.T) {
	content := "<environment_context>&\r\n\"\\🚀\u2028\xff"
	for _, chunk := range []ChatCompletionsChunk{
		{}, {ID: "abc", Choices: []ChatChunkChoice{{Delta: ChatDelta{Content: &content}}}},
	} {
		data, err := json.Marshal(chunk)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ChatChunkToSSE(chunk)
		want := "data: " + string(data) + "\n\n"
		if err != nil || got != want {
			t.Errorf("got %q (%v), want %q", got, err, want)
		}
	}
}

// buildChatMessagesResponsesInputJSON assembles the input array directly into
// one buffer. Plain text turns splice their validated raw JSON string token.
func buildChatMessagesResponsesInputJSON(msgs []ChatMessage, anthropicCache bool) (json.RawMessage, error) {
	dst := make([]byte, 0, ChatMessagesResponsesInputCapHint(msgs))
	return AppendChatMessagesResponsesInputJSON(dst, msgs, anthropicCache, false)
}

// convertChatMessagesToResponsesInput converts the Chat Completions messages
// array into a Responses API input items array.
func convertChatMessagesToResponsesInput(msgs []ChatMessage, anthropicCache bool) ([]ResponsesInputItem, error) {
	var out []ResponsesInputItem
	legacyIDs := legacyFunctionCallIDs{msgs: msgs}
	for _, m := range msgs {
		switch {
		case m.Role == "assistant" && m.FunctionCall != nil && len(m.ToolCalls) == 0:
			m.ToolCalls = []ChatToolCall{{
				ID:       legacyIDs.assign(m.FunctionCall.Name),
				Type:     "function",
				Function: *m.FunctionCall,
			}}
		case m.Role == "function" && m.ToolCallID == "":
			m.ToolCallID = legacyIDs.claim(m.Name)
		}
		items, err := chatMessageToResponsesItems(m, anthropicCache)
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
	}
	return out, nil
}
