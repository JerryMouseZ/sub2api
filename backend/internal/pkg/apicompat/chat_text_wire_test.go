//go:build unit

package apicompat

import (
	"bytes"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"testing"
)

// Reference conversion retains the previous typed item list and a single
// json.Marshal call so byte as well as semantic changes are observable.
func referenceChatInput(msgs []ChatMessage, bridge bool) ([]byte, error) {
	var all []ResponsesInputItem
	legacy := legacyFunctionCallIDs{msgs: msgs}
	for _, m := range msgs {
		if m.Role == "assistant" && m.FunctionCall != nil && len(m.ToolCalls) == 0 {
			m.ToolCalls = []ChatToolCall{{ID: legacy.assign(m.FunctionCall.Name), Type: "function", Function: *m.FunctionCall}}
		} else if m.Role == "function" && m.ToolCallID == "" {
			m.ToolCallID = legacy.claim(m.Name)
		}
		items, err := chatMessageToResponsesItems(m, bridge)
		if err != nil {
			return nil, err
		}
		all = append(all, items...)
	}
	return json.Marshal(all)
}

func TestChatWireMatchesTypedMixedHistory(t *testing.T) {
	for _, raw := range []string{
		"\"代码: if (x < 1 && y > 2)\\n\\t\\\"行\\\"\"",
		"\"\\u003cscript\\u003e\\u0026\\u2028\\u2029\"",
		"\"\\u003C\\u003E\\/\\u0061\"",
		"\"a\u2028b\u2029c\"", "\"\"", "null", "[]",
		"[ { \"text\" : \"第一段\\n\" , \"type\" : \"text\" }, {\"type\":\"text\",\"text\":\" <中文>&\"} ]",
		"[{\"type\":\"text\",\"text\":\"\"},{\"type\":\"text\",\"text\":\"later\"}]",
		"[{\"type\":\"text\",\"text\":\"ok\"},{\"type\":\"image_url\",\"image_url\":{\"url\":\"https://example.invalid/img\"}}]",
		"[{\"type\":\"text\",\"text\":\"v1\",\"text\":\"v2\"}]",
		"[{\"type\":\"text\",\"text\":\"kept\",\"cache_control\":{\"type\":\"ephemeral\"}}]",
		"[{\"type\":\"thinking\",\"thinking\":\"a\"},{\"type\":\"text\",\"text\":\"b\"}]",
		"[{\"type\":\"input_audio\",\"input_audio\":{\"data\":\"!!!\",\"format\":\"mp3\"}}]",
		"[{\"type\":\"text\",\"text\":\"hello\"},]",
		"\"raw\\uD800\"", "\"\\u0000\"", "\"\\u202A\"", "\"bad\\x\"", "\"broken", "\"\\u00\"",
		"\"\xff\"",
	} {
		for _, bridge := range []bool{false, true} {
			for _, role := range []string{"system", "developer", "user", "assistant", "tool", "function", "unknown"} {
				m := ChatMessage{Role: role, Content: json.RawMessage(raw)}
				a := ChatMessage{Role: "assistant", Content: json.RawMessage("\"answer\""), ReasoningContent: "thinking"}
				f := ChatMessage{Role: "assistant", FunctionCall: &ChatFunctionCall{Name: "test", Arguments: "{}"}}
				for _, history := range [][]ChatMessage{nil, {m}, {a, m, f, {Role: "function", Name: "test", Content: json.RawMessage("\"ok\"")}, m}} {
					copyBefore := bytes.Clone(m.Content)
					want, werr := referenceChatInput(history, bridge)
					got, gerr := marshalChatMessagesInput(history, bridge)
					require.Equal(t, werr == nil, gerr == nil, "role=%s content=%s", role, raw)
					if werr == nil {
						require.Equal(t, string(want), string(got), "role=%s content=%s", role, raw)
					}
					require.Equal(t, copyBefore, []byte(m.Content))
				}
			}
		}
	}
}

func FuzzPlainChatMessageEquivalent(f *testing.F) {
	for _, s := range []string{"\"hello\"", "\"\\u003c\"", "\"&\"", "[ {\"type\":\"text\", \"text\":\"a\"}, {\"text\":\"\\\\b\",\"type\":\"text\"} ]", "[]", "[null]", "\"a\\n汉字\"", "\"x\\uD867\\uDE3D\"", "[{\"type\":\"text\",\"text\":\"a\",\"text\":\"b\"}]"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		for _, role := range []string{"user", "assistant"} {
			m := ChatMessage{Role: role, Content: json.RawMessage(raw)}
			got, ok := appendPlainChatMessage(nil, m)
			if !ok {
				continue
			}
			require.True(t, json.Valid(m.Content))
			want, err := referenceChatInput([]ChatMessage{m}, false)
			require.NoError(t, err)
			require.Equal(t, string(want), "["+string(got)+"]")
		}
	})
}
