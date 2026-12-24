package apicompat

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestChatWireByteLanes(t *testing.T) {
	for n := 0; n <= 129; n++ {
		for _, suffix := range []int{0, 32} {
			raw := bytes.Repeat([]byte("x"), n+suffix+3)
			raw[0], raw[len(raw)-1] = '"', '"'
			for v := range 256 {
				raw[n+1] = byte(v)
				valid := utf8.Valid(raw) && json.Valid(raw)
				literal, ok := extractRawJSONStringLiteral(raw)
				token, html := chatTextToken(raw)
				if ok != valid || ok && !bytes.Equal(literal, raw) || (len(token) == len(raw)) != valid ||
					valid && html != (v == '<' || v == '>' || v == '&') {
					t.Fatalf("offset=%d suffix=%d byte=%02x valid=%v raw=%v token=%q html=%v", n, suffix, v, valid, ok, token, html)
				}
			}
		}
	}
}

func TestChatWireAssistantAppend(t *testing.T) {
	for _, raw := range []string{`""`, " \t\"answer\"\r\n", `"<>&"`, `"a\/b"`, `"\u003C\u0061"`, `"\u2028\u2029"`, "\"中\u2028\u2029\"", `"\ud800"`, "\"\xff\"", `"bad\q"`, `"trailing" true`} {
		m := ChatMessage{Role: "assistant", Content: json.RawMessage(raw)}
		for _, cache := range []bool{false, true} {
			items, err := chatAssistantToResponses(m, cache)
			if err != nil {
				t.Fatal(err)
			}
			want, err := json.Marshal(items)
			if err != nil {
				t.Fatal(err)
			}
			for _, trusted := range []bool{false, true} {
				if trusted && (!utf8.ValidString(raw) || !json.Valid(m.Content) || strings.Contains(raw, `\u`)) {
					continue
				}
				got, err := AppendChatMessagesResponsesInputJSON(nil, []ChatMessage{m}, cache, trusted)
				if err != nil || !bytes.Equal(got, want) || raw == `""` && string(got) != "null" {
					t.Fatalf("raw=%q trusted=%v got=%s want=%s err=%v", raw, trusted, got, want, err)
				}
			}
		}
	}
}

func BenchmarkChatWireAppendMessages(b *testing.B) {
	content := json.RawMessage(`"` + strings.Repeat("x", 1331<<10) + `"`)
	for _, role := range []string{"assistant", "user"} {
		b.Run(role, func(b *testing.B) {
			msgs := []ChatMessage{{Role: role, Content: content}}
			dst := make([]byte, 0, ChatMessagesResponsesInputCapHint(msgs))
			b.SetBytes(int64(len(content)))
			for b.Loop() {
				got, err := AppendChatMessagesResponsesInputJSON(dst, msgs, false, false)
				if err != nil || len(got) < len(content) {
					b.Fatal("append failed", err)
				}
			}
		})
	}
}
